//! Arena-based Logical DAG IR (`PlanGraph`) with globally unique `ColId`s and Z-set algebra.

#[doc(hidden)]
pub mod inline;
pub mod lower;
pub(crate) mod types_fit;
pub mod validate;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};

use crate::error::{Error, Result};
use crate::sql::binder::{
    AggKind, CteId, JoinKind, TableFuncKind, WindowFrameSpec, WindowFuncKind,
};
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, UnaryOp, collect_bound_chain, fold_balanced_bound,
};
use crate::sql::index_keys::{IndexKeys, IndexOrder, IndexPart};
use crate::sql::opt::access_path::AccessCost;
use crate::sql::opt::physical::cost::JoinCost;
use crate::sql::types::{
    format_value, infer_binary_type, infer_unary_type, unify_branch_types, value_data_type,
};
use crate::types::{DataType, IndexId, OrdValue, TableId, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursiveSelfRole {
    Working,
    State,
    Old,
    New,
    Delta,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecursiveMode {
    Fixpoint {
        distinct: bool,
    },
    Keyed {
        key_col_indices: Vec<usize>,
        keep_unchanged: bool,
    },
}

impl RecursiveMode {
    pub fn is_keyed(&self) -> bool {
        matches!(self, Self::Keyed { .. })
    }
    pub fn distinct(&self) -> bool {
        matches!(self, Self::Fixpoint { distinct: true })
    }
}

impl fmt::Display for RecursiveMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixpoint { distinct } => {
                f.write_str(if *distinct { "UNION" } else { "UNION ALL" })
            }
            Self::Keyed {
                key_col_indices,
                keep_unchanged,
            } => write!(
                f,
                "USING KEY {key_col_indices:?}{}",
                if *keep_unchanged {
                    " KEEP UNCHANGED"
                } else {
                    ""
                }
            ),
        }
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "n{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ColId(pub u32);

impl fmt::Display for ColId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColInfo {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TableColRef {
    User(usize),
    RowId,
}

impl fmt::Display for TableColRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableColRef::User(i) => write!(f, "u{i}"),
            TableColRef::RowId => write!(f, "_row_id"),
        }
    }
}

/// Logical IR expression referencing globally unique `ColId`s (no positional slot indices).
#[derive(Debug, Clone)]
pub enum MirExpr {
    Col(ColId),
    Param {
        index: usize,
        /// Only known if it was declared, like that of a [`HirExpr::Param`].
        ///
        /// [`HirExpr::Param`]: crate::sql::binder::HirExpr::Param
        data_type: Option<DataType>,
    },
    Literal(Value),
    /// Fixed duration literal in microseconds, distinct from ordinary `Int64` until execution lowering.
    Duration(i64),
    Unary {
        op: UnaryOp,
        expr: Box<MirExpr>,
    },
    Binary {
        left: Box<MirExpr>,
        op: BinaryOp,
        right: Box<MirExpr>,
    },
    IsNull(Box<MirExpr>),
    IsNotNull(Box<MirExpr>),
    Between {
        expr: Box<MirExpr>,
        low: Box<MirExpr>,
        high: Box<MirExpr>,
        negated: bool,
    },
    InList {
        expr: Box<MirExpr>,
        list: Vec<MirExpr>,
        negated: bool,
    },
    Like {
        expr: Box<MirExpr>,
        pattern: Box<MirExpr>,
        negated: bool,
        case_insensitive: bool,
    },
    Case {
        operand: Option<Box<MirExpr>>,
        when_then: Vec<(MirExpr, MirExpr)>,
        else_expr: Option<Box<MirExpr>>,
    },
    Cast {
        expr: Box<MirExpr>,
        target: DataType,
    },
    ScalarFunc {
        func: ScalarFunc,
        args: Vec<MirExpr>,
    },
    Udf {
        func: crate::exec::udf::UdfCall,
        args: Vec<MirExpr>,
    },
}

/// Whether two expressions are the same, with literals compared like the comparisons of SQL do it.
/// Unlike for `Value`, `0.0` is another one than `-0.0`, and NaN is equal to itself. Otherwise the
/// second filter of `f >= -0.0 AND f >= 0.0` would look like a repetition of the first one.
impl PartialEq for MirExpr {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Col(a), Self::Col(b)) => a == b,
            (
                Self::Param { index, data_type },
                Self::Param {
                    index: other_index,
                    data_type: other_type,
                },
            ) => index == other_index && data_type == other_type,
            (Self::Literal(a), Self::Literal(b)) => {
                OrdValue::cmp_value(a, b) == std::cmp::Ordering::Equal
            }
            (Self::Duration(a), Self::Duration(b)) => a == b,
            (Self::Unary { op, expr }, Self::Unary { op: o, expr: e }) => op == o && expr == e,
            (
                Self::Binary { left, op, right },
                Self::Binary {
                    left: l,
                    op: o,
                    right: r,
                },
            ) => op == o && left == l && right == r,
            (Self::IsNull(a), Self::IsNull(b)) | (Self::IsNotNull(a), Self::IsNotNull(b)) => a == b,
            (
                Self::Between {
                    expr,
                    low,
                    high,
                    negated,
                },
                Self::Between {
                    expr: e,
                    low: l,
                    high: h,
                    negated: n,
                },
            ) => negated == n && expr == e && low == l && high == h,
            (
                Self::InList {
                    expr,
                    list,
                    negated,
                },
                Self::InList {
                    expr: e,
                    list: l,
                    negated: n,
                },
            ) => negated == n && expr == e && list == l,
            (
                Self::Like {
                    expr,
                    pattern,
                    negated,
                    case_insensitive,
                },
                Self::Like {
                    expr: e,
                    pattern: p,
                    negated: n,
                    case_insensitive: c,
                },
            ) => negated == n && case_insensitive == c && expr == e && pattern == p,
            (
                Self::Case {
                    operand,
                    when_then,
                    else_expr,
                },
                Self::Case {
                    operand: o,
                    when_then: w,
                    else_expr: e,
                },
            ) => operand == o && when_then == w && else_expr == e,
            (Self::Cast { expr, target }, Self::Cast { expr: e, target: t }) => {
                target == t && expr == e
            }
            (Self::ScalarFunc { func, args }, Self::ScalarFunc { func: f, args: a }) => {
                func == f && args == a
            }
            (Self::Udf { func, args }, Self::Udf { func: f, args: a }) => func == f && args == a,
            // Without a wildcard, so that a new variant has to be added here.
            (
                Self::Col(_)
                | Self::Param { .. }
                | Self::Literal(_)
                | Self::Duration(_)
                | Self::Unary { .. }
                | Self::Binary { .. }
                | Self::IsNull(_)
                | Self::IsNotNull(_)
                | Self::Between { .. }
                | Self::InList { .. }
                | Self::Like { .. }
                | Self::Case { .. }
                | Self::Cast { .. }
                | Self::ScalarFunc { .. }
                | Self::Udf { .. },
                _,
            ) => false,
        }
    }
}

/// Iteratively collect all contiguous operands of a `BinaryOp::And` or `BinaryOp::Or` tree
/// in exact left-to-right order.
pub(crate) fn collect_mir_chain<'a>(
    left: &'a MirExpr,
    right: &'a MirExpr,
    target: BinaryOp,
) -> Vec<&'a MirExpr> {
    let mut out = Vec::new();
    let mut stack = vec![right, left];
    while let Some(cur) = stack.pop() {
        if let MirExpr::Binary { left, op, right } = cur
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

/// Fold a non-empty list of `MirExpr`s into a balanced binary tree of `op` nodes
/// (height `ceil(log2(N))`), preserving exact left-to-right leaf order with zero recursion.
pub(crate) fn fold_balanced_mir(mut items: Vec<MirExpr>, op: BinaryOp) -> MirExpr {
    debug_assert!(!items.is_empty());
    while items.len() > 1 {
        let mut next = Vec::with_capacity(items.len().div_ceil(2));
        let mut iter = items.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(MirExpr::Binary {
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

impl MirExpr {
    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        self.any(|e| {
            if let Self::Col(c) = e {
                out.insert(*c);
            }
            false
        });
    }

    pub fn has_params(&self) -> bool {
        self.any(|e| matches!(e, Self::Param { .. }))
    }

    /// Whether a parameter was not declared with a type.
    pub(crate) fn has_untyped_params(&self) -> bool {
        self.any(|e| {
            matches!(
                e,
                Self::Param {
                    data_type: None,
                    ..
                }
            )
        })
    }

    pub fn is_non_deterministic(&self) -> bool {
        self.any(|e| match e {
            Self::ScalarFunc { func, .. } => func.is_non_deterministic(),
            Self::Udf { func, .. } => !func.0.immutable,
            _ => false,
        })
    }

    pub fn has_udf(&self) -> bool {
        self.any(|e| matches!(e, Self::Udf { .. }))
    }

    /// Whether `test` is true for this expression or one inside of it. It stops at the first.
    pub(crate) fn any(&self, mut test: impl FnMut(&Self) -> bool) -> bool {
        let mut stack = vec![self];
        while let Some(e) = stack.pop() {
            if test(e) {
                return true;
            }
            match e {
                Self::Col(_) | Self::Literal(_) | Self::Duration(_) | Self::Param { .. } => {}
                Self::Unary { expr, .. }
                | Self::IsNull(expr)
                | Self::IsNotNull(expr)
                | Self::Cast { expr, .. } => stack.push(expr),
                Self::Binary { left, right, .. } => stack.extend([left.as_ref(), right.as_ref()]),
                Self::Between {
                    expr, low, high, ..
                } => stack.extend([expr.as_ref(), low.as_ref(), high.as_ref()]),
                Self::InList { expr, list, .. } => {
                    stack.push(expr);
                    stack.extend(list);
                }
                Self::Like { expr, pattern, .. } => stack.extend([expr.as_ref(), pattern.as_ref()]),
                Self::Case {
                    operand,
                    when_then,
                    else_expr,
                } => {
                    stack.extend(operand.as_deref());
                    for (w, t) in when_then {
                        stack.extend([w, t]);
                    }
                    stack.extend(else_expr.as_deref());
                }
                Self::ScalarFunc { args, .. } | Self::Udf { args, .. } => stack.extend(args),
            }
        }
        false
    }

    pub fn has_cols(&self) -> bool {
        self.any(|e| matches!(e, Self::Col(_)))
    }

    pub fn inferred_type(&self, cols: &[ColInfo]) -> Option<DataType> {
        match self {
            MirExpr::Col(c) => cols.get(c.0 as usize).map(|ci| ci.data_type),
            MirExpr::Param { data_type, .. } => *data_type,
            MirExpr::Literal(v) => value_data_type(v),
            MirExpr::Duration(_) => Some(DataType::Int64),
            MirExpr::Unary { op, expr } => infer_unary_type(*op, || expr.inferred_type(cols)),
            MirExpr::Binary { op, left, right } => infer_binary_type(*op, || {
                (left.inferred_type(cols), right.inferred_type(cols))
            }),
            MirExpr::IsNull(_)
            | MirExpr::IsNotNull(_)
            | MirExpr::Between { .. }
            | MirExpr::InList { .. }
            | MirExpr::Like { .. } => Some(DataType::Bool),
            MirExpr::Case {
                when_then,
                else_expr,
                ..
            } => unify_branch_types(
                when_then
                    .iter()
                    .map(|(_, e)| e)
                    .chain(else_expr.as_deref())
                    .map(|e| e.inferred_type(cols)),
            ),
            MirExpr::Cast { target, .. } => Some(*target),
            MirExpr::Udf { func, .. } => Some(func.result_type()),
            MirExpr::ScalarFunc { func, args } => {
                func.inferred_type(args.iter().map(|e| e.inferred_type(cols)))
            }
        }
    }

    /// True when `self` represents a duration expression rather than an ordinary `Int64`.
    pub(crate) fn is_duration(&self) -> bool {
        match self {
            MirExpr::Duration(_) => true,
            MirExpr::Binary {
                op: BinaryOp::TsDiff,
                ..
            } => true,
            MirExpr::Unary {
                op: UnaryOp::Pos | UnaryOp::Neg,
                expr,
            } => expr.is_duration(),
            MirExpr::Binary {
                left,
                op: BinaryOp::Add | BinaryOp::Sub,
                right,
            } => {
                let l_dur = left.is_duration();
                let r_dur = right.is_duration();
                let l_null = matches!(left.as_ref(), MirExpr::Literal(Value::Null));
                let r_null = matches!(right.as_ref(), MirExpr::Literal(Value::Null));
                (l_dur && (r_dur || r_null)) || (r_dur && (l_dur || l_null))
            }
            MirExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                let mut saw_dur = false;
                for branch in when_then.iter().map(|(_, t)| t).chain(else_expr.as_deref()) {
                    if branch.is_duration() {
                        saw_dur = true;
                    } else if !matches!(branch, MirExpr::Literal(Value::Null)) {
                        return false;
                    }
                }
                saw_dur
            }
            MirExpr::ScalarFunc {
                func: ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least,
                args,
            } => {
                let mut saw_dur = false;
                for arg in args {
                    if arg.is_duration() {
                        saw_dur = true;
                    } else if !matches!(arg, MirExpr::Literal(Value::Null)) {
                        return false;
                    }
                }
                saw_dur
            }
            MirExpr::ScalarFunc {
                func: ScalarFunc::NullIf | ScalarFunc::Abs,
                args,
            } => args.first().is_some_and(MirExpr::is_duration),
            _ => false,
        }
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> MirExpr {
        crate::stack::guarded(|| self.remap_cols_node(map))
    }

    fn remap_cols_node(&self, map: &BTreeMap<ColId, ColId>) -> MirExpr {
        match self {
            MirExpr::Col(c) => MirExpr::Col(map.get(c).copied().unwrap_or(*c)),
            MirExpr::Param { .. } => self.clone(),
            MirExpr::Literal(v) => MirExpr::Literal(v.clone()),
            MirExpr::Duration(us) => MirExpr::Duration(*us),
            MirExpr::Unary { op, expr } => MirExpr::Unary {
                op: *op,
                expr: Box::new(expr.remap_cols(map)),
            },
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let items = collect_mir_chain(left, right, *op)
                    .into_iter()
                    .map(|e| e.remap_cols(map))
                    .collect();
                fold_balanced_mir(items, *op)
            }
            MirExpr::Binary { left, op, right } => MirExpr::Binary {
                left: Box::new(left.remap_cols(map)),
                op: *op,
                right: Box::new(right.remap_cols(map)),
            },
            MirExpr::IsNull(e) => MirExpr::IsNull(Box::new(e.remap_cols(map))),
            MirExpr::IsNotNull(e) => MirExpr::IsNotNull(Box::new(e.remap_cols(map))),
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => MirExpr::Between {
                expr: Box::new(expr.remap_cols(map)),
                low: Box::new(low.remap_cols(map)),
                high: Box::new(high.remap_cols(map)),
                negated: *negated,
            },
            MirExpr::InList {
                expr,
                list,
                negated,
            } => MirExpr::InList {
                expr: Box::new(expr.remap_cols(map)),
                list: list.iter().map(|e| e.remap_cols(map)).collect(),
                negated: *negated,
            },
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => MirExpr::Like {
                expr: Box::new(expr.remap_cols(map)),
                pattern: Box::new(pattern.remap_cols(map)),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => MirExpr::Case {
                operand: operand.as_ref().map(|o| Box::new(o.remap_cols(map))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (w.remap_cols(map), t.remap_cols(map)))
                    .collect(),
                else_expr: else_expr.as_ref().map(|e| Box::new(e.remap_cols(map))),
            },
            MirExpr::Cast { expr, target } => MirExpr::Cast {
                expr: Box::new(expr.remap_cols(map)),
                target: *target,
            },
            MirExpr::Udf { func, args } => MirExpr::Udf {
                func: func.clone(),
                args: args.iter().map(|a| a.remap_cols(map)).collect(),
            },
            MirExpr::ScalarFunc { func, args } => MirExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(|a| a.remap_cols(map)).collect(),
            },
        }
    }

    pub fn substitute(&self, map: &BTreeMap<ColId, MirExpr>) -> MirExpr {
        self.replace_leaves(&|leaf| match leaf {
            MirExpr::Col(c) => map.get(c).cloned(),
            _ => None,
        })
    }

    /// With the values of the parameters, as far as there are any.
    #[doc(hidden)]
    pub fn with_params(&self, known: &dyn Fn(usize) -> Option<Value>) -> MirExpr {
        self.replace_leaves(&|leaf| match leaf {
            MirExpr::Param { index, .. } => known(*index).map(MirExpr::Literal),
            _ => None,
        })
    }

    /// With this type for all parameters whose type is not known.
    pub(crate) fn with_param_type(&self, data_type: DataType) -> MirExpr {
        self.replace_leaves(&|leaf| match leaf {
            MirExpr::Param {
                index,
                data_type: None,
            } => Some(MirExpr::Param {
                index: *index,
                data_type: Some(data_type),
            }),
            _ => None,
        })
    }

    /// `replace` gets columns and parameters. `None` keeps one as it is.
    fn replace_leaves(&self, replace: &dyn Fn(&MirExpr) -> Option<MirExpr>) -> MirExpr {
        crate::stack::guarded(|| self.replace_node(replace))
    }

    fn replace_node(&self, replace: &dyn Fn(&MirExpr) -> Option<MirExpr>) -> MirExpr {
        match self {
            MirExpr::Col(_) | MirExpr::Param { .. } => {
                replace(self).unwrap_or_else(|| self.clone())
            }
            MirExpr::Literal(v) => MirExpr::Literal(v.clone()),
            MirExpr::Duration(us) => MirExpr::Duration(*us),
            MirExpr::Unary { op, expr } => MirExpr::Unary {
                op: *op,
                expr: Box::new(expr.replace_leaves(replace)),
            },
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let items = collect_mir_chain(left, right, *op)
                    .into_iter()
                    .map(|e| e.replace_leaves(replace))
                    .collect();
                fold_balanced_mir(items, *op)
            }
            MirExpr::Binary { left, op, right } => MirExpr::Binary {
                left: Box::new(left.replace_leaves(replace)),
                op: *op,
                right: Box::new(right.replace_leaves(replace)),
            },
            MirExpr::IsNull(e) => MirExpr::IsNull(Box::new(e.replace_leaves(replace))),
            MirExpr::IsNotNull(e) => MirExpr::IsNotNull(Box::new(e.replace_leaves(replace))),
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => MirExpr::Between {
                expr: Box::new(expr.replace_leaves(replace)),
                low: Box::new(low.replace_leaves(replace)),
                high: Box::new(high.replace_leaves(replace)),
                negated: *negated,
            },
            MirExpr::InList {
                expr,
                list,
                negated,
            } => MirExpr::InList {
                expr: Box::new(expr.replace_leaves(replace)),
                list: list.iter().map(|e| e.replace_leaves(replace)).collect(),
                negated: *negated,
            },
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => MirExpr::Like {
                expr: Box::new(expr.replace_leaves(replace)),
                pattern: Box::new(pattern.replace_leaves(replace)),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => MirExpr::Case {
                operand: operand
                    .as_ref()
                    .map(|o| Box::new(o.replace_leaves(replace))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (w.replace_leaves(replace), t.replace_leaves(replace)))
                    .collect(),
                else_expr: else_expr
                    .as_ref()
                    .map(|e| Box::new(e.replace_leaves(replace))),
            },
            MirExpr::Cast { expr, target } => MirExpr::Cast {
                expr: Box::new(expr.replace_leaves(replace)),
                target: *target,
            },
            MirExpr::Udf { func, args } => MirExpr::Udf {
                func: func.clone(),
                args: args.iter().map(|a| a.replace_leaves(replace)).collect(),
            },
            MirExpr::ScalarFunc { func, args } => MirExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(|a| a.replace_leaves(replace)).collect(),
            },
        }
    }

    /// Lower a `MirExpr` to a positional `BoundExpr` using `col_slots` (`ColId -> slot`).
    pub fn to_bound_expr(
        &self,
        col_slots: &BTreeMap<ColId, usize>,
        cols: &[ColInfo],
    ) -> Result<BoundExpr> {
        crate::stack::try_guarded(|| self.to_bound_node(col_slots, cols))
    }

    fn to_bound_node(
        &self,
        col_slots: &BTreeMap<ColId, usize>,
        cols: &[ColInfo],
    ) -> Result<BoundExpr> {
        Ok(match self {
            MirExpr::Col(c) => {
                let Some(&index) = col_slots.get(c) else {
                    return Err(Error::SqlPlan(format!(
                        "internal error: unresolved ColId {c} during physical lowering"
                    )));
                };
                let info = &cols[c.0 as usize];
                BoundExpr::ColumnRef {
                    index,
                    name: info.name.clone(),
                    data_type: info.data_type,
                }
            }
            MirExpr::Param { index, .. } => BoundExpr::Param { index: *index },
            MirExpr::Literal(v) => BoundExpr::Literal(v.clone()),
            MirExpr::Duration(us) => BoundExpr::Literal(Value::Int64(*us)),
            MirExpr::Unary { op, expr } => BoundExpr::Unary {
                op: *op,
                expr: Box::new(expr.to_bound_expr(col_slots, cols)?),
            },
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_mir_chain(left, right, *op);
                let mut bound = Vec::with_capacity(chain.len());
                for item in chain {
                    bound.push(item.to_bound_expr(col_slots, cols)?);
                }
                fold_balanced_bound(bound, *op)
            }
            MirExpr::Binary { left, op, right } => BoundExpr::Binary {
                left: Box::new(left.to_bound_expr(col_slots, cols)?),
                op: *op,
                right: Box::new(right.to_bound_expr(col_slots, cols)?),
            },
            MirExpr::IsNull(e) => BoundExpr::IsNull(Box::new(e.to_bound_expr(col_slots, cols)?)),
            MirExpr::IsNotNull(e) => {
                BoundExpr::IsNotNull(Box::new(e.to_bound_expr(col_slots, cols)?))
            }
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => BoundExpr::Between {
                expr: Box::new(expr.to_bound_expr(col_slots, cols)?),
                low: Box::new(low.to_bound_expr(col_slots, cols)?),
                high: Box::new(high.to_bound_expr(col_slots, cols)?),
                negated: *negated,
            },
            MirExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    out.push(item.to_bound_expr(col_slots, cols)?);
                }
                BoundExpr::InList {
                    expr: Box::new(expr.to_bound_expr(col_slots, cols)?),
                    list: out,
                    negated: *negated,
                }
            }
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => BoundExpr::Like {
                expr: Box::new(expr.to_bound_expr(col_slots, cols)?),
                pattern: Box::new(pattern.to_bound_expr(col_slots, cols)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand = operand
                    .as_ref()
                    .map(|o| o.to_bound_expr(col_slots, cols).map(Box::new))
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((
                        w.to_bound_expr(col_slots, cols)?,
                        t.to_bound_expr(col_slots, cols)?,
                    ));
                }
                let else_expr = else_expr
                    .as_ref()
                    .map(|e| e.to_bound_expr(col_slots, cols).map(Box::new))
                    .transpose()?;
                BoundExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            MirExpr::Cast { expr, target } => BoundExpr::Cast {
                expr: Box::new(expr.to_bound_expr(col_slots, cols)?),
                target: *target,
            },
            MirExpr::Udf { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(a.to_bound_expr(col_slots, cols)?);
                }
                BoundExpr::Udf {
                    func: func.clone(),
                    args: out,
                }
            }
            MirExpr::ScalarFunc { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(a.to_bound_expr(col_slots, cols)?);
                }
                BoundExpr::ScalarFunc {
                    func: *func,
                    args: out,
                }
            }
        })
    }

    pub fn from_bound_expr_no_cols(expr: &BoundExpr) -> Result<MirExpr> {
        Self::from_bound(expr, false)
    }

    /// Lower an expression over the columns of one relation. Column `i` becomes `ColId(i)`.
    #[doc(hidden)]
    pub fn from_bound_expr(expr: &BoundExpr) -> Result<MirExpr> {
        Self::from_bound(expr, true)
    }

    fn from_bound(expr: &BoundExpr, cols: bool) -> Result<MirExpr> {
        crate::stack::try_guarded(|| Self::from_bound_node(expr, cols))
    }

    fn from_bound_node(expr: &BoundExpr, cols: bool) -> Result<MirExpr> {
        Ok(match expr {
            BoundExpr::ColumnRef { index, .. } if cols => MirExpr::Col(ColId(*index as u32)),
            BoundExpr::ColumnRef { name, .. } => {
                return Err(Error::SqlPlan(format!(
                    "unexpected column reference '{name}' in constant expression"
                )));
            }
            BoundExpr::Transition { name, .. } => {
                return Err(Error::SqlPlan(format!(
                    "trigger row field '{name}' is not allowed in a query"
                )));
            }
            BoundExpr::Param { index } => MirExpr::Param {
                index: *index,
                data_type: None,
            },
            BoundExpr::Literal(v) => MirExpr::Literal(v.clone()),
            BoundExpr::Unary { op, expr } => MirExpr::Unary {
                op: *op,
                expr: Box::new(Self::from_bound(expr, cols)?),
            },
            BoundExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_bound_chain(left, right, *op);
                let mut mirs = Vec::with_capacity(chain.len());
                for item in chain {
                    mirs.push(Self::from_bound(item, cols)?);
                }
                fold_balanced_mir(mirs, *op)
            }
            BoundExpr::Binary { left, op, right } => MirExpr::Binary {
                left: Box::new(Self::from_bound(left, cols)?),
                op: *op,
                right: Box::new(Self::from_bound(right, cols)?),
            },
            BoundExpr::IsNull(e) => MirExpr::IsNull(Box::new(Self::from_bound(e, cols)?)),
            BoundExpr::IsNotNull(e) => MirExpr::IsNotNull(Box::new(Self::from_bound(e, cols)?)),
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => MirExpr::Between {
                expr: Box::new(Self::from_bound(expr, cols)?),
                low: Box::new(Self::from_bound(low, cols)?),
                high: Box::new(Self::from_bound(high, cols)?),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    out.push(Self::from_bound(item, cols)?);
                }
                MirExpr::InList {
                    expr: Box::new(Self::from_bound(expr, cols)?),
                    list: out,
                    negated: *negated,
                }
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => MirExpr::Like {
                expr: Box::new(Self::from_bound(expr, cols)?),
                pattern: Box::new(Self::from_bound(pattern, cols)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            BoundExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand = operand
                    .as_ref()
                    .map(|o| Self::from_bound(o, cols).map(Box::new))
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((Self::from_bound(w, cols)?, Self::from_bound(t, cols)?));
                }
                let else_expr = else_expr
                    .as_ref()
                    .map(|e| Self::from_bound(e, cols).map(Box::new))
                    .transpose()?;
                MirExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            BoundExpr::Cast { expr, target } => MirExpr::Cast {
                expr: Box::new(Self::from_bound(expr, cols)?),
                target: *target,
            },
            BoundExpr::Udf { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(Self::from_bound(a, cols)?);
                }
                MirExpr::Udf {
                    func: func.clone(),
                    args: out,
                }
            }
            BoundExpr::ScalarFunc { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(Self::from_bound(a, cols)?);
                }
                MirExpr::ScalarFunc {
                    func: *func,
                    args: out,
                }
            }
        })
    }

    pub fn split_conjuncts(expr: MirExpr) -> Vec<MirExpr> {
        let mut out = Vec::new();
        let mut stack = vec![expr];
        while let Some(e) = stack.pop() {
            if let MirExpr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } = e
            {
                stack.push(*right);
                stack.push(*left);
            } else {
                out.push(e);
            }
        }
        out
    }

    pub fn combine_conjuncts(exprs: Vec<MirExpr>) -> Option<MirExpr> {
        if exprs.is_empty() {
            return None;
        }
        Some(fold_balanced_mir(exprs, BinaryOp::And))
    }

    pub fn fmt_with_cols(&self, cols: &[ColInfo]) -> String {
        crate::stack::guarded(|| self.fmt_expr_node(cols))
    }

    fn fmt_expr_node(&self, cols: &[ColInfo]) -> String {
        match self {
            MirExpr::Col(c) => {
                if let Some(ci) = cols.get(c.0 as usize) {
                    format!("{c}({})", ci.name)
                } else {
                    c.to_string()
                }
            }
            MirExpr::Param { index, .. } => format!("${}", index + 1),
            MirExpr::Literal(v) => match v {
                Value::VarChar(s) => format!("'{s}'"),
                _ => format_value(v),
            },
            MirExpr::Duration(us) => format!("INTERVAL '{us} microseconds'"),
            MirExpr::Unary { op, expr } => {
                let e = expr.fmt_with_cols(cols);
                match op {
                    UnaryOp::Neg => format!("-({e})"),
                    UnaryOp::Pos => format!("+({e})"),
                    UnaryOp::Not => format!("NOT ({e})"),
                    UnaryOp::BitwiseNot => format!("~({e})"),
                }
            }
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let sym = match op {
                    BinaryOp::And => "AND",
                    BinaryOp::Or => "OR",
                    _ => unreachable!(),
                };
                let parts: Vec<String> = collect_mir_chain(left, right, *op)
                    .into_iter()
                    .map(|e| e.fmt_with_cols(cols))
                    .collect();
                format!("({})", parts.join(&format!(" {sym} ")))
            }
            MirExpr::Binary { left, op, right } => {
                let sym = op.symbol();
                format!(
                    "({} {sym} {})",
                    left.fmt_with_cols(cols),
                    right.fmt_with_cols(cols)
                )
            }
            MirExpr::IsNull(e) => format!("({} IS NULL)", e.fmt_with_cols(cols)),
            MirExpr::IsNotNull(e) => format!("({} IS NOT NULL)", e.fmt_with_cols(cols)),
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let kw = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
                format!(
                    "({} {kw} {} AND {})",
                    expr.fmt_with_cols(cols),
                    low.fmt_with_cols(cols),
                    high.fmt_with_cols(cols)
                )
            }
            MirExpr::InList {
                expr,
                list,
                negated,
            } => {
                let kw = if *negated { "NOT IN" } else { "IN" };
                let items: Vec<String> = list.iter().map(|i| i.fmt_with_cols(cols)).collect();
                format!("({} {kw} ({}))", expr.fmt_with_cols(cols), items.join(", "))
            }
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let kw = match (*negated, *case_insensitive) {
                    (false, false) => "LIKE",
                    (true, false) => "NOT LIKE",
                    (false, true) => "ILIKE",
                    (true, true) => "NOT ILIKE",
                };
                format!(
                    "({} {kw} {})",
                    expr.fmt_with_cols(cols),
                    pattern.fmt_with_cols(cols)
                )
            }
            MirExpr::Case { .. } => "CASE ... END".to_string(),
            MirExpr::Cast { expr, target } => {
                format!("CAST({} AS {})", expr.fmt_with_cols(cols), target.name())
            }
            MirExpr::Udf { func, args } => {
                let items: Vec<String> = args.iter().map(|a| a.fmt_with_cols(cols)).collect();
                format!("{func:?}({})", items.join(", "))
            }
            MirExpr::ScalarFunc { func, args } => {
                let items: Vec<String> = args.iter().map(|a| a.fmt_with_cols(cols)).collect();
                format!("{func:?}({})", items.join(", "))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MirAggExpr {
    pub kind: AggKind,
    pub args: Vec<MirExpr>,
    pub filter: Option<MirExpr>,
    pub distinct: bool,
    pub order_by: Vec<OrderKey>,
    pub output_type: DataType,
}

impl MirAggExpr {
    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        for a in &self.args {
            a.collect_cols(out);
        }
        if let Some(ref f) = self.filter {
            f.collect_cols(out);
        }
        for o in &self.order_by {
            o.collect_cols(out);
        }
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> Self {
        Self {
            kind: self.kind,
            args: self.args.iter().map(|a| a.remap_cols(map)).collect(),
            filter: self.filter.as_ref().map(|f| f.remap_cols(map)),
            distinct: self.distinct,
            order_by: self.order_by.iter().map(|o| o.remap_cols(map)).collect(),
            output_type: self.output_type,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MirWindowExpr {
    pub func: WindowFuncKind,
    pub args: Vec<MirExpr>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
    pub nullable: bool,
}

impl MirWindowExpr {
    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        for a in &self.args {
            a.collect_cols(out);
        }
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> Self {
        Self {
            func: self.func,
            args: self.args.iter().map(|a| a.remap_cols(map)).collect(),
            frame: self.frame,
            output_type: self.output_type,
            nullable: self.nullable,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderKey {
    pub expr: MirExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

impl OrderKey {
    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        self.expr.collect_cols(out);
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> Self {
        Self {
            expr: self.expr.remap_cols(map),
            asc: self.asc,
            nulls_first: self.nulls_first,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinEqKey {
    pub left: MirExpr,
    pub right: MirExpr,
    /// When `true`, uses `IS NOT DISTINCT FROM` (NULL matches NULL).
    pub null_safe: bool,
}

/// Normalized temporal join predicate mode attached to `RelNode::Join`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeJoinMode {
    /// Normalized band `left_ts + lower_offset {<=|<} right_ts {<=|<} left_ts + upper_offset`.
    ///
    /// Widened `i128` offsets handle extreme negative offsets (`-i64::MIN`) cleanly during both
    /// forward and reverse probes. The `*_safe` intervals record the exact timestamp range where
    /// the original checked SQL offset expressions cannot overflow `i64`; rows outside those
    /// ranges are routed to the full equality group so error semantics match hash/NLJ exactly.
    Band {
        lower_offset: i128,
        lower_inclusive: bool,
        upper_offset: i128,
        upper_inclusive: bool,
        left_min_safe: i64,
        left_max_safe: i64,
        right_min_safe: i64,
        right_max_safe: i64,
        has_ts_diff: bool,
    },
    /// Predecessor ASOF match: greatest non-NULL `right_ts <= left_ts` under the equality prefix,
    /// breaking ties by greatest canonical full right row in bound column order.
    AsofPredecessor,
}

/// Temporal range or ASOF predecessor specification on a [`RelNode::Join`].
#[derive(Debug, Clone, PartialEq)]
pub struct RangeJoinPred {
    pub left_ts: MirExpr,
    pub right_ts: MirExpr,
    pub mode: RangeJoinMode,
    /// Bound user column IDs of the right input in deterministic tie-breaker order (ASOF only;
    /// preserved across column pruning so projection changes never select a different winner).
    pub asof_tie_cols: Vec<ColId>,
}

impl RangeJoinPred {
    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> Self {
        Self {
            left_ts: self.left_ts.remap_cols(map),
            right_ts: self.right_ts.remap_cols(map),
            mode: self.mode.clone(),
            asof_tie_cols: self
                .asof_tie_cols
                .iter()
                .map(|c| map.get(c).copied().unwrap_or(*c))
                .collect(),
        }
    }

    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        self.left_ts.collect_cols(out);
        self.right_ts.collect_cols(out);
        for &c in &self.asof_tie_cols {
            out.insert(c);
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MirRowIdBounds {
    pub lower: Option<(MirExpr, bool)>,
    pub upper: Option<(MirExpr, bool)>,
}

/// An index that a scan can use, and the values of its key. Queries have [`MirExpr`] as values, and
/// `UPDATE` and `DELETE` have [`BoundExpr`].
#[derive(Debug, Clone, PartialEq)]
pub struct IndexAccessPath<E = MirExpr> {
    pub index_id: IndexId,
    pub index_name: String,
    pub is_unique: bool,
    pub keys: IndexKeys<E>,
    /// If there are any, the scan returns all rows that are found with `keys` or with one of these.
    pub also: Vec<IndexPart<E>>,
    /// The scan has to return its rows in this order (PL-6). Then it never reads the table instead.
    pub order: Option<IndexOrder>,
    /// Cost comparison with a PAX scan, when the statistics allow one.
    pub cost: Option<AccessCost>,
}

impl<E> IndexAccessPath<E> {
    /// Whether the scan should use this index. A costlier index stays on the node only to
    /// explain the choice.
    pub fn is_chosen(&self) -> bool {
        self.order.is_some() || self.cost.is_none_or(|cost| cost.prefers_index())
    }

    /// Whether the scan compares the costs again when the statement runs, because only then the
    /// values are known that they depend on. `has_params` says that of a value.
    pub fn is_rechecked(&self, has_params: impl Fn(&E) -> bool) -> bool {
        self.cost.is_some()
            && self.order.is_none()
            && self
                .all_keys()
                .flat_map(IndexKeys::open_values)
                .any(has_params)
    }

    pub fn all_keys(&self) -> impl Iterator<Item = &IndexKeys<E>> {
        std::iter::once(&self.keys).chain(self.also.iter().map(|part| &part.keys))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinSide {
    Left,
    Right,
}

/// How a join is executed, and what that and the other methods cost. No costs are known without
/// statistics.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinChoice {
    pub method: JoinMethod,
    pub cost: Option<JoinCost>,
}

impl fmt::Display for JoinChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.method)?;
        match self.cost {
            Some(cost) => write!(f, ", {cost}"),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum JoinMethod {
    /// Build a hash table of the right side.
    Hash,
    /// For each row of the `outer` side, look up the rows of the other side in an index. That side
    /// is a scan that nothing else reads.
    IndexLookup {
        outer: JoinSide,
        index: IndexId,
        /// The first columns of the index, by their number in the table. The other side of the join
        /// has the value for at least one of them, and filters of the scan have the others.
        key_columns: Vec<usize>,
    },
    /// Compare each row with all rows of the right side, because there is no key.
    NestedLoop,
}

impl fmt::Display for JoinMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hash => write!(f, "hash"),
            Self::NestedLoop => write!(f, "nested loop"),
            Self::IndexLookup {
                outer,
                index,
                key_columns,
            } => {
                let inner = match outer {
                    JoinSide::Left => "right",
                    JoinSide::Right => "left",
                };
                write!(
                    f,
                    "look up {inner} side in index #{}, columns {key_columns:?}",
                    index.0
                )
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApplyKind {
    /// Lateral inner/cross join: outputs `outer_cols ++ inner_cols`.
    Inner,
    Semi,
    Anti,
    Left,
    /// Scalar subquery: outputs `out_col` (NULL on 0 rows, error on > 1 row).
    Single {
        out_col: ColId,
    },
    /// Expression-position `EXISTS` (`predicate = None`) or 3-valued `IN` (`predicate = Some(...)`).
    Mark {
        out_col: ColId,
        is_in: bool,
        predicate: Option<MirExpr>,
    },
}

/// One member of a [`RelNode::RecursiveGroup`] (single or mutually recursive SCC).
#[derive(Debug, Clone, PartialEq)]
pub struct RecMember {
    pub cte_id: CteId,
    pub anchors: Vec<NodeId>,
    pub steps: Vec<NodeId>,
    pub mode: RecursiveMode,
    pub output_cols: Vec<ColId>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RelNode {
    // --- Sources ---
    Scan {
        table_id: TableId,
        table_name: String,
        schema_version: u32,
        cols: Vec<(TableColRef, ColId)>,
        row_id_range: Option<Box<MirRowIdBounds>>,
        pushed_filters: Vec<MirExpr>,
        index_hint: Option<Box<IndexAccessPath>>,
    },
    ViewScan {
        view_name: String,
        registration_id: u64,
        cols: Vec<(usize, ColId)>,
    },
    Values {
        cols: Vec<ColId>,
        rows: Vec<Vec<MirExpr>>,
    },
    Empty {
        cols: Vec<ColId>,
    },
    /// Table-valued function (`generate_series` or `unnest [WITH ORDINALITY]`).
    /// When `input` is `None`, acts as a standalone source emitting `output_cols`.
    /// When `input` is `Some(inp)`, flat-maps each input row and outputs `schema(inp) ++ output_cols`.
    TableFunc {
        input: Option<NodeId>,
        kind: TableFuncKind,
        args: Vec<MirExpr>,
        output_cols: Vec<ColId>,
    },

    // --- Linear (stateless vectorized Arrow ops in BOTH OLAP & DBSP) ---
    Filter {
        input: NodeId,
        predicates: Vec<MirExpr>,
    },
    Project {
        input: NodeId,
        exprs: Vec<(ColId, MirExpr)>,
    },
    UnionAll {
        inputs: Vec<NodeId>,
        output_cols: Vec<ColId>,
    },
    Negate {
        input: NodeId,
    },
    /// Rows bound with rights of their own. Returns `input` unchanged. An expression from
    /// outside that can fail runs only on rows that come out, because its error would reveal
    /// a row that the content removes. Predicates that cannot fail may move in, and nothing
    /// else crosses it: no join order, subquery or multiway join.
    /// `opt::rewrite::eliminate_redundant` removes it once the order of the filters inside a
    /// scan is enough.
    Boundary {
        input: NodeId,
    },

    // --- Bilinear ---
    Join {
        left: NodeId,
        right: NodeId,
        kind: JoinKind,
        /// For `JoinKind::Mark`, the minted output boolean `ColId`.
        mark_col: Option<ColId>,
        eq_keys: Vec<JoinEqKey>,
        residual: Vec<MirExpr>,
        /// Optional recognized temporal band or ASOF predecessor join predicate.
        range_pred: Option<RangeJoinPred>,
        /// How the join is executed. `None` before `opt::physical` has run and in circuits, which
        /// means a hash join or a nested loop. Also `None` with a `range_pred`, and in recursive
        /// steps, which choose again in each round.
        method: Option<Box<JoinChoice>>,
    },
    /// Worst-case optimal inner equi-join of three or more inputs over a cyclic core (ENG-8),
    /// evaluated by Generic Join over lazily built tries. Output is every input's columns,
    /// concatenated in input order. Chosen only by `opt::join_order::select_multiway_joins`.
    MultiwayJoin {
        inputs: Vec<NodeId>,
        /// Join variables in evaluation order. Each lists the input columns bound to it (at
        /// least two inputs per variable); all of them are equal in every output row.
        vars: Vec<Vec<ColId>>,
        /// Comparisons between bound variables, checked inside the attribute loops as soon as
        /// both sides are bound (for example `a < b` on oriented edges).
        var_predicates: Vec<MirExpr>,
        /// Remaining predicates over the output row.
        residual: Vec<MirExpr>,
    },

    // --- Non-Linear / Stateful ---
    Aggregate {
        input: NodeId,
        group_by: Vec<ColId>,
        aggs: Vec<(ColId, MirAggExpr)>,
    },
    Distinct {
        input: NodeId,
    },
    Window {
        input: NodeId,
        partition_by: Vec<MirExpr>,
        order_by: Vec<OrderKey>,
        funcs: Vec<(ColId, MirWindowExpr)>,
        /// Nobody needs more rows than these of each partition, in this order. The window may return
        /// the others or not.
        most: Option<MirExpr>,
    },
    TopK {
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: Option<MirExpr>,
        offset: Option<MirExpr>,
    },

    // --- Fixed Point (acyclic boundary; P7.3 / G5) ---
    RecursiveGroup {
        members: Vec<RecMember>,
    },
    RecursiveOutput {
        group: NodeId,
        cte_id: CteId,
        cols: Vec<ColId>,
    },
    RecursiveSelfRef {
        role: RecursiveSelfRole,
        cte_id: CteId,
        cols: Vec<ColId>,
    },

    // --- Transient (eliminated by decorrelation pass before lowering) ---
    Apply {
        outer: NodeId,
        inner: NodeId,
        kind: ApplyKind,
        correlated_cols: Vec<ColId>,
    },
}

impl RelNode {
    pub fn children(&self) -> Vec<NodeId> {
        match self {
            RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Values { .. }
            | RelNode::Empty { .. }
            | RelNode::RecursiveSelfRef { .. } => Vec::new(),
            RelNode::TableFunc { input, .. } => input.iter().copied().collect(),
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Negate { input }
            | RelNode::Boundary { input }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. }
            | RelNode::TopK { input, .. } => vec![*input],
            RelNode::UnionAll { inputs, .. } => inputs.clone(),
            RelNode::Join { left, right, .. } => vec![*left, *right],
            RelNode::MultiwayJoin { inputs, .. } => inputs.clone(),
            RelNode::RecursiveGroup { members } => members
                .iter()
                .flat_map(|m| m.anchors.iter().chain(m.steps.iter()).copied())
                .collect(),
            RelNode::RecursiveOutput { group, .. } => vec![*group],
            RelNode::Apply { outer, inner, .. } => vec![*outer, *inner],
        }
    }

    pub fn replace_child(&mut self, old: NodeId, new: NodeId) {
        match self {
            RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Values { .. }
            | RelNode::Empty { .. }
            | RelNode::RecursiveSelfRef { .. } => {}
            RelNode::TableFunc { input, .. } => {
                if let Some(inp) = input
                    && *inp == old
                {
                    *inp = new;
                }
            }
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Negate { input }
            | RelNode::Boundary { input }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. }
            | RelNode::TopK { input, .. } => {
                if *input == old {
                    *input = new;
                }
            }
            RelNode::UnionAll { inputs, .. } | RelNode::MultiwayJoin { inputs, .. } => {
                for i in inputs {
                    if *i == old {
                        *i = new;
                    }
                }
            }
            RelNode::Join { left, right, .. } => {
                if *left == old {
                    *left = new;
                }
                if *right == old {
                    *right = new;
                }
            }
            RelNode::RecursiveGroup { members } => {
                for m in members {
                    for a in &mut m.anchors {
                        if *a == old {
                            *a = new;
                        }
                    }
                    for s in &mut m.steps {
                        if *s == old {
                            *s = new;
                        }
                    }
                }
            }
            RelNode::RecursiveOutput { group, .. } => {
                if *group == old {
                    *group = new;
                }
            }
            RelNode::Apply { outer, inner, .. } => {
                if *outer == old {
                    *outer = new;
                }
                if *inner == old {
                    *inner = new;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanStats {
    pub est_rows: f64,
    pub est_row_bytes: usize,
}

/// Value distribution of one plan column (ENG-6), recorded by the node that defines the
/// column. Consumers cap `ndv` at their own row estimate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnEstimate {
    /// Estimated distinct non-NULL values.
    pub ndv: f64,
    /// Share of rows holding the most frequent value (heavy hitter), `0.0` when unknown.
    pub max_freq: f64,
    /// Base-table column the values come from, unchanged. Two join keys with the same origin
    /// share their heavy hitters.
    pub origin: Option<(TableId, usize)>,
    /// Rows of the table that the values come from, without any filters. Only known if the table
    /// has been sampled, and so never for the circuits of views.
    pub table_rows: Option<f64>,
    /// Values read back from a recursive CTE's own relation: they add nothing to its domain.
    pub recursive: bool,
}

/// How a plan node behaves under incremental (DBSP) maintenance.
///
/// Computed by `opt::stats::compute_meta` and actively enforced by
/// [`crate::dbsp::circuit::validate_dbsp_plan`] during `CREATE MATERIALIZED VIEW` and
/// `EXPLAIN DBSP`: any reachable [`DbspCompat::BatchOnly`] node is rejected with
/// [`crate::error::Error::ViewNotIncremental`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbspCompat {
    Linear,
    Bilinear,
    Stateful,
    BatchOnly(String),
}

#[derive(Debug, Clone)]
pub struct PlanMeta {
    pub output_schema: Vec<Vec<ColId>>,
    pub ref_counts: Vec<u32>,
    pub unique_keys: Vec<Vec<Vec<ColId>>>,
    pub stats: Vec<PlanStats>,
    /// Per-node DBSP compatibility classification enforced by `validate_dbsp_plan`.
    pub dbsp_compat: Vec<DbspCompat>,
    /// Column statistics by defining column (ENG-6).
    pub col_stats: BTreeMap<ColId, ColumnEstimate>,
}

#[derive(Debug, Clone)]
pub struct PlanGraph {
    pub nodes: Vec<RelNode>,
    pub cols: Vec<ColInfo>,
    pub root: NodeId,
    /// Ordered final output columns (preserving SQL SELECT projection order & aliases).
    pub output_cols: Vec<ColId>,
    /// User-declared SQL names for `CteId`s (for `EXPLAIN` and recursion-limit error messages).
    pub cte_names: BTreeMap<CteId, String>,
    /// Domains generated by decorrelation are real data dependencies, but
    /// consuming a domain does not add a recursive reference to the SQL.
    pub(crate) correlation_domains: BTreeSet<NodeId>,
    /// Bodies of `AS MATERIALIZED` CTEs. Each counts as shared even with one consumer, so
    /// rewrites do not cross it and the planner spools it.
    pub(crate) materialized: BTreeSet<NodeId>,
    /// Those conditions in filters that `opt::derive` has added. They follow from others and from
    /// the keys of joins, so a join returns no fewer rows because of them.
    pub(crate) derived_filters: Vec<MirExpr>,
    /// By the `TopK` whose input comes in the order of an index.
    pub(crate) first_rows: BTreeMap<NodeId, FirstRows>,
}

/// The nodes of a [`PlanGraph`] and what they return, see [`PlanGraph::shape`].
#[derive(Debug, Clone)]
pub(crate) struct Shape {
    /// The nodes that the root needs, each one after its inputs.
    pub order: Vec<NodeId>,
    /// The columns of each node.
    pub schemas: Vec<Vec<ColId>>,
    /// How many nodes read each one.
    pub ref_counts: Vec<u32>,
}

/// The input of a `TopK` has its rows in the order of an index, so only the first ones are read
/// (PL-6). `opt::physical::order` adds it in the last phase.
#[derive(Debug, Clone)]
pub struct FirstRows {
    /// So many of the first keys of the `TopK` are already in order.
    pub sorted: usize,
    /// Entries of the index for each row of the result.
    pub per_row: f64,
    /// Entries that are equal in the sorted keys. They are read to the end. 0 if all are sorted.
    pub group: f64,
    /// After so many entries, `instead` runs.
    pub budget: f64,
    pub cost: f64,
    pub other_cost: f64,
    /// The plan for the input that costs the least if all of its rows are needed.
    pub instead: PlanGraph,
}

impl fmt::Display for FirstRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "sorted_keys={}, cost={:.0}, other_cost={:.0}, most_entries={:.0}",
            self.sorted, self.cost, self.other_cost, self.budget
        )
    }
}

impl PlanGraph {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            cols: Vec::new(),
            root: NodeId(0),
            output_cols: Vec::new(),
            cte_names: BTreeMap::new(),
            correlation_domains: BTreeSet::new(),
            materialized: BTreeSet::new(),
            derived_filters: Vec::new(),
            first_rows: BTreeMap::new(),
        }
    }

    /// Whether there are filters, and `opt::derive` has added all of them.
    pub(crate) fn only_derived(&self, filters: &[MirExpr]) -> bool {
        !filters.is_empty() && filters.iter().all(|f| self.derived_filters.contains(f))
    }

    pub fn add_node(&mut self, node: RelNode) -> NodeId {
        let id = NodeId(self.nodes.len() as u32);
        self.nodes.push(node);
        id
    }

    pub fn mint_col(
        &mut self,
        name: impl Into<String>,
        data_type: DataType,
        nullable: bool,
    ) -> ColId {
        let id = ColId(self.cols.len() as u32);
        self.cols.push(ColInfo {
            name: name.into(),
            data_type,
            nullable,
        });
        id
    }

    pub fn node(&self, id: NodeId) -> &RelNode {
        &self.nodes[id.0 as usize]
    }

    pub fn node_mut(&mut self, id: NodeId) -> &mut RelNode {
        &mut self.nodes[id.0 as usize]
    }

    pub fn col_info(&self, id: ColId) -> &ColInfo {
        &self.cols[id.0 as usize]
    }

    /// Return reachable nodes in bottom-up topological order (children before parents).
    pub fn topological_order(&self) -> Result<Vec<NodeId>> {
        let n = self.nodes.len();
        if self.root.0 as usize >= n {
            return Err(Error::SqlPlan(format!(
                "PlanGraph root {} out of bounds (len={n})",
                self.root
            )));
        }
        // 0 = unvisited, 1 = visiting, 2 = visited
        let mut state = vec![0u8; n];
        let mut order = Vec::with_capacity(n);

        let mut work = vec![(self.root, false)];
        while let Some((id, exit)) = work.pop() {
            let idx = id.0 as usize;
            let Some(color) = state.get_mut(idx) else {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph node {id} out of bounds (len={n})"
                )));
            };
            if exit {
                *color = 2;
                order.push(id);
                continue;
            }
            match *color {
                2 => continue,
                1 => {
                    return Err(Error::SqlPlan(format!(
                        "PlanGraph contains a cycle involving node {id}"
                    )));
                }
                _ => *color = 1,
            }
            work.push((id, true));
            work.extend(
                self.nodes[idx]
                    .children()
                    .into_iter()
                    .rev()
                    .map(|child| (child, false)),
            );
        }
        Ok(order)
    }

    /// Compute parent reference counts across all reachable nodes (root gets +1).
    pub fn compute_ref_counts(&self) -> Vec<u32> {
        match self.topological_order() {
            Ok(order) => self.ref_counts_in(&order),
            Err(_) => vec![0; self.nodes.len()],
        }
    }

    fn ref_counts_in(&self, order: &[NodeId]) -> Vec<u32> {
        let mut counts = vec![0u32; self.nodes.len()];
        if (self.root.0 as usize) < counts.len() {
            counts[self.root.0 as usize] = 1;
        }
        for id in order.iter().copied() {
            for child in self.nodes[id.0 as usize].children() {
                if (child.0 as usize) < counts.len() {
                    counts[child.0 as usize] += 1;
                }
            }
        }
        for id in &self.materialized {
            if let Some(count) = counts.get_mut(id.0 as usize)
                && *count > 0
            {
                *count += 1;
            }
        }
        counts
    }

    /// Compute the exact output `ColId` list for every node in topological order.
    pub fn compute_output_schemas(&self) -> Result<Vec<Vec<ColId>>> {
        Ok(self.output_schemas_in(&self.topological_order()?))
    }

    /// All that the passes of the optimizer ask about the nodes. It is right until one of them
    /// changes the graph.
    pub(crate) fn shape(&self) -> Result<Shape> {
        let order = self.topological_order()?;
        Ok(Shape {
            schemas: self.output_schemas_in(&order),
            ref_counts: self.ref_counts_in(&order),
            order,
        })
    }

    fn output_schemas_in(&self, order: &[NodeId]) -> Vec<Vec<ColId>> {
        let mut schemas: Vec<Vec<ColId>> = vec![Vec::new(); self.nodes.len()];
        for &id in order {
            let out = match &self.nodes[id.0 as usize] {
                RelNode::Scan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
                RelNode::ViewScan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
                RelNode::Values { cols, .. }
                | RelNode::Empty { cols }
                | RelNode::RecursiveSelfRef { cols, .. } => cols.clone(),
                RelNode::TableFunc {
                    input, output_cols, ..
                } => {
                    let mut cols = match input {
                        Some(inp) => schemas[inp.0 as usize].clone(),
                        None => Vec::new(),
                    };
                    cols.extend_from_slice(output_cols);
                    cols
                }
                RelNode::Filter { input, .. }
                | RelNode::Negate { input }
                | RelNode::Boundary { input }
                | RelNode::Distinct { input }
                | RelNode::TopK { input, .. } => schemas[input.0 as usize].clone(),
                RelNode::Project { exprs, .. } => exprs.iter().map(|(c, _)| *c).collect(),
                RelNode::UnionAll { output_cols, .. } => output_cols.clone(),
                RelNode::MultiwayJoin { inputs, .. } => inputs
                    .iter()
                    .flat_map(|i| schemas[i.0 as usize].iter().copied())
                    .collect(),
                RelNode::RecursiveGroup { .. } => Vec::new(),
                RelNode::RecursiveOutput { cols, .. } => cols.clone(),
                RelNode::Join {
                    left,
                    right,
                    kind,
                    mark_col,
                    ..
                } => match kind {
                    JoinKind::Semi | JoinKind::Anti => schemas[left.0 as usize].clone(),
                    JoinKind::Mark { .. } => {
                        let mut cols = schemas[left.0 as usize].clone();
                        if let Some(mc) = mark_col {
                            cols.push(*mc);
                        }
                        cols
                    }
                    JoinKind::Inner
                    | JoinKind::Left
                    | JoinKind::Full
                    | JoinKind::Cross
                    | JoinKind::Single
                    | JoinKind::Asof => {
                        let mut cols = schemas[left.0 as usize].clone();
                        cols.extend_from_slice(&schemas[right.0 as usize]);
                        cols
                    }
                },
                RelNode::Aggregate { group_by, aggs, .. } => {
                    let mut cols = group_by.clone();
                    cols.extend(aggs.iter().map(|(c, _)| *c));
                    cols
                }
                RelNode::Window { input, funcs, .. } => {
                    let mut cols = schemas[input.0 as usize].clone();
                    cols.extend(funcs.iter().map(|(c, _)| *c));
                    cols
                }
                RelNode::Apply {
                    outer, inner, kind, ..
                } => match kind {
                    ApplyKind::Semi | ApplyKind::Anti => schemas[outer.0 as usize].clone(),
                    ApplyKind::Inner | ApplyKind::Left => {
                        let mut cols = schemas[outer.0 as usize].clone();
                        cols.extend_from_slice(&schemas[inner.0 as usize]);
                        cols
                    }
                    ApplyKind::Single { out_col } | ApplyKind::Mark { out_col, .. } => {
                        let mut cols = schemas[outer.0 as usize].clone();
                        cols.push(*out_col);
                        cols
                    }
                },
            };
            schemas[id.0 as usize] = out;
        }
        schemas
    }

    /// Remove unreachable nodes and renumber remaining nodes densely in topological order.
    pub fn compact(&mut self) -> Result<()> {
        let order = self.topological_order()?;
        let mut id_map: Vec<Option<NodeId>> = vec![None; self.nodes.len()];
        let mut new_nodes = Vec::with_capacity(order.len());
        for old_id in &order {
            let new_id = NodeId(new_nodes.len() as u32);
            id_map[old_id.0 as usize] = Some(new_id);
            new_nodes.push(self.nodes[old_id.0 as usize].clone());
        }
        for node in &mut new_nodes {
            match node {
                RelNode::Scan { .. }
                | RelNode::ViewScan { .. }
                | RelNode::Values { .. }
                | RelNode::Empty { .. }
                | RelNode::RecursiveSelfRef { .. } => {}
                RelNode::TableFunc { input, .. } => {
                    if let Some(inp) = input {
                        *inp = id_map[inp.0 as usize].unwrap();
                    }
                }
                RelNode::Filter { input, .. }
                | RelNode::Project { input, .. }
                | RelNode::Negate { input }
                | RelNode::Boundary { input }
                | RelNode::Aggregate { input, .. }
                | RelNode::Distinct { input }
                | RelNode::Window { input, .. }
                | RelNode::TopK { input, .. } => {
                    *input = id_map[input.0 as usize].unwrap();
                }
                RelNode::UnionAll { inputs, .. } | RelNode::MultiwayJoin { inputs, .. } => {
                    for i in inputs {
                        *i = id_map[i.0 as usize].unwrap();
                    }
                }
                RelNode::Join { left, right, .. } => {
                    *left = id_map[left.0 as usize].unwrap();
                    *right = id_map[right.0 as usize].unwrap();
                }
                RelNode::RecursiveGroup { members } => {
                    for m in members {
                        for a in &mut m.anchors {
                            *a = id_map[a.0 as usize].unwrap();
                        }
                        for s in &mut m.steps {
                            *s = id_map[s.0 as usize].unwrap();
                        }
                    }
                }
                RelNode::RecursiveOutput { group, .. } => {
                    *group = id_map[group.0 as usize].unwrap();
                }
                RelNode::Apply { outer, inner, .. } => {
                    *outer = id_map[outer.0 as usize].unwrap();
                    *inner = id_map[inner.0 as usize].unwrap();
                }
            }
        }
        self.root = id_map[self.root.0 as usize].unwrap();
        for ids in [&mut self.correlation_domains, &mut self.materialized] {
            *ids = ids.iter().filter_map(|n| id_map[n.0 as usize]).collect();
        }
        let first_rows = std::mem::take(&mut self.first_rows).into_iter();
        self.first_rows = first_rows
            .filter_map(|(id, first)| Some((id_map[id.0 as usize]?, first)))
            .collect();
        self.nodes = new_nodes;
        Ok(())
    }

    /// Format the logical DAG for `EXPLAIN LOGICAL`.
    pub fn explain_logical(&self, meta: Option<&PlanMeta>) -> String {
        let mut out = String::new();
        let ref_counts = meta
            .map(|m| m.ref_counts.clone())
            .unwrap_or_else(|| self.compute_ref_counts());
        let mut printed_shared = BTreeSet::new();

        let out_cols_fmt: Vec<String> = self
            .output_cols
            .iter()
            .map(|c| format!("{c}({})", self.col_info(*c).name))
            .collect();
        let _ = writeln!(out, "Output: [{}]", out_cols_fmt.join(", "));
        self.fmt_node(
            &mut out,
            self.root,
            0,
            meta,
            &ref_counts,
            &mut printed_shared,
        );
        out.trim_end().to_string()
    }

    fn fmt_node(
        &self,
        out: &mut String,
        id: NodeId,
        indent: usize,
        meta: Option<&PlanMeta>,
        ref_counts: &[u32],
        printed_shared: &mut BTreeSet<NodeId>,
    ) {
        crate::stack::guarded(|| {
            self.fmt_rel_node(out, id, indent, meta, ref_counts, printed_shared)
        })
    }

    fn fmt_rel_node(
        &self,
        out: &mut String,
        id: NodeId,
        indent: usize,
        meta: Option<&PlanMeta>,
        ref_counts: &[u32],
        printed_shared: &mut BTreeSet<NodeId>,
    ) {
        let pad = "  ".repeat(indent);
        let rc = ref_counts.get(id.0 as usize).copied().unwrap_or(1);
        let est_str = meta
            .and_then(|m| m.stats.get(id.0 as usize))
            .map(|s| format!(", est_rows={:.1}", s.est_rows))
            .unwrap_or_default();
        let rc_str = if rc > 1 {
            format!(", refs={rc}")
        } else {
            String::new()
        };

        if rc > 1 && !printed_shared.insert(id) {
            let _ = writeln!(out, "{pad}SharedRef({id})");
            return;
        }

        let fmt_col = |c: ColId| -> String { format!("{c}({})", self.col_info(c).name) };

        match self.node(id) {
            RelNode::Scan {
                table_name,
                cols,
                row_id_range,
                pushed_filters,
                index_hint,
                ..
            } => {
                let col_list: Vec<String> = cols
                    .iter()
                    .map(|(r, c)| format!("{r}->{c}({})", self.col_info(*c).name))
                    .collect();
                let _ = write!(
                    out,
                    "{pad}{id}: Scan [table={table_name}, cols=[{}]",
                    col_list.join(", ")
                );
                if let Some(idx) = index_hint {
                    let _ = write!(
                        out,
                        ", {}={}(eq={}, range=({},{}))",
                        if idx.is_chosen() {
                            "index"
                        } else {
                            "rejected_index"
                        },
                        idx.index_name,
                        idx.keys.columns.len(),
                        idx.keys.lower.is_some(),
                        idx.keys.upper.is_some()
                    );
                    for part in &idx.also {
                        let _ = write!(out, " or {}", part.index_name);
                    }
                }
                if let Some(rr) = row_id_range
                    && (rr.lower.is_some() || rr.upper.is_some())
                {
                    let _ = write!(
                        out,
                        ", row_id_range=({},{})",
                        rr.lower.is_some(),
                        rr.upper.is_some()
                    );
                }
                if !pushed_filters.is_empty() {
                    let (derived, own): (Vec<_>, Vec<_>) =
                        (pushed_filters.iter()).partition(|f| self.derived_filters.contains(f));
                    for (name, filters) in [("filters", own), ("derived", derived)] {
                        if !filters.is_empty() {
                            let fs: Vec<String> = (filters.iter())
                                .map(|f| f.fmt_with_cols(&self.cols))
                                .collect();
                            let _ = write!(out, ", {name}=[{}]", fs.join(" AND "));
                        }
                    }
                }
                let _ = writeln!(out, "{rc_str}{est_str}]");
            }
            RelNode::ViewScan {
                view_name, cols, ..
            } => {
                let col_list: Vec<String> = cols
                    .iter()
                    .map(|(i, c)| format!("v{i}->{}", fmt_col(*c)))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: ViewScan [view={view_name}, cols=[{}]{rc_str}{est_str}]",
                    col_list.join(", ")
                );
            }
            RelNode::Values { cols, rows } => {
                let col_list: Vec<String> = cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Values [cols=[{}], rows={}{rc_str}{est_str}]",
                    col_list.join(", "),
                    rows.len()
                );
            }
            RelNode::Empty { cols } => {
                let col_list: Vec<String> = cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Empty [cols=[{}]{rc_str}{est_str}]",
                    col_list.join(", ")
                );
            }
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                let fn_name = match kind {
                    TableFuncKind::GenerateSeries {
                        with_ordinality, ..
                    } => {
                        if *with_ordinality {
                            "generate_series WITH ORDINALITY"
                        } else {
                            "generate_series"
                        }
                    }
                    TableFuncKind::Unnest { with_ordinality } => {
                        if *with_ordinality {
                            "unnest WITH ORDINALITY"
                        } else {
                            "unnest"
                        }
                    }
                };
                let arg_list: Vec<String> =
                    args.iter().map(|a| a.fmt_with_cols(&self.cols)).collect();
                let col_list: Vec<String> = output_cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: TableFunc [{fn_name}({}) -> [{}]{rc_str}{est_str}]",
                    arg_list.join(", "),
                    col_list.join(", ")
                );
                if let Some(inp) = input {
                    self.fmt_node(out, *inp, indent + 1, meta, ref_counts, printed_shared);
                }
            }
            RelNode::Filter { input, predicates } => {
                let ps: Vec<String> = predicates
                    .iter()
                    .map(|p| p.fmt_with_cols(&self.cols))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Filter [predicates=[{}]{rc_str}{est_str}]",
                    ps.join(" AND ")
                );
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::Project { input, exprs } => {
                let es: Vec<String> = exprs
                    .iter()
                    .map(|(c, e)| format!("{c}:={}", e.fmt_with_cols(&self.cols)))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Project [exprs=[{}]{rc_str}{est_str}]",
                    es.join(", ")
                );
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let cs: Vec<String> = output_cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: UnionAll [out=[{}]{rc_str}{est_str}]",
                    cs.join(", ")
                );
                for &child in inputs {
                    self.fmt_node(out, child, indent + 1, meta, ref_counts, printed_shared);
                }
            }
            RelNode::Negate { input } => {
                let _ = writeln!(out, "{pad}{id}: Negate [{rc_str}{est_str}]");
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::Boundary { input } => {
                let _ = writeln!(out, "{pad}{id}: Boundary [{rc_str}{est_str}]");
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
                range_pred,
                method,
            } => {
                let keys: Vec<String> = eq_keys
                    .iter()
                    .map(|k| {
                        let op = if k.null_safe {
                            "IS NOT DISTINCT FROM"
                        } else {
                            "="
                        };
                        format!(
                            "{} {op} {}",
                            k.left.fmt_with_cols(&self.cols),
                            k.right.fmt_with_cols(&self.cols)
                        )
                    })
                    .collect();
                let _ = write!(out, "{pad}{id}: Join [kind={kind:?}");
                if let Some(mc) = mark_col {
                    let _ = write!(out, ", mark={mc}");
                }
                if !keys.is_empty() {
                    let _ = write!(out, ", eq=[{}]", keys.join(" AND "));
                }
                if let Some(rp) = range_pred {
                    let lt = rp.left_ts.fmt_with_cols(&self.cols);
                    let rt = rp.right_ts.fmt_with_cols(&self.cols);
                    match &rp.mode {
                        RangeJoinMode::Band {
                            lower_offset,
                            lower_inclusive,
                            upper_offset,
                            upper_inclusive,
                            ..
                        } => {
                            let lo_op = if *lower_inclusive { "<=" } else { "<" };
                            let hi_op = if *upper_inclusive { "<=" } else { "<" };
                            let _ = write!(
                                out,
                                ", band=({lt}+{lower_offset}us {lo_op} {rt} {hi_op} {lt}+{upper_offset}us)"
                            );
                        }
                        RangeJoinMode::AsofPredecessor => {
                            let _ = write!(
                                out,
                                ", asof=({lt} >= {rt}, tie=greatest_right_row({} cols))",
                                rp.asof_tie_cols.len()
                            );
                        }
                    }
                }
                if !residual.is_empty() {
                    let rs: Vec<String> = residual
                        .iter()
                        .map(|r| r.fmt_with_cols(&self.cols))
                        .collect();
                    let _ = write!(out, ", residual=[{}]", rs.join(" AND "));
                }
                if let Some(method) = method {
                    let _ = write!(out, ", method={method}");
                }
                let _ = writeln!(out, "{rc_str}{est_str}]");
                self.fmt_node(out, *left, indent + 1, meta, ref_counts, printed_shared);
                self.fmt_node(out, *right, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::MultiwayJoin {
                inputs,
                vars,
                var_predicates,
                residual,
            } => {
                let vs: Vec<String> = vars
                    .iter()
                    .map(|cols| {
                        let names: Vec<String> = cols.iter().map(|&c| fmt_col(c)).collect();
                        format!("{{{}}}", names.join("="))
                    })
                    .collect();
                let _ = write!(
                    out,
                    "{pad}{id}: MultiwayJoin [inputs={}, vars=[{}]",
                    inputs.len(),
                    vs.join(", ")
                );
                for (label, preds) in [("var_predicates", var_predicates), ("residual", residual)] {
                    if !preds.is_empty() {
                        let ps: Vec<String> =
                            preds.iter().map(|r| r.fmt_with_cols(&self.cols)).collect();
                        let _ = write!(out, ", {label}=[{}]", ps.join(" AND "));
                    }
                }
                let _ = writeln!(out, "{rc_str}{est_str}]");
                for &input in inputs {
                    self.fmt_node(out, input, indent + 1, meta, ref_counts, printed_shared);
                }
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                let gs: Vec<String> = group_by.iter().map(|&c| fmt_col(c)).collect();
                let as_: Vec<String> = aggs
                    .iter()
                    .map(|(c, a)| {
                        let args_str = if a.args.is_empty() {
                            "*".to_string()
                        } else {
                            a.args
                                .iter()
                                .map(|e| e.fmt_with_cols(&self.cols))
                                .collect::<Vec<_>>()
                                .join(", ")
                        };
                        let dist = if a.distinct { "DISTINCT " } else { "" };
                        let flt = a
                            .filter
                            .as_ref()
                            .map(|f| format!(" FILTER (WHERE {})", f.fmt_with_cols(&self.cols)))
                            .unwrap_or_default();
                        format!("{c}:={:?}({dist}{args_str}){flt}", a.kind)
                    })
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Aggregate [group_by=[{}], aggs=[{}]{rc_str}{est_str}]",
                    gs.join(", "),
                    as_.join(", ")
                );
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::Distinct { input } => {
                let _ = writeln!(out, "{pad}{id}: Distinct [{rc_str}{est_str}]");
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
                most,
            } => {
                let ps: Vec<String> = partition_by
                    .iter()
                    .map(|p| p.fmt_with_cols(&self.cols))
                    .collect();
                let os: Vec<String> = order_by
                    .iter()
                    .map(|o| {
                        format!(
                            "{} {}",
                            o.expr.fmt_with_cols(&self.cols),
                            if o.asc { "ASC" } else { "DESC" }
                        )
                    })
                    .collect();
                let fs: Vec<String> = funcs
                    .iter()
                    .map(|(c, w)| format!("{c}:={:?} {:?}", w.func, w.frame))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Window [partition=[{}], order=[{}], funcs=[{}]{}{rc_str}{est_str}]",
                    ps.join(", "),
                    os.join(", "),
                    fs.join(", "),
                    match most {
                        Some(most) => format!(", first={}", most.fmt_with_cols(&self.cols)),
                        None => String::new(),
                    }
                );
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                let os: Vec<String> = order_by
                    .iter()
                    .map(|o| {
                        format!(
                            "{} {}",
                            o.expr.fmt_with_cols(&self.cols),
                            if o.asc { "ASC" } else { "DESC" }
                        )
                    })
                    .collect();
                let _ = write!(out, "{pad}{id}: TopK [order=[{}]", os.join(", "));
                if let Some(l) = limit {
                    let _ = write!(out, ", limit={}", l.fmt_with_cols(&self.cols));
                }
                if let Some(o) = offset {
                    let _ = write!(out, ", offset={}", o.fmt_with_cols(&self.cols));
                }
                if let Some(first) = self.first_rows.get(&id) {
                    let _ = write!(out, ", {first}");
                }
                let _ = writeln!(out, "{rc_str}{est_str}]");
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::RecursiveGroup { members } => {
                let summary: Vec<String> = members
                    .iter()
                    .map(|m| {
                        let name = self
                            .cte_names
                            .get(&m.cte_id)
                            .cloned()
                            .unwrap_or_else(|| format!("cte{}", m.cte_id.0));
                        format!("{name} ({})", m.mode)
                    })
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: RecursiveGroup [members=[{}]{rc_str}]",
                    summary.join(", ")
                );
                for m in members {
                    let name = self
                        .cte_names
                        .get(&m.cte_id)
                        .cloned()
                        .unwrap_or_else(|| format!("cte{}", m.cte_id.0));
                    let cs: Vec<String> = m.output_cols.iter().map(|&c| fmt_col(c)).collect();
                    let _ = writeln!(
                        out,
                        "{pad}  Member {name} [cte=cte{}, mode={}, out=[{}]]",
                        m.cte_id.0,
                        m.mode,
                        cs.join(", ")
                    );
                    for &a in &m.anchors {
                        self.fmt_node(out, a, indent + 2, meta, ref_counts, printed_shared);
                    }
                    for &s in &m.steps {
                        self.fmt_node(out, s, indent + 2, meta, ref_counts, printed_shared);
                    }
                }
            }
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                let name = self
                    .cte_names
                    .get(cte_id)
                    .cloned()
                    .unwrap_or_else(|| format!("cte{}", cte_id.0));
                let cs: Vec<String> = cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: RecursiveOutput [cte={name}, group={group}, out=[{}]{rc_str}{est_str}]",
                    cs.join(", ")
                );
                self.fmt_node(out, *group, indent + 1, meta, ref_counts, printed_shared);
            }
            RelNode::RecursiveSelfRef { cte_id, cols, role } => {
                let cs: Vec<String> = cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: RecursiveSelfRef [cte=cte{}, role={role:?}, cols=[{}]{rc_str}{est_str}]",
                    cte_id.0,
                    cs.join(", ")
                );
            }
            RelNode::Apply {
                outer,
                inner,
                kind,
                correlated_cols,
            } => {
                let cs: Vec<String> = correlated_cols.iter().map(|&c| fmt_col(c)).collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Apply [kind={kind:?}, corr=[{}]{rc_str}{est_str}]",
                    cs.join(", ")
                );
                self.fmt_node(out, *outer, indent + 1, meta, ref_counts, printed_shared);
                self.fmt_node(out, *inner, indent + 1, meta, ref_counts, printed_shared);
            }
        }
    }

    /// A CTE id that no recursive CTE of this graph uses.
    pub(crate) fn mint_cte_id(&self) -> CteId {
        let groups = self.nodes.iter().filter_map(|n| match n {
            RelNode::RecursiveGroup { members } => Some(members),
            _ => None,
        });
        let used = groups.flatten().map(|m| m.cte_id);
        let last = used.chain(self.cte_names.keys().copied()).max();
        CteId(last.map_or(0, |c| c.0 + 1))
    }

    /// Partition every step branch of a [`RelNode::RecursiveGroup`] into group-dependent nodes
    /// and maximal independent captured outer inputs (shared by both batch and DBSP lowerers).
    pub fn split_recursive_group(&self, owner: NodeId) -> Result<RecursiveGroupSplit> {
        let RelNode::RecursiveGroup { members } = self.node(owner) else {
            return Err(Error::SqlPlan(format!(
                "split_recursive_group called on non-RecursiveGroup node {owner}"
            )));
        };
        let group_ctes: BTreeSet<CteId> = members.iter().map(|m| m.cte_id).collect();
        let mut group_dependent_set: BTreeSet<NodeId> = BTreeSet::new();
        let mut captured_seen: BTreeSet<NodeId> = BTreeSet::new();
        let mut captured_inputs: Vec<NodeId> = Vec::new();
        let mut member_splits: Vec<Vec<RecursiveStepBranchSplit>> =
            Vec::with_capacity(members.len());

        for m in members {
            let mut branch_splits = Vec::with_capacity(m.steps.len());
            for &step in &m.steps {
                let mut state = vec![0u8; self.nodes.len()];
                let mut step_topo = Vec::new();
                let mut stack = vec![(step, false)];
                while let Some((nid, exit)) = stack.pop() {
                    let idx = nid.0 as usize;
                    if exit {
                        state[idx] = 2;
                        step_topo.push(nid);
                        continue;
                    }
                    match state[idx] {
                        2 => continue,
                        1 => {
                            return Err(Error::SqlPlan(format!(
                                "PlanGraph contains a cycle involving node {nid}"
                            )));
                        }
                        _ => state[idx] = 1,
                    }
                    stack.push((nid, true));
                    for ch in self.node(nid).children().into_iter().rev() {
                        stack.push((ch, false));
                    }
                }

                // The CTEs whose self-reference each node reads, except those of a nested group
                // that the node contains whole. A nested group is part of the step if it reads
                // this group. Its own steps then vary with the nested recursion.
                let mut reads: BTreeMap<NodeId, BTreeSet<CteId>> = BTreeMap::new();
                for &nid in &step_topo {
                    let node = self.node(nid);
                    let mut open: BTreeSet<CteId> = node
                        .children()
                        .iter()
                        .filter_map(|ch| reads.get(ch))
                        .flatten()
                        .copied()
                        .collect();
                    match node {
                        RelNode::RecursiveSelfRef { cte_id, .. } => {
                            open.insert(*cte_id);
                        }
                        RelNode::RecursiveGroup { members } => {
                            members.iter().for_each(|m| {
                                open.remove(&m.cte_id);
                            });
                        }
                        _ => {}
                    }
                    if !open.is_empty() {
                        reads.insert(nid, open);
                    }
                }
                // If this group is itself nested, its step may read the enclosing recursion.
                // That is fixed while this group runs, so it does not make a node dependent.
                let enclosing: BTreeSet<CteId> = reads
                    .get(&step)
                    .into_iter()
                    .flatten()
                    .filter(|c| !group_ctes.contains(c))
                    .copied()
                    .collect();
                reads.retain(|_, open| {
                    open.retain(|c| !enclosing.contains(c));
                    !open.is_empty()
                });
                // Skip the inside of nested groups that do not depend on this one.
                let mut dep_set: BTreeSet<NodeId> = BTreeSet::new();
                let mut todo = vec![step];
                while let Some(nid) = todo.pop() {
                    if reads.contains_key(&nid) && dep_set.insert(nid) {
                        todo.extend(self.node(nid).children());
                    }
                }
                let mut self_leaves = Vec::new();
                let mut dependent_nodes = Vec::new();
                let mut nested_nodes = BTreeSet::new();
                for &nid in step_topo.iter().filter(|n| dep_set.contains(n)) {
                    dependent_nodes.push(nid);
                    if reads[&nid].iter().any(|c| !group_ctes.contains(c))
                        || matches!(self.node(nid), RelNode::RecursiveGroup { .. })
                    {
                        nested_nodes.insert(nid);
                    }
                    if let RelNode::RecursiveSelfRef { cte_id, role, .. } = self.node(nid)
                        && group_ctes.contains(cte_id)
                    {
                        self_leaves.push((nid, *cte_id, *role));
                    }
                }

                let mut branch_captured = Vec::new();
                let mut branch_cap_seen = BTreeSet::new();
                for &nid in &dependent_nodes {
                    for ch in self.node(nid).children() {
                        if !dep_set.contains(&ch) {
                            if branch_cap_seen.insert(ch) {
                                branch_captured.push(ch);
                            }
                            if captured_seen.insert(ch) {
                                captured_inputs.push(ch);
                            }
                        }
                    }
                }
                group_dependent_set.extend(&dep_set);
                branch_splits.push(RecursiveStepBranchSplit {
                    step_root: step,
                    self_leaves,
                    dependent_nodes,
                    dependent_set: dep_set,
                    nested_nodes,
                    captured_inputs: branch_captured,
                });
            }
            member_splits.push(branch_splits);
        }

        Ok(RecursiveGroupSplit {
            group_ctes,
            member_splits,
            dependent_set: group_dependent_set,
            captured_inputs,
        })
    }

    /// Give every recursive member that has several anchors a single `UnionAll` anchor over
    /// them.
    ///
    /// The DBSP lowering evaluates one anchor per member. Lowering already coerced every anchor
    /// to the member's column types, so the union matches columns by position.
    pub fn merge_recursive_anchors(&mut self) -> Result<()> {
        let schemas = self.compute_output_schemas()?;
        for id in self.topological_order()? {
            let RelNode::RecursiveGroup { members } = self.node(id) else {
                continue;
            };
            let multi: Vec<(usize, Vec<NodeId>)> = members
                .iter()
                .enumerate()
                .filter(|(_, m)| m.anchors.len() > 1)
                .map(|(i, m)| (i, m.anchors.clone()))
                .collect();
            for (member_idx, anchors) in multi {
                let first = &schemas[anchors[0].0 as usize];
                let mut output_cols = Vec::with_capacity(first.len());
                for (pos, &col) in first.iter().enumerate() {
                    let info = self.col_info(col).clone();
                    let mut nullable = false;
                    for anchor in &anchors {
                        let other = schemas[anchor.0 as usize]
                            .get(pos)
                            .map(|&c| self.col_info(c));
                        match other {
                            Some(o) if o.data_type == info.data_type => nullable |= o.nullable,
                            _ => {
                                return Err(Error::SqlPlan(format!(
                                    "internal error: anchors of a recursive CTE differ in column {}",
                                    pos + 1
                                )));
                            }
                        }
                    }
                    output_cols.push(self.mint_col(info.name, info.data_type, nullable));
                }
                if anchors
                    .iter()
                    .any(|a| schemas[a.0 as usize].len() != output_cols.len())
                {
                    return Err(Error::SqlPlan(
                        "internal error: anchors of a recursive CTE differ in width".into(),
                    ));
                }
                let union = self.add_node(RelNode::UnionAll {
                    inputs: anchors,
                    output_cols,
                });
                if let RelNode::RecursiveGroup { members } = self.node_mut(id) {
                    members[member_idx].anchors = vec![union];
                }
            }
        }
        Ok(())
    }

    /// Return the set of all nodes inside every `RecursiveGroup`'s steps that depend on any
    /// member of that group. Outer lowerers skip these nodes and lower them inside the
    /// recursive operator instead.
    pub fn all_recursive_dependent_nodes(&self) -> Result<BTreeSet<NodeId>> {
        let mut out = BTreeSet::new();
        for nid in self.topological_order()? {
            if matches!(self.node(nid), RelNode::RecursiveGroup { .. }) {
                let split = self.split_recursive_group(nid)?;
                out.extend(split.dependent_set);
            }
        }
        Ok(out)
    }
}

/// Partition of a single step branch inside a [`RelNode::RecursiveGroup`].
#[derive(Debug, Clone)]
pub struct RecursiveStepBranchSplit {
    pub step_root: NodeId,
    /// `(leaf_node_id, target_cte_id, role)` in deterministic bottom-up order.
    pub self_leaves: Vec<(NodeId, CteId, RecursiveSelfRole)>,
    /// Group-dependent nodes inside this step branch in bottom-up topological order.
    pub dependent_nodes: Vec<NodeId>,
    pub dependent_set: BTreeSet<NodeId>,
    /// Dependent nodes of recursive groups nested in this step, which run inside those groups.
    pub nested_nodes: BTreeSet<NodeId>,
    /// Maximal independent children referenced by `dependent_nodes` in this branch.
    pub captured_inputs: Vec<NodeId>,
}

impl RecursiveStepBranchSplit {
    /// Disjoint product-rule variants in leaf order, shared by batch and DBSP.
    pub(crate) fn variants(&self, keyed: bool) -> Vec<Vec<(NodeId, CteId, RecursiveSelfRole)>> {
        if keyed {
            return vec![self.self_leaves.clone()];
        }
        (0..self.self_leaves.len().max(1))
            .map(|pivot| {
                self.self_leaves
                    .iter()
                    .enumerate()
                    .map(|(i, &(leaf, cte, _))| {
                        let role = match i.cmp(&pivot) {
                            std::cmp::Ordering::Less => RecursiveSelfRole::New,
                            std::cmp::Ordering::Equal => RecursiveSelfRole::Delta,
                            std::cmp::Ordering::Greater => RecursiveSelfRole::Old,
                        };
                        (leaf, cte, role)
                    })
                    .collect()
            })
            .collect()
    }
}

/// Partition of a [`RelNode::RecursiveGroup`]'s step subgraphs across all members.
#[derive(Debug, Clone)]
pub struct RecursiveGroupSplit {
    pub group_ctes: BTreeSet<CteId>,
    /// Indexed by `[member_idx][branch_idx]`.
    pub member_splits: Vec<Vec<RecursiveStepBranchSplit>>,
    pub dependent_set: BTreeSet<NodeId>,
    /// Deduplicated maximal independent outer inputs referenced by any step branch in the group.
    pub captured_inputs: Vec<NodeId>,
}

impl Default for PlanGraph {
    fn default() -> Self {
        Self::new()
    }
}

#[test]
fn udf_expression_equality_respects_call_sites_and_signed_zero() {
    use crate::exec::udf::{FunctionId, ResolvedUdf, Signature, UdfCall, recording::Recorder};
    use std::sync::Arc;

    let implementation = Arc::new(Recorder::default());
    let call = |immutable, value| MirExpr::Udf {
        func: UdfCall(Arc::new(ResolvedUdf {
            id: FunctionId(1),
            name: "identity".into(),
            signature: Signature::new(&[DataType::Float64], DataType::Float64).unwrap(),
            immutable,
            implementation: implementation.clone(),
        })),
        args: vec![MirExpr::Literal(Value::Float64(value))],
    };
    let volatile = call(false, 0.0);
    assert_eq!(volatile, volatile.clone());
    assert_ne!(volatile, call(false, 0.0));
    assert_eq!(call(true, 0.0), call(true, 0.0));
    assert_ne!(call(true, 0.0), call(true, -0.0));
}
