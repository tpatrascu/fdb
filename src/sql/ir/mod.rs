//! Arena-based Logical DAG IR (`PlanGraph`) with globally unique `ColId`s and Z-set algebra.

pub mod lower;
pub mod validate;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};

use crate::error::{Error, Result};
use crate::sql::binder::{AggKind, JoinKind, WindowFrameSpec, WindowFuncKind};
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, UnaryOp, collect_bound_chain, fold_balanced_bound,
};
use crate::sql::types::{format_value, promote_numeric_type, value_data_type};
use crate::types::{DataType, IndexId, TableId, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u32);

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
#[derive(Debug, Clone, PartialEq)]
pub enum MirExpr {
    Col(ColId),
    Param {
        index: usize,
    },
    Literal(Value),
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
        match self {
            MirExpr::Col(c) => {
                out.insert(*c);
            }
            MirExpr::Param { .. } | MirExpr::Literal(_) => {}
            MirExpr::Unary { expr, .. }
            | MirExpr::IsNull(expr)
            | MirExpr::IsNotNull(expr)
            | MirExpr::Cast { expr, .. } => expr.collect_cols(out),
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                for item in collect_mir_chain(left, right, *op) {
                    item.collect_cols(out);
                }
            }
            MirExpr::Binary { left, right, .. } => {
                left.collect_cols(out);
                right.collect_cols(out);
            }
            MirExpr::Between {
                expr, low, high, ..
            } => {
                expr.collect_cols(out);
                low.collect_cols(out);
                high.collect_cols(out);
            }
            MirExpr::InList { expr, list, .. } => {
                expr.collect_cols(out);
                for item in list {
                    item.collect_cols(out);
                }
            }
            MirExpr::Like { expr, pattern, .. } => {
                expr.collect_cols(out);
                pattern.collect_cols(out);
            }
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand {
                    op.collect_cols(out);
                }
                for (w, t) in when_then {
                    w.collect_cols(out);
                    t.collect_cols(out);
                }
                if let Some(e) = else_expr {
                    e.collect_cols(out);
                }
            }
            MirExpr::ScalarFunc { args, .. } => {
                for a in args {
                    a.collect_cols(out);
                }
            }
        }
    }

    pub fn has_params(&self) -> bool {
        match self {
            MirExpr::Param { .. } => true,
            MirExpr::Col(_) | MirExpr::Literal(_) => false,
            MirExpr::Unary { expr, .. }
            | MirExpr::IsNull(expr)
            | MirExpr::IsNotNull(expr)
            | MirExpr::Cast { expr, .. } => expr.has_params(),
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_mir_chain(left, right, *op)
                .into_iter()
                .any(MirExpr::has_params),
            MirExpr::Binary { left, right, .. } => left.has_params() || right.has_params(),
            MirExpr::Between {
                expr, low, high, ..
            } => expr.has_params() || low.has_params() || high.has_params(),
            MirExpr::InList { expr, list, .. } => {
                expr.has_params() || list.iter().any(MirExpr::has_params)
            }
            MirExpr::Like { expr, pattern, .. } => expr.has_params() || pattern.has_params(),
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand.as_deref().is_some_and(MirExpr::has_params)
                    || when_then
                        .iter()
                        .any(|(w, t)| w.has_params() || t.has_params())
                    || else_expr.as_deref().is_some_and(MirExpr::has_params)
            }
            MirExpr::ScalarFunc { args, .. } => args.iter().any(MirExpr::has_params),
        }
    }

    pub fn has_cols(&self) -> bool {
        let mut s = BTreeSet::new();
        self.collect_cols(&mut s);
        !s.is_empty()
    }

    pub fn inferred_type(&self, cols: &[ColInfo]) -> Option<DataType> {
        match self {
            MirExpr::Col(c) => cols.get(c.0 as usize).map(|ci| ci.data_type),
            MirExpr::Param { .. } => None,
            MirExpr::Literal(v) => value_data_type(v),
            MirExpr::Unary {
                op: UnaryOp::Not, ..
            } => Some(DataType::Bool),
            MirExpr::Unary { expr, .. } => expr.inferred_type(cols),
            MirExpr::Binary { op, left, right } => match op {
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
                    match (left.inferred_type(cols), right.inferred_type(cols)) {
                        (Some(a), Some(b)) => promote_numeric_type(a, b),
                        (Some(t), None) | (None, Some(t)) => Some(t),
                        (None, None) => None,
                    }
                }
            },
            MirExpr::IsNull(_)
            | MirExpr::IsNotNull(_)
            | MirExpr::Between { .. }
            | MirExpr::InList { .. }
            | MirExpr::Like { .. } => Some(DataType::Bool),
            MirExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                for (_, then_e) in when_then {
                    if let Some(t) = then_e.inferred_type(cols) {
                        return Some(t);
                    }
                }
                else_expr.as_deref().and_then(|e| e.inferred_type(cols))
            }
            MirExpr::Cast { target, .. } => Some(*target),
            MirExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Lower
                | ScalarFunc::Upper
                | ScalarFunc::Substring
                | ScalarFunc::Trim
                | ScalarFunc::Concat => Some(DataType::VarChar),
                ScalarFunc::Length => Some(DataType::Int64),
                ScalarFunc::Coalesce => args.iter().find_map(|a| a.inferred_type(cols)),
                ScalarFunc::NullIf | ScalarFunc::Abs => {
                    args.first().and_then(|a| a.inferred_type(cols))
                }
            },
        }
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> MirExpr {
        match self {
            MirExpr::Col(c) => MirExpr::Col(map.get(c).copied().unwrap_or(*c)),
            MirExpr::Param { index } => MirExpr::Param { index: *index },
            MirExpr::Literal(v) => MirExpr::Literal(v.clone()),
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
            MirExpr::ScalarFunc { func, args } => MirExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(|a| a.remap_cols(map)).collect(),
            },
        }
    }

    pub fn substitute(&self, map: &BTreeMap<ColId, MirExpr>) -> MirExpr {
        match self {
            MirExpr::Col(c) => map.get(c).cloned().unwrap_or(MirExpr::Col(*c)),
            MirExpr::Param { index } => MirExpr::Param { index: *index },
            MirExpr::Literal(v) => MirExpr::Literal(v.clone()),
            MirExpr::Unary { op, expr } => MirExpr::Unary {
                op: *op,
                expr: Box::new(expr.substitute(map)),
            },
            MirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let items = collect_mir_chain(left, right, *op)
                    .into_iter()
                    .map(|e| e.substitute(map))
                    .collect();
                fold_balanced_mir(items, *op)
            }
            MirExpr::Binary { left, op, right } => MirExpr::Binary {
                left: Box::new(left.substitute(map)),
                op: *op,
                right: Box::new(right.substitute(map)),
            },
            MirExpr::IsNull(e) => MirExpr::IsNull(Box::new(e.substitute(map))),
            MirExpr::IsNotNull(e) => MirExpr::IsNotNull(Box::new(e.substitute(map))),
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => MirExpr::Between {
                expr: Box::new(expr.substitute(map)),
                low: Box::new(low.substitute(map)),
                high: Box::new(high.substitute(map)),
                negated: *negated,
            },
            MirExpr::InList {
                expr,
                list,
                negated,
            } => MirExpr::InList {
                expr: Box::new(expr.substitute(map)),
                list: list.iter().map(|e| e.substitute(map)).collect(),
                negated: *negated,
            },
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => MirExpr::Like {
                expr: Box::new(expr.substitute(map)),
                pattern: Box::new(pattern.substitute(map)),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => MirExpr::Case {
                operand: operand.as_ref().map(|o| Box::new(o.substitute(map))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (w.substitute(map), t.substitute(map)))
                    .collect(),
                else_expr: else_expr.as_ref().map(|e| Box::new(e.substitute(map))),
            },
            MirExpr::Cast { expr, target } => MirExpr::Cast {
                expr: Box::new(expr.substitute(map)),
                target: *target,
            },
            MirExpr::ScalarFunc { func, args } => MirExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(|a| a.substitute(map)).collect(),
            },
        }
    }

    /// Lower a `MirExpr` to a positional `BoundExpr` using `col_slots` (`ColId -> slot`).
    pub fn to_bound_expr(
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
            MirExpr::Param { index } => BoundExpr::Param { index: *index },
            MirExpr::Literal(v) => BoundExpr::Literal(v.clone()),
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
        Ok(match expr {
            BoundExpr::ColumnRef { name, .. } => {
                return Err(Error::SqlPlan(format!(
                    "unexpected column reference '{name}' in constant expression"
                )));
            }
            BoundExpr::Param { index } => MirExpr::Param { index: *index },
            BoundExpr::Literal(v) => MirExpr::Literal(v.clone()),
            BoundExpr::Unary { op, expr } => MirExpr::Unary {
                op: *op,
                expr: Box::new(Self::from_bound_expr_no_cols(expr)?),
            },
            BoundExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_bound_chain(left, right, *op);
                let mut mirs = Vec::with_capacity(chain.len());
                for item in chain {
                    mirs.push(Self::from_bound_expr_no_cols(item)?);
                }
                fold_balanced_mir(mirs, *op)
            }
            BoundExpr::Binary { left, op, right } => MirExpr::Binary {
                left: Box::new(Self::from_bound_expr_no_cols(left)?),
                op: *op,
                right: Box::new(Self::from_bound_expr_no_cols(right)?),
            },
            BoundExpr::IsNull(e) => MirExpr::IsNull(Box::new(Self::from_bound_expr_no_cols(e)?)),
            BoundExpr::IsNotNull(e) => {
                MirExpr::IsNotNull(Box::new(Self::from_bound_expr_no_cols(e)?))
            }
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => MirExpr::Between {
                expr: Box::new(Self::from_bound_expr_no_cols(expr)?),
                low: Box::new(Self::from_bound_expr_no_cols(low)?),
                high: Box::new(Self::from_bound_expr_no_cols(high)?),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    out.push(Self::from_bound_expr_no_cols(item)?);
                }
                MirExpr::InList {
                    expr: Box::new(Self::from_bound_expr_no_cols(expr)?),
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
                expr: Box::new(Self::from_bound_expr_no_cols(expr)?),
                pattern: Box::new(Self::from_bound_expr_no_cols(pattern)?),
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
                    .map(|o| Self::from_bound_expr_no_cols(o).map(Box::new))
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((
                        Self::from_bound_expr_no_cols(w)?,
                        Self::from_bound_expr_no_cols(t)?,
                    ));
                }
                let else_expr = else_expr
                    .as_ref()
                    .map(|e| Self::from_bound_expr_no_cols(e).map(Box::new))
                    .transpose()?;
                MirExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            BoundExpr::Cast { expr, target } => MirExpr::Cast {
                expr: Box::new(Self::from_bound_expr_no_cols(expr)?),
                target: *target,
            },
            BoundExpr::ScalarFunc { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(Self::from_bound_expr_no_cols(a)?);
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
        match self {
            MirExpr::Col(c) => {
                if let Some(ci) = cols.get(c.0 as usize) {
                    format!("{c}({})", ci.name)
                } else {
                    c.to_string()
                }
            }
            MirExpr::Param { index } => format!("${}", index + 1),
            MirExpr::Literal(v) => match v {
                Value::VarChar(s) => format!("'{s}'"),
                _ => format_value(v),
            },
            MirExpr::Unary { op, expr } => {
                let e = expr.fmt_with_cols(cols);
                match op {
                    UnaryOp::Neg => format!("-({e})"),
                    UnaryOp::Pos => format!("+({e})"),
                    UnaryOp::Not => format!("NOT ({e})"),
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
    pub arg: Option<MirExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

impl MirAggExpr {
    pub fn collect_cols(&self, out: &mut BTreeSet<ColId>) {
        if let Some(ref a) = self.arg {
            a.collect_cols(out);
        }
    }

    pub fn remap_cols(&self, map: &BTreeMap<ColId, ColId>) -> Self {
        Self {
            kind: self.kind,
            arg: self.arg.as_ref().map(|a| a.remap_cols(map)),
            distinct: self.distinct,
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

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MirRowIdBounds {
    pub lower: Option<(MirExpr, bool)>,
    pub upper: Option<(MirExpr, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IndexAccessPath {
    pub index_id: IndexId,
    pub index_name: String,
    pub is_unique: bool,
    pub key_col_types: Vec<DataType>,
    pub eq_prefix: Vec<MirExpr>,
    pub range_lower: Option<(MirExpr, bool)>,
    pub range_upper: Option<(MirExpr, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApplyKind {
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

    // --- Bilinear ---
    Join {
        left: NodeId,
        right: NodeId,
        kind: JoinKind,
        /// For `JoinKind::Mark`, the minted output boolean `ColId`.
        mark_col: Option<ColId>,
        eq_keys: Vec<JoinEqKey>,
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
    },
    TopK {
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: Option<MirExpr>,
        offset: Option<MirExpr>,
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
            | RelNode::Empty { .. } => Vec::new(),
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Negate { input }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. }
            | RelNode::TopK { input, .. } => vec![*input],
            RelNode::UnionAll { inputs, .. } => inputs.clone(),
            RelNode::Join { left, right, .. } => vec![*left, *right],
            RelNode::Apply { outer, inner, .. } => vec![*outer, *inner],
        }
    }

    pub fn replace_child(&mut self, old: NodeId, new: NodeId) {
        match self {
            RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Values { .. }
            | RelNode::Empty { .. } => {}
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Negate { input }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. }
            | RelNode::TopK { input, .. } => {
                if *input == old {
                    *input = new;
                }
            }
            RelNode::UnionAll { inputs, .. } => {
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

/// How a plan node would behave under incremental (DBSP) maintenance.
///
/// **Advisory plan metadata with no consumer today.** Nothing in `src/` reads
/// [`PlanMeta::dbsp_compat`]; it is computed by `opt::stats::compute_meta` so `EXPLAIN`-style
/// introspection and a future incremental-view planner have it, and that is all. In particular
/// `BatchOnly` does **not** reject anything.
///
/// The gate that actually refuses an unmaintainable materialized view lives one level up, in
/// `sql::views::create_dbsp_materialized_view`, and works on **HIR** -- e.g. the
/// "CREATE MATERIALIZED VIEW WHERE clause cannot reference system columns" check and its
/// siblings for group keys and aggregates. That path never builds a [`PlanGraph`], so it never
/// sees these values. Do not assume a `BatchOnly` marking blocks view registration, and do not
/// relax an HIR check on the strength of one.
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
    /// Per-node DBSP compatibility classification. See [`DbspCompat`]: this is advisory
    /// metadata, it has no reader in `src/` today, and it gates nothing.
    pub dbsp_compat: Vec<DbspCompat>,
}

#[derive(Debug, Clone)]
pub struct PlanGraph {
    pub nodes: Vec<RelNode>,
    pub cols: Vec<ColInfo>,
    pub root: NodeId,
    /// Ordered final output columns (preserving SQL SELECT projection order & aliases).
    pub output_cols: Vec<ColId>,
}

impl PlanGraph {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            cols: Vec::new(),
            root: NodeId(0),
            output_cols: Vec::new(),
        }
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

        fn dfs(
            graph: &PlanGraph,
            u: NodeId,
            state: &mut [u8],
            order: &mut Vec<NodeId>,
        ) -> Result<()> {
            let idx = u.0 as usize;
            if idx >= graph.nodes.len() {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph node {u} out of bounds (len={})",
                    graph.nodes.len()
                )));
            }
            if state[idx] == 1 {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph contains a cycle involving node {u}"
                )));
            }
            if state[idx] == 2 {
                return Ok(());
            }
            state[idx] = 1;
            for child in graph.nodes[idx].children() {
                dfs(graph, child, state, order)?;
            }
            state[idx] = 2;
            order.push(u);
            Ok(())
        }

        dfs(self, self.root, &mut state, &mut order)?;
        Ok(order)
    }

    /// Compute parent reference counts across all reachable nodes (root gets +1).
    pub fn compute_ref_counts(&self) -> Vec<u32> {
        let mut counts = vec![0u32; self.nodes.len()];
        let Ok(order) = self.topological_order() else {
            return counts;
        };
        if (self.root.0 as usize) < counts.len() {
            counts[self.root.0 as usize] = 1;
        }
        for id in order {
            for child in self.nodes[id.0 as usize].children() {
                if (child.0 as usize) < counts.len() {
                    counts[child.0 as usize] += 1;
                }
            }
        }
        counts
    }

    /// Compute the exact output `ColId` list for every node in topological order.
    pub fn compute_output_schemas(&self) -> Result<Vec<Vec<ColId>>> {
        let mut schemas: Vec<Vec<ColId>> = vec![Vec::new(); self.nodes.len()];
        let order = self.topological_order()?;
        for id in order {
            let out = match &self.nodes[id.0 as usize] {
                RelNode::Scan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
                RelNode::ViewScan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
                RelNode::Values { cols, .. } | RelNode::Empty { cols } => cols.clone(),
                RelNode::Filter { input, .. }
                | RelNode::Negate { input }
                | RelNode::Distinct { input }
                | RelNode::TopK { input, .. } => schemas[input.0 as usize].clone(),
                RelNode::Project { exprs, .. } => exprs.iter().map(|(c, _)| *c).collect(),
                RelNode::UnionAll { output_cols, .. } => output_cols.clone(),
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
                    JoinKind::Inner | JoinKind::Left | JoinKind::Cross | JoinKind::Single => {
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
                    ApplyKind::Left => {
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
        Ok(schemas)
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
                | RelNode::Empty { .. } => {}
                RelNode::Filter { input, .. }
                | RelNode::Project { input, .. }
                | RelNode::Negate { input }
                | RelNode::Aggregate { input, .. }
                | RelNode::Distinct { input }
                | RelNode::Window { input, .. }
                | RelNode::TopK { input, .. } => {
                    *input = id_map[input.0 as usize].unwrap();
                }
                RelNode::UnionAll { inputs, .. } => {
                    for i in inputs {
                        *i = id_map[i.0 as usize].unwrap();
                    }
                }
                RelNode::Join { left, right, .. } => {
                    *left = id_map[left.0 as usize].unwrap();
                    *right = id_map[right.0 as usize].unwrap();
                }
                RelNode::Apply { outer, inner, .. } => {
                    *outer = id_map[outer.0 as usize].unwrap();
                    *inner = id_map[inner.0 as usize].unwrap();
                }
            }
        }
        self.root = id_map[self.root.0 as usize].unwrap();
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
                        ", index={}(eq={}, range=({},{}))",
                        idx.index_name,
                        idx.eq_prefix.len(),
                        idx.range_lower.is_some(),
                        idx.range_upper.is_some()
                    );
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
                    let fs: Vec<String> = pushed_filters
                        .iter()
                        .map(|f| f.fmt_with_cols(&self.cols))
                        .collect();
                    let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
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
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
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
                if !residual.is_empty() {
                    let rs: Vec<String> = residual
                        .iter()
                        .map(|r| r.fmt_with_cols(&self.cols))
                        .collect();
                    let _ = write!(out, ", residual=[{}]", rs.join(" AND "));
                }
                let _ = writeln!(out, "{rc_str}{est_str}]");
                self.fmt_node(out, *left, indent + 1, meta, ref_counts, printed_shared);
                self.fmt_node(out, *right, indent + 1, meta, ref_counts, printed_shared);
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
                        let arg = a
                            .arg
                            .as_ref()
                            .map(|e| e.fmt_with_cols(&self.cols))
                            .unwrap_or_else(|| "*".into());
                        let dist = if a.distinct { "DISTINCT " } else { "" };
                        format!("{c}:={:?}({dist}{arg})", a.kind)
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
                    .map(|(c, w)| format!("{c}:={:?}", w.func))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}{id}: Window [partition=[{}], order=[{}], funcs=[{}]{rc_str}{est_str}]",
                    ps.join(", "),
                    os.join(", "),
                    fs.join(", ")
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
                let _ = writeln!(out, "{rc_str}{est_str}]");
                self.fmt_node(out, *input, indent + 1, meta, ref_counts, printed_shared);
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
}

impl Default for PlanGraph {
    fn default() -> Self {
        Self::new()
    }
}
