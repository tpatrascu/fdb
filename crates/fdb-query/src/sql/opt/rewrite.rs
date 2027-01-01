//! Phase 2: Fixed-point logical rewrites over `PlanGraph`:
//! - Expression simplification & safe constant folding
//! - CNF predicate pushdown (including null-rejecting `Left -> Inner` conversion)
//! - Top-down `ColId` dead-column pruning (unioning liveness across shared DAG nodes)
//! - Redundant operator elimination & `Empty` propagation

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::exec::join_core::{Comparison, resolve_join_key_pair};
use crate::sql::binder::{AggKind, JoinKind};
use crate::sql::expr::{BinaryOp, ScalarFunc, UnaryOp, eval_expr};
use crate::sql::ir::lower::try_extract_join_eq_key;
use crate::sql::ir::{
    ApplyKind, ColId, ColInfo, MirAggExpr, MirExpr, NodeId, PlanGraph, PlanMeta, RangeJoinMode,
    RangeJoinPred, RelNode, Shape, collect_mir_chain, fold_balanced_mir,
};
use crate::sql::opt::stats::is_unique_on;
use crate::types::{DataType, Value};

/// `COUNT(x)` of a column that is never NULL counts rows, so it is `COUNT(*)` (preserving any
/// `FILTER`). The argument then leaves the live columns, and a count no longer decodes or gathers
/// its payload.
fn simplify_count(agg: &mut MirAggExpr, cols: &[ColInfo]) -> bool {
    let never_null = match agg.args.first() {
        Some(MirExpr::Col(c)) => !cols[c.0 as usize].nullable,
        Some(MirExpr::Literal(v)) => !matches!(v, Value::Null),
        Some(MirExpr::Duration(_)) => true,
        _ => false,
    };
    if agg.kind != AggKind::Count || agg.distinct || !never_null {
        return false;
    }
    agg.kind = AggKind::CountStar;
    agg.args.clear();
    true
}

/// Pass 2a: Simplify expressions & fold pure constants (never folding expressions that error).
pub fn simplify_exprs(graph: &mut PlanGraph) -> bool {
    let cols = graph.cols.clone();
    let mut changed = false;

    for node in &mut graph.nodes {
        match node {
            RelNode::Scan {
                pushed_filters,
                row_id_range,
                ..
            } => {
                changed |= simplify_pred_list(pushed_filters, &cols);
                if let Some(rr) = row_id_range {
                    if let Some((ref mut e, _)) = rr.lower {
                        changed |= simplify_expr_in_place(e, &cols);
                    }
                    if let Some((ref mut e, _)) = rr.upper {
                        changed |= simplify_expr_in_place(e, &cols);
                    }
                }
            }
            RelNode::Values { rows, .. } => {
                for r in rows {
                    for e in r {
                        changed |= simplify_expr_in_place(e, &cols);
                    }
                }
            }
            RelNode::TableFunc { args, .. } => {
                for a in args {
                    changed |= simplify_expr_in_place(a, &cols);
                }
            }
            RelNode::Filter { predicates, .. } => {
                changed |= simplify_pred_list(predicates, &cols);
            }
            RelNode::Project { exprs, .. } => {
                for (_, e) in exprs {
                    changed |= simplify_expr_in_place(e, &cols);
                }
            }
            RelNode::Join {
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                for k in eq_keys {
                    changed |= simplify_expr_in_place(&mut k.left, &cols);
                    changed |= simplify_expr_in_place(&mut k.right, &cols);
                }
                changed |= simplify_pred_list(residual, &cols);
                if let Some(rp) = range_pred {
                    changed |= simplify_expr_in_place(&mut rp.left_ts, &cols);
                    changed |= simplify_expr_in_place(&mut rp.right_ts, &cols);
                }
            }
            RelNode::MultiwayJoin {
                var_predicates,
                residual,
                ..
            } => {
                changed |= simplify_pred_list(var_predicates, &cols);
                changed |= simplify_pred_list(residual, &cols);
            }
            RelNode::Aggregate { aggs, .. } => {
                for (_, a) in aggs {
                    for arg in &mut a.args {
                        changed |= simplify_expr_in_place(arg, &cols);
                    }
                    if let Some(ref mut flt) = a.filter {
                        changed |= simplify_expr_in_place(flt, &cols);
                    }
                    for o in &mut a.order_by {
                        changed |= simplify_expr_in_place(&mut o.expr, &cols);
                    }
                    changed |= simplify_count(a, &cols);
                }
            }
            RelNode::Window {
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                for p in partition_by {
                    changed |= simplify_expr_in_place(p, &cols);
                }
                for o in order_by {
                    // The offsets of a RANGE need the type, which a bare NULL does not have.
                    let typed_null = matches!(&o.expr, MirExpr::Cast { expr, .. }
                        if matches!(**expr, MirExpr::Literal(Value::Null)));
                    if !typed_null {
                        let data_type = o.expr.inferred_type(&cols);
                        changed |= simplify_expr_in_place(&mut o.expr, &cols);
                        if let (MirExpr::Literal(Value::Null), Some(target)) = (&o.expr, data_type)
                        {
                            o.expr = MirExpr::Cast {
                                expr: Box::new(MirExpr::Literal(Value::Null)),
                                target,
                            };
                        }
                    }
                }
                for (_, f) in funcs {
                    for a in &mut f.args {
                        changed |= simplify_expr_in_place(a, &cols);
                    }
                }
            }
            RelNode::TopK {
                order_by,
                limit,
                offset,
                ..
            } => {
                for o in order_by {
                    changed |= simplify_expr_in_place(&mut o.expr, &cols);
                }
                if let Some(l) = limit {
                    changed |= simplify_expr_in_place(l, &cols);
                }
                if let Some(o) = offset {
                    changed |= simplify_expr_in_place(o, &cols);
                }
            }
            RelNode::ViewScan { .. }
            | RelNode::Empty { .. }
            | RelNode::UnionAll { .. }
            | RelNode::Negate { .. }
            | RelNode::Boundary { .. }
            | RelNode::Distinct { .. }
            | RelNode::RecursiveGroup { .. }
            | RelNode::RecursiveOutput { .. }
            | RelNode::RecursiveSelfRef { .. }
            | RelNode::Apply { .. } => {}
        }
    }

    changed
}

// A later false conjunct cannot erase a preceding volatile call.
fn rejects_all_rows(predicates: &[MirExpr]) -> bool {
    predicates
        .iter()
        .take_while(|p| !p.is_non_deterministic())
        .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null)))
}

fn simplify_pred_list(preds: &mut Vec<MirExpr>, cols: &[ColInfo]) -> bool {
    let orig = preds.clone();
    let mut flat = Vec::with_capacity(preds.len());
    for mut p in preds.drain(..) {
        simplify_expr_in_place(&mut p, cols);
        for conj in MirExpr::split_conjuncts(p) {
            if matches!(conj, MirExpr::Literal(Value::Bool(true))) {
                continue;
            }
            if !flat.contains(&conj) {
                flat.push(conj);
            }
        }
    }
    if rejects_all_rows(&flat) {
        flat = vec![MirExpr::Literal(Value::Bool(false))];
    }
    *preds = flat;
    *preds != orig
}

/// Pass 2a, for queries only: `(a AND b) OR (a AND c)` becomes `a AND (b OR c)`. An index, a join or
/// a scan can then use `a`. Views keep the circuits that they have.
pub fn factor_common_conditions(graph: &mut PlanGraph) -> bool {
    let cols = &graph.cols;
    let mut changed = false;
    for node in &mut graph.nodes {
        let (RelNode::Scan {
            pushed_filters: predicates,
            ..
        }
        | RelNode::Filter { predicates, .. }
        | RelNode::Join {
            residual: predicates,
            ..
        }) = node
        else {
            continue;
        };
        for at in (0..predicates.len()).rev() {
            if let Some(factored) = common_conditions(&predicates[at], cols) {
                predicates.splice(at..=at, factored);
                changed = true;
            }
        }
    }
    changed
}

/// `None` if the parts of `expr`, which are joined by `OR`, have no condition in common.
fn common_conditions(expr: &MirExpr, cols: &[ColInfo]) -> Option<Vec<MirExpr>> {
    const MOST_CONDITIONS: usize = 256;
    let MirExpr::Binary {
        left,
        op: BinaryOp::Or,
        right,
    } = expr
    else {
        return None;
    };
    let parts = collect_mir_chain(left, right, BinaryOp::Or);
    if parts.len() > MOST_CONDITIONS {
        return None;
    }
    let mut parts: Vec<_> = (parts.into_iter())
        .map(|part| MirExpr::split_conjuncts(part.clone()))
        .collect();
    if parts.iter().map(Vec::len).sum::<usize>() > MOST_CONDITIONS {
        return None;
    }
    let mut common = Vec::new();
    let mut at = 0;
    while let Some(condition) = parts[0].get(at) {
        // Evaluated first from now on. If it can fail, it already has to be the first one in each
        // part. Otherwise it would fail for rows that another condition kept away from it.
        let is_common = match is_infallible_pred(condition, cols) {
            true => parts.iter().all(|part| part.contains(condition)),
            false => {
                !condition.is_non_deterministic()
                    && parts.iter().all(|part| part.first() == Some(condition))
            }
        };
        if !is_common {
            at += 1;
            continue;
        }
        let condition = condition.clone();
        for part in &mut parts {
            part.retain(|other| *other != condition);
        }
        common.push(condition);
    }
    if common.is_empty() {
        return None;
    }
    // `a OR (a AND b)` is `a`.
    if parts.iter().all(|part| !part.is_empty()) {
        let join = |op| {
            move |left, right| MirExpr::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            }
        };
        let parts = (parts.into_iter()).filter_map(|p| p.into_iter().reduce(join(BinaryOp::And)));
        common.extend(parts.reduce(join(BinaryOp::Or)));
    }
    Some(common)
}

pub fn simplify_expr_in_place(expr: &mut MirExpr, cols: &[ColInfo]) -> bool {
    let before = expr.clone();
    *expr = simplify_expr(expr.clone(), cols);
    *expr != before
}

fn simplify_expr(expr: MirExpr, cols: &[ColInfo]) -> MirExpr {
    crate::stack::guarded(|| simplify_expr_node(expr, cols))
}

fn simplify_expr_node(expr: MirExpr, cols: &[ColInfo]) -> MirExpr {
    // Bottom-up simplify children first.
    let simplified = match expr {
        MirExpr::Col(_) | MirExpr::Param { .. } | MirExpr::Literal(_) | MirExpr::Duration(_) => {
            return expr;
        }
        MirExpr::Unary { op, expr: inner } => {
            let inner = simplify_expr(*inner, cols);
            match (op, inner) {
                (UnaryOp::Pos, e) => e,
                (
                    UnaryOp::Not,
                    MirExpr::Unary {
                        op: UnaryOp::Not,
                        expr: e,
                    },
                ) if e.inferred_type(cols) == Some(DataType::Bool) => *e,
                (UnaryOp::Not, MirExpr::IsNull(e)) => MirExpr::IsNotNull(e),
                (UnaryOp::Not, MirExpr::IsNotNull(e)) => MirExpr::IsNull(e),
                // Because `fdb` uses strict total order (`total_cmp`) on all types including floats,
                // negating a comparison flips the operator identically across NULLs and floats.
                (UnaryOp::Not, MirExpr::Binary { left, op, right }) => {
                    let flipped = match op {
                        BinaryOp::Eq => Some(BinaryOp::Ne),
                        BinaryOp::Ne => Some(BinaryOp::Eq),
                        BinaryOp::Lt => Some(BinaryOp::Ge),
                        BinaryOp::Le => Some(BinaryOp::Gt),
                        BinaryOp::Gt => Some(BinaryOp::Le),
                        BinaryOp::Ge => Some(BinaryOp::Lt),
                        BinaryOp::IsDistinctFrom => Some(BinaryOp::IsNotDistinctFrom),
                        BinaryOp::IsNotDistinctFrom => Some(BinaryOp::IsDistinctFrom),
                        _ => None,
                    };
                    if let Some(fop) = flipped {
                        MirExpr::Binary {
                            left,
                            op: fop,
                            right,
                        }
                    } else {
                        MirExpr::Unary {
                            op: UnaryOp::Not,
                            expr: Box::new(MirExpr::Binary { left, op, right }),
                        }
                    }
                }
                (op, inner) => MirExpr::Unary {
                    op,
                    expr: Box::new(inner),
                },
            }
        }
        MirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            // Iteratively flatten contiguous same-op chains in exact left-to-right order
            // so arbitrarily long flat AND/OR expressions use O(1) stack frames.
            let mut raw_operands = Vec::new();
            let mut stack = vec![*right, *left];
            while let Some(cur) = stack.pop() {
                match cur {
                    MirExpr::Binary {
                        left: l,
                        op: cop,
                        right: r,
                    } if cop == op => {
                        stack.push(*r);
                        stack.push(*l);
                    }
                    other => {
                        raw_operands.push(other);
                    }
                }
            }
            let identity = op == BinaryOp::And;
            let absorb = !identity;
            let mut kept: Vec<MirExpr> = Vec::with_capacity(raw_operands.len());
            let mut absorbed = false;
            for operand in raw_operands {
                let s = simplify_expr(operand, cols);
                if matches!(s, MirExpr::Literal(Value::Bool(b)) if b == identity) {
                    continue;
                }
                if matches!(s, MirExpr::Literal(Value::Bool(b)) if b == absorb) {
                    if kept.iter().all(is_infallible) {
                        absorbed = true;
                        break;
                    }
                    // Preserve any preceding fallible operands, but short-circuit everything after.
                    kept.push(MirExpr::Literal(Value::Bool(absorb)));
                    break;
                }
                kept.push(s);
            }
            if absorbed {
                MirExpr::Literal(Value::Bool(absorb))
            } else if kept.is_empty() {
                MirExpr::Literal(Value::Bool(identity))
            } else {
                fold_balanced_mir(kept, op)
            }
        }
        MirExpr::Binary { left, op, right } => {
            let left = simplify_expr(*left, cols);
            let right = simplify_expr(*right, cols);
            MirExpr::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            }
        }
        MirExpr::IsNull(e) => {
            let e = simplify_expr(*e, cols);
            match &e {
                MirExpr::Literal(Value::Null) => MirExpr::Literal(Value::Bool(true)),
                MirExpr::Literal(_) | MirExpr::Duration(_) => MirExpr::Literal(Value::Bool(false)),
                MirExpr::Col(c) if !cols[c.0 as usize].nullable => {
                    MirExpr::Literal(Value::Bool(false))
                }
                _ => MirExpr::IsNull(Box::new(e)),
            }
        }
        MirExpr::IsNotNull(e) => {
            let e = simplify_expr(*e, cols);
            match &e {
                MirExpr::Literal(Value::Null) => MirExpr::Literal(Value::Bool(false)),
                MirExpr::Literal(_) | MirExpr::Duration(_) => MirExpr::Literal(Value::Bool(true)),
                MirExpr::Col(c) if !cols[c.0 as usize].nullable => {
                    MirExpr::Literal(Value::Bool(true))
                }
                _ => MirExpr::IsNotNull(Box::new(e)),
            }
        }
        MirExpr::Between {
            expr,
            low,
            high,
            negated,
        } => MirExpr::Between {
            expr: Box::new(simplify_expr(*expr, cols)),
            low: Box::new(simplify_expr(*low, cols)),
            high: Box::new(simplify_expr(*high, cols)),
            negated,
        },
        MirExpr::InList {
            expr,
            list,
            negated,
        } => {
            let expr = simplify_expr(*expr, cols);
            let list: Vec<MirExpr> = list.into_iter().map(|e| simplify_expr(e, cols)).collect();
            if list.is_empty() && is_infallible(&expr) {
                MirExpr::Literal(Value::Bool(negated))
            } else if list.len() == 1 && !negated {
                MirExpr::Binary {
                    left: Box::new(expr),
                    op: BinaryOp::Eq,
                    right: Box::new(list.into_iter().next().unwrap()),
                }
            } else {
                MirExpr::InList {
                    expr: Box::new(expr),
                    list,
                    negated,
                }
            }
        }
        MirExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => MirExpr::Like {
            expr: Box::new(simplify_expr(*expr, cols)),
            pattern: Box::new(simplify_expr(*pattern, cols)),
            negated,
            case_insensitive,
        },
        MirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => MirExpr::Case {
            operand: operand.map(|o| Box::new(simplify_expr(*o, cols))),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (simplify_expr(w, cols), simplify_expr(t, cols)))
                .collect(),
            else_expr: else_expr.map(|e| Box::new(simplify_expr(*e, cols))),
        },
        MirExpr::Cast { expr, target } => {
            let inner = simplify_expr(*expr, cols);
            if inner.inferred_type(cols) == Some(target) && !inner.is_duration() {
                inner
            } else {
                MirExpr::Cast {
                    expr: Box::new(inner),
                    target,
                }
            }
        }
        MirExpr::Udf { func, args } => MirExpr::Udf {
            func,
            args: args.into_iter().map(|a| simplify_expr(a, cols)).collect(),
        },
        MirExpr::ScalarFunc { func, args } => {
            let args: Vec<MirExpr> = args.into_iter().map(|a| simplify_expr(a, cols)).collect();
            if func == ScalarFunc::Coalesce
                && let Some(first) = args.first()
            {
                match first {
                    MirExpr::Literal(v) if !matches!(v, Value::Null) => {
                        return MirExpr::Literal(v.clone());
                    }
                    MirExpr::Duration(us) => {
                        let whole_is_dur = args
                            .iter()
                            .all(|a| a.is_duration() || matches!(a, MirExpr::Literal(Value::Null)));
                        return if whole_is_dur {
                            MirExpr::Duration(*us)
                        } else {
                            MirExpr::Literal(Value::Int64(*us))
                        };
                    }
                    _ => {}
                }
            }
            MirExpr::ScalarFunc { func, args }
        }
    };

    // Safe constant folding: only fold expressions with zero ColIds and zero Params,
    // and only if evaluation succeeds without error (preserving untaken error branches).
    // Preserve duration identity across constant folding until temporal predicate recognition.
    if !matches!(simplified, MirExpr::Literal(_) | MirExpr::Duration(_))
        && !simplified.has_cols()
        && !simplified.has_params()
        && !simplified.has_udf()
        && !simplified.is_non_deterministic()
    {
        let was_duration = simplified.is_duration();
        let empty = BTreeMap::new();
        if let Ok(bound) = simplified.to_bound_expr(&empty, cols)
            && let Ok(val) = eval_expr(&bound, &[], &[])
        {
            if was_duration && let Value::Int64(us) = val {
                return MirExpr::Duration(us);
            }
            return MirExpr::Literal(val);
        }
    }

    simplified
}

/// Conservative check whether evaluating `expr` cannot raise a runtime error (div-by-zero,
/// integer overflow, cast failure, etc.).
fn is_infallible(expr: &MirExpr) -> bool {
    match expr {
        MirExpr::Col(_) | MirExpr::Literal(_) | MirExpr::Duration(_) => true,
        MirExpr::IsNull(e) | MirExpr::IsNotNull(e) => is_infallible(e),
        _ => false,
    }
}

/// Check if `pred` definitely evaluates to `FALSE` or `NULL` whenever ALL columns in
/// `nullable_cols` are `NULL` (i.e., `pred` rejects NULL-padded `LEFT JOIN` right rows).
pub fn is_null_rejecting(pred: &MirExpr, nullable_cols: &BTreeSet<ColId>) -> bool {
    match pred {
        MirExpr::Col(c) => nullable_cols.contains(c),
        MirExpr::IsNotNull(inner) => expr_is_null_when_all_null(inner, nullable_cols),
        MirExpr::IsNull(_) => false,
        MirExpr::Unary {
            op: UnaryOp::Not,
            expr,
        } => {
            // `NOT (NULL)` is `NULL` (still rejected by WHERE!).
            expr_is_null_when_all_null(expr, nullable_cols)
        }
        MirExpr::Unary { expr, .. } => expr_is_null_when_all_null(expr, nullable_cols),
        MirExpr::Binary { left, op, right } => match op {
            BinaryOp::And => collect_mir_chain(left, right, BinaryOp::And)
                .into_iter()
                .any(|e| is_null_rejecting(e, nullable_cols)),
            BinaryOp::Or => collect_mir_chain(left, right, BinaryOp::Or)
                .into_iter()
                .all(|e| is_null_rejecting(e, nullable_cols)),
            BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => false,
            _ => {
                expr_is_null_when_all_null(left, nullable_cols)
                    || expr_is_null_when_all_null(right, nullable_cols)
            }
        },
        MirExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let null = |e| expr_is_null_when_all_null(e, nullable_cols);
            // `x NOT BETWEEN NULL AND 0` is true for `x = 1`.
            null(expr) || (null(low) && null(high)) || (!negated && (null(low) || null(high)))
        }
        MirExpr::InList { expr, .. } => expr_is_null_when_all_null(expr, nullable_cols),
        MirExpr::Like { expr, pattern, .. } => {
            expr_is_null_when_all_null(expr, nullable_cols)
                || expr_is_null_when_all_null(pattern, nullable_cols)
        }
        MirExpr::Cast { expr, .. } => expr_is_null_when_all_null(expr, nullable_cols),
        _ => false,
    }
}

fn expr_is_null_when_all_null(expr: &MirExpr, nullable_cols: &BTreeSet<ColId>) -> bool {
    match expr {
        MirExpr::Col(c) => nullable_cols.contains(c),
        MirExpr::Literal(Value::Null) => true,
        MirExpr::Literal(_)
        | MirExpr::Duration(_)
        | MirExpr::Param { .. }
        | MirExpr::IsNull(_)
        | MirExpr::IsNotNull(_) => false,
        MirExpr::Unary { expr, .. } | MirExpr::Cast { expr, .. } => {
            expr_is_null_when_all_null(expr, nullable_cols)
        }
        MirExpr::Binary { left, op, right } => match op {
            BinaryOp::And
            | BinaryOp::Or
            | BinaryOp::IsDistinctFrom
            | BinaryOp::IsNotDistinctFrom => false,
            _ => {
                expr_is_null_when_all_null(left, nullable_cols)
                    || expr_is_null_when_all_null(right, nullable_cols)
            }
        },
        MirExpr::Like { expr, pattern, .. } => {
            expr_is_null_when_all_null(expr, nullable_cols)
                || expr_is_null_when_all_null(pattern, nullable_cols)
        }
        MirExpr::Udf { .. } => false,
        MirExpr::ScalarFunc { func, args } => match func {
            ScalarFunc::Lower
            | ScalarFunc::Upper
            | ScalarFunc::Length
            | ScalarFunc::Trim
            | ScalarFunc::Abs
            | ScalarFunc::Sqrt
            | ScalarFunc::Cbrt
            | ScalarFunc::Exp
            | ScalarFunc::Ln
            | ScalarFunc::Log10
            | ScalarFunc::Log2
            | ScalarFunc::Floor
            | ScalarFunc::Ceil
            | ScalarFunc::Sign
            | ScalarFunc::BitCount
            | ScalarFunc::Degrees
            | ScalarFunc::Radians => args
                .first()
                .is_some_and(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::Substring
            | ScalarFunc::Power
            | ScalarFunc::LogBase
            | ScalarFunc::Round
            | ScalarFunc::Trunc
            | ScalarFunc::Mod => args
                .iter()
                .any(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::Greatest | ScalarFunc::Least => {
                !args.is_empty()
                    && args
                        .iter()
                        .all(|a| expr_is_null_when_all_null(a, nullable_cols))
            }
            ScalarFunc::Pi
            | ScalarFunc::Coalesce
            | ScalarFunc::Concat
            | ScalarFunc::NullIf
            | ScalarFunc::MakeArray(_)
            | ScalarFunc::Hash64
            | ScalarFunc::RowText
            | ScalarFunc::Random
            | ScalarFunc::SetSeed => false,
            ScalarFunc::ArrayCat
            | ScalarFunc::ArrayIndex
            | ScalarFunc::ArraySlice
            | ScalarFunc::Ntile
            | ScalarFunc::RowKey
            | ScalarFunc::ArrayLength
            | ScalarFunc::ArrayContainsAll
            | ScalarFunc::ArrayContainedBy
            | ScalarFunc::ArrayOverlap => args
                .iter()
                .any(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::ArrayAppend
            | ScalarFunc::Cardinality
            | ScalarFunc::ArrayDistinct
            | ScalarFunc::ArraySort
            | ScalarFunc::ArrayPosition
            | ScalarFunc::ArrayContains => args
                .first()
                .is_some_and(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::ArrayPrepend | ScalarFunc::ArrayAny(_) | ScalarFunc::ArrayAll(_) => args
                .get(1)
                .is_some_and(|a| expr_is_null_when_all_null(a, nullable_cols)),
        },
        _ => false,
    }
}

fn add_filter_node(
    graph: &mut PlanGraph,
    schemas: &mut Vec<Vec<ColId>>,
    input: NodeId,
    predicates: Vec<MirExpr>,
) -> NodeId {
    let id = graph.add_node(RelNode::Filter { input, predicates });
    let out_schema = schemas[input.0 as usize].clone();
    schemas.push(out_schema);
    debug_assert_eq!(schemas.len(), graph.nodes.len());
    id
}

/// Pass 2b: CNF Predicate Pushdown (respecting shared DAG nodes `ref_count > 1` and
/// `LEFT JOIN` NULL-preservation rules).
pub fn pushdown_predicates(graph: &mut PlanGraph) -> Result<bool> {
    let mut changed = false;
    let Shape {
        order: topo,
        mut schemas,
        mut ref_counts,
    } = graph.shape()?;

    // Walk top-down (reverse topological order) so outer filters cascade down in one sweep.
    for id in topo.into_iter().rev() {
        debug_assert_eq!(schemas.len(), graph.nodes.len());
        debug_assert_eq!(ref_counts.len(), graph.nodes.len());
        if ref_counts[id.0 as usize] == 0 {
            continue;
        }

        // Also push single-side residual predicates inside Joins down to their children!
        if let RelNode::Join {
            left,
            right,
            kind,
            eq_keys,
            residual,
            ..
        } = graph.node(id).clone()
            && !residual.is_empty()
            && !residual.iter().any(MirExpr::has_udf)
        {
            let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
            let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();
            let mut new_eq = eq_keys;
            let mut left_push = Vec::new();
            let mut right_push = Vec::new();
            let mut kept_res = Vec::new();
            let mut local_changed = false;

            for pred in residual {
                let mut refs = BTreeSet::new();
                pred.collect_cols(&mut refs);
                // Extract equi-join keys (never for Mark { is_in: true } which needs 3-valued residual!).
                if !matches!(kind, JoinKind::Mark { is_in: true })
                    && let Some(key) = try_extract_join_eq_key(&pred, &l_set, &r_set)
                {
                    new_eq.push(key);
                    local_changed = true;
                    continue;
                }
                let only_left = !refs.is_empty() && refs.iter().all(|c| l_set.contains(c));
                let only_right = !refs.is_empty() && refs.iter().all(|c| r_set.contains(c));
                // Push ON predicates to children where semantically valid:
                // - Inner/Cross: both sides safe
                // - Left/Semi/Anti: right-only ON predicates safe to push into right!
                if only_left && matches!(kind, JoinKind::Inner | JoinKind::Cross) {
                    left_push.push(pred);
                    local_changed = true;
                } else if only_right
                    && matches!(
                        kind,
                        JoinKind::Inner
                            | JoinKind::Cross
                            | JoinKind::Left
                            | JoinKind::Semi
                            | JoinKind::Anti
                    )
                {
                    right_push.push(pred);
                    local_changed = true;
                } else {
                    kept_res.push(pred);
                }
            }

            if local_changed {
                let new_left = if left_push.is_empty() {
                    left
                } else {
                    add_filter_node(graph, &mut schemas, left, left_push)
                };
                let new_right = if right_push.is_empty() {
                    right
                } else {
                    add_filter_node(graph, &mut schemas, right, right_push)
                };
                let new_kind = if kind == JoinKind::Cross && !new_eq.is_empty() {
                    JoinKind::Inner
                } else {
                    kind
                };
                if let RelNode::Join {
                    left: l,
                    right: r,
                    kind: k,
                    eq_keys: eq,
                    residual: res,
                    ..
                } = graph.node_mut(id)
                {
                    *l = new_left;
                    *r = new_right;
                    *k = new_kind;
                    *eq = new_eq;
                    *res = kept_res;
                }
                changed = true;
                ref_counts = graph.compute_ref_counts();
                continue;
            }
        }

        let RelNode::Filter { input, predicates } = graph.node(id).clone() else {
            continue;
        };
        if predicates.is_empty() {
            continue;
        }

        // Never mutate a shared child node in-place (`ref_count > 1`).
        let child_shared = ref_counts[input.0 as usize] > 1;
        if child_shared {
            continue;
        }

        // Keep native calls in their own operator. A cheap total predicate can
        // narrow its input, but must never cross another native operator.
        if super::stats::node_any_expr(graph.node(input), MirExpr::has_udf) {
            continue;
        }
        if predicates.iter().any(MirExpr::has_udf) {
            let mut can_move = true;
            let (cheap, kept): (Vec<_>, Vec<_>) = predicates.into_iter().partition(|p| {
                can_move &= !p.is_non_deterministic();
                can_move && is_infallible_pred(p, &graph.cols)
            });
            if !cheap.is_empty() {
                let input = add_filter_node(graph, &mut schemas, input, cheap);
                *graph.node_mut(id) = RelNode::Filter {
                    input,
                    predicates: kept,
                };
                changed = true;
                ref_counts = graph.compute_ref_counts();
            }
            continue;
        }
        let mut step_changed = false;
        match graph.node(input).clone() {
            RelNode::Scan {
                mut pushed_filters, ..
            } => {
                // Append in order. An earlier conjunct may guard a later one that can fail.
                let mut flat = Vec::with_capacity(pushed_filters.len() + predicates.len());
                for existing in pushed_filters.drain(..) {
                    for c in MirExpr::split_conjuncts(existing) {
                        if !flat.contains(&c) {
                            flat.push(c);
                        }
                    }
                }
                for p in predicates {
                    for c in MirExpr::split_conjuncts(p) {
                        if !flat.contains(&c) {
                            flat.push(c);
                        }
                    }
                }
                if let RelNode::Scan {
                    pushed_filters: pf, ..
                } = graph.node_mut(input)
                {
                    *pf = flat;
                }
                replace_node_uses(graph, id, input);
                step_changed = true;
            }
            RelNode::Filter {
                input: inner_in,
                predicates: mut inner_preds,
            } => {
                for p in predicates {
                    if !inner_preds.contains(&p) {
                        inner_preds.push(p);
                    }
                }
                if let RelNode::Filter {
                    input: fi,
                    predicates: fp,
                } = graph.node_mut(id)
                {
                    *fi = inner_in;
                    *fp = inner_preds;
                }
                step_changed = true;
            }
            RelNode::Project {
                input: proj_in,
                exprs,
            } => {
                let sub_map: BTreeMap<ColId, MirExpr> = exprs.iter().cloned().collect();
                let mut pushable = Vec::new();
                let mut kept = Vec::new();
                for p in predicates {
                    let mut refs = BTreeSet::new();
                    p.collect_cols(&mut refs);
                    let safe_to_sub = refs
                        .iter()
                        .all(|c| sub_map.get(c).is_some_and(is_cheap_substitutable));
                    if safe_to_sub && may_pass(&p, &kept, &graph.cols) {
                        pushable.push(p.substitute(&sub_map));
                    } else {
                        kept.push(p);
                    }
                }
                if !pushable.is_empty() {
                    let new_in = add_filter_node(graph, &mut schemas, proj_in, pushable);
                    if let RelNode::Project { input: pi, .. } = graph.node_mut(input) {
                        *pi = new_in;
                    }
                    if kept.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept;
                    }
                    step_changed = true;
                }
            }
            RelNode::Join {
                left,
                right,
                mut kind,
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
                let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();

                // Check if any WHERE predicate rejects NULL-padded rows on LEFT or FULL joins.
                // Never simplify ASOF to INNER: ASOF is nonlinear predecessor winner selection.
                let mut join_converted = false;
                let mut swap_full_to_right_preserved = false;
                if kind == JoinKind::Left && predicates.iter().any(|p| is_null_rejecting(p, &r_set))
                {
                    kind = JoinKind::Inner;
                    join_converted = true;
                } else if kind == JoinKind::Full {
                    let rej_l = predicates.iter().any(|p| is_null_rejecting(p, &l_set));
                    let rej_r = predicates.iter().any(|p| is_null_rejecting(p, &r_set));
                    match (rej_l, rej_r) {
                        (true, true) => {
                            kind = JoinKind::Inner;
                            join_converted = true;
                        }
                        // Predicate rejects NULL-padded left rows `(NULL_L, R)` -> preserves L!
                        (true, false) => {
                            kind = JoinKind::Left;
                            join_converted = true;
                        }
                        // Predicate rejects NULL-padded right rows `(L, NULL_R)` -> preserves R!
                        (false, true) => {
                            swap_full_to_right_preserved = true;
                            join_converted = true;
                        }
                        (false, false) => {}
                    }
                }

                let asof_left_infallible = kind == JoinKind::Asof
                    && range_pred
                        .as_ref()
                        .is_none_or(|rp| is_infallible(&rp.left_ts))
                    && eq_keys.iter().all(|k| is_infallible(&k.left));

                let mut left_push = Vec::new();
                let mut right_push = Vec::new();
                let orig_eq_len = eq_keys.len();
                let orig_res_len = residual.len();
                let mut new_eq = eq_keys;
                let mut new_res = residual;
                let mut kept_above = Vec::new();

                for p in predicates {
                    let mut refs = BTreeSet::new();
                    p.collect_cols(&mut refs);
                    let only_left = !refs.is_empty() && refs.iter().all(|c| l_set.contains(c));
                    let only_right = !refs.is_empty() && refs.iter().all(|c| r_set.contains(c));
                    let no_cols = refs.is_empty();
                    let p_infallible = is_infallible_pred(&p, &graph.cols);

                    if !kept_above.is_empty() && !p_infallible {
                        // Never reorder a potentially failing predicate ahead of an earlier
                        // unpushed guard.
                        kept_above.push(p);
                        continue;
                    }

                    if swap_full_to_right_preserved {
                        // Right side is preserved after converting FULL to swapped LEFT(R, L).
                        if only_right {
                            right_push.push(p);
                        } else {
                            kept_above.push(p);
                        }
                        continue;
                    }

                    match kind {
                        JoinKind::Inner | JoinKind::Cross => {
                            if only_left {
                                left_push.push(p);
                            } else if only_right {
                                right_push.push(p);
                            } else if let Some(key) = try_extract_join_eq_key(&p, &l_set, &r_set) {
                                new_eq.push(key);
                            } else if no_cols {
                                kept_above.push(p);
                            } else {
                                new_res.push(p);
                            }
                        }
                        JoinKind::Asof => {
                            // Never push right-side filters through ASOF winner selection.
                            // Push left-only filters only when both filter and left ASOF keys are infallible.
                            if only_left && p_infallible && asof_left_infallible {
                                left_push.push(p);
                            } else {
                                kept_above.push(p);
                            }
                        }
                        JoinKind::Left
                        | JoinKind::Semi
                        | JoinKind::Anti
                        | JoinKind::Single
                        | JoinKind::Mark { .. } => {
                            // Left-only WHERE predicates can always be pushed into the left input!
                            if only_left {
                                left_push.push(p);
                            } else {
                                kept_above.push(p);
                            }
                        }
                        JoinKind::Full => {
                            kept_above.push(p);
                        }
                    }
                }

                let pushed_any = !left_push.is_empty()
                    || !right_push.is_empty()
                    || (matches!(kind, JoinKind::Inner | JoinKind::Cross)
                        && (new_eq.len() != orig_eq_len || new_res.len() != orig_res_len));

                if pushed_any || join_converted {
                    let new_left = if left_push.is_empty() {
                        left
                    } else {
                        add_filter_node(graph, &mut schemas, left, left_push)
                    };
                    let new_right = if right_push.is_empty() {
                        right
                    } else {
                        add_filter_node(graph, &mut schemas, right, right_push)
                    };
                    if swap_full_to_right_preserved {
                        let swapped_eq: Vec<_> = new_eq
                            .into_iter()
                            .map(|k| crate::sql::ir::JoinEqKey {
                                left: k.right,
                                right: k.left,
                                null_safe: k.null_safe,
                            })
                            .collect();
                        let swapped_join = graph.add_node(RelNode::Join {
                            left: new_right,
                            right: new_left,
                            kind: JoinKind::Left,
                            mark_col: None,
                            eq_keys: swapped_eq,
                            residual: new_res,
                            range_pred: None,
                            method: None,
                        });
                        let mut swapped_schema = schemas[new_right.0 as usize].clone();
                        swapped_schema.extend_from_slice(&schemas[new_left.0 as usize]);
                        schemas.push(swapped_schema);
                        let orig_schema = schemas[input.0 as usize].clone();
                        let reorder_exprs: Vec<(ColId, MirExpr)> =
                            orig_schema.iter().map(|&c| (c, MirExpr::Col(c))).collect();
                        *graph.node_mut(input) = RelNode::Project {
                            input: swapped_join,
                            exprs: reorder_exprs,
                        };
                    } else {
                        let eff_kind = if kind == JoinKind::Cross && !new_eq.is_empty() {
                            JoinKind::Inner
                        } else {
                            kind
                        };
                        if let RelNode::Join {
                            left: jl,
                            right: jr,
                            kind: jk,
                            eq_keys: jeq,
                            residual: jres,
                            ..
                        } = graph.node_mut(input)
                        {
                            *jl = new_left;
                            *jr = new_right;
                            *jk = eff_kind;
                            *jeq = new_eq;
                            *jres = new_res;
                        }
                    }
                    if kept_above.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept_above;
                    }
                    step_changed = true;
                }
            }
            RelNode::Distinct { input: inner_in } | RelNode::Negate { input: inner_in } => {
                let new_filt = add_filter_node(graph, &mut schemas, inner_in, predicates);
                match graph.node_mut(input) {
                    RelNode::Distinct { input: i } | RelNode::Negate { input: i } => *i = new_filt,
                    _ => unreachable!(),
                }
                replace_node_uses(graph, id, input);
                step_changed = true;
            }
            RelNode::Boundary { input: inner_in } => {
                // The content is evaluated after the predicate from here on, so only one that
                // cannot fail may see its rows.
                let (pushable, kept): (Vec<_>, Vec<_>) = predicates
                    .into_iter()
                    .partition(|p| is_infallible_pred(p, &graph.cols));
                if !pushable.is_empty() {
                    let new_in = add_filter_node(graph, &mut schemas, inner_in, pushable);
                    if let RelNode::Boundary { input: bi } = graph.node_mut(input) {
                        *bi = new_in;
                    }
                    if kept.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept;
                    }
                    step_changed = true;
                }
            }
            RelNode::Aggregate {
                input: agg_in,
                group_by,
                ..
            } => {
                let grp_set: BTreeSet<ColId> = group_by.iter().copied().collect();
                let mut pushable = Vec::new();
                let mut kept = Vec::new();
                for p in predicates {
                    let mut refs = BTreeSet::new();
                    p.collect_cols(&mut refs);
                    // Only push into Aggregate input when grouped (ungrouped aggregate has 1 row
                    // even on empty input, so pushing a constant FALSE filter past ungrouped agg
                    // would still emit 1 row instead of 0!).
                    if !group_by.is_empty()
                        && !refs.is_empty()
                        && refs.iter().all(|c| grp_set.contains(c))
                        && may_pass(&p, &kept, &graph.cols)
                    {
                        pushable.push(p);
                    } else {
                        kept.push(p);
                    }
                }
                if !pushable.is_empty() {
                    let new_in = add_filter_node(graph, &mut schemas, agg_in, pushable);
                    if let RelNode::Aggregate { input: ai, .. } = graph.node_mut(input) {
                        *ai = new_in;
                    }
                    if kept.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept;
                    }
                    step_changed = true;
                }
            }
            RelNode::Window {
                input: win_in,
                partition_by,
                ..
            } => {
                let part_cols: BTreeSet<ColId> = partition_by
                    .iter()
                    .filter_map(|p| match p {
                        MirExpr::Col(c) => Some(*c),
                        _ => None,
                    })
                    .collect();
                if !part_cols.is_empty() {
                    let mut pushable = Vec::new();
                    let mut kept = Vec::new();
                    for p in predicates {
                        let mut refs = BTreeSet::new();
                        p.collect_cols(&mut refs);
                        if !refs.is_empty()
                            && refs.iter().all(|c| part_cols.contains(c))
                            && may_pass(&p, &kept, &graph.cols)
                        {
                            pushable.push(p);
                        } else {
                            kept.push(p);
                        }
                    }
                    if !pushable.is_empty() {
                        let new_in = add_filter_node(graph, &mut schemas, win_in, pushable);
                        if let RelNode::Window { input: wi, .. } = graph.node_mut(input) {
                            *wi = new_in;
                        }
                        if kept.is_empty() {
                            replace_node_uses(graph, id, input);
                        } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                            *fp = kept;
                        }
                        step_changed = true;
                    }
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let mut new_inputs = Vec::with_capacity(inputs.len());
                for ch in inputs {
                    let ch_cols = &schemas[ch.0 as usize];
                    let map: BTreeMap<ColId, ColId> = output_cols
                        .iter()
                        .copied()
                        .zip(ch_cols.iter().copied())
                        .collect();
                    let remapped: Vec<MirExpr> =
                        predicates.iter().map(|p| p.remap_cols(&map)).collect();
                    new_inputs.push(add_filter_node(graph, &mut schemas, ch, remapped));
                }
                if let RelNode::UnionAll { inputs: ui, .. } = graph.node_mut(input) {
                    *ui = new_inputs;
                }
                replace_node_uses(graph, id, input);
                step_changed = true;
            }
            _ => {}
        }

        if step_changed {
            changed = true;
            ref_counts = graph.compute_ref_counts();
        }
    }

    if changed {
        graph.compact()?;
    }
    Ok(changed)
}

/// Whether a condition may move down while the earlier ones in `kept` stay. One of them may protect it
/// from rows that it fails for. Comparisons of a column with a parameter move too, because an index
/// that applies them comes before all conditions anyway.
fn may_pass(condition: &MirExpr, kept: &[MirExpr], cols: &[ColInfo]) -> bool {
    let compares_param = || {
        let MirExpr::Binary { left, op, right } = condition else {
            return false;
        };
        let is_comparison = matches!(
            op,
            BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
        );
        is_comparison
            && matches!(
                (left.as_ref(), right.as_ref()),
                (MirExpr::Col(_), MirExpr::Param { .. }) | (MirExpr::Param { .. }, MirExpr::Col(_))
            )
    };
    kept.is_empty() || compares_param() || is_infallible_pred(condition, cols)
}

fn is_cheap_substitutable(expr: &MirExpr) -> bool {
    matches!(
        expr,
        MirExpr::Col(_) | MirExpr::Literal(_) | MirExpr::Duration(_) | MirExpr::Param { .. }
    )
}

fn node_output_schema(node: &RelNode, schemas: &[Vec<ColId>]) -> Vec<ColId> {
    match node {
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
    }
}

/// The columns of each node that something above it uses. `order` is topological, and `schemas` are
/// the columns that each node returns.
pub(super) fn live_columns(
    graph: &PlanGraph,
    order: &[NodeId],
    schemas: &[Vec<ColId>],
) -> Vec<BTreeSet<ColId>> {
    let mut live: Vec<BTreeSet<ColId>> = vec![BTreeSet::new(); graph.nodes.len()];
    for &c in &graph.output_cols {
        live[graph.root.0 as usize].insert(c);
    }

    // Propagate liveness top-down (reverse topological order).
    for &id in order.iter().rev() {
        let idx = id.0 as usize;
        let cur_live = live[idx].clone();

        match graph.node(id) {
            RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Values { .. }
            | RelNode::Empty { .. }
            | RelNode::RecursiveSelfRef { .. } => {}
            RelNode::TableFunc { input, args, .. } => {
                if let Some(inp) = input {
                    let child = &mut live[inp.0 as usize];
                    child.extend(cur_live.iter().copied());
                    for a in args {
                        a.collect_cols(child);
                    }
                }
            }
            RelNode::Filter { input, predicates } => {
                let child = &mut live[input.0 as usize];
                child.extend(cur_live.iter().copied());
                for p in predicates {
                    p.collect_cols(child);
                }
            }
            RelNode::Project { input, exprs } => {
                let child = &mut live[input.0 as usize];
                for (out_c, expr) in exprs {
                    if cur_live.contains(out_c) {
                        expr.collect_cols(child);
                    }
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                // Keep any column position that is live in `output_cols`.
                let live_positions: Vec<usize> = output_cols
                    .iter()
                    .enumerate()
                    .filter_map(|(pos, c)| cur_live.contains(c).then_some(pos))
                    .collect();
                for &ch in inputs {
                    let ch_schema = &schemas[ch.0 as usize];
                    let child = &mut live[ch.0 as usize];
                    for &pos in &live_positions {
                        if let Some(&cc) = ch_schema.get(pos) {
                            child.insert(cc);
                        }
                    }
                }
            }
            RelNode::Boundary { input } => {
                live[input.0 as usize].extend(cur_live.iter().copied());
            }
            RelNode::Negate { input } | RelNode::Distinct { input } => {
                // All columns of Distinct/Negate determine tuple identity!
                let child = &mut live[input.0 as usize];
                child.extend(schemas[input.0 as usize].iter().copied());
            }
            RelNode::MultiwayJoin {
                inputs,
                vars,
                var_predicates,
                residual,
            } => {
                let mut needed = cur_live;
                for cols in vars {
                    needed.extend(cols.iter().copied());
                }
                for p in var_predicates.iter().chain(residual) {
                    p.collect_cols(&mut needed);
                }
                for &ch in inputs {
                    let child_schema = &schemas[ch.0 as usize];
                    let child = &mut live[ch.0 as usize];
                    for c in child_schema {
                        if needed.contains(c) {
                            child.insert(*c);
                        }
                    }
                }
            }
            RelNode::Join {
                left,
                right,
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                let l_schema: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
                let r_schema: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();
                let mut needed = cur_live;
                for k in eq_keys {
                    k.left.collect_cols(&mut needed);
                    k.right.collect_cols(&mut needed);
                }
                for r in residual {
                    r.collect_cols(&mut needed);
                }
                if let Some(rp) = range_pred {
                    rp.collect_cols(&mut needed);
                }
                for c in needed {
                    if l_schema.contains(&c) {
                        live[left.0 as usize].insert(c);
                    }
                    if r_schema.contains(&c) {
                        live[right.0 as usize].insert(c);
                    }
                }
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                let child = &mut live[input.0 as usize];
                // All group-by keys define group identity and must stay live.
                for &g in group_by {
                    child.insert(g);
                }
                for (agg_c, agg_expr) in aggs {
                    if cur_live.contains(agg_c) {
                        agg_expr.collect_cols(child);
                    }
                }
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => {
                let child = &mut live[input.0 as usize];
                let in_schema: BTreeSet<ColId> =
                    schemas[input.0 as usize].iter().copied().collect();
                for &c in &cur_live {
                    if in_schema.contains(&c) {
                        child.insert(c);
                    }
                }
                let any_live_func = funcs.iter().any(|(c, _)| cur_live.contains(c));
                if any_live_func {
                    for p in partition_by {
                        p.collect_cols(child);
                    }
                    for o in order_by {
                        o.collect_cols(child);
                    }
                    for (c, f) in funcs {
                        if cur_live.contains(c) {
                            f.collect_cols(child);
                        }
                    }
                }
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                let child = &mut live[input.0 as usize];
                child.extend(cur_live.iter().copied());
                for o in order_by {
                    o.collect_cols(child);
                }
                if let Some(l) = limit {
                    l.collect_cols(child);
                }
                if let Some(o) = offset {
                    o.collect_cols(child);
                }
            }
            RelNode::RecursiveGroup { members } => {
                // Preserve ALL feedback columns in anchors and steps across every member, because
                // unprojected columns affect UNION set identity and step termination conditions.
                for m in members {
                    for &a in &m.anchors {
                        live[a.0 as usize].extend(schemas[a.0 as usize].iter().copied());
                    }
                    for &s in &m.steps {
                        live[s.0 as usize].extend(schemas[s.0 as usize].iter().copied());
                    }
                }
            }
            RelNode::RecursiveOutput { .. } => {}
            RelNode::Apply { outer, inner, .. } => {
                live[outer.0 as usize].extend(schemas[outer.0 as usize].iter().copied());
                live[inner.0 as usize].extend(schemas[inner.0 as usize].iter().copied());
            }
        }
    }
    live
}

/// Pass 2c: Top-down `ColId` dead-column pruning (unioning required columns across all parents
/// of shared DAG nodes).
pub fn prune_columns(graph: &mut PlanGraph) -> Result<bool> {
    let n = graph.nodes.len();
    let Shape {
        order: topo,
        schemas: orig_schemas,
        ..
    } = graph.shape()?;
    let live = live_columns(graph, &topo, &orig_schemas);

    // Apply pruning to each node bottom-up, tracking post-pruning output schemas so UnionAll
    // aligns every branch (shared or unshared, including 0-column pruning) against its actual
    // current schema.
    let mut changed = false;
    let mut post_schemas: Vec<Vec<ColId>> = vec![Vec::new(); n];
    for &id in &topo {
        let idx = id.0 as usize;
        let cur_live = &live[idx];
        match graph.node_mut(id) {
            RelNode::Scan {
                cols,
                pushed_filters,
                row_id_range,
                ..
            } => {
                let mut needed = cur_live.clone();
                for f in pushed_filters.iter() {
                    f.collect_cols(&mut needed);
                }
                if let Some(rr) = row_id_range {
                    if let Some((ref e, _)) = rr.lower {
                        e.collect_cols(&mut needed);
                    }
                    if let Some((ref e, _)) = rr.upper {
                        e.collect_cols(&mut needed);
                    }
                }
                let before = cols.len();
                cols.retain(|(_, c)| needed.contains(c));
                if cols.len() != before {
                    changed = true;
                }
            }
            RelNode::ViewScan { cols, .. } => {
                let before = cols.len();
                cols.retain(|(_, c)| cur_live.contains(c));
                if cols.len() != before {
                    changed = true;
                }
            }
            RelNode::Project { exprs, .. } => {
                let before = exprs.len();
                exprs.retain(|(c, _)| cur_live.contains(c));
                if exprs.len() != before {
                    changed = true;
                }
            }
            RelNode::Aggregate { aggs, .. } => {
                let before = aggs.len();
                aggs.retain(|(c, _)| cur_live.contains(c));
                if aggs.len() != before {
                    changed = true;
                }
            }
            RelNode::Window { funcs, .. } => {
                let before = funcs.len();
                funcs.retain(|(c, _)| cur_live.contains(c));
                if funcs.len() != before {
                    changed = true;
                }
            }
            RelNode::Values { cols, rows } => {
                let keep: Vec<usize> = cols
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| cur_live.contains(c).then_some(i))
                    .collect();
                if keep.len() != cols.len() {
                    let new_cols: Vec<ColId> = keep.iter().map(|&i| cols[i]).collect();
                    for r in rows.iter_mut() {
                        let new_r: Vec<MirExpr> = keep.iter().map(|&i| r[i].clone()).collect();
                        *r = new_r;
                    }
                    *cols = new_cols;
                    changed = true;
                }
            }
            RelNode::Empty { cols } => {
                let before = cols.len();
                cols.retain(|c| cur_live.contains(c));
                if cols.len() != before {
                    changed = true;
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let orig_len = output_cols.len();
                let keep: Vec<usize> = output_cols
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| cur_live.contains(c).then_some(i))
                    .collect();
                let branches = inputs.clone();
                let new_out: Vec<ColId> = keep.iter().map(|&i| output_cols[i]).collect();
                let mut new_branches = Vec::with_capacity(branches.len());
                let mut branch_changed = false;
                for ch in branches {
                    let expected_cols: Vec<ColId> = keep
                        .iter()
                        .map(|&i| orig_schemas[ch.0 as usize][i])
                        .collect();
                    if post_schemas[ch.0 as usize] == expected_cols {
                        new_branches.push(ch);
                    } else {
                        let proj_exprs: Vec<(ColId, MirExpr)> = expected_cols
                            .iter()
                            .map(|&c| (c, MirExpr::Col(c)))
                            .collect();
                        let proj_id = graph.add_node(RelNode::Project {
                            input: ch,
                            exprs: proj_exprs,
                        });
                        post_schemas.push(expected_cols);
                        new_branches.push(proj_id);
                        branch_changed = true;
                    }
                }
                if keep.len() != orig_len || branch_changed {
                    if let RelNode::UnionAll {
                        inputs: ui,
                        output_cols: uo,
                    } = graph.node_mut(id)
                    {
                        *ui = new_branches;
                        *uo = new_out;
                    }
                    changed = true;
                }
            }
            _ => {}
        }
        post_schemas[idx] = node_output_schema(graph.node(id), &post_schemas);
    }

    // Drop any `Window` whose `funcs` became completely empty.
    for &id in &topo {
        if let RelNode::Window { input, funcs, .. } = graph.node(id).clone()
            && funcs.is_empty()
        {
            replace_node_uses(graph, id, input);
            changed = true;
        }
    }

    if changed {
        graph.compact()?;
    }
    Ok(changed)
}

/// Pass 2d: Redundant operator elimination & `Empty` propagation.
pub fn eliminate_redundant(graph: &mut PlanGraph, meta: &PlanMeta) -> Result<bool> {
    let mut changed = false;
    let mut ref_counts = meta.ref_counts.clone();
    let topo = graph.topological_order()?;

    // 1. Propagate `Empty` and eliminate trivial/redundant nodes bottom-up.
    for &id in &topo {
        if ref_counts[id.0 as usize] == 0 {
            continue;
        }
        let mut step_changed = false;
        let out_cols = meta.output_schema[id.0 as usize].clone();
        match graph.node(id).clone() {
            RelNode::Filter { input, predicates } => {
                if predicates.is_empty() {
                    replace_node_uses(graph, id, input);
                    step_changed = true;
                } else if matches!(graph.node(input), RelNode::Empty { .. })
                    || rejects_all_rows(&predicates)
                {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                }
            }
            RelNode::Scan { pushed_filters, .. }
                if pushed_filters
                    .iter()
                    .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null))) =>
            {
                *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                step_changed = true;
            }
            RelNode::Project { input, exprs } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                } else {
                    // Drop identity Project when output ColIds match input schema in exact order.
                    let in_schema = &meta.output_schema[input.0 as usize];
                    let is_identity = exprs.len() == in_schema.len()
                        && exprs.iter().zip(in_schema.iter()).all(|((c, e), in_c)| {
                            c == in_c && matches!(e, MirExpr::Col(x) if x == in_c)
                        });
                    if is_identity {
                        replace_node_uses(graph, id, input);
                        step_changed = true;
                    } else {
                        // Fuse Project(Project(x)) when inner Project is unshared and substitution is cheap.
                        let inner_shared = ref_counts[input.0 as usize] > 1;
                        if !inner_shared
                            && let RelNode::Project {
                                input: inner_in,
                                exprs: inner_exprs,
                            } = graph.node(input).clone()
                        {
                            // Count how many times each inner output col is referenced by outer exprs.
                            let mut use_count: BTreeMap<ColId, usize> = BTreeMap::new();
                            for (_, e) in &exprs {
                                let mut refs = BTreeSet::new();
                                e.collect_cols(&mut refs);
                                for r in refs {
                                    *use_count.entry(r).or_insert(0) += 1;
                                }
                            }
                            let inner_map: BTreeMap<ColId, MirExpr> =
                                inner_exprs.into_iter().collect();
                            let can_fuse = inner_map.iter().all(|(c, e)| {
                                !e.has_udf()
                                    && !e.is_non_deterministic()
                                    && (is_cheap_substitutable(e)
                                        || use_count.get(c).copied().unwrap_or(0) <= 1)
                            });
                            if can_fuse {
                                let fused: Vec<(ColId, MirExpr)> = exprs
                                    .into_iter()
                                    .map(|(c, e)| (c, e.substitute(&inner_map)))
                                    .collect();
                                *graph.node_mut(id) = RelNode::Project {
                                    input: inner_in,
                                    exprs: fused,
                                };
                                step_changed = true;
                            }
                        }
                    }
                }
            }
            RelNode::Distinct { input } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) || is_negated(graph, input) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                } else if is_unique_on(
                    &meta.unique_keys[input.0 as usize],
                    &meta.output_schema[input.0 as usize],
                ) {
                    // Input already has a unique key subset -> Distinct is a no-op!
                    replace_node_uses(graph, id, input);
                    step_changed = true;
                }
            }
            RelNode::Negate { input } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                }
            }
            RelNode::Boundary { input } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                } else if !hides_rows(graph, input) {
                    replace_node_uses(graph, id, input);
                    step_changed = true;
                }
            }
            RelNode::TableFunc {
                input: Some(input), ..
            } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                }
            }
            RelNode::Window { input, .. } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                }
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                // A retained bound must be validated at execution, even over empty input.
                if offset.is_none()
                    && (matches!(limit, Some(MirExpr::Literal(Value::Int64(0))))
                        || (limit.is_none() && matches!(graph.node(input), RelNode::Empty { .. })))
                {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    step_changed = true;
                } else if order_by.is_empty() && limit.is_none() && offset.is_none() {
                    replace_node_uses(graph, id, input);
                    step_changed = true;
                }
            }
            // Only grouped aggregates become Empty on empty input; ungrouped aggregates
            // (`group_by.is_empty()`) MUST produce 1 row (e.g. COUNT(*) = 0)!
            RelNode::Aggregate {
                input, group_by, ..
            } if !group_by.is_empty() && matches!(graph.node(input), RelNode::Empty { .. }) => {
                *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                step_changed = true;
            }
            RelNode::Join {
                left, right, kind, ..
            } => {
                let l_empty = matches!(graph.node(left), RelNode::Empty { .. });
                let r_empty = matches!(graph.node(right), RelNode::Empty { .. });
                match kind {
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Semi if l_empty || r_empty => {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                        step_changed = true;
                    }
                    JoinKind::Left
                    | JoinKind::Anti
                    | JoinKind::Single
                    | JoinKind::Mark { .. }
                    | JoinKind::Asof
                        if l_empty =>
                    {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                        step_changed = true;
                    }
                    JoinKind::Full if l_empty && r_empty => {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                        step_changed = true;
                    }
                    JoinKind::Full if l_empty => {
                        let l_cols = &meta.output_schema[left.0 as usize];
                        let r_cols = &meta.output_schema[right.0 as usize];
                        let mut exprs: Vec<(ColId, MirExpr)> =
                            Vec::with_capacity(l_cols.len() + r_cols.len());
                        for &c in l_cols {
                            exprs.push((c, MirExpr::Literal(Value::Null)));
                        }
                        for &c in r_cols {
                            exprs.push((c, MirExpr::Col(c)));
                        }
                        *graph.node_mut(id) = RelNode::Project {
                            input: right,
                            exprs,
                        };
                        step_changed = true;
                    }
                    JoinKind::Full if r_empty => {
                        let l_cols = &meta.output_schema[left.0 as usize];
                        let r_cols = &meta.output_schema[right.0 as usize];
                        let mut exprs: Vec<(ColId, MirExpr)> =
                            Vec::with_capacity(l_cols.len() + r_cols.len());
                        for &c in l_cols {
                            exprs.push((c, MirExpr::Col(c)));
                        }
                        for &c in r_cols {
                            exprs.push((c, MirExpr::Literal(Value::Null)));
                        }
                        *graph.node_mut(id) = RelNode::Project { input: left, exprs };
                        step_changed = true;
                    }
                    JoinKind::Anti if r_empty => {
                        replace_node_uses(graph, id, left);
                        step_changed = true;
                    }
                    _ => {}
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let non_empty: Vec<NodeId> = inputs
                    .iter()
                    .copied()
                    .filter(|&ch| !matches!(graph.node(ch), RelNode::Empty { .. }))
                    .collect();
                if non_empty.is_empty() {
                    *graph.node_mut(id) = RelNode::Empty { cols: output_cols };
                    step_changed = true;
                } else if non_empty.len() == 1 {
                    let only = non_empty[0];
                    let only_cols = &meta.output_schema[only.0 as usize];
                    let proj_exprs: Vec<(ColId, MirExpr)> = output_cols
                        .iter()
                        .zip(only_cols.iter())
                        .map(|(&oc, &cc)| (oc, MirExpr::Col(cc)))
                        .collect();
                    *graph.node_mut(id) = RelNode::Project {
                        input: only,
                        exprs: proj_exprs,
                    };
                    step_changed = true;
                } else if non_empty.len() != inputs.len() {
                    if let RelNode::UnionAll { inputs: ui, .. } = graph.node_mut(id) {
                        *ui = non_empty;
                    }
                    step_changed = true;
                }
            }
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                if let RelNode::RecursiveGroup { members } = graph.node(group).clone() {
                    let all_anchors_empty = members.iter().all(|m| {
                        m.anchors
                            .iter()
                            .all(|&a| matches!(graph.node(a), RelNode::Empty { .. }))
                    });
                    if all_anchors_empty {
                        *graph.node_mut(id) = RelNode::Empty { cols };
                        step_changed = true;
                    } else if members.len() == 1
                        && members[0].cte_id == cte_id
                        && !members[0].mode.is_keyed()
                        && members[0].anchors.len() == 1
                        && members[0]
                            .steps
                            .iter()
                            .all(|&s| matches!(graph.node(s), RelNode::Empty { .. }))
                    {
                        let base = members[0].anchors[0];
                        let base_cols = meta.output_schema[base.0 as usize].clone();
                        let proj_exprs: Vec<(ColId, MirExpr)> = cols
                            .iter()
                            .zip(base_cols.iter())
                            .map(|(&oc, &bc)| (oc, MirExpr::Col(bc)))
                            .collect();
                        if members[0].mode.distinct() {
                            let proj = graph.add_node(RelNode::Project {
                                input: base,
                                exprs: proj_exprs,
                            });
                            *graph.node_mut(id) = RelNode::Distinct { input: proj };
                        } else {
                            *graph.node_mut(id) = RelNode::Project {
                                input: base,
                                exprs: proj_exprs,
                            };
                        }
                        step_changed = true;
                    }
                }
            }
            _ => {}
        }
        if step_changed {
            changed = true;
            ref_counts = graph.compute_ref_counts();
        }
    }

    // 2. Drop inner order-only TopK (no limit/offset) beneath non-order-preserving operators,
    // looking through transparent unshared Project chains.
    for &id in &topo {
        if ref_counts[id.0 as usize] == 0 {
            continue;
        }
        let non_order_preserving_children: Vec<NodeId> = match graph.node(id) {
            RelNode::Filter { input, .. }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input } => vec![*input],
            RelNode::TopK {
                input, order_by, ..
            } if !order_by.is_empty() => vec![*input],
            RelNode::Join { left, right, .. } => vec![*left, *right],
            RelNode::UnionAll { inputs, .. } | RelNode::MultiwayJoin { inputs, .. } => {
                inputs.clone()
            }
            RelNode::RecursiveGroup { members } => members
                .iter()
                .flat_map(|m| m.anchors.iter().chain(m.steps.iter()).copied())
                .collect(),
            _ => Vec::new(),
        };
        for child in non_order_preserving_children {
            let mut parent = id;
            let mut cur = child;
            loop {
                if ref_counts[cur.0 as usize] != 1 {
                    break;
                }
                match graph.node(cur).clone() {
                    RelNode::Project { input, .. } | RelNode::Boundary { input } => {
                        parent = cur;
                        cur = input;
                    }
                    RelNode::TopK {
                        input: inner,
                        limit: None,
                        offset: None,
                        ..
                    } => {
                        graph.node_mut(parent).replace_child(cur, inner);
                        changed = true;
                        ref_counts = graph.compute_ref_counts();
                        cur = inner;
                    }
                    _ => break,
                }
            }
        }
    }

    if changed {
        graph.compact()?;
    }
    Ok(changed)
}

/// Whether an expression above `id` could see a row that `id` removes, if no boundary kept it
/// out.
///
/// It cannot if there are only projections above a scan. The scan runs its own filters first and
/// in order, and passes on only the rows for which each of them is TRUE. A `Filter` node does not
/// do: two that are merged become one `AND`, which evaluates the second condition even if the
/// first is NULL.
fn hides_rows(graph: &PlanGraph, mut id: NodeId) -> bool {
    loop {
        match graph.node(id) {
            RelNode::Project { input, .. } => id = *input,
            RelNode::Scan { .. } | RelNode::ViewScan { .. } | RelNode::Boundary { .. } => {
                return false;
            }
            RelNode::Values { .. }
            | RelNode::Empty { .. }
            | RelNode::TableFunc { .. }
            | RelNode::Filter { .. }
            | RelNode::UnionAll { .. }
            | RelNode::Negate { .. }
            | RelNode::Join { .. }
            | RelNode::MultiwayJoin { .. }
            | RelNode::Aggregate { .. }
            | RelNode::Distinct { .. }
            | RelNode::Window { .. }
            | RelNode::TopK { .. }
            | RelNode::RecursiveGroup { .. }
            | RelNode::RecursiveOutput { .. }
            | RelNode::RecursiveSelfRef { .. }
            | RelNode::Apply { .. } => return true,
        }
    }
}

/// Whether `id` returns nothing but negated rows, as is left of `EXCEPT` with an empty left side.
fn is_negated(graph: &PlanGraph, mut id: NodeId) -> bool {
    loop {
        match graph.node(id) {
            RelNode::Negate { .. } => return true,
            RelNode::Project { input, .. }
            | RelNode::Filter { input, .. }
            | RelNode::Boundary { input } => id = *input,
            _ => return false,
        }
    }
}

pub(super) fn replace_node_uses(graph: &mut PlanGraph, old: NodeId, new: NodeId) {
    if graph.root == old {
        graph.root = new;
    }
    if graph.materialized.remove(&old) {
        graph.materialized.insert(new);
    }
    for nid in 0..graph.nodes.len() {
        if nid != old.0 as usize {
            graph.nodes[nid].replace_child(old, new);
        }
    }
}

/// Conservative check whether evaluating `expr` as a condition cannot raise a runtime error
/// (division by zero, integer/timestamp overflow, fallible cast, cross-family comparison, or a
/// value that is not a Boolean).
#[doc(hidden)]
pub fn is_infallible_pred(expr: &MirExpr, cols: &[ColInfo]) -> bool {
    let is_bool = match expr {
        MirExpr::Literal(Value::Null) => true,
        _ => expr.inferred_type(cols) == Some(DataType::Bool),
    };
    is_bool && is_infallible_value(expr, cols)
}

/// The parser has no negative literals, only this below a minus.
fn is_negatable_literal(expr: &MirExpr) -> bool {
    match expr {
        MirExpr::Literal(Value::Int32(n)) => *n != i32::MIN,
        MirExpr::Literal(Value::Int64(n)) => *n != i64::MIN,
        MirExpr::Literal(value) => matches!(value, Value::Float32(_) | Value::Float64(_)),
        _ => false,
    }
}

/// Like [`is_infallible_pred`], for an operand of any type.
pub(super) fn is_infallible_value(expr: &MirExpr, cols: &[ColInfo]) -> bool {
    let comparable = |l: &MirExpr, r: &MirExpr| {
        matches!(
            resolve_join_key_pair(l.inferred_type(cols), r.inferred_type(cols)),
            Comparison::Fixed(_)
        )
    };
    match expr {
        MirExpr::Col(_) | MirExpr::Literal(_) | MirExpr::Duration(_) | MirExpr::Param { .. } => {
            true
        }
        MirExpr::Unary {
            op: UnaryOp::Neg,
            expr: e,
        } => is_negatable_literal(e),
        MirExpr::IsNull(e) | MirExpr::IsNotNull(e) => is_infallible_value(e, cols),
        MirExpr::Unary {
            op: UnaryOp::Not,
            expr: e,
        } => is_infallible_pred(e, cols),
        MirExpr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => is_infallible_pred(left, cols) && is_infallible_pred(right, cols),
        MirExpr::Binary {
            left,
            op:
                BinaryOp::Eq
                | BinaryOp::Ne
                | BinaryOp::Lt
                | BinaryOp::Le
                | BinaryOp::Gt
                | BinaryOp::Ge
                | BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom,
            right,
        } => {
            is_infallible_value(left, cols)
                && is_infallible_value(right, cols)
                && comparable(left, right)
        }
        MirExpr::Between {
            expr, low, high, ..
        } => {
            is_infallible_value(expr, cols)
                && is_infallible_value(low, cols)
                && is_infallible_value(high, cols)
                && comparable(expr, low)
                && comparable(expr, high)
        }
        MirExpr::InList { expr, list, .. } => {
            is_infallible_value(expr, cols)
                && list.iter().all(|item| match item {
                    MirExpr::Literal(Value::Null) => true,
                    MirExpr::Literal(_) => comparable(expr, item),
                    MirExpr::Unary {
                        op: UnaryOp::Neg,
                        expr: e,
                    } => is_negatable_literal(e) && comparable(expr, item),
                    _ => false,
                })
        }
        MirExpr::Like { expr, pattern, .. } => {
            is_infallible_value(expr, cols)
                && is_infallible_value(pattern, cols)
                && expr.inferred_type(cols) == Some(DataType::VarChar)
                && pattern.inferred_type(cols) == Some(DataType::VarChar)
        }
        // Results of one type need no cast.
        MirExpr::Case {
            operand: None,
            when_then,
            else_expr,
        } => {
            let ty = expr.inferred_type(cols);
            let is_result = |e: &MirExpr| {
                is_infallible_value(e, cols)
                    && (matches!(e, MirExpr::Literal(Value::Null)) || e.inferred_type(cols) == ty)
            };
            ty.is_some()
                && (when_then.iter()).all(|(c, e)| is_infallible_pred(c, cols) && is_result(e))
                && else_expr.as_deref().is_none_or(is_result)
        }
        _ => false,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BandSide {
    Left,
    Right,
}

#[inline]
fn clamp_i128_to_i64(v: i128) -> i64 {
    v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

#[inline]
fn intersect_safe(a_min: i64, a_max: i64, b_min: i64, b_max: i64) -> (i64, i64) {
    let lo = a_min.max(b_min);
    let hi = a_max.min(b_max);
    if lo > hi { (1, 0) } else { (lo, hi) }
}

/// Tighten `[min_s, max_s]` with the exact set of `col` values where `col + new_off` fits in `i64`.
fn tighten_safe_for_offset(min_s: i64, max_s: i64, new_off: i128) -> (i64, i64) {
    let req_lo = i128::from(i64::MIN) - new_off;
    let req_hi = i128::from(i64::MAX) - new_off;
    if req_lo > i128::from(i64::MAX) || req_hi < i128::from(i64::MIN) {
        return (1, 0);
    }
    intersect_safe(
        min_s,
        max_s,
        clamp_i128_to_i64(req_lo),
        clamp_i128_to_i64(req_hi),
    )
}

/// Parse a timestamp column plus optional constant duration offsets:
/// `col`, `col + dur`, `dur + col`, `col - dur`, or nested constant-duration shifts.
/// Returns `(col_id, side, total_offset_i128, min_safe_i64, max_safe_i64)`.
fn parse_ts_col_with_offset(
    expr: &MirExpr,
    l_set: &BTreeSet<ColId>,
    r_set: &BTreeSet<ColId>,
    cols: &[ColInfo],
) -> Option<(ColId, BandSide, i128, i64, i64)> {
    match expr {
        MirExpr::Col(c) => {
            if cols.get(c.0 as usize)?.data_type != DataType::Timestamp {
                return None;
            }
            let side = if l_set.contains(c) {
                BandSide::Left
            } else if r_set.contains(c) {
                BandSide::Right
            } else {
                return None;
            };
            Some((*c, side, 0, i64::MIN, i64::MAX))
        }
        MirExpr::Binary {
            left,
            op: BinaryOp::TsAdd,
            right,
        } => {
            if let MirExpr::Duration(d) = right.as_ref() {
                let (c, side, off, min_s, max_s) =
                    parse_ts_col_with_offset(left, l_set, r_set, cols)?;
                let new_off = off.checked_add(i128::from(*d))?;
                let (ns, xs) = tighten_safe_for_offset(min_s, max_s, new_off);
                Some((c, side, new_off, ns, xs))
            } else if let MirExpr::Duration(d) = left.as_ref() {
                let (c, side, off, min_s, max_s) =
                    parse_ts_col_with_offset(right, l_set, r_set, cols)?;
                let new_off = off.checked_add(i128::from(*d))?;
                let (ns, xs) = tighten_safe_for_offset(min_s, max_s, new_off);
                Some((c, side, new_off, ns, xs))
            } else {
                None
            }
        }
        MirExpr::Binary {
            left,
            op: BinaryOp::TsSub,
            right,
        } => {
            let MirExpr::Duration(d) = right.as_ref() else {
                return None;
            };
            let (c, side, off, min_s, max_s) = parse_ts_col_with_offset(left, l_set, r_set, cols)?;
            let new_off = off.checked_sub(i128::from(*d))?;
            let (ns, xs) = tighten_safe_for_offset(min_s, max_s, new_off);
            Some((c, side, new_off, ns, xs))
        }
        _ => None,
    }
}

fn parse_const_duration_for_diff(expr: &MirExpr) -> Option<i128> {
    match expr {
        MirExpr::Duration(us) => Some(i128::from(*us)),
        MirExpr::Literal(Value::Int64(us)) => Some(i128::from(*us)),
        MirExpr::Literal(Value::Int32(us)) => Some(i128::from(*us)),
        _ => None,
    }
}

struct ExtractedBandBound {
    l_col: ColId,
    r_col: ColId,
    lower: Option<(i128, bool)>,
    upper: Option<(i128, bool)>,
    l_safe: (i64, i64),
    r_safe: (i64, i64),
    has_ts_diff: bool,
}

fn try_extract_band_from_pred(
    pred: &MirExpr,
    l_set: &BTreeSet<ColId>,
    r_set: &BTreeSet<ColId>,
    cols: &[ColInfo],
) -> Option<ExtractedBandBound> {
    match pred {
        MirExpr::Between {
            expr,
            low,
            high,
            negated: false,
        } => {
            // Case 1: `r_ts + c BETWEEN l_ts + a AND l_ts + b` (or flipped `l_ts BETWEEN r_ts + a AND r_ts + b`)
            if let (
                Some((cm, sm, om, min_m, max_m)),
                Some((cl, sl, ol, min_l, max_l)),
                Some((ch, sh, oh, min_h, max_h)),
            ) = (
                parse_ts_col_with_offset(expr, l_set, r_set, cols),
                parse_ts_col_with_offset(low, l_set, r_set, cols),
                parse_ts_col_with_offset(high, l_set, r_set, cols),
            ) && sl == sh
                && cl == ch
                && sm != sl
            {
                let (lo_hi_min, lo_hi_max) = intersect_safe(min_l, max_l, min_h, max_h);
                return match sm {
                    BandSide::Right => Some(ExtractedBandBound {
                        l_col: cl,
                        r_col: cm,
                        lower: Some((ol - om, true)),
                        upper: Some((oh - om, true)),
                        l_safe: (lo_hi_min, lo_hi_max),
                        r_safe: (min_m, max_m),
                        has_ts_diff: false,
                    }),
                    BandSide::Left => Some(ExtractedBandBound {
                        l_col: cm,
                        r_col: cl,
                        lower: Some((om - oh, true)),
                        upper: Some((om - ol, true)),
                        l_safe: (min_m, max_m),
                        r_safe: (lo_hi_min, lo_hi_max),
                        has_ts_diff: false,
                    }),
                };
            }
            // Case 2: `(r_ts - l_ts) BETWEEN d_lo AND d_hi` (or `(l_ts - r_ts) BETWEEN d_lo AND d_hi`)
            if let MirExpr::Binary {
                left: a,
                op: BinaryOp::TsDiff,
                right: b,
            } = expr.as_ref()
                && let (Some(d_lo), Some(d_hi)) = (
                    parse_const_duration_for_diff(low),
                    parse_const_duration_for_diff(high),
                )
                && let (Some((ca, sa, oa, min_a, max_a)), Some((cb, sb, ob, min_b, max_b))) = (
                    parse_ts_col_with_offset(a, l_set, r_set, cols),
                    parse_ts_col_with_offset(b, l_set, r_set, cols),
                )
                // Difference overflow slices use unshifted timestamps. A
                // relative shift can move an exception inside those slices.
                && oa == ob
                && sa != sb
            {
                return match sa {
                    BandSide::Right => Some(ExtractedBandBound {
                        l_col: cb,
                        r_col: ca,
                        lower: Some((ob - oa + d_lo, true)),
                        upper: Some((ob - oa + d_hi, true)),
                        l_safe: (min_b, max_b),
                        r_safe: (min_a, max_a),
                        has_ts_diff: true,
                    }),
                    BandSide::Left => Some(ExtractedBandBound {
                        l_col: ca,
                        r_col: cb,
                        lower: Some((oa - ob - d_hi, true)),
                        upper: Some((oa - ob - d_lo, true)),
                        l_safe: (min_a, max_a),
                        r_safe: (min_b, max_b),
                        has_ts_diff: true,
                    }),
                };
            }
            None
        }
        MirExpr::Binary {
            left,
            op: op @ (BinaryOp::Le | BinaryOp::Lt | BinaryOp::Ge | BinaryOp::Gt),
            right,
        } => {
            // Case 1: direct timestamp inequality `lhs op rhs`
            if let (Some((c1, s1, o1, min1, max1)), Some((c2, s2, o2, min2, max2))) = (
                parse_ts_col_with_offset(left, l_set, r_set, cols),
                parse_ts_col_with_offset(right, l_set, r_set, cols),
            ) && s1 != s2
            {
                let (l_col, r_col, l_safe, r_safe, bound, is_lower, inc) = match s1 {
                    BandSide::Right => {
                        let b = o2 - o1;
                        let (is_lo, inc) = match op {
                            BinaryOp::Ge => (true, true),
                            BinaryOp::Gt => (true, false),
                            BinaryOp::Le => (false, true),
                            BinaryOp::Lt => (false, false),
                            _ => unreachable!(),
                        };
                        (c2, c1, (min2, max2), (min1, max1), b, is_lo, inc)
                    }
                    BandSide::Left => {
                        let b = o1 - o2;
                        let (is_lo, inc) = match op {
                            BinaryOp::Le => (true, true),
                            BinaryOp::Lt => (true, false),
                            BinaryOp::Ge => (false, true),
                            BinaryOp::Gt => (false, false),
                            _ => unreachable!(),
                        };
                        (c1, c2, (min1, max1), (min2, max2), b, is_lo, inc)
                    }
                };
                return Some(ExtractedBandBound {
                    l_col,
                    r_col,
                    lower: is_lower.then_some((bound, inc)),
                    upper: (!is_lower).then_some((bound, inc)),
                    l_safe,
                    r_safe,
                    has_ts_diff: false,
                });
            }
            // Case 2: `(a - b) op dur` or `dur op (a - b)`
            let (diff_expr, eff_op, d) = if let MirExpr::Binary {
                op: BinaryOp::TsDiff,
                ..
            } = left.as_ref()
            {
                (left.as_ref(), *op, parse_const_duration_for_diff(right)?)
            } else if let MirExpr::Binary {
                op: BinaryOp::TsDiff,
                ..
            } = right.as_ref()
            {
                let flipped = match op {
                    BinaryOp::Le => BinaryOp::Ge,
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::Ge => BinaryOp::Le,
                    BinaryOp::Gt => BinaryOp::Lt,
                    _ => unreachable!(),
                };
                (
                    right.as_ref(),
                    flipped,
                    parse_const_duration_for_diff(left)?,
                )
            } else {
                return None;
            };
            let MirExpr::Binary {
                left: a,
                op: BinaryOp::TsDiff,
                right: b,
            } = diff_expr
            else {
                return None;
            };
            let (ca, sa, oa, min_a, max_a) = parse_ts_col_with_offset(a, l_set, r_set, cols)?;
            let (cb, sb, ob, min_b, max_b) = parse_ts_col_with_offset(b, l_set, r_set, cols)?;
            if sa == sb || oa != ob {
                return None;
            }
            let (l_col, r_col, l_safe, r_safe, bound, is_lower, inc) = match sa {
                BandSide::Right => {
                    // (r + oa) - (l + ob) op d  <=>  r op l + (ob - oa + d)
                    let bound = ob - oa + d;
                    let (is_lo, inc) = match eff_op {
                        BinaryOp::Ge => (true, true),
                        BinaryOp::Gt => (true, false),
                        BinaryOp::Le => (false, true),
                        BinaryOp::Lt => (false, false),
                        _ => unreachable!(),
                    };
                    (cb, ca, (min_b, max_b), (min_a, max_a), bound, is_lo, inc)
                }
                BandSide::Left => {
                    // (l + oa) - (r + ob) op d  <=>  l + (oa - ob - d) op r
                    let bound = oa - ob - d;
                    let (is_lo, inc) = match eff_op {
                        BinaryOp::Le => (true, true),
                        BinaryOp::Lt => (true, false),
                        BinaryOp::Ge => (false, true),
                        BinaryOp::Gt => (false, false),
                        _ => unreachable!(),
                    };
                    (ca, cb, (min_a, max_a), (min_b, max_b), bound, is_lo, inc)
                }
            };
            Some(ExtractedBandBound {
                l_col,
                r_col,
                lower: is_lower.then_some((bound, inc)),
                upper: (!is_lower).then_some((bound, inc)),
                l_safe,
                r_safe,
                has_ts_diff: true,
            })
        }
        _ => None,
    }
}

/// Phase 2b: Recognize temporal band predicates on `Inner`/`Cross` joins before join reordering
/// can split conjuncts. Retains all original `residual` conjuncts in exact source order as
/// rechecks, and refuses to prune past any earlier potentially-failing conjunct.
pub fn extract_band_joins(graph: &mut PlanGraph) -> Result<bool> {
    let topo = graph.topological_order()?;
    let schemas = graph.compute_output_schemas()?;
    let mut changed = false;

    for id in topo {
        let RelNode::Join {
            left,
            right,
            kind: kind @ (JoinKind::Inner | JoinKind::Cross),
            residual,
            range_pred: None,
            ..
        } = graph.node(id)
        else {
            continue;
        };
        if residual.is_empty() || residual.iter().any(MirExpr::has_udf) {
            continue;
        }
        let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
        let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();

        // Accumulate bounds per `(l_col, r_col)` in deterministic first-seen order.
        struct PairAcc {
            l_col: ColId,
            r_col: ColId,
            lower: Option<(i128, bool)>,
            upper: Option<(i128, bool)>,
            l_safe: (i64, i64),
            r_safe: (i64, i64),
            has_ts_diff: bool,
        }
        let mut pairs: Vec<PairAcc> = Vec::new();
        let mut earlier_unsafe = false;
        let mut fallible_owner: Option<(ColId, ColId)> = None;

        for pred in residual {
            if let Some(ext) = try_extract_band_from_pred(pred, &l_set, &r_set, &graph.cols) {
                let this_pair = (ext.l_col, ext.r_col);
                let pred_fallible = ext.l_safe != (i64::MIN, i64::MAX)
                    || ext.r_safe != (i64::MIN, i64::MAX)
                    || ext.has_ts_diff;
                if earlier_unsafe || fallible_owner.is_some_and(|owner| owner != this_pair) {
                    // An earlier conjunct might raise an error on an out-of-band pair.
                    if pred_fallible {
                        earlier_unsafe = true;
                    }
                    continue;
                }
                if pred_fallible {
                    match fallible_owner {
                        None => fallible_owner = Some(this_pair),
                        Some(owner) if owner == this_pair => {}
                        Some(_) => earlier_unsafe = true,
                    }
                }
                let entry = match pairs
                    .iter_mut()
                    .find(|p| p.l_col == ext.l_col && p.r_col == ext.r_col)
                {
                    Some(p) => p,
                    None => {
                        pairs.push(PairAcc {
                            l_col: ext.l_col,
                            r_col: ext.r_col,
                            lower: None,
                            upper: None,
                            l_safe: (i64::MIN, i64::MAX),
                            r_safe: (i64::MIN, i64::MAX),
                            has_ts_diff: false,
                        });
                        pairs.last_mut().unwrap()
                    }
                };
                if let Some((off, inc)) = ext.lower {
                    entry.lower = match entry.lower {
                        None => Some((off, inc)),
                        Some((cur_off, cur_inc)) => {
                            if off > cur_off {
                                Some((off, inc))
                            } else if off == cur_off {
                                Some((off, cur_inc && inc))
                            } else {
                                Some((cur_off, cur_inc))
                            }
                        }
                    };
                }
                if let Some((off, inc)) = ext.upper {
                    entry.upper = match entry.upper {
                        None => Some((off, inc)),
                        Some((cur_off, cur_inc)) => {
                            if off < cur_off {
                                Some((off, inc))
                            } else if off == cur_off {
                                Some((off, cur_inc && inc))
                            } else {
                                Some((cur_off, cur_inc))
                            }
                        }
                    };
                }
                entry.l_safe =
                    intersect_safe(entry.l_safe.0, entry.l_safe.1, ext.l_safe.0, ext.l_safe.1);
                entry.r_safe =
                    intersect_safe(entry.r_safe.0, entry.r_safe.1, ext.r_safe.0, ext.r_safe.1);
                entry.has_ts_diff |= ext.has_ts_diff;
            } else if !is_infallible_pred(pred, &graph.cols) {
                earlier_unsafe = true;
            }
        }

        if let Some(chosen) = pairs
            .into_iter()
            .find(|p| p.lower.is_some() && p.upper.is_some())
        {
            let (lower_offset, lower_inclusive) = chosen.lower.unwrap();
            let (upper_offset, upper_inclusive) = chosen.upper.unwrap();
            let _ = kind;
            if let RelNode::Join {
                kind: jk,
                range_pred: rp,
                ..
            } = graph.node_mut(id)
            {
                *jk = JoinKind::Inner;
                *rp = Some(RangeJoinPred {
                    left_ts: MirExpr::Col(chosen.l_col),
                    right_ts: MirExpr::Col(chosen.r_col),
                    mode: RangeJoinMode::Band {
                        lower_offset,
                        lower_inclusive,
                        upper_offset,
                        upper_inclusive,
                        left_min_safe: chosen.l_safe.0,
                        left_max_safe: chosen.l_safe.1,
                        right_min_safe: chosen.r_safe.0,
                        right_max_safe: chosen.r_safe.1,
                        has_ts_diff: chosen.has_ts_diff,
                    },
                    asof_tie_cols: Vec::new(),
                });
                changed = true;
            }
        }
    }

    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ir::TableColRef;
    use crate::sql::ir::validate::validate;
    use crate::sql::opt::stats::{
        StaticStatsProvider, TableStats, TableStatsProvider, compute_meta,
    };
    use crate::types::{IndexDef, IndexId, TableId};

    fn make_table_scan(
        g: &mut PlanGraph,
        tid: u32,
        name: &str,
        ncols: usize,
        nullable: bool,
    ) -> (NodeId, Vec<ColId>) {
        let mut cols = Vec::new();
        let mut cids = Vec::new();
        for i in 0..ncols {
            let cid = g.mint_col(format!("{name}_c{i}"), DataType::Int64, nullable);
            cols.push((TableColRef::User(i), cid));
            cids.push(cid);
        }
        let n = g.add_node(RelNode::Scan {
            table_id: TableId(tid),
            table_name: name.into(),
            schema_version: 1,
            cols,
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        (n, cids)
    }

    fn eliminate_redundant(g: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<bool> {
        super::eliminate_redundant(g, &compute_meta(g, provider)?)
    }

    #[test]
    fn simplify_folds_constants_and_flips_negated_comparisons_without_folding_errors() {
        let mut g = PlanGraph::new();
        let (scan, cids) = make_table_scan(&mut g, 1, "t", 1, true);
        let c0 = cids[0];
        let filt = g.add_node(RelNode::Filter {
            input: scan,
            predicates: vec![
                // NOT (c0 < (2 + 3 * 4)) -> c0 >= 14
                MirExpr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c0)),
                        op: BinaryOp::Lt,
                        right: Box::new(MirExpr::Binary {
                            left: Box::new(MirExpr::Literal(Value::Int64(2))),
                            op: BinaryOp::Add,
                            right: Box::new(MirExpr::Binary {
                                left: Box::new(MirExpr::Literal(Value::Int64(3))),
                                op: BinaryOp::Mul,
                                right: Box::new(MirExpr::Literal(Value::Int64(4))),
                            }),
                        }),
                    }),
                },
                // Division by zero inside CASE must stay unfolded!
                MirExpr::Binary {
                    left: Box::new(MirExpr::Case {
                        operand: None,
                        when_then: vec![(
                            MirExpr::Literal(Value::Bool(false)),
                            MirExpr::Binary {
                                left: Box::new(MirExpr::Literal(Value::Int64(1))),
                                op: BinaryOp::Div,
                                right: Box::new(MirExpr::Literal(Value::Int64(0))),
                            },
                        )],
                        else_expr: Some(Box::new(MirExpr::Literal(Value::Int64(7)))),
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(7))),
                },
            ],
        });
        g.root = filt;
        g.output_cols = vec![c0];

        assert!(simplify_exprs(&mut g));
        validate(&g, false).unwrap();
        let RelNode::Filter { predicates, .. } = g.node(g.root) else {
            panic!("expected filter");
        };
        assert_eq!(
            predicates[0],
            MirExpr::Binary {
                left: Box::new(MirExpr::Col(c0)),
                op: BinaryOp::Ge,
                right: Box::new(MirExpr::Literal(Value::Int64(14))),
            }
        );
        // Second predicate folded cleanly to TRUE (and stripped by simplify_pred_list) because
        // eval_expr short-circuits CASE WHEN false!
        assert_eq!(predicates.len(), 1);
    }

    #[test]
    fn left_join_converts_to_inner_only_on_null_rejecting_where() {
        let mut g = PlanGraph::new();
        let (l, lc) = make_table_scan(&mut g, 1, "l", 1, false);
        let (r, rc) = make_table_scan(&mut g, 2, "r", 2, true);
        let j = g.add_node(RelNode::Join {
            left: l,
            right: r,
            kind: JoinKind::Left,
            mark_col: None,
            eq_keys: vec![crate::sql::ir::JoinEqKey {
                left: MirExpr::Col(lc[0]),
                right: MirExpr::Col(rc[0]),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        // Case A: IS NULL on right side is NOT null-rejecting -> must stay LeftJoin
        let f_keep = g.add_node(RelNode::Filter {
            input: j,
            predicates: vec![MirExpr::IsNull(Box::new(MirExpr::Col(rc[1])))],
        });
        g.root = f_keep;
        g.output_cols = vec![lc[0]];
        let _ = pushdown_predicates(&mut g).unwrap();
        validate(&g, false).unwrap();
        assert!(g.nodes.iter().any(|n| matches!(
            n,
            RelNode::Join {
                kind: JoinKind::Left,
                ..
            }
        )));

        // Case B: r.c1 > 5 IS null-rejecting -> must convert LeftJoin to InnerJoin and push!
        let mut g2 = PlanGraph::new();
        let (l2, lc2) = make_table_scan(&mut g2, 1, "l", 1, false);
        let (r2, rc2) = make_table_scan(&mut g2, 2, "r", 2, true);
        let j2 = g2.add_node(RelNode::Join {
            left: l2,
            right: r2,
            kind: JoinKind::Left,
            mark_col: None,
            eq_keys: vec![crate::sql::ir::JoinEqKey {
                left: MirExpr::Col(lc2[0]),
                right: MirExpr::Col(rc2[0]),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        let f_conv = g2.add_node(RelNode::Filter {
            input: j2,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(rc2[1])),
                op: BinaryOp::Gt,
                right: Box::new(MirExpr::Literal(Value::Int64(5))),
            }],
        });
        g2.root = f_conv;
        g2.output_cols = vec![lc2[0]];
        assert!(pushdown_predicates(&mut g2).unwrap());
        validate(&g2, false).unwrap();
        assert!(g2.nodes.iter().any(|n| matches!(
            n,
            RelNode::Join {
                kind: JoinKind::Inner,
                ..
            }
        )));
    }

    #[test]
    fn shared_cte_node_blocks_in_place_pushdown_and_unions_live_cols() {
        let mut g = PlanGraph::new();
        let (cte, c) = make_table_scan(&mut g, 1, "t", 3, false);
        // Consumer 1 uses c[0], filters c[0] > 10
        let c1_0 = g.mint_col("c1_0", DataType::Int64, false);
        let c1_1 = g.mint_col("c1_1", DataType::Int64, false);
        let p1 = g.add_node(RelNode::Project {
            input: cte,
            exprs: vec![(c1_0, MirExpr::Col(c[0])), (c1_1, MirExpr::Col(c[1]))],
        });
        let f1 = g.add_node(RelNode::Filter {
            input: p1,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(c1_0)),
                op: BinaryOp::Gt,
                right: Box::new(MirExpr::Literal(Value::Int64(10))),
            }],
        });
        // Consumer 2 uses c[1] only (not c[2]!)
        let c2_0 = g.mint_col("c2_0", DataType::Int64, false);
        let c2_1 = g.mint_col("c2_1", DataType::Int64, false);
        let p2 = g.add_node(RelNode::Project {
            input: cte,
            exprs: vec![(c2_0, MirExpr::Col(c[0])), (c2_1, MirExpr::Col(c[1]))],
        });
        let j = g.add_node(RelNode::Join {
            left: f1,
            right: p2,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![crate::sql::ir::JoinEqKey {
                left: MirExpr::Col(c1_0),
                right: MirExpr::Col(c2_1),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        g.root = j;
        g.output_cols = vec![c1_0, c2_1];

        let _ = pushdown_predicates(&mut g).unwrap();
        let _ = prune_columns(&mut g).unwrap();
        validate(&g, false).unwrap();

        // Shared Scan must NOT have Consumer 1's filter pushed into it!
        let scan = g
            .nodes
            .iter()
            .find(|n| matches!(n, RelNode::Scan { .. }))
            .unwrap();
        let RelNode::Scan {
            cols,
            pushed_filters,
            ..
        } = scan
        else {
            unreachable!()
        };
        assert!(
            pushed_filters.is_empty(),
            "shared CTE scan must not receive consumer-specific filter"
        );
        // c[0] (from consumer 1) and c[1] (from consumer 2) must survive; c[2] pruned!
        assert_eq!(cols.len(), 2);
    }

    #[test]
    fn redundant_eliminates_distinct_on_pk_and_preserves_ungrouped_empty_agg() {
        let mut provider = StaticStatsProvider::default();
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 100.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 16,
                indexes: vec![IndexDef {
                    index_id: IndexId(1),
                    table_id: TableId(1),
                    name: "t_pkey".into(),
                    column_indices: vec![0],
                    unique: true,
                    is_primary: true,
                }],
                col_types: vec![DataType::Int64],
                col_nullable: vec![false],
            },
        );

        // Distinct over PK scan -> eliminated
        let mut g = PlanGraph::new();
        let (scan, c) = make_table_scan(&mut g, 1, "t", 1, false);
        let dist = g.add_node(RelNode::Distinct { input: scan });
        g.root = dist;
        g.output_cols = vec![c[0]];
        assert!(eliminate_redundant(&mut g, &provider).unwrap());
        validate(&g, false).unwrap();
        assert!(matches!(g.node(g.root), RelNode::Scan { .. }));

        // Ungrouped Aggregate over Empty -> MUST NOT become Empty!
        let mut g2 = PlanGraph::new();
        let c0 = g2.mint_col("x", DataType::Int64, false);
        let emp = g2.add_node(RelNode::Empty { cols: vec![c0] });
        let cnt = g2.mint_col("cnt", DataType::Int64, false);
        let agg = g2.add_node(RelNode::Aggregate {
            input: emp,
            group_by: vec![],
            aggs: vec![(
                cnt,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        g2.root = agg;
        g2.output_cols = vec![cnt];
        let _ = eliminate_redundant(&mut g2, &provider).unwrap();
        validate(&g2, false).unwrap();
        assert!(matches!(g2.node(g2.root), RelNode::Aggregate { .. }));
    }

    #[test]
    fn pushdown_multi_conjunct_join_on_and_where_tracks_schemas_and_ref_counts() {
        let mut g = PlanGraph::new();
        let (a, ac) = make_table_scan(&mut g, 1, "a1", 2, false);
        let (b, bc) = make_table_scan(&mut g, 2, "b1", 2, false);
        let join = g.add_node(RelNode::Join {
            left: a,
            right: b,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![crate::sql::ir::JoinEqKey {
                left: MirExpr::Col(ac[1]),
                right: MirExpr::Col(bc[0]),
                null_safe: false,
            }],
            residual: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(bc[1])),
                op: BinaryOp::Gt,
                right: Box::new(MirExpr::Literal(Value::Int64(100))),
            }],
            range_pred: None,
            method: None,
        });
        let filt = g.add_node(RelNode::Filter {
            input: join,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(ac[0])),
                op: BinaryOp::Lt,
                right: Box::new(MirExpr::Literal(Value::Int64(5))),
            }],
        });
        g.root = filt;
        g.output_cols = vec![ac[0]];

        // Round 1 pushes WHERE into join.left (creating a new Filter node) and then pushes
        // join.residual into join.right in the SAME pass without stale-schema panic!
        assert!(pushdown_predicates(&mut g).unwrap());
        validate(&g, false).unwrap();
        // Round 2 pushes both newly created filters down into the Scans.
        assert!(pushdown_predicates(&mut g).unwrap());
        validate(&g, false).unwrap();
        assert!(!pushdown_predicates(&mut g).unwrap());

        let RelNode::Join {
            left,
            right,
            residual,
            ..
        } = g.node(g.root)
        else {
            panic!("expected Join at root");
        };
        assert!(residual.is_empty());
        let RelNode::Scan {
            pushed_filters: lf, ..
        } = g.node(*left)
        else {
            panic!("expected Scan on left");
        };
        let RelNode::Scan {
            pushed_filters: rf, ..
        } = g.node(*right)
        else {
            panic!("expected Scan on right");
        };
        assert_eq!(lf.len(), 1);
        assert_eq!(rf.len(), 1);
    }

    #[test]
    fn pushdown_join_changed_flag_is_local_not_pass_wide() {
        // Outer filter pushes into Scan/Project (setting pass `changed = true`), while a lower
        // Filter over LeftJoin has only a non-null-rejecting IS NULL predicate that cannot push.
        let mut g = PlanGraph::new();
        let (l, lc) = make_table_scan(&mut g, 1, "l", 2, false);
        let (r, rc) = make_table_scan(&mut g, 2, "r", 2, true);
        let lj = g.add_node(RelNode::Join {
            left: l,
            right: r,
            kind: JoinKind::Left,
            mark_col: None,
            eq_keys: vec![crate::sql::ir::JoinEqKey {
                left: MirExpr::Col(lc[0]),
                right: MirExpr::Col(rc[0]),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        let f_is_null = g.add_node(RelNode::Filter {
            input: lj,
            predicates: vec![MirExpr::IsNull(Box::new(MirExpr::Col(rc[1])))],
        });
        let p_c0 = g.mint_col("p_c0", DataType::Int64, false);
        let p_r1 = g.mint_col("p_r1", DataType::Int64, true);
        let proj = g.add_node(RelNode::Project {
            input: f_is_null,
            exprs: vec![(p_c0, MirExpr::Col(lc[0])), (p_r1, MirExpr::Col(rc[1]))],
        });
        let f_outer = g.add_node(RelNode::Filter {
            input: proj,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(p_c0)),
                op: BinaryOp::Gt,
                right: Box::new(MirExpr::Literal(Value::Int64(0))),
            }],
        });
        g.root = f_outer;
        g.output_cols = vec![p_c0];

        assert!(pushdown_predicates(&mut g).unwrap());
        validate(&g, false).unwrap();
        // Left join must remain Left, and IS NULL predicate must stay above it.
        assert!(g.nodes.iter().any(|n| matches!(
            n,
            RelNode::Join {
                kind: JoinKind::Left,
                ..
            }
        )));
    }

    #[test]
    fn prune_columns_handles_zero_live_union_all_including_shared_branch() {
        // Case A: unshared branches pruned to 0 columns beneath COUNT(*)
        let mut g = PlanGraph::new();
        let c0 = g.mint_col("v1", DataType::Int64, false);
        let c1 = g.mint_col("v2", DataType::Int64, false);
        let v1 = g.add_node(RelNode::Values {
            cols: vec![c0],
            rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
        });
        let v2 = g.add_node(RelNode::Values {
            cols: vec![c1],
            rows: vec![vec![MirExpr::Literal(Value::Int64(2))]],
        });
        let u_out = g.mint_col("u", DataType::Int64, false);
        let union = g.add_node(RelNode::UnionAll {
            inputs: vec![v1, v2],
            output_cols: vec![u_out],
        });
        let cnt = g.mint_col("cnt", DataType::Int64, false);
        let agg = g.add_node(RelNode::Aggregate {
            input: union,
            group_by: vec![],
            aggs: vec![(
                cnt,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        g.root = agg;
        g.output_cols = vec![cnt];

        assert!(prune_columns(&mut g).unwrap());
        validate(&g, false).unwrap();
        assert!(!prune_columns(&mut g).unwrap());

        let u_node = g
            .nodes
            .iter()
            .find(|n| matches!(n, RelNode::UnionAll { .. }))
            .unwrap();
        let RelNode::UnionAll { output_cols, .. } = u_node else {
            unreachable!()
        };
        assert!(output_cols.is_empty());

        // Case B: one branch of UnionAll is shared with another consumer that keeps a column!
        let mut g2 = PlanGraph::new();
        let (shared_scan, sc) = make_table_scan(&mut g2, 1, "t", 2, false);
        let (other_scan, oc) = make_table_scan(&mut g2, 2, "u", 2, false);
        let u2_c0 = g2.mint_col("u2_0", DataType::Int64, false);
        let u2_c1 = g2.mint_col("u2_1", DataType::Int64, false);
        let union2 = g2.add_node(RelNode::UnionAll {
            inputs: vec![shared_scan, other_scan],
            output_cols: vec![u2_c0, u2_c1],
        });
        let cnt2 = g2.mint_col("cnt2", DataType::Int64, false);
        let agg2 = g2.add_node(RelNode::Aggregate {
            input: union2,
            group_by: vec![],
            aggs: vec![(
                cnt2,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        // Second consumer of `shared_scan` keeps sc[1].
        let p_other_c = g2.mint_col("keep_sc1", DataType::Int64, false);
        let p_other = g2.add_node(RelNode::Project {
            input: shared_scan,
            exprs: vec![(p_other_c, MirExpr::Col(sc[1]))],
        });
        let cross = g2.add_node(RelNode::Join {
            left: agg2,
            right: p_other,
            kind: JoinKind::Cross,
            mark_col: None,
            eq_keys: vec![],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        g2.root = cross;
        g2.output_cols = vec![cnt2, p_other_c];
        let _ = oc;

        assert!(prune_columns(&mut g2).unwrap());
        validate(&g2, false).unwrap();
        // Fixed-point: second prune makes no further changes.
        assert!(!prune_columns(&mut g2).unwrap());
        validate(&g2, false).unwrap();
    }

    #[test]
    fn redundant_drops_dead_topk_beneath_project_but_preserves_limit_and_shared_topk() {
        let provider = StaticStatsProvider::default();

        // Case A: Aggregate -> Project -> TopK(no limit/offset) -> Scan => TopK eliminated
        let mut g = PlanGraph::new();
        let (scan, c) = make_table_scan(&mut g, 1, "big", 2, false);
        let topk = g.add_node(RelNode::TopK {
            input: scan,
            order_by: vec![crate::sql::ir::OrderKey {
                expr: MirExpr::Col(c[1]),
                asc: true,
                nulls_first: false,
            }],
            limit: None,
            offset: None,
        });
        let pk = g.mint_col("pk", DataType::Int64, false);
        let proj = g.add_node(RelNode::Project {
            input: topk,
            exprs: vec![(pk, MirExpr::Col(c[0]))],
        });
        let cnt = g.mint_col("cnt", DataType::Int64, false);
        let agg = g.add_node(RelNode::Aggregate {
            input: proj,
            group_by: vec![],
            aggs: vec![(
                cnt,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        g.root = agg;
        g.output_cols = vec![cnt];

        assert!(eliminate_redundant(&mut g, &provider).unwrap());
        validate(&g, false).unwrap();
        assert!(
            !g.nodes.iter().any(|n| matches!(n, RelNode::TopK { .. })),
            "dead order-only TopK beneath Project+Aggregate must be eliminated"
        );

        // Case B: TopK with limit: Some(5) beneath Project+Aggregate => MUST be preserved!
        let mut g2 = PlanGraph::new();
        let (scan2, c2) = make_table_scan(&mut g2, 1, "big", 2, false);
        let topk2 = g2.add_node(RelNode::TopK {
            input: scan2,
            order_by: vec![crate::sql::ir::OrderKey {
                expr: MirExpr::Col(c2[1]),
                asc: true,
                nulls_first: false,
            }],
            limit: Some(MirExpr::Literal(Value::Int64(5))),
            offset: None,
        });
        let pk2 = g2.mint_col("pk2", DataType::Int64, false);
        let proj2 = g2.add_node(RelNode::Project {
            input: topk2,
            exprs: vec![(pk2, MirExpr::Col(c2[0]))],
        });
        let cnt2 = g2.mint_col("cnt2", DataType::Int64, false);
        let agg2 = g2.add_node(RelNode::Aggregate {
            input: proj2,
            group_by: vec![],
            aggs: vec![(
                cnt2,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        g2.root = agg2;
        g2.output_cols = vec![cnt2];

        let _ = eliminate_redundant(&mut g2, &provider).unwrap();
        validate(&g2, false).unwrap();
        assert!(
            g2.nodes.iter().any(|n| matches!(n, RelNode::TopK { .. })),
            "TopK with LIMIT must be preserved"
        );

        // Case C: Shared TopK (referenced by two consumers) => MUST be preserved!
        let mut g3 = PlanGraph::new();
        let (scan3, c3) = make_table_scan(&mut g3, 1, "big", 2, false);
        let topk3 = g3.add_node(RelNode::TopK {
            input: scan3,
            order_by: vec![crate::sql::ir::OrderKey {
                expr: MirExpr::Col(c3[1]),
                asc: true,
                nulls_first: false,
            }],
            limit: None,
            offset: None,
        });
        let pk3 = g3.mint_col("pk3", DataType::Int64, false);
        let proj3 = g3.add_node(RelNode::Project {
            input: topk3,
            exprs: vec![(pk3, MirExpr::Col(c3[0]))],
        });
        let cnt3 = g3.mint_col("cnt3", DataType::Int64, false);
        let agg3 = g3.add_node(RelNode::Aggregate {
            input: proj3,
            group_by: vec![],
            aggs: vec![(
                cnt3,
                MirAggExpr {
                    kind: crate::sql::binder::AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        let pk3_b = g3.mint_col("pk3_b", DataType::Int64, false);
        let proj3_b = g3.add_node(RelNode::Project {
            input: topk3,
            exprs: vec![(pk3_b, MirExpr::Col(c3[0]))],
        });
        let join3 = g3.add_node(RelNode::Join {
            left: agg3,
            right: proj3_b,
            kind: JoinKind::Cross,
            mark_col: None,
            eq_keys: vec![],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        g3.root = join3;
        g3.output_cols = vec![cnt3, pk3_b];

        let _ = eliminate_redundant(&mut g3, &provider).unwrap();
        validate(&g3, false).unwrap();
        assert!(
            g3.nodes.iter().any(|n| matches!(n, RelNode::TopK { .. })),
            "shared TopK must not be stripped"
        );
    }

    #[test]
    fn simplify_negated_float_comparison_matches_total_cmp_and_simplifies_null_checks() {
        let mut g = PlanGraph::new();
        let c_float = g.mint_col("f", DataType::Float64, true);
        let c_not_null = g.mint_col("nn", DataType::Int64, false);
        let c_nullable = g.mint_col("nu", DataType::Int64, true);
        let scan = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "t".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), c_float),
                (TableColRef::User(1), c_not_null),
                (TableColRef::User(2), c_nullable),
            ],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });

        let orig_neg_lt = MirExpr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(MirExpr::Binary {
                left: Box::new(MirExpr::Col(c_float)),
                op: BinaryOp::Lt,
                right: Box::new(MirExpr::Literal(Value::Float64(0.0))),
            }),
        };

        let p_out_nn_is_null = g.mint_col("nn_is_null", DataType::Bool, false);
        let p_out_nn_is_not_null = g.mint_col("nn_is_not_null", DataType::Bool, false);
        let p_out_nu_is_null = g.mint_col("nu_is_null", DataType::Bool, false);
        let p_out_nu_is_not_null = g.mint_col("nu_is_not_null", DataType::Bool, false);
        let p_out_cmp = g.mint_col("cmp", DataType::Bool, true);
        let proj = g.add_node(RelNode::Project {
            input: scan,
            exprs: vec![
                (p_out_cmp, orig_neg_lt.clone()),
                (
                    p_out_nn_is_null,
                    MirExpr::IsNull(Box::new(MirExpr::Col(c_not_null))),
                ),
                (
                    p_out_nn_is_not_null,
                    MirExpr::IsNotNull(Box::new(MirExpr::Col(c_not_null))),
                ),
                (
                    p_out_nu_is_null,
                    MirExpr::IsNull(Box::new(MirExpr::Col(c_nullable))),
                ),
                (
                    p_out_nu_is_not_null,
                    MirExpr::IsNotNull(Box::new(MirExpr::Col(c_nullable))),
                ),
            ],
        });
        g.root = proj;
        g.output_cols = vec![
            p_out_cmp,
            p_out_nn_is_null,
            p_out_nn_is_not_null,
            p_out_nu_is_null,
            p_out_nu_is_not_null,
        ];

        assert!(simplify_exprs(&mut g));
        validate(&g, false).unwrap();

        let RelNode::Project { exprs, .. } = g.node(g.root) else {
            panic!("expected Project");
        };
        let simplified_cmp = &exprs[0].1;
        assert_eq!(
            *simplified_cmp,
            MirExpr::Binary {
                left: Box::new(MirExpr::Col(c_float)),
                op: BinaryOp::Ge,
                right: Box::new(MirExpr::Literal(Value::Float64(0.0))),
            }
        );

        // Verify exact semantic equivalence between `NOT (f < 0.0)` and `f >= 0.0` across
        // total_cmp edge cases (-NaN, -0.0, +0.0, +1.0, +NaN, NULL).
        let mut slots = BTreeMap::new();
        slots.insert(c_float, 0usize);
        let bound_orig = orig_neg_lt.to_bound_expr(&slots, &g.cols).unwrap();
        let bound_simp = simplified_cmp.to_bound_expr(&slots, &g.cols).unwrap();
        for sample in [
            Value::Float64(-f64::NAN),
            Value::Float64(-1.0),
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float64(1.0),
            Value::Float64(f64::NAN),
            Value::Null,
        ] {
            let v_orig = eval_expr(&bound_orig, std::slice::from_ref(&sample), &[]).unwrap();
            let v_simp = eval_expr(&bound_simp, std::slice::from_ref(&sample), &[]).unwrap();
            assert_eq!(v_orig, v_simp, "mismatch on float sample {sample:?}");
        }

        // Non-nullable IS [NOT] NULL simplified to constants; nullable IS [NOT] NULL preserved.
        assert_eq!(exprs[1].1, MirExpr::Literal(Value::Bool(false)));
        assert_eq!(exprs[2].1, MirExpr::Literal(Value::Bool(true)));
        assert!(matches!(exprs[3].1, MirExpr::IsNull(_)));
        assert!(matches!(exprs[4].1, MirExpr::IsNotNull(_)));
    }

    #[test]
    fn empty_propagation_across_joins_union_all_and_grouped_aggregate() {
        let provider = StaticStatsProvider::default();

        // 1. Inner, Cross, Semi with either side empty -> Empty.
        for (kind, empty_left) in [
            (JoinKind::Inner, true),
            (JoinKind::Inner, false),
            (JoinKind::Cross, false),
            (JoinKind::Semi, false),
            (JoinKind::Left, true),
            (JoinKind::Anti, true),
        ] {
            let mut g = PlanGraph::new();
            let (l, lc) = if empty_left {
                let c = g.mint_col("l0", DataType::Int64, false);
                (g.add_node(RelNode::Empty { cols: vec![c] }), vec![c])
            } else {
                make_table_scan(&mut g, 1, "l", 1, false)
            };
            let (r, rc) = if !empty_left {
                let c = g.mint_col("r0", DataType::Int64, false);
                (g.add_node(RelNode::Empty { cols: vec![c] }), vec![c])
            } else {
                make_table_scan(&mut g, 2, "r", 1, false)
            };
            let eq_keys = if kind == JoinKind::Cross {
                vec![]
            } else {
                vec![crate::sql::ir::JoinEqKey {
                    left: MirExpr::Col(lc[0]),
                    right: MirExpr::Col(rc[0]),
                    null_safe: false,
                }]
            };
            let j = g.add_node(RelNode::Join {
                left: l,
                right: r,
                kind,
                mark_col: None,
                eq_keys,
                residual: vec![],
                range_pred: None,
                method: None,
            });
            g.root = j;
            g.output_cols = vec![lc[0]];
            assert!(eliminate_redundant(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();
            assert!(
                matches!(g.node(g.root), RelNode::Empty { .. }),
                "expected Empty for {kind:?} (empty_left={empty_left})"
            );
        }

        // 2. Left join with right-empty MUST NOT become Empty (preserves NULL-padded left rows).
        {
            let mut g = PlanGraph::new();
            let (l, lc) = make_table_scan(&mut g, 1, "l", 1, false);
            let r_c = g.mint_col("r0", DataType::Int64, true);
            let r = g.add_node(RelNode::Empty { cols: vec![r_c] });
            let j = g.add_node(RelNode::Join {
                left: l,
                right: r,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys: vec![crate::sql::ir::JoinEqKey {
                    left: MirExpr::Col(lc[0]),
                    right: MirExpr::Col(r_c),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            g.root = j;
            g.output_cols = vec![lc[0], r_c];
            let _ = eliminate_redundant(&mut g, &provider).unwrap();
            validate(&g, false).unwrap();
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Left,
                    ..
                }
            ));
        }

        // 3. Anti join with right-empty simplifies directly to `left` Scan!
        {
            let mut g = PlanGraph::new();
            let (l, lc) = make_table_scan(&mut g, 1, "l", 1, false);
            let r_c = g.mint_col("r0", DataType::Int64, false);
            let r = g.add_node(RelNode::Empty { cols: vec![r_c] });
            let j = g.add_node(RelNode::Join {
                left: l,
                right: r,
                kind: JoinKind::Anti,
                mark_col: None,
                eq_keys: vec![crate::sql::ir::JoinEqKey {
                    left: MirExpr::Col(lc[0]),
                    right: MirExpr::Col(r_c),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            g.root = j;
            g.output_cols = vec![lc[0]];
            assert!(eliminate_redundant(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();
            assert!(matches!(g.node(g.root), RelNode::Scan { .. }));
        }

        // 4. UnionAll: one empty branch -> Project over non-empty; all empty -> Empty.
        {
            let mut g = PlanGraph::new();
            let (s, sc) = make_table_scan(&mut g, 1, "t", 1, false);
            let ec = g.mint_col("e0", DataType::Int64, false);
            let emp = g.add_node(RelNode::Empty { cols: vec![ec] });
            let uc = g.mint_col("u0", DataType::Int64, false);
            let u = g.add_node(RelNode::UnionAll {
                inputs: vec![emp, s],
                output_cols: vec![uc],
            });
            g.root = u;
            g.output_cols = vec![uc];
            assert!(eliminate_redundant(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();
            assert!(matches!(g.node(g.root), RelNode::Project { .. }));
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::UnionAll { .. }))
            );
            let _ = sc;
        }
        {
            let mut g = PlanGraph::new();
            let e1c = g.mint_col("e1", DataType::Int64, false);
            let e2c = g.mint_col("e2", DataType::Int64, false);
            let e1 = g.add_node(RelNode::Empty { cols: vec![e1c] });
            let e2 = g.add_node(RelNode::Empty { cols: vec![e2c] });
            let uc = g.mint_col("u0", DataType::Int64, false);
            let u = g.add_node(RelNode::UnionAll {
                inputs: vec![e1, e2],
                output_cols: vec![uc],
            });
            g.root = u;
            g.output_cols = vec![uc];
            assert!(eliminate_redundant(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();
            assert!(matches!(g.node(g.root), RelNode::Empty { .. }));
        }

        // 5. Grouped Aggregate over Empty -> Empty!
        {
            let mut g = PlanGraph::new();
            let c0 = g.mint_col("g", DataType::Int64, false);
            let emp = g.add_node(RelNode::Empty { cols: vec![c0] });
            let cnt = g.mint_col("cnt", DataType::Int64, false);
            let agg = g.add_node(RelNode::Aggregate {
                input: emp,
                group_by: vec![c0],
                aggs: vec![(
                    cnt,
                    MirAggExpr {
                        kind: crate::sql::binder::AggKind::CountStar,
                        args: Vec::new(),
                        filter: None,
                        distinct: false,
                        order_by: Vec::new(),
                        output_type: DataType::Int64,
                    },
                )],
            });
            g.root = agg;
            g.output_cols = vec![c0, cnt];
            assert!(eliminate_redundant(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();
            assert!(matches!(g.node(g.root), RelNode::Empty { .. }));
        }
    }

    #[test]
    fn prune_columns_drops_dead_window_and_its_unused_order_cols() {
        let mut g = PlanGraph::new();
        let (scan, sc) = make_table_scan(&mut g, 1, "t", 2, false);
        let rn = g.mint_col("rn", DataType::Int64, false);
        let win = g.add_node(RelNode::Window {
            input: scan,
            partition_by: vec![],
            order_by: vec![crate::sql::ir::OrderKey {
                expr: MirExpr::Col(sc[1]),
                asc: true,
                nulls_first: false,
            }],
            funcs: vec![(
                rn,
                crate::sql::ir::MirWindowExpr {
                    func: crate::sql::binder::WindowFuncKind::RowNumber,
                    args: vec![],
                    frame: crate::sql::binder::WindowFrameSpec {
                        units: crate::sql::binder::WindowFrameUnits::Rows,
                        start: crate::sql::binder::WindowFrameBoundSpec::UnboundedPreceding,
                        end: crate::sql::binder::WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                    nullable: false,
                },
            )],
        });
        let out_c = g.mint_col("out_c0", DataType::Int64, false);
        let proj = g.add_node(RelNode::Project {
            input: win,
            exprs: vec![(out_c, MirExpr::Col(sc[0]))],
        });
        g.root = proj;
        g.output_cols = vec![out_c];

        assert!(prune_columns(&mut g).unwrap());
        validate(&g, false).unwrap();

        assert!(
            !g.nodes.iter().any(|n| matches!(n, RelNode::Window { .. })),
            "dead Window with zero live funcs must be dropped:\n{}",
            g.explain_logical(None)
        );
        let scan_node = g
            .nodes
            .iter()
            .find(|n| matches!(n, RelNode::Scan { .. }))
            .unwrap();
        let RelNode::Scan { cols, .. } = scan_node else {
            unreachable!()
        };
        assert_eq!(
            cols.len(),
            1,
            "unused window order col sc[1] must be pruned"
        );
    }

    #[test]
    fn only_conditions_that_cannot_fail_are_infallible() {
        let mut g = PlanGraph::new();
        let mut col = |name, ty| MirExpr::Col(g.mint_col(name, ty, true));
        let int = col("int", DataType::Int64);
        let text = col("text", DataType::VarChar);
        let flag = col("flag", DataType::Bool);
        let at = col("at", DataType::Timestamp);
        let lit = |v| MirExpr::Literal(v);
        let bin = |l: &MirExpr, op, r: &MirExpr| MirExpr::Binary {
            left: Box::new(l.clone()),
            op,
            right: Box::new(r.clone()),
        };
        let not = |e: &MirExpr| MirExpr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(e.clone()),
        };
        let neg = |e: &MirExpr| MirExpr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(e.clone()),
        };
        let is_in = |e: &MirExpr, list: &[MirExpr]| MirExpr::InList {
            expr: Box::new(e.clone()),
            list: list.to_vec(),
            negated: false,
        };
        let [one, null, word] = [
            lit(Value::Int64(1)),
            lit(Value::Null),
            lit(Value::VarChar("a".into())),
        ];
        let param = MirExpr::Param {
            index: 1,
            data_type: None,
        };
        let division = bin(&one, BinaryOp::Div, &int);

        for safe in [
            flag.clone(),
            null.clone(),
            not(&flag),
            bin(&flag, BinaryOp::And, &null),
            bin(&int, BinaryOp::Lt, &one),
            is_in(&int, &[one.clone(), lit(Value::Float64(2.5)), null.clone()]),
            is_in(&text, &[word.clone(), null.clone()]),
            is_in(&int, &[]),
            MirExpr::IsNull(Box::new(param.clone())),
            bin(&int, BinaryOp::Lt, &neg(&one)),
            is_in(&int, &[neg(&one), neg(&lit(Value::Float64(2.5)))]),
        ] {
            assert!(is_infallible_pred(&safe, &g.cols), "{safe:?}");
        }
        for fallible in [
            // Not a Boolean, which fails for each row where it is not NULL.
            int.clone(),
            param.clone(),
            not(&text),
            bin(&flag, BinaryOp::Or, &text),
            // The comparison can fail, or an operand.
            bin(&int, BinaryOp::Eq, &word),
            bin(&int, BinaryOp::Lt, &param),
            bin(&division, BinaryOp::Lt, &one),
            is_in(&int, &[one.clone(), word.clone()]),
            is_in(&at, std::slice::from_ref(&word)),
            is_in(&int, &[one.clone(), int.clone()]),
            is_in(&int, std::slice::from_ref(&division)),
            is_in(&division, std::slice::from_ref(&one)),
            MirExpr::IsNull(Box::new(division.clone())),
            // Overflows for some rows, or always.
            bin(&int, BinaryOp::Lt, &neg(&int)),
            bin(&int, BinaryOp::Lt, &neg(&lit(Value::Int64(i64::MIN)))),
            bin(&int, BinaryOp::Lt, &neg(&word)),
            is_in(&text, &[neg(&one)]),
        ] {
            assert!(!is_infallible_pred(&fallible, &g.cols), "{fallible:?}");
        }
    }

    #[test]
    fn boundary_stays_unless_a_scan_does_all_the_filtering() {
        let greater = |c, v| MirExpr::Binary {
            left: Box::new(MirExpr::Col(c)),
            op: BinaryOp::Gt,
            right: Box::new(MirExpr::Literal(Value::Int64(v))),
        };
        // Column pruning and removal work through the boundary, `keep` puts a filter inside that
        // a scan has not taken over.
        for keep in [false, true] {
            let mut g = PlanGraph::new();
            let (scan, c) = make_table_scan(&mut g, 1, "t", 3, true);
            let mut inner = scan;
            if keep {
                inner = g.add_node(RelNode::Filter {
                    input: scan,
                    predicates: vec![greater(c[0], 1)],
                });
            } else if let RelNode::Scan { pushed_filters, .. } = g.node_mut(scan) {
                pushed_filters.push(greater(c[0], 1));
            }
            let content = g.add_node(RelNode::Project {
                input: inner,
                exprs: c.iter().map(|&c| (c, MirExpr::Col(c))).collect(),
            });
            let boundary = g.add_node(RelNode::Boundary { input: content });
            g.root = boundary;
            g.output_cols = vec![c[1]];
            validate(&g, false).unwrap();

            assert!(prune_columns(&mut g).unwrap());
            let RelNode::Scan { cols, .. } = g.node(scan) else {
                unreachable!()
            };
            assert_eq!(cols.len(), 2, "the filter column and the output column");

            eliminate_redundant(&mut g, &StaticStatsProvider::default()).unwrap();
            validate(&g, false).unwrap();
            let kept = (g.topological_order().unwrap())
                .into_iter()
                .any(|id| matches!(g.node(id), RelNode::Boundary { .. }));
            assert_eq!(kept, keep);
        }
    }

    /// PL-4: conditions may only move to the front of an `OR` if they do not fail there for a row
    /// that did not reach them before.
    #[test]
    fn common_conditions_of_an_or_move_out_of_it() {
        let mut g = PlanGraph::new();
        let cols = ["a", "b", "c"].map(|name| g.mint_col(name, DataType::Int64, true));
        let bin = |left: &MirExpr, op, right: &MirExpr| MirExpr::Binary {
            left: Box::new(left.clone()),
            op,
            right: Box::new(right.clone()),
        };
        let int = |n| MirExpr::Literal(Value::Int64(n));
        let [a, b, c] = cols.map(|col| bin(&MirExpr::Col(col), BinaryOp::Eq, &int(1)));
        // 10 / a > 1
        let ratio = bin(&int(10), BinaryOp::Div, &MirExpr::Col(cols[0]));
        let fails = bin(&ratio, BinaryOp::Gt, &int(1));
        let and = |parts: &[&MirExpr]| {
            let parts = parts.iter().map(|&part| part.clone());
            parts.reduce(|l, r| bin(&l, BinaryOp::And, &r)).unwrap()
        };
        let or = |l: &MirExpr, r: &MirExpr| bin(l, BinaryOp::Or, r);
        for (expr, expected) in [
            (
                or(&and(&[&a, &b]), &and(&[&a, &c])),
                Some(vec![a.clone(), or(&b, &c)]),
            ),
            (
                or(&and(&[&b, &a]), &and(&[&c, &a])),
                Some(vec![a.clone(), or(&b, &c)]),
            ),
            (or(&a, &and(&[&a, &fails])), Some(vec![a.clone()])),
            (
                or(&and(&[&a, &b]), &and(&[&b, &a])),
                Some(vec![a.clone(), b.clone()]),
            ),
            (or(&and(&[&a, &b]), &c), None),
            // It can fail, so it only moves if it was evaluated first anyway.
            (or(&and(&[&b, &fails]), &and(&[&c, &fails])), None),
            (or(&and(&[&fails, &b]), &and(&[&c, &fails])), None),
            (
                or(&and(&[&fails, &b]), &and(&[&fails, &c])),
                Some(vec![fails.clone(), or(&b, &c)]),
            ),
            (
                or(&and(&[&a, &fails, &b]), &and(&[&a, &fails, &c])),
                Some(vec![a.clone(), fails.clone(), or(&b, &c)]),
            ),
        ] {
            assert_eq!(common_conditions(&expr, &g.cols), expected, "{expr:?}");
        }
    }
}
