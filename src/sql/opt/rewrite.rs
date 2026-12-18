//! Phase 2: Fixed-point logical rewrites over `PlanGraph`:
//! - Expression simplification & safe constant folding
//! - CNF predicate pushdown (including null-rejecting `Left -> Inner` conversion)
//! - Top-down `ColId` dead-column pruning (unioning liveness across shared DAG nodes)
//! - Redundant operator elimination & `Empty` propagation

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::{AggKind, JoinKind};
use crate::sql::expr::{BinaryOp, ScalarFunc, UnaryOp, eval_expr};
use crate::sql::ir::lower::try_extract_join_eq_key;
use crate::sql::ir::{
    ApplyKind, ColId, ColInfo, MirAggExpr, MirExpr, NodeId, PlanGraph, RelNode, collect_mir_chain,
    fold_balanced_mir,
};
use crate::sql::opt::stats::{TableStatsProvider, compute_meta, is_unique_on};
use crate::types::{DataType, Value};

/// `COUNT(x)` of a column that is never NULL counts rows, so it is `COUNT(*)`. The argument
/// then leaves the live columns, and a count no longer decodes or gathers its payload.
fn simplify_count(agg: &mut MirAggExpr, cols: &[ColInfo]) -> bool {
    let never_null = match &agg.arg {
        Some(MirExpr::Col(c)) => !cols[c.0 as usize].nullable,
        Some(MirExpr::Literal(v)) => !matches!(v, Value::Null),
        _ => false,
    };
    if agg.kind != AggKind::Count || agg.distinct || !never_null {
        return false;
    }
    agg.kind = AggKind::CountStar;
    agg.arg = None;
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
                changed |= simplify_scan_pred_list(pushed_filters, &cols);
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
            RelNode::Filter { predicates, .. } => {
                changed |= simplify_pred_list(predicates, &cols);
            }
            RelNode::Project { exprs, .. } => {
                for (_, e) in exprs {
                    changed |= simplify_expr_in_place(e, &cols);
                }
            }
            RelNode::Join {
                eq_keys, residual, ..
            } => {
                for k in eq_keys {
                    changed |= simplify_expr_in_place(&mut k.left, &cols);
                    changed |= simplify_expr_in_place(&mut k.right, &cols);
                }
                changed |= simplify_pred_list(residual, &cols);
            }
            RelNode::Aggregate { aggs, .. } => {
                for (_, a) in aggs {
                    if let Some(ref mut arg) = a.arg {
                        changed |= simplify_expr_in_place(arg, &cols);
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
                    changed |= simplify_expr_in_place(&mut o.expr, &cols);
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
            | RelNode::Distinct { .. }
            | RelNode::Apply { .. } => {}
        }
    }

    changed
}

const MAX_FLAT_SCAN_FILTERS: usize = 16;

fn is_access_path_candidate(pred: &MirExpr) -> bool {
    matches!(
        pred,
        MirExpr::Binary {
            op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge,
            ..
        } | MirExpr::Between { negated: false, .. }
            | MirExpr::InList { negated: false, .. }
            | MirExpr::IsNull(_)
    )
}

/// Keep access-path candidates at top level (up to `MAX_FLAT_SCAN_FILTERS`) and fold any excess
/// scan conjuncts into a single balanced `AND` tree so downstream vectorized `ColumnPredicate`
/// folding in `PaxScan` never builds a deep linear chain.
fn compact_scan_filters(preds: &mut Vec<MirExpr>) {
    if preds.len() <= MAX_FLAT_SCAN_FILTERS {
        return;
    }
    let mut kept = Vec::with_capacity(MAX_FLAT_SCAN_FILTERS + 1);
    let mut bulk = Vec::with_capacity(preds.len());
    for p in preds.drain(..) {
        if kept.len() < MAX_FLAT_SCAN_FILTERS && is_access_path_candidate(&p) {
            kept.push(p);
        } else {
            bulk.push(p);
        }
    }
    if !bulk.is_empty() {
        kept.push(fold_balanced_mir(bulk, BinaryOp::And));
    }
    *preds = kept;
}

fn simplify_scan_pred_list(preds: &mut Vec<MirExpr>, cols: &[ColInfo]) -> bool {
    let orig = preds.clone();
    simplify_pred_list(preds, cols);
    compact_scan_filters(preds);
    *preds != orig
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
    if flat
        .iter()
        .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null)))
    {
        flat = vec![MirExpr::Literal(Value::Bool(false))];
    }
    *preds = flat;
    *preds != orig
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
        MirExpr::Col(_) | MirExpr::Param { .. } | MirExpr::Literal(_) => return expr,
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
                MirExpr::Literal(_) => MirExpr::Literal(Value::Bool(false)),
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
                MirExpr::Literal(_) => MirExpr::Literal(Value::Bool(true)),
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
            if inner.inferred_type(cols) == Some(target) {
                inner
            } else {
                MirExpr::Cast {
                    expr: Box::new(inner),
                    target,
                }
            }
        }
        MirExpr::ScalarFunc { func, args } => {
            let args: Vec<MirExpr> = args.into_iter().map(|a| simplify_expr(a, cols)).collect();
            if func == ScalarFunc::Coalesce
                && let Some(first) = args.first()
                && let MirExpr::Literal(v) = first
                && !matches!(v, Value::Null)
            {
                return MirExpr::Literal(v.clone());
            }
            MirExpr::ScalarFunc { func, args }
        }
    };

    // Safe constant folding: only fold expressions with zero ColIds and zero Params,
    // and only if evaluation succeeds without error (preserving untaken error branches).
    if !matches!(simplified, MirExpr::Literal(_))
        && !simplified.has_cols()
        && !simplified.has_params()
    {
        let empty = BTreeMap::new();
        if let Ok(bound) = simplified.to_bound_expr(&empty, cols)
            && let Ok(val) = eval_expr(&bound, &[], &[])
        {
            return MirExpr::Literal(val);
        }
    }

    simplified
}

/// Conservative check whether evaluating `expr` cannot raise a runtime error (div-by-zero,
/// integer overflow, cast failure, etc.).
fn is_infallible(expr: &MirExpr) -> bool {
    match expr {
        MirExpr::Col(_) | MirExpr::Literal(_) => true,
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
            expr, low, high, ..
        } => {
            expr_is_null_when_all_null(expr, nullable_cols)
                || expr_is_null_when_all_null(low, nullable_cols)
                || expr_is_null_when_all_null(high, nullable_cols)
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
        MirExpr::ScalarFunc { func, args } => match func {
            ScalarFunc::Lower
            | ScalarFunc::Upper
            | ScalarFunc::Length
            | ScalarFunc::Trim
            | ScalarFunc::Abs => args
                .first()
                .is_some_and(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::Substring => args
                .iter()
                .any(|a| expr_is_null_when_all_null(a, nullable_cols)),
            ScalarFunc::Coalesce | ScalarFunc::Concat | ScalarFunc::NullIf => false,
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
    let mut schemas = graph.compute_output_schemas()?;
    let mut ref_counts = graph.compute_ref_counts();
    let topo = graph.topological_order()?;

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

        let mut step_changed = false;
        match graph.node(input).clone() {
            RelNode::Scan {
                mut pushed_filters, ..
            } => {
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
                compact_scan_filters(&mut flat);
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
                    if safe_to_sub {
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
                ..
            } => {
                let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
                let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();

                // Check if any WHERE predicate rejects NULL-padded right rows on a LEFT JOIN -> convert to INNER!
                let mut join_converted = false;
                if kind == JoinKind::Left && predicates.iter().any(|p| is_null_rejecting(p, &r_set))
                {
                    kind = JoinKind::Inner;
                    join_converted = true;
                }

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
                        if !refs.is_empty() && refs.iter().all(|c| part_cols.contains(c)) {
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

fn is_cheap_substitutable(expr: &MirExpr) -> bool {
    matches!(
        expr,
        MirExpr::Col(_) | MirExpr::Literal(_) | MirExpr::Param { .. }
    )
}

fn node_output_schema(node: &RelNode, schemas: &[Vec<ColId>]) -> Vec<ColId> {
    match node {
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
    }
}

/// Pass 2c: Top-down `ColId` dead-column pruning (unioning required columns across all parents
/// of shared DAG nodes).
pub fn prune_columns(graph: &mut PlanGraph) -> Result<bool> {
    let n = graph.nodes.len();
    let orig_schemas = graph.compute_output_schemas()?;
    let topo = graph.topological_order()?;

    let mut live: Vec<BTreeSet<ColId>> = vec![BTreeSet::new(); n];
    for &c in &graph.output_cols {
        live[graph.root.0 as usize].insert(c);
    }

    // Propagate liveness top-down (reverse topological order).
    for &id in topo.iter().rev() {
        let idx = id.0 as usize;
        let cur_live = live[idx].clone();

        match graph.node(id) {
            RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Values { .. }
            | RelNode::Empty { .. } => {}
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
                    let ch_schema = &orig_schemas[ch.0 as usize];
                    let child = &mut live[ch.0 as usize];
                    for &pos in &live_positions {
                        if let Some(&cc) = ch_schema.get(pos) {
                            child.insert(cc);
                        }
                    }
                }
            }
            RelNode::Negate { input } | RelNode::Distinct { input } => {
                // All columns of Distinct/Negate determine tuple identity!
                let child = &mut live[input.0 as usize];
                child.extend(orig_schemas[input.0 as usize].iter().copied());
            }
            RelNode::Join {
                left,
                right,
                eq_keys,
                residual,
                ..
            } => {
                let l_schema: BTreeSet<ColId> =
                    orig_schemas[left.0 as usize].iter().copied().collect();
                let r_schema: BTreeSet<ColId> =
                    orig_schemas[right.0 as usize].iter().copied().collect();
                let mut needed = cur_live;
                for k in eq_keys {
                    k.left.collect_cols(&mut needed);
                    k.right.collect_cols(&mut needed);
                }
                for r in residual {
                    r.collect_cols(&mut needed);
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
                    orig_schemas[input.0 as usize].iter().copied().collect();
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
            RelNode::Apply { outer, inner, .. } => {
                live[outer.0 as usize].extend(orig_schemas[outer.0 as usize].iter().copied());
                live[inner.0 as usize].extend(orig_schemas[inner.0 as usize].iter().copied());
            }
        }
    }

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
pub fn eliminate_redundant(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let mut changed = false;
    let meta = compute_meta(graph, provider)?;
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
                    || predicates
                        .iter()
                        .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null)))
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
                                is_cheap_substitutable(e)
                                    || use_count.get(c).copied().unwrap_or(0) <= 1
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
                let is_negated = matches!(graph.node(input), RelNode::Negate { .. })
                    || matches!(
                        graph.node(input),
                        RelNode::Project { input: inner, .. }
                            if matches!(graph.node(*inner), RelNode::Negate { .. })
                    );
                if matches!(graph.node(input), RelNode::Empty { .. }) || is_negated {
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
                    JoinKind::Left | JoinKind::Anti | JoinKind::Single | JoinKind::Mark { .. }
                        if l_empty =>
                    {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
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
            RelNode::UnionAll { inputs, .. } => inputs.clone(),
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
                    RelNode::Project { input, .. } => {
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

fn replace_node_uses(graph: &mut PlanGraph, old: NodeId, new: NodeId) {
    if graph.root == old {
        graph.root = new;
    }
    for nid in 0..graph.nodes.len() {
        if nid != old.0 as usize {
            graph.nodes[nid].replace_child(old, new);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ir::TableColRef;
    use crate::sql::ir::validate::validate;
    use crate::sql::opt::stats::{StaticStatsProvider, TableStats};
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
                    arg: None,
                    distinct: false,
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
                    arg: None,
                    distinct: false,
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
                    arg: None,
                    distinct: false,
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
                    arg: None,
                    distinct: false,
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
                    arg: None,
                    distinct: false,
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
                    arg: None,
                    distinct: false,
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
                        arg: None,
                        distinct: false,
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
}
