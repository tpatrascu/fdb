//! Phase 2: Fixed-point logical rewrites over `PlanGraph`:
//! - Expression simplification & safe constant folding
//! - CNF predicate pushdown (including null-rejecting `Left -> Inner` conversion)
//! - Top-down `ColId` dead-column pruning (unioning liveness across shared DAG nodes)
//! - Redundant operator elimination & `Empty` propagation

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BinaryOp, ScalarFunc, UnaryOp, eval_expr};
use crate::sql::ir::lower::try_extract_join_eq_key;
use crate::sql::ir::{ColId, ColInfo, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::stats::{TableStatsProvider, compute_meta, is_unique_on};
use crate::types::{DataType, Value};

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
        MirExpr::Binary { left, op, right } => {
            let left = simplify_expr(*left, cols);
            let right = simplify_expr(*right, cols);
            match op {
                BinaryOp::And => match (&left, &right) {
                    (MirExpr::Literal(Value::Bool(true)), _) => right,
                    (_, MirExpr::Literal(Value::Bool(true))) => left,
                    (MirExpr::Literal(Value::Bool(false)), _) => {
                        MirExpr::Literal(Value::Bool(false))
                    }
                    (_, MirExpr::Literal(Value::Bool(false))) if is_infallible(&left) => {
                        MirExpr::Literal(Value::Bool(false))
                    }
                    _ => MirExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    },
                },
                BinaryOp::Or => match (&left, &right) {
                    (MirExpr::Literal(Value::Bool(false)), _) => right,
                    (_, MirExpr::Literal(Value::Bool(false))) => left,
                    (MirExpr::Literal(Value::Bool(true)), _) => MirExpr::Literal(Value::Bool(true)),
                    (_, MirExpr::Literal(Value::Bool(true))) if is_infallible(&left) => {
                        MirExpr::Literal(Value::Bool(true))
                    }
                    _ => MirExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    },
                },
                _ => MirExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                },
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
            BinaryOp::And => {
                is_null_rejecting(left, nullable_cols) || is_null_rejecting(right, nullable_cols)
            }
            BinaryOp::Or => {
                is_null_rejecting(left, nullable_cols) && is_null_rejecting(right, nullable_cols)
            }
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

/// Pass 2b: CNF Predicate Pushdown (respecting shared DAG nodes `ref_count > 1` and
/// `LEFT JOIN` NULL-preservation rules).
pub fn pushdown_predicates(graph: &mut PlanGraph) -> Result<bool> {
    let mut changed = false;
    let schemas = graph.compute_output_schemas()?;
    let ref_counts = graph.compute_ref_counts();
    let topo = graph.topological_order()?;

    // Walk top-down (reverse topological order) so outer filters cascade down in one sweep.
    for id in topo.into_iter().rev() {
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
                    graph.add_node(RelNode::Filter {
                        input: left,
                        predicates: left_push,
                    })
                };
                let new_right = if right_push.is_empty() {
                    right
                } else {
                    graph.add_node(RelNode::Filter {
                        input: right,
                        predicates: right_push,
                    })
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
        let child_shared = ref_counts.get(input.0 as usize).copied().unwrap_or(1) > 1;
        if child_shared {
            continue;
        }

        match graph.node(input).clone() {
            RelNode::Scan {
                mut pushed_filters, ..
            } => {
                for p in predicates {
                    if !pushed_filters.contains(&p) {
                        pushed_filters.push(p);
                    }
                }
                if let RelNode::Scan {
                    pushed_filters: pf, ..
                } = graph.node_mut(input)
                {
                    *pf = pushed_filters;
                }
                replace_node_uses(graph, id, input);
                changed = true;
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
                changed = true;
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
                    let new_in = graph.add_node(RelNode::Filter {
                        input: proj_in,
                        predicates: pushable,
                    });
                    if let RelNode::Project { input: pi, .. } = graph.node_mut(input) {
                        *pi = new_in;
                    }
                    if kept.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept;
                    }
                    changed = true;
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
                if kind == JoinKind::Left && predicates.iter().any(|p| is_null_rejecting(p, &r_set))
                {
                    kind = JoinKind::Inner;
                    changed = true;
                }

                let mut left_push = Vec::new();
                let mut right_push = Vec::new();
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
                    || matches!(kind, JoinKind::Inner | JoinKind::Cross)
                        && (new_eq.len()
                            != match graph.node(input) {
                                RelNode::Join { eq_keys, .. } => eq_keys.len(),
                                _ => 0,
                            }
                            || new_res.len()
                                != match graph.node(input) {
                                    RelNode::Join { residual, .. } => residual.len(),
                                    _ => 0,
                                });

                if pushed_any || changed {
                    let new_left = if left_push.is_empty() {
                        left
                    } else {
                        graph.add_node(RelNode::Filter {
                            input: left,
                            predicates: left_push,
                        })
                    };
                    let new_right = if right_push.is_empty() {
                        right
                    } else {
                        graph.add_node(RelNode::Filter {
                            input: right,
                            predicates: right_push,
                        })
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
                    changed = true;
                }
            }
            RelNode::Distinct { input: inner_in } | RelNode::Negate { input: inner_in } => {
                let new_filt = graph.add_node(RelNode::Filter {
                    input: inner_in,
                    predicates,
                });
                match graph.node_mut(input) {
                    RelNode::Distinct { input: i } | RelNode::Negate { input: i } => *i = new_filt,
                    _ => unreachable!(),
                }
                replace_node_uses(graph, id, input);
                changed = true;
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
                    let new_in = graph.add_node(RelNode::Filter {
                        input: agg_in,
                        predicates: pushable,
                    });
                    if let RelNode::Aggregate { input: ai, .. } = graph.node_mut(input) {
                        *ai = new_in;
                    }
                    if kept.is_empty() {
                        replace_node_uses(graph, id, input);
                    } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                        *fp = kept;
                    }
                    changed = true;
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
                        let new_in = graph.add_node(RelNode::Filter {
                            input: win_in,
                            predicates: pushable,
                        });
                        if let RelNode::Window { input: wi, .. } = graph.node_mut(input) {
                            *wi = new_in;
                        }
                        if kept.is_empty() {
                            replace_node_uses(graph, id, input);
                        } else if let RelNode::Filter { predicates: fp, .. } = graph.node_mut(id) {
                            *fp = kept;
                        }
                        changed = true;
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
                    new_inputs.push(graph.add_node(RelNode::Filter {
                        input: ch,
                        predicates: remapped,
                    }));
                }
                if let RelNode::UnionAll { inputs: ui, .. } = graph.node_mut(input) {
                    *ui = new_inputs;
                }
                replace_node_uses(graph, id, input);
                changed = true;
            }
            _ => {}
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

/// Pass 2c: Top-down `ColId` dead-column pruning (unioning required columns across all parents
/// of shared DAG nodes).
pub fn prune_columns(graph: &mut PlanGraph) -> Result<bool> {
    let n = graph.nodes.len();
    let schemas = graph.compute_output_schemas()?;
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
                    let ch_schema = &schemas[ch.0 as usize];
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
                child.extend(schemas[input.0 as usize].iter().copied());
            }
            RelNode::Join {
                left,
                right,
                eq_keys,
                residual,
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
            RelNode::Apply { outer, inner, .. } => {
                live[outer.0 as usize].extend(schemas[outer.0 as usize].iter().copied());
                live[inner.0 as usize].extend(schemas[inner.0 as usize].iter().copied());
            }
        }
    }

    // Apply pruning to each node.
    let mut changed = false;
    let ref_counts = graph.compute_ref_counts();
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
                let keep: Vec<usize> = output_cols
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| cur_live.contains(c).then_some(i))
                    .collect();
                // Only prune UnionAll columns if every branch can be cleanly projected/pruned
                // without affecting another parent (all branches unshared or already matching).
                if keep.len() != output_cols.len() && !keep.is_empty() {
                    let all_branches_unshared = inputs
                        .iter()
                        .all(|ch| ref_counts.get(ch.0 as usize).copied().unwrap_or(1) == 1);
                    if all_branches_unshared {
                        let branches = inputs.clone();
                        let new_out: Vec<ColId> = keep.iter().map(|&i| output_cols[i]).collect();
                        let mut new_branches = Vec::with_capacity(branches.len());
                        for ch in branches {
                            let ch_schema = &schemas[ch.0 as usize];
                            if ch_schema.len() == keep.len() {
                                new_branches.push(ch);
                            } else {
                                let proj_exprs: Vec<(ColId, MirExpr)> = keep
                                    .iter()
                                    .map(|&i| (ch_schema[i], MirExpr::Col(ch_schema[i])))
                                    .collect();
                                new_branches.push(graph.add_node(RelNode::Project {
                                    input: ch,
                                    exprs: proj_exprs,
                                }));
                            }
                        }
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
            }
            _ => {}
        }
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
    let topo = graph.topological_order()?;

    // 1. Propagate `Empty` and eliminate trivial/redundant nodes bottom-up.
    for &id in &topo {
        let out_cols = meta.output_schema[id.0 as usize].clone();
        match graph.node(id).clone() {
            RelNode::Filter { input, predicates } => {
                if predicates.is_empty() {
                    replace_node_uses(graph, id, input);
                    changed = true;
                } else if matches!(graph.node(input), RelNode::Empty { .. })
                    || predicates
                        .iter()
                        .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null)))
                {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    changed = true;
                }
            }
            RelNode::Scan { pushed_filters, .. }
                if pushed_filters
                    .iter()
                    .any(|p| matches!(p, MirExpr::Literal(Value::Bool(false) | Value::Null))) =>
            {
                *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                changed = true;
            }
            RelNode::Project { input, exprs } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    changed = true;
                    continue;
                }
                // Drop identity Project when output ColIds match input schema in exact order.
                let in_schema = &meta.output_schema[input.0 as usize];
                let is_identity = exprs.len() == in_schema.len()
                    && exprs.iter().zip(in_schema.iter()).all(|((c, e), in_c)| {
                        c == in_c && matches!(e, MirExpr::Col(x) if x == in_c)
                    });
                if is_identity {
                    replace_node_uses(graph, id, input);
                    changed = true;
                    continue;
                }
                // Fuse Project(Project(x)) when inner Project is unshared and substitution is cheap.
                let inner_shared = meta.ref_counts.get(input.0 as usize).copied().unwrap_or(1) > 1;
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
                    let inner_map: BTreeMap<ColId, MirExpr> = inner_exprs.into_iter().collect();
                    let can_fuse = inner_map.iter().all(|(c, e)| {
                        is_cheap_substitutable(e) || use_count.get(c).copied().unwrap_or(0) <= 1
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
                        changed = true;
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
                    changed = true;
                } else if is_unique_on(
                    &meta.unique_keys[input.0 as usize],
                    &meta.output_schema[input.0 as usize],
                ) {
                    // Input already has a unique key subset -> Distinct is a no-op!
                    replace_node_uses(graph, id, input);
                    changed = true;
                }
            }
            RelNode::Negate { input } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    changed = true;
                }
            }
            RelNode::Window { input, .. } => {
                if matches!(graph.node(input), RelNode::Empty { .. }) {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    changed = true;
                }
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                if matches!(graph.node(input), RelNode::Empty { .. })
                    || matches!(limit, Some(MirExpr::Literal(Value::Int64(0))))
                {
                    *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                    changed = true;
                } else if order_by.is_empty() && limit.is_none() && offset.is_none() {
                    replace_node_uses(graph, id, input);
                    changed = true;
                }
            }
            // Only grouped aggregates become Empty on empty input; ungrouped aggregates
            // (`group_by.is_empty()`) MUST produce 1 row (e.g. COUNT(*) = 0)!
            RelNode::Aggregate {
                input, group_by, ..
            } if !group_by.is_empty() && matches!(graph.node(input), RelNode::Empty { .. }) => {
                *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                changed = true;
            }
            RelNode::Join {
                left, right, kind, ..
            } => {
                let l_empty = matches!(graph.node(left), RelNode::Empty { .. });
                let r_empty = matches!(graph.node(right), RelNode::Empty { .. });
                match kind {
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Semi if l_empty || r_empty => {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                        changed = true;
                    }
                    JoinKind::Left | JoinKind::Anti | JoinKind::Single | JoinKind::Mark { .. }
                        if l_empty =>
                    {
                        *graph.node_mut(id) = RelNode::Empty { cols: out_cols };
                        changed = true;
                    }
                    JoinKind::Anti if r_empty => {
                        replace_node_uses(graph, id, left);
                        changed = true;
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
                    changed = true;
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
                    changed = true;
                } else if non_empty.len() != inputs.len() {
                    if let RelNode::UnionAll { inputs: ui, .. } = graph.node_mut(id) {
                        *ui = non_empty;
                    }
                    changed = true;
                }
            }
            _ => {}
        }
    }

    // 2. Drop inner order-only TopK (no limit/offset) beneath non-order-preserving operators.
    for &id in &topo {
        let non_order_preserving_children: Vec<NodeId> = match graph.node(id) {
            RelNode::Filter { input, .. }
            | RelNode::Aggregate { input, .. }
            | RelNode::Distinct { input }
            | RelNode::TopK { input, .. } => vec![*input],
            RelNode::Join { left, right, .. } => vec![*left, *right],
            RelNode::UnionAll { inputs, .. } => inputs.clone(),
            _ => Vec::new(),
        };
        for child in non_order_preserving_children {
            if let RelNode::TopK {
                input: inner,
                limit: None,
                offset: None,
                ..
            } = graph.node(child).clone()
            {
                graph.node_mut(id).replace_child(child, inner);
                changed = true;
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
    use crate::sql::ir::validate::validate;
    use crate::sql::ir::{MirAggExpr, TableColRef};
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
}
