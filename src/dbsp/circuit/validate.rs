use super::*;
use crate::sql::binder::AggKind;

fn mir_expr_reject_params(expr: &MirExpr) -> Result<()> {
    if expr.has_params() {
        return Err(Error::ViewNotIncremental(
            "materialized view queries cannot contain query parameters".into(),
        ));
    }
    if expr.is_non_deterministic() {
        return Err(Error::ViewNotIncremental(
            "non-deterministic function (random/setseed) is not supported in materialized views"
                .into(),
        ));
    }
    Ok(())
}

pub(super) fn eval_const_nonneg_usize(
    expr: &MirExpr,
    cols: &[crate::sql::ir::ColInfo],
    label: &str,
) -> Result<usize> {
    mir_expr_reject_params(expr)?;
    if expr.has_cols() {
        return Err(Error::ViewNotIncremental(format!(
            "{label} in materialized view must be a constant expression"
        )));
    }
    let empty_slots = BTreeMap::new();
    let bound = expr.to_bound_expr(&empty_slots, cols)?;
    let val = eval_expr(&bound, &[], &[])?;
    match val {
        Value::Int32(n) if n >= 0 => Ok(n as usize),
        Value::Int64(n) if n >= 0 => usize::try_from(n)
            .map_err(|_| Error::SqlExec(format!("{label} value {n} out of range"))),
        Value::UInt64(n) => usize::try_from(n)
            .map_err(|_| Error::SqlExec(format!("{label} value {n} out of range"))),
        Value::Int32(n) => Err(Error::SqlExec(format!(
            "{label} must be non-negative (got {n})"
        ))),
        Value::Int64(n) => Err(Error::SqlExec(format!(
            "{label} must be non-negative (got {n})"
        ))),
        Value::Null => Err(Error::ViewNotIncremental(format!(
            "{label} NULL is not supported in materialized views"
        ))),
        other => Err(Error::SqlExec(format!(
            "{label} must evaluate to an integer, got {}",
            other.type_name()
        ))),
    }
}

/// Check that a recursive member has one anchor and one recursive term, the only shape the
/// circuit evaluates. [`PlanGraph::merge_recursive_anchors`] has already merged several anchors
/// into one.
pub(super) fn check_single_branch_member(m: &crate::sql::ir::RecMember) -> Result<()> {
    if m.steps.len() != 1 {
        return Err(Error::ViewNotIncremental(
            "recursive CTEs with more than one recursive term are not yet supported in materialized views".into(),
        ));
    }
    if m.anchors.len() != 1 {
        return Err(Error::InvalidSchema(format!(
            "internal error: recursive CTE reached the circuit with {} anchors",
            m.anchors.len()
        )));
    }
    Ok(())
}

/// Validate that `graph` is fully incrementalizable by [`DbspCircuit`] under `refresh_mode`.
///
/// Rejects `DbspCompat::BatchOnly` nodes, undecorrelated `Apply`, query parameters, `_row_id`,
/// unbounded `ORDER BY`/`OFFSET`, unsupported `RANGE` numeric window frames, incompatible join
/// key types, and `Sync` views depending on `Async` views.
pub fn validate_dbsp_plan<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
) -> Result<()> {
    let topo = graph.topological_order()?;
    for id in topo {
        let idx = id.0 as usize;
        if let Some(DbspCompat::BatchOnly(reason)) = meta.dbsp_compat.get(idx) {
            return Err(Error::ViewNotIncremental(reason.clone()));
        }
        match graph.node(id) {
            RelNode::RecursiveGroup { members } => {
                if members.len() != 1 {
                    return Err(Error::ViewNotIncremental(
                        "mutually recursive CTEs are not yet supported in materialized views"
                            .into(),
                    ));
                }
                let m = &members[0];
                if m.mode.is_keyed() {
                    return Err(Error::ViewNotIncremental(
                        "USING KEY requires batch execution".into(),
                    ));
                }
                check_single_branch_member(m)?;
                let step = m.steps[0];
                let split = graph.split_recursive_group(id)?;
                let branch = &split.member_splits[0][0];
                if branch.self_leaves.len() > 1 {
                    return Err(Error::ViewNotIncremental(
                        "non-linear recursive CTEs are not yet supported in materialized views"
                            .into(),
                    ));
                }
                if branch.self_leaves.is_empty() {
                    if !matches!(graph.node(step), RelNode::Empty { .. }) {
                        return Err(Error::ViewNotIncremental(
                            "recursive CTE step without self-reference must be Empty".into(),
                        ));
                    }
                } else {
                    for &dep_id in &branch.dependent_nodes {
                        match graph.node(dep_id) {
                            RelNode::RecursiveSelfRef { .. }
                            | RelNode::Filter { .. }
                            | RelNode::Project { .. } => {}
                            RelNode::Join {
                                kind: JoinKind::Inner | JoinKind::Cross,
                                ..
                            } => {}
                            other => {
                                return Err(Error::ViewNotIncremental(format!(
                                    "unsupported operator on recursive feedback path: {other:?}"
                                )));
                            }
                        }
                    }
                }
            }
            RelNode::RecursiveOutput { .. } | RelNode::RecursiveSelfRef { .. } => {}
            RelNode::MultiwayJoin { .. } => {
                return Err(Error::ViewNotIncremental(
                    "multiway joins are not supported in materialized views".into(),
                ));
            }
            RelNode::Apply { .. } => {
                return Err(Error::ViewNotIncremental(
                    "correlated subquery (Apply) could not be decorrelated".into(),
                ));
            }
            RelNode::Scan {
                table_id,
                row_id_range,
                pushed_filters,
                ..
            } => {
                if table_id.is_temp() {
                    return Err(Error::ViewNotIncremental(
                        "materialized views cannot reference temporary tables".into(),
                    ));
                }
                if row_id_range.is_some() {
                    return Err(Error::ViewNotIncremental(
                        "_row_id is not supported in materialized views".into(),
                    ));
                }
                for f in pushed_filters {
                    mir_expr_reject_params(f)?;
                }
            }
            RelNode::ViewScan { view_name, .. } => {
                let info = catalog.lookup_view_info(view_name).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "materialized view '{view_name}' is no longer available"
                    ))
                })?;
                if refresh_mode == ViewRefreshMode::Sync
                    && info.refresh_mode == ViewRefreshMode::Async
                {
                    return Err(Error::ViewNotIncremental(format!(
                        "SYNC materialized view cannot depend on ASYNC view '{view_name}'"
                    )));
                }
            }
            RelNode::Values { rows, .. } => {
                for row in rows {
                    for e in row {
                        mir_expr_reject_params(e)?;
                    }
                }
            }
            RelNode::Empty { .. } | RelNode::Negate { .. } | RelNode::Distinct { .. } => {}
            RelNode::TableFunc { .. } => {
                return Err(Error::ViewNotIncremental(
                    "table-valued functions (generate_series/unnest) are not supported in materialized views"
                        .into(),
                ));
            }
            RelNode::Filter { predicates, .. } => {
                for p in predicates {
                    mir_expr_reject_params(p)?;
                }
            }
            RelNode::Project { exprs, .. } => {
                for (_, e) in exprs {
                    mir_expr_reject_params(e)?;
                }
            }
            RelNode::UnionAll { .. } => {}
            RelNode::Join {
                kind,
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                if !matches!(
                    kind,
                    JoinKind::Inner
                        | JoinKind::Asof
                        | JoinKind::Cross
                        | JoinKind::Left
                        | JoinKind::Semi
                        | JoinKind::Anti
                ) {
                    return Err(Error::ViewNotIncremental(format!("Join({kind:?})")));
                }
                for k in eq_keys {
                    mir_expr_reject_params(&k.left)?;
                    mir_expr_reject_params(&k.right)?;
                }
                for r in residual {
                    mir_expr_reject_params(r)?;
                }
                if let Some(rp) = range_pred {
                    mir_expr_reject_params(&rp.left_ts)?;
                    mir_expr_reject_params(&rp.right_ts)?;
                }
            }
            RelNode::Aggregate { aggs, .. } => {
                for (_, a) in aggs {
                    if a.filter.is_some() {
                        return Err(Error::ViewNotIncremental(
                            "aggregate FILTER (WHERE ...) in materialized views is not yet supported"
                                .into(),
                        ));
                    }
                    if matches!(
                        a.kind,
                        AggKind::ArgMin
                            | AggKind::ArgMax
                            | AggKind::ArrayAgg
                            | AggKind::StringAgg
                            | AggKind::BitAnd
                            | AggKind::BitOr
                            | AggKind::BitXor
                    ) {
                        return Err(Error::ViewNotIncremental(format!(
                            "aggregate {:?} in materialized views is not yet supported",
                            a.kind
                        )));
                    }
                    for arg in &a.args {
                        mir_expr_reject_params(arg)?;
                    }
                    if let Some(ref flt) = a.filter {
                        mir_expr_reject_params(flt)?;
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
                    mir_expr_reject_params(p)?;
                }
                for o in order_by {
                    mir_expr_reject_params(&o.expr)?;
                }
                for (_, wf) in funcs {
                    for a in &wf.args {
                        mir_expr_reject_params(a)?;
                    }
                    wf.frame.validate_order(
                        order_by.len(),
                        order_by
                            .first()
                            .and_then(|o| o.expr.inferred_type(&graph.cols)),
                    )?;
                }
            }
            RelNode::TopK {
                order_by,
                limit,
                offset,
                ..
            } => {
                for o in order_by {
                    mir_expr_reject_params(&o.expr)?;
                }
                match limit {
                    None => {
                        let reason = if !order_by.is_empty() {
                            "unbounded ORDER BY without LIMIT"
                        } else if offset.is_some() {
                            "OFFSET without LIMIT"
                        } else {
                            "TopK without LIMIT"
                        };
                        return Err(Error::ViewNotIncremental(reason.into()));
                    }
                    Some(lim_expr) => {
                        let _ = eval_const_nonneg_usize(lim_expr, &graph.cols, "LIMIT")?;
                    }
                }
                if let Some(off_expr) = offset {
                    let _ = eval_const_nonneg_usize(off_expr, &graph.cols, "OFFSET")?;
                }
            }
        }
    }
    Ok(())
}

// ============================================================================
// Stateless Linear Evaluator (Shared by DbspCircuit & Tier-1 OptimisticLinear)
// ============================================================================
