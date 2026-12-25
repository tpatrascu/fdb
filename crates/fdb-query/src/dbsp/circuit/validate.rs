use super::lower::cols_to_slot_map;
use super::*;
use crate::sql::ir::types_fit::{
    check_aggregate, check_comparison, check_condition, check_types, check_window_func,
};

/// Which parameters a plan may have.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Parameters {
    /// None, since it will run.
    Refused,
    /// Those with a type. Their values take their places before the plan runs.
    Typed,
}

fn check_expr(expr: &MirExpr, parameters: Parameters) -> Result<()> {
    if match parameters {
        Parameters::Refused => expr.has_params(),
        Parameters::Typed => expr.has_untyped_params(),
    } {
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

/// The kind of an operator without its contents. These can include the conditions of a right, which
/// the user who creates the view must not see in an error.
pub(super) fn operator_name(node: &RelNode) -> String {
    let mut name = format!("{node:?}");
    let end = name.find(|c: char| !c.is_alphanumeric());
    name.truncate(end.unwrap_or(name.len()));
    name
}

pub(super) fn eval_const_nonneg_usize(
    expr: &MirExpr,
    cols: &[crate::sql::ir::ColInfo],
    label: &str,
) -> Result<usize> {
    check_expr(expr, Parameters::Refused)?;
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
    validate_plan(graph, meta, catalog, refresh_mode, Parameters::Refused)
}

/// [`validate_dbsp_plan`] for a plan that still has parameters with a type instead of their values. It
/// also fails if types cannot fit, which otherwise only the first rows show.
#[doc(hidden)]
pub fn validate_parameterized_plan<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
) -> Result<()> {
    validate_plan(graph, meta, catalog, refresh_mode, Parameters::Typed)
}

fn validate_plan<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
    parameters: Parameters,
) -> Result<()> {
    // A view of `fdb` finds types that do not fit in its rows. Here there are none yet.
    let without_rows = parameters == Parameters::Typed;
    let check = |expr: &MirExpr| {
        check_expr(expr, parameters)?;
        if without_rows {
            check_types(expr, &graph.cols)?;
        }
        Ok::<_, Error>(())
    };
    let check_filter = |expr: &MirExpr| {
        check_expr(expr, parameters)?;
        if without_rows {
            check_condition(expr, &graph.cols)?;
        }
        Ok::<_, Error>(())
    };
    let check_row_count = |count: &MirExpr, label: &str| {
        check(count)?;
        // The binder has checked the type. The value is checked once it is known.
        if !count.has_params() {
            eval_const_nonneg_usize(count, &graph.cols, label)?;
        }
        Ok::<_, Error>(())
    };
    let topo = graph.topological_order()?;
    for id in topo {
        let idx = id.0 as usize;
        if let Some(DbspCompat::BatchOnly(reason)) = meta.dbsp_compat.get(idx) {
            return Err(Error::ViewNotIncremental(reason.clone()));
        }
        match graph.node(id) {
            RelNode::RecursiveGroup { members } => {
                let split = graph.split_recursive_group(id)?;
                for (member, branches) in members.iter().zip(&split.member_splits) {
                    if member.mode.is_keyed() {
                        return Err(Error::ViewNotIncremental(
                            "USING KEY requires batch execution".into(),
                        ));
                    }
                    if member.anchors.len() > 1 {
                        return Err(Error::InvalidSchema("unmerged recursive anchors".into()));
                    }
                    for branch in branches {
                        if branch.self_leaves.is_empty()
                            && !matches!(graph.node(branch.step_root), RelNode::Empty { .. })
                        {
                            return Err(Error::ViewNotIncremental(
                                "recursive step without feedback".into(),
                            ));
                        }
                        for &dep in &branch.dependent_nodes {
                            match graph.node(dep) {
                                RelNode::RecursiveSelfRef { .. }
                                | RelNode::Filter { .. }
                                | RelNode::Project { .. }
                                | RelNode::TableFunc { .. } => {}
                                RelNode::Distinct { .. } if member.mode.distinct() => {}
                                RelNode::UnionAll { inputs, .. }
                                    if inputs.iter().all(|n| branch.dependent_set.contains(n)) => {}
                                RelNode::Join {
                                    kind: JoinKind::Inner | JoinKind::Cross,
                                    ..
                                } => {}
                                RelNode::Join {
                                    kind: JoinKind::Left | JoinKind::Semi | JoinKind::Anti,
                                    right,
                                    ..
                                } if !branch.dependent_set.contains(right) => {}
                                other => {
                                    return Err(Error::ViewNotIncremental(format!(
                                        "unsupported operator on recursive feedback path: {}",
                                        operator_name(other)
                                    )));
                                }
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
                    check_filter(f)?;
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
                        check(e)?;
                    }
                }
            }
            RelNode::Empty { .. }
            | RelNode::Negate { .. }
            | RelNode::Boundary { .. }
            | RelNode::Distinct { .. } => {}
            RelNode::TableFunc { args, .. } => {
                for arg in args {
                    check(arg)?;
                }
            }
            RelNode::Filter { predicates, .. } => {
                for p in predicates {
                    check_filter(p)?;
                }
            }
            RelNode::Project { exprs, .. } => {
                for (_, e) in exprs {
                    check(e)?;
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
                        | JoinKind::Full
                        | JoinKind::Left
                        | JoinKind::Semi
                        | JoinKind::Anti
                ) {
                    return Err(Error::ViewNotIncremental(format!("Join({kind:?})")));
                }
                for k in eq_keys {
                    check(&k.left)?;
                    check(&k.right)?;
                    if without_rows {
                        check_comparison(&k.left, &k.right, &graph.cols)?;
                    }
                }
                for r in residual {
                    check_filter(r)?;
                }
                if let Some(rp) = range_pred {
                    check(&rp.left_ts)?;
                    check(&rp.right_ts)?;
                }
            }
            RelNode::Aggregate { aggs, .. } => {
                for (_, a) in aggs {
                    if let Some(name) = a.kind.batch_only_name() {
                        return Err(Error::ViewNotIncremental(format!(
                            "{name} is not supported in materialized views"
                        )));
                    }
                    for key in &a.order_by {
                        check(&key.expr)?;
                    }
                    for arg in &a.args {
                        check(arg)?;
                    }
                    if let Some(ref flt) = a.filter {
                        check_filter(flt)?;
                    }
                    if without_rows {
                        check_aggregate(a, &graph.cols)?;
                    }
                }
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                for p in partition_by {
                    check(p)?;
                }
                for o in order_by {
                    check(&o.expr)?;
                }
                for (_, wf) in funcs {
                    for a in &wf.args {
                        check(a)?;
                    }
                    if without_rows {
                        check_window_func(wf, &graph.cols)?;
                    }
                    wf.frame.validate_order(
                        order_by.len(),
                        order_by
                            .first()
                            .and_then(|o| o.expr.inferred_type(&graph.cols)),
                    )?;
                    if without_rows
                        && wf.frame.has_range_offset()
                        && let Some(key) = order_by.first()
                    {
                        // The operator is stricter, see `validate_window_funcs`.
                        let slots = cols_to_slot_map(&meta.output_schema[input.0 as usize]);
                        let key = VecExpr::from_mir(&key.expr, &slots, &graph.cols)?;
                        wf.frame
                            .validate_order(order_by.len(), key.range_key_type())?;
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
                    check(&o.expr)?;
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
                        check_row_count(lim_expr, "LIMIT")?;
                    }
                }
                if let Some(off_expr) = offset {
                    check_row_count(off_expr, "OFFSET")?;
                }
            }
        }
    }
    Ok(())
}

// ============================================================================
// Stateless Linear Evaluator (Shared by DbspCircuit & Tier-1 OptimisticLinear)
// ============================================================================
