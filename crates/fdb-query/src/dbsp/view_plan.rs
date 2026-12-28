//! From a bound query to the circuit of a view. The views of `fdb` and [`crate::local`] both go this
//! way, so the same query accepts the same SQL and gives the same circuit in both.

use std::collections::BTreeSet;

use crate::dbsp::circuit::{
    CircuitCatalog, DbspCircuit, lower_plan_graph_to_circuit, validate_dbsp_plan,
    validate_parameterized_plan,
};
use crate::dbsp::ops::SpineFactory;
use crate::error::{Error, Result};
use crate::sql::binder::{BoundQuery, JoinKind};
use crate::sql::expr::BinaryOp;
use crate::sql::ir::lower::lower_query_with;
use crate::sql::ir::{ColId, JoinEqKey, MirExpr, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::stats::{TableStats, TableStatsProvider, compute_meta};
use crate::sql::opt::{OptimizeConfig, optimize_with_config};
use crate::types::{TableId, TableSchema, Value, ViewRefreshMode};

/// Extract a single equality join key even when its sides contain immutable native UDFs.
///
/// Batch SQL avoids hoisting UDF equalities into hash-join build keys so non-matching inputs never
/// trigger UDF failures prematurely. In DBSP incremental views (where every UDF is validated
/// `IMMUTABLE`), a join keyed by a UDF expression must index both sides by that key so each change
/// evaluates the key only on changed rows and the residual only on matching pairs (NU-20).
fn extract_dbsp_join_eq_key(
    pred: &MirExpr,
    left_set: &BTreeSet<ColId>,
    right_set: &BTreeSet<ColId>,
) -> Option<JoinEqKey> {
    let MirExpr::Binary { left, op, right } = pred else {
        return None;
    };
    let null_safe = match op {
        BinaryOp::Eq => false,
        BinaryOp::IsNotDistinctFrom => true,
        _ => return None,
    };
    let mut lrefs = BTreeSet::new();
    let mut rrefs = BTreeSet::new();
    left.collect_cols(&mut lrefs);
    right.collect_cols(&mut rrefs);
    if lrefs.is_empty() || rrefs.is_empty() {
        return None;
    }
    let l_in_l = lrefs.iter().all(|c| left_set.contains(c));
    let r_in_r = rrefs.iter().all(|c| right_set.contains(c));
    if l_in_l && r_in_r {
        return Some(JoinEqKey {
            left: (**left).clone(),
            right: (**right).clone(),
            null_safe,
        });
    }
    let l_in_r = lrefs.iter().all(|c| right_set.contains(c));
    let r_in_l = rrefs.iter().all(|c| left_set.contains(c));
    if l_in_r && r_in_l {
        return Some(JoinEqKey {
            left: (**right).clone(),
            right: (**left).clone(),
            null_safe,
        });
    }
    None
}

/// Promote leading immutable UDF equality predicates into `RelNode::Join.eq_keys` when a DBSP join
/// would otherwise have no equijoin keys.
fn promote_dbsp_udf_join_keys(graph: &mut PlanGraph) -> Result<()> {
    let schemas = graph.compute_output_schemas()?;
    for id in 0..graph.nodes.len() {
        let (left, right, kind, eq_empty, has_residual) = match &graph.nodes[id] {
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                residual,
                ..
            } => (
                *left,
                *right,
                *kind,
                eq_keys.is_empty(),
                !residual.is_empty(),
            ),
            _ => continue,
        };
        if !eq_empty
            || !has_residual
            || !matches!(
                kind,
                JoinKind::Inner
                    | JoinKind::Cross
                    | JoinKind::Left
                    | JoinKind::Full
                    | JoinKind::Semi
                    | JoinKind::Anti
                    | JoinKind::Asof
            )
        {
            continue;
        }
        let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
        let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();
        let RelNode::Join {
            kind,
            eq_keys,
            residual,
            ..
        } = &mut graph.nodes[id]
        else {
            unreachable!();
        };
        let mut kept = Vec::with_capacity(residual.len());
        let mut still_leading = true;
        for pred in residual.drain(..) {
            if still_leading && let Some(key) = extract_dbsp_join_eq_key(&pred, &l_set, &r_set) {
                eq_keys.push(key);
            } else {
                still_leading = false;
                kept.push(pred);
            }
        }
        *residual = kept;
        if *kind == JoinKind::Cross && !eq_keys.is_empty() {
            *kind = JoinKind::Inner;
        }
    }
    Ok(())
}

/// Statistics of a table for the plan of a view.
///
/// Only the columns are real. Row counts and indexes change without touching the view, and either
/// could reorder a join or drop a `DISTINCT` and so change the shape of the circuit, which the saved
/// state of a view must fit. A key that comes from an index would not even be sound, since the index
/// may be dropped while the view lives on.
pub fn view_table_stats(schema: &TableSchema) -> TableStats {
    TableStats {
        est_rows: 1000.0,
        est_leaves: 1.0,
        cached_share: 1.0,
        avg_row_bytes: 64,
        indexes: Vec::new(),
        col_types: schema.columns.iter().map(|c| c.data_type).collect(),
        col_nullable: schema.columns.iter().map(|c| c.nullable).collect(),
        col_stats: Vec::new(),
    }
}

/// The optimized graph of a view over `query`.
///
/// `check_source` sees every table and view that the query names, also those that the optimizer
/// removes, for example because of `LIMIT 0`.
///
/// `values` take the places of the declared parameters. Without them, the parameters stay, and only
/// [`check_parameterized_graph`] accepts the graph.
pub fn view_graph(
    query: &BoundQuery,
    values: Option<&[Value]>,
    stats: &dyn TableStatsProvider,
    mut check_source: impl FnMut(&RelNode) -> Result<()>,
) -> Result<PlanGraph> {
    let unsorted;
    let query = if query.sorts_only_for_distinct_on() {
        unsorted = BoundQuery {
            order_by: Vec::new(),
            ..query.clone()
        };
        &unsorted
    } else {
        query
    };
    // Reject non-immutable native functions before lowering or optimization can remove dead
    // branches or unused CTEs (NU-24).
    if query
        .bindings
        .as_ref()
        .is_some_and(|b| b.functions.values().any(|f| !f.0.immutable))
    {
        return Err(Error::ViewNotIncremental(
            "non-deterministic function is not supported in materialized views".into(),
        ));
    }
    let mut raw = lower_query_with(query, values)?;
    // Reject before simplification, including dead steps and unused CTEs.
    if raw
        .nodes
        .iter()
        .any(crate::sql::opt::stats::node_has_non_deterministic_expr)
    {
        return Err(Error::ViewNotIncremental(
            "non-deterministic function (random/setseed) is not supported in materialized views"
                .into(),
        ));
    }
    if raw.nodes.iter().any(|node| {
        matches!(
            node,
            RelNode::RecursiveGroup { members } if members.iter().any(|m| m.mode.is_keyed())
        )
    }) {
        return Err(Error::ViewNotIncremental(
            "USING KEY requires batch execution".into(),
        ));
    }
    for id in raw.topological_order()? {
        let node = raw.node(id);
        if matches!(node, RelNode::Scan { .. } | RelNode::ViewScan { .. }) {
            check_source(node)?;
        }
    }
    promote_dbsp_udf_join_keys(&mut raw)?;
    let mut graph = optimize_with_config(
        raw,
        stats,
        &OptimizeConfig {
            enable_access_paths: false,
            enable_multiway_join: false,
            ..Default::default()
        },
    )?;
    promote_dbsp_udf_join_keys(&mut graph)?;
    for (c, meta) in graph.output_cols.iter().zip(&query.output_columns) {
        graph.cols[c.0 as usize].name.clone_from(&meta.name);
    }
    // The circuit evaluates one anchor per recursive member.
    graph.merge_recursive_anchors()?;
    Ok(graph)
}

/// Fails if a circuit cannot maintain `graph`.
pub fn check_view_graph<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    stats: &dyn TableStatsProvider,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
) -> Result<PlanMeta> {
    let meta = compute_meta(graph, stats)?;
    validate_dbsp_plan(graph, &meta, catalog, refresh_mode)?;
    Ok(meta)
}

/// Like [`check_view_graph`], for a graph whose parameters have types but no values yet.
pub fn check_parameterized_graph<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    stats: &dyn TableStatsProvider,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
) -> Result<PlanMeta> {
    let meta = compute_meta(graph, stats)?;
    validate_parameterized_plan(graph, &meta, catalog, refresh_mode)?;
    Ok(meta)
}

/// The circuit of a graph that [`check_view_graph`] accepted. It also depends on `tables`, which are
/// those that the query names.
pub fn view_circuit<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
    tables: impl Iterator<Item = TableId>,
    factory: SpineFactory,
) -> Result<DbspCircuit> {
    let mut circuit = lower_plan_graph_to_circuit(graph, meta, catalog, refresh_mode, factory)?;
    circuit.retain_dependencies(tables);
    Ok(circuit)
}
