//! From a bound query to the circuit of a view. The views of `fdb` and [`crate::local`] both go this
//! way, so the same query accepts the same SQL and gives the same circuit in both.

use crate::dbsp::circuit::{
    CircuitCatalog, DbspCircuit, lower_plan_graph_to_circuit, validate_dbsp_plan,
    validate_parameterized_plan,
};
use crate::dbsp::ops::SpineFactory;
use crate::error::{Error, Result};
use crate::sql::binder::BoundQuery;
use crate::sql::ir::lower::lower_query_with;
use crate::sql::ir::{PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::stats::{TableStats, TableStatsProvider, compute_meta};
use crate::sql::opt::{OptimizeConfig, optimize_with_config};
use crate::types::{TableId, TableSchema, Value, ViewRefreshMode};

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
    let raw = lower_query_with(query, values)?;
    // Reject before simplification, including dead steps and unused CTEs.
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
    let mut graph = optimize_with_config(
        raw,
        stats,
        &OptimizeConfig {
            enable_access_paths: false,
            enable_multiway_join: false,
            ..Default::default()
        },
    )?;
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
