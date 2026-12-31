//! A CTE that is read several times (PL-13). If it only reads a table, filters and calculates, each
//! reader gets its own copy, as with `NOT MATERIALIZED`. Then the filters of a reader can use an
//! index, and it only reads the columns that it needs.
//!
//! Readers that need all rows anyway share one result, so that its conditions are not checked twice.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::ir::inline::duplicate_subplan;
use crate::sql::ir::{ColId, NodeId, PlanGraph, RelNode};
use crate::sql::opt::stats::node_any_expr;

/// Copy these CTEs. This runs before subqueries are decorrelated, which shares nodes for reasons of
/// its own.
pub(super) fn copy_simple_ctes(graph: &mut PlanGraph) -> Result<bool> {
    let refs = graph.compute_ref_counts();
    let order = graph.topological_order()?;
    let schemas = graph.compute_output_schemas()?;
    let mut simple = BTreeSet::new();
    for &id in &order {
        if is_simple(graph, id) && graph.node(id).children().iter().all(|c| simple.contains(c)) {
            simple.insert(id);
        }
    }
    let mut parents: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for &id in &order {
        for child in graph.node(id).children() {
            parents.entry(child).or_default().push(id);
        }
    }
    // Each reference to a CTE is a projection that gives its columns new names.
    let readers: Vec<(NodeId, NodeId, bool)> = (order.iter())
        .filter_map(|&reader| match graph.node(reader) {
            RelNode::Project { input, .. }
                if refs[input.0 as usize] > 1 && simple.contains(input) =>
            {
                Some((reader, *input, may_need_less(graph, &parents, reader)))
            }
            _ => None,
        })
        .collect();
    // If nobody needs all rows, the first reader keeps the original.
    let mut has_reader: BTreeSet<NodeId> = (readers.iter())
        .filter(|(_, _, needs_less)| !needs_less)
        .map(|(_, input, _)| *input)
        .collect();
    let mut has_changed = false;
    for (reader, input, needs_less) in readers {
        if !needs_less || has_reader.insert(input) {
            continue;
        }
        let RelNode::Project { exprs, .. } = graph.node(reader) else {
            continue;
        };
        let columns = &schemas[input.0 as usize];
        if exprs.iter().any(|(col, _)| columns.contains(col)) {
            continue;
        }
        let (copy, new) = duplicate_subplan(graph, input, columns, &BTreeSet::new());
        let names: BTreeMap<ColId, ColId> = columns.iter().copied().zip(new).collect();
        if let RelNode::Project { input, exprs } = graph.node_mut(reader) {
            *input = copy;
            for (_, expr) in exprs {
                *expr = expr.remap_cols(&names);
            }
        }
        has_changed = true;
    }
    if has_changed {
        graph.compact()?;
    }
    Ok(has_changed)
}

/// Whether something above the reader can leave out rows of it, such as a filter or a join.
fn may_need_less(
    graph: &PlanGraph,
    parents: &BTreeMap<NodeId, Vec<NodeId>>,
    mut at: NodeId,
) -> bool {
    loop {
        let Some([parent]) = parents.get(&at).map(Vec::as_slice) else {
            // Nothing, or more readers of its own.
            return at != graph.root;
        };
        match graph.node(*parent) {
            RelNode::Project { .. } | RelNode::Boundary { .. } | RelNode::UnionAll { .. } => {
                at = *parent;
            }
            RelNode::Aggregate { .. } | RelNode::Distinct { .. } | RelNode::Window { .. } => {
                return false;
            }
            _ => return true,
        }
    }
}

/// Whether the node may run more than once. Not for `MATERIALIZED`, for functions that are volatile
/// or native, and for materialized views, which could change in between.
pub(super) fn is_simple(graph: &PlanGraph, id: NodeId) -> bool {
    !graph.materialized.contains(&id)
        && matches!(
            graph.node(id),
            RelNode::Scan { .. }
                | RelNode::Filter { .. }
                | RelNode::Project { .. }
                | RelNode::Boundary { .. }
        )
        && !node_any_expr(graph.node(id), |e| e.has_udf() || e.is_non_deterministic())
}
