//! A CTE that is read several times (PL-13). If it only reads a table, filters and calculates, each
//! reader gets its own copy, as with `NOT MATERIALIZED`. Then the filters of a reader can use an
//! index, and it only reads the columns that it needs.
//!
//! Readers that need all rows anyway share one result, so that its conditions are not checked twice.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::ir::inline::duplicate_subplan;
use crate::sql::ir::{ApplyKind, ColId, NodeId, PlanGraph, RelNode};
use crate::sql::opt::stats::node_any_expr;

/// How many nodes a statement may get through copies. Without a limit, a long chain of CTEs that are
/// all read grows with the square of its length.
const MAX_COPIED: usize = 300;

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
    let whole = read_as_a_whole(graph, &order);
    // Each reference to a CTE is a projection that gives its columns new names.
    let readers: Vec<(NodeId, NodeId, bool)> = (order.iter())
        .filter_map(|&reader| match graph.node(reader) {
            RelNode::Project { input, .. }
                if refs[input.0 as usize] > 1 && simple.contains(input) =>
            {
                Some((reader, *input, !whole.contains(&reader)))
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
    let mut left = MAX_COPIED;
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
        let Some(rest) = left.checked_sub(size(graph, input, left)) else {
            continue;
        };
        left = rest;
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

/// The nodes of a simple CTE, which has no branches. Stops counting above `most`.
fn size(graph: &PlanGraph, mut id: NodeId, most: usize) -> usize {
    let mut nodes = 1;
    while let Some(&input) = graph.node(id).children().first()
        && nodes <= most
    {
        id = input;
        nodes += 1;
    }
    nodes
}

/// The nodes that somebody reads all rows of. Of the others, something above can leave out rows, such as
/// a filter or a join. `order` has every node after its inputs.
fn read_as_a_whole(graph: &PlanGraph, order: &[NodeId]) -> BTreeSet<NodeId> {
    let mut found = BTreeSet::from([graph.root]);
    for &id in order.iter().rev() {
        let node = graph.node(id);
        let passes_on = |child: NodeId| match node {
            RelNode::Project { .. } | RelNode::Boundary { .. } | RelNode::UnionAll { .. } => true,
            // Only sorts.
            RelNode::TopK { limit, offset, .. } => limit.is_none() && offset.is_none(),
            // Looks up something for each row.
            RelNode::Apply {
                outer, inner, kind, ..
            } => {
                let keeps_rows = matches!(
                    kind,
                    ApplyKind::Left | ApplyKind::Single { .. } | ApplyKind::Mark { .. }
                );
                child == *outer && outer != inner && keeps_rows
            }
            _ => false,
        };
        let reads_all = matches!(
            node,
            RelNode::Aggregate { .. } | RelNode::Distinct { .. } | RelNode::Window { .. }
        );
        for child in node.children() {
            if reads_all || (found.contains(&id) && passes_on(child)) {
                found.insert(child);
            }
        }
    }
    found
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
