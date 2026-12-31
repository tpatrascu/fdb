//! Phase 4d: `SELECT DISTINCT` and `GROUP BY` without aggregates through an index (PL-7).
//!
//! An index has all rows with the same `status` next to each other. So a scan can read the first
//! one, and jump to the next larger value. That is cheaper than reading the table if there are few
//! values. The `Distinct` above stays, so it does not matter if a value comes more than once.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::ir::{ColId, IndexAccessPath, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::access_path::{filters_cannot_fail, grouped_indexes};
use crate::sql::opt::physical::cost;
use crate::sql::opt::rewrite::{is_infallible_pred, is_infallible_value};
use crate::sql::opt::stats::{PlanRule, TableStatsProvider};

/// Finding the next value, the first row that has it, and reading that row.
const JUMP: f64 = 8.0;

pub fn choose_index_groups(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    if provider.is_off(PlanRule::IndexGroups) {
        return Ok(false);
    }
    let has_groups = |node: &RelNode| match node {
        RelNode::Distinct { .. } => true,
        RelNode::Aggregate { group_by, aggs, .. } => !group_by.is_empty() && aggs.is_empty(),
        _ => false,
    };
    if !graph.nodes.iter().any(has_groups) {
        return Ok(false);
    }
    let refs = graph.compute_ref_counts();
    let schemas = graph.compute_output_schemas()?;
    let mut found = Vec::new();
    for id in graph.topological_order()? {
        let node = graph.node(id);
        if !has_groups(node) {
            continue;
        }
        let (input, needed) = match node {
            RelNode::Distinct { input } => (*input, &schemas[input.0 as usize]),
            RelNode::Aggregate {
                input, group_by, ..
            } => (*input, group_by),
            _ => unreachable!("only nodes with groups"),
        };
        let needed = needed.iter().copied().collect();
        let Some((scan, needed)) = scan_of_groups(graph, input, needed, &refs) else {
            continue;
        };
        if let Some(path) = cheapest(graph, scan, &needed, provider) {
            found.push((scan, path));
        }
    }
    let changed = !found.is_empty();
    for (scan, path) in found {
        if let RelNode::Scan { index_hint, .. } = graph.node_mut(scan) {
            *index_hint = Some(Box::new(path));
        }
    }
    Ok(changed)
}

/// The scan below `at`, and its columns that decide what comes out at the top. Rows that are equal in
/// them give the same result, or are all removed. `None` if there is something else on the way.
///
/// Fewer rows are read than there are, also of those that the user cannot see. So nothing on the way
/// may fail.
fn scan_of_groups(
    graph: &PlanGraph,
    mut at: NodeId,
    mut needed: BTreeSet<ColId>,
    refs: &[u32],
) -> Option<(NodeId, BTreeSet<ColId>)> {
    loop {
        if refs[at.0 as usize] != 1 || graph.materialized.contains(&at) {
            return None;
        }
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                let exprs: BTreeMap<ColId, &MirExpr> =
                    exprs.iter().map(|(id, expr)| (*id, expr)).collect();
                let mut below = BTreeSet::new();
                for (id, expr) in exprs {
                    if !is_infallible_value(expr, &graph.cols) || expr.is_non_deterministic() {
                        return None;
                    }
                    if needed.contains(&id) {
                        expr.collect_cols(&mut below);
                    }
                }
                needed = below;
                at = *input;
            }
            RelNode::Boundary { input } => at = *input,
            RelNode::Filter { input, predicates } => {
                for filter in predicates {
                    if !is_infallible_pred(filter, &graph.cols) || filter.is_non_deterministic() {
                        return None;
                    }
                    filter.collect_cols(&mut needed);
                }
                at = *input;
            }
            RelNode::Scan {
                pushed_filters,
                row_id_range: None,
                ..
            } if filters_cannot_fail(graph, at) => {
                for filter in pushed_filters {
                    if filter.is_non_deterministic() {
                        return None;
                    }
                    filter.collect_cols(&mut needed);
                }
                return (!needed.is_empty()).then_some((at, needed));
            }
            _ => return None,
        }
    }
}

/// The best index for the groups, if it is cheaper than the path that the scan has.
fn cheapest(
    graph: &PlanGraph,
    scan: NodeId,
    needed: &BTreeSet<ColId>,
    provider: &dyn TableStatsProvider,
) -> Option<IndexAccessPath> {
    let is_test = provider.is_off(PlanRule::EntryBudget);
    let found = grouped_indexes(graph, scan, needed, provider);
    let (mut path, groups, rows) = found.into_iter().min_by(|a, b| a.1.total_cmp(&b.1))?;
    let other_cost = cost::of_plan(graph, scan, provider)? + cost::SORTED_ROW * rows;
    if groups * JUMP + cost::INDEX_STARTUP >= other_cost && !is_test {
        return None;
    }
    let order = path.order.as_mut()?;
    order.most = match is_test {
        true => 1,
        false => (other_cost / JUMP).max(8.0) as usize,
    };
    Some(path)
}
