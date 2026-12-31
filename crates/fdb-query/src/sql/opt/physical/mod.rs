//! Phase 4b: how each join is executed.
//!
//! The pass writes a [`JoinMethod`](crate::sql::ir::JoinMethod) with its [cost](cost) into each join,
//! and the planner builds what it says. It runs last, because the choice depends on the order of the
//! joins, and on the filters and indexes of their inputs. Circuits do not run it. After it,
//! [`order`] lets a `TopK`, `MIN` or `MAX` read an index in order, and [`groups`] lets a `Distinct` jump
//! from one value to the next. Before it, [`or_joins`] turns joins with `OR` into several.

pub mod cost;
pub mod groups;
pub mod join;
pub(super) mod or_joins;
pub mod order;

use std::collections::BTreeSet;

use crate::error::Result;
use crate::sql::binder::CteId;
use crate::sql::ir::{JoinMethod, JoinSide, MirExpr, NodeId, PlanGraph, PlanStats, RelNode};
use crate::sql::opt::stats::{TableStatsProvider, compute_meta};
use crate::types::Value;

pub fn choose_join_methods(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<()> {
    let is_join = |node: &RelNode| matches!(node, RelNode::Join { .. });
    if !graph.nodes.iter().any(is_join) {
        return Ok(());
    }
    let stats = compute_meta(graph, provider)?.stats;
    let ref_counts = graph.compute_ref_counts();
    let order = graph.topological_order()?;
    let changing = depend_on_a_round(graph, &order);
    // From the root down: the part of the rows of each node that is needed.
    let mut shares = vec![0.0_f64; graph.nodes.len()];
    shares[graph.root.0 as usize] = 1.0;
    for id in order.into_iter().rev() {
        let share = shares[id.0 as usize];
        // Joins with the rows of a round choose again in each round.
        if is_join(graph.node(id)) && !changing[id.0 as usize] {
            let chosen =
                join::choose(graph, id, &ref_counts, &stats, share, provider).map(Box::new);
            if let RelNode::Join { method, .. } = graph.node_mut(id) {
                *method = chosen;
            }
        }
        for child in graph.node(id).children() {
            let needed = child_share(graph.node(id), child, share, &stats);
            let known = &mut shares[child.0 as usize];
            *known = known.max(needed);
        }
    }
    Ok(())
}

/// For each node, whether it reads the rows of a recursive query that is not complete there.
fn depend_on_a_round(graph: &PlanGraph, order: &[NodeId]) -> Vec<bool> {
    let mut open: Vec<BTreeSet<CteId>> = vec![BTreeSet::new(); graph.nodes.len()];
    for &id in order {
        let node = graph.node(id);
        let mut ctes: BTreeSet<CteId> = (node.children().iter())
            .flat_map(|child| open[child.0 as usize].iter().copied())
            .collect();
        match node {
            RelNode::RecursiveSelfRef { cte_id, .. } => {
                ctes.insert(*cte_id);
            }
            RelNode::RecursiveGroup { members } => {
                for member in members {
                    ctes.remove(&member.cte_id);
                }
            }
            _ => {}
        }
        open[id.0 as usize] = ctes;
    }
    open.iter().map(|ctes| !ctes.is_empty()).collect()
}

/// The part of the rows of `child` that `node` reads, if `share` of the rows of `node` is needed.
fn child_share(node: &RelNode, child: NodeId, share: f64, stats: &[PlanStats]) -> f64 {
    let rows = stats[child.0 as usize].est_rows;
    match node {
        RelNode::TopK {
            order_by,
            limit: Some(MirExpr::Literal(Value::Int64(limit))),
            offset,
            ..
        } if order_by.is_empty() => {
            let skipped = match offset {
                None => 0,
                Some(MirExpr::Literal(Value::Int64(offset))) => *offset,
                Some(_) => return 1.0,
            };
            ((*limit as f64 + skipped as f64) / rows.max(1.0)).clamp(0.0, 1.0)
        }
        RelNode::Filter { .. }
        | RelNode::Project { .. }
        | RelNode::Boundary { .. }
        | RelNode::Negate { .. }
        | RelNode::UnionAll { .. } => share,
        // The other side is read completely for a hash table, or not at all for lookups.
        RelNode::Join {
            left,
            right,
            method: Some(choice),
            ..
        } if left != right => {
            let outer = match &choice.method {
                JoinMethod::IndexLookup {
                    outer: JoinSide::Right,
                    ..
                } => *right,
                _ => *left,
            };
            if child == outer {
                cost::outer_share(share, rows)
            } else {
                1.0
            }
        }
        _ => 1.0,
    }
}
