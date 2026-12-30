//! Phase 4b: how each join is executed.
//!
//! The pass writes a [`JoinMethod`] into each join, and the planner builds what it says. It runs
//! last, because the choice depends on the order of the joins, and on the filters and indexes of
//! their inputs. Circuits do not run it.

pub mod join;

use std::collections::BTreeSet;

use crate::error::Result;
use crate::sql::binder::CteId;
use crate::sql::ir::{PlanGraph, RelNode};
use crate::sql::opt::stats::TableStatsProvider;

pub fn choose_join_methods(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<()> {
    let ref_counts = graph.compute_ref_counts();
    let mut open: Vec<BTreeSet<CteId>> = vec![BTreeSet::new(); graph.nodes.len()];
    for id in graph.topological_order()? {
        // The recursive queries that are read below this node, and are not complete there.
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
        // Joins with the rows of a round choose again in each round.
        if ctes.is_empty() {
            let chosen = join::choose(graph, id, &ref_counts, provider).map(Box::new);
            if let RelNode::Join { method, .. } = graph.node_mut(id) {
                *method = chosen;
            }
        }
        open[id.0 as usize] = ctes;
    }
    Ok(())
}
