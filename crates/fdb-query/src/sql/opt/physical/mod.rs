//! Phase 4b: how each join is executed.
//!
//! The pass writes a [`JoinMethod`](crate::sql::ir::JoinMethod) with its [cost](cost) into each join,
//! and the planner builds what it says. It runs last, because the choice depends on the order of the
//! joins, and on the filters and indexes of their inputs. Circuits do not run it. After it,
//! [`order`] lets a `TopK`, `MIN` or `MAX` read an index in order, and [`groups`] lets a `Distinct` jump
//! from one value to the next, and [`partitions`] limits the rows that a window keeps. Before it, [`or_joins`] turns joins with `OR` into several, and [`needed_groups`] adds semi joins below aggregates. If a semi join is cheaper the other way
//! around, [`inside_out`] replaces it, and the pass runs again.

pub mod cost;
pub mod groups;
mod inside_out;
pub mod join;
pub(super) mod needed_groups;
pub(super) mod or_joins;
pub mod order;
pub mod partitions;

use std::collections::BTreeSet;

use crate::error::Result;
use crate::sql::binder::CteId;
use crate::sql::ir::{JoinMethod, JoinSide, MirExpr, NodeId, PlanGraph, PlanStats, RelNode};
use crate::sql::opt::stats::{TableStatsProvider, compute_meta};
use crate::types::Value;

/// How much of the rows of a node is needed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Needed {
    pub share: f64,
    /// Whether that depends on how many rows pass a condition. Then it can also be all of them.
    pub is_guess: bool,
    /// The rows that a `LIMIT` in the same pipeline needs, unless the share is a guess. See
    /// [`cost::looked_up_share`].
    pub first: Option<f64>,
}

impl Needed {
    const ALL: Self = Self {
        share: 1.0,
        is_guess: false,
        first: None,
    };

    /// The same if a condition decides which rows count. Maybe none does, and then a join that looks up
    /// the first rows goes on with all others. So do not count on that it can stop early.
    fn as_guess(self) -> Self {
        Self {
            is_guess: true,
            first: None,
            ..self
        }
    }
}

pub fn choose_join_methods(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<()> {
    let is_join = |node: &RelNode| matches!(node, RelNode::Join { .. });
    if !graph.nodes.iter().any(is_join) {
        return Ok(());
    }
    let meta = compute_meta(graph, provider)?;
    let stats = &meta.stats;
    let ref_counts = graph.compute_ref_counts();
    let order = graph.topological_order()?;
    let changing = depend_on_a_round(graph, &order);
    // From the root down.
    let mut needed = vec![Needed::ALL; graph.nodes.len()];
    let mut to_turn = Vec::new();
    for id in order.into_iter().rev() {
        let of_node = needed[id.0 as usize];
        // Joins with the rows of a round choose again in each round.
        if is_join(graph.node(id)) && !changing[id.0 as usize] {
            let chosen =
                join::choose(graph, id, &ref_counts, stats, of_node, provider).map(Box::new);
            if let RelNode::Join { method, .. } = graph.node_mut(id) {
                *method = chosen;
            }
            if inside_out::is_cheaper(graph, id, &ref_counts, &meta, provider) {
                to_turn.push(id);
            }
        }
        for child in graph.node(id).children() {
            // A shared node is computed completely before its first reader.
            if ref_counts[child.0 as usize] == 1 {
                needed[child.0 as usize] = needed_of_child(graph.node(id), child, of_node, stats);
            }
        }
    }
    if to_turn.is_empty() {
        return Ok(());
    }
    for id in to_turn {
        inside_out::turn(graph, id, &meta);
    }
    // The new joins need a method, and the ones below them may do better with another one. No semi join
    // becomes one again, so this ends.
    choose_join_methods(graph, provider)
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

/// The rows of `child` that `node` reads, if `of_node` of its own rows are needed.
fn needed_of_child(node: &RelNode, child: NodeId, of_node: Needed, stats: &[PlanStats]) -> Needed {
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
                Some(_) => return Needed::ALL,
            };
            let first = *limit as f64 + skipped as f64;
            Needed {
                share: (first / rows.max(1.0)).clamp(0.0, 1.0),
                is_guess: false,
                first: Some(first),
            }
        }
        RelNode::Filter { .. } => of_node.as_guess(),
        RelNode::Project { .. } | RelNode::Boundary { .. } | RelNode::Negate { .. } => of_node,
        // Each input has a pipeline of its own.
        RelNode::UnionAll { .. } => Needed {
            first: None,
            ..of_node
        },
        // The other side is read completely for a hash table, or not at all for lookups.
        RelNode::Join {
            left,
            right,
            kind,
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
                let of_node = match join::is_condition(kind) {
                    true => of_node.as_guess(),
                    false => of_node,
                };
                Needed {
                    share: cost::looked_up_share(of_node.share, of_node.first, rows, rows),
                    ..of_node
                }
            } else {
                Needed::ALL
            }
        }
        _ => Needed::ALL,
    }
}
