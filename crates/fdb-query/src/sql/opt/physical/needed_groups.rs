//! Only the groups that a join needs (PL-10).
//!
//! `a JOIN (SELECT b.a, COUNT(*) FROM b GROUP BY b.a) AS g ON g.a = a.id` counts the rows of all groups.
//! If only few rows of `a` are left, a semi join with their keys below the aggregate is cheaper, most
//! of all if it can look up the rows of `b` in an index. `a` is then computed once, and read twice.
//!
//! The join above stays as it is, so this only leaves out groups that it would drop.

use super::cost::{self, Input};
use super::inside_out::has_one_match;
use super::join::{self, flipped};
use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::ir::{ColId, JoinEqKey, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::stats::{PlanRule, TableStatsProvider, compute_meta, distinct_combinations};

/// The estimates are not exact, and the rows of the other side have to be stored.
const MOST_COST: f64 = 0.8;

pub(in crate::sql::opt) fn compute_needed_groups(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let has = |test: fn(&RelNode) -> bool| graph.nodes.iter().any(test);
    if !has(|node| matches!(node, RelNode::Join { .. })) || !has(is_grouping) {
        return Ok(false);
    }
    let refs = graph.compute_ref_counts();
    let order = graph.topological_order()?;
    let changing = super::depend_on_a_round(graph, &order);
    let meta = compute_meta(graph, provider)?;
    let mut found: Vec<Place> = Vec::new();
    for &id in order.iter().rev() {
        // Recursions choose again in each round.
        if changing[id.0 as usize] {
            continue;
        }
        for (outer, inner, keys) in sides(graph, id) {
            if let Some(place) = place(graph, id, outer, inner, keys, &refs, &meta)
                && found.iter().all(|other| other.at != place.at)
                && (provider.is_off(PlanRule::NeededGroupsCost)
                    || is_cheaper(graph, &place, &refs, &meta, provider).unwrap_or(false))
            {
                found.push(place);
            }
        }
    }
    if found.is_empty() {
        return Ok(false);
    }
    for place in found {
        place.keep_needed(graph);
    }
    graph.compact()?;
    Ok(true)
}

fn is_grouping(node: &RelNode) -> bool {
    matches!(
        node,
        RelNode::Aggregate { .. } | RelNode::Distinct { .. } | RelNode::Window { .. }
    )
}

/// The sides of a join of which only the rows with a match are needed, each after the other side. The
/// right sides of the keys belong to it.
fn sides(graph: &PlanGraph, id: NodeId) -> Vec<(NodeId, NodeId, Vec<JoinEqKey>)> {
    let RelNode::Join {
        left,
        right,
        kind,
        eq_keys,
        range_pred: None,
        ..
    } = graph.node(id)
    else {
        return Vec::new();
    };
    if left == right {
        return Vec::new();
    }
    let of_left = matches!(kind, JoinKind::Inner | JoinKind::Semi);
    let of_right = matches!(
        kind,
        JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti | JoinKind::Single
    );
    let mut sides = Vec::new();
    if of_right {
        sides.push((*left, *right, eq_keys.clone()));
    }
    if of_left {
        sides.push((*right, *left, flipped(eq_keys)));
    }
    sides
}

/// Where a semi join can go.
struct Place {
    parent: NodeId,
    /// The child of `parent` that gets fewer rows.
    at: NodeId,
    /// What the rows of `at` are grouped by. The last grouping on the way.
    grouping: NodeId,
    outer: NodeId,
    /// The left sides belong to `outer`, and the right ones are columns of `at`.
    keys: Vec<JoinEqKey>,
}

/// The lowest place below `inner` that has all keys as columns. `None` if there is no grouping above it.
fn place(
    graph: &PlanGraph,
    join: NodeId,
    outer: NodeId,
    inner: NodeId,
    keys: Vec<JoinEqKey>,
    refs: &[u32],
    meta: &PlanMeta,
) -> Option<Place> {
    let mut cols: Vec<ColId> = Vec::with_capacity(keys.len());
    for key in &keys {
        match &key.right {
            // The keys of the outer side are evaluated twice.
            MirExpr::Col(col) if has_one_match(graph, &flipped(std::slice::from_ref(key))[0]) => {
                cols.push(*col);
            }
            _ => return None,
        }
    }
    if cols.is_empty() {
        return None;
    }
    let (mut parent, mut at) = (join, inner);
    let mut grouping = None;
    // Other readers need all rows of a shared node.
    while refs[at.0 as usize] == 1 && !graph.materialized.contains(&at) {
        let contains = |side: NodeId| {
            let schema = &meta.output_schema[side.0 as usize];
            cols.iter().all(|col| schema.contains(col))
        };
        let below = match graph.node(at) {
            RelNode::Filter { input, .. } => *input,
            RelNode::Project { input, exprs } => {
                let source = |col: &ColId| match exprs.iter().find(|(id, _)| id == col)? {
                    (_, MirExpr::Col(below)) => Some(*below),
                    _ => None,
                };
                let Some(sources) = cols.iter().map(source).collect() else {
                    break;
                };
                cols = sources;
                *input
            }
            RelNode::Aggregate {
                input, group_by, ..
            } if cols.iter().all(|col| group_by.contains(col)) => {
                grouping = Some(at);
                *input
            }
            RelNode::Distinct { input } => {
                grouping = Some(at);
                *input
            }
            RelNode::Window {
                input,
                partition_by,
                ..
            } if (cols.iter()).all(|&col| partition_by.contains(&MirExpr::Col(col))) => {
                grouping = Some(at);
                *input
            }
            RelNode::Join {
                left,
                right,
                kind,
                range_pred: None,
                ..
            } if left != right => match kind {
                JoinKind::Inner
                | JoinKind::Cross
                | JoinKind::Left
                | JoinKind::Semi
                | JoinKind::Anti
                | JoinKind::Single
                    if contains(*left) =>
                {
                    *left
                }
                JoinKind::Inner | JoinKind::Cross if contains(*right) => *right,
                _ => break,
            },
            _ => break,
        };
        (parent, at) = (at, below);
    }
    let keys = (keys.into_iter().zip(cols))
        .map(|(key, col)| JoinEqKey {
            left: key.left,
            right: MirExpr::Col(col),
            null_safe: false,
        })
        .collect();
    Some(Place {
        parent,
        at,
        grouping: grouping?,
        outer,
        keys,
    })
}

/// Whether computing only the needed groups costs less. `None` if that is not known.
fn is_cheaper(
    graph: &PlanGraph,
    place: &Place,
    refs: &[u32],
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
) -> Option<bool> {
    let all = join::input(graph, place.at, &meta.stats, provider)?;
    let outer = join::input(graph, place.outer, &meta.stats, provider)?;
    let values = |expr: fn(&JoinEqKey) -> &MirExpr, rows: f64| {
        let column = |key| match expr(key) {
            MirExpr::Col(col) => Some(*col),
            _ => None,
        };
        let columns: Option<Vec<ColId>> = place.keys.iter().map(column).collect();
        distinct_combinations(&columns?, rows, &meta.col_stats)
    };
    let needed = values(|key| &key.left, outer.rows).unwrap_or(outer.rows);
    let groups = meta.stats[place.grouping.0 as usize].est_rows;
    let existing = values(|key| &key.right, all.rows).unwrap_or(groups);
    let share = (needed / existing.max(1.0)).min(1.0);

    let grouping = graph.node(place.grouping);
    let grouped = meta.stats[grouping.children()[0].0 as usize].est_rows;
    let group = cost::group(matches!(grouping, RelNode::Window { .. }), grouped);

    // A shared node is stored, so no index can look up its rows any more.
    let read_outer = match refs[place.outer.0 as usize] {
        1 => match join::look_up(graph, place.outer, &flipped(&place.keys), provider)? {
            Some((probe, _)) => outer.read.min(groups * probe),
            None => outer.read,
        },
        _ => outer.read,
    };
    let now = read_outer + all.read + group;

    let hash = cost::hash_join(all, Input { read: 0.0, ..outer }, 1.0);
    let can_look_up = refs[place.at.0 as usize] == 1;
    let look_up = match join::look_up(graph, place.at, &place.keys, provider)? {
        Some((probe, _)) if can_look_up => {
            let nothing = Input {
                rows: 0.0,
                read: 0.0,
            };
            cost::hash_join(nothing, Input { read: 0.0, ..outer }, 1.0) + needed * probe
        }
        _ => f64::INFINITY,
    };
    let then = outer.read + hash.min(look_up) + share * group;
    Some(then < now * MOST_COST)
}

impl Place {
    /// Put the semi join there.
    fn keep_needed(self, graph: &mut PlanGraph) {
        let mut exprs = Vec::with_capacity(self.keys.len());
        let mut keys = Vec::with_capacity(self.keys.len());
        for key in self.keys {
            let data_type =
                (key.left.inferred_type(&graph.cols)).expect("`has_one_match` has checked it");
            let col = graph.mint_col("needed", data_type, true);
            exprs.push((col, key.left));
            keys.push(JoinEqKey {
                left: key.right,
                right: MirExpr::Col(col),
                null_safe: false,
            });
        }
        let needed = graph.add_node(RelNode::Project {
            input: self.outer,
            exprs,
        });
        let semi = graph.add_node(RelNode::Join {
            left: self.at,
            right: needed,
            kind: JoinKind::Semi,
            mark_col: None,
            eq_keys: keys,
            residual: vec![],
            range_pred: None,
            method: None,
        });
        graph.node_mut(self.parent).replace_child(self.at, semi);
    }
}
