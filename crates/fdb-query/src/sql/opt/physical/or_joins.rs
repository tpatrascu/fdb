//! `OR` in a join becomes several joins (PL-17).
//!
//! A join on `a.x = b.y OR a.x = b.z` has no key, so it compares each row of one side with all rows of
//! the other. Instead, each alternative gets a join of its own, which can use a hash table or an
//! index. The second one leaves out the pairs that the first one has found, so that each pair comes
//! once, and so on.
//!
//! The rows of all of them are put together above the joins. In a step of a recursion with `UNION` or
//! `UNION ALL` that is not possible, because each step may only read the new rows once. There, each
//! alternative becomes a step.

use std::collections::BTreeSet;

use super::cost::{self, Input};
use super::join::{flipped, look_up};
use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BinaryOp, UnaryOp};
use crate::sql::ir::inline::duplicate_subplan;
use crate::sql::ir::{ColId, JoinEqKey, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::inline_cte::is_simple;
use crate::sql::opt::rewrite::is_infallible_pred;
use crate::sql::opt::stats::{PlanRule, TableStatsProvider, compute_meta, node_any_expr};

/// More alternatives than this stay one join.
const MAX_ALTERNATIVES: usize = 4;
/// Comparing one row with another one.
const COMPARE_PAIR: f64 = 0.005;
/// How many times the estimated rows of a round a recursion is expected to read.
const ROUNDS: f64 = 10.0;

pub(in crate::sql::opt) fn split_or_joins(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let joins: Vec<NodeId> = (0..graph.nodes.len() as u32).map(NodeId).collect();
    let mut joins: Vec<NodeId> = (joins.into_iter())
        .filter(|&id| has_or(graph.node(id)))
        .collect();
    if joins.is_empty() {
        return Ok(false);
    }
    let order = graph.topological_order()?;
    joins.retain(|id| order.contains(id));
    let mut has_changed = false;
    for join in joins {
        let schemas = graph.compute_output_schemas()?;
        let Some(alternatives) = alternatives(graph, join, &schemas) else {
            continue;
        };
        let Some(place) = place_of(graph, join)? else {
            continue;
        };
        if !provider.is_off(PlanRule::OrJoinCost)
            && !is_worth_it(graph, join, &alternatives, &place, provider)?
        {
            continue;
        }
        let count = alternatives.len();
        has_changed |= match place {
            Place::Step { group, step } => {
                split_step(graph, join, group, step, count, &schemas)?;
                true
            }
            Place::Anywhere { .. } => unite(graph, join, count, &schemas)?,
        };
    }
    if has_changed {
        graph.compact()?;
    }
    Ok(has_changed)
}

fn has_or(node: &RelNode) -> bool {
    matches!(node, RelNode::Join {
        kind: JoinKind::Inner | JoinKind::Cross,
        eq_keys,
        residual,
        range_pred: None,
        ..
    } if eq_keys.is_empty() && residual.iter().any(is_or))
}

fn is_or(predicate: &MirExpr) -> bool {
    matches!(
        predicate,
        MirExpr::Binary {
            op: BinaryOp::Or,
            ..
        }
    )
}

/// One of the conditions that `OR` connects.
struct Alternative {
    keys: Vec<JoinEqKey>,
    /// What it needs besides, together with the other conditions of the join.
    residual: Vec<MirExpr>,
}

/// The joins that `join` can become, each without the pairs of those before it.
fn alternatives(
    graph: &PlanGraph,
    join: NodeId,
    schemas: &[Vec<ColId>],
) -> Option<Vec<Alternative>> {
    let RelNode::Join {
        left,
        right,
        residual,
        ..
    } = graph.node(join)
    else {
        return None;
    };
    // The joins evaluate more than the `OR` did, which stops at the first alternative.
    if !(residual.iter()).all(|p| is_infallible_pred(p, &graph.cols)) {
        return None;
    }
    let (left, right) = (&schemas[left.0 as usize], &schemas[right.0 as usize]);
    let is_of = |expr: &MirExpr, side: &[ColId]| {
        let mut used = BTreeSet::new();
        expr.collect_cols(&mut used);
        !used.is_empty() && used.iter().all(|col| side.contains(col))
    };
    let key = |expr: &MirExpr| match expr {
        MirExpr::Binary {
            left: a,
            op: BinaryOp::Eq,
            right: b,
        } => {
            let (a, b) = match (is_of(a, left), is_of(b, right)) {
                (true, true) => (a, b),
                _ if is_of(b, left) && is_of(a, right) => (b, a),
                _ => return None,
            };
            Some(JoinEqKey {
                left: (**a).clone(),
                right: (**b).clone(),
                null_safe: false,
            })
        }
        _ => None,
    };
    residual.iter().enumerate().find_map(|(at, predicate)| {
        let conditions = disjuncts(predicate);
        if !(2..=MAX_ALTERNATIVES).contains(&conditions.len()) {
            return None;
        }
        let mut found = Vec::with_capacity(conditions.len());
        let mut excluded: Vec<MirExpr> = Vec::new();
        for condition in conditions {
            let mut keys = Vec::new();
            let mut rest = Vec::new();
            for part in MirExpr::split_conjuncts(condition.clone()) {
                match key(&part) {
                    Some(key) => keys.push(key),
                    None => rest.push(part),
                }
            }
            if keys.is_empty() {
                return None;
            }
            let others = residual
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != at);
            rest.extend(others.map(|(_, other)| other.clone()));
            rest.extend(excluded.iter().cloned());
            excluded.push(is_not_true(graph, condition));
            found.push(Alternative {
                keys,
                residual: rest,
            });
        }
        Some(found)
    })
}

fn disjuncts(predicate: &MirExpr) -> Vec<MirExpr> {
    let mut open = vec![predicate];
    let mut found = Vec::new();
    while let Some(expr) = open.pop() {
        match expr {
            MirExpr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => open.extend([right.as_ref(), left.as_ref()]),
            other => found.push(other.clone()),
        }
    }
    found
}

/// Whether the condition is false or `NULL`.
fn is_not_true(graph: &PlanGraph, condition: MirExpr) -> MirExpr {
    let never_null = |expr: &MirExpr| match expr {
        MirExpr::Col(col) => !graph.col_info(*col).nullable,
        _ => false,
    };
    match condition {
        MirExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } if never_null(&left) && never_null(&right) => MirExpr::Binary {
            left,
            op: BinaryOp::Ne,
            right,
        },
        condition => MirExpr::Binary {
            left: Box::new(MirExpr::IsNull(Box::new(condition.clone()))),
            op: BinaryOp::Or,
            right: Box::new(MirExpr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(condition),
            }),
        },
    }
}

/// Where the joins can go.
enum Place {
    /// They become steps of a recursion.
    Step {
        group: NodeId,
        /// The position among the steps of its only member.
        step: usize,
    },
    /// Whether the sides change from round to round of a `USING KEY`.
    Anywhere { left: bool, right: bool },
}

fn place_of(graph: &PlanGraph, join: NodeId) -> Result<Option<Place>> {
    let mut place = Place::Anywhere {
        left: false,
        right: false,
    };
    for group in graph.topological_order()? {
        let RelNode::RecursiveGroup { members } = graph.node(group) else {
            continue;
        };
        let split = graph.split_recursive_group(group)?;
        if !split.dependent_set.contains(&join) {
            continue;
        }
        // In a round, each join may compute a side itself. Then all of them have to see the same rows.
        if (graph.node(join).children().into_iter()).any(|side| is_volatile(graph, side)) {
            return Ok(None);
        }
        let ([member], [steps]) = (members.as_slice(), split.member_splits.as_slice()) else {
            return Ok(None);
        };
        let mut containing =
            (steps.iter().enumerate()).filter(|(_, step)| step.dependent_set.contains(&join));
        let (Some((at, step)), None) = (containing.next(), containing.next()) else {
            return Ok(None);
        };
        // In nested recursions, each of the two would have to allow it.
        if !step.nested_nodes.is_empty()
            || !matches!(
                place,
                Place::Anywhere {
                    left: false,
                    right: false
                }
            )
        {
            return Ok(None);
        }
        if member.mode.is_keyed() {
            let RelNode::Join { left, right, .. } = graph.node(join) else {
                return Ok(None);
            };
            place = Place::Anywhere {
                left: step.dependent_set.contains(left),
                right: step.dependent_set.contains(right),
            };
            continue;
        }
        if step.self_leaves.len() != 1
            || path(graph, step.step_root, join, member.mode.distinct()).is_none()
        {
            return Ok(None);
        }
        place = Place::Step { group, step: at };
    }
    Ok(Some(place))
}

/// The way from a step down to `join`, as the position of each input, if each node on it returns the
/// same rows for the joins one by one as for all of them together.
fn path(graph: &PlanGraph, step: NodeId, join: NodeId, distinct: bool) -> Option<Vec<usize>> {
    let mut at = step;
    let mut way = Vec::new();
    while at != join {
        let input = match graph.node(at) {
            RelNode::Project { .. } | RelNode::Filter { .. } | RelNode::Boundary { .. } => 0,
            RelNode::Distinct { .. } if distinct => 0,
            RelNode::Join {
                left, right, kind, ..
            } => {
                let is_below = |side: NodeId| side == join || any_id_below(graph, side, join);
                let (input, other) = match (is_below(*left), is_below(*right)) {
                    (true, false) => (0, *right),
                    (false, true) => (1, *left),
                    _ => return None,
                };
                let is_linear = match kind {
                    JoinKind::Inner | JoinKind::Cross => true,
                    JoinKind::Left | JoinKind::Semi | JoinKind::Anti => input == 0,
                    _ => false,
                };
                if !is_linear || reads_recursion(graph, other) || is_volatile(graph, other) {
                    return None;
                }
                input
            }
            _ => return None,
        };
        way.push(input);
        at = graph.node(at).children()[input];
    }
    Some(way)
}

fn any_id_below(graph: &PlanGraph, id: NodeId, wanted: NodeId) -> bool {
    let mut open = graph.node(id).children();
    let mut seen = BTreeSet::new();
    while let Some(id) = open.pop() {
        if id == wanted {
            return true;
        }
        if seen.insert(id) {
            open.extend(graph.node(id).children());
        }
    }
    false
}

fn is_worth_it(
    graph: &PlanGraph,
    join: NodeId,
    alternatives: &[Alternative],
    place: &Place,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let RelNode::Join { left, right, .. } = graph.node(join) else {
        return Ok(false);
    };
    let stats = compute_meta(graph, provider)?.stats;
    let (changes_left, changes_right) = match place {
        Place::Step { .. } => (
            reads_recursion(graph, *left),
            reads_recursion(graph, *right),
        ),
        Place::Anywhere { left, right } => (*left, *right),
    };
    let input = |side: NodeId, changes: bool| {
        let rounds = if changes { ROUNDS } else { 1.0 };
        Some(Input {
            rows: stats[side.0 as usize].est_rows * rounds,
            read: cost::read(graph, graph.node(side), provider)?,
        })
    };
    let (Some(l), Some(r)) = (input(*left, changes_left), input(*right, changes_right)) else {
        return Ok(false);
    };
    let together = l.read + r.read + l.rows * r.rows * COMPARE_PAIR;
    // The side with new rows in each round is the one that is looked up in the other.
    let hash = match (changes_left, changes_right) {
        (true, true) => return Ok(false),
        (false, true) => cost::hash_join(r, l, 1.0),
        (true, false) => cost::hash_join(l, r, 1.0),
        (false, false) => cost::hash_join(l, r, 1.0).min(cost::hash_join(r, l, 1.0)),
    };
    let mut apart = 0.0;
    for alternative in alternatives {
        let mut best = hash;
        if !changes_right
            && let Some(Some((probe, _))) = look_up(graph, *right, &alternative.keys, provider)
        {
            best = best.min(cost::index_join(l, probe, 1.0, 1.0));
        }
        let keys = flipped(&alternative.keys);
        if !changes_left && let Some(Some((probe, _))) = look_up(graph, *left, &keys, provider) {
            best = best.min(cost::index_join(r, probe, 1.0, 1.0));
        }
        apart += best;
    }
    Ok(apart < together)
}

fn reads_recursion(graph: &PlanGraph, id: NodeId) -> bool {
    any_below(graph, id, |node| {
        matches!(node, RelNode::RecursiveSelfRef { .. })
    })
}

/// Whether the rows may be different ones when they are computed again.
fn is_volatile(graph: &PlanGraph, id: NodeId) -> bool {
    any_below(graph, id, |node| {
        node_any_expr(node, MirExpr::is_non_deterministic)
    })
}

fn any_below(graph: &PlanGraph, id: NodeId, is_wanted: impl Fn(&RelNode) -> bool) -> bool {
    let mut open = vec![id];
    let mut seen = BTreeSet::new();
    while let Some(id) = open.pop() {
        if is_wanted(graph.node(id)) {
            return true;
        }
        if seen.insert(id) {
            open.extend(graph.node(id).children());
        }
    }
    false
}

/// The nodes below `root` that a copy has to share: recursions, materialized nodes, and those with
/// other readers.
fn shared_below(graph: &PlanGraph, root: NodeId) -> BTreeSet<NodeId> {
    let refs = graph.compute_ref_counts();
    let mut shared = BTreeSet::new();
    let mut open = graph.node(root).children();
    while let Some(id) = open.pop() {
        if refs[id.0 as usize] > 1
            || graph.materialized.contains(&id)
            || matches!(graph.node(id), RelNode::RecursiveGroup { .. })
        {
            shared.insert(id);
        } else {
            open.extend(graph.node(id).children());
        }
    }
    shared
}

/// Whether each join can read the side itself. Otherwise they share its rows.
fn can_read_twice(graph: &PlanGraph, id: NodeId) -> bool {
    let may_repeat =
        is_simple(graph, id) || matches!(graph.node(id), RelNode::RecursiveSelfRef { .. });
    may_repeat && (graph.node(id).children().into_iter()).all(|c| can_read_twice(graph, c))
}

/// Make `join` the one of its alternatives at position `at`.
fn restrict(graph: &mut PlanGraph, join: NodeId, at: usize) -> Result<()> {
    let schemas = graph.compute_output_schemas()?;
    let chosen = alternatives(graph, join, &schemas).map(|mut found| found.swap_remove(at));
    if let RelNode::Join {
        kind,
        eq_keys,
        residual,
        ..
    } = graph.node_mut(join)
        && let Some(chosen) = chosen
    {
        *kind = JoinKind::Inner;
        *eq_keys = chosen.keys;
        *residual = chosen.residual;
    }
    Ok(())
}

/// Replace `join` by the union of `count` joins.
fn unite(
    graph: &mut PlanGraph,
    join: NodeId,
    count: usize,
    schemas: &[Vec<ColId>],
) -> Result<bool> {
    let output_cols = schemas[join.0 as usize].clone();
    // The union gets the names of the columns, so that nothing above it changes.
    let mut shared = shared_below(graph, join);
    let (first, cols) = duplicate_subplan(graph, join, &output_cols, &shared);
    if cols.iter().any(|col| output_cols.contains(col)) {
        return Ok(false);
    }
    let sides = graph.node(first).children();
    shared.extend(
        sides
            .into_iter()
            .filter(|&side| !can_read_twice(graph, side)),
    );
    let mut inputs = vec![first];
    for _ in 1..count {
        inputs.push(duplicate_subplan(graph, first, &cols, &shared).0);
    }
    *graph.node_mut(join) = RelNode::UnionAll {
        inputs: inputs.clone(),
        output_cols,
    };
    for (at, input) in inputs.into_iter().enumerate() {
        restrict(graph, input, at)?;
    }
    Ok(true)
}

/// Replace a step of a recursion by `count` steps, each with one of the joins.
fn split_step(
    graph: &mut PlanGraph,
    join: NodeId,
    group: NodeId,
    step: usize,
    count: usize,
    schemas: &[Vec<ColId>],
) -> Result<()> {
    let RelNode::RecursiveGroup { members } = graph.node(group) else {
        return Ok(());
    };
    let root = members[0].steps[step];
    let Some(way) = path(graph, root, join, true) else {
        return Ok(());
    };
    let mut shared = shared_below(graph, root);
    let mut sides = graph.node(join).children();
    let mut at = root;
    for &input in &way {
        let inputs = graph.node(at).children();
        at = inputs[input];
        sides.extend(inputs.into_iter().filter(|&other| other != at));
    }
    shared.extend(
        sides
            .into_iter()
            .filter(|&side| !can_read_twice(graph, side)),
    );
    let mut joins = vec![join];
    let mut steps = Vec::new();
    for _ in 1..count {
        let (copy, _) = duplicate_subplan(graph, root, &schemas[root.0 as usize], &shared);
        let mut at = copy;
        for &input in &way {
            at = graph.node(at).children()[input];
        }
        joins.push(at);
        steps.push(copy);
    }
    if let RelNode::RecursiveGroup { members } = graph.node_mut(group) {
        members[0].steps.extend(steps);
    }
    for (at, join) in joins.into_iter().enumerate() {
        restrict(graph, join, at)?;
    }
    Ok(())
}
