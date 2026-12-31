//! Joins that change nothing (PL-8): nobody uses the columns of the right side, and each row of the
//! left side comes out exactly once. Queries on views have many of them, because a view usually
//! joins more than one query needs.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{ColId, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::rewrite::{live_columns, prune_columns, replace_node_uses};
use crate::sql::opt::stats::node_any_expr;
use crate::types::{DataType, Value};

pub(super) fn has_candidates(graph: &PlanGraph) -> bool {
    let is_candidate = |node: &RelNode| {
        matches!(
            node,
            RelNode::Join {
                kind: JoinKind::Left | JoinKind::Single | JoinKind::Mark { .. } | JoinKind::Asof,
                ..
            }
        )
    };
    graph.nodes.iter().any(is_candidate)
}

/// Replace each of these joins with its left side. Errors in the right side disappear with it, as
/// for all rows that a plan does not need.
pub(super) fn remove_unused_joins(graph: &mut PlanGraph, meta: &PlanMeta) -> Result<bool> {
    let order = graph.topological_order()?;
    let live = live_columns(graph, &order, &meta.output_schema);
    // They find their columns by position, so those of an input must stay as they are.
    let mut positional = BTreeSet::new();
    for node in &graph.nodes {
        if let RelNode::UnionAll { .. } | RelNode::RecursiveGroup { .. } = node {
            positional.extend(node.children());
        }
    }
    let mut unused = Vec::new();
    for &id in &order {
        let RelNode::Join { left, right, .. } = *graph.node(id) else {
            continue;
        };
        // Also the column that a `Mark` join makes itself.
        let of_left = &meta.output_schema[left.0 as usize];
        let mut added = (meta.output_schema[id.0 as usize].iter()).filter(|c| !of_left.contains(c));
        if added.any(|c| live[id.0 as usize].contains(c))
            || positional.contains(&id)
            || !keeps_each_row(graph, meta, id)
            || calls_or_recurses(graph, id, right)
        {
            continue;
        }
        unused.push((id, left));
    }
    // Expressions that nobody uses can still name a column of the right side. The joins go away in the
    // next round, after those.
    if unused.is_empty() || prune_columns(graph)? {
        return Ok(!unused.is_empty());
    }
    // From the bottom, so that the left side of a join above is already the right one.
    for &(id, _) in &unused {
        let RelNode::Join { left, .. } = *graph.node(id) else {
            unreachable!("only the inputs of nodes were changed")
        };
        replace_node_uses(graph, id, left);
    }
    graph.compact()?;
    Ok(true)
}

/// Whether the join returns each row of its left side exactly once.
fn keeps_each_row(graph: &PlanGraph, meta: &PlanMeta, id: NodeId) -> bool {
    let RelNode::Join {
        kind,
        right,
        eq_keys,
        ..
    } = graph.node(id)
    else {
        return false;
    };
    match kind {
        JoinKind::Mark { .. } | JoinKind::Asof => return true,
        // With more than one match, `Single` is an error. That stays.
        JoinKind::Left | JoinKind::Single => {}
        _ => return false,
    }
    // These columns have one value for each row of the left side.
    let mut fixed = BTreeSet::new();
    for key in eq_keys {
        if let MirExpr::Col(c) = key.right
            && is_same_value(graph, &key.right, &key.left)
        {
            fixed.insert(c);
        }
    }
    let has_one_row_per_key = |fixed: &BTreeSet<ColId>| {
        let keys = &meta.unique_keys[right.0 as usize];
        (keys.iter()).any(|key| !key.is_empty() && key.iter().all(|c| fixed.contains(c)))
    };
    has_one_row_per_key(&fixed) || {
        has_at_most_one_row(graph, *right) || {
            add_fixed_columns(graph, *right, &mut fixed);
            has_one_row_per_key(&fixed)
        }
    }
}

/// Whether only one value of the column can be equal to the other one. For numbers of different
/// types, that is only sure if both are integers.
fn is_same_value(graph: &PlanGraph, column: &MirExpr, other: &MirExpr) -> bool {
    let types = [column, other].map(|e| e.inferred_type(&graph.cols));
    let is_integer =
        |ty: DataType| matches!(ty, DataType::Int32 | DataType::Int64 | DataType::UInt64);
    match types {
        [Some(a), Some(b)] => a == b || (is_integer(a) && is_integer(b)),
        _ => false,
    }
}

/// Add the columns that filters below fix to one value.
fn add_fixed_columns(graph: &PlanGraph, mut id: NodeId, fixed: &mut BTreeSet<ColId>) {
    let mut add = |predicates: &[MirExpr]| {
        for predicate in predicates {
            let MirExpr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = predicate
            else {
                continue;
            };
            for (column, value) in [(left, right), (right, left)] {
                if let MirExpr::Col(c) = **column
                    && matches!(**value, MirExpr::Literal(_) | MirExpr::Param { .. })
                    && is_same_value(graph, column, value)
                {
                    fixed.insert(c);
                }
            }
        }
    };
    loop {
        match graph.node(id) {
            RelNode::Filter { input, predicates } => {
                add(predicates);
                id = *input;
            }
            RelNode::Boundary { input } | RelNode::Project { input, .. } => id = *input,
            RelNode::Scan { pushed_filters, .. } => return add(pushed_filters),
            _ => return,
        }
    }
}

fn has_at_most_one_row(graph: &PlanGraph, mut id: NodeId) -> bool {
    loop {
        id = match graph.node(id) {
            RelNode::Aggregate { group_by, .. } => return group_by.is_empty(),
            RelNode::Values { rows, .. } => return rows.len() <= 1,
            RelNode::Empty { .. } => return true,
            RelNode::TopK { input, limit, .. } => match limit {
                Some(MirExpr::Literal(Value::Int64(0 | 1))) => return true,
                _ => *input,
            },
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Boundary { input }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. } => *input,
            _ => return false,
        }
    }
}

/// Whether the join or its right side calls a function that is native or volatile, or reads the
/// rows of a recursion around it.
fn calls_or_recurses(graph: &PlanGraph, join: NodeId, right: NodeId) -> bool {
    let calls = |id| node_any_expr(graph.node(id), |e| e.has_udf() || e.is_non_deterministic());
    if calls(join) {
        return true;
    }
    let mut seen = BTreeSet::new();
    let mut open = vec![right];
    while let Some(id) = open.pop() {
        if !seen.insert(id) {
            continue;
        }
        if calls(id) || matches!(graph.node(id), RelNode::RecursiveSelfRef { .. }) {
            return true;
        }
        open.extend(graph.node(id).children());
    }
    false
}
