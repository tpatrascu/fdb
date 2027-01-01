//! `LEFT JOIN`, `EXISTS` and `NOT EXISTS` between inner joins (PL-11).
//!
//! `(a LEFT JOIN r) JOIN b` has the same rows as `(a JOIN b) LEFT JOIN r` if the inner join does not use
//! the columns of `r`. The same holds for `EXISTS` and `NOT EXISTS`, which have no such columns.

use std::collections::BTreeSet;

use super::{Hypergraph, IndexedPred, JoinPred};
use crate::sql::binder::JoinKind;
use crate::sql::ir::{ColId, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::rewrite::{is_infallible_pred, is_infallible_value};

pub(super) use crate::sql::opt::stats::estimate_condition_rows as condition_rows;

/// The masks of the search have room for one more.
const MOST_LEAVES: usize = 60;

/// A leaf that is the right side of a join that is no inner join.
#[derive(Debug, Clone)]
pub(in crate::sql::opt) struct RightSide {
    /// `Left`, `Semi` or `Anti`.
    pub(super) kind: JoinKind,
    /// The leaves that its condition uses, as a mask. They are all on the left side.
    pub(super) needs: u64,
}

impl RightSide {
    /// Join both sides, which come with their columns. Returns the join and its columns.
    pub(super) fn join<'a>(
        &self,
        graph: &mut PlanGraph,
        (left, mut cols): (NodeId, BTreeSet<ColId>),
        (right, right_cols): (NodeId, BTreeSet<ColId>),
        conditions: impl Iterator<Item = &'a IndexedPred>,
    ) -> (NodeId, BTreeSet<ColId>) {
        let mut eq_keys = Vec::new();
        let mut residual = Vec::new();
        for condition in conditions {
            match &condition.pred {
                JoinPred::Eq(key) => eq_keys.push(key.clone()),
                JoinPred::Residual(predicate) => residual.push(predicate.clone()),
            }
        }
        let join = graph.add_node(RelNode::Join {
            left,
            right,
            kind: self.kind,
            mark_col: None,
            eq_keys,
            residual,
            range_pred: None,
            method: None,
        });
        if self.kind == JoinKind::Left {
            cols.extend(right_cols);
        }
        (join, cols)
    }
}

impl Hypergraph<'_> {
    /// If `mask` is one leaf, and the right side of a join that is no inner join.
    pub(super) fn right_side(&self, mask: u64) -> Option<&RightSide> {
        if mask.count_ones() != 1 {
            return None;
        }
        self.right_sides
            .get(mask.trailing_zeros() as usize)?
            .as_ref()
    }
}

/// Joins of several kinds that can change their order.
pub(super) struct JoinTree {
    pub(super) leaves: Vec<NodeId>,
    /// Each with its leaf if it belongs to one of `right_sides`.
    pub(super) preds: Vec<(JoinPred, Option<usize>)>,
    pub(super) joins: Vec<NodeId>,
    pub(super) right_sides: Vec<Option<RightSide>>,
}

/// The joins below and at `root`. `None` if they are only inner joins, or if fewer than three tables take
/// part.
pub(super) fn collect(graph: &PlanGraph, meta: &PlanMeta, root: NodeId) -> Option<JoinTree> {
    let mut tree = JoinTree {
        leaves: Vec::new(),
        preds: Vec::new(),
        joins: Vec::new(),
        right_sides: Vec::new(),
    };
    // Columns in the conditions of inner joins. Those above a join are seen before it.
    let mut used = BTreeSet::new();
    // The flag says whether it is a right side with conditions.
    let mut open = vec![(root, None)];
    while let Some((id, right_side)) = open.pop() {
        let mut add_leaf = |right_side: Option<(JoinKind, Vec<JoinPred>)>| {
            let leaf = tree.leaves.len();
            tree.leaves.push(id);
            let side = right_side.map(|(kind, preds)| {
                let preds = preds.into_iter().map(|pred| (pred, Some(leaf)));
                tree.preds.extend(preds);
                RightSide { kind, needs: 0 }
            });
            tree.right_sides.push(side);
        };
        // Another reader needs the rows of a shared node.
        let is_shared =
            |id: NodeId| id != root && meta.ref_counts.get(id.0 as usize).is_some_and(|&n| n > 1);
        // Projections that only leave out columns are no barrier.
        let mut at = id;
        while let RelNode::Project { input, exprs } = graph.node(at)
            && !is_shared(at)
            && (exprs.iter()).all(|(col, expr)| matches!(expr, MirExpr::Col(below) if below == col))
        {
            at = *input;
        }
        let join = match graph.node(at) {
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                residual,
                range_pred: None,
                ..
            } if right_side.is_none() && !is_shared(at) => (left, right, kind, eq_keys, residual),
            _ => {
                add_leaf(right_side);
                continue;
            }
        };
        let (&left, &right, kind, eq_keys, residual) = join;
        let preds = (eq_keys.iter().cloned().map(JoinPred::Eq))
            .chain(residual.iter().cloned().map(JoinPred::Residual));
        // Another order evaluates a condition on other rows, also on those that this one never sees.
        let is_safe = eq_keys.iter().all(|key| {
            let is_safe =
                |expr| is_infallible_value(expr, &graph.cols) && !expr.is_non_deterministic();
            is_safe(&key.left) && is_safe(&key.right)
        }) && (residual.iter())
            .all(|p| is_infallible_pred(p, &graph.cols) && !p.is_non_deterministic());
        match kind {
            JoinKind::Inner | JoinKind::Cross => {
                if !is_safe {
                    return None;
                }
                for key in eq_keys {
                    key.left.collect_cols(&mut used);
                    key.right.collect_cols(&mut used);
                }
                residual.iter().for_each(|p| p.collect_cols(&mut used));
                tree.preds.extend(preds.map(|pred| (pred, None)));
                tree.joins.push(at);
                open.extend([(right, None), (left, None)]);
            }
            JoinKind::Left | JoinKind::Semi | JoinKind::Anti
                if is_safe
                    && left != right
                    && uses_left(meta, left, eq_keys.iter().map(|key| &key.left), residual)
                    && !(*kind == JoinKind::Left
                        && (meta.output_schema[right.0 as usize].iter())
                            .any(|col| used.contains(col))) =>
            {
                tree.joins.push(at);
                open.extend([(right, Some((*kind, preds.collect()))), (left, None)]);
            }
            _ => add_leaf(None),
        }
    }
    let count = tree.leaves.len();
    let of_inner = tree
        .right_sides
        .iter()
        .filter(|side| side.is_none())
        .count();
    let is_useful = of_inner < count && (3..=MOST_LEAVES).contains(&count);
    (is_useful && !is_cyclic(&tree, of_inner, meta)).then_some(tree)
}

/// `new` with the columns of `old` only. It can have more if there were projections between the joins, and
/// a `Distinct` above would compare them too.
pub(super) fn with_columns_of(
    graph: &mut PlanGraph,
    meta: &PlanMeta,
    old: NodeId,
    new: NodeId,
    leaf_cols: &[BTreeSet<ColId>],
    right_sides: &[Option<RightSide>],
) -> NodeId {
    let columns = &meta.output_schema[old.0 as usize];
    let returns = |leaf: usize| match right_sides.get(leaf) {
        Some(Some(side)) => side.kind == JoinKind::Left,
        _ => true,
    };
    let count: usize = (leaf_cols.iter().enumerate())
        .filter(|(leaf, _)| returns(*leaf))
        .map(|(_, cols)| cols.len())
        .sum();
    if count == columns.len() {
        return new;
    }
    let exprs = columns
        .iter()
        .map(|&col| (col, MirExpr::Col(col)))
        .collect();
    graph.add_node(RelNode::Project { input: new, exprs })
}

/// Whether the condition names a column of the left side. Otherwise nothing connects it with a table.
fn uses_left<'a>(
    meta: &PlanMeta,
    left: NodeId,
    keys: impl Iterator<Item = &'a MirExpr>,
    residual: &'a [MirExpr],
) -> bool {
    let mut used = BTreeSet::new();
    keys.chain(residual)
        .for_each(|expr| expr.collect_cols(&mut used));
    (meta.output_schema[left.0 as usize].iter()).any(|col| used.contains(col))
}

/// Whether the inner joins have a cycle. Such joins stay together, because one operator may be able to
/// execute all of them (ENG-8).
fn is_cyclic(tree: &JoinTree, of_inner: usize, meta: &PlanMeta) -> bool {
    let mut pairs = BTreeSet::new();
    for (pred, of) in &tree.preds {
        let JoinPred::Eq(key) = pred else {
            continue;
        };
        if of.is_some() {
            continue;
        }
        let leaf = |expr: &MirExpr| {
            let MirExpr::Col(col) = expr else {
                return None;
            };
            (tree.leaves.iter()).position(|l| meta.output_schema[l.0 as usize].contains(col))
        };
        if let (Some(a), Some(b)) = (leaf(&key.left), leaf(&key.right)) {
            pairs.insert((a.min(b), a.max(b)));
        }
    }
    of_inner >= 3 && pairs.len() >= of_inner
}

/// The right sides, each with the leaves that it needs. `preds` are the conditions of all joins.
pub(super) fn with_needed_leaves(
    mut right_sides: Vec<Option<RightSide>>,
    preds: &[IndexedPred],
) -> Vec<Option<RightSide>> {
    for pred in preds {
        if let Some(leaf) = pred.of
            && let Some(side) = &mut right_sides[leaf]
        {
            side.needs |= pred.mask & !(1 << leaf);
        }
    }
    right_sides
}
