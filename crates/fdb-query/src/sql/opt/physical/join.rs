//! The method of one join.

use std::collections::BTreeMap;

use crate::sql::binder::JoinKind;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{
    JoinEqKey, JoinMethod, JoinSide, MirExpr, NodeId, PlanGraph, RelNode, TableColRef,
};
use crate::sql::opt::access_path::mir_expr_compatible_with_index_col;
use crate::sql::opt::stats::{ForcedJoin, TableStatsProvider};
use crate::types::{IndexDef, IndexId};

/// `None` if `id` is no join, or if its predicate over a time range decides the method.
pub(super) fn choose(
    graph: &PlanGraph,
    id: NodeId,
    ref_counts: &[u32],
    provider: &dyn TableStatsProvider,
) -> Option<JoinMethod> {
    let RelNode::Join {
        left,
        right,
        kind,
        eq_keys,
        range_pred: None,
        ..
    } = graph.node(id)
    else {
        return None;
    };
    if eq_keys.is_empty() {
        return Some(JoinMethod::NestedLoop);
    }
    let forced = provider.forced_join();
    let allowed = |inner: NodeId| {
        // A shared scan is read once for all of its consumers.
        ref_counts[inner.0 as usize] == 1
            && forced != ForcedJoin::Hash
            && eq_keys.iter().all(|key| !key.null_safe)
    };
    let lookup = |outer: JoinSide, partial: bool| {
        let (inner, keys) = match outer {
            JoinSide::Left => (*right, eq_keys.clone()),
            JoinSide::Right => (*left, flipped(eq_keys)),
        };
        let RelNode::Scan { table_id, .. } = graph.node(inner) else {
            return None;
        };
        let indexes = provider.table_stats(*table_id)?.indexes;
        let (index, key_columns) = lookup_index(graph, inner, &keys, &indexes, partial)?;
        Some(JoinMethod::IndexLookup {
            outer,
            index,
            key_columns,
        })
    };
    let selective = |side: NodeId| is_filtered_or_selective(graph, side);

    // If only the right side has a filter, look up its rows in the left one.
    if *kind == JoinKind::Inner && allowed(*left) {
        let wanted = match forced {
            ForcedJoin::LookUpLeft => true,
            ForcedJoin::LookUpRight => false,
            _ => selective(*right) && !selective(*left),
        };
        if wanted && let Some(method) = lookup(JoinSide::Right, true) {
            return Some(method);
        }
    }
    if matches!(
        kind,
        JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
    ) && allowed(*right)
        && forced != ForcedJoin::LookUpLeft
        && let Some(method) = lookup(
            JoinSide::Left,
            forced == ForcedJoin::LookUpRight || selective(*left),
        )
    {
        return Some(method);
    }
    Some(JoinMethod::Hash)
}

/// The same keys for the join with its sides swapped.
pub(crate) fn flipped(eq_keys: &[JoinEqKey]) -> Vec<JoinEqKey> {
    let flip = |key: &JoinEqKey| JoinEqKey {
        left: key.right.clone(),
        right: key.left.clone(),
        null_safe: key.null_safe,
    };
    eq_keys.iter().map(flip).collect()
}

/// The columns of the table that `scan` reads for which a lookup knows the value: by number, the
/// value, and whether it comes from the other side of the join. Otherwise it is a constant in a
/// filter of the scan. The right sides of `eq_keys` belong to the scan.
pub(crate) fn lookup_values<'a>(
    graph: &'a PlanGraph,
    scan: NodeId,
    eq_keys: &'a [JoinEqKey],
) -> BTreeMap<usize, (&'a MirExpr, bool)> {
    let RelNode::Scan {
        cols,
        pushed_filters,
        ..
    } = graph.node(scan)
    else {
        return BTreeMap::new();
    };
    // The number of the column, if the index can compare it with `value`.
    let column = |expr: &MirExpr, value: &MirExpr| {
        let MirExpr::Col(col) = expr else {
            return None;
        };
        let number = cols.iter().find_map(|&(place, id)| match place {
            TableColRef::User(number) if id == *col => Some(number),
            _ => None,
        })?;
        let data_type = graph.col_info(*col).data_type;
        mir_expr_compatible_with_index_col(value, data_type, &graph.cols).then_some(number)
    };
    let mut values = BTreeMap::new();
    for key in eq_keys {
        if let Some(number) = column(&key.right, &key.left) {
            values.entry(number).or_insert((&key.left, true));
        }
    }
    let is_constant = |expr: &MirExpr| !expr.has_cols() && !expr.has_udf();
    for filter in pushed_filters {
        let MirExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = filter
        else {
            continue;
        };
        for (col, value) in [(left, right), (right, left)] {
            if is_constant(value)
                && let Some(number) = column(col, value)
            {
                values.entry(number).or_insert((value, false));
                break;
            }
        }
    }
    values
}

/// The best index to look up the rows of `scan` for each row of the other side, with the columns of
/// its key that are used. Without `partial`, only a complete unique key counts.
pub(crate) fn lookup_index(
    graph: &PlanGraph,
    scan: NodeId,
    eq_keys: &[JoinEqKey],
    indexes: &[IndexDef],
    partial: bool,
) -> Option<(IndexId, Vec<usize>)> {
    let values = lookup_values(graph, scan, eq_keys);
    let candidates = indexes.iter().filter_map(|index| {
        let columns = index.column_indices.iter().copied();
        let known: Vec<usize> = columns.take_while(|c| values.contains_key(c)).collect();
        let is_complete = index.unique && known.len() == index.column_indices.len();
        if !(is_complete || partial) || !known.iter().any(|c| values[c].1) {
            return None;
        }
        let score = (
            is_complete,
            known.len(),
            index.unique,
            usize::MAX - index.column_indices.len(),
            u32::MAX - index.index_id.0,
        );
        Some((score, index.index_id, known))
    });
    let (_, index, known) = candidates.max_by_key(|candidate| candidate.0)?;
    Some((index, known))
}

/// The single selectivity notion behind the choice of a side in [`choose`].
///
/// "Selective" means "expected to emit substantially fewer rows than a plain scan of
/// its leaves", which is exactly what makes a subplan a good INLJ *outer* side (few
/// index probes) and a poor INLJ *inner* side. Both sides consult this
/// one graph-level predicate, so the flipped branch and the normal branch can no longer
/// disagree. A descriptor-level equivalent cannot do this job: every pipeline breaker
/// (aggregate, distinct, sort) lowers to an op-less `SourceDesc::Spool`, which erases
/// the row-reducing shape that produced it.
///
/// The match is exhaustive on purpose: a new `RelNode` variant must be classified
/// deliberately rather than silently defaulting to "not selective".
fn is_filtered_or_selective(graph: &PlanGraph, id: NodeId) -> bool {
    match graph.node(id) {
        // A filter that follows from the join itself says nothing about which side is the
        // smaller one, because the other side has it as well.
        RelNode::Scan {
            pushed_filters: filters,
            ..
        } if graph.only_derived(filters) => false,
        RelNode::Filter { input, predicates } if graph.only_derived(predicates) => {
            is_filtered_or_selective(graph, *input)
        }
        // Bounded, or already carrying a predicate.
        RelNode::Empty { .. } | RelNode::Values { .. } | RelNode::Filter { .. } => true,
        RelNode::Scan {
            pushed_filters,
            row_id_range,
            index_hint,
            ..
        } => !pushed_filters.is_empty() || row_id_range.is_some() || index_hint.is_some(),
        // `ViewScan` holds only a view name, a registration id and a projection: it
        // carries no predicate of its own, so it is never selective by itself.
        RelNode::ViewScan { .. } => false,
        // Row-count preserving: inherit the input's selectivity.
        RelNode::Project { input, .. }
        | RelNode::Window { input, .. }
        | RelNode::Boundary { input }
        | RelNode::Negate { input } => is_filtered_or_selective(graph, *input),
        // Inherently row-reducing: one output row per group / per distinct key,
        // however unselective the input was.
        RelNode::Aggregate { .. } | RelNode::Distinct { .. } => true,
        RelNode::TopK { input, limit, .. } => {
            limit.is_some() || is_filtered_or_selective(graph, *input)
        }
        // A semi/anti join can only filter its left input. Every other join kind can
        // emit more rows than its left input, so it is not selective on its own.
        RelNode::Join { kind, .. } => match kind {
            JoinKind::Semi | JoinKind::Anti => true,
            JoinKind::Inner
            | JoinKind::Left
            | JoinKind::Full
            | JoinKind::Cross
            | JoinKind::Single
            | JoinKind::Mark { .. }
            | JoinKind::Asof => false,
        },
        // An inner join of three or more inputs can emit more rows than any of them.
        RelNode::MultiwayJoin { .. } => false,
        // Only as selective as its least selective branch.
        RelNode::UnionAll { inputs, .. } => {
            inputs.iter().all(|&i| is_filtered_or_selective(graph, i))
        }
        // Recursive CTEs and amplifying table functions can expand rows, so treat as non-selective.
        RelNode::RecursiveGroup { .. }
        | RelNode::RecursiveOutput { .. }
        | RelNode::RecursiveSelfRef { .. }
        | RelNode::TableFunc { .. } => false,
        // Removed by decorrelation before lowering; `lower_node_uncached` rejects it.
        RelNode::Apply { .. } => false,
    }
}
