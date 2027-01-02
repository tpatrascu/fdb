//! The method of one join.

use std::collections::BTreeMap;

use crate::sql::binder::JoinKind;
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::sql::index_keys::{IndexKeys, KeyColumn};
use crate::sql::ir::{
    IndexAccessPath, JoinChoice, JoinEqKey, JoinMethod, JoinSide, MirExpr, NodeId, PlanGraph,
    PlanStats, RelNode, TableColRef,
};
use crate::sql::opt::access_path::mir_expr_compatible_with_index_col;
use crate::sql::opt::physical::Needed;
use crate::sql::opt::physical::cost::{self, Input, JoinCost};
use crate::sql::opt::stats::{ForcedJoin, IndexProbe, TableStats, TableStatsProvider};
use crate::types::{IndexDef, IndexId};

/// Whether a join only decides which rows of its left side pass.
pub(super) fn is_condition(kind: &JoinKind) -> bool {
    matches!(kind, JoinKind::Semi | JoinKind::Anti)
}

/// `None` if `id` is no join, or if its predicate over a time range decides the method. `needed` says
/// how much of the result is needed.
pub(super) fn choose(
    graph: &PlanGraph,
    id: NodeId,
    ref_counts: &[u32],
    stats: &[PlanStats],
    needed: Needed,
    provider: &dyn TableStatsProvider,
) -> Option<JoinChoice> {
    let RelNode::Join {
        left,
        right,
        kind,
        eq_keys,
        residual,
        range_pred: None,
        ..
    } = graph.node(id)
    else {
        return None;
    };
    if eq_keys.is_empty() {
        return Some(JoinChoice {
            method: JoinMethod::NestedLoop,
            cost: None,
        });
    }
    // The sides that an index can look up. A shared scan is read once for all of its consumers.
    let allowed = |inner: NodeId| {
        ref_counts[inner.0 as usize] == 1 && eq_keys.iter().all(|key| !key.null_safe)
    };
    let sides = Sides {
        left: *left,
        right: *right,
        eq_keys,
        has_residual: !residual.is_empty(),
        look_up_left: *kind == JoinKind::Inner && allowed(*left),
        look_up_right: matches!(
            kind,
            JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
        ) && allowed(*right),
    };
    let needed = match is_condition(kind) {
        true => needed.as_guess(),
        false => needed,
    };
    let choice = by_cost(graph, &sides, stats, needed, provider);
    Some(choice.unwrap_or_else(|| JoinChoice {
        method: by_rule(graph, &sides, provider),
        cost: None,
    }))
}

struct Sides<'a> {
    left: NodeId,
    right: NodeId,
    eq_keys: &'a [JoinEqKey],
    has_residual: bool,
    look_up_left: bool,
    look_up_right: bool,
}

/// The cheapest way to look up rows of one side.
struct Lookup {
    /// Of one lookup, with `matches` rows.
    cost: f64,
    matches: f64,
    /// Filters allow only one value of the key, and the index has counted its rows.
    is_one_key: bool,
    method: JoinMethod,
}

/// The cheapest method. `None` if a cost is not known, because a table has no statistics.
fn by_cost(
    graph: &PlanGraph,
    sides: &Sides<'_>,
    stats: &[PlanStats],
    needed: Needed,
    provider: &dyn TableStatsProvider,
) -> Option<JoinChoice> {
    let left = input(graph, sides.left, stats, provider)?;
    let right = input(graph, sides.right, stats, provider)?;
    // `None` inside if no index can do it.
    let look_up = |possible: bool, inner: NodeId, outer: JoinSide, keys: &[JoinEqKey]| {
        if !possible {
            return Some(None);
        }
        look_up_from(graph, inner, outer, keys, provider)
    };
    let left_index = look_up(
        sides.look_up_left,
        sides.left,
        JoinSide::Right,
        &flipped(sides.eq_keys),
    )?;
    let right_index = look_up(
        sides.look_up_right,
        sides.right,
        JoinSide::Left,
        sides.eq_keys,
    )?;
    // All rows have the same key, so each row matches all others. The estimate of the join does not
    // count filters that were copied from one side to the other, and can be much too low.
    let indexes = [&left_index, &right_index];
    let has_one_key = !sides.has_residual
        && (indexes.iter()).any(|index| index.as_ref().is_some_and(|index| index.is_one_key));
    let needed = match needed.first {
        Some(first) if has_one_key => Needed {
            share: (needed.share).min(first / (left.rows * right.rows).max(1.0)),
            ..needed
        },
        _ => needed,
    };
    // If the needed share is a guess, all rows are as likely. The mean then finds the method that loses less
    // in the worse case, relative to the other one.
    let mean = |part: f64, all: f64| match needed.is_guess {
        true => (part * all).sqrt(),
        false => part,
    };
    let hash_join = |share: f64| cost::hash_join(left, right, share);
    let index_join = |outer: Input, index: &Lookup| {
        let all = outer.rows * index.matches.max(1.0);
        let read = cost::outer_share(needed.share, outer.rows);
        let looked_up = cost::looked_up_share(needed.share, needed.first, outer.rows, all);
        let cost = |read, looked_up| cost::index_join(outer, index.cost, read, looked_up);
        mean(cost(read, looked_up), cost(1.0, 1.0))
    };
    let cost = JoinCost {
        left_rows: left.rows,
        right_rows: right.rows,
        hash: mean(
            hash_join(cost::outer_share(needed.share, left.rows)),
            hash_join(1.0),
        ),
        look_up_left: (left_index.as_ref()).map(|index| index_join(right, index)),
        look_up_right: (right_index.as_ref()).map(|index| index_join(left, index)),
    };
    let compared = |outer: NodeId, rows: f64, cost: Option<f64>| {
        let most = match is_sampled(graph, outer, rows) {
            true => cost::SAMPLED_LOOKUP,
            false => 1.0,
        };
        cost.map_or(f64::INFINITY, |cost| cost / most)
    };
    let left_cost = compared(sides.right, right.rows, cost.look_up_left);
    let right_cost = compared(sides.left, left.rows, cost.look_up_right);
    let wanted = match provider.forced_join() {
        ForcedJoin::No if right_cost.min(left_cost) > cost.hash => ForcedJoin::Hash,
        ForcedJoin::No if left_cost < right_cost => ForcedJoin::LookUpLeft,
        ForcedJoin::No => ForcedJoin::LookUpRight,
        forced => forced,
    };
    let method = match (wanted, left_index, right_index) {
        (ForcedJoin::LookUpLeft, Some(index), _) => index.method,
        (ForcedJoin::LookUpRight, _, Some(index)) => index.method,
        _ => JoinMethod::Hash,
    };
    Some(JoinChoice {
        method,
        cost: Some(cost),
    })
}

/// Whether only a sample knows that a side has just so many rows, because no index finds so few.
fn is_sampled(graph: &PlanGraph, side: NodeId, rows: f64) -> bool {
    let RelNode::Scan {
        pushed_filters,
        index_hint,
        ..
    } = graph.node(side)
    else {
        return false;
    };
    let found = index_hint.as_ref().and_then(|hint| hint.cost);
    !pushed_filters.is_empty() && found.is_none_or(|cost| rows < cost.matches.max(1.0))
}

/// The rows of one side of a join, and what reading them costs. `None` if that is not known.
pub(super) fn input(
    graph: &PlanGraph,
    side: NodeId,
    stats: &[PlanStats],
    provider: &dyn TableStatsProvider,
) -> Option<Input> {
    let rows = stats[side.0 as usize].est_rows;
    // The index of a scan knows how many rows there are at most.
    let found = match graph.node(side) {
        RelNode::Scan {
            index_hint: Some(hint),
            ..
        } => hint.cost.map(|cost| cost.matches.max(1.0)),
        _ => None,
    };
    Some(Input {
        rows: found.map_or(rows, |found| found.min(rows)),
        read: cost::read(graph, graph.node(side), provider)?,
    })
}

/// The cheapest way to look up the rows of `inner` for each row of the left side, and what one lookup
/// costs. `None` inside if no index can do it, and outside if the cost is not known.
pub(super) fn look_up(
    graph: &PlanGraph,
    inner: NodeId,
    keys: &[JoinEqKey],
    provider: &dyn TableStatsProvider,
) -> Option<Option<(f64, JoinMethod)>> {
    let found = look_up_from(graph, inner, JoinSide::Left, keys, provider)?;
    Some(found.map(|index| (index.cost, index.method)))
}

/// The right sides of `keys` belong to `inner`.
fn look_up_from(
    graph: &PlanGraph,
    inner: NodeId,
    outer: JoinSide,
    keys: &[JoinEqKey],
    provider: &dyn TableStatsProvider,
) -> Option<Option<Lookup>> {
    let RelNode::Scan {
        table_id,
        index_hint,
        ..
    } = graph.node(inner)
    else {
        return Some(None);
    };
    let table = provider.table_stats(*table_id)?;
    let mut best: Option<(f64, Option<f64>, bool, Candidate<'_>)> = None;
    for candidate in lookup_candidates(graph, inner, keys, &table.indexes) {
        let known = known_key_matches(&candidate, index_hint.as_deref());
        let matches = match known {
            _ if candidate.is_complete => None,
            Some(matches) => Some(matches),
            None => Some(unknown_key_matches(&candidate, &table, provider)?),
        };
        let is_one_key = known.is_some() && candidate.key_columns.len() == keys.len();
        let probe = cost::probe(matches, &table);
        let is_better = |(cost, _, _, other): &(f64, _, bool, Candidate<'_>)| {
            probe < *cost || (probe == *cost && candidate.score() > other.score())
        };
        if best.as_ref().is_none_or(is_better) {
            best = Some((probe, matches, is_one_key, candidate));
        }
    }
    Some(best.map(|(cost, matches, is_one_key, candidate)| Lookup {
        cost,
        matches: matches.unwrap_or(1.0),
        is_one_key,
        method: candidate.method(outer),
    }))
}

/// Entries of an index for one key, if filters of the scan have the values of all its columns. Then
/// the other side can only have these values as well.
fn known_key_matches(candidate: &Candidate<'_>, hint: Option<&IndexAccessPath>) -> Option<f64> {
    let hint = hint.filter(|hint| {
        hint.index_id == candidate.index.index_id
            && hint.keys.columns.len() == candidate.key_columns.len()
            && hint.keys.is_one_value()
            && hint.also.is_empty()
    })?;
    hint.cost.map(|cost| cost.matches.max(1.0))
}

/// Entries of an index for one key whose values are only known when the statement runs.
fn unknown_key_matches(
    candidate: &Candidate<'_>,
    table: &TableStats,
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let columns = candidate.index.column_indices.iter();
    let key_col_types: Option<Vec<_>> = columns.map(|&c| table.col_types.get(c).copied()).collect();
    let values = (0..candidate.key_columns.len())
        .map(|index| KeyColumn::Is(BoundExpr::Param { index }))
        .collect();
    let probe = IndexProbe {
        keys: &IndexKeys::new(key_col_types?, values),
        is_lookup: true,
    };
    let matches = provider.index_matches(candidate.index, &probe);
    matches.filter(|matches| matches.is_finite())
}

/// Without statistics: look up the other side of one with a filter, or a complete unique key.
fn by_rule(graph: &PlanGraph, sides: &Sides<'_>, provider: &dyn TableStatsProvider) -> JoinMethod {
    let forced = provider.forced_join();
    let look_up = |outer: JoinSide, partial: bool| {
        let (inner, keys) = match outer {
            JoinSide::Left => (sides.right, sides.eq_keys.to_vec()),
            JoinSide::Right => (sides.left, flipped(sides.eq_keys)),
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
    let left_wanted = match forced {
        ForcedJoin::No => selective(sides.right) && !selective(sides.left),
        forced => forced == ForcedJoin::LookUpLeft,
    };
    let right_wanted = matches!(forced, ForcedJoin::No | ForcedJoin::LookUpRight);
    let partial = forced == ForcedJoin::LookUpRight || selective(sides.left);
    (left_wanted && sides.look_up_left)
        .then(|| look_up(JoinSide::Right, true))
        .flatten()
        .or_else(|| {
            (right_wanted && sides.look_up_right)
                .then(|| look_up(JoinSide::Left, partial))
                .flatten()
        })
        .unwrap_or(JoinMethod::Hash)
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

/// An index that can look up the rows of a scan.
struct Candidate<'a> {
    index: &'a IndexDef,
    /// The first columns of the index that have a known value.
    key_columns: Vec<usize>,
    /// Whether these are the whole key of a unique index.
    is_complete: bool,
}

impl Candidate<'_> {
    /// Which index is better, as far as this is known without statistics.
    fn score(&self) -> (bool, usize, bool, usize, u32) {
        (
            self.is_complete,
            self.key_columns.len(),
            self.index.unique,
            usize::MAX - self.index.column_indices.len(),
            u32::MAX - self.index.index_id.0,
        )
    }

    fn method(self, outer: JoinSide) -> JoinMethod {
        JoinMethod::IndexLookup {
            outer,
            index: self.index.index_id,
            key_columns: self.key_columns,
        }
    }
}

/// All indexes that can look up the rows of `scan` for each row of the other side.
fn lookup_candidates<'a>(
    graph: &PlanGraph,
    scan: NodeId,
    eq_keys: &[JoinEqKey],
    indexes: &'a [IndexDef],
) -> Vec<Candidate<'a>> {
    let values = lookup_values(graph, scan, eq_keys);
    let candidates = indexes.iter().filter_map(|index| {
        let columns = index.column_indices.iter().copied();
        let key_columns: Vec<usize> = columns.take_while(|c| values.contains_key(c)).collect();
        (key_columns.iter().any(|c| values[c].1)).then_some(Candidate {
            index,
            is_complete: index.unique && key_columns.len() == index.column_indices.len(),
            key_columns,
        })
    });
    candidates.collect()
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
    let mut candidates = lookup_candidates(graph, scan, eq_keys, indexes);
    candidates.retain(|candidate| candidate.is_complete || partial);
    let best = candidates.into_iter().max_by_key(Candidate::score)?;
    Some((best.index.index_id, best.key_columns))
}

/// The single selectivity notion behind the choice of a side in [`by_rule`].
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
