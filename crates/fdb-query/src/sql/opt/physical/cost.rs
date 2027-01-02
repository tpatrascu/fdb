//! What a join costs with each method (ST-9).
//!
//! Costs are microseconds of one thread, as in [`AccessCost`]. Only their ratios matter.

use std::fmt;

use crate::exec::DEFAULT_TARGET_BATCH_SIZE;
use crate::sql::ir::{JoinMethod, JoinSide, NodeId, PlanGraph, RelNode};
use crate::sql::opt::access_path::{AccessCost, FETCH_MISS};
use crate::sql::opt::stats::{TableStats, TableStatsProvider, estimate_type_bytes};

/// Starting the pipeline that builds a hash table.
const HASH_STARTUP: f64 = 300.0;
/// Adding a row to a hash table, and looking one up in it.
const HASH_BUILD_ROW: f64 = 0.08;
const HASH_PROBE_ROW: f64 = 0.015;
/// Finding the group of a row and adding the row to it, and sorting a row for a window.
const GROUPED_ROW: f64 = 0.05;
const WINDOW_ROW: f64 = 0.15;
/// Looking up a complete unique key in an index, and the row that it belongs to.
const UNIQUE_LOOKUP: f64 = 1.5;
/// Looking up all rows with other keys, and each match.
const LOOKUP: f64 = 8.0;
const LOOKUP_MATCH: f64 = 2.5;
/// Starting to read an index in order.
pub(super) const INDEX_STARTUP: f64 = 20.0;
/// Reading an entry and its row in that order. The rows are all over the table.
const ORDERED_ENTRY: f64 = 1.5;
/// Reading a row and comparing it with the rows that a `TopK` keeps.
pub(super) const SORTED_ROW: f64 = 0.015;
/// What a lookup may cost at most, as a part of the hash join, if only a sample knows the number of
/// rows to look up. Each row more than expected costs a lookup, but almost nothing in a hash join.
pub(super) const SAMPLED_LOOKUP: f64 = 0.8;
/// A `LIMIT` stops a scan or a hash join between two batches, and the next one is under way already.
const MIN_OUTER_ROWS: f64 = 2.0 * DEFAULT_TARGET_BATCH_SIZE as f64;

/// Estimated rows of the inputs of a join, and its cost with each method that is possible.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JoinCost {
    pub left_rows: f64,
    pub right_rows: f64,
    /// The right side goes into the hash table.
    pub hash: f64,
    /// Read the right side, and look up its rows in an index of the left one.
    pub look_up_left: Option<f64>,
    /// Read the left side, and look up its rows in an index of the right one.
    pub look_up_right: Option<f64>,
}

impl fmt::Display for JoinCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            left_rows,
            right_rows,
            hash,
            ..
        } = self;
        write!(
            f,
            "rows~{left_rows:.0} x {right_rows:.0}, hash_cost={hash:.0}"
        )?;
        for (side, cost) in [("left", self.look_up_left), ("right", self.look_up_right)] {
            if let Some(cost) = cost {
                write!(f, ", look_up_{side}_cost={cost:.0}")?;
            }
        }
        Ok(())
    }
}

/// Rows of one input of a join, and the cost of reading all of them.
#[derive(Debug, Clone, Copy)]
pub(super) struct Input {
    pub(super) rows: f64,
    pub(super) read: f64,
}

/// A hash join. `share` is the part of the left side that is needed.
pub(super) fn hash_join(left: Input, right: Input, share: f64) -> f64 {
    HASH_STARTUP
        + right.read
        + HASH_BUILD_ROW * right.rows
        + share * (left.read + HASH_PROBE_ROW * left.rows)
}

/// Grouping so many rows. A window sorts them.
pub(super) fn group(is_window: bool, rows: f64) -> f64 {
    rows * if is_window { WINDOW_ROW } else { GROUPED_ROW }
}

/// Looking up rows of `outer` in an index, where one lookup costs `probe`. `read` is the part of
/// `outer` that is read, and `looked_up` the part that is looked up.
pub(super) fn index_join(outer: Input, probe: f64, read: f64, looked_up: f64) -> f64 {
    read * outer.read + looked_up * outer.rows * probe
}

/// One lookup in an index of a table. `matches` is `None` for a complete unique key.
pub(super) fn probe(matches: Option<f64>, stats: &TableStats) -> f64 {
    let miss = (1.0 - stats.cached_share) * FETCH_MISS;
    match matches {
        None => UNIQUE_LOOKUP + miss,
        Some(matches) => LOOKUP + matches * (LOOKUP_MATCH + miss),
    }
}

/// The part of the outer side of a join that is needed if `share` of the result is.
pub(super) fn outer_share(share: f64, outer_rows: f64) -> f64 {
    if share >= 1.0 {
        return 1.0;
    }
    share.max(MIN_OUTER_ROWS / outer_rows.max(1.0)).min(1.0)
}

/// The part of the lookups of a join that is needed if `share` of its result is, of `all` rows.
/// Unlike other joins, it does not finish a batch: it stops after the `first` rows that a `LIMIT`
/// needs. That is only known if the `LIMIT` is in the same pipeline.
pub(super) fn looked_up_share(share: f64, first: Option<f64>, outer_rows: f64, all: f64) -> f64 {
    match first {
        Some(first) => share.max(first / all.max(1.0)).min(1.0),
        None => outer_share(share, outer_rows),
    }
}

/// The cost of reading a table with the access path that was chosen for it. Everything else counts
/// as 0, because each method that is possible then has to read it. `None` if it is not known.
pub(super) fn read(
    graph: &PlanGraph,
    node: &RelNode,
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let RelNode::Scan {
        table_id,
        cols,
        row_id_range,
        index_hint,
        ..
    } = node
    else {
        return Some(0.0);
    };
    let cost = match index_hint {
        Some(hint) => hint.cost?,
        None => {
            let bytes = (cols.iter())
                .map(|&(_, col)| estimate_type_bytes(graph.col_info(col).data_type))
                .sum();
            let bounds = row_id_range.as_ref().map_or(0, |range| {
                usize::from(range.lower.is_some()) + usize::from(range.upper.is_some())
            });
            AccessCost::new(0.0, &provider.table_stats(*table_id)?, bytes, bounds)
        }
    };
    Some(match index_hint {
        Some(_) => cost.index.min(cost.scan),
        None => cost.scan,
    })
}

/// Reading an entry of an index, and the row that it belongs to.
pub(super) fn index_entry(stats: &TableStats) -> f64 {
    ORDERED_ENTRY + (1.0 - stats.cached_share) * FETCH_MISS
}

/// The cost of all rows of a plan that consists of scans, filters, projections and joins. `None` if it
/// is not known.
pub(super) fn of_plan(
    graph: &PlanGraph,
    id: NodeId,
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let node = graph.node(id);
    match node {
        RelNode::Scan { .. } => read(graph, node, provider),
        RelNode::Filter { input, .. }
        | RelNode::Project { input, .. }
        | RelNode::Boundary { input } => of_plan(graph, *input, provider),
        RelNode::Join {
            left,
            right,
            method: Some(choice),
            ..
        } => {
            let cost = choice.cost?;
            let own = match choice.method {
                JoinMethod::IndexLookup {
                    outer: JoinSide::Left,
                    ..
                } => cost.look_up_right?,
                JoinMethod::IndexLookup {
                    outer: JoinSide::Right,
                    ..
                } => cost.look_up_left?,
                _ => cost.hash,
            };
            // The cost of a join contains reading its inputs if they are scans.
            let below = |id: NodeId| match graph.node(id) {
                RelNode::Scan { .. } => Some(0.0),
                _ => of_plan(graph, id, provider),
            };
            Some(own + below(*left)? + below(*right)?)
        }
        _ => None,
    }
}
