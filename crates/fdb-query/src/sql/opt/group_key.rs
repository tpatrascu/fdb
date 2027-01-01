//! `GROUP BY` with a key and more columns of the same table (PL-12). The key alone decides which rows
//! belong together. So the other columns leave the grouping, and a left join over the key fetches
//! them once for each group, instead of carrying them along in each row.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::ir::{
    ColId, JoinEqKey, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode, TableColRef,
};
use crate::sql::opt::rewrite::{live_columns, replace_node_uses};
use crate::sql::opt::stats::{TableStatsProvider, distinct_combinations};
use crate::types::DataType;

/// Fetching pays off if a group has at least this many rows on average.
const ROWS_PER_GROUP: f64 = 4.0;

/// A group column that comes unchanged from a table, by its position in the table.
type ColumnOfTable = (ColId, usize);

/// The columns of a table that its key decides.
struct Decided {
    scan: NodeId,
    key: Vec<ColumnOfTable>,
    others: Vec<ColumnOfTable>,
}

pub(super) fn group_by_keys_only(
    graph: &mut PlanGraph,
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let order = graph.topological_order()?;
    let live = live_columns(graph, &order, &meta.output_schema);
    // They find their columns by position.
    let mut positional = BTreeSet::new();
    for &id in order.iter().rev() {
        match graph.node(id) {
            node @ (RelNode::UnionAll { .. } | RelNode::RecursiveGroup { .. }) => {
                positional.extend(node.children());
            }
            // These return the columns of their input as they are.
            node @ (RelNode::Filter { .. }
            | RelNode::Distinct { .. }
            | RelNode::TopK { .. }
            | RelNode::Negate { .. }
            | RelNode::Boundary { .. })
                if positional.contains(&id) =>
            {
                positional.extend(node.children());
            }
            _ => {}
        }
    }
    // Everything is decided before the graph changes, because `meta` only knows the old one.
    let mut changes = Vec::new();
    for id in order {
        if positional.contains(&id) {
            continue;
        }
        let RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } = graph.node(id)
        else {
            continue;
        };
        let input = *input;
        let mut in_aggregates = BTreeSet::new();
        for (_, aggregate) in aggs {
            aggregate.collect_cols(&mut in_aggregates);
        }
        let live = &live[id.0 as usize];
        let rows = meta.stats[input.0 as usize].est_rows;
        let decided = decided_columns(graph, input, group_by, provider);
        // The others do not make more groups, but the estimate for the aggregate does not know that.
        let (all_others, _): (BTreeSet<ColId>, Vec<_>) =
            (decided.iter().flat_map(|d| &d.others).copied()).unzip();
        let deciding: Vec<ColId> = (group_by.iter().copied())
            .filter(|col| !all_others.contains(col))
            .collect();
        let groups = distinct_combinations(&deciding, rows, &meta.col_stats)
            .unwrap_or(meta.stats[id.0 as usize].est_rows);
        let mut leave = BTreeSet::new();
        let mut fetch = Vec::new();
        for Decided { scan, key, others } in decided {
            let (used, unused): (Vec<_>, Vec<_>) =
                others.into_iter().partition(|(col, _)| live.contains(col));
            leave.extend(unused.into_iter().map(|(col, _)| col));
            // The aggregates carry a column themselves if they use it.
            let is_carried_for_groups = |(col, _): &ColumnOfTable| {
                !in_aggregates.contains(col) && !is_small(graph.cols[col.0 as usize].data_type)
            };
            // Others may still need the column from a node that has more than one reader.
            let has_one_reader = |&(col, _): &ColumnOfTable| {
                nodes_with(graph, input, col).iter().all(|node| {
                    meta.ref_counts.get(node.0 as usize) == Some(&1)
                        && !graph.materialized.contains(node)
                })
            };
            if used.iter().any(is_carried_for_groups)
                && rows >= groups * ROWS_PER_GROUP
                && used.iter().all(has_one_reader)
            {
                leave.extend(used.iter().map(|(col, _)| *col));
                fetch.push((scan, key, used));
            }
        }
        if !leave.is_empty() {
            changes.push((id, leave, fetch));
        }
    }
    if changes.is_empty() {
        return Ok(false);
    }
    for (id, leave, fetch) in changes {
        let RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } = graph.node_mut(id)
        else {
            unreachable!("a change only replaces the readers of an aggregate")
        };
        let input = *input;
        let columns: Vec<ColId> = (group_by.iter().copied())
            .chain(aggs.iter().map(|(col, _)| *col))
            .collect();
        group_by.retain(|col| !leave.contains(col));
        if !fetch.is_empty() {
            let fetched = fetch.iter().flat_map(|(_, _, others)| others);
            let fetched = fetched.map(|(col, _)| *col).collect();
            rename_below(graph, id, input, fetched);
            add_joins(graph, id, &columns, fetch);
        }
    }
    graph.compact()?;
    Ok(true)
}

fn is_small(of: DataType) -> bool {
    !matches!(
        of,
        DataType::VarChar | DataType::VarBytes | DataType::List { .. }
    )
}

/// For each table whose key is among `group_by`, the key and its other columns there.
fn decided_columns(
    graph: &PlanGraph,
    input: NodeId,
    group_by: &[ColId],
    provider: &dyn TableStatsProvider,
) -> Vec<Decided> {
    // Two readers of one shared part have the same scan, but not the same row of it.
    let mut by_scan: BTreeMap<(NodeId, Sides), Vec<ColumnOfTable>> = BTreeMap::new();
    for &col in group_by {
        let mut sides = Vec::new();
        if let Some((scan, position)) = origin(graph, input, col, &mut sides) {
            by_scan
                .entry((scan, sides))
                .or_default()
                .push((col, position));
        }
    }
    let with_key = |((scan, _), columns): ((NodeId, Sides), Vec<ColumnOfTable>)| {
        let RelNode::Scan { table_id, .. } = graph.node(scan) else {
            return None;
        };
        if columns.len() < 2 {
            return None;
        }
        let stats = provider.table_stats(*table_id)?;
        let find = |position: usize| columns.iter().copied().find(|&(_, p)| p == position);
        let is_nullable = |p: usize| stats.col_nullable.get(p).copied().unwrap_or(true);
        // Values that a group holds together must also be one value for the index. Both zeros are one
        // group, but not one entry.
        let is_exact = |&(col, _): &ColumnOfTable| {
            matches!(
                graph.cols[col.0 as usize].data_type,
                DataType::Int32
                    | DataType::Int64
                    | DataType::UInt64
                    | DataType::Bool
                    | DataType::Timestamp
                    | DataType::VarChar
                    | DataType::VarBytes
            )
        };
        let key = stats.indexes.iter().find_map(|index| {
            if !index.unique
                || !(index.is_primary || index.column_indices.iter().all(|&p| !is_nullable(p)))
            {
                return None;
            }
            let key: Vec<_> = (index.column_indices.iter())
                .map(|&p| find(p))
                .collect::<Option<_>>()?;
            (!key.is_empty() && key.iter().all(is_exact)).then_some(key)
        })?;
        let others: Vec<_> = (columns.into_iter())
            .filter(|column| !key.contains(column))
            .collect();
        (!others.is_empty()).then_some(Decided { scan, key, others })
    };
    by_scan.into_iter().filter_map(with_key).collect()
}

/// The side that leads to a scan at each join above it, from the top. `true` is the right one.
type Sides = Vec<bool>;

/// The scan that `col` comes from without a change, and its position in the table. After an outer
/// join, all columns of the scan can be `NULL` together, and then the key decides that too. Columns
/// are only of the same row if `sides` agrees as well.
///
/// Not from a view that hides rows, so that nothing reads its tables a second time.
fn origin(
    graph: &PlanGraph,
    mut at: NodeId,
    mut col: ColId,
    sides: &mut Sides,
) -> Option<(NodeId, usize)> {
    loop {
        match graph.node(at) {
            RelNode::Scan { cols, .. } => {
                let &(column, _) = cols.iter().find(|(_, c)| *c == col)?;
                return match column {
                    TableColRef::User(position) => Some((at, position)),
                    TableColRef::RowId => None,
                };
            }
            RelNode::Project { input, exprs } => {
                match exprs.iter().find(|(c, _)| *c == col)? {
                    (_, MirExpr::Col(inner)) => col = *inner,
                    _ => return None,
                }
                at = *input;
            }
            RelNode::Filter { input, .. }
            | RelNode::Distinct { input }
            | RelNode::TopK { input, .. } => at = *input,
            RelNode::Join {
                left,
                right,
                mark_col,
                ..
            } => {
                if *mark_col == Some(col) || left == right {
                    return None;
                }
                // Only one side has the column.
                let above = sides.len();
                for (is_right, side) in [(false, *left), (true, *right)] {
                    sides.truncate(above);
                    sides.push(is_right);
                    let found = origin(graph, side, col, sides);
                    if found.is_some() {
                        return found;
                    }
                }
                return None;
            }
            _ => return None,
        }
    }
}

/// The nodes from `input` down to the one that defines `col`. [`origin`] has found its scan.
fn nodes_with(graph: &PlanGraph, input: NodeId, col: ColId) -> Vec<NodeId> {
    let mut nodes = vec![input];
    let mut at = input;
    loop {
        at = match graph.node(at) {
            RelNode::Project { input, exprs } => {
                // `x := x` passes a column on, and everything else defines one.
                match exprs.iter().find(|(c, _)| *c == col) {
                    Some((_, MirExpr::Col(inner))) if *inner == col => *input,
                    _ => return nodes,
                }
            }
            RelNode::Filter { input, .. }
            | RelNode::Distinct { input }
            | RelNode::TopK { input, .. } => *input,
            RelNode::Join { left, right, .. } => match origin(graph, *left, col, &mut Vec::new()) {
                Some(_) => *left,
                None => *right,
            },
            _ => return nodes,
        };
        nodes.push(at);
    }
}

/// Give `columns` other names from where they are defined up to the aggregate `id`, because the ones
/// that are fetched above it take over theirs.
fn rename_below(graph: &mut PlanGraph, id: NodeId, input: NodeId, columns: BTreeSet<ColId>) {
    let mut names = BTreeMap::new();
    let mut nodes = BTreeSet::from([id]);
    for col in columns {
        nodes.extend(nodes_with(graph, input, col));
        let info = graph.cols[col.0 as usize].clone();
        let new = graph.mint_col(info.name, info.data_type, info.nullable);
        names.insert(col, new);
    }
    let rename = |col: &mut ColId| {
        if let Some(new) = names.get(col) {
            *col = *new;
        }
    };
    let rename_in = |expr: &mut MirExpr| *expr = expr.remap_cols(&names);
    for node in nodes {
        match graph.node_mut(node) {
            RelNode::Scan {
                cols,
                pushed_filters,
                ..
            } => {
                cols.iter_mut().for_each(|(_, col)| rename(col));
                pushed_filters.iter_mut().for_each(rename_in);
            }
            RelNode::Project { exprs, .. } => {
                for (col, expr) in exprs {
                    rename(col);
                    rename_in(expr);
                }
            }
            RelNode::Filter { predicates, .. } => predicates.iter_mut().for_each(rename_in),
            RelNode::TopK { order_by, .. } => {
                for key in order_by {
                    *key = key.remap_cols(&names);
                }
            }
            RelNode::Join {
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                for key in eq_keys {
                    rename_in(&mut key.left);
                    rename_in(&mut key.right);
                }
                residual.iter_mut().for_each(rename_in);
                if let Some(range) = range_pred {
                    *range = range.remap_cols(&names);
                }
            }
            // The grouping itself no longer has the columns.
            RelNode::Aggregate { aggs, .. } => {
                for (_, aggregate) in aggs {
                    *aggregate = aggregate.remap_cols(&names);
                }
            }
            _ => {}
        }
    }
}

/// Fetch the columns that have left the aggregate `id` from their tables again. The result has those of
/// `columns` that are left, in this order.
fn add_joins(
    graph: &mut PlanGraph,
    id: NodeId,
    columns: &[ColId],
    fetch: Vec<(NodeId, Vec<ColumnOfTable>, Vec<ColumnOfTable>)>,
) {
    let aggregate = graph.add_node(graph.node(id).clone());
    let mut sources: BTreeMap<ColId, ColId> = match graph.node(id) {
        RelNode::Aggregate { group_by, aggs, .. } => (group_by.iter())
            .chain(aggs.iter().map(|(col, _)| col))
            .map(|&col| (col, col))
            .collect(),
        _ => unreachable!("the caller found an aggregate"),
    };
    let mut left = aggregate;
    for (scan, key, others) in fetch {
        let RelNode::Scan {
            table_id,
            table_name,
            schema_version,
            ..
        } = graph.node(scan).clone()
        else {
            unreachable!("`origin` returns scans")
        };
        let mut cols = Vec::new();
        let mut again = |graph: &mut PlanGraph, (col, position): ColumnOfTable| {
            let info = graph.cols[col.0 as usize].clone();
            let new = graph.mint_col(info.name, info.data_type, info.nullable);
            cols.push((TableColRef::User(position), new));
            new
        };
        let eq_keys = (key.into_iter())
            .map(|column| JoinEqKey {
                left: MirExpr::Col(column.0),
                right: MirExpr::Col(again(graph, column)),
                null_safe: false,
            })
            .collect();
        for column in others {
            sources.insert(column.0, again(graph, column));
        }
        let right = graph.add_node(RelNode::Scan {
            table_id,
            table_name,
            schema_version,
            cols,
            row_id_range: None,
            pushed_filters: Vec::new(),
            index_hint: None,
        });
        left = graph.add_node(RelNode::Join {
            left,
            right,
            kind: JoinKind::Left,
            mark_col: None,
            eq_keys,
            residual: Vec::new(),
            range_pred: None,
            method: None,
        });
    }
    let exprs = (columns.iter())
        .filter_map(|col| Some((*col, MirExpr::Col(*sources.get(col)?))))
        .collect();
    let top = graph.add_node(RelNode::Project { input: left, exprs });
    replace_node_uses(graph, id, top);
}
