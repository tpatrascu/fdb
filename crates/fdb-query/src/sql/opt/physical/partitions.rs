//! Phase 4e: a window that only has to keep the first rows of each partition (PL-14).
//!
//! `ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) AS r … WHERE r <= 3` reads three rows of each
//! partition. `DISTINCT ON` and a correlated subquery with a `LIMIT` have this form as well.

use crate::error::Result;
use crate::exec::pipeline::window::MOST_ROWS;
use crate::sql::binder::WindowFuncKind;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{ColId, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::stats::{TableStatsProvider, compute_meta, distinct_combinations};
use crate::types::Value;

/// Without a reduction to this share of the rows, finding the first ones is not worth it.
const MOST_SHARE: f64 = 0.7;

pub fn keep_first_rows(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<bool> {
    let is_window = |node: &RelNode| matches!(node, RelNode::Window { .. });
    if !graph.nodes.iter().any(is_window) {
        return Ok(false);
    }
    let refs = graph.compute_ref_counts();
    let mut found = Vec::new();
    for id in graph.topological_order()? {
        let RelNode::Filter { input, predicates } = graph.node(id) else {
            continue;
        };
        for predicate in predicates {
            if let Some((col, most)) = upper_bound(predicate)
                && let Some(window) = window_with_number(graph, *input, col, &refs)
            {
                found.push((window, most));
                break;
            }
        }
    }
    if found.is_empty() {
        return Ok(false);
    }
    let meta = compute_meta(graph, provider)?;
    let mut has_changed = false;
    for (id, limit) in found {
        let RelNode::Window {
            input,
            partition_by,
            most,
            ..
        } = graph.node_mut(id)
        else {
            unreachable!("`window_with_number` returns windows")
        };
        let rows = meta.stats[input.0 as usize].est_rows;
        let of_each = match limit {
            MirExpr::Literal(Value::Int64(limit)) => limit.max(1) as f64,
            MirExpr::Literal(Value::Int32(limit)) => limit.max(1) as f64,
            _ => 1.0,
        };
        let columns: Option<Vec<ColId>> = (partition_by.iter())
            .map(|expr| match expr {
                MirExpr::Col(col) => Some(*col),
                _ => None,
            })
            .collect();
        let partitions = match columns {
            Some(columns) if columns.is_empty() => Some(1.0),
            Some(columns) => distinct_combinations(&columns, rows, &meta.col_stats),
            None => None,
        };
        if of_each <= MOST_ROWS as f64
            && partitions.is_none_or(|count| count * of_each <= rows * MOST_SHARE)
        {
            *most = Some(limit);
            has_changed = true;
        }
    }
    Ok(has_changed)
}

/// A column and a value that it is not larger than, if `predicate` says that.
fn upper_bound(predicate: &MirExpr) -> Option<(ColId, MirExpr)> {
    let is_constant =
        |expr: &MirExpr| !expr.has_cols() && !expr.has_udf() && !expr.is_non_deterministic();
    let (col, bound, is_below) = match predicate {
        MirExpr::Binary { left, op, right } => match (left.as_ref(), op, right.as_ref()) {
            (MirExpr::Col(col), BinaryOp::Eq | BinaryOp::Le, bound)
            | (bound, BinaryOp::Eq | BinaryOp::Ge, MirExpr::Col(col)) => (*col, bound, false),
            (MirExpr::Col(col), BinaryOp::Lt, bound) | (bound, BinaryOp::Gt, MirExpr::Col(col)) => {
                (*col, bound, true)
            }
            _ => return None,
        },
        MirExpr::Between {
            expr,
            high,
            negated: false,
            ..
        } => match expr.as_ref() {
            MirExpr::Col(col) => (*col, high.as_ref(), false),
            _ => return None,
        },
        _ => return None,
    };
    let bound = match bound {
        MirExpr::Literal(Value::Int64(bound)) if is_below => {
            MirExpr::Literal(Value::Int64(bound.saturating_sub(1)))
        }
        bound => bound.clone(),
    };
    is_constant(&bound).then_some((col, bound))
}

/// The window below `at` that numbers its rows with `col`. `None` if somebody needs its other rows.
fn window_with_number(
    graph: &PlanGraph,
    mut at: NodeId,
    mut col: ColId,
    refs: &[u32],
) -> Option<NodeId> {
    loop {
        if refs[at.0 as usize] != 1 || graph.materialized.contains(&at) {
            return None;
        }
        match graph.node(at) {
            RelNode::Filter { input, .. } => at = *input,
            RelNode::Project { input, exprs } => {
                let (_, MirExpr::Col(below)) = exprs.iter().find(|(id, _)| *id == col)? else {
                    return None;
                };
                (at, col) = (*input, *below);
            }
            RelNode::Window { funcs, .. } => {
                let is_number = |(id, function): &(ColId, crate::sql::ir::MirWindowExpr)| {
                    *id == col && function.func == WindowFuncKind::RowNumber
                };
                // All of them only depend on the rows before. So they stay the same.
                let only_ranks = funcs.iter().all(|(_, function)| {
                    matches!(
                        function.func,
                        WindowFuncKind::RowNumber
                            | WindowFuncKind::Rank
                            | WindowFuncKind::DenseRank
                    )
                });
                return (only_ranks && funcs.iter().any(is_number)).then_some(at);
            }
            _ => return None,
        }
    }
}
