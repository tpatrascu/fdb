//! Phase 3e: pass `ORDER BY … LIMIT` down (PL-9).
//!
//! The first `limit + offset` rows of a left join need no other rows of its left side than the first
//! `limit + offset` ones, because each of them returns at least one row. The first rows of
//! `UNION ALL` need as many of each branch. The `TopK` above stays: joins do not keep the order, and
//! it still has the `OFFSET`.
//!
//! Only for queries. Views keep the circuits that they have.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BinaryOp, ScalarFunc};
use crate::sql::ir::{ColId, MirExpr, NodeId, OrderKey, PlanGraph, RelNode};
use crate::sql::opt::rewrite::is_infallible_value;
use crate::sql::opt::stats::{TableStatsProvider, compute_meta};
use crate::types::{DataType, Value};

pub fn pass_limits_down(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<bool> {
    let is_topk = |node: &RelNode| matches!(node, RelNode::TopK { .. });
    let mut open: Vec<NodeId> = (graph.nodes.iter().enumerate())
        .filter(|(_, node)| is_topk(node))
        .map(|(id, _)| NodeId(id as u32))
        .collect();
    if open.is_empty() {
        return Ok(false);
    }
    let mut schemas = graph.compute_output_schemas()?;
    let mut refs = graph.compute_ref_counts();
    let mut changed = false;
    while let Some(id) = open.pop() {
        let Some((above, count, inputs)) = inputs_that_need_fewer_rows(graph, id, &schemas, &refs)
        else {
            continue;
        };
        if let MirExpr::Literal(Value::Int64(count)) = count
            && !is_worth_it(graph, provider, count, &inputs)?
        {
            continue;
        }
        for (position, input, order_by) in inputs {
            let first = graph.add_node(RelNode::TopK {
                input,
                order_by,
                limit: Some(count.clone()),
                offset: None,
            });
            match graph.node_mut(above) {
                RelNode::Join { left, .. } => *left = first,
                RelNode::UnionAll { inputs, .. } => inputs[position] = first,
                _ => unreachable!("only joins and unions are returned"),
            }
            schemas.push(schemas[input.0 as usize].clone());
            refs.push(1);
            open.push(first);
            changed = true;
        }
    }
    Ok(changed)
}

/// `false` if there are hardly more rows than the limit, so that they would only be sorted twice.
fn is_worth_it(
    graph: &PlanGraph,
    provider: &dyn TableStatsProvider,
    count: i64,
    inputs: &[(usize, NodeId, Vec<OrderKey>)],
) -> Result<bool> {
    /// Sorting so few rows again costs next to nothing.
    const FEW: i64 = 1000;
    if count <= FEW {
        return Ok(true);
    }
    let stats = compute_meta(graph, provider)?.stats;
    let rows = |input: &NodeId| stats[input.0 as usize].est_rows;
    Ok(inputs
        .iter()
        .any(|(_, input, _)| rows(input) > 2.0 * count as f64))
}

/// An input by its position in the node that reads it, and the order in which its first rows are
/// needed.
type NeededInput = (usize, NodeId, Vec<OrderKey>);

/// The join or union below the `TopK` `id`, how many rows it needs of its inputs, and which of them.
fn inputs_that_need_fewer_rows(
    graph: &PlanGraph,
    id: NodeId,
    schemas: &[Vec<ColId>],
    refs: &[u32],
) -> Option<(NodeId, MirExpr, Vec<NeededInput>)> {
    let RelNode::TopK {
        input,
        order_by,
        limit: Some(limit),
        offset,
    } = graph.node(id)
    else {
        return None;
    };
    // Without an order, the source already stops after enough rows.
    if order_by.is_empty() {
        return None;
    }
    let count = rows_needed(limit, offset.as_ref(), graph)?;
    let mut keys = order_by.clone();
    let mut at = *input;
    loop {
        // Others may need more rows of it.
        if refs[at.0 as usize] != 1 || graph.materialized.contains(&at) {
            return None;
        }
        let is_simple = |key: &OrderKey| !key.expr.is_non_deterministic() && !key.expr.has_udf();
        if !keys.iter().all(is_simple) {
            return None;
        }
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                let exprs: BTreeMap<ColId, MirExpr> = exprs.iter().cloned().collect();
                for key in &mut keys {
                    key.expr = key.expr.substitute(&exprs);
                }
                at = *input;
            }
            // All rows of the left side come out of it, as there is no filter on the way. Still, no
            // expression from outside that can fail moves in.
            RelNode::Boundary { input } => {
                let cannot_fail = |key: &OrderKey| is_infallible_value(&key.expr, &graph.cols);
                if !keys.iter().all(cannot_fail) {
                    return None;
                }
                at = *input;
            }
            RelNode::Join {
                left,
                right,
                kind: JoinKind::Left | JoinKind::Single | JoinKind::Mark { .. },
                ..
            } => {
                let mut used = BTreeSet::new();
                keys.iter().for_each(|key| key.collect_cols(&mut used));
                let left_cols = &schemas[left.0 as usize];
                let fits = left != right
                    && !used.is_empty()
                    && used.iter().all(|col| left_cols.contains(col))
                    && has_only_rows(graph, *left);
                return fits.then(|| (at, count, vec![(0, *left, keys)]));
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                if !inputs.iter().all(|&input| has_only_rows(graph, input)) {
                    return None;
                }
                let of_input = |(position, &input): (usize, &NodeId)| {
                    let columns = output_cols.iter().copied();
                    let map = columns
                        .zip(schemas[input.0 as usize].iter().copied())
                        .collect();
                    let keys = keys.iter().map(|key| key.remap_cols(&map)).collect();
                    (position, input, keys)
                };
                return Some((at, count, inputs.iter().enumerate().map(of_input).collect()));
            }
            _ => return None,
        }
    }
}

/// `limit + offset`. `None` if that is not known to be a number of rows.
///
/// The plan evaluates it before it checks both values, so it must not fail for values that are too
/// large, negative or `NULL`. Then the `TopK` above reports the error.
pub(super) fn rows_needed(
    limit: &MirExpr,
    offset: Option<&MirExpr>,
    graph: &PlanGraph,
) -> Option<MirExpr> {
    // Nobody has to say the type of `$1`. The limit converts it like `CAST` does.
    let is_untyped = |expr: &MirExpr| {
        matches!(
            expr,
            MirExpr::Param {
                data_type: None,
                ..
            }
        )
    };
    let is_count = |expr: &MirExpr| {
        !expr.has_cols()
            && !expr.is_non_deterministic()
            && !expr.has_udf()
            && (is_untyped(expr) || expr.inferred_type(&graph.cols) == Some(DataType::Int64))
    };
    if !is_count(limit) || !offset.is_none_or(is_count) {
        return None;
    }
    let number = |expr: &MirExpr| match expr {
        MirExpr::Literal(Value::Int64(n)) => Some(*n),
        _ => None,
    };
    let Some(offset) = offset else {
        return number(limit).is_none_or(|n| n >= 0).then(|| limit.clone());
    };
    if let (Some(limit), Some(offset)) = (number(limit), number(offset)) {
        return (limit >= 0 && offset >= 0)
            .then(|| MirExpr::Literal(Value::Int64(limit.saturating_add(offset))));
    }
    let bounded = |expr: &MirExpr| {
        let function = |func, bound, arg| MirExpr::ScalarFunc {
            func,
            args: vec![MirExpr::Literal(Value::Int64(bound)), arg],
        };
        let number = match is_untyped(expr) {
            true => MirExpr::Cast {
                expr: Box::new(expr.clone()),
                target: DataType::Int64,
            },
            false => expr.clone(),
        };
        let at_least_0 = function(ScalarFunc::Greatest, 0, number);
        Box::new(function(ScalarFunc::Least, 1 << 61, at_least_0))
    };
    Some(MirExpr::Binary {
        left: bounded(limit),
        op: BinaryOp::Add,
        right: bounded(offset),
    })
}

/// Whether `id` returns rows and none that are subtracted, as the parts of `EXCEPT` do.
fn has_only_rows(graph: &PlanGraph, id: NodeId) -> bool {
    match graph.node(id) {
        RelNode::Negate { .. } => false,
        // These pass on what they get.
        RelNode::Project { input, .. }
        | RelNode::Filter { input, .. }
        | RelNode::Boundary { input } => has_only_rows(graph, *input),
        RelNode::UnionAll { inputs, .. } => inputs.iter().all(|&input| has_only_rows(graph, input)),
        RelNode::Join { left, right, .. } => {
            has_only_rows(graph, *left) && has_only_rows(graph, *right)
        }
        _ => true,
    }
}
