//! `EXISTS` and `IN (SELECT …)` that start from the inside (PL-11).
//!
//! `SELECT * FROM a WHERE a.id IN (SELECT b.a FROM b WHERE …)` usually reads `a`, and asks for each row
//! whether it has a match. If few rows of `b` are left, it is cheaper to take the different values of
//! `b.a`, and to look up their rows in an index of `a`. Each row of `a` still comes once, because no
//! value does so twice.

use super::cost;
use super::join::{self, flipped};
use crate::sql::binder::JoinKind;
use crate::sql::ir::PlanMeta;
use crate::sql::ir::{ColId, JoinEqKey, JoinMethod, JoinSide, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::rewrite::is_infallible_value;
use crate::sql::opt::stats::{
    ForcedJoin, PlanRule, TableStatsProvider, distinct_combinations, is_unique_on,
};
use crate::types::DataType;

/// The most that the join may cost from the inside, compared with its usual method, if the values must be
/// made unique first. Those are then looked up by one thread, and few of them already touch most pages of
/// a small table, while all threads share a scan. In trials with 100,000 rows, that was about 10 % slower
/// even for 10 values.
const MOST_COST_OF_VALUES: f64 = 0.5;

/// Whether the join `id`, which has its method already, costs less if it starts from the inside.
pub(super) fn is_cheaper(
    graph: &PlanGraph,
    id: NodeId,
    ref_counts: &[u32],
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
) -> bool {
    provider.forced_join() == ForcedJoin::No
        && !provider.is_off(PlanRule::InsideOut)
        && costs(graph, id, ref_counts, meta, provider).is_some_and(|(now, other)| {
            let most = if has_unique_values(graph, id, meta) {
                1.0
            } else {
                MOST_COST_OF_VALUES
            };
            other < now * most
        })
}

/// The cost of the join as it is, and from the inside. `None` if that is not possible or not known.
fn costs(
    graph: &PlanGraph,
    id: NodeId,
    ref_counts: &[u32],
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
) -> Option<(f64, f64)> {
    let RelNode::Join {
        left,
        right,
        kind: JoinKind::Semi,
        eq_keys,
        residual,
        range_pred: None,
        method: Some(choice),
        ..
    } = graph.node(id)
    else {
        return None;
    };
    let is_possible = ref_counts[left.0 as usize] == 1
        && residual.is_empty()
        && !eq_keys.is_empty()
        && eq_keys.iter().all(|key| has_one_match(graph, key));
    if !is_possible {
        return None;
    }
    let cost = choice.cost?;
    let now = match choice.method {
        JoinMethod::IndexLookup {
            outer: JoinSide::Left,
            ..
        } => cost.look_up_right?,
        _ => cost.hash,
    };
    let (probe, _) = join::look_up(graph, *left, &flipped(eq_keys), provider)??;
    let inside = join::input(graph, *right, &meta.stats, provider)?;
    let values = match right_columns(eq_keys) {
        Some(columns) => distinct_combinations(&columns, inside.rows, &meta.col_stats),
        None => None,
    };
    // Finding the different values costs as much as building a hash table.
    let nothing = cost::Input {
        rows: 0.0,
        read: 0.0,
    };
    let other = cost::hash_join(nothing, inside, 1.0) + values.unwrap_or(inside.rows) * probe;
    Some((now, other))
}

/// Whether no two rows on the right side have the same key, so that they need no `DISTINCT`.
fn has_unique_values(graph: &PlanGraph, id: NodeId, meta: &PlanMeta) -> bool {
    let RelNode::Join { right, eq_keys, .. } = graph.node(id) else {
        return false;
    };
    right_columns(eq_keys)
        .is_some_and(|columns| is_unique_on(&meta.unique_keys[right.0 as usize], &columns))
}

/// The columns on the right side, if none of them is a calculation.
fn right_columns(eq_keys: &[JoinEqKey]) -> Option<Vec<ColId>> {
    let column = |key: &JoinEqKey| match &key.right {
        MirExpr::Col(col) => Some(*col),
        _ => None,
    };
    eq_keys.iter().map(column).collect()
}

/// Whether different values on the right side never equal the same one on the left side.
pub(super) fn has_one_match(graph: &PlanGraph, key: &JoinEqKey) -> bool {
    let is_integer = |data_type| {
        matches!(
            data_type,
            Some(DataType::Int32 | DataType::Int64 | DataType::UInt64)
        )
    };
    let [left, right] = [&key.left, &key.right].map(|expr| expr.inferred_type(&graph.cols));
    let is_exact = match left {
        // 0.0 and -0.0 are equal, but `DISTINCT` returns both.
        Some(DataType::Float32 | DataType::Float64 | DataType::List { .. }) | None => false,
        _ => left == right || is_integer(left) && is_integer(right),
    };
    is_exact
        && !key.null_safe
        && is_infallible_value(&key.right, &graph.cols)
        && !key.right.has_udf()
        && !key.right.is_non_deterministic()
}

/// Let the semi join `id` start from the inside.
pub(super) fn turn(graph: &mut PlanGraph, id: NodeId, meta: &PlanMeta) {
    let is_unique = has_unique_values(graph, id, meta);
    let RelNode::Join {
        left,
        right,
        eq_keys,
        ..
    } = graph.node(id).clone()
    else {
        unreachable!("`is_cheaper` is only true for joins")
    };
    let mut exprs = Vec::with_capacity(eq_keys.len());
    let mut keys = Vec::with_capacity(eq_keys.len());
    for key in eq_keys {
        let data_type =
            (key.right.inferred_type(&graph.cols)).expect("`has_one_match` has checked it");
        let col = graph.mint_col("inside", data_type, true);
        exprs.push((col, key.right));
        keys.push(JoinEqKey {
            left: key.left,
            right: MirExpr::Col(col),
            null_safe: false,
        });
    }
    let mut inside = graph.add_node(RelNode::Project {
        input: right,
        exprs,
    });
    if !is_unique {
        inside = graph.add_node(RelNode::Distinct { input: inside });
    }
    let join = graph.add_node(RelNode::Join {
        left,
        right: inside,
        kind: JoinKind::Inner,
        mark_col: None,
        eq_keys: keys,
        residual: vec![],
        range_pred: None,
        method: None,
    });
    let columns = meta.output_schema[id.0 as usize].iter();
    *graph.node_mut(id) = RelNode::Project {
        input: join,
        exprs: columns.map(|&col| (col, MirExpr::Col(col))).collect(),
    };
}
