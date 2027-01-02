//! Phase 3d: filters that follow from the keys of a join.
//!
//! `WHERE t.list = 7` and `JOIN lists l ON l.id = t.list` leave only one row of `lists` that can
//! match. This pass gives the scan of `lists` the filter `l.id = 7`, so that a materialized view
//! reads and keeps only that row, and an index can find it.
//!
//! It runs once the order of the joins is chosen. That way a filter that is true for every joined
//! row anyway does not count a second time in the estimates the order depends on. For what comes
//! later, [`PlanGraph::derived_filters`] tells these filters apart.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BinaryOp, UnaryOp};
use crate::sql::ir::{ColId, ColInfo, MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::recursion;
use crate::sql::opt::rewrite::{is_infallible_pred, pushdown_predicates};
use crate::sql::opt::stats::TableStatsProvider;
use crate::types::Value;

/// Stands for the column in [`Condition::key`].
const ANY_COL: ColId = ColId(u32::MAX);

/// A comparison of one column with constants.
struct Condition {
    col: ColId,
    expr: MirExpr,
    /// The text of `expr` without its column, to look up the same condition on another one.
    key: String,
}

/// What is true for every row of a node: a column that a [`Condition`] holds for.
type Known = BTreeMap<(ColId, Rc<str>), Rc<Condition>>;

/// Filters to put above both inputs of a join.
type Sides = [Vec<MirExpr>; 2];

/// Copy filters from one side of a join to the other, and move them down to the scans.
pub fn derive_join_filters(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let is_join = |node: &&RelNode| matches!(node, RelNode::Join { .. });
    // Most queries have none, and should not have to pay for the rest.
    if !graph.nodes.iter().any(|node| is_join(&node)) || derivable(graph, provider)?.is_empty() {
        return Ok(false);
    }
    // Filters that are still on their way down would look like new ones below.
    push_down(graph)?;
    let own: BTreeSet<String> = conjuncts(graph).iter().map(text).collect();
    // Each round gets past at least one more join, up or down.
    let rounds = 2 * graph.nodes.iter().filter(is_join).count();
    for _ in 0..rounds {
        let joins = derivable(graph, provider)?;
        if joins.is_empty() {
            break;
        }
        for (id, sides) in joins {
            let RelNode::Join { left, right, .. } = *graph.node(id) else {
                unreachable!("only joins have two sides");
            };
            let mut inputs = [left, right];
            for (input, predicates) in inputs.iter_mut().zip(sides) {
                if !predicates.is_empty() {
                    let filter = RelNode::Filter {
                        input: *input,
                        predicates,
                    };
                    *input = graph.add_node(filter);
                }
            }
            if let RelNode::Join { left, right, .. } = graph.node_mut(id) {
                [*left, *right] = inputs;
            }
        }
        push_down(graph)?;
    }
    graph.derived_filters = conjuncts(graph)
        .into_iter()
        .filter(|filter| !own.contains(&text(filter)))
        .collect();
    for filter in &graph.derived_filters {
        filter.any(|e| {
            if let MirExpr::Param {
                index,
                data_type: Some(data_type),
            } = e
            {
                provider.compares_param(*index, *data_type);
            }
            false
        });
    }
    Ok(true)
}

/// Until every filter is where it stays.
fn push_down(graph: &mut PlanGraph) -> Result<()> {
    // Each round gets past one more node. The limit is only for safety.
    for _ in 0..graph.nodes.len() {
        if !pushdown_predicates(graph)? {
            break;
        }
    }
    Ok(())
}

/// Different for expressions that are not equal. Every NaN is printed in the same way, but SQL tells
/// them apart, so their bits follow.
fn text(expr: &MirExpr) -> String {
    let mut text = format!("{expr:?}");
    if text.contains("NaN") {
        expr.any(|e| {
            if let MirExpr::Literal(value) = e {
                add_nan_bits(value, &mut text);
            }
            false
        });
    }
    text
}

fn add_nan_bits(value: &Value, text: &mut String) {
    match value {
        Value::Float32(v) if v.is_nan() => *text += &format!(" {:x}", v.to_bits()),
        Value::Float64(v) if v.is_nan() => *text += &format!(" {:x}", v.to_bits()),
        Value::List { values, .. } => values.iter().for_each(|v| add_nan_bits(v, text)),
        _ => {}
    }
}

/// The conditions of all filters.
fn conjuncts(graph: &PlanGraph) -> Vec<MirExpr> {
    let filters = graph.nodes.iter().flat_map(|node| match node {
        RelNode::Scan {
            pushed_filters: filters,
            ..
        }
        | RelNode::Filter {
            predicates: filters,
            ..
        } => filters.as_slice(),
        _ => &[],
    });
    (filters.cloned())
        .flat_map(MirExpr::split_conjuncts)
        .collect()
}

/// The joins of which an input can get new filters.
///
/// A row of the right side that no left row can match is not needed by an inner, left, semi or
/// anti join. The same holds for the left side of an inner join. Others are left alone. `NOT IN`,
/// for example, is a `Mark` join that looks at all rows with NULL.
///
/// Keys of the same type match only if their values are the same bit by bit, except that an
/// `IS NOT DISTINCT FROM` lets NULL match NULL. A condition gives the same result for both keys
/// then, and none here is true for NULL.
fn derivable(graph: &PlanGraph, provider: &dyn TableStatsProvider) -> Result<Vec<(NodeId, Sides)>> {
    let order = graph.topological_order()?;
    let schemas = graph.compute_output_schemas()?;
    let uses = graph.compute_ref_counts();
    // The operators of recursive steps are recognized by their form.
    let recursive = graph.all_recursive_dependent_nodes()?;
    let mut known: Vec<Known> = graph.nodes.iter().map(|_| Known::new()).collect();
    let mut found = Vec::new();
    for id in order {
        if let RelNode::Join {
            left,
            right,
            kind,
            eq_keys,
            ..
        } = graph.node(id)
            && let JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti = kind
            && !recursive.contains(&id)
        {
            let mut sides: Sides = Default::default();
            let derive = |from: NodeId, a: ColId, to: NodeId, b: ColId| {
                let mut new = Vec::new();
                for (key, condition) in conditions_on(&known[from.0 as usize], a) {
                    if !known[to.0 as usize].contains_key(&(b, Rc::clone(key)))
                        && reaches_source(graph, &schemas, &uses, to, b)
                    {
                        let renamed = BTreeMap::from([(condition.col, b)]);
                        new.push(condition.expr.remap_cols(&renamed));
                    }
                }
                new
            };
            for key in eq_keys {
                let (MirExpr::Col(l), MirExpr::Col(r)) = (&key.left, &key.right) else {
                    continue;
                };
                if graph.col_info(*l).data_type != graph.col_info(*r).data_type {
                    continue;
                }
                let on_right = derive(*left, *l, *right, *r);
                let on_left = match kind {
                    JoinKind::Inner => derive(*right, *r, *left, *l),
                    _ => Vec::new(),
                };
                for (side, new) in sides.iter_mut().zip([on_left, on_right]) {
                    for condition in new {
                        // Two keys can have the same column on one side.
                        if !side.contains(&condition) {
                            side.push(condition);
                        }
                    }
                }
            }
            if sides.iter().any(|side| !side.is_empty()) {
                found.push((id, sides));
            }
        }
        known[id.0 as usize] = known_after(graph, provider, &schemas, id, &known);
    }
    Ok(found)
}

fn conditions_on(known: &Known, col: ColId) -> impl Iterator<Item = (&Rc<str>, &Condition)> {
    known
        .range((col, Rc::from(""))..)
        .take_while(move |((c, _), _)| *c == col)
        .map(|((_, key), condition)| (key, &**condition))
}

/// What is true for the rows that `id` returns, given that for its inputs.
fn known_after(
    graph: &PlanGraph,
    provider: &dyn TableStatsProvider,
    schemas: &[Vec<ColId>],
    id: NodeId,
    known: &[Known],
) -> Known {
    let of = |id: &NodeId| known[id.0 as usize].clone();
    let with = |mut known: Known, filters: &[MirExpr]| {
        for filter in filters.iter().cloned().flat_map(MirExpr::split_conjuncts) {
            if let Some(condition) = Condition::new(filter, &graph.cols, provider) {
                let key = Rc::from(condition.key.as_str());
                known.insert((condition.col, key), Rc::new(condition));
            }
        }
        known
    };
    match graph.node(id) {
        RelNode::Scan { pushed_filters, .. } => with(Known::new(), pushed_filters),
        RelNode::Filter { input, predicates } => with(of(input), predicates),
        RelNode::Project { input, exprs } => {
            let input = &known[input.0 as usize];
            let mut out = Known::new();
            for (to, expr) in exprs {
                if let MirExpr::Col(from) = expr {
                    for (key, _) in conditions_on(input, *from) {
                        let condition = &input[&(*from, Rc::clone(key))];
                        out.insert((*to, Rc::clone(key)), Rc::clone(condition));
                    }
                }
            }
            out
        }
        // They return some of the rows of their input, or all, perhaps with more columns.
        RelNode::Negate { input }
        | RelNode::Boundary { input }
        | RelNode::Distinct { input }
        | RelNode::Window { input, .. }
        | RelNode::TopK { input, .. } => of(input),
        RelNode::Aggregate {
            input, group_by, ..
        } => {
            let mut out = of(input);
            out.retain(|(col, _), _| group_by.contains(col));
            out
        }
        RelNode::Join {
            left, right, kind, ..
        } => match kind {
            JoinKind::Inner | JoinKind::Cross => {
                let mut out = of(left);
                out.extend(of(right));
                out
            }
            JoinKind::Left
            | JoinKind::Semi
            | JoinKind::Anti
            | JoinKind::Single
            | JoinKind::Mark { .. }
            | JoinKind::Asof => of(left),
            JoinKind::Full => Known::new(),
        },
        RelNode::MultiwayJoin { inputs, .. } => inputs.iter().flat_map(of).collect(),
        // What is true for each input at the same position.
        RelNode::UnionAll {
            inputs,
            output_cols,
        } => {
            let Some((first, others)) = inputs.split_first() else {
                return Known::new();
            };
            let mut out = Known::new();
            for (at, col) in output_cols.iter().enumerate() {
                let first_col = schemas[first.0 as usize][at];
                for (key, _) in conditions_on(&known[first.0 as usize], first_col) {
                    let everywhere = others.iter().all(|other| {
                        let col = schemas[other.0 as usize][at];
                        known[other.0 as usize].contains_key(&(col, Rc::clone(key)))
                    });
                    if everywhere {
                        let condition = &known[first.0 as usize][&(first_col, Rc::clone(key))];
                        out.insert((*col, Rc::clone(key)), Rc::clone(condition));
                    }
                }
            }
            out
        }
        RelNode::ViewScan { .. }
        | RelNode::Values { .. }
        | RelNode::Empty { .. }
        | RelNode::TableFunc { .. }
        | RelNode::RecursiveGroup { .. }
        | RelNode::RecursiveOutput { .. }
        | RelNode::RecursiveSelfRef { .. }
        | RelNode::Apply { .. } => Known::new(),
    }
}

/// Whether [`pushdown_predicates`] moves a filter on `col` from above `id` down to a table or a view.
/// Anywhere else it would only be more work.
fn reaches_source(
    graph: &PlanGraph,
    schemas: &[Vec<ColId>],
    uses: &[u32],
    id: NodeId,
    col: ColId,
) -> bool {
    // Others that read the same rows may need all of them.
    if uses[id.0 as usize] != 1 {
        return false;
    }
    let below =
        |id: NodeId, col| crate::stack::guarded(|| reaches_source(graph, schemas, uses, id, col));
    match graph.node(id) {
        RelNode::Scan { .. } | RelNode::ViewScan { .. } => true,
        RelNode::Filter { input, .. }
        | RelNode::Negate { input }
        | RelNode::Boundary { input }
        | RelNode::Distinct { input } => below(*input, col),
        RelNode::Project { input, exprs } => exprs.iter().any(|(to, expr)| match expr {
            MirExpr::Col(from) => *to == col && below(*input, *from),
            _ => false,
        }),
        RelNode::Aggregate {
            input, group_by, ..
        } => group_by.contains(&col) && below(*input, col),
        RelNode::Window {
            input,
            partition_by,
            ..
        } => partition_by.contains(&MirExpr::Col(col)) && below(*input, col),
        RelNode::Join {
            left, right, kind, ..
        } => {
            let side = if schemas[left.0 as usize].contains(&col) {
                left
            } else {
                right
            };
            let moves = match kind {
                JoinKind::Inner | JoinKind::Cross => true,
                JoinKind::Left
                | JoinKind::Semi
                | JoinKind::Anti
                | JoinKind::Single
                | JoinKind::Mark { .. } => side == left,
                JoinKind::Full | JoinKind::Asof => false,
            };
            moves && schemas[side.0 as usize].contains(&col) && below(*side, col)
        }
        RelNode::UnionAll {
            inputs,
            output_cols,
        } => {
            let at = output_cols.iter().position(|c| *c == col);
            at.is_some_and(|at| {
                (inputs.iter()).all(|input| below(*input, schemas[input.0 as usize][at]))
            })
        }
        RelNode::RecursiveOutput { .. } => recursion::passes_on(graph, uses, id, col),
        RelNode::Values { .. }
        | RelNode::Empty { .. }
        | RelNode::TableFunc { .. }
        | RelNode::TopK { .. }
        | RelNode::MultiwayJoin { .. }
        | RelNode::RecursiveGroup { .. }
        | RelNode::RecursiveSelfRef { .. }
        | RelNode::Apply { .. } => false,
    }
}

impl Condition {
    /// `None` unless `expr` only compares one column with constants, cannot fail, and is not true
    /// for NULL.
    ///
    /// A parameter gets the type of the column if the plan may rely on that. Copies of the filter then
    /// say so, and [`derive_join_filters`] reports it.
    fn new(expr: MirExpr, cols: &[ColInfo], provider: &dyn TableStatsProvider) -> Option<Self> {
        let mut used = BTreeSet::new();
        expr.collect_cols(&mut used);
        let col = used.pop_first()?;
        let data_type = cols[col.0 as usize].data_type;
        let can_fail = |e: &MirExpr| {
            matches!(e, MirExpr::Param { index, data_type: None }
                if !provider.can_compare_param(*index, data_type))
        };
        let expr = match expr.any(can_fail) {
            true => expr,
            false => expr.with_param_type(data_type),
        };
        if !used.is_empty() || !compares(&expr, col) || !is_infallible_pred(&expr, cols) {
            return None;
        }
        let key = text(&expr.remap_cols(&BTreeMap::from([(col, ANY_COL)])));
        Some(Self { col, expr, key })
    }
}

/// Whether `expr` consists of comparisons of `col` with constants, each of which has to be true or
/// one of which has to be.
fn compares(expr: &MirExpr, col: ColId) -> bool {
    let is_col = |e: &MirExpr| *e == MirExpr::Col(col);
    match expr {
        MirExpr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => compares(left, col) && compares(right, col),
        MirExpr::Binary {
            left,
            op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge,
            right,
        } => (is_col(left) && is_constant(right)) || (is_constant(left) && is_col(right)),
        MirExpr::Between {
            expr,
            low,
            high,
            negated: false,
        } => is_col(expr) && is_constant(low) && is_constant(high),
        MirExpr::InList {
            expr,
            list,
            negated: false,
        } => is_col(expr) && list.iter().all(is_constant),
        _ => false,
    }
}

fn is_constant(expr: &MirExpr) -> bool {
    match expr {
        MirExpr::Literal(_) | MirExpr::Param { .. } | MirExpr::Duration(_) => true,
        MirExpr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => matches!(**expr, MirExpr::Literal(_)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ScalarType;

    #[test]
    fn expressions_have_the_same_text_only_if_they_are_equal() {
        let list = |value: f64| Value::List {
            elem: ScalarType::Float64,
            depth: std::num::NonZeroU8::MIN,
            values: vec![Value::Float64(1.0), Value::Float64(value)],
        };
        let values = [
            Value::Float64(f64::NAN),
            Value::Float64(-f64::NAN),
            Value::Float32(f32::NAN),
            Value::Float32(-f32::NAN),
            list(f64::NAN),
            list(-f64::NAN),
            Value::Float64(0.0),
            Value::Float64(-0.0),
            Value::VarChar("NaN".into()),
            Value::Null,
        ];
        let equal_to = |value: &Value| MirExpr::Binary {
            left: Box::new(MirExpr::Col(ANY_COL)),
            op: BinaryOp::Eq,
            right: Box::new(MirExpr::Literal(value.clone())),
        };
        for a in &values {
            for b in &values {
                let (a, b) = (equal_to(a), equal_to(b));
                assert_eq!(text(&a) == text(&b), a == b, "{a:?}, {b:?}");
            }
        }
    }
}
