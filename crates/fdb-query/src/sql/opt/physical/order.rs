//! Phase 4c: `ORDER BY … LIMIT` through the order of an index (PL-6).
//!
//! An index has its rows in order, so the first ones are found without reading the others. For
//! `ORDER BY created DESC LIMIT 20`, an index on `created` is read from its end. The other tables of a
//! join are looked up for each row. If the index has only the first columns of the `ORDER BY`, rows
//! that are equal in them are sorted, and reading stops after the group in which the limit is reached.
//!
//! How many entries that takes is an estimate, and a bad one if the newest rows that pass a filter are
//! all old. So the plan has a [budget](FirstRows::budget): the entries that cost as much as the plan
//! that would have been used otherwise. After them, that one runs, and nothing of the first is kept.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::{AggKind, JoinKind};
use crate::sql::expr::{BinaryOp, eval_expr};
use crate::sql::ir::inline::duplicate_subplan;
use crate::sql::ir::{
    ColId, ColInfo, FirstRows, IndexAccessPath, JoinChoice, JoinEqKey, JoinMethod, MirAggExpr,
    MirExpr, NodeId, OrderKey, PlanGraph, PlanStats, RelNode,
};
use crate::sql::opt::PositionalInputs;
use crate::sql::opt::access_path::{OrderColumn, filters_cannot_fail, ordered_indexes};
use crate::sql::opt::limit::rows_needed;
use crate::sql::opt::physical::{cost, join};
use crate::sql::opt::rewrite::{is_infallible_pred, is_infallible_value};
use crate::sql::opt::stats::{PlanRule, TableStatsProvider, compute_meta_with};
use crate::types::{DataType, Value};

/// Rows that are assumed for a `LIMIT` whose value is not known.
const UNKNOWN_LIMIT: f64 = 100.0;

pub fn choose_index_orders(
    graph: &mut PlanGraph,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    if provider.is_off(PlanRule::IndexOrder) {
        return Ok(false);
    }
    let positional = PositionalInputs::record(graph, &graph.compute_output_schemas()?);
    let mut changed = read_ends(graph, provider)?;
    let is_topk = |id: &NodeId| matches!(graph.node(*id), RelNode::TopK { .. });
    let topks = (graph.topological_order()?.into_iter()).filter(is_topk);
    // Those of `MIN` and `MAX` already read an index.
    let topks: Vec<NodeId> = topks
        .filter(|id| !graph.first_rows.contains_key(id))
        .collect();
    changed |= read_topks(graph, &topks, 1.0, provider)? > 0;
    if changed {
        positional.restore(graph)?;
        graph.compact()?;
    }
    Ok(changed)
}

/// Let each of `topks` read an index in order if that is cheaper. Returns how many do.
///
/// `share` is the part of the usual cost that each of them may have.
fn read_topks(
    graph: &mut PlanGraph,
    topks: &[NodeId],
    share: f64,
    provider: &dyn TableStatsProvider,
) -> Result<usize> {
    if topks.is_empty() {
        return Ok(0);
    }
    let refs = graph.compute_ref_counts();
    let schemas = graph.compute_output_schemas()?;
    let mut found = Vec::new();
    for &id in topks {
        if let Some(rows) = first_rows_of(graph, id, &refs, &schemas)
            && !ordered_indexes(graph, rows.scan, &rows.order, provider).is_empty()
        {
            found.push(rows);
        }
    }
    if found.is_empty() {
        return Ok(0);
    }
    // How many entries are needed depends on the filters, so guessing is not enough here.
    let stats = compute_meta_with(graph, provider, true)?.stats;
    let mut changed = 0;
    for rows in found {
        let done = read_in_order(graph, rows, &schemas, &stats, share, provider);
        changed += usize::from(done.is_some());
    }
    Ok(changed)
}

/// `MIN` and `MAX` without `GROUP BY` need only one row, the first one in the order of their column
/// that is not `NULL` (PL-7).
///
/// Several of them in one `SELECT` read the input several times. So all of them need an index, and
/// together they have to be cheaper than reading the input once.
fn read_ends(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<bool> {
    /// Each of them needs a copy of the input.
    const MOST: usize = 4;
    let mut changed = false;
    for id in graph.topological_order()? {
        let RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } = graph.node(id)
        else {
            continue;
        };
        let column = |agg: &MirAggExpr| match (&agg.kind, &agg.args[..]) {
            (AggKind::Min | AggKind::Max, [MirExpr::Col(column)]) if agg.filter.is_none() => {
                Some((*column, agg.kind == AggKind::Min))
            }
            _ => None,
        };
        let ends: Option<Vec<_>> = aggs.iter().map(|(_, agg)| column(agg)).collect();
        let Some(ends) = ends.filter(|ends| (1..=MOST).contains(&ends.len())) else {
            continue;
        };
        if !group_by.is_empty() {
            continue;
        }
        let (input, aggs) = (*input, aggs.clone());
        let before = graph.clone();
        let mut topks = Vec::new();
        let mut parts = Vec::new();
        for ((column, is_min), (out, mut agg)) in ends.into_iter().zip(aggs) {
            let (mut input, column) = match parts.is_empty() {
                true => (input, column),
                false => {
                    let (copy, columns) =
                        duplicate_subplan(graph, input, &[column], &BTreeSet::new());
                    (copy, columns[0])
                }
            };
            if graph.col_info(column).nullable {
                let predicates = vec![MirExpr::IsNotNull(Box::new(MirExpr::Col(column)))];
                input = graph.add_node(RelNode::Filter { input, predicates });
            }
            let topk = graph.add_node(RelNode::TopK {
                input,
                order_by: vec![OrderKey {
                    expr: MirExpr::Col(column),
                    asc: is_min,
                    nulls_first: !is_min,
                }],
                limit: Some(MirExpr::Literal(Value::Int64(1))),
                offset: None,
            });
            agg.args = vec![MirExpr::Col(column)];
            topks.push(topk);
            parts.push(RelNode::Aggregate {
                input: topk,
                group_by: Vec::new(),
                aggs: vec![(out, agg)],
            });
        }
        // Each of them returns one row.
        let mut parts = parts.into_iter();
        let mut all = parts.next().expect("at least one");
        for part in parts {
            let (left, right) = (graph.add_node(all), graph.add_node(part));
            all = RelNode::Join {
                left,
                right,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: Some(Box::new(JoinChoice {
                    method: JoinMethod::NestedLoop,
                    cost: None,
                })),
            };
        }
        *graph.node_mut(id) = all;
        if read_topks(graph, &topks, 1.0 / topks.len() as f64, provider)? == topks.len() {
            changed = true;
        } else {
            *graph = before;
        }
    }
    Ok(changed)
}

/// The rows of `input` in the order of `keys` that a `TopK` needs.
struct Wanted {
    /// The `TopK`, or a projection below it. Its input is replaced.
    above: NodeId,
    /// If `above` is a projection, a new `TopK` with this limit goes below it.
    new_limit: Option<MirExpr>,
    /// `limit + offset`.
    count: MirExpr,
    keys: Vec<OrderKey>,
    input: NodeId,
    /// From the top down.
    steps: Vec<Step>,
    scan: NodeId,
    order: Vec<OrderColumn>,
}

/// What happens to the rows of the scan on the way up.
enum Step {
    Filter(Vec<MirExpr>),
    Project(Vec<(ColId, MirExpr)>),
    Boundary,
    /// Look up the rows of the scan `inner`. The left sides of the keys are the rows on the way.
    LookUp {
        inner: NodeId,
        kind: JoinKind,
        eq_keys: Vec<JoinEqKey>,
        residual: Vec<MirExpr>,
    },
}

/// `None` if `id` is no `TopK`, or if no index can have the order of its rows.
///
/// How far the index is read also depends on rows that the user cannot see. So no expression on the
/// way may fail, because an error would tell something about them. Projections with such expressions
/// run only for the rows that are returned.
fn first_rows_of(
    graph: &PlanGraph,
    id: NodeId,
    refs: &[u32],
    schemas: &[Vec<ColId>],
) -> Option<Wanted> {
    let RelNode::TopK {
        input,
        order_by,
        limit: Some(limit),
        offset,
    } = graph.node(id)
    else {
        return None;
    };
    if order_by.is_empty() {
        return None;
    }
    let is_free = |id: NodeId| refs[id.0 as usize] == 1 && !graph.materialized.contains(&id);
    let cannot_fail = |filters: &[MirExpr]| {
        (filters.iter()).all(|filter| is_infallible_pred(filter, &graph.cols))
    };
    let count = rows_needed(limit, offset.as_ref(), graph)?;
    let mut wanted = Wanted {
        above: id,
        new_limit: None,
        count,
        keys: order_by.clone(),
        input: *input,
        steps: Vec::new(),
        scan: *input,
        order: Vec::new(),
    };
    let mut keys = order_by.clone();
    for key in &mut keys {
        key.expr = without_offset(key.expr.clone(), &graph.cols);
    }
    // Which of the keys cannot be `NULL`.
    let mut not_null = vec![false; keys.len()];
    let excludes_null = |filters: &[MirExpr], keys: &[OrderKey], not_null: &mut [bool]| {
        for (key, not_null) in keys.iter().zip(not_null) {
            let is_same =
                |filter: &MirExpr| matches!(filter, MirExpr::IsNotNull(expr) if **expr == key.expr);
            *not_null |= filters.iter().any(is_same);
        }
    };
    let mut at = *input;
    loop {
        if !is_free(at) {
            return None;
        }
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                let map: BTreeMap<ColId, MirExpr> = exprs.iter().cloned().collect();
                for key in &mut keys {
                    key.expr = without_offset(key.expr.substitute(&map), &graph.cols);
                }
                let is_safe = |(_, expr): &(ColId, MirExpr)| {
                    is_infallible_value(expr, &graph.cols) && !expr.is_non_deterministic()
                };
                if exprs.iter().all(is_safe) {
                    wanted.steps.push(Step::Project(exprs.clone()));
                } else {
                    // Below it, there are only the first rows. That is right if none of them is
                    // removed again.
                    let keeps_rows =
                        |step: &Step| matches!(step, Step::Project(_) | Step::Boundary);
                    if !wanted.steps.iter().all(keeps_rows) {
                        return None;
                    }
                    wanted = Wanted {
                        above: at,
                        new_limit: Some(wanted.count.clone()),
                        keys: keys.clone(),
                        input: *input,
                        steps: Vec::new(),
                        ..wanted
                    };
                }
                at = *input;
            }
            RelNode::Boundary { input } => {
                wanted.steps.push(Step::Boundary);
                at = *input;
            }
            RelNode::Filter { input, predicates } if cannot_fail(predicates) => {
                excludes_null(predicates, &keys, &mut not_null);
                wanted.steps.push(Step::Filter(predicates.clone()));
                at = *input;
            }
            RelNode::Join {
                left,
                right,
                kind: kind @ (JoinKind::Semi | JoinKind::Anti),
                eq_keys,
                residual,
                range_pred: None,
                ..
            } if cannot_fail(residual) && is_free(*right) => {
                wanted.steps.push(Step::LookUp {
                    inner: *right,
                    kind: *kind,
                    eq_keys: eq_keys.clone(),
                    residual: residual.clone(),
                });
                at = *left;
            }
            RelNode::Join {
                kind: JoinKind::Inner,
                ..
            } => {
                let mut used = BTreeSet::new();
                keys.iter().for_each(|key| key.collect_cols(&mut used));
                let (first, steps) = join_from(graph, at, &used, schemas, &is_free)?;
                wanted.steps.extend(steps);
                at = first;
            }
            RelNode::Scan { pushed_filters, .. } => {
                excludes_null(pushed_filters, &keys, &mut not_null);
                wanted.scan = at;
                for (key, not_null) in keys.iter().zip(not_null) {
                    let MirExpr::Col(column) = key.expr else {
                        return None;
                    };
                    wanted.order.push(OrderColumn {
                        column,
                        asc: key.asc,
                        nulls_first: key.nulls_first,
                        not_null,
                    });
                }
                let is_safe = |step: &Step| match step {
                    Step::LookUp { inner, .. } => {
                        matches!(graph.node(*inner), RelNode::Scan { .. })
                            && filters_cannot_fail(graph, *inner)
                    }
                    _ => true,
                };
                let all_safe = filters_cannot_fail(graph, at) && wanted.steps.iter().all(is_safe);
                return all_safe.then_some(wanted);
            }
            _ => return None,
        }
    }
}

/// `created + 1` has the order of `created`, as an overflow is an error.
fn without_offset(expr: MirExpr, cols: &[ColInfo]) -> MirExpr {
    let is_number = |expr: &MirExpr| matches!(expr, MirExpr::Literal(Value::Int64(_)));
    let is_column = |expr: &MirExpr| match expr {
        MirExpr::Col(column) => cols[column.0 as usize].data_type == DataType::Int64,
        _ => false,
    };
    match expr {
        MirExpr::Binary { left, op, right }
            if matches!(op, BinaryOp::Add | BinaryOp::Sub)
                && is_column(&left)
                && is_number(&right) =>
        {
            *left
        }
        MirExpr::Binary {
            left,
            op: BinaryOp::Add,
            right,
        } if is_number(&left) && is_column(&right) => *right,
        expr => expr,
    }
}

/// Start the inner joins at `top` with the input that has the columns `used`, and look up the others
/// one after the other. Returns that input and the lookups, the last one first.
fn join_from(
    graph: &PlanGraph,
    top: NodeId,
    used: &BTreeSet<ColId>,
    schemas: &[Vec<ColId>],
    is_free: &dyn Fn(NodeId) -> bool,
) -> Option<(NodeId, Vec<Step>)> {
    let mut open = vec![top];
    let mut inputs = Vec::new();
    let mut keys: Vec<JoinEqKey> = Vec::new();
    let mut conditions: Vec<MirExpr> = Vec::new();
    while let Some(id) = open.pop() {
        if !is_free(id) {
            return None;
        }
        match graph.node(id) {
            RelNode::Join {
                left,
                right,
                kind: JoinKind::Inner,
                eq_keys,
                residual,
                range_pred: None,
                ..
            } => {
                open.extend([*right, *left]);
                keys.extend(eq_keys.iter().cloned());
                conditions.extend(residual.iter().cloned());
            }
            _ => inputs.push(id),
        }
    }
    let schema = |id: NodeId| schemas[id.0 as usize].iter().copied();
    let has_all = |id: &NodeId| used.is_subset(&schema(*id).collect());
    let first = inputs.remove(inputs.iter().position(has_all)?);
    let mut known: BTreeSet<ColId> = schema(first).collect();
    let mut steps = Vec::new();
    let cols_of = |expr: &MirExpr| {
        let mut cols = BTreeSet::new();
        expr.collect_cols(&mut cols);
        cols
    };
    while !inputs.is_empty() {
        // The keys between what is there and one more input. More keys mean fewer matches.
        let keys_to = |id: NodeId| {
            let own: BTreeSet<ColId> = schema(id).collect();
            let oriented = keys.iter().enumerate().filter_map(|(at, key)| {
                let (left, right) = (cols_of(&key.left), cols_of(&key.right));
                if left.is_subset(&known) && !right.is_empty() && right.is_subset(&own) {
                    Some((at, key.clone()))
                } else if right.is_subset(&known) && !left.is_empty() && left.is_subset(&own) {
                    let flipped = join::flipped(std::slice::from_ref(key));
                    flipped.into_iter().next().map(|key| (at, key))
                } else {
                    None
                }
            });
            oriented.collect::<Vec<_>>()
        };
        let next = (0..inputs.len()).max_by_key(|&at| keys_to(inputs[at]).len())?;
        let found = keys_to(inputs[next]);
        if found.is_empty() {
            return None;
        }
        let inner = inputs.remove(next);
        known.extend(schema(inner));
        for (at, _) in found.iter().rev() {
            keys.remove(*at);
        }
        let (now, later) = (std::mem::take(&mut conditions).into_iter())
            .partition(|condition| cols_of(condition).is_subset(&known));
        conditions = later;
        steps.push(Step::LookUp {
            inner,
            kind: JoinKind::Inner,
            eq_keys: found.into_iter().map(|(_, key)| key).collect(),
            residual: now,
        });
    }
    // Keys whose sides came with the same input, or with several.
    let left_over = keys.into_iter().map(|key| MirExpr::Binary {
        left: Box::new(key.left),
        op: match key.null_safe {
            true => BinaryOp::IsNotDistinctFrom,
            false => BinaryOp::Eq,
        },
        right: Box::new(key.right),
    });
    conditions.extend(left_over);
    if let Some(Step::LookUp { residual, .. }) = steps.last_mut() {
        residual.append(&mut conditions);
    }
    let cannot_fail = |step: &Step| match step {
        Step::LookUp { residual, .. } => {
            (residual.iter()).all(|condition| is_infallible_pred(condition, &graph.cols))
        }
        _ => true,
    };
    if !steps.iter().all(cannot_fail) {
        return None;
    }
    steps.reverse();
    Some((first, steps))
}

/// Change the plan if an index with the right order is cheaper. `None` if it stays as it is.
fn read_in_order(
    graph: &mut PlanGraph,
    wanted: Wanted,
    schemas: &[Vec<ColId>],
    stats: &[PlanStats],
    share: f64,
    provider: &dyn TableStatsProvider,
) -> Option<()> {
    let rows_of = |id: NodeId| stats[id.0 as usize].est_rows.max(1.0);
    let count = match wanted.count.to_bound_expr(&BTreeMap::new(), &graph.cols) {
        Ok(count) if !count.has_params() => eval_expr(&count, &[], &[]).ok(),
        Ok(count) => provider
            .params()
            .and_then(|params| eval_expr(&count, &[], params).ok()),
        Err(_) => None,
    };
    let count = match count {
        Some(Value::Int64(count)) => count.max(0) as f64,
        _ => UNKNOWN_LIMIT,
    };
    let result = rows_of(wanted.input);
    let all_rows = cost::of_plan(graph, wanted.input, provider)? + cost::SORTED_ROW * result;
    let other_cost = all_rows * share;

    // What an entry of the index costs after it was read.
    let mut lookups = Vec::new();
    let mut probes = 0.0;
    for step in &wanted.steps {
        if let Step::LookUp { inner, eq_keys, .. } = step {
            if eq_keys.iter().any(|key| key.null_safe) {
                return None;
            }
            let (probe, method) = join::look_up(graph, *inner, eq_keys, provider)??;
            probes += probe;
            lookups.push(method);
        }
    }
    let RelNode::Scan { table_id, .. } = graph.node(wanted.scan) else {
        return None;
    };
    let table = provider.table_stats(*table_id)?;
    let is_test = provider.is_off(PlanRule::EntryBudget);
    let mut best: Option<(FirstRows, IndexAccessPath)> = None;
    for index in ordered_indexes(graph, wanted.scan, &wanted.order, provider) {
        let matches = index.matches.max(1.0);
        let passing = (rows_of(wanted.scan).max(result) / matches).min(1.0);
        let entry = cost::index_entry(&table) + passing * probes;
        let per_row = (matches / result).max(1.0);
        let entries = (count * per_row + index.group).min(matches);
        let cost = cost::INDEX_STARTUP + entries * entry;
        if cost >= other_cost && !is_test {
            continue;
        }
        if best.as_ref().is_some_and(|(best, _)| best.cost <= cost) {
            continue;
        }
        let budget = match is_test {
            false => (other_cost / entry).max(100.0),
            true => entries,
        };
        let first = FirstRows {
            sorted: index.sorted,
            per_row,
            group: index.group,
            budget,
            cost,
            other_cost,
            instead: PlanGraph::new(),
        };
        best = Some((first, index.path));
    }
    let (mut first, path) = best?;

    let mut instead = graph.clone();
    instead.first_rows.clear();
    instead.root = wanted.input;
    instead.output_cols = schemas[wanted.input.0 as usize].clone();
    instead.compact().ok()?;
    first.instead = instead;

    let mut scan = graph.node(wanted.scan).clone();
    if let RelNode::Scan { index_hint, .. } = &mut scan {
        *index_hint = Some(Box::new(path));
    }
    let mut at = graph.add_node(scan);
    for step in wanted.steps.into_iter().rev() {
        let node = match step {
            Step::Filter(predicates) => RelNode::Filter {
                input: at,
                predicates,
            },
            Step::Project(exprs) => RelNode::Project { input: at, exprs },
            Step::Boundary => RelNode::Boundary { input: at },
            Step::LookUp {
                inner,
                kind,
                eq_keys,
                residual,
            } => RelNode::Join {
                left: at,
                right: inner,
                kind,
                mark_col: None,
                eq_keys,
                residual,
                range_pred: None,
                method: Some(Box::new(JoinChoice {
                    method: lookups.pop()?,
                    cost: None,
                })),
            },
        };
        at = graph.add_node(node);
    }
    let topk = match wanted.new_limit {
        None => wanted.above,
        Some(limit) => {
            let topk = graph.add_node(RelNode::TopK {
                input: wanted.input,
                order_by: wanted.keys,
                limit: Some(limit),
                offset: None,
            });
            graph
                .node_mut(wanted.above)
                .replace_child(wanted.input, topk);
            topk
        }
    };
    graph.node_mut(topk).replace_child(wanted.input, at);
    graph.first_rows.insert(topk, first);
    Some(())
}
