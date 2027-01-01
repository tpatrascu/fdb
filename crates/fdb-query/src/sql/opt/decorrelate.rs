//! Phase 1: Neumann & Kemper `Apply` subquery decorrelation / unnesting.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::sql::binder::{
    AggKind, CteId, JoinKind, WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits,
    WindowFuncKind,
};
use crate::sql::expr::{BinaryOp, ScalarFunc};
use crate::sql::ir::lower::{collect_subtree_col_refs, try_extract_join_eq_key};
use crate::sql::ir::{
    ApplyKind, ColId, JoinEqKey, MirExpr, NodeId, OrderKey, PlanGraph, RecMember, RecursiveMode,
    RecursiveSelfRole, RelNode,
};
use crate::types::{DataType, Value};

/// Eliminate every `RelNode::Apply` in `graph`, rewriting uncorrelated and correlated
/// subqueries into `Join` (+ deduplicated domain `Distinct` when needed).
pub fn decorrelate(graph: &mut PlanGraph) -> Result<()> {
    // Process Apply nodes bottom-up so nested subqueries are unnested first.
    let topo = graph.topological_order()?;
    let mut apply_nodes: Vec<NodeId> = topo
        .into_iter()
        .filter(|&id| matches!(graph.node(id), RelNode::Apply { .. }))
        .collect();

    if apply_nodes.is_empty() {
        return Ok(());
    }

    let mut replacements: BTreeMap<NodeId, NodeId> = BTreeMap::new();

    for app_id in apply_nodes.drain(..) {
        // Apply any prior child replacements to this node first.
        apply_replacements_to_node(graph, app_id, &replacements);

        let RelNode::Apply {
            outer,
            inner,
            kind,
            correlated_cols,
        } = graph.node(app_id).clone()
        else {
            continue;
        };

        let new_node = unnest_apply(graph, outer, inner, kind, correlated_cols)?;
        replacements.insert(app_id, new_node);

        // Update all remaining nodes in the graph that reference `app_id`.
        if graph.root == app_id {
            graph.root = new_node;
        }
        for nid in 0..graph.nodes.len() {
            if nid != app_id.0 as usize {
                graph.nodes[nid].replace_child(app_id, new_node);
            }
        }
    }

    graph.compact()?;
    Ok(())
}

fn apply_replacements_to_node(
    graph: &mut PlanGraph,
    node_id: NodeId,
    replacements: &BTreeMap<NodeId, NodeId>,
) {
    for (&old, &new) in replacements {
        graph.node_mut(node_id).replace_child(old, new);
    }
}

fn unnest_apply(
    graph: &mut PlanGraph,
    outer: NodeId,
    inner: NodeId,
    kind: ApplyKind,
    mut correlated_cols: Vec<ColId>,
) -> Result<NodeId> {
    let schemas = graph.compute_output_schemas()?;
    let outer_cols = schemas[outer.0 as usize].clone();
    let inner_cols = schemas[inner.0 as usize].clone();

    // Case 1: Uncorrelated Apply -> direct Join (zero domain scan).
    if correlated_cols.is_empty() {
        return Ok(match kind {
            ApplyKind::Inner => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Cross,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: None,
            }),
            ApplyKind::Semi => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Semi,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: None,
            }),
            ApplyKind::Anti => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Anti,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: None,
            }),
            ApplyKind::Left => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
                range_pred: None,
                method: None,
            }),
            ApplyKind::Single { out_col } => {
                let inner_single = inner_cols[0];
                let renamed = graph.add_node(RelNode::Project {
                    input: inner,
                    exprs: vec![(out_col, MirExpr::Col(inner_single))],
                });
                graph.add_node(RelNode::Join {
                    left: outer,
                    right: renamed,
                    kind: JoinKind::Single,
                    mark_col: None,
                    eq_keys: Vec::new(),
                    residual: Vec::new(),
                    range_pred: None,
                    method: None,
                })
            }
            ApplyKind::Mark {
                out_col,
                is_in,
                predicate,
            } => {
                let (eq_keys, residual) = if !is_in {
                    let left_set: BTreeSet<ColId> = outer_cols.iter().copied().collect();
                    let right_set: BTreeSet<ColId> = inner_cols.iter().copied().collect();
                    split_join_preds(predicate.into_iter().collect(), &left_set, &right_set)
                } else {
                    (Vec::new(), predicate.into_iter().collect())
                };
                graph.add_node(RelNode::Join {
                    left: outer,
                    right: inner,
                    kind: JoinKind::Mark { is_in },
                    mark_col: Some(out_col),
                    eq_keys,
                    residual,
                    range_pred: None,
                    method: None,
                })
            }
        });
    }

    let corr_set: BTreeSet<ColId> = correlated_cols.iter().copied().collect();

    // Case 2: Direct fast-path unnesting when inner is a simple Filter (or Project over Filter)
    // over a non-correlated base subtree — avoids introducing a Distinct domain spool.
    let native = super::stats::subplan_any_expr(graph, inner, MirExpr::has_udf);
    if !native
        && let Some(fast) =
            try_direct_fast_unnest(graph, outer, inner, &kind, &corr_set, &outer_cols)?
    {
        return Ok(fast);
    }

    // Case 3: General Neumann & Kemper unnesting with deduplicated domain `D`.
    // Equal outer values can share a deterministic result. Give each outer
    // row a distinct domain key when sharing would merge volatile calls.
    let distinct_rows = native && super::stats::subplan_is_non_deterministic(graph, inner);
    let outer = if distinct_rows {
        let row = graph.mint_col("__corr_row", DataType::Int64, false);
        correlated_cols.push(row);
        graph.add_node(RelNode::Window {
            input: outer,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            funcs: vec![(
                row,
                crate::sql::ir::MirWindowExpr {
                    func: WindowFuncKind::RowNumber,
                    args: Vec::new(),
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Rows,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                    nullable: false,
                },
            )],
            most: None,
        })
    } else {
        outer
    };
    let d_cols: Vec<ColId> = correlated_cols
        .iter()
        .map(|&c| {
            let info = graph.col_info(c).clone();
            graph.mint_col(
                format!("__dom_{}", info.name),
                info.data_type,
                info.nullable,
            )
        })
        .collect();
    let d_proj_exprs: Vec<(ColId, MirExpr)> = d_cols
        .iter()
        .zip(correlated_cols.iter())
        .map(|(&dc, &oc)| (dc, MirExpr::Col(oc)))
        .collect();
    let d_proj = graph.add_node(RelNode::Project {
        input: outer,
        exprs: d_proj_exprs,
    });
    let d_node = graph.add_node(RelNode::Distinct { input: d_proj });
    graph.correlation_domains.insert(d_node);

    let corr_map: BTreeMap<ColId, ColId> = correlated_cols
        .iter()
        .copied()
        .zip(d_cols.iter().copied())
        .collect();

    let mut memo = DependentJoinMemo::new();
    let (unnested_inner, cur_d_cols, unnested_inner_cols, inner_remap) = push_dependent_join(
        graph, &schemas, d_node, &d_cols, &corr_map, inner, &mut memo,
    )?;

    let eq_keys: Vec<JoinEqKey> = correlated_cols
        .iter()
        .zip(cur_d_cols.iter())
        .map(|(&oc, &dc)| JoinEqKey {
            left: MirExpr::Col(oc),
            right: MirExpr::Col(dc),
            null_safe: true,
        })
        .collect();

    let project_outer = distinct_rows
        && matches!(
            kind,
            ApplyKind::Semi | ApplyKind::Anti | ApplyKind::Mark { .. }
        );
    let mark = if let ApplyKind::Mark { out_col, .. } = &kind {
        Some(*out_col)
    } else {
        None
    };
    let result = match kind {
        ApplyKind::Inner => {
            let joined = graph.add_node(RelNode::Join {
                left: outer,
                right: unnested_inner,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys,
                residual: Vec::new(),
                range_pred: None,
                method: None,
            });
            // Strip domain columns `cur_d_cols` so output matches `outer_cols ++ inner_cols`.
            let mut exprs: Vec<(ColId, MirExpr)> =
                outer_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            exprs.extend(unnested_inner_cols.iter().map(|&c| (c, MirExpr::Col(c))));
            graph.add_node(RelNode::Project {
                input: joined,
                exprs,
            })
        }
        ApplyKind::Semi => graph.add_node(RelNode::Join {
            left: outer,
            right: unnested_inner,
            kind: JoinKind::Semi,
            mark_col: None,
            eq_keys,
            residual: Vec::new(),
            range_pred: None,
            method: None,
        }),
        ApplyKind::Anti => graph.add_node(RelNode::Join {
            left: outer,
            right: unnested_inner,
            kind: JoinKind::Anti,
            mark_col: None,
            eq_keys,
            residual: Vec::new(),
            range_pred: None,
            method: None,
        }),
        ApplyKind::Left => {
            let joined = graph.add_node(RelNode::Join {
                left: outer,
                right: unnested_inner,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys,
                residual: Vec::new(),
                range_pred: None,
                method: None,
            });
            // Strip domain columns `cur_d_cols` so output matches `outer_cols ++ inner_cols`.
            let mut exprs: Vec<(ColId, MirExpr)> =
                outer_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            exprs.extend(unnested_inner_cols.iter().map(|&c| (c, MirExpr::Col(c))));
            graph.add_node(RelNode::Project {
                input: joined,
                exprs,
            })
        }
        ApplyKind::Single { out_col } => {
            let val_col = unnested_inner_cols[0];
            let mut proj_exprs: Vec<(ColId, MirExpr)> =
                cur_d_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            proj_exprs.push((out_col, MirExpr::Col(val_col)));
            let proj_inner = graph.add_node(RelNode::Project {
                input: unnested_inner,
                exprs: proj_exprs,
            });
            let joined = graph.add_node(RelNode::Join {
                left: outer,
                right: proj_inner,
                kind: JoinKind::Single,
                mark_col: None,
                eq_keys,
                residual: Vec::new(),
                range_pred: None,
                method: None,
            });
            let mut out_exprs: Vec<(ColId, MirExpr)> =
                outer_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            out_exprs.push((out_col, MirExpr::Col(out_col)));
            graph.add_node(RelNode::Project {
                input: joined,
                exprs: out_exprs,
            })
        }
        ApplyKind::Mark {
            out_col,
            is_in,
            predicate,
        } => {
            let residual = predicate
                .map(|p| {
                    if inner_remap.is_empty() {
                        p
                    } else {
                        p.remap_cols(&inner_remap)
                    }
                })
                .into_iter()
                .collect();
            graph.add_node(RelNode::Join {
                left: outer,
                right: unnested_inner,
                kind: JoinKind::Mark { is_in },
                mark_col: Some(out_col),
                eq_keys,
                residual,
                range_pred: None,
                method: None,
            })
        }
    };
    if project_outer {
        let exprs = outer_cols
            .into_iter()
            .chain(mark)
            .map(|c| (c, MirExpr::Col(c)))
            .collect();
        Ok(graph.add_node(RelNode::Project {
            input: result,
            exprs,
        }))
    } else {
        Ok(result)
    }
}

fn try_direct_fast_unnest(
    graph: &mut PlanGraph,
    outer: NodeId,
    inner: NodeId,
    kind: &ApplyKind,
    corr_set: &BTreeSet<ColId>,
    outer_cols: &[ColId],
) -> Result<Option<NodeId>> {
    // Never merge inner WHERE filter with `Mark { is_in: true }` predicate because
    // a NULL filter row is excluded from the subquery, whereas a NULL IN value yields NULL.
    if matches!(kind, ApplyKind::Mark { is_in: true, .. }) {
        return Ok(None);
    }

    let left_set: BTreeSet<ColId> = outer_cols.iter().copied().collect();

    match kind {
        ApplyKind::Inner => {
            // Fast path 1: bare correlated table function (`FROM p, unnest(p.path)` or
            // `FROM t CROSS JOIN LATERAL generate_series(1, t.n)`) attaches `outer` directly
            // as the streaming flat-map input with zero `Distinct` domain or hash join.
            if let RelNode::TableFunc {
                input: None,
                kind: tf_kind,
                args,
                output_cols,
            } = graph.node(inner).clone()
            {
                return Ok(Some(graph.add_node(RelNode::TableFunc {
                    input: Some(outer),
                    kind: tf_kind,
                    args,
                    output_cols,
                })));
            }
            // Fast path 2: Filter(P, uncorrelated_base) -> direct Inner Join.
            let mut cur = inner;
            let mut pulled_preds = Vec::new();
            let mut seen_filter = false;
            while let RelNode::Filter { input, predicates } = graph.node(cur).clone() {
                seen_filter = true;
                pulled_preds.extend(predicates);
                cur = input;
            }
            if !seen_filter || subtree_uses_any(graph, cur, corr_set) {
                return Ok(None);
            }
            let schemas = graph.compute_output_schemas()?;
            let right_set: BTreeSet<ColId> = schemas[cur.0 as usize].iter().copied().collect();
            let (eq_keys, residual) = split_join_preds(pulled_preds, &left_set, &right_set);
            Ok(Some(graph.add_node(RelNode::Join {
                left: outer,
                right: cur,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys,
                residual,
                range_pred: None,
                method: None,
            })))
        }
        ApplyKind::Semi | ApplyKind::Anti | ApplyKind::Mark { is_in: false, .. } => {
            // Unwrap a top Project (if its expressions don't affect row existence) + Filter(s)
            // over a non-correlated base subtree.
            let mut cur = inner;
            let mut pulled_preds = Vec::new();
            let mut seen_filter = false;
            loop {
                match graph.node(cur).clone() {
                    RelNode::Project { input, exprs } if !seen_filter => {
                        // Project on top of EXISTS/IN doesn't change row multiplicity unless
                        // a Filter above references its projected cols (handled by `!seen_filter`).
                        let _ = exprs;
                        cur = input;
                    }
                    RelNode::Filter { input, predicates } => {
                        seen_filter = true;
                        pulled_preds.extend(predicates);
                        cur = input;
                    }
                    _ => break,
                }
            }
            if !seen_filter || subtree_uses_any(graph, cur, corr_set) {
                return Ok(None);
            }
            let schemas = graph.compute_output_schemas()?;
            let right_set: BTreeSet<ColId> = schemas[cur.0 as usize].iter().copied().collect();
            let (eq_keys, residual) = split_join_preds(pulled_preds, &left_set, &right_set);
            let (jkind, mark_col) = match kind {
                ApplyKind::Semi => (JoinKind::Semi, None),
                ApplyKind::Anti => (JoinKind::Anti, None),
                ApplyKind::Mark { out_col, is_in, .. } => {
                    (JoinKind::Mark { is_in: *is_in }, Some(*out_col))
                }
                _ => unreachable!(),
            };
            Ok(Some(graph.add_node(RelNode::Join {
                left: outer,
                right: cur,
                kind: jkind,
                mark_col,
                eq_keys,
                residual,
                range_pred: None,
                method: None,
            })))
        }
        ApplyKind::Single { out_col } => {
            // Pattern: Project([(c, expr)], Filter(P, base)) where expr & base have no outer refs.
            let (proj_expr, base, preds) = match graph.node(inner).clone() {
                RelNode::Project { input, exprs } if exprs.len() == 1 => {
                    let mut expr_refs = BTreeSet::new();
                    exprs[0].1.collect_cols(&mut expr_refs);
                    if expr_refs.iter().any(|c| corr_set.contains(c)) {
                        return Ok(None);
                    }
                    let RelNode::Filter {
                        input: f_in,
                        predicates,
                    } = graph.node(input).clone()
                    else {
                        return Ok(None);
                    };
                    (Some(exprs[0].1.clone()), f_in, predicates)
                }
                RelNode::Filter { input, predicates } => (None, input, predicates),
                _ => return Ok(None),
            };
            if subtree_uses_any(graph, base, corr_set) {
                return Ok(None);
            }
            let schemas = graph.compute_output_schemas()?;
            let base_cols = schemas[base.0 as usize].clone();
            let val_expr = proj_expr.unwrap_or_else(|| MirExpr::Col(base_cols[0]));
            // Keep base cols + minted `out_col` on the right side so join predicates can still
            // reference `base_cols`, then project `outer_cols ++ [out_col]`.
            let mut right_exprs: Vec<(ColId, MirExpr)> =
                base_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            right_exprs.push((*out_col, val_expr));
            let right_node = graph.add_node(RelNode::Project {
                input: base,
                exprs: right_exprs,
            });
            let right_set: BTreeSet<ColId> = base_cols.iter().copied().collect();
            let (eq_keys, residual) = split_join_preds(preds, &left_set, &right_set);
            let joined = graph.add_node(RelNode::Join {
                left: outer,
                right: right_node,
                kind: JoinKind::Single,
                mark_col: None,
                eq_keys,
                residual,
                range_pred: None,
                method: None,
            });
            let mut final_exprs: Vec<(ColId, MirExpr)> =
                outer_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            final_exprs.push((*out_col, MirExpr::Col(*out_col)));
            Ok(Some(graph.add_node(RelNode::Project {
                input: joined,
                exprs: final_exprs,
            })))
        }
        _ => Ok(None),
    }
}

/// Clone a domain node reference with fresh `ColId`s (via a 1-node renaming `Project`) so
/// `d_node` stays shared while every consumer gets disjoint SSA `ColId`s.
fn clone_domain_ref(
    graph: &mut PlanGraph,
    d_node: NodeId,
    d_cols: &[ColId],
) -> (NodeId, Vec<ColId>) {
    let fresh: Vec<ColId> = d_cols
        .iter()
        .map(|&dc| {
            let info = graph.col_info(dc).clone();
            graph.mint_col(info.name, info.data_type, info.nullable)
        })
        .collect();
    let exprs: Vec<(ColId, MirExpr)> = fresh
        .iter()
        .zip(d_cols.iter())
        .map(|(&fc, &dc)| (fc, MirExpr::Col(dc)))
        .collect();
    let proj = graph.add_node(RelNode::Project {
        input: d_node,
        exprs,
    });
    (proj, fresh)
}

type DependentJoinMemo = BTreeMap<NodeId, (NodeId, Vec<ColId>, Vec<ColId>)>;
type DependentJoinResult = (NodeId, Vec<ColId>, Vec<ColId>, BTreeMap<ColId, ColId>);

fn build_local_map(
    corr_map: &BTreeMap<ColId, ColId>,
    cur_d: &[ColId],
    child_remap: &BTreeMap<ColId, ColId>,
) -> BTreeMap<ColId, ColId> {
    let mut map: BTreeMap<ColId, ColId> = corr_map
        .keys()
        .copied()
        .zip(cur_d.iter().copied())
        .collect();
    for (&old, &new) in child_remap {
        map.insert(old, new);
    }
    map
}

fn expr_uses_any(expr: &MirExpr, target_cols: &BTreeSet<ColId>) -> bool {
    let mut refs = BTreeSet::new();
    expr.collect_cols(&mut refs);
    refs.iter().any(|c| target_cols.contains(c))
}

/// Push dependent join `D ⋈ node` down through `node`, returning
/// `(unnested_node, current_domain_cols, node_output_cols, out_col_remap)`.
///
/// Invariant: the output schema of `unnested_node` is strictly
/// `current_domain_cols ++ node_output_cols`.
/// `out_col_remap` maps any original output `ColId` of `node_id` whose `ColId` changed
/// (for instance, when cloning a memoized shared CTE or domain node) to its fresh `ColId`.
fn push_dependent_join(
    graph: &mut PlanGraph,
    orig_schemas: &[Vec<ColId>],
    d_node: NodeId,
    d_cols: &[ColId],
    corr_map: &BTreeMap<ColId, ColId>,
    node_id: NodeId,
    memo: &mut DependentJoinMemo,
) -> Result<DependentJoinResult> {
    // Decide which children need a domain at entry, before a shared child
    // can change the memo. Finish frames consume results in original input order.
    #[derive(PartialEq)]
    enum Side {
        Both,
        Left,
        Right,
    }
    enum Task {
        Visit(NodeId),
        Finish(NodeId, usize, Side),
    }
    let corr_keys: BTreeSet<_> = corr_map.keys().copied().collect();
    // Recursive CTEs that now carry `D`, with their new ids. Their self-references carry it too.
    let mut lifted: BTreeMap<CteId, CteId> = BTreeMap::new();
    let mut work = vec![Task::Visit(node_id)];
    let mut built = Vec::new();
    while let Some(task) = work.pop() {
        let (node_id, start, side) = match task {
            Task::Finish(id, start, side) => (id, start, side),
            Task::Visit(node_id) => {
                let orig_out_cols = orig_schemas[node_id.0 as usize].clone();

                // Memoization hit on a shared DAG node (e.g., correlated CTE referenced multiple times,
                // or a correlated inner Apply's outer/domain subgraph): clone its output schema via a
                // single renaming Project so the shared decorrelated subgraph stays SSA-valid.
                if let Some((memo_node, memo_d, memo_out)) = memo.get(&node_id).cloned() {
                    if matches!(graph.node(node_id), RelNode::RecursiveGroup { .. }) {
                        // A group has no columns of its own to rename.
                        built.push((memo_node, memo_d, memo_out, BTreeMap::new()));
                        continue;
                    }
                    let fresh_d: Vec<ColId> = memo_d
                        .iter()
                        .map(|&dc| {
                            let info = graph.col_info(dc).clone();
                            graph.mint_col(info.name, info.data_type, info.nullable)
                        })
                        .collect();
                    let fresh_out: Vec<ColId> = memo_out
                        .iter()
                        .map(|&oc| {
                            let info = graph.col_info(oc).clone();
                            graph.mint_col(info.name, info.data_type, info.nullable)
                        })
                        .collect();
                    let mut exprs: Vec<(ColId, MirExpr)> = fresh_d
                        .iter()
                        .zip(memo_d.iter())
                        .map(|(&fc, &mc)| (fc, MirExpr::Col(mc)))
                        .collect();
                    exprs.extend(
                        fresh_out
                            .iter()
                            .zip(memo_out.iter())
                            .map(|(&fc, &mc)| (fc, MirExpr::Col(mc))),
                    );
                    let proj = graph.add_node(RelNode::Project {
                        input: memo_node,
                        exprs,
                    });
                    let out_remap: BTreeMap<ColId, ColId> = orig_out_cols
                        .iter()
                        .copied()
                        .zip(fresh_out.iter().copied())
                        .collect();
                    built.push((proj, fresh_d, fresh_out, out_remap));
                    continue;
                }

                // Base case: subtree has zero references to correlated outer columns. The join must
                // be below a `Negate`, because no join accepts negated rows.
                if !matches!(graph.node(node_id), RelNode::Negate { .. })
                    && !subtree_needs_domain(graph, node_id, &corr_keys, &lifted)
                {
                    let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                    let joined = graph.add_node(RelNode::Join {
                        left: d_ref,
                        right: node_id,
                        kind: JoinKind::Cross,
                        mark_col: None,
                        eq_keys: Vec::new(),
                        residual: Vec::new(),
                        range_pred: None,
                        method: None,
                    });
                    memo.insert(node_id, (joined, d_fresh.clone(), orig_out_cols.clone()));
                    built.push((joined, d_fresh, orig_out_cols, BTreeMap::new()));
                    continue;
                }

                if let RelNode::RecursiveGroup { members } = graph.node(node_id) {
                    let ids: Vec<CteId> = members.iter().map(|m| m.cte_id).collect();
                    for old in ids {
                        let new = graph.mint_cte_id();
                        let name = graph.cte_names.get(&old).cloned().unwrap_or_default();
                        graph.cte_names.insert(new, name);
                        lifted.insert(old, new);
                    }
                }

                let node = graph.node(node_id);
                let mut side = Side::Both;
                let mut inputs = node.children();
                match node {
                    RelNode::Filter { input, .. }
                        if !subtree_needs_domain(graph, *input, &corr_keys, &lifted)
                            && !memo.contains_key(input) =>
                    {
                        inputs.clear()
                    }
                    RelNode::Join {
                        left,
                        right,
                        kind,
                        eq_keys,
                        range_pred,
                        ..
                    } => {
                        let l_corr = subtree_needs_domain(graph, *left, &corr_keys, &lifted);
                        let r_corr = subtree_needs_domain(graph, *right, &corr_keys, &lifted);
                        let rp_r_corr = range_pred
                            .as_ref()
                            .is_some_and(|rp| expr_uses_any(&rp.right_ts, &corr_keys));
                        let rp_l_corr = range_pred
                            .as_ref()
                            .is_some_and(|rp| expr_uses_any(&rp.left_ts, &corr_keys));
                        if *kind != JoinKind::Full
                            && l_corr
                            && !r_corr
                            && !rp_r_corr
                            && !eq_keys.iter().any(|k| expr_uses_any(&k.right, &corr_keys))
                            && !memo.contains_key(right)
                        {
                            side = Side::Left;
                            inputs.truncate(1);
                        } else if !l_corr
                            && r_corr
                            && !rp_l_corr
                            && matches!(kind, JoinKind::Inner | JoinKind::Cross)
                            && !eq_keys.iter().any(|k| expr_uses_any(&k.left, &corr_keys))
                            && !memo.contains_key(left)
                        {
                            side = Side::Right;
                            inputs.remove(0);
                        }
                    }
                    _ => {}
                }
                work.push(Task::Finish(node_id, built.len(), side));
                work.extend(inputs.into_iter().rev().map(Task::Visit));
                continue;
            }
        };
        let orig_out_cols = orig_schemas[node_id.0 as usize].clone();
        let mut children = built.drain(start..);
        let (res_node, res_d, res_out, res_remap) = match graph.node(node_id).clone() {
            RelNode::Filter { input, predicates } => {
                if children.len() == 0 {
                    // Directly join `D` with `input` using the remapped filter predicates!
                    let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                    let local_map: BTreeMap<ColId, ColId> = corr_map
                        .keys()
                        .copied()
                        .zip(d_fresh.iter().copied())
                        .collect();
                    let remapped: Vec<MirExpr> = predicates
                        .iter()
                        .map(|p| p.remap_cols(&local_map))
                        .collect();
                    let left_set: BTreeSet<ColId> = d_fresh.iter().copied().collect();
                    let right_set: BTreeSet<ColId> =
                        orig_schemas[input.0 as usize].iter().copied().collect();
                    let (eq_keys, residual) = split_join_preds(remapped, &left_set, &right_set);
                    let joined = graph.add_node(RelNode::Join {
                        left: d_ref,
                        right: input,
                        kind: JoinKind::Inner,
                        mark_col: None,
                        eq_keys,
                        residual,
                        range_pred: None,
                        method: None,
                    });
                    (joined, d_fresh, orig_out_cols, BTreeMap::new())
                } else {
                    let (child, cur_d, child_cols, child_remap) =
                        children.next().expect("scheduled dependent input");
                    let local_map = build_local_map(corr_map, &cur_d, &child_remap);
                    let remapped: Vec<MirExpr> = predicates
                        .iter()
                        .map(|p| p.remap_cols(&local_map))
                        .collect();
                    let filt = graph.add_node(RelNode::Filter {
                        input: child,
                        predicates: remapped,
                    });
                    (filt, cur_d, child_cols, child_remap)
                }
            }
            RelNode::Project { input: _, exprs } => {
                let (child, cur_d, _, child_remap) =
                    children.next().expect("scheduled dependent input");
                let local_map = build_local_map(corr_map, &cur_d, &child_remap);
                let mut new_exprs: Vec<(ColId, MirExpr)> =
                    cur_d.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                let mut out_cols = Vec::with_capacity(exprs.len());
                let mut out_remap = BTreeMap::new();
                let mut used_passthru = BTreeSet::new();
                for (c, e) in exprs {
                    let remapped_e = e.remap_cols(&local_map);
                    let out_c = if let Some(&remapped_c) = child_remap.get(&c) {
                        if matches!(&remapped_e, MirExpr::Col(rc) if *rc == remapped_c)
                            && used_passthru.insert(remapped_c)
                        {
                            out_remap.insert(c, remapped_c);
                            remapped_c
                        } else {
                            let info = graph.col_info(c).clone();
                            let fc = graph.mint_col(info.name, info.data_type, info.nullable);
                            out_remap.insert(c, fc);
                            fc
                        }
                    } else {
                        c
                    };
                    out_cols.push(out_c);
                    new_exprs.push((out_c, remapped_e));
                }
                let proj = graph.add_node(RelNode::Project {
                    input: child,
                    exprs: new_exprs,
                });
                (proj, cur_d, out_cols, out_remap)
            }
            RelNode::Aggregate {
                input: _,
                group_by,
                aggs,
            } => {
                let (child, cur_d, _, child_remap) =
                    children.next().expect("scheduled dependent input");
                let local_map = build_local_map(corr_map, &cur_d, &child_remap);

                let remapped_group_by: Vec<ColId> = group_by
                    .iter()
                    .map(|g| child_remap.get(g).copied().unwrap_or(*g))
                    .collect();
                let mut new_group_by = cur_d.clone();
                new_group_by.extend_from_slice(&remapped_group_by);

                if group_by.is_empty() {
                    // Ungrouped scalar aggregate: preserve exact SQL empty-group defaults
                    // (`COUNT`/`COUNT(*)` -> 0, others -> NULL) by left-joining `D` with the grouped aggregate.
                    let mut raw_aggs = Vec::with_capacity(aggs.len());
                    let mut post_proj_exprs = Vec::new();
                    let mut agg_out_cols = Vec::with_capacity(aggs.len());
                    for (orig_cid, a) in aggs {
                        let remapped = a.remap_cols(&local_map);
                        agg_out_cols.push(orig_cid);
                        if matches!(remapped.kind, AggKind::CountStar | AggKind::Count) {
                            let raw_cid = graph.mint_col(
                                format!("__raw_{}", graph.col_info(orig_cid).name),
                                remapped.output_type,
                                true,
                            );
                            raw_aggs.push((raw_cid, remapped));
                            post_proj_exprs.push((
                                orig_cid,
                                MirExpr::ScalarFunc {
                                    func: ScalarFunc::Coalesce,
                                    args: vec![
                                        MirExpr::Col(raw_cid),
                                        MirExpr::Literal(Value::Int64(0)),
                                    ],
                                },
                            ));
                        } else {
                            raw_aggs.push((orig_cid, remapped));
                            post_proj_exprs.push((orig_cid, MirExpr::Col(orig_cid)));
                        }
                    }
                    let agg_node = graph.add_node(RelNode::Aggregate {
                        input: child,
                        group_by: new_group_by,
                        aggs: raw_aggs,
                    });
                    let (d_left, d_left_cols) = clone_domain_ref(graph, d_node, d_cols);
                    let eq_keys: Vec<JoinEqKey> = d_left_cols
                        .iter()
                        .zip(cur_d.iter())
                        .map(|(&l, &r)| JoinEqKey {
                            left: MirExpr::Col(l),
                            right: MirExpr::Col(r),
                            null_safe: true,
                        })
                        .collect();
                    let lj = graph.add_node(RelNode::Join {
                        left: d_left,
                        right: agg_node,
                        kind: JoinKind::Left,
                        mark_col: None,
                        eq_keys,
                        residual: Vec::new(),
                        range_pred: None,
                        method: None,
                    });
                    let mut final_proj: Vec<(ColId, MirExpr)> = d_left_cols
                        .iter()
                        .map(|&dc| (dc, MirExpr::Col(dc)))
                        .collect();
                    final_proj.extend(post_proj_exprs);
                    let proj = graph.add_node(RelNode::Project {
                        input: lj,
                        exprs: final_proj,
                    });
                    (proj, d_left_cols, agg_out_cols, BTreeMap::new())
                } else {
                    let remapped_aggs: Vec<_> = aggs
                        .into_iter()
                        .map(|(c, a)| (c, a.remap_cols(&local_map)))
                        .collect();
                    let mut out_cols = remapped_group_by.clone();
                    out_cols.extend(remapped_aggs.iter().map(|(c, _)| *c));
                    let mut out_remap = BTreeMap::new();
                    for (&orig_g, &new_g) in group_by.iter().zip(remapped_group_by.iter()) {
                        if orig_g != new_g {
                            out_remap.insert(orig_g, new_g);
                        }
                    }
                    let agg_node = graph.add_node(RelNode::Aggregate {
                        input: child,
                        group_by: new_group_by,
                        aggs: remapped_aggs,
                    });
                    (agg_node, cur_d, out_cols, out_remap)
                }
            }
            RelNode::Distinct { .. } => {
                let (child, cur_d, child_cols, child_remap) =
                    children.next().expect("scheduled dependent input");
                let dist = graph.add_node(RelNode::Distinct { input: child });
                (dist, cur_d, child_cols, child_remap)
            }
            RelNode::Negate { .. } => {
                let (child, cur_d, child_cols, child_remap) =
                    children.next().expect("scheduled dependent input");
                let neg = graph.add_node(RelNode::Negate { input: child });
                (neg, cur_d, child_cols, child_remap)
            }
            RelNode::Boundary { .. } => {
                // Views and tables never read an outer row, so `D` normally joins above. If one
                // ever does, only its own expressions see `D`.
                let (child, cur_d, child_cols, child_remap) =
                    children.next().expect("scheduled dependent input");
                let boundary = graph.add_node(RelNode::Boundary { input: child });
                (boundary, cur_d, child_cols, child_remap)
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let mut new_inputs = Vec::with_capacity(inputs.len());
                for _ in inputs {
                    let (nb, _, _, _) = children.next().expect("scheduled dependent input");
                    new_inputs.push(nb);
                }
                let u_d_cols: Vec<ColId> = d_cols
                    .iter()
                    .map(|&dc| {
                        let info = graph.col_info(dc).clone();
                        graph.mint_col(info.name, info.data_type, info.nullable)
                    })
                    .collect();
                let mut new_out = u_d_cols.clone();
                new_out.extend_from_slice(&output_cols);
                let u = graph.add_node(RelNode::UnionAll {
                    inputs: new_inputs,
                    output_cols: new_out,
                });
                (u, u_d_cols, output_cols, BTreeMap::new())
            }
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
                range_pred,
                method: _,
            } => {
                if side == Side::Left {
                    let (nl, dl, _, l_remap) = children.next().expect("scheduled dependent input");
                    let local_map = build_local_map(corr_map, &dl, &l_remap);
                    let new_eq: Vec<JoinEqKey> = eq_keys
                        .into_iter()
                        .map(|k| JoinEqKey {
                            left: k.left.remap_cols(&local_map),
                            right: k.right,
                            null_safe: k.null_safe,
                        })
                        .collect();
                    let new_res: Vec<MirExpr> = residual
                        .into_iter()
                        .map(|r| r.remap_cols(&local_map))
                        .collect();
                    let new_rp = range_pred.map(|rp| rp.remap_cols(&local_map));
                    let out_cols: Vec<ColId> = orig_out_cols
                        .iter()
                        .map(|c| l_remap.get(c).copied().unwrap_or(*c))
                        .collect();
                    let j = graph.add_node(RelNode::Join {
                        left: nl,
                        right,
                        kind,
                        mark_col,
                        eq_keys: new_eq,
                        residual: new_res,
                        range_pred: new_rp,
                        method: None,
                    });
                    (j, dl, out_cols, l_remap)
                } else if side == Side::Right {
                    let (nr, dr, _, r_remap) = children.next().expect("scheduled dependent input");
                    let local_map = build_local_map(corr_map, &dr, &r_remap);
                    let new_eq: Vec<JoinEqKey> = eq_keys
                        .into_iter()
                        .map(|k| JoinEqKey {
                            left: k.left,
                            right: k.right.remap_cols(&local_map),
                            null_safe: k.null_safe,
                        })
                        .collect();
                    let new_res: Vec<MirExpr> = residual
                        .into_iter()
                        .map(|r| r.remap_cols(&local_map))
                        .collect();
                    let new_rp = range_pred.map(|rp| rp.remap_cols(&local_map));
                    let out_cols: Vec<ColId> = orig_out_cols
                        .iter()
                        .map(|c| r_remap.get(c).copied().unwrap_or(*c))
                        .collect();
                    let j = graph.add_node(RelNode::Join {
                        left,
                        right: nr,
                        kind,
                        mark_col,
                        eq_keys: new_eq,
                        residual: new_res,
                        range_pred: new_rp,
                        method: None,
                    });
                    // Reorder output columns so domain columns `dr` are strictly at the front
                    // (`dr ++ out_cols`), preserving positional alignment under `UnionAll`.
                    let mut proj_exprs: Vec<(ColId, MirExpr)> =
                        dr.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                    proj_exprs.extend(out_cols.iter().map(|&c| (c, MirExpr::Col(c))));
                    let proj = graph.add_node(RelNode::Project {
                        input: j,
                        exprs: proj_exprs,
                    });
                    (proj, dr, out_cols, r_remap)
                } else {
                    // Push D into both sides and equate their domain columns (null-safe).
                    let (nl, dl, _, l_remap) = children.next().expect("scheduled dependent input");
                    let (nr, dr, _, r_remap) = children.next().expect("scheduled dependent input");
                    let dl_map = build_local_map(corr_map, &dl, &l_remap);
                    let dr_map = build_local_map(corr_map, &dr, &r_remap);
                    let mut both_map = dl_map.clone();
                    for (&old, &new) in &r_remap {
                        both_map.insert(old, new);
                    }
                    let mut new_eq: Vec<JoinEqKey> = dl
                        .iter()
                        .zip(dr.iter())
                        .map(|(&l, &r)| JoinEqKey {
                            left: MirExpr::Col(l),
                            right: MirExpr::Col(r),
                            null_safe: true,
                        })
                        .collect();
                    for k in eq_keys {
                        new_eq.push(JoinEqKey {
                            left: k.left.remap_cols(&dl_map),
                            right: k.right.remap_cols(&dr_map),
                            null_safe: k.null_safe,
                        });
                    }
                    let new_res: Vec<MirExpr> = residual
                        .into_iter()
                        .map(|r| r.remap_cols(&both_map))
                        .collect();
                    let new_rp = range_pred.map(|rp| crate::sql::ir::RangeJoinPred {
                        left_ts: rp.left_ts.remap_cols(&dl_map),
                        right_ts: rp.right_ts.remap_cols(&dr_map),
                        mode: rp.mode,
                        asof_tie_cols: rp
                            .asof_tie_cols
                            .iter()
                            .map(|c| r_remap.get(c).copied().unwrap_or(*c))
                            .collect(),
                    });
                    let mut out_remap = BTreeMap::new();
                    let mut out_cols = Vec::with_capacity(orig_out_cols.len());
                    for &c in &orig_out_cols {
                        if let Some(&nc) = l_remap.get(&c).or_else(|| r_remap.get(&c)) {
                            out_remap.insert(c, nc);
                            out_cols.push(nc);
                        } else {
                            out_cols.push(c);
                        }
                    }
                    let eff_kind = if kind == JoinKind::Cross && !new_eq.is_empty() {
                        JoinKind::Inner
                    } else {
                        kind
                    };
                    let j = graph.add_node(RelNode::Join {
                        left: nl,
                        right: nr,
                        kind: eff_kind,
                        mark_col,
                        eq_keys: new_eq,
                        residual: new_res,
                        range_pred: new_rp,
                        method: None,
                    });
                    if matches!(
                        eff_kind,
                        JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                    ) {
                        (j, dl, out_cols, out_remap)
                    } else if eff_kind == JoinKind::Full {
                        // Either side's domain columns can be NULL-padded on unmatched rows;
                        // merge them with COALESCE(dl, dr) so every surviving row retains its
                        // correlation key.
                        for &c in dl.iter().chain(dr.iter()) {
                            graph.cols[c.0 as usize].nullable = true;
                        }
                        let mut d_merged = Vec::with_capacity(dl.len());
                        let mut proj_exprs: Vec<(ColId, MirExpr)> =
                            Vec::with_capacity(dl.len() + out_cols.len());
                        for (&l_dc, &r_dc) in dl.iter().zip(dr.iter()) {
                            let info = graph.col_info(l_dc).clone();
                            let merged = graph.mint_col(info.name, info.data_type, info.nullable);
                            d_merged.push(merged);
                            proj_exprs.push((
                                merged,
                                MirExpr::ScalarFunc {
                                    func: ScalarFunc::Coalesce,
                                    args: vec![MirExpr::Col(l_dc), MirExpr::Col(r_dc)],
                                },
                            ));
                        }
                        proj_exprs.extend(out_cols.iter().map(|&c| (c, MirExpr::Col(c))));
                        let p = graph.add_node(RelNode::Project {
                            input: j,
                            exprs: proj_exprs,
                        });
                        (p, d_merged, out_cols, out_remap)
                    } else {
                        // Drop duplicate `dr` columns from the output.
                        let mut proj_exprs: Vec<(ColId, MirExpr)> =
                            dl.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                        proj_exprs.extend(out_cols.iter().map(|&c| (c, MirExpr::Col(c))));
                        let p = graph.add_node(RelNode::Project {
                            input: j,
                            exprs: proj_exprs,
                        });
                        (p, dl, out_cols, out_remap)
                    }
                }
            }
            RelNode::Window {
                input: _,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                let (child, cur_d, child_cols, child_remap) =
                    children.next().expect("scheduled dependent input");
                let local_map = build_local_map(corr_map, &cur_d, &child_remap);
                let mut new_part: Vec<MirExpr> = cur_d.iter().map(|&dc| MirExpr::Col(dc)).collect();
                new_part.extend(partition_by.iter().map(|p| p.remap_cols(&local_map)));
                let new_ord: Vec<OrderKey> =
                    order_by.iter().map(|o| o.remap_cols(&local_map)).collect();
                let mut out_cols = child_cols;
                let new_funcs: Vec<_> = funcs
                    .into_iter()
                    .map(|(c, f)| {
                        out_cols.push(c);
                        (c, f.remap_cols(&local_map))
                    })
                    .collect();
                let win = graph.add_node(RelNode::Window {
                    input: child,
                    partition_by: new_part,
                    order_by: new_ord,
                    funcs: new_funcs,
                    most: None,
                });
                (win, cur_d, out_cols, child_remap)
            }
            RelNode::TopK {
                input: _,
                order_by,
                limit,
                offset,
            } => {
                let (child, cur_d, child_cols, child_remap) =
                    children.next().expect("scheduled dependent input");
                let local_map = build_local_map(corr_map, &cur_d, &child_remap);
                if limit.is_none() && offset.is_none() {
                    // Unbounded ORDER BY inside correlated subquery: preserve partition-local ordering.
                    (child, cur_d, child_cols, child_remap)
                } else {
                    // Rewrite per-outer-row LIMIT/OFFSET using ROW_NUMBER() OVER (PARTITION BY cur_d ORDER BY ...).
                    let rn_col = graph.mint_col("__corr_rn", DataType::Int64, false);
                    let part: Vec<MirExpr> = cur_d.iter().map(|&dc| MirExpr::Col(dc)).collect();
                    let ord: Vec<OrderKey> =
                        order_by.iter().map(|o| o.remap_cols(&local_map)).collect();
                    let win = graph.add_node(RelNode::Window {
                        input: child,
                        partition_by: part,
                        order_by: ord,
                        funcs: vec![(
                            rn_col,
                            crate::sql::ir::MirWindowExpr {
                                func: WindowFuncKind::RowNumber,
                                args: Vec::new(),
                                frame: WindowFrameSpec {
                                    units: WindowFrameUnits::Rows,
                                    start: WindowFrameBoundSpec::UnboundedPreceding,
                                    end: WindowFrameBoundSpec::CurrentRow,
                                },
                                output_type: DataType::Int64,
                                nullable: false,
                            },
                        )],
                        most: None,
                    });
                    let mut preds = Vec::new();
                    let off_expr = offset.map(|o| o.remap_cols(&local_map));
                    if let Some(ref off) = off_expr {
                        preds.push(MirExpr::Binary {
                            left: Box::new(MirExpr::Col(rn_col)),
                            op: BinaryOp::Gt,
                            right: Box::new(off.clone()),
                        });
                    }
                    if let Some(lim) = limit {
                        let lim_m = lim.remap_cols(&local_map);
                        let upper = match off_expr {
                            Some(off) => MirExpr::Binary {
                                left: Box::new(off),
                                op: BinaryOp::Add,
                                right: Box::new(lim_m),
                            },
                            None => lim_m,
                        };
                        preds.push(MirExpr::Binary {
                            left: Box::new(MirExpr::Col(rn_col)),
                            op: BinaryOp::Le,
                            right: Box::new(upper),
                        });
                    }
                    let filt = graph.add_node(RelNode::Filter {
                        input: win,
                        predicates: preds,
                    });
                    let mut proj_exprs: Vec<(ColId, MirExpr)> =
                        cur_d.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                    proj_exprs.extend(child_cols.iter().map(|&c| (c, MirExpr::Col(c))));
                    let proj = graph.add_node(RelNode::Project {
                        input: filt,
                        exprs: proj_exprs,
                    });
                    (proj, cur_d, child_cols, child_remap)
                }
            }
            RelNode::Values { cols, rows } => {
                if rows.is_empty() {
                    let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                    let mut empty_cols = d_fresh.clone();
                    empty_cols.extend_from_slice(&cols);
                    let _ = d_ref;
                    let emp = graph.add_node(RelNode::Empty { cols: empty_cols });
                    (emp, d_fresh, cols, BTreeMap::new())
                } else if rows.len() == 1 {
                    let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                    let local_map: BTreeMap<ColId, ColId> = corr_map
                        .keys()
                        .copied()
                        .zip(d_fresh.iter().copied())
                        .collect();
                    let mut exprs: Vec<(ColId, MirExpr)> =
                        d_fresh.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                    for (&c, e) in cols.iter().zip(rows[0].iter()) {
                        exprs.push((c, e.remap_cols(&local_map)));
                    }
                    let p = graph.add_node(RelNode::Project {
                        input: d_ref,
                        exprs,
                    });
                    (p, d_fresh, cols, BTreeMap::new())
                } else {
                    let mut branches = Vec::with_capacity(rows.len());
                    for r in rows {
                        let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                        let local_map: BTreeMap<ColId, ColId> = corr_map
                            .keys()
                            .copied()
                            .zip(d_fresh.iter().copied())
                            .collect();
                        let mut exprs: Vec<(ColId, MirExpr)> =
                            d_fresh.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                        for (&c, e) in cols.iter().zip(r.iter()) {
                            let ci = graph.col_info(c).clone();
                            let fc = graph.mint_col(ci.name, ci.data_type, ci.nullable);
                            exprs.push((fc, e.remap_cols(&local_map)));
                        }
                        branches.push(graph.add_node(RelNode::Project {
                            input: d_ref,
                            exprs,
                        }));
                    }
                    let u_d: Vec<ColId> = d_cols
                        .iter()
                        .map(|&dc| {
                            let info = graph.col_info(dc).clone();
                            graph.mint_col(info.name, info.data_type, info.nullable)
                        })
                        .collect();
                    let mut out = u_d.clone();
                    out.extend_from_slice(&cols);
                    let u = graph.add_node(RelNode::UnionAll {
                        inputs: branches,
                        output_cols: out,
                    });
                    (u, u_d, cols, BTreeMap::new())
                }
            }
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                if input.is_none() {
                    let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                    let local_map: BTreeMap<ColId, ColId> = corr_map
                        .keys()
                        .copied()
                        .zip(d_fresh.iter().copied())
                        .collect();
                    let new_args = args.iter().map(|a| a.remap_cols(&local_map)).collect();
                    let tf = graph.add_node(RelNode::TableFunc {
                        input: Some(d_ref),
                        kind,
                        args: new_args,
                        output_cols: output_cols.clone(),
                    });
                    (tf, d_fresh, output_cols, BTreeMap::new())
                } else {
                    let (child, cur_d, child_cols, child_remap) =
                        children.next().expect("scheduled dependent input");
                    let local_map = build_local_map(corr_map, &cur_d, &child_remap);
                    let new_args = args.iter().map(|a| a.remap_cols(&local_map)).collect();
                    let tf = graph.add_node(RelNode::TableFunc {
                        input: Some(child),
                        kind,
                        args: new_args,
                        output_cols: output_cols.clone(),
                    });
                    let mut out = child_cols;
                    out.extend_from_slice(&output_cols);
                    (tf, cur_d, out, child_remap)
                }
            }
            RelNode::RecursiveSelfRef { cte_id, role, cols } => {
                let fresh_d = mint_domain_cols(graph, d_cols);
                let leaf = graph.add_node(RelNode::RecursiveSelfRef {
                    cte_id: lifted[&cte_id],
                    role,
                    cols: [fresh_d.as_slice(), cols.as_slice()].concat(),
                });
                (leaf, fresh_d, cols, BTreeMap::new())
            }
            RelNode::RecursiveOutput {
                group: _,
                cte_id,
                cols,
            } => {
                let (group, ..) = children.next().expect("scheduled dependent input");
                let fresh_d = mint_domain_cols(graph, d_cols);
                let out = graph.add_node(RelNode::RecursiveOutput {
                    group,
                    cte_id: lifted[&cte_id],
                    cols: [fresh_d.as_slice(), cols.as_slice()].concat(),
                });
                (out, fresh_d, cols, BTreeMap::new())
            }
            RelNode::RecursiveGroup { members } => {
                // Run the recursions of all outer rows as one, with `D` in every row of every
                // member. No join or key then mixes rows of two of them.
                let mut new_members = Vec::with_capacity(members.len());
                for m in members {
                    let cte_id = lifted[&m.cte_id];
                    let mut anchors = Vec::with_capacity(m.anchors.len());
                    for _ in &m.anchors {
                        anchors.push(children.next().expect("scheduled dependent input").0);
                    }
                    let mut steps = Vec::with_capacity(m.steps.len());
                    for _ in &m.steps {
                        let (mut step, step_d, ..) =
                            children.next().expect("scheduled dependent input");
                        // The recursion of one outer row ends when its frontier is empty, while
                        // those of other rows go on. A step that returns rows for an empty
                        // frontier, such as an aggregate without GROUP BY, must not revive it.
                        if m.mode.is_keyed() && !reads_frontier_strictly(graph, step, cte_id) {
                            let frontier_d = mint_domain_cols(graph, d_cols);
                            let mut cols = frontier_d.clone();
                            cols.extend(mint_domain_cols(graph, &m.output_cols));
                            let frontier = graph.add_node(RelNode::RecursiveSelfRef {
                                cte_id,
                                role: RecursiveSelfRole::Working,
                                cols,
                            });
                            let eq_keys = step_d
                                .iter()
                                .zip(&frontier_d)
                                .map(|(&l, &r)| JoinEqKey {
                                    left: MirExpr::Col(l),
                                    right: MirExpr::Col(r),
                                    null_safe: true,
                                })
                                .collect();
                            step = graph.add_node(RelNode::Join {
                                left: step,
                                right: frontier,
                                kind: JoinKind::Semi,
                                mark_col: None,
                                eq_keys,
                                residual: Vec::new(),
                                range_pred: None,
                                method: None,
                            });
                        }
                        steps.push(step);
                    }
                    let mode = match m.mode {
                        RecursiveMode::Keyed {
                            key_col_indices,
                            keep_unchanged,
                        } => RecursiveMode::Keyed {
                            key_col_indices: (0..d_cols.len())
                                .chain(key_col_indices.iter().map(|k| k + d_cols.len()))
                                .collect(),
                            keep_unchanged,
                        },
                        mode => mode,
                    };
                    let mut output_cols = mint_domain_cols(graph, d_cols);
                    output_cols.extend(m.output_cols);
                    new_members.push(RecMember {
                        cte_id,
                        anchors,
                        steps,
                        mode,
                        output_cols,
                    });
                }
                let group = graph.add_node(RelNode::RecursiveGroup {
                    members: new_members,
                });
                (group, Vec::new(), Vec::new(), BTreeMap::new())
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "cannot decorrelate subquery containing {other:?}"
                )));
            }
        };

        // The copy of a marked node plays the same part.
        for marked in [&mut graph.correlation_domains, &mut graph.materialized] {
            if marked.contains(&node_id) {
                marked.insert(res_node);
            }
        }
        memo.insert(node_id, (res_node, res_d.clone(), res_out.clone()));
        debug_assert!(children.next().is_none());
        drop(children);
        built.push((res_node, res_d, res_out, res_remap));
    }
    Ok(built.pop().expect("dependent join root"))
}

/// Fresh columns with the names and types of `cols`.
fn mint_domain_cols(graph: &mut PlanGraph, cols: &[ColId]) -> Vec<ColId> {
    cols.iter()
        .map(|&c| {
            let info = graph.col_info(c).clone();
            graph.mint_col(info.name, info.data_type, info.nullable)
        })
        .collect()
}

/// Whether an empty frontier of `cte` makes `step` empty.
fn reads_frontier_strictly(graph: &PlanGraph, step: NodeId, cte: CteId) -> bool {
    crate::sql::planner::strict_leaf_nodes(graph, step)
        .into_iter()
        .any(|leaf| {
            matches!(
                graph.node(leaf),
                RelNode::RecursiveSelfRef { cte_id, role: RecursiveSelfRole::Working, .. }
                    if *cte_id == cte
            )
        })
}

/// Whether the rows of `node_id` depend on the outer row, through one of `target_cols` or a
/// self-reference to a CTE in `lifted`.
fn subtree_needs_domain(
    graph: &PlanGraph,
    node_id: NodeId,
    target_cols: &BTreeSet<ColId>,
    lifted: &BTreeMap<CteId, CteId>,
) -> bool {
    if subtree_uses_any(graph, node_id, target_cols) {
        return true;
    }
    if lifted.is_empty() {
        return false;
    }
    let mut seen = BTreeSet::new();
    let mut stack = vec![node_id];
    while let Some(id) = stack.pop() {
        if let RelNode::RecursiveSelfRef { cte_id, .. } = graph.node(id)
            && lifted.contains_key(cte_id)
        {
            return true;
        }
        if seen.insert(id) {
            stack.extend(graph.node(id).children());
        }
    }
    false
}

fn subtree_uses_any(graph: &PlanGraph, node_id: NodeId, target_cols: &BTreeSet<ColId>) -> bool {
    let mut visited = BTreeSet::new();
    let mut refs = BTreeSet::new();
    collect_subtree_col_refs(graph, node_id, &mut visited, &mut refs);
    refs.iter().any(|c| target_cols.contains(c))
}

fn split_join_preds(
    preds: Vec<MirExpr>,
    left_set: &BTreeSet<ColId>,
    right_set: &BTreeSet<ColId>,
) -> (Vec<JoinEqKey>, Vec<MirExpr>) {
    let mut eq_keys = Vec::new();
    let mut residual = Vec::new();
    for p in preds {
        for conj in MirExpr::split_conjuncts(p) {
            if let Some(key) = try_extract_join_eq_key(&conj, left_set, right_set) {
                eq_keys.push(key);
            } else {
                residual.push(conj);
            }
        }
    }
    (eq_keys, residual)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ir::validate::validate;
    use crate::sql::ir::{MirAggExpr, TableColRef};
    use crate::types::TableId;

    fn make_scan(graph: &mut PlanGraph, tid: u32, name: &str) -> (NodeId, ColId) {
        let c = graph.mint_col("k", DataType::Int64, true);
        let n = graph.add_node(RelNode::Scan {
            table_id: TableId(tid),
            table_name: name.into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        (n, c)
    }

    #[test]
    fn fast_path_correlated_semi_avoids_domain_distinct() {
        let mut g = PlanGraph::new();
        let (a, a_k) = make_scan(&mut g, 1, "a");
        let (b, b_k) = make_scan(&mut g, 2, "b");
        let inner_filt = g.add_node(RelNode::Filter {
            input: b,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b_k)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(a_k)),
            }],
        });
        let app = g.add_node(RelNode::Apply {
            outer: a,
            inner: inner_filt,
            kind: ApplyKind::Semi,
            correlated_cols: vec![a_k],
        });
        g.root = app;
        g.output_cols = vec![a_k];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        assert!(
            !g.nodes
                .iter()
                .any(|n| matches!(n, RelNode::Distinct { .. })),
            "fast path should not introduce Distinct domain:\n{}",
            g.explain_logical(None)
        );
        assert!(matches!(
            g.node(g.root),
            RelNode::Join {
                kind: JoinKind::Semi,
                eq_keys,
                ..
            } if eq_keys.len() == 1
        ));
    }

    #[test]
    fn correlated_count_star_preserves_zero_via_left_join_coalesce() {
        let mut g = PlanGraph::new();
        let (a, a_k) = make_scan(&mut g, 1, "a");
        let (b, b_k) = make_scan(&mut g, 2, "b");
        let inner_filt = g.add_node(RelNode::Filter {
            input: b,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b_k)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(a_k)),
            }],
        });
        let cnt_col = g.mint_col("cnt", DataType::Int64, false);
        let agg = g.add_node(RelNode::Aggregate {
            input: inner_filt,
            group_by: vec![],
            aggs: vec![(
                cnt_col,
                MirAggExpr {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        let out_col = g.mint_col("sub_cnt", DataType::Int64, true);
        let app = g.add_node(RelNode::Apply {
            outer: a,
            inner: agg,
            kind: ApplyKind::Single { out_col },
            correlated_cols: vec![a_k],
        });
        g.root = app;
        g.output_cols = vec![a_k, out_col];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        let text = g.explain_logical(None);
        assert!(
            text.contains("Coalesce"),
            "expected Coalesce for COUNT(*):\n{text}"
        );
        assert!(
            text.contains("IS NOT DISTINCT FROM"),
            "expected null-safe domain join:\n{text}"
        );
    }

    #[test]
    fn correlated_shared_cte_memoizes_without_duplicate_definers() {
        let mut g = PlanGraph::new();
        let (oa, oa_g) = make_scan(&mut g, 1, "oa");
        let (b1, b1_g) = make_scan(&mut g, 2, "b1");
        let cte_filt = g.add_node(RelNode::Filter {
            input: b1,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b1_g)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(oa_g)),
            }],
        });
        let cte_cnt = g.mint_col("cnt", DataType::Int64, false);
        let cte_agg = g.add_node(RelNode::Aggregate {
            input: cte_filt,
            group_by: vec![b1_g],
            aggs: vec![(
                cte_cnt,
                MirAggExpr {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });

        let c1_g = g.mint_col("g", DataType::Int64, true);
        let c1_cnt = g.mint_col("cnt", DataType::Int64, false);
        let c1 = g.add_node(RelNode::Project {
            input: cte_agg,
            exprs: vec![(c1_g, MirExpr::Col(b1_g)), (c1_cnt, MirExpr::Col(cte_cnt))],
        });

        let c2_g = g.mint_col("g", DataType::Int64, true);
        let c2_cnt = g.mint_col("cnt", DataType::Int64, false);
        let c2 = g.add_node(RelNode::Project {
            input: cte_agg,
            exprs: vec![(c2_g, MirExpr::Col(b1_g)), (c2_cnt, MirExpr::Col(cte_cnt))],
        });

        let join = g.add_node(RelNode::Join {
            left: c1,
            right: c2,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![
                JoinEqKey {
                    left: MirExpr::Col(c1_g),
                    right: MirExpr::Col(c2_g),
                    null_safe: false,
                },
                JoinEqKey {
                    left: MirExpr::Col(c1_cnt),
                    right: MirExpr::Col(c2_cnt),
                    null_safe: false,
                },
            ],
            residual: vec![],
            range_pred: None,
            method: None,
        });

        let app = g.add_node(RelNode::Apply {
            outer: oa,
            inner: join,
            kind: ApplyKind::Semi,
            correlated_cols: vec![oa_g],
        });
        g.root = app;
        g.output_cols = vec![oa_g];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        let agg_count = g
            .nodes
            .iter()
            .filter(|n| matches!(n, RelNode::Aggregate { .. }))
            .count();
        assert_eq!(
            agg_count,
            1,
            "shared correlated CTE aggregate should be decorrelated once:\n{}",
            g.explain_logical(None)
        );
    }

    #[test]
    fn union_all_over_right_correlated_inner_join_aligns_domain_columns() {
        let mut g = PlanGraph::new();
        let oa_tag = g.mint_col("tag", DataType::VarChar, true);
        let oa = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "oa".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), oa_tag)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });

        // Branch 1: Join(Inner, uncorrelated_left, correlated_right)
        let (l_scan, l_k) = make_scan(&mut g, 2, "l");
        let r_k = g.mint_col("k", DataType::Int64, true);
        let r_tag = g.mint_col("tag", DataType::VarChar, true);
        let r_scan = g.add_node(RelNode::Scan {
            table_id: TableId(3),
            table_name: "r".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), r_k), (TableColRef::User(1), r_tag)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let r_filt = g.add_node(RelNode::Filter {
            input: r_scan,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(r_tag)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(oa_tag)),
            }],
        });
        let branch1 = g.add_node(RelNode::Join {
            left: l_scan,
            right: r_filt,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(l_k),
                right: MirExpr::Col(r_k),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });

        // Branch 2: correlated Filter with matching [Int64, Int64, VarChar] output schema
        let b2_l = g.mint_col("lk", DataType::Int64, true);
        let b2_r = g.mint_col("rk", DataType::Int64, true);
        let b2_tag = g.mint_col("tag", DataType::VarChar, true);
        let b2_scan = g.add_node(RelNode::Scan {
            table_id: TableId(4),
            table_name: "b2".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), b2_l),
                (TableColRef::User(1), b2_r),
                (TableColRef::User(2), b2_tag),
            ],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let branch2 = g.add_node(RelNode::Filter {
            input: b2_scan,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b2_tag)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(oa_tag)),
            }],
        });

        let u0 = g.mint_col("u0", DataType::Int64, true);
        let u1 = g.mint_col("u1", DataType::Int64, true);
        let u2 = g.mint_col("u2", DataType::VarChar, true);
        let union = g.add_node(RelNode::UnionAll {
            inputs: vec![branch1, branch2],
            output_cols: vec![u0, u1, u2],
        });

        let app = g.add_node(RelNode::Apply {
            outer: oa,
            inner: union,
            kind: ApplyKind::Semi,
            correlated_cols: vec![oa_tag],
        });
        g.root = app;
        g.output_cols = vec![oa_tag];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        let schemas = g.compute_output_schemas().unwrap();
        let u_node = g
            .nodes
            .iter()
            .find(|n| matches!(n, RelNode::UnionAll { .. }))
            .expect("expected UnionAll after decorrelation");
        let RelNode::UnionAll {
            inputs,
            output_cols,
        } = u_node
        else {
            unreachable!()
        };
        let expected_types = vec![
            DataType::VarChar,
            DataType::Int64,
            DataType::Int64,
            DataType::VarChar,
        ];
        let out_types: Vec<DataType> = output_cols
            .iter()
            .map(|&c| g.col_info(c).data_type)
            .collect();
        assert_eq!(out_types, expected_types);
        for &inp in inputs {
            let inp_types: Vec<DataType> = schemas[inp.0 as usize]
                .iter()
                .map(|&c| g.col_info(c).data_type)
                .collect();
            assert_eq!(
                inp_types,
                expected_types,
                "UnionAll branch {inp} domain column misaligned:\n{}",
                g.explain_logical(None)
            );
        }
    }

    #[test]
    fn join_eq_key_with_correlated_col_on_uncorrelated_side_decorrelates() {
        let mut g = PlanGraph::new();
        let (oa, oa_k) = make_scan(&mut g, 1, "oa");
        let (l, l_k) = make_scan(&mut g, 2, "l");
        let (r, r_k) = make_scan(&mut g, 3, "r");

        let l_filt = g.add_node(RelNode::Filter {
            input: l,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(l_k)),
                op: BinaryOp::Gt,
                right: Box::new(MirExpr::Col(oa_k)),
            }],
        });
        // `k.right` references `oa_k` even though `right` subtree (`r`) is uncorrelated.
        let join = g.add_node(RelNode::Join {
            left: l_filt,
            right: r,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(l_k),
                right: MirExpr::Binary {
                    left: Box::new(MirExpr::Col(r_k)),
                    op: BinaryOp::Add,
                    right: Box::new(MirExpr::Col(oa_k)),
                },
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        let app = g.add_node(RelNode::Apply {
            outer: oa,
            inner: join,
            kind: ApplyKind::Semi,
            correlated_cols: vec![oa_k],
        });
        g.root = app;
        g.output_cols = vec![oa_k];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();
    }

    #[test]
    fn uncorrelated_apply_variants_rewrite_directly_to_join_without_domain_distinct() {
        // 1. Uncorrelated Apply(Semi)
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, _b_k) = make_scan(&mut g, 2, "b");
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: b,
                kind: ApplyKind::Semi,
                correlated_cols: vec![],
            });
            g.root = app;
            g.output_cols = vec![a_k];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Semi,
                    ..
                }
            ));
        }

        // 2. Uncorrelated Apply(Anti)
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, _b_k) = make_scan(&mut g, 2, "b");
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: b,
                kind: ApplyKind::Anti,
                correlated_cols: vec![],
            });
            g.root = app;
            g.output_cols = vec![a_k];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Anti,
                    ..
                }
            ));
        }

        // 3. Uncorrelated Apply(Single)
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, _b_k) = make_scan(&mut g, 2, "b");
            let out_col = g.mint_col("sub_val", DataType::Int64, true);
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: b,
                kind: ApplyKind::Single { out_col },
                correlated_cols: vec![],
            });
            g.root = app;
            g.output_cols = vec![a_k, out_col];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Single,
                    ..
                }
            ));
        }

        // 4. Uncorrelated Apply(Mark { is_in: false }) extracts eq_key directly
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, b_k) = make_scan(&mut g, 2, "b");
            let mark_col = g.mint_col("has_b", DataType::Bool, false);
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: b,
                kind: ApplyKind::Mark {
                    out_col: mark_col,
                    is_in: false,
                    predicate: Some(MirExpr::Binary {
                        left: Box::new(MirExpr::Col(a_k)),
                        op: BinaryOp::Eq,
                        right: Box::new(MirExpr::Col(b_k)),
                    }),
                },
                correlated_cols: vec![],
            });
            g.root = app;
            g.output_cols = vec![a_k, mark_col];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Mark { is_in: false },
                    mark_col: Some(mc),
                    eq_keys,
                    residual,
                    ..
                } if *mc == mark_col && eq_keys.len() == 1 && residual.is_empty()
            ));
        }

        // 5. Uncorrelated Apply(Mark { is_in: true }) keeps predicate in residual (3-valued NULLs)
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, b_k) = make_scan(&mut g, 2, "b");
            let mark_col = g.mint_col("in_b", DataType::Bool, true);
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: b,
                kind: ApplyKind::Mark {
                    out_col: mark_col,
                    is_in: true,
                    predicate: Some(MirExpr::Binary {
                        left: Box::new(MirExpr::Col(a_k)),
                        op: BinaryOp::Eq,
                        right: Box::new(MirExpr::Col(b_k)),
                    }),
                },
                correlated_cols: vec![],
            });
            g.root = app;
            g.output_cols = vec![a_k, mark_col];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();
            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Mark { is_in: true },
                    mark_col: Some(mc),
                    eq_keys,
                    residual,
                    ..
                } if *mc == mark_col && eq_keys.is_empty() && residual.len() == 1
            ));
        }
    }

    #[test]
    fn correlated_anti_fast_path_and_general_having_path() {
        // Fast path: correlated Apply(Anti) over Filter(b.k = a.k) -> direct Join(Anti), zero Distinct.
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, b_k) = make_scan(&mut g, 2, "b");
            let inner_filt = g.add_node(RelNode::Filter {
                input: b,
                predicates: vec![MirExpr::Binary {
                    left: Box::new(MirExpr::Col(b_k)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Col(a_k)),
                }],
            });
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: inner_filt,
                kind: ApplyKind::Anti,
                correlated_cols: vec![a_k],
            });
            g.root = app;
            g.output_cols = vec![a_k];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();

            assert!(
                !g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Anti,
                    eq_keys,
                    ..
                } if eq_keys.len() == 1 && !eq_keys[0].null_safe
            ));
        }

        // General path: correlated Apply(Anti) over Aggregate + HAVING -> Distinct domain + LeftJoin/Coalesce + Anti.
        {
            let mut g = PlanGraph::new();
            let (a, a_k) = make_scan(&mut g, 1, "a");
            let (b, b_k) = make_scan(&mut g, 2, "b");
            let inner_filt = g.add_node(RelNode::Filter {
                input: b,
                predicates: vec![MirExpr::Binary {
                    left: Box::new(MirExpr::Col(b_k)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Col(a_k)),
                }],
            });
            let cnt_col = g.mint_col("cnt", DataType::Int64, false);
            let agg = g.add_node(RelNode::Aggregate {
                input: inner_filt,
                group_by: vec![],
                aggs: vec![(
                    cnt_col,
                    MirAggExpr {
                        kind: AggKind::CountStar,
                        args: Vec::new(),
                        filter: None,
                        distinct: false,
                        order_by: Vec::new(),
                        output_type: DataType::Int64,
                    },
                )],
            });
            let having = g.add_node(RelNode::Filter {
                input: agg,
                predicates: vec![MirExpr::Binary {
                    left: Box::new(MirExpr::Col(cnt_col)),
                    op: BinaryOp::Gt,
                    right: Box::new(MirExpr::Literal(Value::Int64(1))),
                }],
            });
            let app = g.add_node(RelNode::Apply {
                outer: a,
                inner: having,
                kind: ApplyKind::Anti,
                correlated_cols: vec![a_k],
            });
            g.root = app;
            g.output_cols = vec![a_k];

            validate(&g, true).unwrap();
            decorrelate(&mut g).unwrap();
            validate(&g, false).unwrap();

            assert!(
                g.nodes
                    .iter()
                    .any(|n| matches!(n, RelNode::Distinct { .. }))
            );
            assert!(matches!(
                g.node(g.root),
                RelNode::Join {
                    kind: JoinKind::Anti,
                    eq_keys,
                    ..
                } if eq_keys.len() == 1 && eq_keys[0].null_safe
            ));
        }
    }

    #[test]
    fn correlated_mark_is_in_true_skips_fast_path_for_3valued_null_semantics() {
        let mut g = PlanGraph::new();
        let a_k = g.mint_col("a_k", DataType::Int64, true);
        let a_v = g.mint_col("a_v", DataType::Int64, true);
        let a = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "a".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), a_k), (TableColRef::User(1), a_v)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let b_k = g.mint_col("b_k", DataType::Int64, true);
        let b_v = g.mint_col("b_v", DataType::Int64, true);
        let b = g.add_node(RelNode::Scan {
            table_id: TableId(2),
            table_name: "b".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), b_k), (TableColRef::User(1), b_v)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let inner_filt = g.add_node(RelNode::Filter {
            input: b,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b_k)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(a_k)),
            }],
        });
        let mark_col = g.mint_col("in_flag", DataType::Bool, true);
        let app = g.add_node(RelNode::Apply {
            outer: a,
            inner: inner_filt,
            kind: ApplyKind::Mark {
                out_col: mark_col,
                is_in: true,
                predicate: Some(MirExpr::Binary {
                    left: Box::new(MirExpr::Col(a_v)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Col(b_v)),
                }),
            },
            correlated_cols: vec![a_k],
        });
        g.root = app;
        g.output_cols = vec![a_k, mark_col];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        // Must NOT take the fast path: Distinct domain must be present!
        assert!(
            g.nodes
                .iter()
                .any(|n| matches!(n, RelNode::Distinct { .. })),
            "correlated Mark(is_in=true) must use domain join, not fast path:\n{}",
            g.explain_logical(None)
        );
        // Root Join must be Mark(is_in=true) with null-safe domain eq_key and residual IN predicate.
        assert!(matches!(
            g.node(g.root),
            RelNode::Join {
                kind: JoinKind::Mark { is_in: true },
                mark_col: Some(mc),
                eq_keys,
                residual,
                ..
            } if *mc == mark_col
                && eq_keys.len() == 1
                && eq_keys[0].null_safe
                && residual.len() == 1
        ));
    }

    #[test]
    fn correlated_topk_limit_offset_rewrites_to_window_row_number_and_filter() {
        let mut g = PlanGraph::new();
        let (a, a_k) = make_scan(&mut g, 1, "a");
        let b_k = g.mint_col("b_k", DataType::Int64, true);
        let b_v = g.mint_col("b_v", DataType::Int64, true);
        let b = g.add_node(RelNode::Scan {
            table_id: TableId(2),
            table_name: "b".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), b_k), (TableColRef::User(1), b_v)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let inner_filt = g.add_node(RelNode::Filter {
            input: b,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b_k)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(a_k)),
            }],
        });
        let topk = g.add_node(RelNode::TopK {
            input: inner_filt,
            order_by: vec![OrderKey {
                expr: MirExpr::Col(b_v),
                asc: false,
                nulls_first: false,
            }],
            limit: Some(MirExpr::Literal(Value::Int64(1))),
            offset: Some(MirExpr::Literal(Value::Int64(2))),
        });
        let inner_proj_col = g.mint_col("top_v", DataType::Int64, true);
        let inner_proj = g.add_node(RelNode::Project {
            input: topk,
            exprs: vec![(inner_proj_col, MirExpr::Col(b_v))],
        });
        let out_col = g.mint_col("sub_top_v", DataType::Int64, true);
        let app = g.add_node(RelNode::Apply {
            outer: a,
            inner: inner_proj,
            kind: ApplyKind::Single { out_col },
            correlated_cols: vec![a_k],
        });
        g.root = app;
        g.output_cols = vec![a_k, out_col];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        assert!(
            !g.nodes.iter().any(|n| matches!(n, RelNode::TopK { .. })),
            "correlated TopK should be rewritten away:\n{}",
            g.explain_logical(None)
        );
        let win_id = g
            .nodes
            .iter()
            .enumerate()
            .find_map(|(i, n)| match n {
                RelNode::Window {
                    partition_by,
                    funcs,
                    ..
                } if !partition_by.is_empty()
                    && funcs.len() == 1
                    && funcs[0].1.func == WindowFuncKind::RowNumber =>
                {
                    Some(NodeId(i as u32))
                }
                _ => None,
            })
            .expect("expected ROW_NUMBER Window partitioned by domain col");

        let has_rn_filter = g.nodes.iter().any(|n| {
            matches!(
                n,
                RelNode::Filter { input, predicates }
                    if *input == win_id && predicates.len() == 2
            )
        });
        assert!(
            has_rn_filter,
            "expected Filter over ROW_NUMBER Window enforcing offset & limit:\n{}",
            g.explain_logical(None)
        );
    }

    #[test]
    fn correlated_aggregate_with_having_places_left_join_coalesce_before_having() {
        let mut g = PlanGraph::new();
        let (a, a_k) = make_scan(&mut g, 1, "a");
        let (b, b_k) = make_scan(&mut g, 2, "b");
        let inner_filt = g.add_node(RelNode::Filter {
            input: b,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(b_k)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Col(a_k)),
            }],
        });
        let cnt_col = g.mint_col("cnt", DataType::Int64, false);
        let agg = g.add_node(RelNode::Aggregate {
            input: inner_filt,
            group_by: vec![],
            aggs: vec![(
                cnt_col,
                MirAggExpr {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });
        let having = g.add_node(RelNode::Filter {
            input: agg,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(cnt_col)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Literal(Value::Int64(0))),
            }],
        });
        let app = g.add_node(RelNode::Apply {
            outer: a,
            inner: having,
            kind: ApplyKind::Semi,
            correlated_cols: vec![a_k],
        });
        g.root = app;
        g.output_cols = vec![a_k];

        validate(&g, true).unwrap();
        decorrelate(&mut g).unwrap();
        validate(&g, false).unwrap();

        // Root is Join(Semi, left=a, right=having_filter).
        // Verify having_filter's input is Project(Coalesce) whose input is Join(Left, D, Aggregate)!
        let RelNode::Join {
            kind: JoinKind::Semi,
            right: having_node,
            ..
        } = g.node(g.root)
        else {
            panic!("expected root Join(Semi):\n{}", g.explain_logical(None));
        };
        let RelNode::Filter {
            input: coalesce_proj,
            predicates,
        } = g.node(*having_node)
        else {
            panic!(
                "expected HAVING Filter directly under root Join(Semi):\n{}",
                g.explain_logical(None)
            );
        };
        assert_eq!(predicates.len(), 1);
        let RelNode::Project {
            input: left_join_node,
            exprs,
        } = g.node(*coalesce_proj)
        else {
            panic!(
                "expected Coalesce Project directly below HAVING Filter:\n{}",
                g.explain_logical(None)
            );
        };
        assert!(
            exprs.iter().any(|(_, e)| matches!(
                e,
                MirExpr::ScalarFunc {
                    func: ScalarFunc::Coalesce,
                    ..
                }
            )),
            "expected Coalesce in Project below HAVING:\n{}",
            g.explain_logical(None)
        );
        let RelNode::Join {
            kind: JoinKind::Left,
            right: agg_node,
            ..
        } = g.node(*left_join_node)
        else {
            panic!(
                "expected LeftJoin(D, agg) below Coalesce Project:\n{}",
                g.explain_logical(None)
            );
        };
        assert!(matches!(g.node(*agg_node), RelNode::Aggregate { .. }));
    }
}
