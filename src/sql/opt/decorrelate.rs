//! Phase 1: Neumann & Kemper `Apply` subquery decorrelation / unnesting.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::sql::binder::{
    AggKind, JoinKind, WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind,
};
use crate::sql::expr::{BinaryOp, ScalarFunc};
use crate::sql::ir::lower::{collect_subtree_col_refs, try_extract_join_eq_key};
use crate::sql::ir::{ApplyKind, ColId, JoinEqKey, MirExpr, NodeId, OrderKey, PlanGraph, RelNode};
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
    correlated_cols: Vec<ColId>,
) -> Result<NodeId> {
    let schemas = graph.compute_output_schemas()?;
    let outer_cols = schemas[outer.0 as usize].clone();
    let inner_cols = schemas[inner.0 as usize].clone();

    // Case 1: Uncorrelated Apply -> direct Join (zero domain scan).
    if correlated_cols.is_empty() {
        return Ok(match kind {
            ApplyKind::Semi => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Semi,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
            }),
            ApplyKind::Anti => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Anti,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
            }),
            ApplyKind::Left => graph.add_node(RelNode::Join {
                left: outer,
                right: inner,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys: Vec::new(),
                residual: Vec::new(),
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
                })
            }
        });
    }

    let corr_set: BTreeSet<ColId> = correlated_cols.iter().copied().collect();

    // Case 2: Direct fast-path unnesting when inner is a simple Filter (or Project over Filter)
    // over a non-correlated base subtree — avoids introducing a Distinct domain spool.
    if let Some(fast) = try_direct_fast_unnest(graph, outer, inner, &kind, &corr_set, &outer_cols)?
    {
        return Ok(fast);
    }

    // Case 3: General Neumann & Kemper unnesting with deduplicated domain `D`.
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

    let corr_map: BTreeMap<ColId, ColId> = correlated_cols
        .iter()
        .copied()
        .zip(d_cols.iter().copied())
        .collect();

    let (unnested_inner, cur_d_cols, unnested_inner_cols) =
        push_dependent_join(graph, d_node, &d_cols, &corr_map, inner)?;

    let eq_keys: Vec<JoinEqKey> = correlated_cols
        .iter()
        .zip(cur_d_cols.iter())
        .map(|(&oc, &dc)| JoinEqKey {
            left: MirExpr::Col(oc),
            right: MirExpr::Col(dc),
            null_safe: true,
        })
        .collect();

    Ok(match kind {
        ApplyKind::Semi => graph.add_node(RelNode::Join {
            left: outer,
            right: unnested_inner,
            kind: JoinKind::Semi,
            mark_col: None,
            eq_keys,
            residual: Vec::new(),
        }),
        ApplyKind::Anti => graph.add_node(RelNode::Join {
            left: outer,
            right: unnested_inner,
            kind: JoinKind::Anti,
            mark_col: None,
            eq_keys,
            residual: Vec::new(),
        }),
        ApplyKind::Left => {
            let joined = graph.add_node(RelNode::Join {
                left: outer,
                right: unnested_inner,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys,
                residual: Vec::new(),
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
            // `eq_keys` match the correlated domain key (IS NOT DISTINCT FROM);
            // `residual` evaluates the 3-valued IN predicate (or empty for EXISTS) over
            // only the right rows matching the correlation key!
            let residual = predicate.into_iter().collect();
            graph.add_node(RelNode::Join {
                left: outer,
                right: unnested_inner,
                kind: JoinKind::Mark { is_in },
                mark_col: Some(out_col),
                eq_keys,
                residual,
            })
        }
    })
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

/// Push dependent join `D ⋈ node` down through `node`, returning
/// `(unnested_node, current_domain_cols, node_output_cols)`.
fn push_dependent_join(
    graph: &mut PlanGraph,
    d_node: NodeId,
    d_cols: &[ColId],
    corr_map: &BTreeMap<ColId, ColId>,
    node_id: NodeId,
) -> Result<(NodeId, Vec<ColId>, Vec<ColId>)> {
    let corr_keys: BTreeSet<ColId> = corr_map.keys().copied().collect();
    let schemas = graph.compute_output_schemas()?;
    let orig_out_cols = schemas[node_id.0 as usize].clone();

    // Base case: subtree has zero references to correlated outer columns.
    if !subtree_uses_any(graph, node_id, &corr_keys) {
        let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
        let joined = graph.add_node(RelNode::Join {
            left: d_ref,
            right: node_id,
            kind: JoinKind::Cross,
            mark_col: None,
            eq_keys: Vec::new(),
            residual: Vec::new(),
        });
        return Ok((joined, d_fresh, orig_out_cols));
    }

    match graph.node(node_id).clone() {
        RelNode::Filter { input, predicates } => {
            if !subtree_uses_any(graph, input, &corr_keys) {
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
                    schemas[input.0 as usize].iter().copied().collect();
                let (eq_keys, residual) = split_join_preds(remapped, &left_set, &right_set);
                let joined = graph.add_node(RelNode::Join {
                    left: d_ref,
                    right: input,
                    kind: JoinKind::Inner,
                    mark_col: None,
                    eq_keys,
                    residual,
                });
                return Ok((joined, d_fresh, orig_out_cols));
            }
            let (child, cur_d, child_cols) =
                push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let local_map: BTreeMap<ColId, ColId> = corr_map
                .keys()
                .copied()
                .zip(cur_d.iter().copied())
                .collect();
            let remapped: Vec<MirExpr> = predicates
                .iter()
                .map(|p| p.remap_cols(&local_map))
                .collect();
            let filt = graph.add_node(RelNode::Filter {
                input: child,
                predicates: remapped,
            });
            Ok((filt, cur_d, child_cols))
        }
        RelNode::Project { input, exprs } => {
            let (child, cur_d, _) = push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let local_map: BTreeMap<ColId, ColId> = corr_map
                .keys()
                .copied()
                .zip(cur_d.iter().copied())
                .collect();
            let mut new_exprs: Vec<(ColId, MirExpr)> =
                cur_d.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
            let mut out_cols = Vec::with_capacity(exprs.len());
            for (c, e) in exprs {
                out_cols.push(c);
                new_exprs.push((c, e.remap_cols(&local_map)));
            }
            let proj = graph.add_node(RelNode::Project {
                input: child,
                exprs: new_exprs,
            });
            Ok((proj, cur_d, out_cols))
        }
        RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } => {
            let (child, cur_d, _) = push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let local_map: BTreeMap<ColId, ColId> = corr_map
                .keys()
                .copied()
                .zip(cur_d.iter().copied())
                .collect();

            let mut new_group_by = cur_d.clone();
            new_group_by.extend_from_slice(&group_by);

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
                Ok((proj, d_left_cols, agg_out_cols))
            } else {
                let remapped_aggs: Vec<_> = aggs
                    .into_iter()
                    .map(|(c, a)| (c, a.remap_cols(&local_map)))
                    .collect();
                let mut out_cols = group_by.clone();
                out_cols.extend(remapped_aggs.iter().map(|(c, _)| *c));
                let agg_node = graph.add_node(RelNode::Aggregate {
                    input: child,
                    group_by: new_group_by,
                    aggs: remapped_aggs,
                });
                Ok((agg_node, cur_d, out_cols))
            }
        }
        RelNode::Distinct { input } => {
            let (child, cur_d, child_cols) =
                push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let dist = graph.add_node(RelNode::Distinct { input: child });
            Ok((dist, cur_d, child_cols))
        }
        RelNode::Negate { input } => {
            let (child, cur_d, child_cols) =
                push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let neg = graph.add_node(RelNode::Negate { input: child });
            Ok((neg, cur_d, child_cols))
        }
        RelNode::UnionAll {
            inputs,
            output_cols,
        } => {
            let mut new_inputs = Vec::with_capacity(inputs.len());
            for branch in inputs {
                let (nb, _, _) = push_dependent_join(graph, d_node, d_cols, corr_map, branch)?;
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
            Ok((u, u_d_cols, output_cols))
        }
        RelNode::Join {
            left,
            right,
            kind,
            mark_col,
            eq_keys,
            residual,
        } => {
            let l_corr = subtree_uses_any(graph, left, &corr_keys);
            let r_corr = subtree_uses_any(graph, right, &corr_keys);
            if l_corr && !r_corr {
                let (nl, dl, _) = push_dependent_join(graph, d_node, d_cols, corr_map, left)?;
                let local_map: BTreeMap<ColId, ColId> =
                    corr_map.keys().copied().zip(dl.iter().copied()).collect();
                let new_eq: Vec<JoinEqKey> = eq_keys
                    .into_iter()
                    .map(|k| JoinEqKey {
                        left: k.left.remap_cols(&local_map),
                        right: k.right.remap_cols(&local_map),
                        null_safe: k.null_safe,
                    })
                    .collect();
                let new_res: Vec<MirExpr> = residual
                    .into_iter()
                    .map(|r| r.remap_cols(&local_map))
                    .collect();
                let j = graph.add_node(RelNode::Join {
                    left: nl,
                    right,
                    kind,
                    mark_col,
                    eq_keys: new_eq,
                    residual: new_res,
                });
                Ok((j, dl, orig_out_cols))
            } else if !l_corr && r_corr && matches!(kind, JoinKind::Inner | JoinKind::Cross) {
                let (nr, dr, _) = push_dependent_join(graph, d_node, d_cols, corr_map, right)?;
                let local_map: BTreeMap<ColId, ColId> =
                    corr_map.keys().copied().zip(dr.iter().copied()).collect();
                let new_eq: Vec<JoinEqKey> = eq_keys
                    .into_iter()
                    .map(|k| JoinEqKey {
                        left: k.left.remap_cols(&local_map),
                        right: k.right.remap_cols(&local_map),
                        null_safe: k.null_safe,
                    })
                    .collect();
                let new_res: Vec<MirExpr> = residual
                    .into_iter()
                    .map(|r| r.remap_cols(&local_map))
                    .collect();
                let j = graph.add_node(RelNode::Join {
                    left,
                    right: nr,
                    kind,
                    mark_col,
                    eq_keys: new_eq,
                    residual: new_res,
                });
                Ok((j, dr, orig_out_cols))
            } else {
                // Push D into both sides and equate their domain columns (null-safe).
                let (nl, dl, _) = push_dependent_join(graph, d_node, d_cols, corr_map, left)?;
                let (nr, dr, _) = push_dependent_join(graph, d_node, d_cols, corr_map, right)?;
                let local_map: BTreeMap<ColId, ColId> =
                    corr_map.keys().copied().zip(dl.iter().copied()).collect();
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
                        left: k.left.remap_cols(&local_map),
                        right: k.right.remap_cols(&local_map),
                        null_safe: k.null_safe,
                    });
                }
                let new_res: Vec<MirExpr> = residual
                    .into_iter()
                    .map(|r| r.remap_cols(&local_map))
                    .collect();
                let j = graph.add_node(RelNode::Join {
                    left: nl,
                    right: nr,
                    kind,
                    mark_col,
                    eq_keys: new_eq,
                    residual: new_res,
                });
                if matches!(
                    kind,
                    JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                ) {
                    Ok((j, dl, orig_out_cols))
                } else {
                    // Drop duplicate `dr` columns from the output.
                    let mut proj_exprs: Vec<(ColId, MirExpr)> =
                        dl.iter().map(|&dc| (dc, MirExpr::Col(dc))).collect();
                    proj_exprs.extend(orig_out_cols.iter().map(|&c| (c, MirExpr::Col(c))));
                    let p = graph.add_node(RelNode::Project {
                        input: j,
                        exprs: proj_exprs,
                    });
                    Ok((p, dl, orig_out_cols))
                }
            }
        }
        RelNode::Window {
            input,
            partition_by,
            order_by,
            funcs,
        } => {
            let (child, cur_d, _) = push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let local_map: BTreeMap<ColId, ColId> = corr_map
                .keys()
                .copied()
                .zip(cur_d.iter().copied())
                .collect();
            let mut new_part: Vec<MirExpr> = cur_d.iter().map(|&dc| MirExpr::Col(dc)).collect();
            new_part.extend(partition_by.iter().map(|p| p.remap_cols(&local_map)));
            let new_ord: Vec<OrderKey> =
                order_by.iter().map(|o| o.remap_cols(&local_map)).collect();
            let new_funcs: Vec<_> = funcs
                .into_iter()
                .map(|(c, f)| (c, f.remap_cols(&local_map)))
                .collect();
            let win = graph.add_node(RelNode::Window {
                input: child,
                partition_by: new_part,
                order_by: new_ord,
                funcs: new_funcs,
            });
            Ok((win, cur_d, orig_out_cols))
        }
        RelNode::TopK {
            input,
            order_by,
            limit,
            offset,
        } => {
            let (child, cur_d, child_cols) =
                push_dependent_join(graph, d_node, d_cols, corr_map, input)?;
            let local_map: BTreeMap<ColId, ColId> = corr_map
                .keys()
                .copied()
                .zip(cur_d.iter().copied())
                .collect();
            if limit.is_none() && offset.is_none() {
                // Unbounded ORDER BY inside correlated subquery: preserve partition-local ordering.
                return Ok((child, cur_d, child_cols));
            }
            // Rewrite per-outer-row LIMIT/OFFSET using ROW_NUMBER() OVER (PARTITION BY cur_d ORDER BY ...).
            let rn_col = graph.mint_col("__corr_rn", DataType::Int64, false);
            let part: Vec<MirExpr> = cur_d.iter().map(|&dc| MirExpr::Col(dc)).collect();
            let ord: Vec<OrderKey> = order_by.iter().map(|o| o.remap_cols(&local_map)).collect();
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
            Ok((proj, cur_d, child_cols))
        }
        RelNode::Values { cols, rows } => {
            if rows.is_empty() {
                let (d_ref, d_fresh) = clone_domain_ref(graph, d_node, d_cols);
                let mut empty_cols = d_fresh.clone();
                empty_cols.extend_from_slice(&cols);
                let _ = d_ref;
                let emp = graph.add_node(RelNode::Empty { cols: empty_cols });
                return Ok((emp, d_fresh, cols));
            }
            if rows.len() == 1 {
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
                return Ok((p, d_fresh, cols));
            }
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
            Ok((u, u_d, cols))
        }
        other => Err(Error::SqlPlan(format!(
            "cannot decorrelate subquery containing {other:?}"
        ))),
    }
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
                    arg: None,
                    distinct: false,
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
}
