use std::convert::Infallible;

use super::*;
/// Return the remapped upstream root and the columns for reference-specific projections.
#[doc(hidden)]
pub fn inline_single_view_scan(
    dst: &mut PlanGraph,
    up_graph: &PlanGraph,
) -> Result<(NodeId, Vec<ColId>)> {
    let mut col_map: BTreeMap<ColId, ColId> = BTreeMap::new();
    for (idx, ci) in up_graph.cols.iter().enumerate() {
        let mapped = dst.mint_col(ci.name.clone(), ci.data_type, ci.nullable);
        col_map.insert(ColId(idx as u32), mapped);
    }

    // Remap recursive CTE owner IDs so multiple inlined views never collide.
    let mut next_cte_id: u32 = dst
        .nodes
        .iter()
        .flat_map(|n| owned_ctes(n).into_iter().map(|id| id.0.saturating_add(1)))
        .max()
        .unwrap_or(0);
    let up_topo = up_graph.topological_order()?;
    let mut cte_map: BTreeMap<CteId, CteId> = BTreeMap::new();
    for &nid in &up_topo {
        for id in owned_ctes(up_graph.node(nid)) {
            cte_map.entry(id).or_insert_with(|| {
                let fresh = CteId(next_cte_id);
                next_cte_id = next_cte_id.saturating_add(1);
                fresh
            });
        }
    }

    let mut node_map: BTreeMap<NodeId, NodeId> = BTreeMap::new();
    for up_nid in up_topo {
        let cloned = clone_node(up_graph.node(up_nid), &col_map, &cte_map, &node_map);
        let new_nid = dst.add_node(cloned);
        if up_graph.correlation_domains.contains(&up_nid) {
            dst.correlation_domains.insert(new_nid);
        }
        if up_graph.materialized.contains(&up_nid) {
            dst.materialized.insert(new_nid);
        }
        node_map.insert(up_nid, new_nid);
    }

    for (old_cte, new_cte) in cte_map {
        if let Some(name) = up_graph.cte_names.get(&old_cte) {
            dst.cte_names.insert(new_cte, name.clone());
        }
    }

    Ok((
        node_map[&up_graph.root],
        up_graph
            .output_cols
            .iter()
            .map(|c| col_map.get(c).copied().unwrap_or(*c))
            .collect(),
    ))
}

fn owned_ctes(node: &RelNode) -> Vec<CteId> {
    match node {
        RelNode::RecursiveGroup { members } => members.iter().map(|m| m.cte_id).collect(),
        RelNode::RecursiveOutput { cte_id, .. } | RelNode::RecursiveSelfRef { cte_id, .. } => {
            vec![*cte_id]
        }
        _ => Vec::new(),
    }
}

/// Copy the plan below `root` for one more reference to a `NOT MATERIALIZED` CTE. Nodes in
/// `shared` (other CTEs, recursive groups) stay shared, and columns the plan does not define,
/// such as outer references, keep their identity.
pub(crate) fn duplicate_subplan(
    graph: &mut PlanGraph,
    root: NodeId,
    out: &[ColId],
    shared: &BTreeSet<NodeId>,
) -> (NodeId, Vec<ColId>) {
    let mut order = Vec::new();
    let mut seen = BTreeSet::new();
    let mut work = vec![(root, false)];
    while let Some((id, exit)) = work.pop() {
        if exit {
            order.push(id);
        } else if !(shared.contains(&id) && id != root) && seen.insert(id) {
            work.push((id, true));
            work.extend(graph.node(id).children().into_iter().map(|c| (c, false)));
        }
    }
    let mut col_map = BTreeMap::new();
    for &id in &order {
        for c in defined_cols(graph.node(id)) {
            col_map.entry(c).or_insert_with(|| {
                let ci = graph.cols[c.0 as usize].clone();
                graph.cols.push(ci);
                ColId(graph.cols.len() as u32 - 1)
            });
        }
    }
    let mut node_map: BTreeMap<NodeId, NodeId> = shared.iter().map(|&n| (n, n)).collect();
    for id in order {
        let copy = clone_node(graph.node(id), &col_map, &BTreeMap::new(), &node_map);
        let new_id = graph.add_node(copy);
        node_map.insert(id, new_id);
    }
    let out = out
        .iter()
        .map(|c| col_map.get(c).copied().unwrap_or(*c))
        .collect();
    (node_map[&root], out)
}

/// Columns that `node` introduces, as opposed to passing them through.
fn defined_cols(node: &RelNode) -> Vec<ColId> {
    match node {
        RelNode::Scan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
        RelNode::ViewScan { cols, .. } => cols.iter().map(|(_, c)| *c).collect(),
        RelNode::Values { cols, .. }
        | RelNode::Empty { cols }
        | RelNode::RecursiveSelfRef { cols, .. }
        | RelNode::RecursiveOutput { cols, .. } => cols.clone(),
        RelNode::TableFunc { output_cols, .. } | RelNode::UnionAll { output_cols, .. } => {
            output_cols.clone()
        }
        RelNode::Project { exprs, .. } => exprs
            .iter()
            .filter(|(c, e)| !matches!(e, MirExpr::Col(src) if src == c))
            .map(|(c, _)| *c)
            .collect(),
        RelNode::Aggregate { aggs, .. } => aggs.iter().map(|(c, _)| *c).collect(),
        RelNode::Window { funcs, .. } => funcs.iter().map(|(c, _)| *c).collect(),
        RelNode::Join { mark_col, .. } => mark_col.iter().copied().collect(),
        RelNode::Apply { kind, .. } => match kind {
            ApplyKind::Single { out_col } | ApplyKind::Mark { out_col, .. } => vec![*out_col],
            ApplyKind::Inner | ApplyKind::Left | ApplyKind::Semi | ApplyKind::Anti => Vec::new(),
        },
        RelNode::RecursiveGroup { members } => members
            .iter()
            .flat_map(|m| m.output_cols.iter().copied())
            .collect(),
        RelNode::Filter { .. }
        | RelNode::Negate { .. }
        | RelNode::Boundary { .. }
        | RelNode::MultiwayJoin { .. }
        | RelNode::Distinct { .. }
        | RelNode::TopK { .. } => Vec::new(),
    }
}

/// Copy one node, whose children are already in `node_map`. IDs missing from `col_map` and
/// `cte_map` are kept.
fn clone_node(
    node: &RelNode,
    col_map: &BTreeMap<ColId, ColId>,
    cte_map: &BTreeMap<CteId, CteId>,
    node_map: &BTreeMap<NodeId, NodeId>,
) -> RelNode {
    let map_col = |c: ColId| -> ColId { col_map.get(&c).copied().unwrap_or(c) };
    let map_cte = |id: CteId| -> CteId { cte_map.get(&id).copied().unwrap_or(id) };
    match node {
        RelNode::Scan {
            table_id,
            table_name,
            schema_version,
            cols,
            row_id_range,
            pushed_filters,
            index_hint,
        } => RelNode::Scan {
            table_id: *table_id,
            table_name: table_name.clone(),
            schema_version: *schema_version,
            cols: cols.iter().map(|&(r, c)| (r, map_col(c))).collect(),
            row_id_range: row_id_range.as_ref().map(|b| {
                Box::new(MirRowIdBounds {
                    lower: b
                        .lower
                        .as_ref()
                        .map(|(e, inc)| (e.remap_cols(col_map), *inc)),
                    upper: b
                        .upper
                        .as_ref()
                        .map(|(e, inc)| (e.remap_cols(col_map), *inc)),
                })
            }),
            pushed_filters: pushed_filters
                .iter()
                .map(|f| f.remap_cols(col_map))
                .collect(),
            index_hint: index_hint.as_ref().map(|h| {
                Box::new(IndexAccessPath {
                    index_id: h.index_id,
                    index_name: h.index_name.clone(),
                    is_unique: h.is_unique,
                    keys: (h.keys)
                        .try_map(|e| Ok::<_, Infallible>(e.remap_cols(col_map)))
                        .unwrap_or_else(|never| match never {}),
                    also: (h.also.iter())
                        .map(|part| part.try_map(|e| Ok::<_, Infallible>(e.remap_cols(col_map))))
                        .collect::<std::result::Result<_, Infallible>>()
                        .unwrap_or_else(|never| match never {}),
                    order: h.order,
                    cost: h.cost,
                })
            }),
        },
        RelNode::ViewScan {
            view_name,
            registration_id,
            cols,
        } => RelNode::ViewScan {
            view_name: view_name.clone(),
            registration_id: *registration_id,
            cols: cols.iter().map(|&(pos, c)| (pos, map_col(c))).collect(),
        },
        RelNode::Values { cols, rows } => RelNode::Values {
            cols: cols.iter().map(|&c| map_col(c)).collect(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|e| e.remap_cols(col_map)).collect())
                .collect(),
        },
        RelNode::Empty { cols } => RelNode::Empty {
            cols: cols.iter().map(|&c| map_col(c)).collect(),
        },
        RelNode::TableFunc {
            input,
            kind,
            args,
            output_cols,
        } => RelNode::TableFunc {
            input: input.map(|n| node_map[&n]),
            kind: *kind,
            args: args.iter().map(|e| e.remap_cols(col_map)).collect(),
            output_cols: output_cols.iter().map(|&c| map_col(c)).collect(),
        },
        RelNode::Filter { input, predicates } => RelNode::Filter {
            input: node_map[input],
            predicates: predicates.iter().map(|p| p.remap_cols(col_map)).collect(),
        },
        RelNode::Project { input, exprs } => RelNode::Project {
            input: node_map[input],
            exprs: exprs
                .iter()
                .map(|(c, e)| (map_col(*c), e.remap_cols(col_map)))
                .collect(),
        },
        RelNode::UnionAll {
            inputs,
            output_cols,
        } => RelNode::UnionAll {
            inputs: inputs.iter().map(|n| node_map[n]).collect(),
            output_cols: output_cols.iter().map(|&c| map_col(c)).collect(),
        },
        RelNode::Negate { input } => RelNode::Negate {
            input: node_map[input],
        },
        RelNode::Boundary { input } => RelNode::Boundary {
            input: node_map[input],
        },
        RelNode::MultiwayJoin {
            inputs,
            vars,
            var_predicates,
            residual,
        } => RelNode::MultiwayJoin {
            inputs: inputs.iter().map(|n| node_map[n]).collect(),
            vars: vars
                .iter()
                .map(|cols| cols.iter().map(|&c| map_col(c)).collect())
                .collect(),
            var_predicates: var_predicates
                .iter()
                .map(|p| p.remap_cols(col_map))
                .collect(),
            residual: residual.iter().map(|r| r.remap_cols(col_map)).collect(),
        },
        RelNode::Join {
            left,
            right,
            kind,
            mark_col,
            eq_keys,
            residual,
            range_pred,
            method: _,
        } => RelNode::Join {
            left: node_map[left],
            right: node_map[right],
            kind: *kind,
            mark_col: mark_col.map(map_col),
            eq_keys: eq_keys
                .iter()
                .map(|k| JoinEqKey {
                    left: k.left.remap_cols(col_map),
                    right: k.right.remap_cols(col_map),
                    null_safe: k.null_safe,
                })
                .collect(),
            residual: residual.iter().map(|r| r.remap_cols(col_map)).collect(),
            range_pred: range_pred.as_ref().map(|rp| rp.remap_cols(col_map)),
            method: None,
        },
        RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } => RelNode::Aggregate {
            input: node_map[input],
            group_by: group_by.iter().map(|&c| map_col(c)).collect(),
            aggs: aggs
                .iter()
                .map(|(c, a)| (map_col(*c), a.remap_cols(col_map)))
                .collect(),
        },
        RelNode::Distinct { input } => RelNode::Distinct {
            input: node_map[input],
        },
        RelNode::Window {
            input,
            partition_by,
            order_by,
            funcs,
            most,
        } => RelNode::Window {
            input: node_map[input],
            partition_by: partition_by.iter().map(|e| e.remap_cols(col_map)).collect(),
            order_by: order_by.iter().map(|o| o.remap_cols(col_map)).collect(),
            funcs: funcs
                .iter()
                .map(|(c, w)| (map_col(*c), w.remap_cols(col_map)))
                .collect(),
            most: most.as_ref().map(|e| e.remap_cols(col_map)),
        },
        RelNode::TopK {
            input,
            order_by,
            limit,
            offset,
        } => RelNode::TopK {
            input: node_map[input],
            order_by: order_by.iter().map(|o| o.remap_cols(col_map)).collect(),
            limit: limit.as_ref().map(|e| e.remap_cols(col_map)),
            offset: offset.as_ref().map(|e| e.remap_cols(col_map)),
        },
        RelNode::RecursiveGroup { members } => RelNode::RecursiveGroup {
            members: members
                .iter()
                .map(|m| RecMember {
                    cte_id: map_cte(m.cte_id),
                    anchors: m.anchors.iter().map(|a| node_map[a]).collect(),
                    steps: m.steps.iter().map(|s| node_map[s]).collect(),
                    mode: m.mode.clone(),
                    output_cols: m.output_cols.iter().map(|&c| map_col(c)).collect(),
                })
                .collect(),
        },
        RelNode::RecursiveOutput {
            group,
            cte_id,
            cols,
        } => RelNode::RecursiveOutput {
            group: node_map[group],
            cte_id: map_cte(*cte_id),
            cols: cols.iter().map(|&c| map_col(c)).collect(),
        },
        RelNode::RecursiveSelfRef { cte_id, cols, role } => RelNode::RecursiveSelfRef {
            role: *role,
            cte_id: map_cte(*cte_id),
            cols: cols.iter().map(|&c| map_col(c)).collect(),
        },
        RelNode::Apply {
            outer,
            inner,
            kind,
            correlated_cols,
        } => RelNode::Apply {
            outer: node_map[outer],
            inner: node_map[inner],
            kind: match kind {
                ApplyKind::Inner => ApplyKind::Inner,
                ApplyKind::Semi => ApplyKind::Semi,
                ApplyKind::Anti => ApplyKind::Anti,
                ApplyKind::Left => ApplyKind::Left,
                ApplyKind::Single { out_col } => ApplyKind::Single {
                    out_col: map_col(*out_col),
                },
                ApplyKind::Mark {
                    out_col,
                    is_in,
                    predicate,
                } => ApplyKind::Mark {
                    out_col: map_col(*out_col),
                    is_in: *is_in,
                    predicate: predicate.as_ref().map(|p| p.remap_cols(col_map)),
                },
            },
            correlated_cols: correlated_cols.iter().map(|&c| map_col(c)).collect(),
        },
    }
}
