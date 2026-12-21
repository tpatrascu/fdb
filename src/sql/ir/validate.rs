//! Structural and semantic validator for `PlanGraph` invariants (§5.6).

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::sql::binder::{CteId, JoinKind};
use crate::sql::ir::{ApplyKind, ColId, NodeId, PlanGraph, RangeJoinMode, RelNode};

/// Validate all `PlanGraph` invariants:
/// 1. Strictly acyclic (topologically sortable) and all node/column IDs in bounds.
/// 2. Every `ColId` referenced in any expression is produced by child(ren) or in an enclosing `Apply::correlated_cols`.
/// 3. SSA uniqueness: every `ColId` has at most one defining node across the reachable graph,
///    and binary `Join` children have disjoint output schemas.
/// 4. Arity consistency (`UnionAll`, `Values`, `output_cols`).
/// 5. When `allow_apply == false`, zero `RelNode::Apply` nodes remain.
pub fn validate(graph: &PlanGraph, allow_apply: bool) -> Result<()> {
    // 1. Acyclicity & reachability
    let topo = graph.topological_order()?;
    let schemas = graph.compute_output_schemas()?;

    // Check all column IDs in output_cols exist and are produced by root.
    let root_schema: BTreeSet<ColId> = schemas[graph.root.0 as usize].iter().copied().collect();
    for &c in &graph.output_cols {
        check_col_in_bounds(graph, c)?;
        if !root_schema.contains(&c) {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: output_col {c} not produced by root {}",
                graph.root
            )));
        }
    }

    // 3. SSA single-definition uniqueness across all reachable nodes.
    let mut definers: BTreeMap<ColId, NodeId> = BTreeMap::new();
    let mut recursive_owners: BTreeMap<CteId, (NodeId, Vec<ColId>)> = BTreeMap::new();
    let mut self_refs: Vec<(NodeId, CteId, Vec<ColId>)> = Vec::new();
    for &id in &topo {
        let node = graph.node(id);
        let child_union: BTreeSet<ColId> = node
            .children()
            .into_iter()
            .flat_map(|ch| schemas[ch.0 as usize].iter().copied())
            .collect();

        // Check for duplicate ColIds within a single node's output schema.
        let mut seen_in_node = BTreeSet::new();
        for &c in &schemas[id.0 as usize] {
            check_col_in_bounds(graph, c)?;
            if !seen_in_node.insert(c) {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: node {id} outputs duplicate ColId {c}"
                )));
            }
            if !child_union.contains(&c)
                && let Some(prev) = definers.insert(c, id)
            {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: ColId {c} defined by multiple nodes ({prev} and {id})"
                )));
            }
        }

        // Check binary Join children have disjoint output schemas (so ColId references are unambiguous).
        if let RelNode::Join { left, right, .. } = node {
            let lset: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
            for &rc in &schemas[right.0 as usize] {
                if lset.contains(&rc) {
                    return Err(Error::SqlPlan(format!(
                        "PlanGraph validation failed: Join node {id} has overlapping ColId {rc} on both children"
                    )));
                }
            }
        }

        // 4. Arity & node-specific checks.
        match node {
            RelNode::Values { cols, rows } => {
                for (r_idx, r) in rows.iter().enumerate() {
                    if r.len() != cols.len() {
                        return Err(Error::SqlPlan(format!(
                            "PlanGraph validation failed: Values node {id} row {r_idx} len {} != cols len {}",
                            r.len(),
                            cols.len()
                        )));
                    }
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                for &child in inputs {
                    let cschema = &schemas[child.0 as usize];
                    if cschema.len() != output_cols.len() {
                        return Err(Error::SqlPlan(format!(
                            "PlanGraph validation failed: UnionAll node {id} child {child} arity {} != output arity {}",
                            cschema.len(),
                            output_cols.len()
                        )));
                    }
                    for (pos, (&cc, &oc)) in cschema.iter().zip(output_cols.iter()).enumerate() {
                        let cty = graph.col_info(cc).data_type;
                        let oty = graph.col_info(oc).data_type;
                        if cty != oty {
                            return Err(Error::SqlPlan(format!(
                                "PlanGraph validation failed: UnionAll node {id} child {child} col {pos} type {cty:?} != output type {oty:?}"
                            )));
                        }
                    }
                }
            }
            RelNode::Join { kind, mark_col, .. }
                if matches!(kind, JoinKind::Mark { .. }) && mark_col.is_none() =>
            {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: Mark Join node {id} missing mark_col"
                )));
            }
            RelNode::RecursiveCte {
                cte_id,
                base,
                step,
                output_cols,
                ..
            } => {
                if let RelNode::RecursiveCte {
                    mode:
                        super::RecursiveMode::Keyed {
                            key_col_indices, ..
                        },
                    ..
                } = graph.node(id)
                    && (key_col_indices.is_empty()
                        || key_col_indices.iter().any(|&i| i >= output_cols.len())
                        || key_col_indices.iter().collect::<BTreeSet<_>>().len()
                            != key_col_indices.len())
                {
                    return Err(Error::SqlPlan("invalid recursive key indices".into()));
                }
                if let Some((prev, _)) = recursive_owners.insert(*cte_id, (id, output_cols.clone()))
                {
                    return Err(Error::SqlPlan(format!(
                        "PlanGraph validation failed: duplicate RecursiveCte owner {:?} ({prev} and {id})",
                        cte_id
                    )));
                }
                for (label, child) in [("base", *base), ("step", *step)] {
                    let cschema = &schemas[child.0 as usize];
                    if cschema.len() != output_cols.len() {
                        return Err(Error::SqlPlan(format!(
                            "PlanGraph validation failed: RecursiveCte node {id} {label} {child} arity {} != output arity {}",
                            cschema.len(),
                            output_cols.len()
                        )));
                    }
                    for (pos, (&cc, &oc)) in cschema.iter().zip(output_cols.iter()).enumerate() {
                        let cty = graph.col_info(cc).data_type;
                        let oty = graph.col_info(oc).data_type;
                        if cty != oty {
                            return Err(Error::SqlPlan(format!(
                                "PlanGraph validation failed: RecursiveCte node {id} {label} {child} col {pos} type {cty:?} != output type {oty:?}"
                            )));
                        }
                    }
                }
            }
            RelNode::RecursiveSelfRef { cte_id, cols, .. } => {
                self_refs.push((id, *cte_id, cols.clone()));
            }
            RelNode::Apply { .. } if !allow_apply => {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: Apply node {id} remained after decorrelation"
                )));
            }
            _ => {}
        }
    }

    // 4b. Validate RecursiveSelfRef types, linearity, and strict single-owner containment.
    for (leaf_id, cte_id, cols) in &self_refs {
        let Some((owner_id, owner_out)) = recursive_owners.get(cte_id) else {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: RecursiveSelfRef node {leaf_id} references unknown owner {:?}",
                cte_id
            )));
        };
        if let RelNode::RecursiveSelfRef { role, .. } = graph.node(*leaf_id)
            && !matches!(role, super::RecursiveSelfRole::Working)
            && !(matches!(role, super::RecursiveSelfRole::State)
                && matches!(
                    graph.node(*owner_id),
                    RelNode::RecursiveCte {
                        mode: super::RecursiveMode::Keyed { .. },
                        ..
                    }
                ))
        {
            return Err(Error::SqlPlan("invalid recursive reference role".into()));
        }
        if cols.len() != owner_out.len() {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: RecursiveSelfRef node {leaf_id} arity {} != owner {owner_id} arity {}",
                cols.len(),
                owner_out.len()
            )));
        }
        for (pos, (&sc, &oc)) in cols.iter().zip(owner_out.iter()).enumerate() {
            let sty = graph.col_info(sc).data_type;
            let oty = graph.col_info(oc).data_type;
            if sty != oty {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: RecursiveSelfRef node {leaf_id} col {pos} type {sty:?} != owner {owner_id} type {oty:?}"
                )));
            }
        }
    }

    // Bottom-up path count and feedback-path legality check for every RecursiveCte.
    for (&cte_id, &(owner_id, _)) in &recursive_owners {
        let RelNode::RecursiveCte {
            base, step, mode, ..
        } = graph.node(owner_id)
        else {
            unreachable!()
        };
        let mut self_paths: Vec<u8> = vec![0; graph.nodes.len()];
        for &nid in &topo {
            let idx = nid.0 as usize;
            let paths = match graph.node(nid) {
                _ if graph.correlation_domains.contains(&nid) => 0,
                RelNode::RecursiveSelfRef { cte_id: c, .. } if *c == cte_id => 1,
                RelNode::RecursiveCte { cte_id: c, .. } if *c == cte_id => 0,
                other => other
                    .children()
                    .into_iter()
                    .fold(0u8, |acc, ch| acc.saturating_add(self_paths[ch.0 as usize])),
            };
            self_paths[idx] = paths.min(2);
            if paths > 0 && nid != owner_id && !mode.is_keyed() {
                let legal = match graph.node(nid) {
                    RelNode::RecursiveSelfRef { cte_id: c, .. } => *c == cte_id,
                    RelNode::Filter { .. }
                    | RelNode::Project { .. }
                    | RelNode::TableFunc { .. } => true,
                    RelNode::UnionAll { inputs, .. } => {
                        self_paths[idx] = inputs
                            .iter()
                            .map(|n| self_paths[n.0 as usize])
                            .max()
                            .unwrap_or(0);
                        true
                    }
                    RelNode::Apply { inner, .. } => self_paths[inner.0 as usize] == 0,
                    RelNode::Join { kind, right, .. } => {
                        matches!(kind, JoinKind::Inner | JoinKind::Cross)
                            || (!matches!(kind, JoinKind::Full | JoinKind::Asof)
                                && self_paths[right.0 as usize] == 0)
                    }
                    _ => false,
                };
                if !legal {
                    return Err(Error::SqlPlan(format!(
                        "PlanGraph validation failed: illegal operator {nid} on recursive feedback path of {:?}",
                        cte_id
                    )));
                }
            }
        }
        if self_paths[base.0 as usize] > 0 {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: RecursiveSelfRef({:?}) reachable through base of {owner_id}",
                cte_id
            )));
        }
        if !mode.is_keyed() && self_paths[step.0 as usize] > 1 {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: RecursiveCte {owner_id} step has non-linear or shared self-dependent subtree"
            )));
        }
    }

    // 2. Scope check top-down (propagating both enclosing Apply::correlated_cols and active RecursiveCte owner).
    let mut checked = BTreeSet::new();
    let mut work: Vec<(NodeId, BTreeSet<ColId>, Option<CteId>)> =
        vec![(graph.root, BTreeSet::new(), None)];
    while let Some((id, scope, active_owner)) = work.pop() {
        if checked.insert((id, scope.clone(), active_owner)) {
            validate_scope(graph, id, &schemas, &scope, active_owner, &mut work)?;
        }
    }

    Ok(())
}

fn check_col_in_bounds(graph: &PlanGraph, c: ColId) -> Result<()> {
    if (c.0 as usize) >= graph.cols.len() {
        return Err(Error::SqlPlan(format!(
            "PlanGraph validation failed: ColId {c} out of bounds (len={})",
            graph.cols.len()
        )));
    }
    Ok(())
}

fn check_expr_cols(
    node_id: NodeId,
    refs: &BTreeSet<ColId>,
    available: &BTreeSet<ColId>,
    enclosing_corr: &BTreeSet<ColId>,
) -> Result<()> {
    for &c in refs {
        if !available.contains(&c) && !enclosing_corr.contains(&c) {
            return Err(Error::SqlPlan(format!(
                "PlanGraph validation failed: node {node_id} references out-of-scope ColId {c}"
            )));
        }
    }
    Ok(())
}

fn validate_scope(
    graph: &PlanGraph,
    node_id: NodeId,
    schemas: &[Vec<ColId>],
    enclosing_corr: &BTreeSet<ColId>,
    active_owner: Option<CteId>,
    work: &mut Vec<(NodeId, BTreeSet<ColId>, Option<CteId>)>,
) -> Result<()> {
    match graph.node(node_id) {
        RelNode::Scan {
            cols,
            pushed_filters,
            row_id_range,
            ..
        } => {
            let avail: BTreeSet<ColId> = cols.iter().map(|(_, c)| *c).collect();
            let mut refs = BTreeSet::new();
            for f in pushed_filters {
                f.collect_cols(&mut refs);
            }
            if let Some(rr) = row_id_range {
                if let Some((ref e, _)) = rr.lower {
                    e.collect_cols(&mut refs);
                }
                if let Some((ref e, _)) = rr.upper {
                    e.collect_cols(&mut refs);
                }
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::ViewScan { .. } | RelNode::Empty { .. } => {}
        RelNode::RecursiveSelfRef { cte_id, .. } => {
            if active_owner != Some(*cte_id) {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: escaped RecursiveSelfRef({:?}) reached outside matching RecursiveCte step (active_owner={active_owner:?})",
                    cte_id
                )));
            }
        }
        RelNode::RecursiveCte {
            cte_id, base, step, ..
        } => {
            // Recursive CTEs are non-correlated boundaries: clear enclosing_corr for both branches.
            work.push((*base, BTreeSet::new(), None));
            work.push((*step, BTreeSet::new(), Some(*cte_id)));
        }
        RelNode::Values { rows, .. } => {
            let avail = BTreeSet::new();
            let mut refs = BTreeSet::new();
            for r in rows {
                for e in r {
                    e.collect_cols(&mut refs);
                }
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::TableFunc { input, args, .. } => {
            let avail: BTreeSet<ColId> = if let Some(inp) = input {
                work.push((*inp, enclosing_corr.clone(), active_owner));
                schemas[inp.0 as usize].iter().copied().collect()
            } else {
                BTreeSet::new()
            };
            let mut refs = BTreeSet::new();
            for a in args {
                a.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::Filter { input, predicates } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for p in predicates {
                p.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::Project { input, exprs } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for (_, e) in exprs {
                e.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::UnionAll { inputs, .. } => {
            for &ch in inputs {
                work.push((ch, enclosing_corr.clone(), active_owner));
            }
        }
        RelNode::Negate { input } | RelNode::Distinct { input } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
        }
        RelNode::Join {
            left,
            right,
            kind,
            eq_keys,
            residual,
            range_pred,
            ..
        } => {
            work.push((*left, enclosing_corr.clone(), active_owner));
            work.push((*right, enclosing_corr.clone(), active_owner));
            let l_avail: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
            let r_avail: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();
            let mut both = l_avail.clone();
            both.extend(&r_avail);
            for k in eq_keys {
                let mut lrefs = BTreeSet::new();
                k.left.collect_cols(&mut lrefs);
                check_expr_cols(node_id, &lrefs, &l_avail, enclosing_corr)?;
                let mut rrefs = BTreeSet::new();
                k.right.collect_cols(&mut rrefs);
                check_expr_cols(node_id, &rrefs, &r_avail, enclosing_corr)?;
            }
            let mut res_refs = BTreeSet::new();
            for r in residual {
                r.collect_cols(&mut res_refs);
            }
            check_expr_cols(node_id, &res_refs, &both, enclosing_corr)?;
            match (kind, range_pred) {
                (JoinKind::Asof, Some(rp)) => {
                    if !matches!(rp.mode, RangeJoinMode::AsofPredecessor) {
                        return Err(Error::InvalidSchema(format!(
                            "IR validation failed: ASOF Join {node_id} must use AsofPredecessor mode"
                        )));
                    }
                    if !residual.is_empty() {
                        return Err(Error::InvalidSchema(format!(
                            "IR validation failed: ASOF Join {node_id} cannot carry residual predicates"
                        )));
                    }
                    let mut lt_refs = BTreeSet::new();
                    rp.left_ts.collect_cols(&mut lt_refs);
                    check_expr_cols(node_id, &lt_refs, &l_avail, enclosing_corr)?;
                    let mut rt_refs = BTreeSet::new();
                    rp.right_ts.collect_cols(&mut rt_refs);
                    check_expr_cols(node_id, &rt_refs, &r_avail, enclosing_corr)?;
                    for &tc in &rp.asof_tie_cols {
                        if !r_avail.contains(&tc) {
                            return Err(Error::InvalidSchema(format!(
                                "IR validation failed: ASOF Join {node_id} tie column {tc} missing from right input"
                            )));
                        }
                    }
                }
                (JoinKind::Asof, None) => {
                    return Err(Error::InvalidSchema(format!(
                        "IR validation failed: ASOF Join {node_id} missing RangeJoinPred"
                    )));
                }
                (_, Some(rp)) => {
                    if *kind != JoinKind::Inner || !matches!(rp.mode, RangeJoinMode::Band { .. }) {
                        return Err(Error::InvalidSchema(format!(
                            "IR validation failed: Join {node_id} has incompatible kind {kind:?} for range_pred"
                        )));
                    }
                    let mut lt_refs = BTreeSet::new();
                    rp.left_ts.collect_cols(&mut lt_refs);
                    check_expr_cols(node_id, &lt_refs, &l_avail, enclosing_corr)?;
                    let mut rt_refs = BTreeSet::new();
                    rp.right_ts.collect_cols(&mut rt_refs);
                    check_expr_cols(node_id, &rt_refs, &r_avail, enclosing_corr)?;
                }
                (_, None) => {}
            }
        }
        RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for &g in group_by {
                refs.insert(g);
            }
            for (_, a) in aggs {
                a.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::Window {
            input,
            partition_by,
            order_by,
            funcs,
        } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for p in partition_by {
                p.collect_cols(&mut refs);
            }
            for o in order_by {
                o.collect_cols(&mut refs);
            }
            for (_, f) in funcs {
                f.frame.validate_order(
                    order_by.len(),
                    order_by
                        .first()
                        .and_then(|o| o.expr.inferred_type(&graph.cols)),
                )?;
                f.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::TopK {
            input,
            order_by,
            limit,
            offset,
        } => {
            work.push((*input, enclosing_corr.clone(), active_owner));
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for o in order_by {
                o.collect_cols(&mut refs);
            }
            if let Some(l) = limit {
                l.collect_cols(&mut refs);
            }
            if let Some(o) = offset {
                o.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::Apply {
            outer,
            inner,
            kind,
            correlated_cols,
        } => {
            work.push((*outer, enclosing_corr.clone(), active_owner));
            let outer_avail: BTreeSet<ColId> = schemas[outer.0 as usize].iter().copied().collect();
            for &c in correlated_cols {
                if !outer_avail.contains(&c) && !enclosing_corr.contains(&c) {
                    return Err(Error::SqlPlan(format!(
                        "PlanGraph validation failed: Apply node {node_id} correlated col {c} not in outer scope"
                    )));
                }
            }
            let mut inner_corr = enclosing_corr.clone();
            inner_corr.extend(correlated_cols.iter().copied());
            work.push((*inner, inner_corr, active_owner));

            if let ApplyKind::Mark {
                predicate: Some(p), ..
            } = kind
            {
                let mut both = outer_avail;
                both.extend(schemas[inner.0 as usize].iter().copied());
                let mut refs = BTreeSet::new();
                p.collect_cols(&mut refs);
                check_expr_cols(node_id, &refs, &both, enclosing_corr)?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ir::{MirExpr, TableColRef};
    use crate::types::{DataType, TableId, Value};

    #[test]
    fn validator_rejects_cycles() {
        let mut g = PlanGraph::new();
        let c0 = g.mint_col("a", DataType::Int64, false);
        let n0 = g.add_node(RelNode::Filter {
            input: NodeId(1),
            predicates: vec![],
        });
        let _n1 = g.add_node(RelNode::Filter {
            input: n0,
            predicates: vec![],
        });
        g.root = n0;
        g.output_cols = vec![c0];
        let err = validate(&g, true).unwrap_err();
        assert!(err.to_string().contains("cycle"), "got {err}");
    }

    #[test]
    fn validator_rejects_out_of_scope_col() {
        let mut g = PlanGraph::new();
        let c0 = g.mint_col("a", DataType::Int64, false);
        let c_bad = g.mint_col("b", DataType::Int64, false);
        let scan = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "t".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c0)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let filt = g.add_node(RelNode::Filter {
            input: scan,
            predicates: vec![MirExpr::IsNull(Box::new(MirExpr::Col(c_bad)))],
        });
        g.root = filt;
        g.output_cols = vec![c0];
        let err = validate(&g, false).unwrap_err();
        assert!(err.to_string().contains("out-of-scope"), "got {err}");
    }

    #[test]
    fn validator_rejects_duplicate_defining_col() {
        let mut g = PlanGraph::new();
        let c0 = g.mint_col("a", DataType::Int64, false);
        let s1 = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "t1".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c0)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let s2 = g.add_node(RelNode::Scan {
            table_id: TableId(2),
            table_name: "t2".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c0)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let join = g.add_node(RelNode::Join {
            left: s1,
            right: s2,
            kind: JoinKind::Cross,
            mark_col: None,
            eq_keys: vec![],
            residual: vec![],
            range_pred: None,
        });
        g.root = join;
        g.output_cols = vec![c0];
        let err = validate(&g, false).unwrap_err();
        assert!(err.to_string().contains("defined by multiple"), "got {err}");
    }

    #[test]
    fn validator_rejects_apply_after_decorrelation() {
        let mut g = PlanGraph::new();
        let c0 = g.mint_col("a", DataType::Int64, false);
        let c1 = g.mint_col("b", DataType::Int64, false);
        let outer = g.add_node(RelNode::Values {
            cols: vec![c0],
            rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
        });
        let inner = g.add_node(RelNode::Values {
            cols: vec![c1],
            rows: vec![vec![MirExpr::Literal(Value::Int64(2))]],
        });
        let app = g.add_node(RelNode::Apply {
            outer,
            inner,
            kind: ApplyKind::Semi,
            correlated_cols: vec![],
        });
        g.root = app;
        g.output_cols = vec![c0];
        assert!(validate(&g, true).is_ok());
        assert!(validate(&g, false).is_err());
    }

    #[test]
    fn validator_rejects_malformed_recursive_ir_shapes() {
        use crate::sql::ir::inline::inline_single_view_scan;

        // 1. Escaped RecursiveSelfRef outside any RecursiveCte.
        {
            let mut g = PlanGraph::new();
            let c0 = g.mint_col("v", DataType::Int64, true);
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c0],
            });
            g.root = leaf;
            g.output_cols = vec![c0];
            assert!(validate(&g, false).is_err());
        }

        // 2. RecursiveSelfRef escaped to an outer consumer (shared between step and outer Join).
        {
            let mut g = PlanGraph::new();
            let c_base = g.mint_col("v", DataType::Int64, false);
            let c_self = g.mint_col("v", DataType::Int64, true);
            let c_out = g.mint_col("v", DataType::Int64, true);
            let base = g.add_node(RelNode::Values {
                cols: vec![c_base],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c_self],
            });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base,
                step: leaf,
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: true },
                output_cols: vec![c_out],
            });
            let escaped = g.add_node(RelNode::Join {
                left: rec,
                right: leaf,
                kind: JoinKind::Cross,
                mark_col: None,
                eq_keys: vec![],
                residual: vec![],
                range_pred: None,
            });
            g.root = escaped;
            g.output_cols = vec![c_out];
            let err = validate(&g, false).unwrap_err();
            assert!(err.to_string().contains("escaped"), "got {err}");
        }

        // 3. RecursiveSelfRef reachable through base (anchor).
        {
            let mut g = PlanGraph::new();
            let c_self = g.mint_col("v", DataType::Int64, true);
            let c_step = g.mint_col("v", DataType::Int64, true);
            let c_out = g.mint_col("v", DataType::Int64, true);
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c_self],
            });
            let step = g.add_node(RelNode::Project {
                input: leaf,
                exprs: vec![(c_step, MirExpr::Col(c_self))],
            });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base: leaf,
                step,
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: false },
                output_cols: vec![c_out],
            });
            g.root = rec;
            g.output_cols = vec![c_out];
            assert!(validate(&g, false).is_err());
        }

        // 4. Mismatched types between base, step, self leaf, and output_cols.
        {
            let mut g = PlanGraph::new();
            let c_base = g.mint_col("v", DataType::Int64, false);
            let c_self = g.mint_col("v", DataType::Int32, true);
            let c_out = g.mint_col("v", DataType::Int64, true);
            let base = g.add_node(RelNode::Values {
                cols: vec![c_base],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c_self],
            });
            let c_step = g.mint_col("v", DataType::Int64, true);
            let step = g.add_node(RelNode::Project {
                input: leaf,
                exprs: vec![(
                    c_step,
                    MirExpr::Cast {
                        expr: Box::new(MirExpr::Col(c_self)),
                        target: DataType::Int64,
                    },
                )],
            });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base,
                step,
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: false },
                output_cols: vec![c_out],
            });
            g.root = rec;
            g.output_cols = vec![c_out];
            let err = validate(&g, false).unwrap_err();
            assert!(err.to_string().contains("type"), "got {err}");
        }

        // 5. Shared self-dependent subtree used twice inside step (diamond / non-linear).
        {
            let mut g = PlanGraph::new();
            let c_base = g.mint_col("v", DataType::Int64, false);
            let c_self = g.mint_col("v", DataType::Int64, true);
            let c_p1 = g.mint_col("v1", DataType::Int64, true);
            let c_p2 = g.mint_col("v2", DataType::Int64, true);
            let c_step = g.mint_col("v", DataType::Int64, true);
            let c_out = g.mint_col("v", DataType::Int64, true);
            let base = g.add_node(RelNode::Values {
                cols: vec![c_base],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c_self],
            });
            let p1 = g.add_node(RelNode::Project {
                input: leaf,
                exprs: vec![(c_p1, MirExpr::Col(c_self))],
            });
            let p2 = g.add_node(RelNode::Project {
                input: leaf,
                exprs: vec![(c_p2, MirExpr::Col(c_self))],
            });
            let join = g.add_node(RelNode::Join {
                left: p1,
                right: p2,
                kind: JoinKind::Cross,
                mark_col: None,
                eq_keys: vec![],
                residual: vec![],
                range_pred: None,
            });
            let step = g.add_node(RelNode::Project {
                input: join,
                exprs: vec![(c_step, MirExpr::Col(c_p1))],
            });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base,
                step,
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: true },
                output_cols: vec![c_out],
            });
            g.root = rec;
            g.output_cols = vec![c_out];
            let err = validate(&g, false).unwrap_err();
            assert!(err.to_string().contains("non-linear"), "got {err}");
        }

        // 6. Illegal operator (Distinct) on feedback path.
        {
            let mut g = PlanGraph::new();
            let c_base = g.mint_col("v", DataType::Int64, false);
            let c_self = g.mint_col("v", DataType::Int64, true);
            let c_out = g.mint_col("v", DataType::Int64, true);
            let base = g.add_node(RelNode::Values {
                cols: vec![c_base],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let leaf = g.add_node(RelNode::RecursiveSelfRef {
                role: crate::sql::ir::RecursiveSelfRole::Working,
                cte_id: CteId(0),
                cols: vec![c_self],
            });
            let dist = g.add_node(RelNode::Distinct { input: leaf });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base,
                step: dist,
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: true },
                output_cols: vec![c_out],
            });
            g.root = rec;
            g.output_cols = vec![c_out];
            let err = validate(&g, false).unwrap_err();
            assert!(err.to_string().contains("illegal operator"), "got {err}");
        }

        // 7. Actual cycle through RecursiveCte.
        {
            let mut g = PlanGraph::new();
            let c_base = g.mint_col("v", DataType::Int64, false);
            let c_out = g.mint_col("v", DataType::Int64, false);
            let base = g.add_node(RelNode::Values {
                cols: vec![c_base],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let rec = g.add_node(RelNode::RecursiveCte {
                cte_id: CteId(0),
                base,
                step: NodeId(1), // self-cycle!
                mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: true },
                output_cols: vec![c_out],
            });
            g.root = rec;
            g.output_cols = vec![c_out];
            let err = validate(&g, false).unwrap_err();
            assert!(err.to_string().contains("cycle"), "got {err}");
        }

        // 8. Inlining two independent recursive views with colliding CteId(0) remaps owner IDs cleanly.
        {
            let make_rec_view = || {
                let mut v = PlanGraph::new();
                let c_base = v.mint_col("v", DataType::Int64, false);
                let c_self = v.mint_col("v", DataType::Int64, true);
                let c_out = v.mint_col("v", DataType::Int64, true);
                let base = v.add_node(RelNode::Values {
                    cols: vec![c_base],
                    rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
                });
                let leaf = v.add_node(RelNode::RecursiveSelfRef {
                    role: crate::sql::ir::RecursiveSelfRole::Working,
                    cte_id: CteId(0),
                    cols: vec![c_self],
                });
                let rec = v.add_node(RelNode::RecursiveCte {
                    cte_id: CteId(0),
                    base,
                    step: leaf,
                    mode: crate::sql::ir::RecursiveMode::Fixpoint { distinct: true },
                    output_cols: vec![c_out],
                });
                v.root = rec;
                v.output_cols = vec![c_out];
                validate(&v, false).unwrap();
                v
            };
            let v1 = make_rec_view();
            let v2 = make_rec_view();
            let mut combined = PlanGraph::new();
            let (r1, c1) = inline_single_view_scan(&mut combined, &v1).unwrap();
            let (r2, c2) = inline_single_view_scan(&mut combined, &v2).unwrap();
            let join = combined.add_node(RelNode::Join {
                left: r1,
                right: r2,
                kind: JoinKind::Cross,
                mark_col: None,
                eq_keys: vec![],
                residual: vec![],
                range_pred: None,
            });
            combined.root = join;
            combined.output_cols = vec![c1[0], c2[0]];
            validate(&combined, false).unwrap();
        }
    }
}
