//! Structural and semantic validator for `PlanGraph` invariants (§5.6).

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::sql::binder::JoinKind;
use crate::sql::ir::{ApplyKind, ColId, NodeId, PlanGraph, RelNode};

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
            RelNode::Apply { .. } if !allow_apply => {
                return Err(Error::SqlPlan(format!(
                    "PlanGraph validation failed: Apply node {id} remained after decorrelation"
                )));
            }
            _ => {}
        }
    }

    // 2. Scope check top-down (so enclosing Apply::correlated_cols propagate into inner subtrees).
    let empty_corr = BTreeSet::new();
    let mut checked: BTreeSet<(NodeId, Vec<ColId>)> = BTreeSet::new();
    validate_scope_rec(graph, graph.root, &schemas, &empty_corr, &mut checked)?;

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

fn validate_scope_rec(
    graph: &PlanGraph,
    node_id: NodeId,
    schemas: &[Vec<ColId>],
    enclosing_corr: &BTreeSet<ColId>,
    visited: &mut BTreeSet<(NodeId, Vec<ColId>)>,
) -> Result<()> {
    let key = (node_id, enclosing_corr.iter().copied().collect());
    if !visited.insert(key) {
        return Ok(());
    }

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
        RelNode::Filter { input, predicates } => {
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for p in predicates {
                p.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::Project { input, exprs } => {
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for (_, e) in exprs {
                e.collect_cols(&mut refs);
            }
            check_expr_cols(node_id, &refs, &avail, enclosing_corr)?;
        }
        RelNode::UnionAll { inputs, .. } => {
            for &ch in inputs {
                validate_scope_rec(graph, ch, schemas, enclosing_corr, visited)?;
            }
        }
        RelNode::Negate { input } | RelNode::Distinct { input } => {
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
        }
        RelNode::Join {
            left,
            right,
            eq_keys,
            residual,
            ..
        } => {
            validate_scope_rec(graph, *left, schemas, enclosing_corr, visited)?;
            validate_scope_rec(graph, *right, schemas, enclosing_corr, visited)?;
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
        }
        RelNode::Aggregate {
            input,
            group_by,
            aggs,
        } => {
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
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
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
            let avail: BTreeSet<ColId> = schemas[input.0 as usize].iter().copied().collect();
            let mut refs = BTreeSet::new();
            for p in partition_by {
                p.collect_cols(&mut refs);
            }
            for o in order_by {
                o.collect_cols(&mut refs);
            }
            for (_, f) in funcs {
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
            validate_scope_rec(graph, *input, schemas, enclosing_corr, visited)?;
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
            validate_scope_rec(graph, *outer, schemas, enclosing_corr, visited)?;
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
            validate_scope_rec(graph, *inner, schemas, &inner_corr, visited)?;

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
}
