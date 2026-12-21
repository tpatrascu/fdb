//! Postorder HIR lowering. A SELECT has two distinct correlation scopes,
//! before and after aggregation. Schedule its expression subqueries only
//! once the corresponding column IDs have been minted.
//!
//! Subqueries in `JOIN ON` and `ORDER BY` depend on columns minted midway through
//! their own task, so those tasks call back into [`Lowerer::lower_query_inner`].
//! The guard keeps that recursion off a small caller stack.
use super::*;

enum Task<'a> {
    Query(&'a BoundQuery),
    NonRecCte(CteId, &'a str, &'a [ColumnMeta]),
    RecGroup(&'a BoundRecursiveGroup),
    EnterCycle(CteId, &'a BoundCycleSpec),
    FinishCycleStep(&'a BoundCycleSpec, &'a [ColumnMeta]),
    FinishCycleAnchor(&'a BoundCycleSpec, &'a [ColumnMeta]),
    CoerceBranch(&'a [ColumnMeta]),
    BuildRecGroup(&'a BoundRecursiveGroup),
    Tail(&'a BoundQuery),
    Body(&'a BoundSetExpr),
    Combine(&'a BoundSetExpr),
    From(&'a BoundSelect),
    Aggregate(&'a BoundSelect),
    Project(&'a BoundSelect),
    Save(&'a BoundQuery),
    PopScope,
}

impl Lowerer {
    pub(super) fn lower_query_inner(
        &mut self,
        query: &BoundQuery,
        outer: &[&[ColId]],
    ) -> Result<Lowered> {
        // Identity only. The borrowed HIR is immutable for this entire walk.
        if let Some(done) = self.ready.remove(&std::ptr::from_ref(query)) {
            return Ok(done);
        }
        crate::stack::try_guarded(|| self.run(query, outer))
    }

    fn run(&mut self, query: &BoundQuery, outer: &[&[ColId]]) -> Result<Lowered> {
        let mut work = vec![Task::Query(query)];
        let mut results: Vec<Lowered> = Vec::new();
        let mut scopes: Vec<_> = outer.iter().map(|s| s.to_vec()).collect();
        while let Some(task) = work.pop() {
            let outer: Vec<_> = scopes.iter().map(Vec::as_slice).collect();
            match task {
                Task::Query(q) => {
                    work.push(Task::Tail(q));
                    work.push(Task::Body(&q.body));
                    for cte in q.ctes.iter().rev() {
                        match cte {
                            BoundCte::NonRecursive { id, name, query } => {
                                work.push(Task::NonRecCte(*id, name, &query.output_columns));
                                work.push(Task::Query(query));
                            }
                            BoundCte::RecursiveGroup(group) => {
                                work.push(Task::RecGroup(group));
                            }
                        }
                    }
                }
                Task::NonRecCte(id, name, output_columns) => {
                    let result = results.pop().unwrap();
                    for (c, meta) in result.1.iter().zip(output_columns) {
                        self.graph.cols[c.0 as usize].name.clone_from(&meta.name);
                    }
                    self.graph.cte_names.insert(id, name.to_string());
                    self.cte_map.insert(id, CteTarget::Normal(result.0, result.1));
                }
                Task::RecGroup(group) => {
                    work.push(Task::BuildRecGroup(group));
                    // Push member step and anchor tasks in reverse order so results pop in
                    // forward order `[m0.anchors..., m0.steps..., m1.anchors..., m1.steps...]`.
                    for m in group.members.iter().rev() {
                        let base_len = if m.cycle.is_some() {
                            m.output_columns.len() - 2
                        } else {
                            m.output_columns.len()
                        };
                        let base_cols = &m.output_columns[..base_len];
                        for step in m.steps.iter().rev() {
                            if let Some(ref spec) = m.cycle {
                                work.push(Task::FinishCycleStep(spec, base_cols));
                                work.push(Task::Body(step));
                                work.push(Task::EnterCycle(m.id, spec));
                            } else {
                                work.push(Task::CoerceBranch(base_cols));
                                work.push(Task::Body(step));
                            }
                        }
                        for anchor in m.anchors.iter().rev() {
                            if let Some(ref spec) = m.cycle {
                                work.push(Task::FinishCycleAnchor(spec, base_cols));
                                work.push(Task::Body(anchor));
                            } else {
                                work.push(Task::CoerceBranch(base_cols));
                                work.push(Task::Body(anchor));
                            }
                        }
                    }
                }
                Task::EnterCycle(id, spec) => {
                    self.active_cycle = Some((id, spec.clone()));
                    self.cycle_branch_path = None;
                }
                Task::CoerceBranch(target) => {
                    let (mut node, mut cols) = results.pop().unwrap();
                    node = self.coerce_branch(node, &mut cols, target);
                    results.push((node, cols));
                }
                Task::FinishCycleAnchor(spec, base_target) => {
                    let (node, cols) = results.pop().unwrap();
                    let lowered = self.wrap_cycle_anchor(node, cols, spec, base_target);
                    results.push(lowered);
                }
                Task::FinishCycleStep(spec, base_target) => {
                    self.active_cycle = None;
                    let (node, cols) = results.pop().unwrap();
                    let lowered = self.wrap_cycle_step(node, cols, spec, base_target)?;
                    results.push(lowered);
                }
                Task::BuildRecGroup(group) => {
                    let total_branches: usize = group
                        .members
                        .iter()
                        .map(|m| m.anchors.len() + m.steps.len())
                        .sum();
                    let branch_results: Vec<Lowered> =
                        results.drain(results.len() - total_branches..).collect();
                    let mut iter = branch_results.into_iter();
                    let mut ir_members = Vec::with_capacity(group.members.len());
                    for m in &group.members {
                        let anchors: Vec<NodeId> =
                            (0..m.anchors.len()).map(|_| iter.next().unwrap().0).collect();
                        let steps: Vec<NodeId> =
                            (0..m.steps.len()).map(|_| iter.next().unwrap().0).collect();
                        let output_cols: Vec<ColId> = m
                            .output_columns
                            .iter()
                            .map(|c| self.graph.mint_col(&c.name, c.data_type, c.nullable))
                            .collect();
                        self.graph.cte_names.insert(m.id, m.name.clone());
                        ir_members.push(RecMember {
                            cte_id: m.id,
                            anchors,
                            steps,
                            mode: m.mode.clone(),
                            output_cols,
                        });
                    }
                    let group_node = self
                        .graph
                        .add_node(RelNode::RecursiveGroup { members: ir_members });
                    for m in &group.members {
                        self.cte_map.insert(
                            m.id,
                            CteTarget::RecursiveMember {
                                group: group_node,
                                cte_id: m.id,
                            },
                        );
                    }
                }
                Task::Tail(q) => {
                    let result = results.pop().unwrap();
                    results.push(self.lower_tail(q, result, &outer)?);
                }
                Task::Body(expr) => match expr {
                    BoundSetExpr::Query(q) => work.push(Task::Query(q)),
                    BoundSetExpr::SetOperation { left, right, .. } => {
                        work.extend([Task::Combine(expr), Task::Body(right), Task::Body(left)]);
                    }
                    BoundSetExpr::Select(sel) => {
                        work.push(Task::From(sel));
                        if let Some(from) = &sel.from {
                            if let BoundSource::Derived(q) = &from.base.source {
                                work.extend([Task::Save(q), Task::Query(q)]);
                            }
                            for j in &from.joins {
                                if !j.is_lateral
                                    && let BoundSource::Derived(q) = &j.right.source
                                {
                                    work.extend([Task::Save(q), Task::Query(q)]);
                                }
                            }
                        }
                    }
                    BoundSetExpr::Values { .. } => work.push(Task::Combine(expr)),
                },
                Task::Combine(expr) => {
                    let result = self.lower_set_expr(expr, &mut results, &outer)?;
                    results.push(result);
                }
                Task::From(sel) => {
                    let result = match &sel.from {
                        Some(from) => self.lower_from(from, &outer)?,
                        None => (
                            self.graph.add_node(RelNode::Values {
                                cols: vec![],
                                rows: vec![vec![]],
                            }),
                            vec![],
                        ),
                    };
                    work.push(Task::Aggregate(sel));
                    schedule(
                        &mut work,
                        &mut scopes,
                        &result.1,
                        sel.filter.iter().chain(&sel.group_by).chain(
                            sel.aggregates.iter().flat_map(|a| {
                                a.args
                                    .iter()
                                    .chain(a.filter.as_ref())
                                    .chain(a.order_by.iter().map(|o| &o.expr))
                            }),
                        ),
                    );
                    results.push(result);
                }
                Task::Aggregate(sel) => {
                    let (mut node, mut cols) = results.pop().unwrap();
                    if let Some(filter) = &sel.filter {
                        node = self.lower_where_filter(filter, node, &mut cols, &outer)?;
                    }
                    if sel.is_grouped() {
                        (node, cols) = self.lower_group_by_and_agg(
                            node,
                            &mut cols,
                            &sel.group_by,
                            &sel.aggregates,
                            &outer,
                        )?;
                    }
                    work.push(Task::Project(sel));
                    schedule(
                        &mut work,
                        &mut scopes,
                        &cols,
                        sel.having.iter().chain(&sel.select_exprs),
                    );
                    results.push((node, cols));
                }
                Task::Project(sel) => {
                    let (mut node, mut cols) = results.pop().unwrap();
                    if let Some(having) = &sel.having {
                        node = self.lower_where_filter(having, node, &mut cols, &outer)?;
                    }
                    results.push(self.lower_projection(sel, node, cols, &outer)?);
                }
                Task::Save(q) => {
                    self.ready
                        .insert(std::ptr::from_ref(q), results.pop().unwrap());
                }
                Task::PopScope => {
                    scopes.pop();
                }
            }
        }
        debug_assert_eq!(results.len(), 1);
        Ok(results.pop().unwrap())
    }

    fn wrap_cycle_anchor(
        &mut self,
        node: NodeId,
        cols: Vec<ColId>,
        spec: &BoundCycleSpec,
        base_target: &[ColumnMeta],
    ) -> Lowered {
        let mut out_cols = Vec::with_capacity(cols.len() + 2);
        let mut exprs = Vec::with_capacity(cols.len() + 2);
        let mut used = BTreeSet::new();
        let mut cycle_val_expr = None;
        for (i, (&c, meta)) in cols.iter().zip(base_target.iter()).enumerate() {
            let ci = self.graph.col_info(c).clone();
            let (out_c, expr) = if ci.data_type == meta.data_type && used.insert(c) {
                (c, MirExpr::Col(c))
            } else if ci.data_type == meta.data_type {
                let nc = self.graph.mint_col(&ci.name, ci.data_type, ci.nullable);
                used.insert(nc);
                (nc, MirExpr::Col(c))
            } else {
                let nc = self
                    .graph
                    .mint_col(&ci.name, meta.data_type, ci.nullable || meta.nullable);
                used.insert(nc);
                (
                    nc,
                    MirExpr::Cast {
                        expr: Box::new(MirExpr::Col(c)),
                        target: meta.data_type,
                    },
                )
            };
            if i == spec.col_idx {
                cycle_val_expr = Some(expr.clone());
            }
            out_cols.push(out_c);
            exprs.push((out_c, expr));
        }
        let mark_c = self
            .graph
            .mint_col(&spec.mark_col, spec.mark_type, false);
        let path_c = self
            .graph
            .mint_col(&spec.path_col, spec.path_type, false);
        out_cols.push(mark_c);
        out_cols.push(path_c);
        exprs.push((mark_c, MirExpr::Literal(spec.default_val.clone())));
        exprs.push((
            path_c,
            MirExpr::ScalarFunc {
                func: ScalarFunc::MakeArray(spec.path_type),
                args: vec![cycle_val_expr.unwrap()],
            },
        ));
        let proj = self.graph.add_node(RelNode::Project { input: node, exprs });
        (proj, out_cols)
    }

    fn wrap_cycle_step(
        &mut self,
        node: NodeId,
        cols: Vec<ColId>,
        spec: &BoundCycleSpec,
        base_target: &[ColumnMeta],
    ) -> Result<Lowered> {
        let (start_node, path_col) = self.cycle_branch_path.take().ok_or_else(|| {
            Error::SqlPlan("internal error: missing recursive self-reference in CYCLE step".into())
        })?;
        // Find the linear path from `start_node` up to `node` and carry `path_col` through every
        // intermediate Project so the final projection can evaluate cycle detection and path append.
        let mut parent_path = Vec::new();
        if !find_node_path(&self.graph, node, start_node, &mut parent_path) {
            return Err(Error::SqlPlan(
                "internal error: failed to locate CYCLE self-reference on step feedback path"
                    .into(),
            ));
        }
        // `parent_path` runs root-to-leaf (`[node, ..., start_node]`); skip `start_node`.
        for &nid in &parent_path[..parent_path.len().saturating_sub(1)] {
            if let RelNode::Project { exprs, .. } = self.graph.node_mut(nid)
                && !exprs.iter().any(|(c, _)| *c == path_col)
            {
                exprs.push((path_col, MirExpr::Col(path_col)));
            }
        }

        let mut out_cols = Vec::with_capacity(cols.len() + 2);
        let mut exprs = Vec::with_capacity(cols.len() + 2);
        let mut used = BTreeSet::new();
        let mut cycle_val_expr = None;
        for (i, (&c, meta)) in cols.iter().zip(base_target.iter()).enumerate() {
            let ci = self.graph.col_info(c).clone();
            let (out_c, expr) = if ci.data_type == meta.data_type && used.insert(c) {
                (c, MirExpr::Col(c))
            } else if ci.data_type == meta.data_type {
                let nc = self.graph.mint_col(&ci.name, ci.data_type, ci.nullable);
                used.insert(nc);
                (nc, MirExpr::Col(c))
            } else {
                let nc = self
                    .graph
                    .mint_col(&ci.name, meta.data_type, ci.nullable || meta.nullable);
                used.insert(nc);
                (
                    nc,
                    MirExpr::Cast {
                        expr: Box::new(MirExpr::Col(c)),
                        target: meta.data_type,
                    },
                )
            };
            if i == spec.col_idx {
                cycle_val_expr = Some(expr.clone());
            }
            out_cols.push(out_c);
            exprs.push((out_c, expr));
        }
        let val_expr = cycle_val_expr.unwrap();
        let contains = MirExpr::ScalarFunc {
            func: ScalarFunc::ArrayContains,
            args: vec![MirExpr::Col(path_col), val_expr.clone()],
        };
        let mark_expr = if spec.mark_type == DataType::Bool
            && spec.mark_val == Value::Bool(true)
            && spec.default_val == Value::Bool(false)
        {
            contains
        } else {
            MirExpr::Case {
                operand: None,
                when_then: vec![(contains, MirExpr::Literal(spec.mark_val.clone()))],
                else_expr: Some(Box::new(MirExpr::Literal(spec.default_val.clone()))),
            }
        };
        let append_expr = MirExpr::ScalarFunc {
            func: ScalarFunc::ArrayAppend,
            args: vec![MirExpr::Col(path_col), val_expr],
        };
        let mark_c = self
            .graph
            .mint_col(&spec.mark_col, spec.mark_type, false);
        let next_path_c = self
            .graph
            .mint_col(&spec.path_col, spec.path_type, false);
        out_cols.push(mark_c);
        out_cols.push(next_path_c);
        exprs.push((mark_c, mark_expr));
        exprs.push((next_path_c, append_expr));
        let proj = self.graph.add_node(RelNode::Project { input: node, exprs });
        Ok((proj, out_cols))
    }
}

/// Find a path from `root` down to `target`, without entering nested recursive groups, and
/// write it to `out` root first. Returns `false` if there is none.
///
/// The walk keeps its own stack, so a deep step plan cannot overflow the thread's stack, and
/// it visits each node at most once, so subtrees shared by several parents are not walked
/// again.
fn find_node_path(graph: &PlanGraph, root: NodeId, target: NodeId, out: &mut Vec<NodeId>) -> bool {
    out.clear();
    if root == target {
        out.push(root);
        return true;
    }
    let mut visited = BTreeSet::from([root]);
    // `(node, its children, index of the next child to try)`, root first.
    let mut path: Vec<(NodeId, Vec<NodeId>, usize)> = vec![(root, walk_children(graph, root), 0)];
    while let Some((_, children, next)) = path.last_mut() {
        let Some(&child) = children.get(*next) else {
            path.pop();
            continue;
        };
        *next += 1;
        if child == target {
            out.extend(path.iter().map(|(node, ..)| *node));
            out.push(child);
            return true;
        }
        if visited.insert(child) {
            path.push((child, walk_children(graph, child), 0));
        }
    }
    false
}

fn walk_children(graph: &PlanGraph, node: NodeId) -> Vec<NodeId> {
    if matches!(graph.node(node), RelNode::RecursiveGroup { .. }) {
        Vec::new()
    } else {
        graph.node(node).children()
    }
}

fn schedule<'a>(
    work: &mut Vec<Task<'a>>,
    scopes: &mut Vec<Vec<ColId>>,
    cols: &[ColId],
    exprs: impl Iterator<Item = &'a HirExpr>,
) {
    let before = work.len();
    for expr in exprs {
        visit_subqueries(expr, |q| {
            if work.len() == before {
                scopes.push(cols.to_vec());
                work.push(Task::PopScope);
            }
            work.extend([Task::Save(q), Task::Query(q)]);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::binder::JoinKind;

    fn cross(graph: &mut PlanGraph, left: NodeId, right: NodeId) -> NodeId {
        graph.add_node(RelNode::Join {
            left,
            right,
            kind: JoinKind::Cross,
            mark_col: None,
            eq_keys: Vec::new(),
            residual: Vec::new(),
            range_pred: None,
        })
    }

    #[test]
    fn cycle_path_search_walks_a_deep_step_plan_on_a_small_stack() {
        // F-02: the recursive search used one stack frame per plan level.
        const DEPTH: usize = 200_000;
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let mut graph = PlanGraph::new();
                let leaf = graph.add_node(RelNode::Empty { cols: Vec::new() });
                let mut top = leaf;
                for _ in 0..DEPTH {
                    top = graph.add_node(RelNode::Filter {
                        input: top,
                        predicates: Vec::new(),
                    });
                }
                let mut path = Vec::new();
                let found = find_node_path(&graph, top, leaf, &mut path);
                (
                    found,
                    path.len(),
                    path.first().copied(),
                    path.last().copied(),
                    top,
                    leaf,
                )
            })
            .unwrap();
        let (found, len, first, last, top, leaf) = handle
            .join()
            .expect("the search must not overflow the stack");
        assert!(found);
        assert_eq!(len, DEPTH + 1);
        assert_eq!((first, last), (Some(top), Some(leaf)));
    }

    #[test]
    fn cycle_path_search_visits_shared_subtrees_once() {
        // Each level joins the previous level with itself, so the plan has 2^64 root-to-leaf
        // paths through 64 nodes. The target hangs off the root's right side, after them all.
        let mut graph = PlanGraph::new();
        let mut shared = graph.add_node(RelNode::Empty { cols: Vec::new() });
        for _ in 0..64 {
            shared = cross(&mut graph, shared, shared);
        }
        let target = graph.add_node(RelNode::Empty { cols: Vec::new() });
        let root = cross(&mut graph, shared, target);
        let mut path = Vec::new();
        assert!(find_node_path(&graph, root, target, &mut path));
        assert_eq!(path, vec![root, target]);

        let missing = graph.add_node(RelNode::Empty { cols: Vec::new() });
        assert!(!find_node_path(&graph, root, missing, &mut path));
        assert!(path.is_empty());
    }
}
