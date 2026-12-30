//! Postorder HIR lowering. A SELECT has two distinct correlation scopes,
//! before and after aggregation. Schedule its expression subqueries only
//! once the corresponding column IDs have been minted.
//!
//! Subqueries in `JOIN ON` and `ORDER BY` depend on columns minted midway through
//! their own task, so those tasks call back into [`Lowerer::lower_query_inner`].
//! The guard keeps that recursion off a small caller stack.
use super::*;
use crate::sql::binder::{BoundCycleSpec, BoundSearchSpec};

enum Task<'a> {
    Query(&'a BoundQuery),
    NonRecCte(CteId, &'a str, &'a [ColumnMeta], Option<bool>),
    RecGroup(&'a BoundRecursiveGroup),
    EnterPath(CteId, &'a BoundPathSpec),
    FinishPathStep(CteId, &'a BoundPathSpec, &'a [ColumnMeta]),
    FinishPathAnchor(&'a BoundPathSpec, &'a [ColumnMeta]),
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

impl Lowerer<'_> {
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
                            BoundCte::NonRecursive {
                                id,
                                name,
                                query,
                                materialized,
                            } => {
                                work.push(Task::NonRecCte(
                                    *id,
                                    name,
                                    &query.output_columns,
                                    *materialized,
                                ));
                                work.push(Task::Query(query));
                            }
                            BoundCte::RecursiveGroup(group) => {
                                work.push(Task::RecGroup(group));
                            }
                        }
                    }
                }
                Task::NonRecCte(id, name, output_columns, materialized) => {
                    let result = results.pop().unwrap();
                    for (c, meta) in result.1.iter().zip(output_columns) {
                        self.graph.cols[c.0 as usize].name.clone_from(&meta.name);
                    }
                    self.graph.cte_names.insert(id, name.to_string());
                    if materialized == Some(true) {
                        self.graph.materialized.insert(result.0);
                    }
                    // As in PostgreSQL, a volatile body still runs only once.
                    let target = if materialized == Some(false)
                        && !crate::sql::opt::stats::subplan_is_non_deterministic(
                            &self.graph,
                            result.0,
                        ) {
                        CteTarget::Inline(result.0, result.1)
                    } else {
                        CteTarget::Normal(result.0, result.1)
                    };
                    self.cte_map.insert(id, target);
                }
                Task::RecGroup(group) => {
                    work.push(Task::BuildRecGroup(group));
                    // Push member step and anchor tasks in reverse order so results pop in
                    // forward order `[m0.anchors..., m0.steps..., m1.anchors..., m1.steps...]`.
                    for m in group.members.iter().rev() {
                        let added = m.path.as_ref().map_or(0, |p| p.columns().len());
                        let base_len = m.output_columns.len() - added;
                        let base_cols = &m.output_columns[..base_len];
                        for step in m.steps.iter().rev() {
                            if let Some(ref spec) = m.path {
                                work.push(Task::FinishPathStep(m.id, spec, base_cols));
                                work.push(Task::Body(step));
                                work.push(Task::EnterPath(m.id, spec));
                            } else {
                                work.push(Task::CoerceBranch(base_cols));
                                work.push(Task::Body(step));
                            }
                        }
                        for anchor in m.anchors.iter().rev() {
                            if let Some(ref spec) = m.path {
                                work.push(Task::FinishPathAnchor(spec, base_cols));
                                work.push(Task::Body(anchor));
                            } else {
                                work.push(Task::CoerceBranch(base_cols));
                                work.push(Task::Body(anchor));
                            }
                        }
                    }
                }
                Task::EnterPath(id, spec) => {
                    self.paths.insert(id, spec.clone());
                }
                Task::CoerceBranch(target) => {
                    let (mut node, mut cols) = results.pop().unwrap();
                    node = self.coerce_branch(node, &mut cols, target);
                    results.push((node, cols));
                }
                Task::FinishPathAnchor(spec, base_target) => {
                    let (node, cols) = results.pop().unwrap();
                    let lowered = self.wrap_path_anchor(node, cols, spec, base_target);
                    results.push(lowered);
                }
                Task::FinishPathStep(id, spec, base_target) => {
                    let (node, cols) = results.pop().unwrap();
                    let lowered = self.wrap_path_step(id, node, cols, spec, base_target)?;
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
                        let anchors: Vec<NodeId> = (0..m.anchors.len())
                            .map(|_| iter.next().unwrap().0)
                            .collect();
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
                    let group_node = self.graph.add_node(RelNode::RecursiveGroup {
                        members: ir_members,
                    });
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
                            if let Some(q) = from.base.source.derived_query() {
                                work.extend([Task::Save(q), Task::Query(q)]);
                            }
                            for j in &from.joins {
                                if !j.is_lateral
                                    && let Some(q) = j.right.source.derived_query()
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

    /// Project `cols` to the types of `target`. Returns the new columns and their expressions.
    fn project_branch(
        &mut self,
        cols: &[ColId],
        target: &[ColumnMeta],
    ) -> (Vec<ColId>, Vec<(ColId, MirExpr)>) {
        let mut out_cols = Vec::with_capacity(cols.len() + 3);
        let mut exprs = Vec::with_capacity(cols.len() + 3);
        let mut used = BTreeSet::new();
        for (&c, meta) in cols.iter().zip(target) {
            let ci = self.graph.col_info(c).clone();
            let (out_c, expr) = if ci.data_type != meta.data_type {
                let nullable = ci.nullable || meta.nullable;
                let nc = self.graph.mint_col(&ci.name, meta.data_type, nullable);
                let expr = Box::new(MirExpr::Col(c));
                let target = meta.data_type;
                (nc, MirExpr::Cast { expr, target })
            } else if used.insert(c) {
                (c, MirExpr::Col(c))
            } else {
                let nc = self.graph.mint_col(&ci.name, ci.data_type, ci.nullable);
                (nc, MirExpr::Col(c))
            };
            used.insert(out_c);
            out_cols.push(out_c);
            exprs.push((out_c, expr));
        }
        (out_cols, exprs)
    }

    fn wrap_path_anchor(
        &mut self,
        node: NodeId,
        cols: Vec<ColId>,
        spec: &BoundPathSpec,
        base_target: &[ColumnMeta],
    ) -> Lowered {
        let (mut out_cols, mut exprs) = self.project_branch(&cols, base_target);
        let mut added = Vec::with_capacity(3);
        if let Some(search) = &spec.search {
            added.push(if search.seq_type.is_list() {
                make_array(search.seq_type, search_values(search, &exprs, base_target))
            } else {
                MirExpr::Literal(Value::Int64(0))
            });
        }
        if let Some(cycle) = &spec.cycle {
            added.push(MirExpr::Literal(cycle.default_val.clone()));
            added.push(make_array(
                cycle.path_type,
                vec![cycle_value(cycle, &exprs)],
            ));
        }
        self.finish_path(node, spec, added, &mut out_cols, &mut exprs)
    }

    fn wrap_path_step(
        &mut self,
        id: CteId,
        node: NodeId,
        cols: Vec<ColId>,
        spec: &BoundPathSpec,
        base_target: &[ColumnMeta],
    ) -> Result<Lowered> {
        let (start_node, path_cols) = self.path_refs.remove(&id).ok_or_else(|| {
            Error::SqlPlan(
                "internal error: missing recursive self-reference in SEARCH / CYCLE step".into(),
            )
        })?;
        // Find the linear path from `start_node` up to `node` and carry `path_cols` through every
        // intermediate Project so the final projection can evaluate cycle detection and path append.
        let mut parent_path = Vec::new();
        if !find_node_path(&self.graph, node, start_node, &mut parent_path) {
            return Err(Error::SqlPlan(
                "internal error: failed to locate SEARCH / CYCLE self-reference on step feedback path"
                    .into(),
            ));
        }
        // `parent_path` runs root-to-leaf (`[node, ..., start_node]`); skip `start_node`.
        for &nid in &parent_path[..parent_path.len().saturating_sub(1)] {
            if let RelNode::Project { exprs, .. } = self.graph.node_mut(nid) {
                for &col in &path_cols {
                    if !exprs.iter().any(|(c, _)| *c == col) {
                        exprs.push((col, MirExpr::Col(col)));
                    }
                }
            }
        }

        let (mut out_cols, mut exprs) = self.project_branch(&cols, base_target);
        let append = |path: MirExpr, value: MirExpr| MirExpr::ScalarFunc {
            func: ScalarFunc::ArrayAppend,
            args: vec![path, value],
        };
        let mut added = Vec::with_capacity(3);
        if let Some(search) = &spec.search {
            let seq = MirExpr::Col(path_cols[0]);
            added.push(if search.seq_type.is_list() {
                let values = search_values(search, &exprs, base_target);
                values.into_iter().fold(seq, append)
            } else {
                MirExpr::Binary {
                    left: Box::new(seq),
                    op: BinaryOp::Add,
                    right: Box::new(MirExpr::Literal(Value::Int64(1))),
                }
            });
        }
        if let Some(cycle) = &spec.cycle {
            let path = MirExpr::Col(path_cols[path_cols.len() - 1]);
            let value = cycle_value(cycle, &exprs);
            let contains = MirExpr::ScalarFunc {
                func: ScalarFunc::ArrayContains,
                args: vec![path.clone(), value.clone()],
            };
            let mark_expr = if cycle.mark_type == DataType::Bool
                && cycle.mark_val == Value::Bool(true)
                && cycle.default_val == Value::Bool(false)
            {
                contains
            } else {
                MirExpr::Case {
                    operand: None,
                    when_then: vec![(contains, MirExpr::Literal(cycle.mark_val.clone()))],
                    else_expr: Some(Box::new(MirExpr::Literal(cycle.default_val.clone()))),
                }
            };
            added.push(mark_expr);
            added.push(append(path, value));
        }
        Ok(self.finish_path(node, spec, added, &mut out_cols, &mut exprs))
    }

    /// Project the branch columns followed by the values of [`BoundPathSpec::columns`].
    fn finish_path(
        &mut self,
        input: NodeId,
        spec: &BoundPathSpec,
        added: Vec<MirExpr>,
        out_cols: &mut Vec<ColId>,
        exprs: &mut Vec<(ColId, MirExpr)>,
    ) -> Lowered {
        for (meta, expr) in spec.columns().iter().zip(added) {
            let col = self
                .graph
                .mint_col(&meta.name, meta.data_type, meta.nullable);
            out_cols.push(col);
            exprs.push((col, expr));
        }
        let exprs = std::mem::take(exprs);
        let proj = self.graph.add_node(RelNode::Project { input, exprs });
        (proj, std::mem::take(out_cols))
    }
}

fn make_array(ty: DataType, args: Vec<MirExpr>) -> MirExpr {
    MirExpr::ScalarFunc {
        func: ScalarFunc::MakeArray(ty),
        args,
    }
}

/// The path elements that the current row adds to a depth-first `SEARCH` column.
fn search_values(
    spec: &BoundSearchSpec,
    exprs: &[(ColId, MirExpr)],
    base: &[ColumnMeta],
) -> Vec<MirExpr> {
    let target = spec.seq_type.element_type().unwrap_or(spec.seq_type);
    let value = |&i: &usize| {
        let expr = exprs[i].1.clone();
        if base[i].data_type == target {
            return expr;
        }
        let expr = Box::new(expr);
        MirExpr::Cast { expr, target }
    };
    spec.cols.iter().map(value).collect()
}

/// The path element that the current row adds to a `CYCLE` path. The row text of several
/// columns is equal exactly when the columns are.
fn cycle_value(spec: &BoundCycleSpec, exprs: &[(ColId, MirExpr)]) -> MirExpr {
    match spec.cols.as_slice() {
        [col] => exprs[*col].1.clone(),
        cols => MirExpr::ScalarFunc {
            func: ScalarFunc::RowText,
            args: cols.iter().map(|&i| exprs[i].1.clone()).collect(),
        },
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
            method: None,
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
