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
    Cte(&'a BoundCte),
    Tail(&'a BoundQuery),
    Body(&'a BoundSetExpr),
    Combine(&'a BoundSetExpr),
    RecursiveSetup {
        cte_id: CteId,
        output_columns: &'a [ColumnMeta],
    },
    RecursiveCombine {
        cte_id: CteId,
        distinct: bool,
        output_columns: &'a [ColumnMeta],
    },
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
                        work.push(Task::Cte(cte));
                        work.push(Task::Query(&cte.query));
                    }
                }
                Task::Cte(cte) => {
                    let result = results.pop().unwrap();
                    for (c, meta) in result.1.iter().zip(&cte.query.output_columns) {
                        self.graph.cols[c.0 as usize].name.clone_from(&meta.name);
                    }
                    self.graph.cte_names.insert(cte.id, cte.name.clone());
                    self.cte_map.insert(cte.id, result);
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
                    BoundSetExpr::Recursive {
                        cte_id,
                        distinct,
                        base,
                        step,
                        output_columns,
                    } => {
                        work.extend([
                            Task::RecursiveCombine {
                                cte_id: *cte_id,
                                distinct: *distinct,
                                output_columns,
                            },
                            Task::Body(step),
                            Task::RecursiveSetup {
                                cte_id: *cte_id,
                                output_columns,
                            },
                            Task::Body(base),
                        ]);
                    }
                    BoundSetExpr::Select(sel) => {
                        work.push(Task::From(sel));
                        if let Some(from) = &sel.from {
                            for rel in from.relations() {
                                if let BoundSource::Derived(q) = &rel.source {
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
                Task::RecursiveSetup {
                    cte_id,
                    output_columns,
                } => {
                    let self_cols: Vec<ColId> = output_columns
                        .iter()
                        .map(|c| self.graph.mint_col(&c.name, c.data_type, true))
                        .collect();
                    let self_node = self.graph.add_node(RelNode::RecursiveSelfRef {
                        cte_id,
                        cols: self_cols.clone(),
                    });
                    self.self_ref_map.insert(cte_id, (self_node, self_cols));
                }
                Task::RecursiveCombine {
                    cte_id,
                    distinct,
                    output_columns,
                } => {
                    self.self_ref_map.remove(&cte_id);
                    let (mut step_node, mut step_cols) = results.pop().unwrap();
                    let (mut base_node, mut base_cols) = results.pop().unwrap();
                    base_node = self.coerce_branch(base_node, &mut base_cols, output_columns);
                    step_node = self.coerce_branch(step_node, &mut step_cols, output_columns);
                    let out_cols: Vec<ColId> = output_columns
                        .iter()
                        .map(|c| self.graph.mint_col(&c.name, c.data_type, c.nullable))
                        .collect();
                    let rec_node = self.graph.add_node(RelNode::RecursiveCte {
                        cte_id,
                        base: base_node,
                        step: step_node,
                        distinct,
                        output_cols: out_cols.clone(),
                    });
                    results.push((rec_node, out_cols));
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
                            sel.aggregates
                                .iter()
                                .flat_map(|a| a.args.iter().chain(a.filter.as_ref())),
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
