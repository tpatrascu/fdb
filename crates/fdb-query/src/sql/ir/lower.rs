//! HIR (`BoundQuery`) -> Logical IR (`PlanGraph`) lowering.

mod work;

use std::collections::{BTreeSet, HashMap};

use crate::error::{Error, Result};
use crate::sql::binder::{
    AggKind, BoundAsofMatch, BoundCte, BoundDistinctOn, BoundFrom, BoundJoin, BoundPathSpec,
    BoundQuery, BoundRecursiveGroup, BoundRecursiveMember, BoundRelation, BoundSelect,
    BoundSetExpr, BoundSource, CteId, HirAggregate, HirExpr, HirOrderBy, HirWindowExpr, JoinKind,
    SetOpKind, TableFuncKind, WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits,
    WindowFuncKind, collect_hir_chain, fold_balanced_hir,
};
use crate::sql::expr::{BinaryOp, ScalarFunc, UnaryOp};
use crate::sql::ir::{
    ApplyKind, ColId, JoinEqKey, MirAggExpr, MirExpr, MirWindowExpr, NodeId, OrderKey, PlanGraph,
    RangeJoinMode, RangeJoinPred, RecMember, RecursiveSelfRole, RelNode, TableColRef,
    fold_balanced_mir,
};
use crate::sql::types::ColumnMeta;
use crate::types::{DataType, Value};

/// Lower a bound HIR query into a normalized `PlanGraph` (may contain `RelNode::Apply`
/// until Phase 1 decorrelation runs).
pub fn lower_query(query: &BoundQuery) -> Result<PlanGraph> {
    lower_query_with(query, None)
}

/// [`lower_query`], with `values` in the places of the parameters with a declared type. Each value
/// has its type or is NULL.
///
/// A value becomes `CAST(value AS type)`, which the optimizer simplifies. So a NULL keeps its type,
/// and the columns of the graph do not depend on the values.
#[doc(hidden)]
pub fn lower_query_with(query: &BoundQuery, values: Option<&[Value]>) -> Result<PlanGraph> {
    let mut lowerer = Lowerer {
        values,
        graph: PlanGraph::new(),
        cte_map: HashMap::new(),
        ready: HashMap::new(),
        paths: HashMap::new(),
        path_refs: HashMap::new(),
    };
    let (root, out_cols) = lowerer.lower_query_inner(query, &[])?;
    // `ready` is keyed by address. A leftover entry could match a later temporary.
    debug_assert!(lowerer.ready.is_empty());
    lowerer.graph.root = root;
    lowerer.graph.output_cols = out_cols;
    Ok(lowerer.graph)
}

type Lowered = (NodeId, Vec<ColId>);

enum CteTarget {
    Normal(NodeId, Vec<ColId>),
    /// `AS NOT MATERIALIZED`: every reference gets its own copy of the plan.
    Inline(NodeId, Vec<ColId>),
    RecursiveMember {
        group: NodeId,
        cte_id: CteId,
    },
}

struct Lowerer<'a> {
    values: Option<&'a [Value]>,
    ready: HashMap<*const BoundQuery, Lowered>,
    graph: PlanGraph,
    cte_map: HashMap<CteId, CteTarget>,
    /// Recursive members with `SEARCH` / `CYCLE`.
    paths: HashMap<CteId, BoundPathSpec>,
    /// The self-reference of the step being lowered and its [`BoundPathSpec::columns`].
    path_refs: HashMap<CteId, (NodeId, Vec<ColId>)>,
}

impl Lowerer<'_> {
    fn lower_param(&self, index: usize, data_type: Option<DataType>) -> Result<MirExpr> {
        let Some(values) = self.values else {
            return Ok(MirExpr::Param { index, data_type });
        };
        let value = (values.get(index))
            .ok_or_else(|| Error::SqlPlan(format!("missing SQL parameter ${}", index + 1)))?;
        match data_type {
            Some(target) => Ok(MirExpr::Cast {
                expr: Box::new(MirExpr::Literal(value.clone())),
                target,
            }),
            None => Ok(MirExpr::Literal(value.clone())),
        }
    }

    fn lower_tail(
        &mut self,
        query: &BoundQuery,
        (mut node, mut cols): Lowered,
        outer_scopes: &[&[ColId]],
    ) -> Result<Lowered> {
        // Apply ORDER BY / LIMIT / OFFSET if present.
        if !query.order_by.is_empty() || query.limit.is_some() || query.offset.is_some() {
            let mut order_keys = Vec::with_capacity(query.order_by.len());
            for ob in &query.order_by {
                let expr =
                    self.lower_expr_with_subqueries(&ob.expr, &mut node, &mut cols, outer_scopes)?;
                order_keys.push(OrderKey {
                    expr,
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                });
            }
            let row_count = |count: &HirExpr| self.lower_pure_expr(count, &[], &[]);
            let limit = query.limit.as_ref().map(row_count).transpose()?;
            let offset = query.offset.as_ref().map(row_count).transpose()?;
            node = self.graph.add_node(RelNode::TopK {
                input: node,
                order_by: order_keys,
                limit,
                offset,
            });
        }

        // Trim any hidden ORDER BY sort columns appended to `select_exprs`.
        let out_len = query.output_columns.len();
        if cols.len() > out_len {
            let trimmed = cols[..out_len].to_vec();
            let exprs: Vec<(ColId, MirExpr)> =
                trimmed.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            node = self.graph.add_node(RelNode::Project { input: node, exprs });
            cols = trimmed;
        }

        Ok((node, cols))
    }

    fn lower_set_expr(
        &mut self,
        expr: &BoundSetExpr,
        results: &mut Vec<Lowered>,
        outer_scopes: &[&[ColId]],
    ) -> Result<(NodeId, Vec<ColId>)> {
        match expr {
            BoundSetExpr::Select(_) | BoundSetExpr::Query(_) => {
                unreachable!("separate lowering task")
            }
            BoundSetExpr::Values {
                rows,
                output_columns,
            } => {
                let mut cols = Vec::with_capacity(output_columns.len());
                for c in output_columns {
                    cols.push(self.graph.mint_col(&c.name, c.data_type, c.nullable));
                }
                let mut mir_rows = Vec::with_capacity(rows.len());
                for r in rows {
                    let mut mir_row = Vec::with_capacity(r.len());
                    for (e, meta) in r.iter().zip(output_columns.iter()) {
                        let mut m = self.lower_pure_expr(e, &[], outer_scopes)?;
                        if m.inferred_type(&self.graph.cols)
                            .is_some_and(|t| t != meta.data_type)
                        {
                            m = MirExpr::Cast {
                                expr: Box::new(m),
                                target: meta.data_type,
                            };
                        }
                        mir_row.push(m);
                    }
                    mir_rows.push(mir_row);
                }
                let node = self.graph.add_node(RelNode::Values {
                    cols: cols.clone(),
                    rows: mir_rows,
                });
                Ok((node, cols))
            }
            BoundSetExpr::SetOperation {
                op,
                all,
                output_columns,
                ..
            } => {
                let (mut r_node, mut r_cols) = results.pop().unwrap();
                let (mut l_node, mut l_cols) = results.pop().unwrap();
                // Insert coercing CASTs if branch types differ from the unified set-op schema.
                l_node = self.coerce_branch(l_node, &mut l_cols, output_columns);
                r_node = self.coerce_branch(r_node, &mut r_cols, output_columns);

                let out_cols: Vec<ColId> = output_columns
                    .iter()
                    .map(|c| self.graph.mint_col(&c.name, c.data_type, c.nullable))
                    .collect();

                match (op, *all) {
                    (SetOpKind::Union, true) => {
                        let u = self.graph.add_node(RelNode::UnionAll {
                            inputs: vec![l_node, r_node],
                            output_cols: out_cols.clone(),
                        });
                        Ok((u, out_cols))
                    }
                    (SetOpKind::Union, false) => {
                        let u = self.graph.add_node(RelNode::UnionAll {
                            inputs: vec![l_node, r_node],
                            output_cols: out_cols.clone(),
                        });
                        let d = self.graph.add_node(RelNode::Distinct { input: u });
                        Ok((d, out_cols))
                    }
                    (SetOpKind::Except, false) => {
                        // Z-set algebra: Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))
                        let d_l = self.graph.add_node(RelNode::Distinct { input: l_node });
                        let d_r = self.graph.add_node(RelNode::Distinct { input: r_node });
                        let neg_r = self.graph.add_node(RelNode::Negate { input: d_r });
                        let u = self.graph.add_node(RelNode::UnionAll {
                            inputs: vec![d_l, neg_r],
                            output_cols: out_cols.clone(),
                        });
                        let d = self.graph.add_node(RelNode::Distinct { input: u });
                        Ok((d, out_cols))
                    }
                    (SetOpKind::Intersect, false) => {
                        // Z-set algebra: Distinct(Join(Semi, A, B, eq_all_cols [null_safe]))
                        let eq_keys: Vec<JoinEqKey> = l_cols
                            .iter()
                            .zip(r_cols.iter())
                            .map(|(&l, &r)| JoinEqKey {
                                left: MirExpr::Col(l),
                                right: MirExpr::Col(r),
                                null_safe: true,
                            })
                            .collect();
                        let semi = self.graph.add_node(RelNode::Join {
                            left: l_node,
                            right: r_node,
                            kind: JoinKind::Semi,
                            mark_col: None,
                            eq_keys,
                            residual: Vec::new(),
                            range_pred: None,
                            method: None,
                        });
                        let d = self.graph.add_node(RelNode::Distinct { input: semi });
                        // Rename output columns to match unified `output_columns` metadata.
                        let proj_exprs: Vec<(ColId, MirExpr)> = out_cols
                            .iter()
                            .zip(l_cols.iter())
                            .map(|(&oc, &lc)| (oc, MirExpr::Col(lc)))
                            .collect();
                        let proj = self.graph.add_node(RelNode::Project {
                            input: d,
                            exprs: proj_exprs,
                        });
                        Ok((proj, out_cols))
                    }
                    (SetOpKind::Except | SetOpKind::Intersect, true) => Ok(self.lower_bag_set_op(
                        *op,
                        [(l_node, l_cols), (r_node, r_cols)],
                        out_cols,
                    )),
                }
            }
        }
    }

    fn coerce_branch(
        &mut self,
        node: NodeId,
        cols: &mut Vec<ColId>,
        target: &[ColumnMeta],
    ) -> NodeId {
        let needs_cast = cols
            .iter()
            .zip(target.iter())
            .any(|(&c, meta)| self.graph.col_info(c).data_type != meta.data_type);
        if !needs_cast {
            return node;
        }
        let mut new_cols = Vec::with_capacity(cols.len());
        let mut exprs = Vec::with_capacity(cols.len());
        for (&c, meta) in cols.iter().zip(target.iter()) {
            let ci = self.graph.col_info(c).clone();
            if ci.data_type == meta.data_type {
                new_cols.push(c);
                exprs.push((c, MirExpr::Col(c)));
            } else {
                let nc =
                    self.graph
                        .mint_col(&ci.name, meta.data_type, ci.nullable || meta.nullable);
                new_cols.push(nc);
                exprs.push((
                    nc,
                    MirExpr::Cast {
                        expr: Box::new(MirExpr::Col(c)),
                        target: meta.data_type,
                    },
                ));
            }
        }
        *cols = new_cols;
        self.graph.add_node(RelNode::Project { input: node, exprs })
    }

    fn lower_projection(
        &mut self,
        sel: &BoundSelect,
        mut cur_node: NodeId,
        mut cur_cols: Vec<ColId>,
        outer_scopes: &[&[ColId]],
    ) -> Result<Lowered> {
        // 4. Lower Window functions & subqueries inside SELECT expressions
        let mut projected_exprs: Vec<MirExpr> = Vec::with_capacity(sel.select_exprs.len());
        let mut raw_windows: Vec<(Vec<MirExpr>, Vec<OrderKey>, ColId, MirWindowExpr)> = Vec::new();
        for hir in &sel.select_exprs {
            let mir = self.lower_select_expr_with_windows(
                hir,
                &mut cur_node,
                &mut cur_cols,
                outer_scopes,
                &mut raw_windows,
            )?;
            projected_exprs.push(mir);
        }

        // Group window functions with identical `(partition_by, order_by)` into stacked `RelNode::Window` nodes.
        if !raw_windows.is_empty() {
            type WindowGroup = (Vec<MirExpr>, Vec<OrderKey>, Vec<(ColId, MirWindowExpr)>);
            let mut groups: Vec<WindowGroup> = Vec::new();
            for (part, ord, cid, wexpr) in raw_windows {
                if let Some(existing) = groups.iter_mut().find(|(p, o, _)| p == &part && o == &ord)
                {
                    existing.2.push((cid, wexpr));
                } else {
                    groups.push((part, ord, vec![(cid, wexpr)]));
                }
            }
            for (partition_by, order_by, funcs) in groups {
                for (cid, _) in &funcs {
                    cur_cols.push(*cid);
                }
                cur_node = self.graph.add_node(RelNode::Window {
                    input: cur_node,
                    partition_by,
                    order_by,
                    funcs,
                    most: None,
                });
            }
        }

        // 5. Emit SELECT Project (minting fresh ColIds when renaming/computing/duplicating)
        let mut out_cols = Vec::with_capacity(projected_exprs.len());
        let mut proj_pairs = Vec::with_capacity(projected_exprs.len());
        let mut used_passthrough = BTreeSet::new();
        for (i, expr) in projected_exprs.into_iter().enumerate() {
            let (name, data_type, nullable) = if let Some(meta) = sel.output_columns.get(i) {
                (meta.name.clone(), meta.data_type, meta.nullable)
            } else {
                let ty = expr
                    .inferred_type(&self.graph.cols)
                    .unwrap_or(DataType::VarChar);
                (format!("__sort_{i}"), ty, true)
            };
            let cid = match &expr {
                MirExpr::Col(c)
                    if cur_cols.contains(c)
                        && !used_passthrough.contains(c)
                        && self.graph.col_info(*c).name == name
                        && self.graph.col_info(*c).data_type == data_type =>
                {
                    used_passthrough.insert(*c);
                    *c
                }
                _ => self.graph.mint_col(name, data_type, nullable),
            };
            out_cols.push(cid);
            proj_pairs.push((cid, expr));
        }

        cur_node = self.graph.add_node(RelNode::Project {
            input: cur_node,
            exprs: proj_pairs,
        });

        // 6. Optional DISTINCT
        if sel.distinct {
            cur_node = self.graph.add_node(RelNode::Distinct { input: cur_node });
        }
        if let Some(on) = &sel.distinct_on {
            cur_node = self.lower_distinct_on(cur_node, &out_cols, on);
        }

        Ok((cur_node, out_cols))
    }

    /// `DISTINCT ON (k)` is `ROW_NUMBER() OVER (PARTITION BY k ORDER BY ...) = 1`.
    fn lower_distinct_on(&mut self, input: NodeId, cols: &[ColId], on: &BoundDistinctOn) -> NodeId {
        let rn = self.graph.mint_col("__distinct_on", DataType::Int64, false);
        let window = self.graph.add_node(RelNode::Window {
            input,
            partition_by: on.keys.iter().map(|&i| MirExpr::Col(cols[i])).collect(),
            order_by: on
                .order
                .iter()
                .map(|&(i, asc, nulls_first)| OrderKey {
                    expr: MirExpr::Col(cols[i]),
                    asc,
                    nulls_first,
                })
                .collect(),
            funcs: vec![(
                rn,
                MirWindowExpr {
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
        let first = self.graph.add_node(RelNode::Filter {
            input: window,
            predicates: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Col(rn)),
                op: BinaryOp::Eq,
                right: Box::new(MirExpr::Literal(Value::Int64(1))),
            }],
        });
        self.graph.add_node(RelNode::Project {
            input: first,
            exprs: cols.iter().map(|&c| (c, MirExpr::Col(c))).collect(),
        })
    }

    /// `INTERSECT ALL` and `EXCEPT ALL`: count each distinct row per branch, then repeat it
    /// `LEAST(l, r)` or `l - r` times.
    fn lower_bag_set_op(
        &mut self,
        op: SetOpKind,
        branches: [Lowered; 2],
        out_cols: Vec<ColId>,
    ) -> Lowered {
        let int = |n| MirExpr::Literal(Value::Int64(n));
        let mut inputs = Vec::with_capacity(2);
        for (side, (node, cols)) in branches.into_iter().enumerate() {
            let mut exprs = Vec::with_capacity(cols.len() + 2);
            for c in cols {
                let ci = self.graph.col_info(c).clone();
                let fresh = self.graph.mint_col(ci.name, ci.data_type, ci.nullable);
                exprs.push((fresh, MirExpr::Col(c)));
            }
            for tag in 0..2 {
                let c = self.graph.mint_col("__side", DataType::Int64, false);
                exprs.push((c, int(i64::from(tag == side))));
            }
            inputs.push(self.graph.add_node(RelNode::Project { input: node, exprs }));
        }
        let tags = [0, 1].map(|_| self.graph.mint_col("__side", DataType::Int64, false));
        let mut union_cols = out_cols.clone();
        union_cols.extend(tags);
        let union = self.graph.add_node(RelNode::UnionAll {
            inputs,
            output_cols: union_cols,
        });
        let counts = tags.map(|tag| {
            let c = self.graph.mint_col("__count", DataType::Int64, true);
            let agg = MirAggExpr {
                kind: AggKind::Sum,
                args: vec![MirExpr::Col(tag)],
                filter: None,
                distinct: false,
                order_by: Vec::new(),
                output_type: DataType::Int64,
            };
            (c, agg)
        });
        let [l, r] = [counts[0].0, counts[1].0].map(MirExpr::Col);
        let grouped = self.graph.add_node(RelNode::Aggregate {
            input: union,
            group_by: out_cols.clone(),
            aggs: counts.into(),
        });
        let copies = match op {
            SetOpKind::Intersect => MirExpr::ScalarFunc {
                func: ScalarFunc::Least,
                args: vec![l, r],
            },
            _ => MirExpr::Binary {
                left: Box::new(l),
                op: BinaryOp::Sub,
                right: Box::new(r),
            },
        };
        let nth = self.graph.mint_col("__copy", DataType::Int64, false);
        let repeated = self.graph.add_node(RelNode::TableFunc {
            input: Some(grouped),
            kind: TableFuncKind::GenerateSeries {
                elem_type: DataType::Int64,
                with_ordinality: false,
            },
            args: vec![int(1), copies],
            output_cols: vec![nth],
        });
        let node = self.graph.add_node(RelNode::Project {
            input: repeated,
            exprs: out_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect(),
        });
        (node, out_cols)
    }

    fn lower_from(
        &mut self,
        from: &BoundFrom,
        outer_scopes: &[&[ColId]],
    ) -> Result<(NodeId, Vec<ColId>)> {
        let (mut left_node, mut combined_cols) = self.lower_relation(&from.base, outer_scopes)?;

        for j in &from.joins {
            let left_len = combined_cols.len();
            if j.is_lateral {
                let left_cols: Vec<ColId> = combined_cols[..left_len].to_vec();
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(&left_cols);
                let (mut inner_node, right_cols) = self.lower_relation(&j.right, &child_outers)?;
                if j.kind == JoinKind::Left {
                    for &rc in &right_cols {
                        self.graph.cols[rc.0 as usize].nullable = true;
                    }
                }
                if let Some(ref on_hir) = j.on {
                    let shifted_on = shift_on_hir_for_left_apply(on_hir, left_len, 0);
                    let mut inner_cols = right_cols.clone();
                    inner_node = self.lower_where_filter(
                        &shifted_on,
                        inner_node,
                        &mut inner_cols,
                        &child_outers,
                    )?;
                    if inner_cols.len() > right_cols.len() {
                        let exprs: Vec<(ColId, MirExpr)> =
                            right_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
                        inner_node = self.graph.add_node(RelNode::Project {
                            input: inner_node,
                            exprs,
                        });
                    }
                }
                let corr = self.collect_outer_refs(inner_node, &left_cols);
                let apply_kind = match j.kind {
                    JoinKind::Left => ApplyKind::Left,
                    JoinKind::Inner | JoinKind::Cross => ApplyKind::Inner,
                    other => {
                        return Err(Error::SqlPlan(format!(
                            "LATERAL is not supported with {other:?} JOIN"
                        )));
                    }
                };
                left_node = self.graph.add_node(RelNode::Apply {
                    outer: left_node,
                    inner: inner_node,
                    kind: apply_kind,
                    correlated_cols: corr,
                });
                combined_cols.extend_from_slice(&right_cols);
                continue;
            }
            let (right_node, right_cols) = self.lower_relation(&j.right, outer_scopes)?;
            if j.right_outer || j.kind == JoinKind::Full {
                // Left-side columns become nullable after RIGHT or FULL OUTER JOIN.
                for &lc in &combined_cols[..left_len] {
                    self.graph.cols[lc.0 as usize].nullable = true;
                }
            }
            if (!j.right_outer && j.kind == JoinKind::Left) || j.kind == JoinKind::Full {
                // Right-side columns become nullable after LEFT or FULL OUTER JOIN.
                for &rc in &right_cols {
                    self.graph.cols[rc.0 as usize].nullable = true;
                }
            }
            combined_cols.extend_from_slice(&right_cols);

            if let Some(ref on_hir) = j.on
                && hir_contains_subquery(on_hir)
            {
                match (j.kind, j.right_outer) {
                    (JoinKind::Inner | JoinKind::Cross, false) => {
                        let mut hir_conjuncts = Vec::new();
                        split_hir_conjuncts(on_hir, &mut hir_conjuncts);
                        let mut pure_residual = Vec::new();
                        let mut subq_conjuncts = Vec::new();
                        for conj in hir_conjuncts {
                            if hir_contains_subquery(conj) {
                                subq_conjuncts.push(conj);
                            } else {
                                let mir =
                                    self.lower_pure_expr(conj, &combined_cols, outer_scopes)?;
                                pure_residual.extend(MirExpr::split_conjuncts(mir));
                            }
                        }
                        let left_set: BTreeSet<ColId> =
                            combined_cols[..left_len].iter().copied().collect();
                        let right_set: BTreeSet<ColId> = right_cols.iter().copied().collect();
                        let mut eq_keys = Vec::new();
                        let mut kept_residual = Vec::new();
                        for pred in pure_residual {
                            if let Some(key) = try_extract_join_eq_key(&pred, &left_set, &right_set)
                            {
                                eq_keys.push(key);
                            } else {
                                kept_residual.push(pred);
                            }
                        }
                        let eff_kind = if j.kind == JoinKind::Cross
                            && (!eq_keys.is_empty() || !kept_residual.is_empty())
                        {
                            JoinKind::Inner
                        } else {
                            j.kind
                        };
                        left_node = self.graph.add_node(RelNode::Join {
                            left: left_node,
                            right: right_node,
                            kind: eff_kind,
                            mark_col: None,
                            eq_keys,
                            residual: kept_residual,
                            range_pred: None,
                            method: None,
                        });
                        // Apply subquery-containing ON conjuncts on top of the inner join,
                        // keeping `combined_cols` free of hidden mark/single columns so
                        // subsequent JOINs keep exact positional indices.
                        let mut filter_cols = combined_cols.clone();
                        for conj in subq_conjuncts {
                            left_node = self.lower_where_filter(
                                conj,
                                left_node,
                                &mut filter_cols,
                                outer_scopes,
                            )?;
                        }
                        if filter_cols.len() > combined_cols.len() {
                            let exprs: Vec<(ColId, MirExpr)> = combined_cols
                                .iter()
                                .map(|&c| (c, MirExpr::Col(c)))
                                .collect();
                            left_node = self.graph.add_node(RelNode::Project {
                                input: left_node,
                                exprs,
                            });
                        }
                    }
                    (JoinKind::Left, false) => {
                        // Rewrite `A LEFT JOIN B ON P(a, b)` with subqueries in `P` as
                        // `Apply(Left, A, Filter(P'(a, b), B))`, where `A` is pushed as a
                        // depth-1 outer scope and `B` is the local depth-0 scope.
                        let left_cols = &combined_cols[..left_len];
                        let shifted_on = shift_on_hir_for_left_apply(on_hir, left_len, 0);
                        let mut child_outers = outer_scopes.to_vec();
                        child_outers.push(left_cols);
                        let mut inner_cols = right_cols.clone();
                        let mut inner_node = self.lower_where_filter(
                            &shifted_on,
                            right_node,
                            &mut inner_cols,
                            &child_outers,
                        )?;
                        if inner_cols.len() > right_cols.len() {
                            let exprs: Vec<(ColId, MirExpr)> =
                                right_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
                            inner_node = self.graph.add_node(RelNode::Project {
                                input: inner_node,
                                exprs,
                            });
                        }
                        let corr = self.collect_outer_refs(inner_node, left_cols);
                        left_node = self.graph.add_node(RelNode::Apply {
                            outer: left_node,
                            inner: inner_node,
                            kind: ApplyKind::Left,
                            correlated_cols: corr,
                        });
                    }
                    (other, is_right) => {
                        let label = if is_right {
                            "Right".to_string()
                        } else {
                            format!("{other:?}")
                        };
                        return Err(Error::SqlPlan(format!(
                            "subqueries are not supported in {label} JOIN ON"
                        )));
                    }
                }
                continue;
            }

            let mut residual = Vec::new();
            if let Some(ref on_hir) = j.on {
                let on_mir = self.lower_pure_expr(on_hir, &combined_cols, outer_scopes)?;
                residual.extend(MirExpr::split_conjuncts(on_mir));
            }

            // Extract immediate equi-join keys where one side references only left and the other only right.
            let left_set: BTreeSet<ColId> = combined_cols[..left_len].iter().copied().collect();
            let right_set: BTreeSet<ColId> = right_cols.iter().copied().collect();
            let mut eq_keys = Vec::new();
            let mut kept_residual = Vec::new();
            for pred in residual {
                if j.kind == JoinKind::Asof && matches!(pred, MirExpr::Literal(Value::Bool(true))) {
                    continue;
                }
                let extracted = if j.kind == JoinKind::Asof {
                    try_extract_join_eq_key_with_udf(&pred, &left_set, &right_set)
                } else {
                    try_extract_join_eq_key(&pred, &left_set, &right_set)
                };
                if let Some(key) = extracted {
                    eq_keys.push(key);
                } else {
                    kept_residual.push(pred);
                }
            }

            if j.right_outer {
                // Normalize `A RIGHT OUTER JOIN B ON P` to `Project(A.*, B.*)(B LEFT JOIN A ON P)`.
                let swapped_eq: Vec<JoinEqKey> = eq_keys
                    .into_iter()
                    .map(|k| JoinEqKey {
                        left: k.right,
                        right: k.left,
                        null_safe: k.null_safe,
                    })
                    .collect();
                let swapped_join = self.graph.add_node(RelNode::Join {
                    left: right_node,
                    right: left_node,
                    kind: JoinKind::Left,
                    mark_col: None,
                    eq_keys: swapped_eq,
                    residual: kept_residual,
                    range_pred: None,
                    method: None,
                });
                let reorder_exprs: Vec<(ColId, MirExpr)> = combined_cols
                    .iter()
                    .map(|&c| (c, MirExpr::Col(c)))
                    .collect();
                left_node = self.graph.add_node(RelNode::Project {
                    input: swapped_join,
                    exprs: reorder_exprs,
                });
                continue;
            }

            let range_pred = if j.kind == JoinKind::Asof {
                let mc = j.asof_match.as_ref().ok_or_else(|| {
                    Error::SqlPlan("ASOF JOIN missing bound MATCH_CONDITION".into())
                })?;
                if !kept_residual.is_empty() {
                    return Err(Error::SqlPlan(
                        "ASOF JOIN ON clause only supports equality keys between left and right sides (or TRUE)".into(),
                    ));
                }
                let left_ts = self.lower_pure_expr(&mc.left_ts, &combined_cols, outer_scopes)?;
                let right_ts = self.lower_pure_expr(&mc.right_ts, &combined_cols, outer_scopes)?;
                let tie_count = j.right.user_col_count.min(right_cols.len());
                let asof_tie_cols = right_cols[..tie_count].to_vec();
                Some(RangeJoinPred {
                    left_ts,
                    right_ts,
                    mode: RangeJoinMode::AsofPredecessor,
                    asof_tie_cols,
                })
            } else {
                None
            };

            left_node = self.graph.add_node(RelNode::Join {
                left: left_node,
                right: right_node,
                kind: j.kind,
                mark_col: None,
                eq_keys,
                residual: kept_residual,
                range_pred,
                method: None,
            });
        }

        Ok((left_node, combined_cols))
    }

    fn lower_relation(
        &mut self,
        rel: &BoundRelation,
        outer_scopes: &[&[ColId]],
    ) -> Result<(NodeId, Vec<ColId>)> {
        match &rel.source {
            BoundSource::Table(table_id) => {
                let mut cols = Vec::with_capacity(rel.columns.len());
                let mut out_ids = Vec::with_capacity(rel.columns.len());
                for (i, c) in rel.columns.iter().enumerate() {
                    let tcr = if i < rel.user_col_count {
                        TableColRef::User(i)
                    } else {
                        TableColRef::RowId
                    };
                    let cid = self.graph.mint_col(&c.name, c.data_type, c.nullable);
                    cols.push((tcr, cid));
                    out_ids.push(cid);
                }
                let node = self.graph.add_node(RelNode::Scan {
                    table_id: *table_id,
                    table_name: rel.name.clone(),
                    schema_version: rel.schema_version.unwrap_or(0),
                    cols,
                    row_id_range: None,
                    pushed_filters: Vec::new(),
                    index_hint: None,
                });
                Ok((node, out_ids))
            }
            BoundSource::View { registration_id } => {
                let mut cols = Vec::with_capacity(rel.columns.len());
                let mut out_ids = Vec::with_capacity(rel.columns.len());
                for (i, c) in rel.columns.iter().enumerate() {
                    let cid = self.graph.mint_col(&c.name, c.data_type, c.nullable);
                    cols.push((i, cid));
                    out_ids.push(cid);
                }
                let node = self.graph.add_node(RelNode::ViewScan {
                    view_name: rel.name.clone(),
                    registration_id: *registration_id,
                    cols,
                });
                Ok((node, out_ids))
            }
            BoundSource::Cte(cte_id) => {
                let Some(target) = self.cte_map.get(cte_id) else {
                    return Err(Error::SqlPlan(format!(
                        "internal error: unresolved CTE id {:?}",
                        cte_id
                    )));
                };
                match target {
                    CteTarget::Normal(cte_node, cte_cols)
                    | CteTarget::Inline(cte_node, cte_cols) => {
                        let (mut cte_node, mut cte_cols) = (*cte_node, cte_cols.clone());
                        if matches!(target, CteTarget::Inline(..)) {
                            let shared = self
                                .cte_map
                                .values()
                                .filter_map(|t| match t {
                                    CteTarget::Normal(node, _) => Some(*node),
                                    CteTarget::RecursiveMember { group, .. } => Some(*group),
                                    CteTarget::Inline(..) => None,
                                })
                                .collect();
                            (cte_node, cte_cols) = crate::sql::ir::inline::duplicate_subplan(
                                &mut self.graph,
                                cte_node,
                                &cte_cols,
                                &shared,
                            );
                        }
                        // Wrap shared CTE node with a consumer renaming Project to preserve SSA ColId uniqueness.
                        let mut out_ids = Vec::with_capacity(rel.columns.len());
                        let mut exprs = Vec::with_capacity(rel.columns.len());
                        for (sc, &src_cid) in rel.columns.iter().zip(cte_cols.iter()) {
                            let cid = self.graph.mint_col(&sc.name, sc.data_type, sc.nullable);
                            out_ids.push(cid);
                            exprs.push((cid, MirExpr::Col(src_cid)));
                        }
                        let proj = self.graph.add_node(RelNode::Project {
                            input: cte_node,
                            exprs,
                        });
                        Ok((proj, out_ids))
                    }
                    CteTarget::RecursiveMember { group, cte_id } => {
                        let group = *group;
                        let cte_id = *cte_id;
                        let out_ids: Vec<ColId> = rel
                            .columns
                            .iter()
                            .map(|sc| self.graph.mint_col(&sc.name, sc.data_type, sc.nullable))
                            .collect();
                        let node = self.graph.add_node(RelNode::RecursiveOutput {
                            group,
                            cte_id,
                            cols: out_ids.clone(),
                        });
                        Ok((node, out_ids))
                    }
                }
            }
            BoundSource::RecursiveSelf(cte_id) | BoundSource::RecursiveState(cte_id) => {
                // Each occurrence defines fresh SSA columns. The driver shares
                // the underlying frontier or snapshot across all occurrences.
                let base_cols: Vec<_> = rel
                    .columns
                    .iter()
                    .map(|sc| self.graph.mint_col(&sc.name, sc.data_type, sc.nullable))
                    .collect();
                let role = if matches!(rel.source, BoundSource::RecursiveState(_)) {
                    RecursiveSelfRole::State
                } else {
                    RecursiveSelfRole::Working
                };
                if matches!(role, RecursiveSelfRole::Working)
                    && let Some(spec) = self.paths.get(cte_id)
                {
                    let added: Vec<_> = spec
                        .columns()
                        .iter()
                        .map(|c| self.graph.mint_col(&c.name, c.data_type, c.nullable))
                        .collect();
                    let mut node = self.graph.add_node(RelNode::RecursiveSelfRef {
                        cte_id: *cte_id,
                        role,
                        cols: [base_cols.as_slice(), added.as_slice()].concat(),
                    });
                    if let Some(cycle) = &spec.cycle {
                        // Do not extend a row that closed a cycle.
                        let stop_pred = MirExpr::Binary {
                            left: Box::new(MirExpr::Col(added[added.len() - 2])),
                            op: BinaryOp::Eq,
                            right: Box::new(MirExpr::Literal(cycle.default_val.clone())),
                        };
                        node = self.graph.add_node(RelNode::Filter {
                            input: node,
                            predicates: vec![stop_pred],
                        });
                    }
                    self.path_refs.insert(*cte_id, (node, added));
                    return Ok((node, base_cols));
                }
                let node = self.graph.add_node(RelNode::RecursiveSelfRef {
                    cte_id: *cte_id,
                    role,
                    cols: base_cols.clone(),
                });
                Ok((node, base_cols))
            }
            BoundSource::Derived(subquery) => {
                let (mut sub_node, mut sub_cols) =
                    self.lower_query_inner(subquery, outer_scopes)?;
                // Apply derived-table column aliases if any differed.
                let mut needs_rename = false;
                for (sc, &cid) in rel.columns.iter().zip(sub_cols.iter()) {
                    if self.graph.col_info(cid).name != sc.name {
                        needs_rename = true;
                        break;
                    }
                }
                if needs_rename {
                    let mut new_cols = Vec::with_capacity(sub_cols.len());
                    let mut exprs = Vec::with_capacity(sub_cols.len());
                    for (sc, &src_cid) in rel.columns.iter().zip(sub_cols.iter()) {
                        let cid = self.graph.mint_col(&sc.name, sc.data_type, sc.nullable);
                        new_cols.push(cid);
                        exprs.push((cid, MirExpr::Col(src_cid)));
                    }
                    sub_node = self.graph.add_node(RelNode::Project {
                        input: sub_node,
                        exprs,
                    });
                    sub_cols = new_cols;
                }
                if rel.boundary {
                    sub_node = self.graph.add_node(RelNode::Boundary { input: sub_node });
                }
                Ok((sub_node, sub_cols))
            }
            BoundSource::Restricted(restricted) => {
                let (mut node, cols) = self.lower_relation(&restricted.relation, outer_scopes)?;
                // Directly above the scan and without a projection, so that the optimizer still
                // sees a filtered scan and can use its indexes.
                if let Some(condition) = &restricted.condition {
                    let map = (0..).map(ColId).zip(cols.iter().copied()).collect();
                    node = self.graph.add_node(RelNode::Filter {
                        input: node,
                        predicates: MirExpr::split_conjuncts(condition.remap_cols(&map)),
                    });
                }
                node = self.graph.add_node(RelNode::Boundary { input: node });
                Ok((node, restricted.columns.iter().map(|&i| cols[i]).collect()))
            }
            BoundSource::TableFunc { kind, args } => {
                let mut mir_args = Vec::with_capacity(args.len());
                for arg in args {
                    if hir_contains_subquery(arg) {
                        return Err(Error::SqlPlan(
                            "subqueries inside table-valued function arguments are not yet supported; wrap in a LATERAL derived table"
                                .into(),
                        ));
                    }
                    mir_args.push(self.lower_pure_expr(arg, &[], outer_scopes)?);
                }
                let output_cols: Vec<ColId> = rel
                    .columns
                    .iter()
                    .map(|sc| self.graph.mint_col(&sc.name, sc.data_type, sc.nullable))
                    .collect();
                let node = self.graph.add_node(RelNode::TableFunc {
                    input: None,
                    kind: *kind,
                    args: mir_args,
                    output_cols: output_cols.clone(),
                });
                Ok((node, output_cols))
            }
        }
    }

    fn lower_where_filter(
        &mut self,
        filter: &HirExpr,
        mut cur_node: NodeId,
        cur_cols: &mut Vec<ColId>,
        outer_scopes: &[&[ColId]],
    ) -> Result<NodeId> {
        let mut conjuncts = Vec::new();
        split_hir_conjuncts(filter, &mut conjuncts);
        let mut plain_preds = Vec::new();

        for conj in conjuncts {
            match conj {
                HirExpr::Exists { subquery, negated } => {
                    // Flush any accumulated plain predicates before Semi/Anti Apply so they
                    // run before the subquery check if order matters.
                    if !plain_preds.is_empty() {
                        cur_node = self.graph.add_node(RelNode::Filter {
                            input: cur_node,
                            predicates: std::mem::take(&mut plain_preds),
                        });
                    }
                    let mut child_outers = outer_scopes.to_vec();
                    child_outers.push(cur_cols.as_slice());
                    let (inner_node, _) = self.lower_query_inner(subquery, &child_outers)?;
                    let corr = self.collect_outer_refs(inner_node, cur_cols);
                    cur_node = self.graph.add_node(RelNode::Apply {
                        outer: cur_node,
                        inner: inner_node,
                        kind: if *negated {
                            ApplyKind::Anti
                        } else {
                            ApplyKind::Semi
                        },
                        correlated_cols: corr,
                    });
                }
                HirExpr::InSubquery {
                    exprs,
                    op,
                    subquery,
                    negated,
                } => {
                    if !plain_preds.is_empty() {
                        cur_node = self.graph.add_node(RelNode::Filter {
                            input: cur_node,
                            predicates: std::mem::take(&mut plain_preds),
                        });
                    }
                    let mut lhs = Vec::with_capacity(exprs.len());
                    for e in exprs {
                        lhs.push(self.lower_expr_with_subqueries(
                            e,
                            &mut cur_node,
                            cur_cols,
                            outer_scopes,
                        )?);
                    }
                    let mut child_outers = outer_scopes.to_vec();
                    child_outers.push(cur_cols.as_slice());
                    let (inner_node, inner_cols) =
                        self.lower_query_inner(subquery, &child_outers)?;
                    let rhs = &inner_cols[..lhs.len()];
                    let mut match_pred = row_comparison(&lhs, *op, rhs);
                    if *negated {
                        // The row survives only if every comparison is FALSE, so a NULL
                        // comparison also counts as a match.
                        if let ([l], [r]) = (lhs.as_slice(), rhs) {
                            let mut null_checks = Vec::new();
                            if self.mir_expr_nullable(l) {
                                null_checks.push(MirExpr::IsNull(Box::new(l.clone())));
                            }
                            if self.graph.col_info(*r).nullable {
                                null_checks.push(MirExpr::IsNull(Box::new(MirExpr::Col(*r))));
                            }
                            for check in null_checks {
                                match_pred = MirExpr::Binary {
                                    left: Box::new(match_pred),
                                    op: BinaryOp::Or,
                                    right: Box::new(check),
                                };
                            }
                        } else if lhs.iter().any(|l| self.mir_expr_nullable(l))
                            || rhs.iter().any(|&r| self.graph.col_info(r).nullable)
                        {
                            match_pred = MirExpr::Binary {
                                left: Box::new(match_pred),
                                op: BinaryOp::IsDistinctFrom,
                                right: Box::new(MirExpr::Literal(Value::Bool(false))),
                            };
                        }
                    }
                    let filtered_inner = self.graph.add_node(RelNode::Filter {
                        input: inner_node,
                        predicates: vec![match_pred],
                    });
                    let corr = self.collect_outer_refs(filtered_inner, cur_cols);
                    cur_node = self.graph.add_node(RelNode::Apply {
                        outer: cur_node,
                        inner: filtered_inner,
                        kind: if *negated {
                            ApplyKind::Anti
                        } else {
                            ApplyKind::Semi
                        },
                        correlated_cols: corr,
                    });
                }
                other => {
                    let mir = self.lower_expr_with_subqueries(
                        other,
                        &mut cur_node,
                        cur_cols,
                        outer_scopes,
                    )?;
                    plain_preds.extend(MirExpr::split_conjuncts(mir));
                }
            }
        }

        if !plain_preds.is_empty() {
            cur_node = self.graph.add_node(RelNode::Filter {
                input: cur_node,
                predicates: plain_preds,
            });
        }

        Ok(cur_node)
    }

    fn lower_group_by_and_agg(
        &mut self,
        mut input: NodeId,
        cur_cols: &mut Vec<ColId>,
        group_by: &[HirExpr],
        aggregates: &[HirAggregate],
        outer_scopes: &[&[ColId]],
    ) -> Result<(NodeId, Vec<ColId>)> {
        // Compute any non-plain group-by expressions in a pre-Aggregate Project so
        // `RelNode::Aggregate::group_by` is strictly `Vec<ColId>`.
        let mut group_col_ids = Vec::with_capacity(group_by.len());
        let mut extra_proj: Vec<(ColId, MirExpr)> = Vec::new();
        for (i, g) in group_by.iter().enumerate() {
            let mir = self.lower_expr_with_subqueries(g, &mut input, cur_cols, outer_scopes)?;
            match mir {
                MirExpr::Col(c) if cur_cols.contains(&c) => {
                    group_col_ids.push(c);
                }
                other => {
                    let ty = other
                        .inferred_type(&self.graph.cols)
                        .unwrap_or(DataType::VarChar);
                    let nullable = self.mir_expr_nullable(&other);
                    let cid = self.graph.mint_col(format!("__grp_{i}"), ty, nullable);
                    extra_proj.push((cid, other));
                    group_col_ids.push(cid);
                }
            }
        }

        // Lower aggregate arguments and FILTER predicates (extracting any subqueries first).
        let mut mir_aggs: Vec<(ColId, MirAggExpr)> = Vec::with_capacity(aggregates.len());
        for (i, agg) in aggregates.iter().enumerate() {
            let mut mir_args = Vec::with_capacity(agg.args.len());
            for a in &agg.args {
                mir_args.push(self.lower_expr_with_subqueries(
                    a,
                    &mut input,
                    cur_cols,
                    outer_scopes,
                )?);
            }
            let mir_filter = agg
                .filter
                .as_ref()
                .map(|f| self.lower_expr_with_subqueries(f, &mut input, cur_cols, outer_scopes))
                .transpose()?;
            let mut mir_order_by = Vec::with_capacity(agg.order_by.len());
            for ob in &agg.order_by {
                let expr =
                    self.lower_expr_with_subqueries(&ob.expr, &mut input, cur_cols, outer_scopes)?;
                mir_order_by.push(OrderKey {
                    expr,
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                });
            }
            let nullable = !matches!(
                agg.kind,
                crate::sql::binder::AggKind::CountStar | crate::sql::binder::AggKind::Count
            );
            let cid = self
                .graph
                .mint_col(format!("__agg_{i}"), agg.output_type, nullable);
            mir_aggs.push((
                cid,
                MirAggExpr {
                    kind: agg.kind,
                    args: mir_args,
                    filter: mir_filter,
                    distinct: agg.distinct,
                    order_by: mir_order_by,
                    output_type: agg.output_type,
                },
            ));
        }

        if !extra_proj.is_empty() {
            let mut proj_exprs: Vec<(ColId, MirExpr)> =
                cur_cols.iter().map(|&c| (c, MirExpr::Col(c))).collect();
            proj_exprs.extend(extra_proj);
            input = self.graph.add_node(RelNode::Project {
                input,
                exprs: proj_exprs,
            });
        }

        let mut agg_out_cols = group_col_ids.clone();
        agg_out_cols.extend(mir_aggs.iter().map(|(c, _)| *c));

        let agg_node = self.graph.add_node(RelNode::Aggregate {
            input,
            group_by: group_col_ids,
            aggs: mir_aggs,
        });
        Ok((agg_node, agg_out_cols))
    }

    fn lower_select_expr_with_windows(
        &mut self,
        expr: &HirExpr,
        cur_node: &mut NodeId,
        cur_cols: &mut Vec<ColId>,
        outer_scopes: &[&[ColId]],
        windows: &mut Vec<(Vec<MirExpr>, Vec<OrderKey>, ColId, MirWindowExpr)>,
    ) -> Result<MirExpr> {
        crate::stack::try_guarded(|| {
            self.lower_select_node(expr, cur_node, cur_cols, outer_scopes, windows)
        })
    }

    fn lower_select_node(
        &mut self,
        expr: &HirExpr,
        cur_node: &mut NodeId,
        cur_cols: &mut Vec<ColId>,
        outer_scopes: &[&[ColId]],
        windows: &mut Vec<(Vec<MirExpr>, Vec<OrderKey>, ColId, MirWindowExpr)>,
    ) -> Result<MirExpr> {
        match expr {
            HirExpr::Window(w) => {
                let mut mir_args = Vec::with_capacity(w.args.len());
                for a in &w.args {
                    mir_args.push(self.lower_expr_with_subqueries(
                        a,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                let mut part = Vec::with_capacity(w.partition_by.len());
                for p in &w.partition_by {
                    part.push(self.lower_expr_with_subqueries(
                        p,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                let mut ord = Vec::with_capacity(w.order_by.len());
                for o in &w.order_by {
                    ord.push(OrderKey {
                        expr: self.lower_expr_with_subqueries(
                            &o.expr,
                            cur_node,
                            cur_cols,
                            outer_scopes,
                        )?,
                        asc: o.asc,
                        nulls_first: o.nulls_first,
                    });
                }
                let wexpr = MirWindowExpr {
                    func: w.func,
                    args: mir_args,
                    frame: w.frame,
                    output_type: w.output_type,
                    nullable: w.nullable,
                };
                // Deduplicate identical window calls in the same SELECT.
                if let Some((_, _, cid, _)) = windows
                    .iter()
                    .find(|(p, o, _, we)| p == &part && o == &ord && we == &wexpr)
                {
                    return Ok(MirExpr::Col(*cid));
                }
                let cid = self.graph.mint_col(
                    format!("__win_{}", windows.len()),
                    w.output_type,
                    w.nullable,
                );
                windows.push((part, ord, cid, wexpr));
                Ok(MirExpr::Col(cid))
            }
            HirExpr::Unary { op, expr: inner } => Ok(MirExpr::Unary {
                op: *op,
                expr: Box::new(self.lower_select_expr_with_windows(
                    inner,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
            }),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_hir_chain(left, right, *op);
                let mut lowered = Vec::with_capacity(chain.len());
                for item in chain {
                    lowered.push(self.lower_select_expr_with_windows(
                        item,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                        windows,
                    )?);
                }
                Ok(fold_balanced_mir(lowered, *op))
            }
            HirExpr::Binary { left, op, right } => Ok(MirExpr::Binary {
                left: Box::new(self.lower_select_expr_with_windows(
                    left,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                op: *op,
                right: Box::new(self.lower_select_expr_with_windows(
                    right,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
            }),
            HirExpr::IsNull(e) => Ok(MirExpr::IsNull(Box::new(
                self.lower_select_expr_with_windows(e, cur_node, cur_cols, outer_scopes, windows)?,
            ))),
            HirExpr::IsNotNull(e) => Ok(MirExpr::IsNotNull(Box::new(
                self.lower_select_expr_with_windows(e, cur_node, cur_cols, outer_scopes, windows)?,
            ))),
            HirExpr::Between {
                expr: e,
                low,
                high,
                negated,
            } => Ok(MirExpr::Between {
                expr: Box::new(self.lower_select_expr_with_windows(
                    e,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                low: Box::new(self.lower_select_expr_with_windows(
                    low,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                high: Box::new(self.lower_select_expr_with_windows(
                    high,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                negated: *negated,
            }),
            HirExpr::InList {
                expr: e,
                list,
                negated,
            } => {
                let me = self.lower_select_expr_with_windows(
                    e,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?;
                let mut mlist = Vec::with_capacity(list.len());
                for item in list {
                    mlist.push(self.lower_select_expr_with_windows(
                        item,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                        windows,
                    )?);
                }
                Ok(MirExpr::InList {
                    expr: Box::new(me),
                    list: mlist,
                    negated: *negated,
                })
            }
            HirExpr::Like {
                expr: e,
                pattern,
                negated,
                case_insensitive,
            } => Ok(MirExpr::Like {
                expr: Box::new(self.lower_select_expr_with_windows(
                    e,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                pattern: Box::new(self.lower_select_expr_with_windows(
                    pattern,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            }),
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let op = operand
                    .as_ref()
                    .map(|o| {
                        self.lower_select_expr_with_windows(
                            o,
                            cur_node,
                            cur_cols,
                            outer_scopes,
                            windows,
                        )
                        .map(Box::new)
                    })
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((
                        self.lower_select_expr_with_windows(
                            w,
                            cur_node,
                            cur_cols,
                            outer_scopes,
                            windows,
                        )?,
                        self.lower_select_expr_with_windows(
                            t,
                            cur_node,
                            cur_cols,
                            outer_scopes,
                            windows,
                        )?,
                    ));
                }
                let el = else_expr
                    .as_ref()
                    .map(|e| {
                        self.lower_select_expr_with_windows(
                            e,
                            cur_node,
                            cur_cols,
                            outer_scopes,
                            windows,
                        )
                        .map(Box::new)
                    })
                    .transpose()?;
                Ok(MirExpr::Case {
                    operand: op,
                    when_then: wt,
                    else_expr: el,
                })
            }
            HirExpr::Cast { expr: e, target } => Ok(MirExpr::Cast {
                expr: Box::new(self.lower_select_expr_with_windows(
                    e,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                    windows,
                )?),
                target: *target,
            }),
            HirExpr::Udf { func, args } => {
                let mut margs = Vec::with_capacity(args.len());
                for a in args {
                    margs.push(self.lower_select_expr_with_windows(
                        a,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                        windows,
                    )?);
                }
                Ok(MirExpr::Udf {
                    func: func.clone(),
                    args: margs,
                })
            }
            HirExpr::ScalarFunc { func, args } => {
                let mut margs = Vec::with_capacity(args.len());
                for a in args {
                    margs.push(self.lower_select_expr_with_windows(
                        a,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                        windows,
                    )?);
                }
                Ok(MirExpr::ScalarFunc {
                    func: *func,
                    args: margs,
                })
            }
            other => self.lower_expr_with_subqueries(other, cur_node, cur_cols, outer_scopes),
        }
    }

    fn lower_expr_with_subqueries(
        &mut self,
        expr: &HirExpr,
        cur_node: &mut NodeId,
        cur_cols: &mut Vec<ColId>,
        outer_scopes: &[&[ColId]],
    ) -> Result<MirExpr> {
        crate::stack::try_guarded(|| self.lower_expr_node(expr, cur_node, cur_cols, outer_scopes))
    }

    fn lower_expr_node(
        &mut self,
        expr: &HirExpr,
        cur_node: &mut NodeId,
        cur_cols: &mut Vec<ColId>,
        outer_scopes: &[&[ColId]],
    ) -> Result<MirExpr> {
        match expr {
            HirExpr::ColumnRef { depth, index, .. } => Ok(MirExpr::Col(self.resolve_col(
                *depth,
                *index,
                cur_cols,
                outer_scopes,
            )?)),
            HirExpr::Param { index, data_type } => self.lower_param(*index, *data_type),
            HirExpr::Literal(v) => Ok(MirExpr::Literal(v.clone())),
            HirExpr::Duration(us) => Ok(MirExpr::Duration(*us)),
            HirExpr::Unary { op, expr } => Ok(MirExpr::Unary {
                op: *op,
                expr: Box::new(self.lower_expr_with_subqueries(
                    expr,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
            }),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_hir_chain(left, right, *op);
                let mut lowered = Vec::with_capacity(chain.len());
                for item in chain {
                    lowered.push(self.lower_expr_with_subqueries(
                        item,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                Ok(fold_balanced_mir(lowered, *op))
            }
            HirExpr::Binary { left, op, right } => Ok(MirExpr::Binary {
                left: Box::new(self.lower_expr_with_subqueries(
                    left,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                op: *op,
                right: Box::new(self.lower_expr_with_subqueries(
                    right,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
            }),
            HirExpr::IsNull(e) => Ok(MirExpr::IsNull(Box::new(self.lower_expr_with_subqueries(
                e,
                cur_node,
                cur_cols,
                outer_scopes,
            )?))),
            HirExpr::IsNotNull(e) => Ok(MirExpr::IsNotNull(Box::new(
                self.lower_expr_with_subqueries(e, cur_node, cur_cols, outer_scopes)?,
            ))),
            HirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(MirExpr::Between {
                expr: Box::new(self.lower_expr_with_subqueries(
                    expr,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                low: Box::new(self.lower_expr_with_subqueries(
                    low,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                high: Box::new(self.lower_expr_with_subqueries(
                    high,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                negated: *negated,
            }),
            HirExpr::InList {
                expr,
                list,
                negated,
            } => {
                let me = self.lower_expr_with_subqueries(expr, cur_node, cur_cols, outer_scopes)?;
                let mut mlist = Vec::with_capacity(list.len());
                for item in list {
                    mlist.push(self.lower_expr_with_subqueries(
                        item,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                Ok(MirExpr::InList {
                    expr: Box::new(me),
                    list: mlist,
                    negated: *negated,
                })
            }
            HirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => Ok(MirExpr::Like {
                expr: Box::new(self.lower_expr_with_subqueries(
                    expr,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                pattern: Box::new(self.lower_expr_with_subqueries(
                    pattern,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            }),
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let op = operand
                    .as_ref()
                    .map(|o| {
                        self.lower_expr_with_subqueries(o, cur_node, cur_cols, outer_scopes)
                            .map(Box::new)
                    })
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((
                        self.lower_expr_with_subqueries(w, cur_node, cur_cols, outer_scopes)?,
                        self.lower_expr_with_subqueries(t, cur_node, cur_cols, outer_scopes)?,
                    ));
                }
                let el = else_expr
                    .as_ref()
                    .map(|e| {
                        self.lower_expr_with_subqueries(e, cur_node, cur_cols, outer_scopes)
                            .map(Box::new)
                    })
                    .transpose()?;
                Ok(MirExpr::Case {
                    operand: op,
                    when_then: wt,
                    else_expr: el,
                })
            }
            HirExpr::Cast { expr, target } => Ok(MirExpr::Cast {
                expr: Box::new(self.lower_expr_with_subqueries(
                    expr,
                    cur_node,
                    cur_cols,
                    outer_scopes,
                )?),
                target: *target,
            }),
            HirExpr::Udf { func, args } => {
                let mut margs = Vec::with_capacity(args.len());
                for a in args {
                    margs.push(self.lower_expr_with_subqueries(
                        a,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                Ok(MirExpr::Udf {
                    func: func.clone(),
                    args: margs,
                })
            }
            HirExpr::ScalarFunc { func, args } => {
                let mut margs = Vec::with_capacity(args.len());
                for a in args {
                    margs.push(self.lower_expr_with_subqueries(
                        a,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                Ok(MirExpr::ScalarFunc {
                    func: *func,
                    args: margs,
                })
            }
            HirExpr::ScalarSubquery(sub) => {
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(cur_cols.as_slice());
                let (inner_node, inner_cols) = self.lower_query_inner(sub, &child_outers)?;
                // Keep a scalar SELECT of a native expression under its
                // enclosing CASE / AND / OR / COALESCE guard. Lifting it to an
                // Apply would eagerly run the call even on excluded rows.
                if let RelNode::Project { input, exprs } = self.graph.node(inner_node)
                    && let [(_, expr)] = exprs.as_slice()
                    && expr.has_udf()
                    && matches!(self.graph.node(*input), RelNode::Values { cols, rows } if cols.is_empty() && rows.len() == 1)
                    && (expr.has_cols() || !expr.is_non_deterministic())
                {
                    return Ok(expr.clone());
                }
                let sub_col = inner_cols[0];
                let sub_info = self.graph.col_info(sub_col).clone();
                let out_col = self.graph.mint_col(
                    format!("__subq_{}", sub_info.name),
                    sub_info.data_type,
                    true,
                );
                let corr = self.collect_outer_refs(inner_node, cur_cols);
                *cur_node = self.graph.add_node(RelNode::Apply {
                    outer: *cur_node,
                    inner: inner_node,
                    kind: ApplyKind::Single { out_col },
                    correlated_cols: corr,
                });
                cur_cols.push(out_col);
                Ok(MirExpr::Col(out_col))
            }
            HirExpr::Exists { subquery, negated } => {
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(cur_cols.as_slice());
                let (inner_node, _) = self.lower_query_inner(subquery, &child_outers)?;
                let out_col = self.graph.mint_col("__exists", DataType::Bool, false);
                let corr = self.collect_outer_refs(inner_node, cur_cols);
                *cur_node = self.graph.add_node(RelNode::Apply {
                    outer: *cur_node,
                    inner: inner_node,
                    kind: ApplyKind::Mark {
                        out_col,
                        is_in: false,
                        predicate: None,
                    },
                    correlated_cols: corr,
                });
                cur_cols.push(out_col);
                if *negated {
                    Ok(MirExpr::Unary {
                        op: UnaryOp::Not,
                        expr: Box::new(MirExpr::Col(out_col)),
                    })
                } else {
                    Ok(MirExpr::Col(out_col))
                }
            }
            HirExpr::InSubquery {
                exprs,
                op,
                subquery,
                negated,
            } => {
                let mut lhs = Vec::with_capacity(exprs.len());
                for e in exprs {
                    lhs.push(self.lower_expr_with_subqueries(
                        e,
                        cur_node,
                        cur_cols,
                        outer_scopes,
                    )?);
                }
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(cur_cols.as_slice());
                let (inner_node, inner_cols) = self.lower_query_inner(subquery, &child_outers)?;
                let out_col = self.graph.mint_col("__in_mark", DataType::Bool, true);
                let pred = row_comparison(&lhs, *op, &inner_cols[..lhs.len()]);
                let mut corr = self.collect_outer_refs(inner_node, cur_cols);
                // Include outer cols referenced by `lhs` if needed? No: `predicate` is
                // evaluated on the Mark join between outer & inner, so `corr` is strictly
                // the inner subquery's correlation columns.
                corr.sort();
                corr.dedup();
                *cur_node = self.graph.add_node(RelNode::Apply {
                    outer: *cur_node,
                    inner: inner_node,
                    kind: ApplyKind::Mark {
                        out_col,
                        is_in: true,
                        predicate: Some(pred),
                    },
                    correlated_cols: corr,
                });
                cur_cols.push(out_col);
                if *negated {
                    Ok(MirExpr::Unary {
                        op: UnaryOp::Not,
                        expr: Box::new(MirExpr::Col(out_col)),
                    })
                } else {
                    Ok(MirExpr::Col(out_col))
                }
            }
            HirExpr::Window(_) => Err(Error::SqlPlan(
                "window functions are not allowed in this expression context".into(),
            )),
        }
    }

    fn lower_pure_expr(
        &self,
        expr: &HirExpr,
        cur_cols: &[ColId],
        outer_scopes: &[&[ColId]],
    ) -> Result<MirExpr> {
        crate::stack::try_guarded(|| self.lower_pure_node(expr, cur_cols, outer_scopes))
    }

    fn lower_pure_node(
        &self,
        expr: &HirExpr,
        cur_cols: &[ColId],
        outer_scopes: &[&[ColId]],
    ) -> Result<MirExpr> {
        match expr {
            HirExpr::ColumnRef { depth, index, .. } => Ok(MirExpr::Col(self.resolve_col(
                *depth,
                *index,
                cur_cols,
                outer_scopes,
            )?)),
            HirExpr::Param { index, data_type } => self.lower_param(*index, *data_type),
            HirExpr::Literal(v) => Ok(MirExpr::Literal(v.clone())),
            HirExpr::Duration(us) => Ok(MirExpr::Duration(*us)),
            HirExpr::Unary { op, expr } => Ok(MirExpr::Unary {
                op: *op,
                expr: Box::new(self.lower_pure_expr(expr, cur_cols, outer_scopes)?),
            }),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_hir_chain(left, right, *op);
                let mut lowered = Vec::with_capacity(chain.len());
                for item in chain {
                    lowered.push(self.lower_pure_expr(item, cur_cols, outer_scopes)?);
                }
                Ok(fold_balanced_mir(lowered, *op))
            }
            HirExpr::Binary { left, op, right } => Ok(MirExpr::Binary {
                left: Box::new(self.lower_pure_expr(left, cur_cols, outer_scopes)?),
                op: *op,
                right: Box::new(self.lower_pure_expr(right, cur_cols, outer_scopes)?),
            }),
            HirExpr::IsNull(e) => Ok(MirExpr::IsNull(Box::new(self.lower_pure_expr(
                e,
                cur_cols,
                outer_scopes,
            )?))),
            HirExpr::IsNotNull(e) => Ok(MirExpr::IsNotNull(Box::new(self.lower_pure_expr(
                e,
                cur_cols,
                outer_scopes,
            )?))),
            HirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(MirExpr::Between {
                expr: Box::new(self.lower_pure_expr(expr, cur_cols, outer_scopes)?),
                low: Box::new(self.lower_pure_expr(low, cur_cols, outer_scopes)?),
                high: Box::new(self.lower_pure_expr(high, cur_cols, outer_scopes)?),
                negated: *negated,
            }),
            HirExpr::InList {
                expr,
                list,
                negated,
            } => Ok(MirExpr::InList {
                expr: Box::new(self.lower_pure_expr(expr, cur_cols, outer_scopes)?),
                list: list
                    .iter()
                    .map(|e| self.lower_pure_expr(e, cur_cols, outer_scopes))
                    .collect::<Result<Vec<_>>>()?,
                negated: *negated,
            }),
            HirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => Ok(MirExpr::Like {
                expr: Box::new(self.lower_pure_expr(expr, cur_cols, outer_scopes)?),
                pattern: Box::new(self.lower_pure_expr(pattern, cur_cols, outer_scopes)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            }),
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => Ok(MirExpr::Case {
                operand: operand
                    .as_ref()
                    .map(|o| {
                        self.lower_pure_expr(o, cur_cols, outer_scopes)
                            .map(Box::new)
                    })
                    .transpose()?,
                when_then: when_then
                    .iter()
                    .map(|(w, t)| {
                        Ok((
                            self.lower_pure_expr(w, cur_cols, outer_scopes)?,
                            self.lower_pure_expr(t, cur_cols, outer_scopes)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                else_expr: else_expr
                    .as_ref()
                    .map(|e| {
                        self.lower_pure_expr(e, cur_cols, outer_scopes)
                            .map(Box::new)
                    })
                    .transpose()?,
            }),
            HirExpr::Cast { expr, target } => Ok(MirExpr::Cast {
                expr: Box::new(self.lower_pure_expr(expr, cur_cols, outer_scopes)?),
                target: *target,
            }),
            HirExpr::Udf { func, args } => Ok(MirExpr::Udf {
                func: func.clone(),
                args: args
                    .iter()
                    .map(|a| self.lower_pure_expr(a, cur_cols, outer_scopes))
                    .collect::<Result<Vec<_>>>()?,
            }),
            HirExpr::ScalarFunc { func, args } => Ok(MirExpr::ScalarFunc {
                func: *func,
                args: args
                    .iter()
                    .map(|a| self.lower_pure_expr(a, cur_cols, outer_scopes))
                    .collect::<Result<Vec<_>>>()?,
            }),
            HirExpr::ScalarSubquery(_) | HirExpr::Exists { .. } | HirExpr::InSubquery { .. } => {
                Err(Error::SqlPlan(
                    "subqueries are not supported in VALUES expressions".into(),
                ))
            }
            HirExpr::Window(_) => Err(Error::SqlPlan(
                "window functions are not allowed in this expression context".into(),
            )),
        }
    }

    fn resolve_col(
        &self,
        depth: usize,
        index: usize,
        cur_cols: &[ColId],
        outer_scopes: &[&[ColId]],
    ) -> Result<ColId> {
        if depth == 0 {
            cur_cols.get(index).copied().ok_or_else(|| {
                Error::SqlPlan(format!(
                    "internal error: local col index {index} out of bounds"
                ))
            })
        } else {
            let scope_idx = outer_scopes.len().checked_sub(depth).ok_or_else(|| {
                Error::SqlPlan(format!("internal error: outer depth {depth} out of bounds"))
            })?;
            outer_scopes[scope_idx].get(index).copied().ok_or_else(|| {
                Error::SqlPlan(format!(
                    "internal error: outer col index {index} (depth {depth}) out of bounds"
                ))
            })
        }
    }

    /// Collect all `ColId`s in `outer_cols` that are referenced anywhere inside `inner_root`.
    fn collect_outer_refs(&self, inner_root: NodeId, outer_cols: &[ColId]) -> Vec<ColId> {
        let outer_set: BTreeSet<ColId> = outer_cols.iter().copied().collect();
        let mut referenced = BTreeSet::new();
        let mut visited = BTreeSet::new();
        collect_subtree_col_refs(&self.graph, inner_root, &mut visited, &mut referenced);
        let mut corr: Vec<ColId> = referenced.intersection(&outer_set).copied().collect();
        corr.sort();
        corr
    }

    fn mir_expr_nullable(&self, expr: &MirExpr) -> bool {
        match expr {
            MirExpr::Col(c) => self.graph.col_info(*c).nullable,
            MirExpr::Literal(v) => matches!(v, Value::Null),
            MirExpr::Duration(_) | MirExpr::IsNull(_) | MirExpr::IsNotNull(_) => false,
            MirExpr::ScalarFunc {
                func: ScalarFunc::Hash64 | ScalarFunc::Random | ScalarFunc::RowText,
                ..
            } => false,
            _ => true,
        }
    }
}

#[doc(hidden)]
pub fn collect_subtree_col_refs(
    graph: &PlanGraph,
    node_id: NodeId,
    visited: &mut BTreeSet<NodeId>,
    out: &mut BTreeSet<ColId>,
) {
    let mut work = vec![node_id];
    while let Some(node_id) = work.pop() {
        if !visited.insert(node_id) {
            continue;
        }
        match graph.node(node_id) {
            RelNode::Scan { pushed_filters, .. } => {
                for f in pushed_filters {
                    f.collect_cols(out);
                }
            }
            RelNode::ViewScan { .. } | RelNode::Empty { .. } | RelNode::RecursiveSelfRef { .. } => {
            }
            RelNode::Values { rows, .. } => {
                for r in rows {
                    for e in r {
                        e.collect_cols(out);
                    }
                }
            }
            RelNode::TableFunc { input, args, .. } => {
                if let Some(inp) = input {
                    work.push(*inp);
                }
                for a in args {
                    a.collect_cols(out);
                }
            }
            RelNode::Filter { input, predicates } => {
                for p in predicates {
                    p.collect_cols(out);
                }
                work.push(*input);
            }
            RelNode::Project { input, exprs } => {
                for (_, e) in exprs {
                    e.collect_cols(out);
                }
                work.push(*input);
            }
            RelNode::UnionAll { inputs, .. } => {
                for &child in inputs {
                    work.push(child);
                }
            }
            RelNode::Negate { input }
            | RelNode::Boundary { input }
            | RelNode::Distinct { input } => {
                work.push(*input);
            }
            RelNode::MultiwayJoin {
                inputs,
                vars,
                var_predicates,
                residual,
            } => {
                for cols in vars {
                    out.extend(cols.iter().copied());
                }
                for p in var_predicates.iter().chain(residual) {
                    p.collect_cols(out);
                }
                work.extend(inputs.iter().copied());
            }
            RelNode::Join {
                left,
                right,
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                for k in eq_keys {
                    k.left.collect_cols(out);
                    k.right.collect_cols(out);
                }
                for r in residual {
                    r.collect_cols(out);
                }
                if let Some(rp) = range_pred {
                    rp.collect_cols(out);
                }
                work.push(*left);
                work.push(*right);
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                for &g in group_by {
                    out.insert(g);
                }
                for (_, a) in aggs {
                    a.collect_cols(out);
                }
                work.push(*input);
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                for p in partition_by {
                    p.collect_cols(out);
                }
                for o in order_by {
                    o.collect_cols(out);
                }
                for (_, f) in funcs {
                    f.collect_cols(out);
                }
                work.push(*input);
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                for o in order_by {
                    o.collect_cols(out);
                }
                if let Some(l) = limit {
                    l.collect_cols(out);
                }
                if let Some(o) = offset {
                    o.collect_cols(out);
                }
                work.push(*input);
            }
            RelNode::RecursiveGroup { members } => {
                for m in members {
                    work.extend(&m.anchors);
                    work.extend(&m.steps);
                }
            }
            RelNode::RecursiveOutput { group, .. } => {
                work.push(*group);
            }
            RelNode::Apply {
                outer,
                inner,
                kind,
                correlated_cols,
            } => {
                for &c in correlated_cols {
                    out.insert(c);
                }
                if let ApplyKind::Mark {
                    predicate: Some(p), ..
                } = kind
                {
                    p.collect_cols(out);
                }
                work.push(*outer);
                work.push(*inner);
            }
        }
    }
}
pub(crate) fn try_extract_join_eq_key(
    pred: &MirExpr,
    left_set: &BTreeSet<ColId>,
    right_set: &BTreeSet<ColId>,
) -> Option<JoinEqKey> {
    // A native call must see matching pairs, never an entire build or probe input.
    if pred.has_udf() {
        return None;
    }
    try_extract_join_eq_key_with_udf(pred, left_set, right_set)
}

/// Like [`try_extract_join_eq_key`], but also accepts equality keys containing native UDFs (used
/// by `ASOF JOIN`, which forbids residual `ON` predicates, and by DBSP view plans where UDFs are
/// validated `IMMUTABLE`).
pub(crate) fn try_extract_join_eq_key_with_udf(
    pred: &MirExpr,
    left_set: &BTreeSet<ColId>,
    right_set: &BTreeSet<ColId>,
) -> Option<JoinEqKey> {
    let MirExpr::Binary { left, op, right } = pred else {
        return None;
    };
    let null_safe = match op {
        BinaryOp::Eq => false,
        BinaryOp::IsNotDistinctFrom => true,
        _ => return None,
    };
    let mut lrefs = BTreeSet::new();
    let mut rrefs = BTreeSet::new();
    left.collect_cols(&mut lrefs);
    right.collect_cols(&mut rrefs);
    if lrefs.is_empty() || rrefs.is_empty() {
        return None;
    }
    let l_in_l = lrefs.iter().all(|c| left_set.contains(c));
    let r_in_r = rrefs.iter().all(|c| right_set.contains(c));
    if l_in_l && r_in_r {
        return Some(JoinEqKey {
            left: (**left).clone(),
            right: (**right).clone(),
            null_safe,
        });
    }
    let l_in_r = lrefs.iter().all(|c| right_set.contains(c));
    let r_in_l = rrefs.iter().all(|c| left_set.contains(c));
    if l_in_r && r_in_l {
        return Some(JoinEqKey {
            left: (**right).clone(),
            right: (**left).clone(),
            null_safe,
        });
    }
    None
}

/// `(l1, l2, ...) op (r1, r2, ...)`. Equality compares every column, and the ordered operators
/// compare lexicographically, deciding at the first pair that is not equal (or is NULL).
fn row_comparison(lhs: &[MirExpr], op: BinaryOp, rhs: &[ColId]) -> MirExpr {
    let cmp = |i: usize, op: BinaryOp| MirExpr::Binary {
        left: Box::new(lhs[i].clone()),
        op,
        right: Box::new(MirExpr::Col(rhs[i])),
    };
    let last = lhs.len() - 1;
    match op {
        BinaryOp::Eq => fold_balanced_mir((0..=last).map(|i| cmp(i, op)).collect(), BinaryOp::And),
        BinaryOp::Ne => fold_balanced_mir((0..=last).map(|i| cmp(i, op)).collect(), BinaryOp::Or),
        _ => {
            let strict = match op {
                BinaryOp::Le => BinaryOp::Lt,
                BinaryOp::Ge => BinaryOp::Gt,
                other => other,
            };
            let mut pred = cmp(last, op);
            for i in (0..last).rev() {
                pred = MirExpr::Binary {
                    left: Box::new(cmp(i, strict)),
                    op: BinaryOp::Or,
                    right: Box::new(MirExpr::Binary {
                        left: Box::new(cmp(i, BinaryOp::Eq)),
                        op: BinaryOp::And,
                        right: Box::new(pred),
                    }),
                };
            }
            pred
        }
    }
}

fn split_hir_conjuncts<'a>(expr: &'a HirExpr, out: &mut Vec<&'a HirExpr>) {
    let mut stack = vec![expr];
    while let Some(cur) = stack.pop() {
        if let HirExpr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } = cur
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(cur);
        }
    }
}

fn hir_contains_subquery(expr: &HirExpr) -> bool {
    let mut found = false;
    visit_subqueries(expr, |_| found = true);
    found
}

fn visit_subqueries<'a>(expr: &'a HirExpr, mut visit: impl FnMut(&'a BoundQuery)) {
    use HirExpr::*;
    let mut stack = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            ScalarSubquery(q) | Exists { subquery: q, .. } => visit(q),
            InSubquery {
                exprs, subquery, ..
            } => {
                visit(subquery);
                stack.extend(exprs);
            }
            ColumnRef { .. } | Param { .. } | Literal(_) | Duration(_) => {}
            Unary { expr, .. } | IsNull(expr) | IsNotNull(expr) | Cast { expr, .. } => {
                stack.push(expr)
            }
            Binary { left, right, .. } => stack.extend([left.as_ref(), right.as_ref()]),
            Between {
                expr, low, high, ..
            } => stack.extend([expr.as_ref(), low.as_ref(), high.as_ref()]),
            InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list);
            }
            Like { expr, pattern, .. } => stack.extend([expr.as_ref(), pattern.as_ref()]),
            Case {
                operand,
                when_then,
                else_expr,
            } => {
                stack.extend(operand.as_deref());
                for (w, t) in when_then {
                    stack.extend([w, t]);
                }
                stack.extend(else_expr.as_deref());
            }
            ScalarFunc { args, .. } | Udf { args, .. } => stack.extend(args),
            Window(w) => {
                stack.extend(&w.args);
                stack.extend(&w.partition_by);
                stack.extend(w.order_by.iter().map(|o| &o.expr));
            }
        }
    }
}

/// Remap column references inside a `LEFT JOIN ... ON` predicate so that `B` (`index >= left_len`)
/// becomes the local depth-0 scope and `A` (`index < left_len`) is inserted as a depth-1 outer
/// scope (shifting any pre-existing outer references by `+1`).
fn shift_on_hir_for_left_apply(expr: &HirExpr, left_len: usize, cur_depth: usize) -> HirExpr {
    crate::stack::guarded(|| shift_hir_node(expr, left_len, cur_depth))
}

fn shift_hir_node(expr: &HirExpr, left_len: usize, cur_depth: usize) -> HirExpr {
    match expr {
        HirExpr::ColumnRef {
            depth,
            index,
            name,
            data_type,
        } => {
            let (new_depth, new_index) = if *depth == cur_depth {
                if *index < left_len {
                    (cur_depth + 1, *index)
                } else {
                    (cur_depth, *index - left_len)
                }
            } else if *depth > cur_depth {
                (*depth + 1, *index)
            } else {
                (*depth, *index)
            };
            HirExpr::ColumnRef {
                depth: new_depth,
                index: new_index,
                name: name.clone(),
                data_type: *data_type,
            }
        }
        HirExpr::Param { .. } => expr.clone(),
        HirExpr::Literal(v) => HirExpr::Literal(v.clone()),
        HirExpr::Duration(us) => HirExpr::Duration(*us),
        HirExpr::Unary { op, expr } => HirExpr::Unary {
            op: *op,
            expr: Box::new(shift_on_hir_for_left_apply(expr, left_len, cur_depth)),
        },
        HirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let items = collect_hir_chain(left, right, *op)
                .into_iter()
                .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
                .collect();
            fold_balanced_hir(items, *op)
        }
        HirExpr::Binary { left, op, right } => HirExpr::Binary {
            left: Box::new(shift_on_hir_for_left_apply(left, left_len, cur_depth)),
            op: *op,
            right: Box::new(shift_on_hir_for_left_apply(right, left_len, cur_depth)),
        },
        HirExpr::IsNull(e) => HirExpr::IsNull(Box::new(shift_on_hir_for_left_apply(
            e, left_len, cur_depth,
        ))),
        HirExpr::IsNotNull(e) => HirExpr::IsNotNull(Box::new(shift_on_hir_for_left_apply(
            e, left_len, cur_depth,
        ))),
        HirExpr::Between {
            expr,
            low,
            high,
            negated,
        } => HirExpr::Between {
            expr: Box::new(shift_on_hir_for_left_apply(expr, left_len, cur_depth)),
            low: Box::new(shift_on_hir_for_left_apply(low, left_len, cur_depth)),
            high: Box::new(shift_on_hir_for_left_apply(high, left_len, cur_depth)),
            negated: *negated,
        },
        HirExpr::InList {
            expr,
            list,
            negated,
        } => HirExpr::InList {
            expr: Box::new(shift_on_hir_for_left_apply(expr, left_len, cur_depth)),
            list: list
                .iter()
                .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
                .collect(),
            negated: *negated,
        },
        HirExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => HirExpr::Like {
            expr: Box::new(shift_on_hir_for_left_apply(expr, left_len, cur_depth)),
            pattern: Box::new(shift_on_hir_for_left_apply(pattern, left_len, cur_depth)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        HirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => HirExpr::Case {
            operand: operand
                .as_deref()
                .map(|o| Box::new(shift_on_hir_for_left_apply(o, left_len, cur_depth))),
            when_then: when_then
                .iter()
                .map(|(w, t)| {
                    (
                        shift_on_hir_for_left_apply(w, left_len, cur_depth),
                        shift_on_hir_for_left_apply(t, left_len, cur_depth),
                    )
                })
                .collect(),
            else_expr: else_expr
                .as_deref()
                .map(|e| Box::new(shift_on_hir_for_left_apply(e, left_len, cur_depth))),
        },
        HirExpr::Cast { expr, target } => HirExpr::Cast {
            expr: Box::new(shift_on_hir_for_left_apply(expr, left_len, cur_depth)),
            target: *target,
        },
        HirExpr::Udf { func, args } => HirExpr::Udf {
            func: func.clone(),
            args: args
                .iter()
                .map(|a| shift_on_hir_for_left_apply(a, left_len, cur_depth))
                .collect(),
        },
        HirExpr::ScalarFunc { func, args } => HirExpr::ScalarFunc {
            func: *func,
            args: args
                .iter()
                .map(|a| shift_on_hir_for_left_apply(a, left_len, cur_depth))
                .collect(),
        },
        HirExpr::ScalarSubquery(q) => HirExpr::ScalarSubquery(Box::new(
            shift_query_for_left_apply(q, left_len, cur_depth + 1),
        )),
        HirExpr::Exists { subquery, negated } => HirExpr::Exists {
            subquery: Box::new(shift_query_for_left_apply(
                subquery,
                left_len,
                cur_depth + 1,
            )),
            negated: *negated,
        },
        HirExpr::InSubquery {
            exprs,
            op,
            subquery,
            negated,
        } => HirExpr::InSubquery {
            exprs: exprs
                .iter()
                .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
                .collect(),
            op: *op,
            subquery: Box::new(shift_query_for_left_apply(
                subquery,
                left_len,
                cur_depth + 1,
            )),
            negated: *negated,
        },
        HirExpr::Window(w) => HirExpr::Window(Box::new(HirWindowExpr {
            func: w.func,
            args: w
                .args
                .iter()
                .map(|a| shift_on_hir_for_left_apply(a, left_len, cur_depth))
                .collect(),
            partition_by: w
                .partition_by
                .iter()
                .map(|p| shift_on_hir_for_left_apply(p, left_len, cur_depth))
                .collect(),
            order_by: w
                .order_by
                .iter()
                .map(|o| shift_order_by_for_left_apply(o, left_len, cur_depth))
                .collect(),
            frame: w.frame,
            output_type: w.output_type,
            nullable: w.nullable,
        })),
    }
}

fn shift_order_by_for_left_apply(ob: &HirOrderBy, left_len: usize, cur_depth: usize) -> HirOrderBy {
    HirOrderBy {
        expr: shift_on_hir_for_left_apply(&ob.expr, left_len, cur_depth),
        asc: ob.asc,
        nulls_first: ob.nulls_first,
    }
}

fn shift_query_for_left_apply(q: &BoundQuery, left_len: usize, cur_depth: usize) -> BoundQuery {
    BoundQuery {
        bindings: q.bindings.clone(),
        expanded_view: q.expanded_view.clone(),
        ctes: q
            .ctes
            .iter()
            .map(|c| match c {
                BoundCte::NonRecursive {
                    id,
                    name,
                    query,
                    materialized,
                } => BoundCte::NonRecursive {
                    materialized: *materialized,
                    id: *id,
                    name: name.clone(),
                    query: Box::new(shift_query_for_left_apply(query, left_len, cur_depth)),
                },
                BoundCte::RecursiveGroup(group) => BoundCte::RecursiveGroup(BoundRecursiveGroup {
                    members: group
                        .members
                        .iter()
                        .map(|m| BoundRecursiveMember {
                            id: m.id,
                            name: m.name.clone(),
                            mode: m.mode.clone(),
                            anchors: m
                                .anchors
                                .iter()
                                .map(|a| shift_set_expr_for_left_apply(a, left_len, cur_depth))
                                .collect(),
                            steps: m
                                .steps
                                .iter()
                                .map(|s| shift_set_expr_for_left_apply(s, left_len, cur_depth))
                                .collect(),
                            path: m.path.clone(),
                            output_columns: m.output_columns.clone(),
                        })
                        .collect(),
                }),
            })
            .collect(),
        body: shift_set_expr_for_left_apply(&q.body, left_len, cur_depth),
        order_by: q
            .order_by
            .iter()
            .map(|o| shift_order_by_for_left_apply(o, left_len, cur_depth))
            .collect(),
        limit: q.limit.clone(),
        offset: q.offset.clone(),
        output_columns: q.output_columns.clone(),
    }
}

fn shift_set_expr_for_left_apply(
    se: &BoundSetExpr,
    left_len: usize,
    cur_depth: usize,
) -> BoundSetExpr {
    match se {
        BoundSetExpr::Select(sel) => BoundSetExpr::Select(Box::new(shift_select_for_left_apply(
            sel, left_len, cur_depth,
        ))),
        BoundSetExpr::SetOperation {
            op,
            all,
            left,
            right,
            output_columns,
        } => BoundSetExpr::SetOperation {
            op: *op,
            all: *all,
            left: Box::new(shift_set_expr_for_left_apply(left, left_len, cur_depth)),
            right: Box::new(shift_set_expr_for_left_apply(right, left_len, cur_depth)),
            output_columns: output_columns.clone(),
        },
        BoundSetExpr::Values {
            rows,
            output_columns,
        } => BoundSetExpr::Values {
            rows: rows
                .iter()
                .map(|r| {
                    r.iter()
                        .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
                        .collect()
                })
                .collect(),
            output_columns: output_columns.clone(),
        },
        BoundSetExpr::Query(q) => {
            BoundSetExpr::Query(Box::new(shift_query_for_left_apply(q, left_len, cur_depth)))
        }
    }
}

fn shift_relation_for_left_apply(
    rel: &BoundRelation,
    left_len: usize,
    cur_depth: usize,
) -> BoundRelation {
    let source = match &rel.source {
        BoundSource::Derived(sub) => BoundSource::Derived(Box::new(shift_query_for_left_apply(
            sub, left_len, cur_depth,
        ))),
        BoundSource::TableFunc { kind, args } => BoundSource::TableFunc {
            kind: *kind,
            args: args
                .iter()
                .map(|a| shift_on_hir_for_left_apply(a, left_len, cur_depth))
                .collect(),
        },
        other => other.clone(),
    };
    BoundRelation {
        source,
        name: rel.name.clone(),
        alias: rel.alias.clone(),
        offset: rel.offset,
        width: rel.width,
        user_col_count: rel.user_col_count,
        columns: rel.columns.clone(),
        schema_version: rel.schema_version,
        indexes: rel.indexes.clone(),
        boundary: rel.boundary,
    }
}

fn shift_select_for_left_apply(
    sel: &BoundSelect,
    left_len: usize,
    cur_depth: usize,
) -> BoundSelect {
    let from = sel.from.as_ref().map(|f| BoundFrom {
        merged: f.merged.clone(),
        star: f.star.clone(),
        base: shift_relation_for_left_apply(&f.base, left_len, cur_depth),
        joins: f
            .joins
            .iter()
            .map(|j| {
                let rhs_depth = if j.is_lateral {
                    cur_depth + 1
                } else {
                    cur_depth
                };
                BoundJoin {
                    kind: j.kind,
                    right_outer: j.right_outer,
                    is_lateral: j.is_lateral,
                    right: shift_relation_for_left_apply(&j.right, left_len, rhs_depth),
                    on: j
                        .on
                        .as_ref()
                        .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth)),
                    asof_match: j.asof_match.as_ref().map(|m| BoundAsofMatch {
                        left_ts: shift_on_hir_for_left_apply(&m.left_ts, left_len, cur_depth),
                        right_ts: shift_on_hir_for_left_apply(&m.right_ts, left_len, cur_depth),
                    }),
                }
            })
            .collect(),
    });
    BoundSelect {
        from,
        filter: sel
            .filter
            .as_ref()
            .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth)),
        distinct: sel.distinct,
        distinct_on: sel.distinct_on.clone(),
        group_by: sel
            .group_by
            .iter()
            .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
            .collect(),
        aggregates: sel
            .aggregates
            .iter()
            .map(|a| HirAggregate {
                kind: a.kind,
                args: a
                    .args
                    .iter()
                    .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
                    .collect(),
                filter: a
                    .filter
                    .as_ref()
                    .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth)),
                distinct: a.distinct,
                order_by: a
                    .order_by
                    .iter()
                    .map(|ob| HirOrderBy {
                        expr: shift_on_hir_for_left_apply(&ob.expr, left_len, cur_depth),
                        asc: ob.asc,
                        nulls_first: ob.nulls_first,
                    })
                    .collect(),
                output_type: a.output_type,
            })
            .collect(),
        has_aggregates: sel.has_aggregates,
        having: sel
            .having
            .as_ref()
            .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth)),
        select_exprs: sel
            .select_exprs
            .iter()
            .map(|e| shift_on_hir_for_left_apply(e, left_len, cur_depth))
            .collect(),
        output_columns: sel.output_columns.clone(),
    }
}
