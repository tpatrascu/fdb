use super::*;

#[derive(Clone, Copy)]
pub(super) struct ExprFlags {
    pub(super) allow_subqueries: bool,
    pub(super) allow_windows: bool,
    pub(super) subquery_context: &'static str,
}

impl ExprFlags {
    pub(super) const SCALAR_ONLY: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "this clause",
    };
    const VALUES: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "VALUES expressions",
    };
    pub(super) const FILTER: Self = Self {
        allow_subqueries: true,
        allow_windows: false,
        subquery_context: "this clause",
    };
    const SELECT: Self = Self {
        allow_subqueries: true,
        allow_windows: true,
        subquery_context: "this clause",
    };
}

pub(super) fn bind_query(db: &Database, query: ast::Query) -> Result<BoundQuery> {
    check_ast_query_budget(&query)?;
    let mut ctx = BinderCtx::new(db);
    bind_query_ctx(&mut ctx, query, &[])
}

pub(super) fn bind_query_ctx(
    ctx: &mut BinderCtx<'_>,
    query: ast::Query,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    crate::stack::guarded(|| bind_query_ctx_inner(ctx, query, outer_scopes))
}

fn bind_query_ctx_inner(
    ctx: &mut BinderCtx<'_>,
    query: ast::Query,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    if let Some(with) = query.with {
        if with.recursive {
            return Err(Error::SqlPlan(
                "WITH RECURSIVE is not yet supported (scheduled for Phase 7)".into(),
            ));
        }
        ctx.cte_scopes.push(HashMap::new());
        let result = (|| -> Result<BoundQuery> {
            let mut ctes = Vec::with_capacity(with.cte_tables.len());
            for cte in with.cte_tables {
                let cte_name = normalize_ident(&cte.alias.name);
                if ctx.cte_scopes.last().unwrap().contains_key(&cte_name) {
                    return Err(Error::SqlPlan(format!(
                        "WITH query name '{cte_name}' specified more than once"
                    )));
                }
                let mut bound_cte_query = bind_query_ctx(ctx, *cte.query, outer_scopes)?;
                if !cte.alias.columns.is_empty() {
                    if cte.alias.columns.len() != bound_cte_query.output_columns.len() {
                        return Err(Error::SqlPlan(format!(
                            "CTE '{cte_name}' specifies {} column aliases, but query returns {} columns",
                            cte.alias.columns.len(),
                            bound_cte_query.output_columns.len()
                        )));
                    }
                    for (col, alias_col) in bound_cte_query
                        .output_columns
                        .iter_mut()
                        .zip(cte.alias.columns.iter())
                    {
                        col.name = normalize_ident(&alias_col.name);
                    }
                }
                let id = ctx.alloc_cte_id();
                let entry = CteEntry {
                    id,
                    columns: bound_cte_query.output_columns.clone(),
                };
                ctx.cte_scopes
                    .last_mut()
                    .unwrap()
                    .insert(cte_name.clone(), entry);
                ctes.push(BoundCte {
                    id,
                    name: cte_name,
                    query: bound_cte_query,
                });
            }
            bind_query_body_and_tail(
                ctx,
                *query.body,
                query.order_by,
                query.limit_clause,
                ctes,
                outer_scopes,
            )
        })();
        ctx.cte_scopes.pop();
        result
    } else {
        bind_query_body_and_tail(
            ctx,
            *query.body,
            query.order_by,
            query.limit_clause,
            Vec::new(),
            outer_scopes,
        )
    }
}

fn bind_query_body_and_tail(
    ctx: &mut BinderCtx<'_>,
    body: ast::SetExpr,
    order_by_clause: Option<ast::OrderBy>,
    limit_clause: Option<ast::LimitClause>,
    ctes: Vec<BoundCte>,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    let order_by_asts = match order_by_clause.map(|o| o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => exprs,
        Some(ast::OrderByKind::All(_)) => {
            return Err(Error::SqlPlan("ORDER BY ALL is not supported".into()));
        }
        None => Vec::new(),
    };

    let (bound_body, order_by, output_columns) = match body {
        ast::SetExpr::Select(s) => {
            let (bound_sel, bound_ob) = bind_select(ctx, *s, &order_by_asts, outer_scopes)?;
            let out_cols = bound_sel.output_columns.clone();
            (
                BoundSetExpr::Select(Box::new(bound_sel)),
                bound_ob,
                out_cols,
            )
        }
        other => {
            let bound_body = bind_set_expr(ctx, other, outer_scopes)?;
            let out_cols = bound_body.output_columns().to_vec();
            let bound_ob = bind_output_only_order_by(&order_by_asts, &out_cols)?;
            (bound_body, bound_ob, out_cols)
        }
    };

    let (limit, offset) = match limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset { limit, offset, .. }) => {
            let lim = limit.as_ref().map(bind_expr_no_scope).transpose()?;
            let off = offset
                .as_ref()
                .map(|o| bind_expr_no_scope(&o.value))
                .transpose()?;
            (lim, off)
        }
        Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (
            Some(bind_expr_no_scope(&limit)?),
            Some(bind_expr_no_scope(&offset)?),
        ),
    };

    Ok(BoundQuery {
        ctes,
        body: bound_body,
        order_by,
        limit,
        offset,
        output_columns,
    })
}

fn bind_output_only_order_by(
    order_by_asts: &[ast::OrderByExpr],
    output_columns: &[ColumnMeta],
) -> Result<Vec<HirOrderBy>> {
    if order_by_asts.is_empty() {
        return Ok(Vec::new());
    }
    let synthetic_rel = BoundRelation {
        source: BoundSource::Cte(CteId(u32::MAX)),
        name: String::new(),
        alias: String::new(),
        offset: 0,
        width: output_columns.len(),
        user_col_count: output_columns.len(),
        columns: output_columns
            .iter()
            .map(|c| ScopeColumn {
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
            })
            .collect(),
        schema_version: None,
        indexes: Vec::new(),
    };
    let out_scope = Scope::from_single(&synthetic_rel);
    let mut order_by = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        check_ast_expr_budget(&oe.expr)?;
        let asc = !matches!(oe.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);
        let output_pos = match try_order_by_ordinal(&oe.expr, output_columns.len())? {
            Some(pos) => Some(pos),
            None => try_order_by_alias(&oe.expr, output_columns),
        };
        let bound_expr = if let Some(pos) = output_pos {
            HirExpr::ColumnRef {
                depth: 0,
                index: pos,
                name: output_columns[pos].name.clone(),
                data_type: output_columns[pos].data_type,
            }
        } else {
            // Allow expressions over the set-op output columns (no subqueries/windows).
            let mut dummy_ctx = None;
            bind_hir_expr_inner(
                &mut dummy_ctx,
                &oe.expr,
                &out_scope,
                &[],
                ExprFlags::SCALAR_ONLY,
            )?
        };
        order_by.push(HirOrderBy {
            expr: bound_expr,
            asc,
            nulls_first,
        });
    }
    Ok(order_by)
}

pub(super) fn bind_set_expr(
    ctx: &mut BinderCtx<'_>,
    expr: ast::SetExpr,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundSetExpr> {
    crate::stack::guarded(|| bind_set_expr_inner(ctx, expr, outer_scopes))
}

fn bind_set_expr_inner(
    ctx: &mut BinderCtx<'_>,
    expr: ast::SetExpr,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundSetExpr> {
    match expr {
        ast::SetExpr::Select(s) => {
            let (bound_sel, _) = bind_select(ctx, *s, &[], outer_scopes)?;
            Ok(BoundSetExpr::Select(Box::new(bound_sel)))
        }
        ast::SetExpr::Query(q) => {
            let bound_q = bind_query_ctx(ctx, *q, outer_scopes)?;
            Ok(BoundSetExpr::Query(Box::new(bound_q)))
        }
        ast::SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let set_op = match op {
                ast::SetOperator::Union => SetOpKind::Union,
                ast::SetOperator::Intersect => SetOpKind::Intersect,
                ast::SetOperator::Except | ast::SetOperator::Minus => SetOpKind::Except,
            };
            let all = match set_quantifier {
                ast::SetQuantifier::All => {
                    if set_op != SetOpKind::Union {
                        return Err(Error::SqlPlan(format!(
                            "{op} ALL is not supported (use {op} or UNION ALL)"
                        )));
                    }
                    true
                }
                ast::SetQuantifier::None | ast::SetQuantifier::Distinct => false,
                other => {
                    return Err(Error::SqlPlan(format!(
                        "unsupported set quantifier '{other}'"
                    )));
                }
            };
            let bound_left = bind_set_expr(ctx, *left, outer_scopes)?;
            let bound_right = bind_set_expr(ctx, *right, outer_scopes)?;
            let l_cols = bound_left.output_columns();
            let r_cols = bound_right.output_columns();
            if l_cols.len() != r_cols.len() {
                return Err(Error::SqlPlan(format!(
                    "{op} branches must have the same number of columns ({} vs {})",
                    l_cols.len(),
                    r_cols.len()
                )));
            }
            let l_untyped = set_expr_untyped_nulls(&bound_left);
            let r_untyped = set_expr_untyped_nulls(&bound_right);
            let mut output_columns = Vec::with_capacity(l_cols.len());
            for i in 0..l_cols.len() {
                let ty = unify_column_types(
                    l_cols[i].data_type,
                    l_untyped[i],
                    r_cols[i].data_type,
                    r_untyped[i],
                    &format!("{op} column {}", i + 1),
                )?;
                output_columns.push(ColumnMeta::new(
                    l_cols[i].name.clone(),
                    ty,
                    l_cols[i].nullable || r_cols[i].nullable,
                ));
            }
            Ok(BoundSetExpr::SetOperation {
                op: set_op,
                all,
                left: Box::new(bound_left),
                right: Box::new(bound_right),
                output_columns,
            })
        }
        ast::SetExpr::Values(values) => {
            if values.rows.is_empty() {
                return Err(Error::SqlPlan("VALUES requires at least one row".into()));
            }
            let empty_scope = Scope::empty();
            let mut bound_rows = Vec::with_capacity(values.rows.len());
            let mut width: Option<usize> = None;
            let mut col_types: Vec<Option<DataType>> = Vec::new();
            let mut col_nullable: Vec<bool> = Vec::new();

            for row in values.rows {
                let exprs = row.content;
                match width {
                    None => {
                        width = Some(exprs.len());
                        col_types = vec![None; exprs.len()];
                        col_nullable = vec![false; exprs.len()];
                    }
                    Some(w) if w != exprs.len() => {
                        return Err(Error::SqlPlan(format!(
                            "VALUES rows must all have the same length ({w} vs {})",
                            exprs.len()
                        )));
                    }
                    _ => {}
                }
                let mut bound_row = Vec::with_capacity(exprs.len());
                for (i, e) in exprs.iter().enumerate() {
                    let b = bind_hir_expr(ctx, e, &empty_scope, outer_scopes, ExprFlags::VALUES)?;
                    let inferred = b.inferred_type();
                    if inferred.is_none() || matches!(b, HirExpr::Literal(Value::Null)) {
                        col_nullable[i] = true;
                    }
                    if let Some(ty) = inferred {
                        col_types[i] = Some(match col_types[i] {
                            None => ty,
                            Some(prev) => unify_column_types(
                                prev,
                                false,
                                ty,
                                false,
                                &format!("VALUES column {}", i + 1),
                            )?,
                        });
                    }
                    bound_row.push(b);
                }
                bound_rows.push(bound_row);
            }
            let output_columns = col_types
                .into_iter()
                .zip(col_nullable)
                .enumerate()
                .map(|(i, (ty, nullable))| {
                    ColumnMeta::new(
                        format!("column{}", i + 1),
                        ty.unwrap_or(DataType::VarChar),
                        nullable,
                    )
                })
                .collect();
            Ok(BoundSetExpr::Values {
                rows: bound_rows,
                output_columns,
            })
        }
        other => Err(Error::SqlPlan(format!("unsupported query body: {other}"))),
    }
}

fn set_expr_untyped_nulls(expr: &BoundSetExpr) -> Vec<bool> {
    match expr {
        BoundSetExpr::Select(s) => s
            .select_exprs
            .iter()
            .take(s.output_columns.len())
            .map(|e| e.inferred_type().is_none())
            .collect(),
        BoundSetExpr::Values {
            rows,
            output_columns,
        } => (0..output_columns.len())
            .map(|i| rows.iter().all(|r| r[i].inferred_type().is_none()))
            .collect(),
        BoundSetExpr::Query(q) => set_expr_untyped_nulls(&q.body),
        BoundSetExpr::SetOperation { left, right, .. } => {
            let l = set_expr_untyped_nulls(left);
            let r = set_expr_untyped_nulls(right);
            l.into_iter().zip(r).map(|(a, b)| a && b).collect()
        }
    }
}

fn unify_column_types(
    a: DataType,
    a_untyped: bool,
    b: DataType,
    b_untyped: bool,
    context: &str,
) -> Result<DataType> {
    if a_untyped {
        return Ok(b);
    }
    if b_untyped {
        return Ok(a);
    }
    if a == b {
        return Ok(a);
    }
    if let Some(promoted) = promote_numeric_type(a, b) {
        return Ok(promoted);
    }
    match (a, b) {
        (DataType::Timestamp, DataType::VarChar) | (DataType::VarChar, DataType::Timestamp) => {
            Ok(DataType::Timestamp)
        }
        _ => Err(Error::SqlPlan(format!(
            "{context} has incompatible types {} and {}",
            a.name(),
            b.name()
        ))),
    }
}

pub(super) fn bind_select(
    ctx: &mut BinderCtx<'_>,
    select: ast::Select,
    order_by_asts: &[ast::OrderByExpr],
    outer_scopes: &[&Scope<'_>],
) -> Result<(BoundSelect, Vec<HirOrderBy>)> {
    let distinct = match select.distinct {
        None => false,
        Some(ast::Distinct::Distinct) => true,
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported DISTINCT form: {other}"
            )));
        }
    };

    // Bind FROM and JOINs
    let bound_from = if select.from.is_empty() {
        None
    } else {
        let mut from_iter = select.from.into_iter();
        let first = from_iter.next().unwrap();
        let base = bind_table_factor_query(ctx, first.relation, 0, outer_scopes)?;
        let mut next_offset = base.width;
        let mut joins: Vec<BoundJoin> = Vec::new();

        for j in first.joins {
            let mut right = bind_table_factor_query(ctx, j.relation, next_offset, outer_scopes)?;
            next_offset += right.width;
            let (kind, on_ast) = match j.join_operator {
                ast::JoinOperator::Inner(c) | ast::JoinOperator::Join(c) => {
                    (JoinKind::Inner, extract_join_on(c)?)
                }
                ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => {
                    (JoinKind::Left, extract_join_on(c)?)
                }
                ast::JoinOperator::CrossJoin(_) => (JoinKind::Cross, None),
                other => {
                    return Err(Error::SqlPlan(format!("unsupported JOIN type: {other:?}")));
                }
            };
            let mut rel_refs: Vec<&BoundRelation> = Vec::with_capacity(joins.len() + 2);
            rel_refs.push(&base);
            for prev in &joins {
                rel_refs.push(&prev.right);
            }
            rel_refs.push(&right);
            let join_scope = Scope {
                relations: rel_refs,
                unqualified_primary_only: false,
            };
            let on = on_ast
                .as_ref()
                .map(|e| bind_hir_expr(ctx, e, &join_scope, outer_scopes, ExprFlags::FILTER))
                .transpose()?;
            if kind == JoinKind::Left {
                for column in &mut right.columns {
                    column.nullable = true;
                }
            }
            joins.push(BoundJoin { kind, right, on });
        }

        // Comma-separated FROM tables become CROSS JOINs
        for extra in from_iter {
            if !extra.joins.is_empty() {
                return Err(Error::SqlPlan(
                    "mixing comma-joins with explicit JOINs is not supported".into(),
                ));
            }
            let right = bind_table_factor_query(ctx, extra.relation, next_offset, outer_scopes)?;
            next_offset += right.width;
            joins.push(BoundJoin {
                kind: JoinKind::Cross,
                right,
                on: None,
            });
        }

        Some(BoundFrom { base, joins })
    };

    let scope = match &bound_from {
        Some(f) => Scope {
            relations: f.relations().collect(),
            unqualified_primary_only: false,
        },
        None => Scope::empty(),
    };

    // Bind WHERE
    let filter = select
        .selection
        .as_ref()
        .map(|e| bind_hir_expr(ctx, e, &scope, outer_scopes, ExprFlags::FILTER))
        .transpose()?;

    // Bind GROUP BY
    let group_by_asts = match select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) => exprs,
        ast::GroupByExpr::All(_) => {
            return Err(Error::SqlPlan("GROUP BY ALL is not supported".into()));
        }
    };
    let mut group_by = Vec::with_capacity(group_by_asts.len());
    for g in &group_by_asts {
        group_by.push(bind_hir_expr(
            ctx,
            g,
            &scope,
            outer_scopes,
            ExprFlags::SCALAR_ONLY,
        )?);
    }

    // Validate AST expression depth/complexity budgets upfront before any inspection
    // (`expr_contains_aggregate`, `default_expr_name`) touches projection / HAVING / ORDER BY.
    for item in &select.projection {
        if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } =
            item
        {
            check_ast_expr_budget(e)?;
        }
    }
    if let Some(ref h) = select.having {
        check_ast_expr_budget(h)?;
    }
    for order in order_by_asts {
        check_ast_expr_budget(&order.expr)?;
    }

    // Detect if this is an aggregate/grouped query (excluding windowed aggregates like `SUM(x) OVER (...)`).
    let has_aggregates = select.having.is_some()
        || order_by_asts
            .iter()
            .any(|order| expr_contains_aggregate(&order.expr))
        || select.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                expr_contains_aggregate(e)
            }
            _ => false,
        });

    let is_grouped = has_aggregates || !group_by.is_empty();
    let mut aggregates: Vec<HirAggregate> = Vec::new();
    let mut select_exprs: Vec<HirExpr> = Vec::new();
    let mut output_columns: Vec<ColumnMeta> = Vec::new();

    for item in select.projection {
        match item {
            ast::SelectItem::Wildcard(_) => {
                if is_grouped {
                    return Err(Error::SqlPlan(
                        "SELECT * cannot be used with GROUP BY or aggregates".into(),
                    ));
                }
                let Some(ref from) = bound_from else {
                    return Err(Error::SqlPlan("SELECT * requires a FROM clause".into()));
                };
                for rel in from.relations() {
                    for (local_idx, c) in rel.columns.iter().enumerate() {
                        if c.is_system {
                            continue;
                        }
                        output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                        select_exprs.push(HirExpr::ColumnRef {
                            depth: 0,
                            index: rel.offset + local_idx,
                            name: c.name.clone(),
                            data_type: c.data_type,
                        });
                    }
                }
            }
            ast::SelectItem::QualifiedWildcard(kind, _) => {
                if is_grouped {
                    return Err(Error::SqlPlan(
                        "SELECT table.* cannot be used with GROUP BY or aggregates".into(),
                    ));
                }
                let qual = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(obj) => {
                        normalize_object_name(&obj)?
                    }
                    other => {
                        return Err(Error::SqlPlan(format!(
                            "unsupported qualified wildcard: {other}"
                        )));
                    }
                };
                let mut matched_rel = None;
                for r in &scope.relations {
                    if r.matches_qualifier(&qual) {
                        if matched_rel.is_some() {
                            return Err(Error::SqlPlan(format!(
                                "ambiguous table qualifier '{qual}' in {qual}.*"
                            )));
                        }
                        matched_rel = Some(*r);
                    }
                }
                let rel = matched_rel.ok_or_else(|| {
                    Error::SqlPlan(format!("unknown table qualifier '{qual}' in {qual}.*"))
                })?;
                for (local_idx, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    select_exprs.push(HirExpr::ColumnRef {
                        depth: 0,
                        index: rel.offset + local_idx,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                let alias = default_expr_name(&e);
                bind_select_expr_item(
                    ctx,
                    &e,
                    alias,
                    &scope,
                    outer_scopes,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_exprs,
                    &mut output_columns,
                )?;
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                bind_select_expr_item(
                    ctx,
                    &expr,
                    normalize_ident(&alias),
                    &scope,
                    outer_scopes,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_exprs,
                    &mut output_columns,
                )?;
            }
            ast::SelectItem::ExprWithAliases { .. } => {
                return Err(Error::SqlPlan(
                    "multiple aliases per SELECT expression are not supported".into(),
                ));
            }
        }
    }

    // Bind HAVING against `[group_by..., aggregates...]` (no windows allowed in HAVING).
    let having = if let Some(ref h) = select.having {
        Some(bind_post_agg_expr(
            ctx,
            h,
            &scope,
            outer_scopes,
            &group_by,
            &mut aggregates,
            false,
        )?)
    } else {
        None
    };

    // Bind ORDER BY: every item resolves to a slot in `select_exprs` (appending hidden sort
    // keys to `select_exprs` when not DISTINCT and not already projected).
    let mut order_by = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        let asc = !matches!(oe.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);

        let output_pos = match try_order_by_ordinal(&oe.expr, output_columns.len())? {
            Some(pos) => Some(pos),
            None => try_order_by_alias(&oe.expr, &output_columns),
        };

        let bound_ob = if let Some(pos) = output_pos {
            HirExpr::ColumnRef {
                depth: 0,
                index: pos,
                name: output_columns[pos].name.clone(),
                data_type: output_columns[pos].data_type,
            }
        } else {
            let expr = if is_grouped {
                bind_post_agg_expr(
                    ctx,
                    &oe.expr,
                    &scope,
                    outer_scopes,
                    &group_by,
                    &mut aggregates,
                    true,
                )?
            } else {
                bind_hir_expr(ctx, &oe.expr, &scope, outer_scopes, ExprFlags::SELECT)?
            };
            let existing = select_exprs.iter().position(|selected| selected == &expr);
            if let Some(pos) = existing.filter(|&p| p < output_columns.len()) {
                HirExpr::ColumnRef {
                    depth: 0,
                    index: pos,
                    name: output_columns[pos].name.clone(),
                    data_type: output_columns[pos].data_type,
                }
            } else if distinct {
                return Err(Error::SqlPlan(format!(
                    "ORDER BY expression '{}' must appear in SELECT DISTINCT list",
                    oe.expr
                )));
            } else {
                let data_type = expr.inferred_type().unwrap_or(DataType::VarChar);
                let index = existing.unwrap_or(select_exprs.len());
                if existing.is_none() {
                    select_exprs.push(expr);
                }
                HirExpr::ColumnRef {
                    depth: 0,
                    index,
                    name: oe.expr.to_string(),
                    data_type,
                }
            }
        };

        order_by.push(HirOrderBy {
            expr: bound_ob,
            asc,
            nulls_first,
        });
    }

    Ok((
        BoundSelect {
            from: bound_from,
            filter,
            distinct,
            group_by,
            aggregates,
            has_aggregates,
            having,
            select_exprs,
            output_columns,
        },
        order_by,
    ))
}

#[allow(clippy::too_many_arguments)]
fn bind_select_expr_item(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    alias: String,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    is_grouped: bool,
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    select_exprs: &mut Vec<HirExpr>,
    output_columns: &mut Vec<ColumnMeta>,
) -> Result<()> {
    if is_grouped {
        let post_expr =
            bind_post_agg_expr(ctx, expr, scope, outer_scopes, group_by, aggregates, true)?;
        let ty = post_expr.inferred_type().unwrap_or(DataType::VarChar);
        let nullable = match &post_expr {
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } if *index < group_by.len() => scope.hir_expr_is_nullable(&group_by[*index]),
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } => {
                let agg_idx = *index - group_by.len();
                !matches!(
                    aggregates[agg_idx].kind,
                    AggKind::CountStar | AggKind::Count
                )
            }
            HirExpr::Window(w) => w.nullable,
            HirExpr::Literal(v) => matches!(v, Value::Null),
            _ => true,
        };
        output_columns.push(ColumnMeta::new(&alias, ty, nullable));
        select_exprs.push(post_expr);
    } else {
        let bound = bind_hir_expr(ctx, expr, scope, outer_scopes, ExprFlags::SELECT)?;
        let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
        let nullable = scope.hir_expr_is_nullable(&bound);
        output_columns.push(ColumnMeta::new(&alias, ty, nullable));
        select_exprs.push(bound);
    }
    Ok(())
}

fn extract_join_on(constraint: ast::JoinConstraint) -> Result<Option<AstExpr>> {
    match constraint {
        ast::JoinConstraint::On(e) => Ok(Some(e)),
        ast::JoinConstraint::None => Ok(None),
        other => Err(Error::SqlPlan(format!(
            "unsupported JOIN constraint (use ON ...): {other:?}"
        ))),
    }
}

fn try_order_by_ordinal(expr: &AstExpr, n_cols: usize) -> Result<Option<usize>> {
    match expr {
        AstExpr::Value(vs) => {
            if let AstValue::Number(s, _) = &vs.value {
                if let Ok(n) = s.parse::<usize>() {
                    if n >= 1 && n <= n_cols {
                        return Ok(Some(n - 1));
                    }
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {s} is not in select list (1..={n_cols})"
                    )));
                }
                if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {s} is not in select list (1..={n_cols})"
                    )));
                }
                return Err(Error::SqlPlan(format!(
                    "non-integer constant '{s}' in ORDER BY"
                )));
            }
            Ok(None)
        }
        AstExpr::UnaryOp {
            op: op @ (ast::UnaryOperator::Minus | ast::UnaryOperator::Plus),
            expr: inner,
        } => {
            if let AstExpr::Value(vs) = inner.as_ref()
                && let AstValue::Number(s, _) = &vs.value
            {
                let sign = if matches!(op, ast::UnaryOperator::Minus) {
                    "-"
                } else {
                    "+"
                };
                if matches!(op, ast::UnaryOperator::Plus)
                    && let Ok(n) = s.parse::<usize>()
                    && n >= 1
                    && n <= n_cols
                {
                    return Ok(Some(n - 1));
                }
                if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {sign}{s} is not in select list (1..={n_cols})"
                    )));
                }
                return Err(Error::SqlPlan(format!(
                    "non-integer constant '{sign}{s}' in ORDER BY"
                )));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn try_order_by_alias(expr: &AstExpr, output_columns: &[ColumnMeta]) -> Option<usize> {
    if let AstExpr::Identifier(ident) = expr {
        let name = normalize_ident(ident);
        return output_columns.iter().position(|c| c.name == name);
    }
    None
}

fn push_ast_expr_children<'a>(expr: &'a AstExpr, stack: &mut Vec<&'a AstExpr>) {
    match expr {
        AstExpr::Nested(e)
        | AstExpr::UnaryOp { expr: e, .. }
        | AstExpr::IsNull(e)
        | AstExpr::IsNotNull(e)
        | AstExpr::Cast { expr: e, .. } => stack.push(e),
        AstExpr::BinaryOp { left, right, .. }
        | AstExpr::IsDistinctFrom(left, right)
        | AstExpr::IsNotDistinctFrom(left, right) => {
            stack.push(right);
            stack.push(left);
        }
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(e) = else_result {
                stack.push(e);
            }
            for cw in conditions {
                stack.push(&cw.result);
                stack.push(&cw.condition);
            }
            if let Some(o) = operand {
                stack.push(o);
            }
        }
        AstExpr::Between {
            expr, low, high, ..
        } => {
            stack.push(high);
            stack.push(low);
            stack.push(expr);
        }
        AstExpr::In { expr, target, .. } => {
            if let ast::InTarget::List(list) = target {
                for item in list {
                    stack.push(item);
                }
            }
            stack.push(expr);
        }
        AstExpr::Like { expr, pattern, .. } | AstExpr::ILike { expr, pattern, .. } => {
            stack.push(pattern);
            stack.push(expr);
        }
        AstExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            if let Some(f) = substring_for {
                stack.push(f);
            }
            if let Some(f) = substring_from {
                stack.push(f);
            }
            stack.push(expr);
        }
        AstExpr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            if let Some(chars) = trim_characters {
                for c in chars {
                    stack.push(c);
                }
            }
            if let Some(w) = trim_what {
                stack.push(w);
            }
            stack.push(expr);
        }
        _ => {}
    }
}

pub(super) fn expr_contains_aggregate(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Function(f) => {
                if f.over.is_none() {
                    let name = normalize_object_name(&f.name).unwrap_or_default();
                    if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
                        return true;
                    }
                }
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
                if let Some(ast::WindowType::WindowSpec(spec)) = &f.over {
                    for p in &spec.partition_by {
                        stack.push(p);
                    }
                    for o in &spec.order_by {
                        stack.push(&o.expr);
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

pub(super) fn expr_contains_window(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Function(f) => {
                if f.over.is_some() {
                    return true;
                }
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

pub(super) fn expr_contains_subquery(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Subquery(_) | AstExpr::Exists { .. } => return true,
            AstExpr::In { expr, target, .. } => {
                match target {
                    ast::InTarget::Subquery(_) => return true,
                    ast::InTarget::List(list) => {
                        for item in list {
                            stack.push(item);
                        }
                    }
                    _ => {}
                }
                stack.push(expr);
            }
            AstExpr::Function(f) => {
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}
