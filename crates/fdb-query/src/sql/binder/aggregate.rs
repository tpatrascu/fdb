use super::*;

fn push_or_find_agg(aggregates: &mut Vec<HirAggregate>, agg: HirAggregate) -> usize {
    if let Some(pos) = aggregates.iter().position(|existing| existing == &agg) {
        pos
    } else {
        let pos = aggregates.len();
        aggregates.push(agg);
        pos
    }
}

/// Rewrite depth-1 references inside a subquery bound inside `HAVING` or grouped `SELECT`
/// from `FROM` scope indices into post-agg `[group_by...]` slot indices.
fn remap_post_agg_subquery_depth1(
    q: &mut BoundQuery,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    for cte in &mut q.ctes {
        match cte {
            BoundCte::NonRecursive { query, .. } => {
                remap_post_agg_subquery_depth1(query, group_by, target_depth)?;
            }
            BoundCte::RecursiveGroup(group) => {
                for m in &mut group.members {
                    for a in &mut m.anchors {
                        remap_post_agg_set_expr(a, group_by, target_depth)?;
                    }
                    for s in &mut m.steps {
                        remap_post_agg_set_expr(s, group_by, target_depth)?;
                    }
                }
            }
        }
    }
    remap_post_agg_set_expr(&mut q.body, group_by, target_depth)?;
    for ob in &mut q.order_by {
        remap_post_agg_hir_expr(&mut ob.expr, group_by, target_depth)?;
    }
    Ok(())
}

fn remap_post_agg_set_expr(
    se: &mut BoundSetExpr,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    match se {
        BoundSetExpr::Select(s) => {
            if let Some(ref mut from) = s.from {
                match &mut from.base.source {
                    BoundSource::Derived(sub) => {
                        remap_post_agg_subquery_depth1(sub, group_by, target_depth)?;
                    }
                    BoundSource::TableFunc { args, .. } => {
                        for arg in args {
                            remap_post_agg_hir_expr(arg, group_by, target_depth)?;
                        }
                    }
                    _ => {}
                }
                for j in &mut from.joins {
                    let rhs_depth = if j.is_lateral {
                        target_depth + 1
                    } else {
                        target_depth
                    };
                    match &mut j.right.source {
                        BoundSource::Derived(sub) => {
                            remap_post_agg_subquery_depth1(sub, group_by, rhs_depth)?;
                        }
                        BoundSource::TableFunc { args, .. } => {
                            for arg in args {
                                remap_post_agg_hir_expr(arg, group_by, rhs_depth)?;
                            }
                        }
                        _ => {}
                    }
                    if let Some(ref mut on) = j.on {
                        remap_post_agg_hir_expr(on, group_by, target_depth)?;
                    }
                }
            }
            if let Some(ref mut f) = s.filter {
                remap_post_agg_hir_expr(f, group_by, target_depth)?;
            }
            for g in &mut s.group_by {
                remap_post_agg_hir_expr(g, group_by, target_depth)?;
            }
            for a in &mut s.aggregates {
                for arg in &mut a.args {
                    remap_post_agg_hir_expr(arg, group_by, target_depth)?;
                }
                for ob in &mut a.order_by {
                    remap_post_agg_hir_expr(&mut ob.expr, group_by, target_depth)?;
                }
                if let Some(ref mut flt) = a.filter {
                    remap_post_agg_hir_expr(flt, group_by, target_depth)?;
                }
            }
            if let Some(ref mut h) = s.having {
                remap_post_agg_hir_expr(h, group_by, target_depth)?;
            }
            for e in &mut s.select_exprs {
                remap_post_agg_hir_expr(e, group_by, target_depth)?;
            }
            Ok(())
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            remap_post_agg_set_expr(left, group_by, target_depth)?;
            remap_post_agg_set_expr(right, group_by, target_depth)
        }
        BoundSetExpr::Values { rows, .. } => {
            for r in rows {
                for e in r {
                    remap_post_agg_hir_expr(e, group_by, target_depth)?;
                }
            }
            Ok(())
        }
        BoundSetExpr::Query(q) => remap_post_agg_subquery_depth1(q, group_by, target_depth),
    }
}

/// Returns `true` if `inner` (evaluated inside a subquery nested `target_depth` levels
/// beneath a grouped query) is structurally identical to `outer_group` (a `GROUP BY`
/// expression of that grouped query).
///
/// Depth mapping:
/// - `inner` depth `< target_depth`: inner-only column, never matches `outer_group`.
/// - `inner` depth `== target_depth`: maps to `outer_group` depth `0` (grouped query's `FROM`).
/// - `inner` depth `> target_depth`: maps to `outer_group` depth `d - target_depth`.
fn hir_expr_eq_at_depth(inner: &HirExpr, outer_group: &HirExpr, target_depth: usize) -> bool {
    match (inner, outer_group) {
        (
            HirExpr::ColumnRef {
                depth: id,
                index: ii,
                data_type: it,
                ..
            },
            HirExpr::ColumnRef {
                depth: od,
                index: oi,
                data_type: ot,
                ..
            },
        ) => id.checked_sub(target_depth) == Some(*od) && ii == oi && it == ot,
        (HirExpr::Param { index: a, .. }, HirExpr::Param { index: b, .. }) => a == b,
        (HirExpr::Literal(a), HirExpr::Literal(b)) => is_same_literal(a, b),
        (HirExpr::Duration(a), HirExpr::Duration(b)) => a == b,
        (HirExpr::Unary { op: op1, expr: e1 }, HirExpr::Unary { op: op2, expr: e2 }) => {
            op1 == op2 && hir_expr_eq_at_depth(e1, e2, target_depth)
        }
        (
            HirExpr::Binary {
                left: l1,
                op: op1,
                right: r1,
            },
            HirExpr::Binary {
                left: l2,
                op: op2,
                right: r2,
            },
        ) => {
            op1 == op2
                && hir_expr_eq_at_depth(l1, l2, target_depth)
                && hir_expr_eq_at_depth(r1, r2, target_depth)
        }
        (HirExpr::IsNull(a), HirExpr::IsNull(b))
        | (HirExpr::IsNotNull(a), HirExpr::IsNotNull(b)) => {
            hir_expr_eq_at_depth(a, b, target_depth)
        }
        (
            HirExpr::Between {
                expr: e1,
                low: l1,
                high: h1,
                negated: n1,
            },
            HirExpr::Between {
                expr: e2,
                low: l2,
                high: h2,
                negated: n2,
            },
        ) => {
            n1 == n2
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && hir_expr_eq_at_depth(l1, l2, target_depth)
                && hir_expr_eq_at_depth(h1, h2, target_depth)
        }
        (
            HirExpr::InList {
                expr: e1,
                list: ls1,
                negated: n1,
            },
            HirExpr::InList {
                expr: e2,
                list: ls2,
                negated: n2,
            },
        ) => {
            n1 == n2
                && ls1.len() == ls2.len()
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && ls1
                    .iter()
                    .zip(ls2.iter())
                    .all(|(a, b)| hir_expr_eq_at_depth(a, b, target_depth))
        }
        (
            HirExpr::Like {
                expr: e1,
                pattern: p1,
                negated: n1,
                case_insensitive: ci1,
            },
            HirExpr::Like {
                expr: e2,
                pattern: p2,
                negated: n2,
                case_insensitive: ci2,
            },
        ) => {
            n1 == n2
                && ci1 == ci2
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && hir_expr_eq_at_depth(p1, p2, target_depth)
        }
        (
            HirExpr::Case {
                operand: o1,
                when_then: wt1,
                else_expr: el1,
            },
            HirExpr::Case {
                operand: o2,
                when_then: wt2,
                else_expr: el2,
            },
        ) => {
            let op_eq = match (o1, o2) {
                (Some(a), Some(b)) => hir_expr_eq_at_depth(a, b, target_depth),
                (None, None) => true,
                _ => false,
            };
            let el_eq = match (el1, el2) {
                (Some(a), Some(b)) => hir_expr_eq_at_depth(a, b, target_depth),
                (None, None) => true,
                _ => false,
            };
            op_eq
                && el_eq
                && wt1.len() == wt2.len()
                && wt1.iter().zip(wt2.iter()).all(|((w1, t1), (w2, t2))| {
                    hir_expr_eq_at_depth(w1, w2, target_depth)
                        && hir_expr_eq_at_depth(t1, t2, target_depth)
                })
        }
        (
            HirExpr::Cast {
                expr: e1,
                target: t1,
            },
            HirExpr::Cast {
                expr: e2,
                target: t2,
            },
        ) => t1 == t2 && hir_expr_eq_at_depth(e1, e2, target_depth),
        (HirExpr::Udf { func: f1, args: a1 }, HirExpr::Udf { func: f2, args: a2 }) => {
            f1 == f2
                && a1.len() == a2.len()
                && a1
                    .iter()
                    .zip(a2)
                    .all(|(x, y)| hir_expr_eq_at_depth(x, y, target_depth))
        }
        (
            HirExpr::ScalarFunc { func: f1, args: a1 },
            HirExpr::ScalarFunc { func: f2, args: a2 },
        ) => {
            f1 == f2
                && a1.len() == a2.len()
                && a1
                    .iter()
                    .zip(a2.iter())
                    .all(|(x, y)| hir_expr_eq_at_depth(x, y, target_depth))
        }
        _ => false,
    }
}

fn remap_post_agg_hir_expr(
    expr: &mut HirExpr,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    crate::stack::try_guarded(|| remap_post_agg_hir_node(expr, group_by, target_depth))
}

fn remap_post_agg_hir_node(
    expr: &mut HirExpr,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    if expr.references_outer_depth(target_depth)
        && let Some(gpos) = group_by
            .iter()
            .position(|g| hir_expr_eq_at_depth(expr, g, target_depth))
    {
        let name = match expr {
            HirExpr::ColumnRef { name, .. } => name.clone(),
            _ => format!("__grp_{gpos}"),
        };
        let data_type = expr.inferred_type().unwrap_or(DataType::VarChar);
        *expr = HirExpr::ColumnRef {
            depth: target_depth,
            index: gpos,
            name,
            data_type,
        };
        return Ok(());
    }
    match expr {
        HirExpr::ColumnRef { depth, name, .. } if *depth == target_depth => Err(Error::SqlPlan(
            format!("correlated column '{name}' in subquery must appear in GROUP BY"),
        )),
        HirExpr::ColumnRef { .. }
        | HirExpr::Param { .. }
        | HirExpr::Literal(_)
        | HirExpr::Duration(_) => Ok(()),
        HirExpr::Unary { expr: e, .. }
        | HirExpr::IsNull(e)
        | HirExpr::IsNotNull(e)
        | HirExpr::Cast { expr: e, .. } => remap_post_agg_hir_expr(e, group_by, target_depth),
        HirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let target_op = *op;
            let mut stack: Vec<&mut HirExpr> = vec![right.as_mut(), left.as_mut()];
            while let Some(cur) = stack.pop() {
                let unwind = matches!(cur, HirExpr::Binary { op: cop, .. } if *cop == target_op)
                    && !(cur.references_outer_depth(target_depth)
                        && group_by
                            .iter()
                            .any(|g| hir_expr_eq_at_depth(cur, g, target_depth)));
                if unwind {
                    if let HirExpr::Binary {
                        left: l, right: r, ..
                    } = cur
                    {
                        stack.push(r.as_mut());
                        stack.push(l.as_mut());
                    }
                } else {
                    remap_post_agg_hir_expr(cur, group_by, target_depth)?;
                }
            }
            Ok(())
        }
        HirExpr::Binary { left, right, .. } => {
            remap_post_agg_hir_expr(left, group_by, target_depth)?;
            remap_post_agg_hir_expr(right, group_by, target_depth)
        }
        HirExpr::Between {
            expr: e, low, high, ..
        } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            remap_post_agg_hir_expr(low, group_by, target_depth)?;
            remap_post_agg_hir_expr(high, group_by, target_depth)
        }
        HirExpr::InList { expr: e, list, .. } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            for item in list {
                remap_post_agg_hir_expr(item, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::Like {
            expr: e, pattern, ..
        } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            remap_post_agg_hir_expr(pattern, group_by, target_depth)
        }
        HirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(op) = operand {
                remap_post_agg_hir_expr(op, group_by, target_depth)?;
            }
            for (w, t) in when_then {
                remap_post_agg_hir_expr(w, group_by, target_depth)?;
                remap_post_agg_hir_expr(t, group_by, target_depth)?;
            }
            if let Some(el) = else_expr {
                remap_post_agg_hir_expr(el, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
            for a in args {
                remap_post_agg_hir_expr(a, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
            remap_post_agg_subquery_depth1(q, group_by, target_depth + 1)
        }
        HirExpr::InSubquery {
            exprs, subquery, ..
        } => {
            for e in exprs {
                remap_post_agg_hir_expr(e, group_by, target_depth)?;
            }
            remap_post_agg_subquery_depth1(subquery, group_by, target_depth + 1)
        }
        HirExpr::Window(w) => {
            for a in &mut w.args {
                remap_post_agg_hir_expr(a, group_by, target_depth)?;
            }
            for p in &mut w.partition_by {
                remap_post_agg_hir_expr(p, group_by, target_depth)?;
            }
            for o in &mut w.order_by {
                remap_post_agg_hir_expr(&mut o.expr, group_by, target_depth)?;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn bind_post_agg_expr(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    allow_windows: bool,
) -> Result<HirExpr> {
    check_ast_expr_budget(expr)?;
    bind_post_agg_expr_inner(
        ctx,
        expr,
        scope,
        outer_scopes,
        group_by,
        aggregates,
        allow_windows,
    )
}

#[allow(clippy::too_many_arguments)]
fn bind_post_agg_expr_inner(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    allow_windows: bool,
) -> Result<HirExpr> {
    ctx.enter_expr()?;
    let bound = crate::stack::try_guarded(|| {
        bind_post_agg_expr_node(
            ctx,
            expr,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        )
    });
    ctx.leave_expr();
    bound
}

#[allow(clippy::too_many_arguments)]
fn bind_post_agg_expr_node(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    allow_windows: bool,
) -> Result<HirExpr> {
    // Window function over post-aggregate expressions (e.g., `RANK() OVER (ORDER BY SUM(x) DESC)`).
    if let AstExpr::Function(f) = expr
        && f.over.is_some()
    {
        if !allow_windows {
            return Err(Error::SqlPlan(
                "window functions are not allowed in HAVING or nested inside another window function"
                    .into(),
            ));
        }
        return bind_window_call(ctx, f, &mut |ctx, e| {
            bind_post_agg_expr(ctx, e, scope, outer_scopes, group_by, aggregates, false)
        });
    }
    if let Some(rewritten) = desugar_row_expr(expr)? {
        return bind_post_agg_expr_inner(
            ctx,
            &rewritten,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        );
    }

    if let Some(agg) = try_bind_aggregate(ctx, expr, scope, outer_scopes)? {
        let ty = agg.output_type;
        let idx = push_or_find_agg(aggregates, agg);
        return Ok(HirExpr::ColumnRef {
            depth: 0,
            index: group_by.len() + idx,
            name: format!("__agg_{idx}"),
            data_type: ty,
        });
    }

    // Check if this whole subexpression matches a GROUP BY expression or has no local column refs
    // (constants, parameters, or correlated outer column refs).
    if !expr_contains_aggregate(expr)
        && !expr_contains_window(expr)
        && !expr_contains_subquery(expr)
        && let Ok(bound) = {
            let mut opt_ctx = Some(&mut *ctx);
            bind_hir_expr_inner(
                &mut opt_ctx,
                expr,
                scope,
                outer_scopes,
                ExprFlags::SCALAR_ONLY,
            )
        }
    {
        if let Some(gpos) = group_by.iter().position(|g| g == &bound) {
            let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
            return Ok(HirExpr::ColumnRef {
                depth: 0,
                index: gpos,
                name: format!("__grp_{gpos}"),
                data_type: ty,
            });
        }
        if !bound.has_local_col_refs() {
            return Ok(bound);
        }
    }

    if let Some(q) = quantified_subquery(expr)? {
        let mut exprs = Vec::with_capacity(q.lhs.len());
        for e in &q.lhs {
            exprs.push(bind_post_agg_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?);
        }
        let mut child_outers = outer_scopes.to_vec();
        child_outers.push(scope);
        let mut bound_sub = bind_query_ctx(ctx, q.subquery, &child_outers)?;
        check_quantified_width(expr, exprs.len(), bound_sub.output_columns.len())?;
        remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
        return Ok(HirExpr::InSubquery {
            exprs,
            op: q.op,
            subquery: Box::new(bound_sub),
            negated: q.negated,
        });
    }

    // Recurse structurally on compound expressions over group keys & aggregates.
    match expr {
        AstExpr::Tuple(_) => Err(unsupported_row()),
        AstExpr::Interval(iv) => Ok(HirExpr::Duration(parse_interval_micros(iv)?)),
        AstExpr::Nested(inner) => bind_post_agg_expr_inner(
            ctx,
            inner,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        ),
        AstExpr::UnaryOp { op, expr: inner } => {
            let bound = bind_post_agg_expr_inner(
                ctx,
                inner,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            bind_unary_hir(op, bound)
        }
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let mapped = map_binary_op(op)?;
            let chain = collect_ast_chain(left, right, op);
            let mut bound_items = Vec::with_capacity(chain.len());
            for item in chain {
                bound_items.push(bind_post_agg_expr_inner(
                    ctx,
                    item,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?);
            }
            Ok(fold_balanced_hir(bound_items, mapped))
        }
        AstExpr::BinaryOp { left, op, right } => {
            let l = bind_post_agg_expr_inner(
                ctx,
                left,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            let r = bind_post_agg_expr_inner(
                ctx,
                right,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            bind_binary_hir(l, op, r)
        }
        AstExpr::IsNull(e) => Ok(HirExpr::IsNull(Box::new(bind_post_agg_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        )?))),
        AstExpr::IsNotNull(e) => Ok(HirExpr::IsNotNull(Box::new(bind_post_agg_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        )?))),
        AstExpr::IsDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_post_agg_expr_inner(
                ctx,
                l,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            op: BinaryOp::IsDistinctFrom,
            right: Box::new(bind_post_agg_expr_inner(
                ctx,
                r,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::IsNotDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_post_agg_expr_inner(
                ctx,
                l,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            op: BinaryOp::IsNotDistinctFrom,
            right: Box::new(bind_post_agg_expr_inner(
                ctx,
                r,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::Between {
            expr: e,
            negated,
            low,
            high,
        } => Ok(HirExpr::Between {
            expr: Box::new(bind_post_agg_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            low: Box::new(bind_post_agg_expr_inner(
                ctx,
                low,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            high: Box::new(bind_post_agg_expr_inner(
                ctx,
                high,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            negated: *negated,
        }),
        AstExpr::In {
            expr: e,
            target,
            negated,
            ..
        } => {
            let lhs = bind_post_agg_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            match target {
                ast::InTarget::List(list) => {
                    let mut out = Vec::with_capacity(list.len());
                    for item in list {
                        out.push(bind_post_agg_expr_inner(
                            ctx,
                            item,
                            scope,
                            outer_scopes,
                            group_by,
                            aggregates,
                            allow_windows,
                        )?);
                    }
                    Ok(HirExpr::InList {
                        expr: Box::new(lhs),
                        list: out,
                        negated: *negated,
                    })
                }
                other => Err(Error::SqlPlan(format!("unsupported IN target: {other}"))),
            }
        }
        AstExpr::Exists { subquery, negated } => {
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let mut bound_sub = bind_query_ctx(ctx, subquery, &child_outers)?;
            remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
            Ok(HirExpr::Exists {
                subquery: Box::new(bound_sub),
                negated: *negated,
            })
        }
        AstExpr::Subquery(sub) => {
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let mut bound_sub = bind_query_ctx(ctx, sub, &child_outers)?;
            if bound_sub.output_columns.len() != 1 {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery must return exactly 1 column, got {}",
                    bound_sub.output_columns.len()
                )));
            }
            remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
            Ok(HirExpr::ScalarSubquery(Box::new(bound_sub)))
        }
        AstExpr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let target = sql_data_type_to_fdb(data_type)?;
            if target.is_list() {
                let mut cur = inner.as_ref();
                while let AstExpr::Nested(n) = cur {
                    cur = n.as_ref();
                }
                if let AstExpr::Array(arr) = cur {
                    let mut elems = Vec::with_capacity(arr.elem.len());
                    for e in &arr.elem {
                        elems.push(bind_post_agg_expr_inner(
                            ctx,
                            e,
                            scope,
                            outer_scopes,
                            group_by,
                            aggregates,
                            allow_windows,
                        )?);
                    }
                    return finalize_array_literal_hir(elems, Some(target));
                }
            }
            Ok(HirExpr::Cast {
                expr: Box::new(bind_post_agg_expr_inner(
                    ctx,
                    inner,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?),
                target,
            })
        }
        AstExpr::Array(arr) => {
            let mut elems = Vec::with_capacity(arr.elem.len());
            for e in &arr.elem {
                elems.push(bind_post_agg_expr_inner(
                    ctx,
                    e,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?);
            }
            finalize_array_literal_hir(elems, None)
        }
        AstExpr::CompoundFieldAccess { root, access_chain } => {
            let (mut cur, rest) = if let (
                AstExpr::Identifier(qual_ident),
                Some(ast::AccessExpr::Dot(AstExpr::Identifier(col_ident))),
            ) = (root.as_ref(), access_chain.first())
            {
                let qual_expr =
                    AstExpr::CompoundIdentifier(vec![qual_ident.clone(), col_ident.clone()]);
                (
                    bind_post_agg_expr_inner(
                        ctx,
                        &qual_expr,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                    &access_chain[1..],
                )
            } else {
                (
                    bind_post_agg_expr_inner(
                        ctx,
                        root,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                    access_chain.as_slice(),
                )
            };
            for acc in rest {
                cur = apply_access_expr_hir(cur, acc, |e| {
                    bind_post_agg_expr_inner(
                        ctx,
                        e,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )
                })?;
            }
            Ok(cur)
        }
        AstExpr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => {
            let op = map_quantified_compare_op(compare_op)?;
            let l = bind_post_agg_expr_inner(
                ctx,
                left,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            let r = bind_post_agg_expr_inner(
                ctx,
                right,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            validate_quantified_array_rhs(&r)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAny(op),
                args: vec![l, r],
            })
        }
        AstExpr::AllOp {
            left,
            compare_op,
            right,
        } => {
            let op = map_quantified_compare_op(compare_op)?;
            let l = bind_post_agg_expr_inner(
                ctx,
                left,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            let r = bind_post_agg_expr_inner(
                ctx,
                right,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            validate_quantified_array_rhs(&r)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAll(op),
                args: vec![l, r],
            })
        }
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = operand
                .as_ref()
                .map(|o| {
                    bind_post_agg_expr_inner(
                        ctx,
                        o,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )
                    .map(Box::new)
                })
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_post_agg_expr_inner(
                        ctx,
                        &cw.condition,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                    bind_post_agg_expr_inner(
                        ctx,
                        &cw.result,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                ));
            }
            let mut el = else_result
                .as_ref()
                .map(|e| {
                    bind_post_agg_expr_inner(
                        ctx,
                        e,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )
                    .map(Box::new)
                })
                .transpose()?;
            unify_numeric_arms((wt.iter_mut().map(|(_, result)| result)).chain(el.as_deref_mut()));
            Ok(HirExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Floor { expr: inner, field } => {
            validate_ceil_floor_field(field, "FLOOR", expr)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Floor,
                args: vec![bind_post_agg_expr_inner(
                    ctx,
                    inner,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?],
            })
        }
        AstExpr::Ceil { expr: inner, field } => {
            validate_ceil_floor_field(field, "CEIL", expr)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Ceil,
                args: vec![bind_post_agg_expr_inner(
                    ctx,
                    inner,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?],
            })
        }
        AstExpr::Function(f) => {
            if let ast::FunctionArguments::Subquery(sub) = &f.args {
                let fname = normalize_object_name(&f.name)?;
                if fname == "array" {
                    let mut child_outers = outer_scopes.to_vec();
                    child_outers.push(scope);
                    let mut bound_sub = bind_query_ctx(ctx, sub, &child_outers)?;
                    remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
                    return wrap_array_subquery_hir(bound_sub);
                }
            }
            if row_fields(expr).is_some() {
                return Err(unsupported_row());
            }
            let raw_args = extract_function_args(&f.args)?;
            let func = resolve_scalar_func(Some(ctx), f, raw_args.len())?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_post_agg_expr_inner(
                    ctx,
                    &a,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?);
            }
            func.bind(args)
        }
        other => Err(Error::SqlPlan(format!(
            "column or expression '{other}' must appear in GROUP BY or be used in an aggregate function"
        ))),
    }
}

pub(super) fn is_aggregate_func_name(name: &str) -> bool {
    matches!(
        name,
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "arg_min"
            | "min_by"
            | "arg_max"
            | "max_by"
            | "array_agg"
            | "string_agg"
            | "bool_and"
            | "every"
            | "bool_or"
            | "bit_and"
            | "bit_or"
            | "bit_xor"
            | "var_pop"
            | "var_samp"
            | "variance"
            | "stddev_pop"
            | "stddev_samp"
            | "stddev"
            | "mode"
    )
}

fn try_bind_aggregate(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
) -> Result<Option<HirAggregate>> {
    let AstExpr::Function(f) = expr else {
        return Ok(None);
    };
    if f.over.is_some() {
        return Ok(None);
    }
    let name = normalize_object_name(&f.name)?;
    if !is_aggregate_func_name(&name) {
        return Ok(None);
    }
    let filter = match &f.filter {
        Some(flt) => {
            if expr_contains_aggregate(flt) {
                return Err(Error::SqlPlan(
                    "aggregate functions are not allowed inside FILTER".into(),
                ));
            }
            if expr_contains_window(flt) {
                return Err(Error::SqlPlan(
                    "window functions are not allowed inside FILTER".into(),
                ));
            }
            let bound = bind_hir_expr(ctx, flt, scope, outer_scopes, ExprFlags::FILTER)?;
            if let Some(ty) = bound.inferred_type()
                && ty != DataType::Bool
            {
                return Err(Error::SqlPlan(format!(
                    "FILTER predicate must be BOOL, got {}",
                    ty.name()
                )));
            }
            Some(bound)
        }
        None => None,
    };
    let ast::FunctionArguments::List(list) = &f.args else {
        return Err(Error::SqlPlan(format!(
            "aggregate {name} requires an argument list"
        )));
    };
    if name == "mode" {
        return bind_mode(ctx, f, list, filter, scope, outer_scopes).map(Some);
    }
    if !f.within_group.is_empty() {
        return Err(Error::SqlPlan(format!(
            "WITHIN GROUP is only supported for MODE, not {name}"
        )));
    }
    let distinct = matches!(
        list.duplicate_treatment,
        Some(ast::DuplicateTreatment::Distinct)
    );
    let mut raw_order_by: Vec<&ast::OrderByExpr> = Vec::new();
    for clause in &list.clauses {
        match clause {
            ast::FunctionArgumentClause::OrderBy(obs) => {
                raw_order_by.extend(obs.iter());
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported clause in aggregate {name}: {other}"
                )));
            }
        }
    }
    if !raw_order_by.is_empty() && !matches!(name.as_str(), "array_agg" | "string_agg") {
        return Err(Error::SqlPlan(format!(
            "ORDER BY inside aggregate is only supported for ARRAY_AGG and STRING_AGG, not {name}"
        )));
    }
    let mut order_by = Vec::with_capacity(raw_order_by.len());
    for ob in raw_order_by {
        if ob.with_fill.is_some() {
            return Err(Error::SqlPlan(
                "ORDER BY ... WITH FILL is not supported".into(),
            ));
        }
        if expr_contains_aggregate(&ob.expr) {
            return Err(Error::SqlPlan(
                "nested aggregate functions are not allowed inside aggregate ORDER BY".into(),
            ));
        }
        if expr_contains_window(&ob.expr) {
            return Err(Error::SqlPlan(
                "window functions are not allowed inside aggregate ORDER BY".into(),
            ));
        }
        let expr = bind_hir_expr(ctx, &ob.expr, scope, outer_scopes, ExprFlags::FILTER)?;
        let asc = is_ascending(ob)?;
        let nulls_first = ob.options.nulls_first.unwrap_or(!asc);
        order_by.push(HirOrderBy {
            expr,
            asc,
            nulls_first,
        });
    }

    if name == "array_agg" {
        if list.args.len() != 1 {
            return Err(Error::SqlPlan(format!(
                "ARRAY_AGG expects 1 argument, got {}",
                list.args.len()
            )));
        }
        let arg_expr = match &list.args[0] {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                bind_hir_expr(ctx, e, scope, outer_scopes, ExprFlags::FILTER)?
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported argument in ARRAY_AGG: {other}"
                )));
            }
        };
        if matches!(arg_expr.inferred_expr_type(), Some(ExprType::Duration)) {
            return Err(Error::SqlPlan(
                "INTERVAL values are not supported in ARRAY_AGG".into(),
            ));
        }
        let elem_ty = arg_expr.inferred_type().ok_or_else(|| {
            Error::SqlPlan(
                "cannot determine element type of untyped NULL in ARRAY_AGG; add an explicit CAST"
                    .into(),
            )
        })?;
        let output_type = DataType::list_of(elem_ty)?;
        return Ok(Some(HirAggregate {
            kind: AggKind::ArrayAgg,
            args: vec![arg_expr],
            filter,
            distinct,
            order_by,
            output_type,
        }));
    }

    if name == "string_agg" {
        if list.args.len() != 2 {
            return Err(Error::SqlPlan(format!(
                "STRING_AGG expects 2 arguments (value, separator), got {}",
                list.args.len()
            )));
        }
        let mut bound_args = Vec::with_capacity(2);
        for arg in &list.args {
            match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    let bound = bind_hir_expr(ctx, e, scope, outer_scopes, ExprFlags::FILTER)?;
                    if let Some(et) = bound.inferred_expr_type()
                        && et != ExprType::Value(DataType::VarChar)
                    {
                        return Err(Error::SqlPlan(format!(
                            "STRING_AGG expects VARCHAR arguments, got {}",
                            et.name()
                        )));
                    }
                    bound_args.push(bound);
                }
                other => {
                    return Err(Error::SqlPlan(format!(
                        "unsupported argument in STRING_AGG: {other}"
                    )));
                }
            }
        }
        return Ok(Some(HirAggregate {
            kind: AggKind::StringAgg,
            args: bound_args,
            filter,
            distinct,
            order_by,
            output_type: DataType::VarChar,
        }));
    }

    if matches!(name.as_str(), "arg_min" | "min_by" | "arg_max" | "max_by") {
        if distinct {
            return Err(Error::SqlPlan(format!(
                "DISTINCT is not supported for aggregate {name}"
            )));
        }
        if list.args.len() != 2 {
            return Err(Error::SqlPlan(format!(
                "aggregate {name} expects 2 arguments, got {}",
                list.args.len()
            )));
        }
        let mut bound_args = Vec::with_capacity(2);
        for arg in &list.args {
            match arg {
                // Order by the fields in turn. A row with a NULL field is ignored like any
                // other NULL key.
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    if bound_args.len() == 1 && row_fields(e).is_some_and(|f| !f.is_empty()) =>
                {
                    let mut fields = Vec::new();
                    for field in row_fields(e).unwrap_or_default() {
                        let bound =
                            bind_hir_expr(ctx, field, scope, outer_scopes, ExprFlags::FILTER)?;
                        fields.push(bound);
                    }
                    bound_args.push(HirExpr::ScalarFunc {
                        func: ScalarFunc::RowKey,
                        args: fields,
                    });
                }
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    bound_args.push(bind_hir_expr(
                        ctx,
                        e,
                        scope,
                        outer_scopes,
                        ExprFlags::FILTER,
                    )?);
                }
                other => {
                    return Err(Error::SqlPlan(format!(
                        "unsupported argument in aggregate {name}: {other}"
                    )));
                }
            }
        }
        let output_type = bound_args[0].inferred_type().unwrap_or(DataType::VarChar);
        let kind = if matches!(name.as_str(), "arg_min" | "min_by") {
            AggKind::ArgMin
        } else {
            AggKind::ArgMax
        };
        return Ok(Some(HirAggregate {
            kind,
            args: bound_args,
            filter,
            distinct: false,
            order_by: Vec::new(),
            output_type,
        }));
    }
    if list.args.len() != 1 {
        return Err(Error::SqlPlan(format!(
            "aggregate {name} expects 1 argument, got {}",
            list.args.len()
        )));
    }
    let arg_expr = match &list.args[0] {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
            if name != "count" {
                return Err(Error::SqlPlan(format!(
                    "aggregate {name}(*) is not valid; only COUNT(*) supports wildcard"
                )));
            }
            if distinct {
                return Err(Error::SqlPlan("COUNT(DISTINCT *) is not valid".into()));
            }
            return Ok(Some(HirAggregate {
                kind: AggKind::CountStar,
                args: Vec::new(),
                filter,
                distinct: false,
                order_by: Vec::new(),
                output_type: DataType::Int64,
            }));
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
            bind_hir_expr(ctx, e, scope, outer_scopes, ExprFlags::FILTER)?
        }
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported argument in aggregate {name}: {other}"
            )));
        }
    };

    let arg_ty = arg_expr.inferred_type();
    let arg_expr_ty = arg_expr.inferred_expr_type();
    let mut distinct = distinct;
    let (kind, output_type) = match name.as_str() {
        // `BOOL_AND` / `EVERY` and `BOOL_OR` are exactly `MIN` and `MAX` over booleans
        // (`FALSE < TRUE`, NULLs ignored, empty input yields NULL), so they reuse the
        // extremum accumulators, partials, spilling and DBSP retraction.
        "bool_and" | "every" | "bool_or" => {
            if let Some(t) = arg_expr_ty
                && t != ExprType::Value(DataType::Bool)
            {
                return Err(Error::SqlPlan(format!(
                    "aggregate {} expects a BOOLEAN argument, got {}",
                    name.to_ascii_uppercase(),
                    t.name()
                )));
            }
            let kind = if name == "bool_or" {
                AggKind::Max
            } else {
                AggKind::Min
            };
            (kind, DataType::Bool)
        }
        "bit_and" | "bit_or" | "bit_xor" => {
            let out_ty = match arg_expr_ty {
                None => DataType::Int64,
                Some(ExprType::Value(dt)) if crate::sql::types::is_bitwise_integer(dt) => dt,
                Some(t) => {
                    return Err(Error::SqlPlan(format!(
                        "aggregate {} expects an INT, BIGINT or UINT64 argument, got {}",
                        name.to_ascii_uppercase(),
                        t.name()
                    )));
                }
            };
            let kind = match name.as_str() {
                "bit_and" => AggKind::BitAnd,
                "bit_or" => AggKind::BitOr,
                _ => AggKind::BitXor,
            };
            // Duplicates cannot change an AND or an OR.
            if kind != AggKind::BitXor {
                distinct = false;
            }
            (kind, out_ty)
        }
        "count" => (AggKind::Count, DataType::Int64),
        "sum" => {
            let out_ty = match arg_ty {
                Some(DataType::Float32 | DataType::Float64) => DataType::Float64,
                Some(DataType::UInt64) => DataType::UInt64,
                _ => DataType::Int64,
            };
            (AggKind::Sum, out_ty)
        }
        "avg" => (AggKind::Avg, DataType::Float64),
        "var_pop" | "var_samp" | "variance" | "stddev_pop" | "stddev_samp" | "stddev" => {
            if let Some(t) = arg_expr_ty
                && !matches!(t, ExprType::Value(dt) if promote_numeric_type(dt, dt).is_some())
            {
                return Err(Error::SqlPlan(format!(
                    "aggregate {} expects a numeric argument, got {}",
                    name.to_ascii_uppercase(),
                    t.name()
                )));
            }
            let kind = AggKind::Variance {
                sample: !name.ends_with("_pop"),
                sqrt: name.starts_with("stddev"),
            };
            (kind, DataType::Float64)
        }
        "min" => (AggKind::Min, arg_ty.unwrap_or(DataType::VarChar)),
        "max" => (AggKind::Max, arg_ty.unwrap_or(DataType::VarChar)),
        _ => unreachable!(),
    };

    Ok(Some(HirAggregate {
        kind,
        args: vec![arg_expr],
        filter,
        distinct,
        order_by: Vec::new(),
        output_type,
    }))
}

/// Bind `MODE() WITHIN GROUP (ORDER BY x)`.
fn bind_mode(
    ctx: &mut BinderCtx<'_>,
    f: &ast::Function,
    list: &ast::FunctionArgumentList,
    filter: Option<HirExpr>,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
) -> Result<HirAggregate> {
    let [order] = f.within_group.as_slice() else {
        return Err(Error::SqlPlan(
            "MODE requires WITHIN GROUP (ORDER BY expression)".into(),
        ));
    };
    if !list.args.is_empty() || list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return Err(Error::SqlPlan(
            "MODE takes no arguments; use MODE() WITHIN GROUP (ORDER BY expression)".into(),
        ));
    }
    if expr_contains_aggregate(&order.expr) || expr_contains_window(&order.expr) {
        return Err(Error::SqlPlan(
            "aggregate and window functions are not allowed inside WITHIN GROUP".into(),
        ));
    }
    let expr = bind_hir_expr(ctx, &order.expr, scope, outer_scopes, ExprFlags::FILTER)?;
    if matches!(expr.inferred_expr_type(), Some(ExprType::Duration)) {
        return Err(Error::SqlPlan(
            "INTERVAL values are not supported in MODE".into(),
        ));
    }
    let asc = is_ascending(order)?;
    Ok(HirAggregate {
        kind: AggKind::Mode,
        output_type: expr.inferred_type().unwrap_or(DataType::VarChar),
        args: vec![expr.clone()],
        filter,
        distinct: false,
        order_by: vec![HirOrderBy {
            expr,
            asc,
            // MODE ignores NULLs.
            nulls_first: !asc,
        }],
    })
}
