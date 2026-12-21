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

pub(super) fn bind_query(
    db: &dyn RelationCatalog,
    query: &ast::Query,
    keys: &CteKeys,
) -> Result<BoundQuery> {
    check_ast_query_budget(query)?;
    let mut ctx = BinderCtx::new(db, keys);
    bind_query_ctx(&mut ctx, query, &[])
}

pub(super) fn bind_query_ctx(
    ctx: &mut BinderCtx<'_>,
    query: &ast::Query,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    crate::stack::try_guarded(|| bind_query_ctx_inner(ctx, query, outer_scopes))
}

fn bind_query_ctx_inner(
    ctx: &mut BinderCtx<'_>,
    query: &ast::Query,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    if let Some(with) = &query.with {
        ctx.cte_scopes.push(HashMap::new());
        let result = (|| -> Result<BoundQuery> {
            let mut ctes = Vec::with_capacity(with.cte_tables.len());
            if with.recursive {
                // Pre-check duplicates and reserve every name in the WITH RECURSIVE list so self
                // or forward references can never accidentally resolve to a catalog table or outer CTE.
                let mut seen_names =
                    std::collections::HashSet::with_capacity(with.cte_tables.len());
                for cte in &with.cte_tables {
                    let cte_name = normalize_ident(&cte.alias.name);
                    if !seen_names.insert(cte_name.clone()) {
                        return Err(Error::SqlPlan(format!(
                            "WITH query name '{cte_name}' specified more than once"
                        )));
                    }
                    ctx.cte_scopes
                        .last_mut()
                        .unwrap()
                        .insert(cte_name, CteEntry::Reserved { is_self: false });
                }

                for cte in &with.cte_tables {
                    let cte_name = normalize_ident(&cte.alias.name);
                    // Mark `cte_name` as the current self-probe target. Try binding normally first
                    // so ordinary non-recursive CTEs inside `WITH RECURSIVE` (including top-level
                    // UNIONs with GROUP BY, LIMIT, or branch widening) keep full ordinary semantics.
                    ctx.cte_scopes
                        .last_mut()
                        .unwrap()
                        .insert(cte_name.clone(), CteEntry::Reserved { is_self: true });
                    let prev_probing = std::mem::replace(&mut ctx.probing_self_ref, true);
                    let prev_saw = std::mem::replace(&mut ctx.saw_self_ref, false);
                    let probe_res = bind_query_ctx(ctx, &cte.query, outer_scopes);
                    let saw_self = std::mem::replace(&mut ctx.saw_self_ref, prev_saw);
                    ctx.probing_self_ref = prev_probing;

                    let (id, bound_cte_query) = match probe_res {
                        Ok(mut bound) => {
                            if ctx.keys.contains_key(&cte.alias.name.span.start) {
                                return Err(Error::SqlPlan(
                                    "USING KEY requires a recursive step".into(),
                                ));
                            }
                            apply_cte_column_aliases(
                                &cte_name,
                                &cte.alias.columns,
                                &mut bound.output_columns,
                            )?;
                            (ctx.alloc_cte_id(), bound)
                        }
                        Err(_) if saw_self => {
                            let id = ctx.alloc_cte_id();
                            let bound = bind_recursive_cte(ctx, id, &cte_name, cte, outer_scopes)?;
                            (id, bound)
                        }
                        Err(e) => return Err(e),
                    };

                    let entry = CteEntry::Defined {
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
            } else {
                for cte in &with.cte_tables {
                    let cte_name = normalize_ident(&cte.alias.name);
                    if ctx.keys.contains_key(&cte.alias.name.span.start) {
                        return Err(Error::SqlPlan("USING KEY requires WITH RECURSIVE".into()));
                    }
                    if ctx.cte_scopes.last().unwrap().contains_key(&cte_name) {
                        return Err(Error::SqlPlan(format!(
                            "WITH query name '{cte_name}' specified more than once"
                        )));
                    }
                    let mut bound_cte_query = bind_query_ctx(ctx, &cte.query, outer_scopes)?;
                    apply_cte_column_aliases(
                        &cte_name,
                        &cte.alias.columns,
                        &mut bound_cte_query.output_columns,
                    )?;
                    let id = ctx.alloc_cte_id();
                    let entry = CteEntry::Defined {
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
            }
            bind_query_body_and_tail(ctx, query, ctes, outer_scopes)
        })();
        ctx.cte_scopes.pop();
        result
    } else {
        bind_query_body_and_tail(ctx, query, Vec::new(), outer_scopes)
    }
}

fn apply_cte_column_aliases(
    cte_name: &str,
    alias_cols: &[ast::TableAliasColumnDef],
    output_columns: &mut [ColumnMeta],
) -> Result<()> {
    if alias_cols.is_empty() {
        return Ok(());
    }
    if alias_cols.len() != output_columns.len() {
        return Err(Error::SqlPlan(format!(
            "CTE '{cte_name}' specifies {} column aliases, but query returns {} columns",
            alias_cols.len(),
            output_columns.len()
        )));
    }
    let mut seen = std::collections::HashSet::with_capacity(alias_cols.len());
    for (col, alias_col) in output_columns.iter_mut().zip(alias_cols.iter()) {
        let cname = normalize_ident(&alias_col.name);
        if !seen.insert(cname.clone()) {
            return Err(Error::SqlPlan(format!(
                "CTE '{cte_name}' specifies duplicate column name '{cname}'"
            )));
        }
        col.name = cname;
    }
    Ok(())
}

fn is_lossless_recursive_coercion(step_ty: DataType, anchor_ty: DataType) -> bool {
    if step_ty == anchor_ty {
        return true;
    }
    matches!(
        (step_ty, anchor_ty),
        (DataType::Int32, DataType::Int64)
            | (DataType::Float32, DataType::Float64)
            | (DataType::Int32, DataType::Float64)
    )
}

fn bind_recursive_cte(
    ctx: &mut BinderCtx<'_>,
    id: CteId,
    cte_name: &str,
    cte: &ast::Cte,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    if cte.query.with.is_some() {
        return Err(Error::SqlPlan(format!(
            "recursive CTE '{cte_name}' cannot have a nested WITH clause on the recursive union itself"
        )));
    }
    if cte.query.order_by.is_some() || cte.query.limit_clause.is_some() {
        return Err(Error::SqlPlan(format!(
            "ORDER BY / LIMIT / OFFSET on recursive CTE '{cte_name}' is not supported"
        )));
    }
    use crate::sql::ir::RecursiveMode;
    let key = ctx.keys.get(&cte.alias.name.span.start).cloned();
    let mut branches = Vec::new();
    let mut body = cte.query.body.as_ref();
    let mut quantifier = None;
    while let ast::SetExpr::SetOperation {
        op: ast::SetOperator::Union,
        set_quantifier,
        left,
        right,
    } = body
    {
        let distinct = match set_quantifier {
            ast::SetQuantifier::All => false,
            ast::SetQuantifier::None | ast::SetQuantifier::Distinct => true,
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported recursive quantifier {other}"
                )));
            }
        };
        if quantifier
            .replace(distinct)
            .is_some_and(|prev| prev != distinct)
            && key.is_none()
        {
            return Err(Error::SqlPlan(
                "cannot mix UNION and UNION ALL in a recursive CTE".into(),
            ));
        }
        branches.push(right.as_ref());
        body = left;
    }
    let distinct = quantifier.ok_or_else(|| {
        Error::SqlPlan(format!(
            "recursive CTE '{cte_name}' requires an anchor UNION [ALL] step"
        ))
    })?;
    branches.push(body);

    // Probe each branch in the real lexical scope. This respects shadowing and
    // subqueries, unlike looking for a table name in the unbound syntax tree.
    let mut anchors = Vec::new();
    let mut steps = Vec::new();
    for branch in branches.into_iter().rev() {
        let prev_probing = std::mem::replace(&mut ctx.probing_self_ref, true);
        let prev_saw = std::mem::replace(&mut ctx.saw_self_ref, false);
        let probe = bind_set_expr(ctx, branch, outer_scopes);
        let saw_self = std::mem::replace(&mut ctx.saw_self_ref, prev_saw);
        ctx.probing_self_ref = prev_probing;
        if saw_self {
            steps.push(branch);
        } else {
            anchors.push(probe?);
        }
    }
    let bound_anchor = union_branches(anchors)?;
    if bound_anchor.references_outer_ge(1) {
        return Err(Error::SqlPlan(format!(
            "correlated outer references are not supported in recursive CTE '{cte_name}'"
        )));
    }

    let mut anchor_cols = bound_anchor.output_columns().to_vec();
    apply_cte_column_aliases(cte_name, &cte.alias.columns, &mut anchor_cols)?;
    let anchor_untyped = set_expr_untyped_nulls(&bound_anchor);
    for (i, (&untyped, col)) in anchor_untyped.iter().zip(anchor_cols.iter()).enumerate() {
        if untyped {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' column {} ('{}') has an untyped NULL or parameter in the anchor term; add an explicit CAST",
                i + 1,
                col.name
            )));
        }
    }

    let mode = if let Some(key) = key {
        let mut key_col_indices = Vec::new();
        for name in key.key_cols {
            let mut matching = anchor_cols
                .iter()
                .enumerate()
                .filter(|(_, c)| c.name == name);
            let Some((idx, _)) = matching.next() else {
                return Err(Error::SqlPlan(format!("unknown USING KEY column '{name}'")));
            };
            if matching.next().is_some() || key_col_indices.contains(&idx) {
                return Err(Error::SqlPlan(format!(
                    "duplicate or ambiguous USING KEY column '{name}'"
                )));
            }
            key_col_indices.push(idx);
        }
        RecursiveMode::Keyed {
            key_col_indices,
            keep_unchanged: key.keep_unchanged,
        }
    } else {
        RecursiveMode::Fixpoint { distinct }
    };
    let feedback_cols = anchor_cols
        .iter()
        .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, true))
        .collect();
    ctx.cte_scopes.last_mut().unwrap().insert(
        cte_name.to_string(),
        CteEntry::SelfRef {
            id,
            columns: feedback_cols,
            keyed: mode.is_keyed(),
        },
    );
    let mut output_columns = anchor_cols.clone();
    let mut bound_steps = Vec::new();
    for step in steps {
        let mut branch = bind_set_expr(ctx, step, outer_scopes)?;
        if branch.references_outer_ge(1) {
            return Err(Error::SqlPlan(format!(
                "correlated feedback is not supported in recursive CTE '{cte_name}'"
            )));
        }
        if !mode.is_keyed()
            && validate_recursive_step_set_expr(&mut branch, id, cte_name, distinct)? != 1
        {
            return Err(Error::SqlPlan(format!(
                "each recursive branch must reference '{cte_name}' exactly once"
            )));
        }
        if branch.output_columns().len() != anchor_cols.len() {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' branches must have the same number of columns"
            )));
        }
        for (i, (col, untyped)) in branch
            .output_columns()
            .iter()
            .zip(set_expr_untyped_nulls(&branch))
            .enumerate()
        {
            let out = &mut output_columns[i];
            if !untyped && !is_lossless_recursive_coercion(col.data_type, out.data_type) {
                return Err(Error::SqlPlan(format!(
                    "recursive CTE '{cte_name}' column {} ('{}') freezes type {} from the anchor and cannot losslessly coerce recursive term type {}; add an explicit CAST",
                    i + 1,
                    out.name,
                    out.data_type.name(),
                    col.data_type.name()
                )));
            }
            out.nullable |= col.nullable || untyped;
        }
        bound_steps.push(branch);
    }
    let bound_step = union_branches(bound_steps)?;
    Ok(BoundQuery {
        ctes: Vec::new(),
        body: BoundSetExpr::Recursive {
            cte_id: id,
            mode,
            base: Box::new(bound_anchor),
            step: Box::new(bound_step),
            output_columns: output_columns.clone(),
        },
        order_by: Vec::new(),
        limit: None,
        offset: None,
        output_columns,
    })
}

fn expr_refs_recursive_self(expr: &HirExpr, cte_id: CteId) -> bool {
    match expr {
        HirExpr::ColumnRef { .. }
        | HirExpr::Param { .. }
        | HirExpr::Literal(_)
        | HirExpr::Duration(_) => false,
        HirExpr::Unary { expr, .. }
        | HirExpr::IsNull(expr)
        | HirExpr::IsNotNull(expr)
        | HirExpr::Cast { expr, .. } => expr_refs_recursive_self(expr, cte_id),
        HirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => collect_hir_chain(left, right, *op)
            .into_iter()
            .any(|e| expr_refs_recursive_self(e, cte_id)),
        HirExpr::Binary { left, right, .. } => {
            expr_refs_recursive_self(left, cte_id) || expr_refs_recursive_self(right, cte_id)
        }
        HirExpr::Between {
            expr, low, high, ..
        } => {
            expr_refs_recursive_self(expr, cte_id)
                || expr_refs_recursive_self(low, cte_id)
                || expr_refs_recursive_self(high, cte_id)
        }
        HirExpr::InList { expr, list, .. } => {
            expr_refs_recursive_self(expr, cte_id)
                || list.iter().any(|e| expr_refs_recursive_self(e, cte_id))
        }
        HirExpr::Like { expr, pattern, .. } => {
            expr_refs_recursive_self(expr, cte_id) || expr_refs_recursive_self(pattern, cte_id)
        }
        HirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
                || when_then.iter().any(|(w, t)| {
                    expr_refs_recursive_self(w, cte_id) || expr_refs_recursive_self(t, cte_id)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
        }
        HirExpr::ScalarFunc { args, .. } => {
            args.iter().any(|a| expr_refs_recursive_self(a, cte_id))
        }
        HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
            query_refs_recursive_self(q, cte_id)
        }
        HirExpr::InSubquery { expr, subquery, .. } => {
            expr_refs_recursive_self(expr, cte_id) || query_refs_recursive_self(subquery, cte_id)
        }
        HirExpr::Window(w) => {
            w.args.iter().any(|a| expr_refs_recursive_self(a, cte_id))
                || w.partition_by
                    .iter()
                    .any(|p| expr_refs_recursive_self(p, cte_id))
                || w.order_by
                    .iter()
                    .any(|o| expr_refs_recursive_self(&o.expr, cte_id))
        }
    }
}

fn query_refs_recursive_self(q: &BoundQuery, cte_id: CteId) -> bool {
    q.ctes
        .iter()
        .any(|c| query_refs_recursive_self(&c.query, cte_id))
        || set_expr_refs_recursive_self(&q.body, cte_id)
        || q.order_by
            .iter()
            .any(|o| expr_refs_recursive_self(&o.expr, cte_id))
}

fn set_expr_refs_recursive_self(se: &BoundSetExpr, cte_id: CteId) -> bool {
    match se {
        BoundSetExpr::Select(sel) => {
            if let Some(ref from) = sel.from {
                for rel in from.relations() {
                    match &rel.source {
                        BoundSource::RecursiveSelf(id) if *id == cte_id => return true,
                        BoundSource::Derived(sub) if query_refs_recursive_self(sub, cte_id) => {
                            return true;
                        }
                        BoundSource::TableFunc { args, .. }
                            if args.iter().any(|e| expr_refs_recursive_self(e, cte_id)) =>
                        {
                            return true;
                        }
                        _ => {}
                    }
                }
                for j in &from.joins {
                    if j.on
                        .as_ref()
                        .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
                    {
                        return true;
                    }
                }
            }
            sel.filter
                .as_ref()
                .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
                || sel
                    .group_by
                    .iter()
                    .any(|e| expr_refs_recursive_self(e, cte_id))
                || sel.aggregates.iter().any(|a| {
                    a.args.iter().any(|e| expr_refs_recursive_self(e, cte_id))
                        || a.order_by
                            .iter()
                            .any(|o| expr_refs_recursive_self(&o.expr, cte_id))
                        || a.filter
                            .as_ref()
                            .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
                })
                || sel
                    .having
                    .as_ref()
                    .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
                || sel
                    .select_exprs
                    .iter()
                    .any(|e| expr_refs_recursive_self(e, cte_id))
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            set_expr_refs_recursive_self(left, cte_id)
                || set_expr_refs_recursive_self(right, cte_id)
        }
        BoundSetExpr::Recursive { base, step, .. } => {
            set_expr_refs_recursive_self(base, cte_id) || set_expr_refs_recursive_self(step, cte_id)
        }
        BoundSetExpr::Values { rows, .. } => rows
            .iter()
            .any(|r| r.iter().any(|e| expr_refs_recursive_self(e, cte_id))),
        BoundSetExpr::Query(q) => query_refs_recursive_self(q, cte_id),
    }
}

/// Validate that every node on the feedback path of `cte_id` is linear and positive,
/// returning the number of `BoundSource::RecursiveSelf(cte_id)` occurrences found.
fn validate_recursive_step_query(
    q: &mut BoundQuery,
    cte_id: CteId,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    for c in &q.ctes {
        if query_refs_recursive_self(&c.query, cte_id) {
            return Err(Error::SqlPlan(format!(
                "nested CTE '{}' cannot reference enclosing recursive CTE '{cte_name}'",
                c.name
            )));
        }
    }
    for o in &q.order_by {
        if expr_refs_recursive_self(&o.expr, cte_id) {
            return Err(Error::SqlPlan(format!(
                "recursive self-reference '{cte_name}' is not supported inside ORDER BY"
            )));
        }
    }
    let count = validate_recursive_step_set_expr(&mut q.body, cte_id, cte_name, distinct)?;
    if count > 0 && (!q.order_by.is_empty() || q.limit.is_some() || q.offset.is_some()) {
        return Err(Error::SqlPlan(format!(
            "ORDER BY / LIMIT / OFFSET is not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
        )));
    }
    Ok(count)
}

fn validate_recursive_step_set_expr(
    se: &mut BoundSetExpr,
    cte_id: CteId,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    match se {
        BoundSetExpr::Values { rows, .. } => {
            for r in rows {
                for e in r {
                    if expr_refs_recursive_self(e, cte_id) {
                        return Err(Error::SqlPlan(format!(
                            "recursive self-reference '{cte_name}' is not supported inside VALUES"
                        )));
                    }
                }
            }
            Ok(0)
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            if set_expr_refs_recursive_self(left, cte_id)
                || set_expr_refs_recursive_self(right, cte_id)
            {
                return Err(Error::SqlPlan(format!(
                    "set operations (UNION / INTERSECT / EXCEPT) are not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
                )));
            }
            Ok(0)
        }
        BoundSetExpr::Recursive { base, step, .. } => {
            if set_expr_refs_recursive_self(base, cte_id)
                || set_expr_refs_recursive_self(step, cte_id)
            {
                return Err(Error::SqlPlan(format!(
                    "nested recursion on the feedback path of '{cte_name}' is not supported"
                )));
            }
            Ok(0)
        }
        BoundSetExpr::Query(q) => validate_recursive_step_query(q, cte_id, cte_name, distinct),
        BoundSetExpr::Select(sel) => {
            validate_recursive_step_select(sel, cte_id, cte_name, distinct)
        }
    }
}

fn validate_recursive_step_select(
    sel: &mut BoundSelect,
    cte_id: CteId,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    // Reject any self-reference nested inside expression subqueries (EXISTS / IN / scalar).
    let expr_has_self = sel
        .filter
        .as_ref()
        .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
        || sel
            .group_by
            .iter()
            .any(|e| expr_refs_recursive_self(e, cte_id))
        || sel.aggregates.iter().any(|a| {
            a.args.iter().any(|e| expr_refs_recursive_self(e, cte_id))
                || a.order_by
                    .iter()
                    .any(|o| expr_refs_recursive_self(&o.expr, cte_id))
                || a.filter
                    .as_ref()
                    .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
        })
        || sel
            .having
            .as_ref()
            .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
        || sel
            .select_exprs
            .iter()
            .any(|e| expr_refs_recursive_self(e, cte_id))
        || sel.from.as_ref().is_some_and(|f| {
            f.joins.iter().any(|j| {
                j.on.as_ref()
                    .is_some_and(|e| expr_refs_recursive_self(e, cte_id))
            })
        });
    if expr_has_self {
        return Err(Error::SqlPlan(format!(
            "recursive self-reference '{cte_name}' is not supported inside a subquery"
        )));
    }

    let Some(ref mut from) = sel.from else {
        return Ok(0);
    };

    let check_rel = |rel: &mut BoundRelation| -> Result<usize> {
        match &mut rel.source {
            BoundSource::RecursiveSelf(id) if *id == cte_id => Ok(1),
            BoundSource::Derived(sub) => {
                validate_recursive_step_query(sub, cte_id, cte_name, distinct)
            }
            BoundSource::TableFunc { args, .. } => {
                if args.iter().any(|e| expr_refs_recursive_self(e, cte_id)) {
                    return Err(Error::SqlPlan(format!(
                        "recursive self-reference '{cte_name}' is not supported inside a table function argument"
                    )));
                }
                Ok(0)
            }
            _ => Ok(0),
        }
    };

    let mut total_self = check_rel(&mut from.base)?;
    for j in &mut from.joins {
        let rhs_self = check_rel(&mut j.right)?;
        let touches_self = total_self > 0 || rhs_self > 0;
        // A derived right input (including a future lateral input) may
        // depend on outer columns without naming the recursive member.
        let preserved = j.kind == JoinKind::Left && !j.right_outer && rhs_self == 0;
        if touches_self && !preserved && !matches!(j.kind, JoinKind::Inner | JoinKind::Cross) {
            return Err(Error::SqlPlan(format!(
                "{:?} JOIN cannot null-extend recursive input '{cte_name}'",
                j.kind
            )));
        }
        total_self += rhs_self;
        if total_self > 1 {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' cannot reference itself more than once in its recursive term (non-linear recursion is not supported)"
            )));
        }
    }

    if total_self > 0 {
        if sel.distinct && !distinct {
            return Err(Error::SqlPlan(format!(
                "SELECT DISTINCT is not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
            )));
        }
        sel.distinct = false;
        if sel.is_grouped() {
            return Err(Error::SqlPlan(format!(
                "aggregation / GROUP BY is not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
            )));
        }
        if sel.select_exprs.iter().any(HirExpr::contains_window) {
            return Err(Error::SqlPlan(format!(
                "window functions are not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
            )));
        }
    }

    Ok(total_self)
}

fn bind_query_body_and_tail(
    ctx: &mut BinderCtx<'_>,
    query: &ast::Query,
    ctes: Vec<BoundCte>,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    let order_by_asts: &[_] = match query.order_by.as_ref().map(|o| &o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => exprs,
        Some(ast::OrderByKind::All(_)) => {
            return Err(Error::SqlPlan("ORDER BY ALL is not supported".into()));
        }
        None => &[],
    };

    let (bound_body, order_by, output_columns) = match &*query.body {
        ast::SetExpr::Select(s) => {
            let (bound_sel, bound_ob) = bind_select(ctx, s, order_by_asts, outer_scopes)?;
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
            let bound_ob = bind_output_only_order_by(order_by_asts, &out_cols)?;
            (bound_body, bound_ob, out_cols)
        }
    };

    let (limit, offset) = match &query.limit_clause {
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
            Some(bind_expr_no_scope(limit)?),
            Some(bind_expr_no_scope(offset)?),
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
    expr: &ast::SetExpr,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundSetExpr> {
    crate::stack::try_guarded(|| bind_set_expr_inner(ctx, expr, outer_scopes))
}

fn bind_set_expr_inner(
    ctx: &mut BinderCtx<'_>,
    expr: &ast::SetExpr,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundSetExpr> {
    match expr {
        ast::SetExpr::Select(s) => {
            let (bound_sel, _) = bind_select(ctx, s, &[], outer_scopes)?;
            Ok(BoundSetExpr::Select(Box::new(bound_sel)))
        }
        ast::SetExpr::Query(q) => {
            let bound_q = bind_query_ctx(ctx, q, outer_scopes)?;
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
            let bound_left = bind_set_expr(ctx, left, outer_scopes)?;
            let bound_right = bind_set_expr(ctx, right, outer_scopes)?;
            combine_branches(bound_left, bound_right, set_op, all)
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

            for row in &values.rows {
                let exprs = &row.content;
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

pub(super) fn set_expr_untyped_nulls(expr: &BoundSetExpr) -> Vec<bool> {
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
        BoundSetExpr::Recursive { output_columns, .. } => vec![false; output_columns.len()],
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
    select: &ast::Select,
    order_by_asts: &[ast::OrderByExpr],
    outer_scopes: &[&Scope<'_>],
) -> Result<(BoundSelect, Vec<HirOrderBy>)> {
    let distinct = match &select.distinct {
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
        Some(bind_from_clauses(ctx, &select.from, outer_scopes)?)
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
    let group_by_asts = match &select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) => exprs,
        ast::GroupByExpr::All(_) => {
            return Err(Error::SqlPlan("GROUP BY ALL is not supported".into()));
        }
    };
    let mut group_by = Vec::with_capacity(group_by_asts.len());
    for g in group_by_asts {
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

    for item in &select.projection {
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
                        normalize_object_name(obj)?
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
                let alias = default_expr_name(e);
                bind_select_expr_item(
                    ctx,
                    e,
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
                    expr,
                    normalize_ident(alias),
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
            HirExpr::Duration(_) => false,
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

pub(super) fn bind_from_clauses(
    ctx: &mut BinderCtx<'_>,
    from: &[ast::TableWithJoins],
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundFrom> {
    let mut from_iter = from.iter();
    let first = from_iter.next().expect("non-empty FROM list");
    let mut base = bind_table_factor_query(ctx, &first.relation, 0, outer_scopes)?;
    let mut next_offset = base.width;
    let mut joins: Vec<BoundJoin> = Vec::new();

    for j in &first.joins {
        let left_width = next_offset;
        let (kind, right_outer, on_ast, match_cond_ast) = match &j.join_operator {
            ast::JoinOperator::Inner(c) | ast::JoinOperator::Join(c) => {
                (JoinKind::Inner, false, extract_join_on(c)?, None)
            }
            ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => {
                (JoinKind::Left, false, extract_join_on(c)?, None)
            }
            ast::JoinOperator::Right(c) | ast::JoinOperator::RightOuter(c) => {
                (JoinKind::Left, true, extract_join_on(c)?, None)
            }
            ast::JoinOperator::FullOuter(c) => (JoinKind::Full, false, extract_join_on(c)?, None),
            ast::JoinOperator::CrossJoin(_) => (JoinKind::Cross, false, None, None),
            ast::JoinOperator::AsOf {
                match_condition,
                constraint,
            } => (
                JoinKind::Asof,
                false,
                extract_join_on(constraint)?,
                Some(match_condition),
            ),
            other => {
                return Err(Error::SqlPlan(format!("unsupported JOIN type: {other:?}")));
            }
        };
        let disallows_lateral = right_outer || matches!(kind, JoinKind::Full | JoinKind::Asof);
        if disallows_lateral && is_explicit_lateral_table_factor(&j.relation) {
            return Err(Error::SqlPlan(
                "LATERAL is only supported with INNER, CROSS, or LEFT JOIN".into(),
            ));
        }
        let is_lateral = !disallows_lateral && is_lateral_table_factor(&j.relation);
        let mut right = if is_lateral {
            let mut prev_rels: Vec<&BoundRelation> = Vec::with_capacity(joins.len() + 1);
            prev_rels.push(&base);
            for prev in &joins {
                prev_rels.push(&prev.right);
            }
            let prev_scope = Scope {
                relations: prev_rels,
                unqualified_primary_only: false,
            };
            let mut lateral_outers = outer_scopes.to_vec();
            lateral_outers.push(&prev_scope);
            bind_table_factor_query(ctx, &j.relation, next_offset, &lateral_outers)?
        } else {
            bind_table_factor_query(ctx, &j.relation, next_offset, outer_scopes)?
        };
        next_offset += right.width;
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
        let asof_match = if let Some(mc_ast) = match_cond_ast {
            let mc_hir = bind_hir_expr(ctx, mc_ast, &join_scope, outer_scopes, ExprFlags::FILTER)?;
            Some(validate_asof_match_condition(mc_hir, left_width)?)
        } else {
            None
        };
        let on = on_ast
            .map(|e| bind_hir_expr(ctx, e, &join_scope, outer_scopes, ExprFlags::FILTER))
            .transpose()?;
        if kind == JoinKind::Asof
            && let Some(ref on_hir) = on
        {
            validate_asof_on_clause(on_hir, left_width)?;
        }
        if right_outer || kind == JoinKind::Full {
            for column in &mut base.columns {
                column.nullable = true;
            }
            for prev in &mut joins {
                for column in &mut prev.right.columns {
                    column.nullable = true;
                }
            }
        }
        if (!right_outer && kind == JoinKind::Left)
            || matches!(kind, JoinKind::Full | JoinKind::Asof)
        {
            for column in &mut right.columns {
                column.nullable = true;
            }
        }
        joins.push(BoundJoin {
            kind,
            right_outer,
            is_lateral,
            right,
            on,
            asof_match,
        });
    }

    // Comma-separated FROM tables become CROSS JOINs (with implicit lateral support for
    // table functions and explicit `LATERAL` derived tables).
    for extra in from_iter {
        if !extra.joins.is_empty() {
            return Err(Error::SqlPlan(
                "mixing comma-joins with explicit JOINs is not supported".into(),
            ));
        }
        let is_lateral = is_lateral_table_factor(&extra.relation);
        let right = if is_lateral {
            let mut prev_rels: Vec<&BoundRelation> = Vec::with_capacity(joins.len() + 1);
            prev_rels.push(&base);
            for prev in &joins {
                prev_rels.push(&prev.right);
            }
            let prev_scope = Scope {
                relations: prev_rels,
                unqualified_primary_only: false,
            };
            let mut lateral_outers = outer_scopes.to_vec();
            lateral_outers.push(&prev_scope);
            bind_table_factor_query(ctx, &extra.relation, next_offset, &lateral_outers)?
        } else {
            bind_table_factor_query(ctx, &extra.relation, next_offset, outer_scopes)?
        };
        next_offset += right.width;
        joins.push(BoundJoin {
            kind: JoinKind::Cross,
            right_outer: false,
            is_lateral,
            right,
            on: None,
            asof_match: None,
        });
    }

    Ok(BoundFrom { base, joins })
}

fn extract_join_on(constraint: &ast::JoinConstraint) -> Result<Option<&AstExpr>> {
    match constraint {
        ast::JoinConstraint::On(e) => Ok(Some(e)),
        ast::JoinConstraint::None => Ok(None),
        other => Err(Error::SqlPlan(format!(
            "unsupported JOIN constraint (use ON ...): {other:?}"
        ))),
    }
}

fn hir_expr_side_refs(expr: &HirExpr, left_width: usize) -> (bool, bool, bool) {
    let mut stack = vec![expr];
    let mut has_left = false;
    let mut has_right = false;
    let mut has_disallowed = false;
    while let Some(e) = stack.pop() {
        match e {
            HirExpr::ColumnRef { depth, index, .. } => {
                if *depth > 0 {
                    has_disallowed = true;
                } else if *index < left_width {
                    has_left = true;
                } else {
                    has_right = true;
                }
            }
            HirExpr::ScalarSubquery(_)
            | HirExpr::Exists { .. }
            | HirExpr::InSubquery { .. }
            | HirExpr::Window(_) => {
                has_disallowed = true;
            }
            HirExpr::Literal(_) | HirExpr::Duration(_) | HirExpr::Param { .. } => {}
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => stack.push(expr),
            HirExpr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            HirExpr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            HirExpr::InList { expr, list, .. } => {
                stack.push(expr);
                for item in list {
                    stack.push(item);
                }
            }
            HirExpr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (w, t) in when_then {
                    stack.push(w);
                    stack.push(t);
                }
                if let Some(el) = else_expr {
                    stack.push(el);
                }
            }
            HirExpr::ScalarFunc { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
        }
    }
    (has_left, has_right, has_disallowed)
}

fn validate_asof_match_condition(mc: HirExpr, left_width: usize) -> Result<BoundAsofMatch> {
    let HirExpr::Binary { left, op, right } = mc else {
        return Err(Error::SqlPlan(
            "ASOF JOIN MATCH_CONDITION must be a single predecessor comparison (`left_ts >= right_ts` or `right_ts <= left_ts`)".into(),
        ));
    };
    if !matches!(op, BinaryOp::Ge | BinaryOp::Le) {
        return Err(Error::SqlPlan(format!(
            "ASOF JOIN MATCH_CONDITION only supports `>=` / `<=` predecessor matching (got {op:?})"
        )));
    }
    let (ll, lr, lb) = hir_expr_side_refs(&left, left_width);
    let (rl, rr, rb) = hir_expr_side_refs(&right, left_width);
    if lb || rb {
        return Err(Error::SqlPlan(
            "ASOF JOIN MATCH_CONDITION cannot contain subqueries or outer references".into(),
        ));
    }
    if (ll && lr) || (rl && rr) {
        return Err(Error::SqlPlan(
            "ASOF JOIN MATCH_CONDITION operand cannot reference both join sides".into(),
        ));
    }
    let (left_ts, right_ts) = if ll && !lr && rr && !rl {
        if op != BinaryOp::Ge {
            return Err(Error::SqlPlan(
                "ASOF JOIN forward matching (`left_ts <= right_ts`) is not supported; use predecessor `left_ts >= right_ts`".into(),
            ));
        }
        (*left, *right)
    } else if lr && !ll && rl && !rr {
        if op != BinaryOp::Le {
            return Err(Error::SqlPlan(
                "ASOF JOIN forward matching (`right_ts >= left_ts`) is not supported; use predecessor `right_ts <= left_ts`".into(),
            ));
        }
        (*right, *left)
    } else {
        return Err(Error::SqlPlan(
            "ASOF JOIN MATCH_CONDITION must compare a left-side TIMESTAMP expression against a right-side TIMESTAMP expression".into(),
        ));
    };

    if left_ts.inferred_expr_type() != Some(ExprType::Value(DataType::Timestamp))
        || right_ts.inferred_expr_type() != Some(ExprType::Value(DataType::Timestamp))
    {
        return Err(Error::SqlPlan(
            "ASOF JOIN MATCH_CONDITION operands must both have TIMESTAMP type".into(),
        ));
    }

    Ok(BoundAsofMatch { left_ts, right_ts })
}

fn validate_asof_on_clause(on: &HirExpr, left_width: usize) -> Result<()> {
    let mut stack = vec![on];
    while let Some(conj) = stack.pop() {
        match conj {
            HirExpr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                stack.push(right);
                stack.push(left);
            }
            HirExpr::Literal(Value::Bool(true)) => {}
            HirExpr::Binary {
                left,
                op: BinaryOp::Eq | BinaryOp::IsNotDistinctFrom,
                right,
            } => {
                let (ll, lr, lb) = hir_expr_side_refs(left, left_width);
                let (rl, rr, rb) = hir_expr_side_refs(right, left_width);
                if lb || rb {
                    return Err(Error::SqlPlan(
                        "ASOF JOIN ON clause cannot contain subqueries or outer references".into(),
                    ));
                }
                let valid = (ll && !lr && rr && !rl) || (lr && !ll && rl && !rr);
                if !valid {
                    return Err(Error::SqlPlan(
                        "ASOF JOIN ON clause only supports equality keys between left and right sides (or TRUE)".into(),
                    ));
                }
            }
            _ => {
                return Err(Error::SqlPlan(
                    "ASOF JOIN ON clause only supports equality keys between left and right sides (or TRUE)".into(),
                ));
            }
        }
    }
    Ok(())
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
        | AstExpr::Cast { expr: e, .. }
        | AstExpr::Floor { expr: e, .. }
        | AstExpr::Ceil { expr: e, .. } => stack.push(e),
        AstExpr::BinaryOp { left, right, .. }
        | AstExpr::IsDistinctFrom(left, right)
        | AstExpr::IsNotDistinctFrom(left, right)
        | AstExpr::AnyOp { left, right, .. }
        | AstExpr::AllOp { left, right, .. } => {
            stack.push(right);
            stack.push(left);
        }
        AstExpr::Array(arr) => {
            for item in &arr.elem {
                stack.push(item);
            }
        }
        AstExpr::CompoundFieldAccess { root, access_chain } => {
            for acc in access_chain {
                match acc {
                    ast::AccessExpr::Dot(e) => stack.push(e),
                    ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => {
                        stack.push(index);
                    }
                    ast::AccessExpr::Subscript(ast::Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    }) => {
                        if let Some(s) = stride {
                            stack.push(s);
                        }
                        if let Some(hi) = upper_bound {
                            stack.push(hi);
                        }
                        if let Some(lo) = lower_bound {
                            stack.push(lo);
                        }
                    }
                }
            }
            stack.push(root);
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
        AstExpr::Interval(iv) => stack.push(&iv.value),
        _ => {}
    }
}

fn push_ast_function_children<'a>(f: &'a ast::Function, stack: &mut Vec<&'a AstExpr>) {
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
        for clause in &list.clauses {
            if let ast::FunctionArgumentClause::OrderBy(obs) = clause {
                for o in obs {
                    stack.push(&o.expr);
                }
            }
        }
    }
    if let Some(flt) = &f.filter {
        stack.push(flt);
    }
    for o in &f.within_group {
        stack.push(&o.expr);
    }
}

pub(super) fn expr_contains_aggregate(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Function(f) => {
                if f.over.is_none() {
                    let name = normalize_object_name(&f.name).unwrap_or_default();
                    if is_aggregate_func_name(&name) {
                        return true;
                    }
                }
                push_ast_function_children(f, &mut stack);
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
                push_ast_function_children(f, &mut stack);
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
            AstExpr::Function(f) if matches!(f.args, ast::FunctionArguments::Subquery(_)) => {
                return true;
            }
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
                push_ast_function_children(f, &mut stack);
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

fn combine_branches(
    bound_left: BoundSetExpr,
    bound_right: BoundSetExpr,
    set_op: SetOpKind,
    all: bool,
) -> Result<BoundSetExpr> {
    let op = format!("{set_op:?}");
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

fn union_branches(branches: Vec<BoundSetExpr>) -> Result<BoundSetExpr> {
    let mut iter = branches.into_iter();
    let first = iter
        .next()
        .ok_or_else(|| Error::SqlPlan("recursive CTE requires an anchor and a step".into()))?;
    // The driver applies set semantics across *all* branches. Preserve duplicates
    // here so a keyed driver also sees every collision in the round.
    iter.try_fold(first, |a, b| combine_branches(a, b, SetOpKind::Union, true))
}
