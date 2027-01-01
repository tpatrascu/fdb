use super::*;

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct ExprFlags {
    pub(super) allow_subqueries: bool,
    pub(super) allow_windows: bool,
    pub(super) subquery_context: &'static str,
}

impl ExprFlags {
    #[doc(hidden)]
    pub const SCALAR_ONLY: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "this clause",
    };
    const VALUES: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "VALUES expressions",
    };
    #[doc(hidden)]
    pub const FILTER: Self = Self {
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

#[doc(hidden)]
pub fn bind_query(
    db: &dyn RelationCatalog,
    query: &ast::Query,
    exts: &CteExtensions,
) -> Result<BoundQuery> {
    bind_query_after(db, query, exts, ViewExpansion::default())
}

/// [`bind_query`] for a statement that has already expanded the views in `expansion`.
#[doc(hidden)]
pub fn bind_query_after(
    db: &dyn RelationCatalog,
    query: &ast::Query,
    exts: &CteExtensions,
    expansion: ViewExpansion,
) -> Result<BoundQuery> {
    let mut ctx = BinderCtx::new(db, exts);
    ctx.expansion = expansion;
    bind_root_query(ctx, query)
}

pub(super) fn bind_root_query(mut ctx: BinderCtx<'_>, query: &ast::Query) -> Result<BoundQuery> {
    check_ast_query_budget(query)?;
    let mut result = bind_query_ctx(&mut ctx, query, &[])?;
    result.bindings = Some(Box::new(ctx.bindings));
    Ok(result)
}

pub(crate) fn bind_query_ctx(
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
                // Pre-check duplicates, map CTE names to ordinals, and reserve every name in the
                // WITH RECURSIVE list so self or forward references can never accidentally resolve
                // to a catalog table or outer CTE.
                let m = with.cte_tables.len();
                let mut cte_names = Vec::with_capacity(m);
                let mut name_to_idx: HashMap<String, usize> = HashMap::with_capacity(m);
                for (idx, cte) in with.cte_tables.iter().enumerate() {
                    let cte_name = normalize_ident(&cte.alias.name);
                    if name_to_idx.insert(cte_name.clone(), idx).is_some() {
                        return Err(Error::SqlPlan(format!(
                            "WITH query name '{cte_name}' specified more than once"
                        )));
                    }
                    cte_names.push(cte_name.clone());
                    ctx.cte_scopes
                        .last_mut()
                        .unwrap()
                        .insert(cte_name, CteEntry::Reserved { is_self: false });
                }

                // Build the intra-WITH dependency graph (respecting nested WITH shadowing) and
                // partition into strongly connected components in topological dependency order.
                let mut deps: Vec<std::collections::BTreeSet<usize>> =
                    vec![std::collections::BTreeSet::new(); m];
                for (idx, cte) in with.cte_tables.iter().enumerate() {
                    let mut shadowed = std::collections::HashSet::new();
                    collect_cte_refs_in_query(
                        &cte.query,
                        &name_to_idx,
                        &mut shadowed,
                        &mut deps[idx],
                    );
                }

                let sccs = tarjan_scc(m, &deps);
                for mut comp in sccs {
                    comp.sort_unstable();
                    let is_recursive = comp.len() > 1 || deps[comp[0]].contains(&comp[0]);
                    if !is_recursive {
                        let idx = comp[0];
                        let cte = &with.cte_tables[idx];
                        let cte_name = &cte_names[idx];
                        let loc = cte.alias.name.span.start;
                        if ctx.exts.keys.contains_key(&loc) {
                            return Err(Error::SqlPlan(
                                "USING KEY requires a recursive step".into(),
                            ));
                        }
                        if ctx.exts.cycles.contains_key(&loc) {
                            return Err(Error::SqlPlan(
                                "CYCLE clause requires a recursive CTE".into(),
                            ));
                        }
                        if ctx.exts.searches.contains_key(&loc) {
                            return Err(Error::SqlPlan(
                                "SEARCH clause requires a recursive CTE".into(),
                            ));
                        }
                        let mut bound = bind_query_ctx(ctx, &cte.query, outer_scopes)?;
                        apply_cte_column_aliases(
                            cte_name,
                            &cte.alias.columns,
                            &mut bound.output_columns,
                        )?;
                        let id = ctx.alloc_cte_id();
                        ctx.cte_scopes.last_mut().unwrap().insert(
                            cte_name.clone(),
                            CteEntry::Defined {
                                id,
                                columns: bound.output_columns.clone(),
                            },
                        );
                        ctes.push(BoundCte::NonRecursive {
                            materialized: cte_materialized(cte),
                            id,
                            name: cte_name.clone(),
                            query: Box::new(bound),
                        });
                    } else {
                        let group = bind_recursive_group(
                            ctx,
                            &comp,
                            &with.cte_tables,
                            &cte_names,
                            &name_to_idx,
                            outer_scopes,
                        )?;
                        ctes.push(BoundCte::RecursiveGroup(group));
                    }
                }
            } else {
                for cte in &with.cte_tables {
                    let cte_name = normalize_ident(&cte.alias.name);
                    let loc = cte.alias.name.span.start;
                    if ctx.exts.keys.contains_key(&loc) {
                        return Err(Error::SqlPlan("USING KEY requires WITH RECURSIVE".into()));
                    }
                    if ctx.exts.cycles.contains_key(&loc) {
                        return Err(Error::SqlPlan(
                            "CYCLE clause requires WITH RECURSIVE".into(),
                        ));
                    }
                    if ctx.exts.searches.contains_key(&loc) {
                        return Err(Error::SqlPlan(
                            "SEARCH clause requires WITH RECURSIVE".into(),
                        ));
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
                    ctes.push(BoundCte::NonRecursive {
                        materialized: cte_materialized(cte),
                        id,
                        name: cte_name,
                        query: Box::new(bound_cte_query),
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

fn cte_materialized(cte: &ast::Cte) -> Option<bool> {
    cte.materialized
        .as_ref()
        .map(|m| matches!(m, ast::CteAsMaterialized::Materialized))
}

/// Tarjan's strongly connected components algorithm.
///
/// Emits components in reverse topological order: if component A references component B,
/// B is emitted before A.
///
/// The walk keeps its own call stack, so a long chain of CTE references cannot overflow the
/// thread's stack.
fn tarjan_scc(n: usize, deps: &[std::collections::BTreeSet<usize>]) -> Vec<Vec<usize>> {
    let mut next_index = 0;
    let mut indices: Vec<Option<usize>> = vec![None; n];
    let mut lowlink = vec![0; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut sccs = Vec::new();
    // One frame per vertex being visited, with the dependencies it has yet to visit.
    let mut call: Vec<(usize, std::collections::btree_set::Iter<'_, usize>)> = Vec::new();

    for root in 0..n {
        if indices[root].is_some() {
            continue;
        }
        indices[root] = Some(next_index);
        lowlink[root] = next_index;
        next_index += 1;
        stack.push(root);
        on_stack[root] = true;
        call.push((root, deps[root].iter()));

        while let Some((v, pending)) = call.last_mut() {
            let v = *v;
            if let Some(&w) = pending.next() {
                match indices[w] {
                    None => {
                        indices[w] = Some(next_index);
                        lowlink[w] = next_index;
                        next_index += 1;
                        stack.push(w);
                        on_stack[w] = true;
                        call.push((w, deps[w].iter()));
                    }
                    Some(w_index) if on_stack[w] => lowlink[v] = lowlink[v].min(w_index),
                    Some(_) => {}
                }
                continue;
            }
            call.pop();
            if Some(lowlink[v]) == indices[v] {
                let mut comp = Vec::new();
                while let Some(w) = stack.pop() {
                    on_stack[w] = false;
                    comp.push(w);
                    if w == v {
                        break;
                    }
                }
                sccs.push(comp);
            }
            if let Some(&(parent, _)) = call.last() {
                lowlink[parent] = lowlink[parent].min(lowlink[v]);
            }
        }
    }
    sccs
}

fn collect_cte_refs_in_query(
    query: &ast::Query,
    target_names: &HashMap<String, usize>,
    shadowed: &mut std::collections::HashSet<String>,
    out: &mut std::collections::BTreeSet<usize>,
) {
    crate::stack::guarded(|| {
        let mut added_shadows = Vec::new();
        if let Some(with) = &query.with {
            if with.recursive {
                for cte in &with.cte_tables {
                    let name = normalize_ident(&cte.alias.name);
                    if shadowed.insert(name.clone()) {
                        added_shadows.push(name);
                    }
                }
                for cte in &with.cte_tables {
                    collect_cte_refs_in_query(&cte.query, target_names, shadowed, out);
                }
            } else {
                for cte in &with.cte_tables {
                    collect_cte_refs_in_query(&cte.query, target_names, shadowed, out);
                    let name = normalize_ident(&cte.alias.name);
                    if shadowed.insert(name.clone()) {
                        added_shadows.push(name);
                    }
                }
            }
        }
        collect_cte_refs_in_set_expr(&query.body, target_names, shadowed, out);
        if let Some(ob) = &query.order_by
            && let ast::OrderByKind::Expressions(exprs) = &ob.kind
        {
            for o in exprs {
                collect_cte_refs_in_expr(&o.expr, target_names, shadowed, out);
            }
        }
        for name in added_shadows {
            shadowed.remove(&name);
        }
    })
}

fn collect_cte_refs_in_set_expr(
    se: &ast::SetExpr,
    target_names: &HashMap<String, usize>,
    shadowed: &mut std::collections::HashSet<String>,
    out: &mut std::collections::BTreeSet<usize>,
) {
    crate::stack::guarded(|| match se {
        ast::SetExpr::Select(sel) => {
            for twj in &sel.from {
                collect_cte_refs_in_table_factor(&twj.relation, target_names, shadowed, out);
                for j in &twj.joins {
                    collect_cte_refs_in_table_factor(&j.relation, target_names, shadowed, out);
                    match &j.join_operator {
                        ast::JoinOperator::Join(c)
                        | ast::JoinOperator::Inner(c)
                        | ast::JoinOperator::Left(c)
                        | ast::JoinOperator::LeftOuter(c)
                        | ast::JoinOperator::Right(c)
                        | ast::JoinOperator::RightOuter(c)
                        | ast::JoinOperator::FullOuter(c)
                        | ast::JoinOperator::CrossJoin(c) => {
                            if let ast::JoinConstraint::On(e) = c {
                                collect_cte_refs_in_expr(e, target_names, shadowed, out);
                            }
                        }
                        ast::JoinOperator::AsOf {
                            match_condition,
                            constraint,
                        } => {
                            collect_cte_refs_in_expr(match_condition, target_names, shadowed, out);
                            if let ast::JoinConstraint::On(e) = constraint {
                                collect_cte_refs_in_expr(e, target_names, shadowed, out);
                            }
                        }
                        _ => {}
                    }
                }
            }
            if let Some(sel_expr) = &sel.selection {
                collect_cte_refs_in_expr(sel_expr, target_names, shadowed, out);
            }
            for item in &sel.projection {
                match item {
                    ast::SelectItem::UnnamedExpr(e)
                    | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        collect_cte_refs_in_expr(e, target_names, shadowed, out);
                    }
                    _ => {}
                }
            }
            if let ast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                for e in exprs {
                    collect_cte_refs_in_expr(e, target_names, shadowed, out);
                }
            }
            if let Some(having) = &sel.having {
                collect_cte_refs_in_expr(having, target_names, shadowed, out);
            }
        }
        ast::SetExpr::SetOperation { left, right, .. } => {
            collect_cte_refs_in_set_expr(left, target_names, shadowed, out);
            collect_cte_refs_in_set_expr(right, target_names, shadowed, out);
        }
        ast::SetExpr::Values(vals) => {
            for row in &vals.rows {
                for e in &row.content {
                    collect_cte_refs_in_expr(e, target_names, shadowed, out);
                }
            }
        }
        ast::SetExpr::Query(q) => collect_cte_refs_in_query(q, target_names, shadowed, out),
        _ => {}
    })
}

fn collect_cte_refs_in_table_factor(
    factor: &ast::TableFactor,
    target_names: &HashMap<String, usize>,
    shadowed: &mut std::collections::HashSet<String>,
    out: &mut std::collections::BTreeSet<usize>,
) {
    match factor {
        ast::TableFactor::Table { name, args, .. } => {
            if let Some(tf_args) = args {
                for arg in &tf_args.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        collect_cte_refs_in_expr(e, target_names, shadowed, out);
                    }
                }
                return;
            }
            if let Ok((tname, scope)) = relation_name(name)
                && scope != RelationScope::Public
                && !shadowed.contains(&tname)
                && let Some(&idx) = target_names.get(&tname)
            {
                out.insert(idx);
            }
        }
        ast::TableFactor::Derived { subquery, .. } => {
            collect_cte_refs_in_query(subquery, target_names, shadowed, out);
        }
        ast::TableFactor::Function { args, .. } => {
            for arg in args {
                if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                | ast::FunctionArg::Named {
                    arg: ast::FunctionArgExpr::Expr(e),
                    ..
                } = arg
                {
                    collect_cte_refs_in_expr(e, target_names, shadowed, out);
                }
            }
        }
        ast::TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                collect_cte_refs_in_expr(e, target_names, shadowed, out);
            }
        }
        ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_cte_refs_in_table_factor(
                &table_with_joins.relation,
                target_names,
                shadowed,
                out,
            );
            for j in &table_with_joins.joins {
                collect_cte_refs_in_table_factor(&j.relation, target_names, shadowed, out);
            }
        }
        _ => {}
    }
}

fn collect_cte_refs_in_expr(
    root: &AstExpr,
    target_names: &HashMap<String, usize>,
    shadowed: &mut std::collections::HashSet<String>,
    out: &mut std::collections::BTreeSet<usize>,
) {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Subquery(q) | AstExpr::Exists { subquery: q, .. } => {
                collect_cte_refs_in_query(q, target_names, shadowed, out);
            }
            AstExpr::In { expr, target, .. } => {
                stack.push(expr);
                match target {
                    ast::InTarget::Subquery(q) => {
                        collect_cte_refs_in_query(q, target_names, shadowed, out);
                    }
                    ast::InTarget::List(list) => {
                        for item in list {
                            stack.push(item);
                        }
                    }
                    _ => {}
                }
            }
            AstExpr::Function(f) => {
                if let ast::FunctionArguments::Subquery(q) = &f.args {
                    collect_cte_refs_in_query(q, target_names, shadowed, out);
                } else {
                    push_ast_function_children(f, &mut stack);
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
            AstExpr::Array(arr) => {
                for e in &arr.elem {
                    stack.push(e);
                }
            }
            AstExpr::AnyOp { left, right, .. } | AstExpr::AllOp { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            other => push_ast_expr_children(other, &mut stack),
        }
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

/// Resolve the columns of a `SEARCH` or `CYCLE` clause.
fn bind_path_columns(
    cte_name: &str,
    clause: &str,
    names: &[String],
    base_cols: &[ColumnMeta],
) -> Result<Vec<usize>> {
    let mut cols = Vec::with_capacity(names.len());
    for name in names {
        let mut matching = base_cols
            .iter()
            .enumerate()
            .filter(|(_, c)| &c.name == name);
        let Some((idx, _)) = matching.next() else {
            return Err(Error::SqlPlan(format!(
                "{clause} column '{name}' not found in recursive CTE '{cte_name}'"
            )));
        };
        if matching.next().is_some() {
            return Err(Error::SqlPlan(format!(
                "ambiguous {clause} column '{name}' in recursive CTE '{cte_name}'"
            )));
        }
        if cols.contains(&idx) {
            return Err(Error::SqlPlan(format!(
                "{clause} column '{name}' specified more than once"
            )));
        }
        cols.push(idx);
    }
    Ok(cols)
}

fn bind_search_spec(
    cte_name: &str,
    spec: &CteSearchSpec,
    base_cols: &[ColumnMeta],
) -> Result<BoundSearchSpec> {
    let cols = bind_path_columns(cte_name, "SEARCH", &spec.cols, base_cols)?;
    let seq_type = if spec.depth_first {
        let types = cols.iter().map(|&i| Some(base_cols[i].data_type));
        let elem = unify_branch_types(types).ok_or_else(|| {
            Error::SqlPlan(format!(
                "SEARCH DEPTH FIRST columns of recursive CTE '{cte_name}' must have a common type; add an explicit CAST"
            ))
        })?;
        DataType::list_of(elem)?
    } else {
        DataType::Int64
    };
    Ok(BoundSearchSpec {
        cols,
        seq_col: spec.seq_col.clone(),
        seq_type,
    })
}

fn bind_path_spec(
    cte_name: &str,
    search: Option<&CteSearchSpec>,
    cycle: Option<&CteCycleSpec>,
    base_cols: &[ColumnMeta],
) -> Result<Option<BoundPathSpec>> {
    let search = search
        .map(|s| bind_search_spec(cte_name, s, base_cols))
        .transpose()?;
    let cycle = cycle
        .map(|c| bind_cycle_spec(cte_name, c, base_cols))
        .transpose()?;
    if let Some(s) = &search {
        let taken = base_cols.iter().any(|c| c.name == s.seq_col)
            || (cycle.iter()).any(|c| s.seq_col == c.mark_col || s.seq_col == c.path_col);
        if taken {
            return Err(Error::SqlPlan(format!(
                "SEARCH column '{}' conflicts with another column of '{cte_name}'",
                s.seq_col
            )));
        }
    }
    Ok((search.is_some() || cycle.is_some()).then_some(BoundPathSpec { search, cycle }))
}

fn bind_cycle_spec(
    cte_name: &str,
    spec: &CteCycleSpec,
    base_cols: &[ColumnMeta],
) -> Result<BoundCycleSpec> {
    let cols = bind_path_columns(cte_name, "CYCLE", &spec.cols, base_cols)?;
    if spec.mark_col == spec.path_col {
        return Err(Error::SqlPlan(format!(
            "CYCLE mark column '{}' and path column '{}' must be distinct",
            spec.mark_col, spec.path_col
        )));
    }
    for existing in base_cols {
        if existing.name == spec.mark_col {
            return Err(Error::SqlPlan(format!(
                "CYCLE mark column '{}' conflicts with existing column of '{cte_name}'",
                spec.mark_col
            )));
        }
        if existing.name == spec.path_col {
            return Err(Error::SqlPlan(format!(
                "CYCLE path column '{}' conflicts with existing column of '{cte_name}'",
                spec.path_col
            )));
        }
    }
    let path_type = DataType::list_of(match cols.as_slice() {
        [col] => base_cols[*col].data_type,
        _ => DataType::VarChar,
    })?;
    let (mark_val, default_val, mark_type) = match (&spec.mark_val, &spec.default_val) {
        (None, None) => (Value::Bool(true), Value::Bool(false), DataType::Bool),
        (Some(mark_ast), Some(def_ast)) => {
            let mark_expr = bind_expr_no_scope(mark_ast)?;
            let def_expr = bind_expr_no_scope(def_ast)?;
            if mark_expr.has_params() || def_expr.has_params() {
                return Err(Error::SqlPlan(
                    "CYCLE TO / DEFAULT values must be constants without parameters".into(),
                ));
            }
            let raw_mark = eval_expr(&mark_expr, &[], &[])?;
            let raw_def = eval_expr(&def_expr, &[], &[])?;
            if matches!(raw_mark, Value::Null) || matches!(raw_def, Value::Null) {
                return Err(Error::SqlPlan(
                    "CYCLE mark and default values cannot be NULL".into(),
                ));
            }
            let mark_ty =
                unify_branch_types([value_data_type(&raw_mark), value_data_type(&raw_def)])
                    .ok_or_else(|| {
                        Error::SqlPlan(format!(
                            "CYCLE mark value type {} and default value type {} are incompatible",
                            raw_mark.type_name(),
                            raw_def.type_name()
                        ))
                    })?;
            let coerced_mark = coerce_value(raw_mark, mark_ty)?;
            let coerced_def = coerce_value(raw_def, mark_ty)?;
            if matches!(
                crate::sql::expr::sql_compare(&coerced_mark, &coerced_def)?,
                Some(std::cmp::Ordering::Equal)
            ) {
                return Err(Error::SqlPlan(
                    "CYCLE mark and default values must be distinct".into(),
                ));
            }
            (coerced_mark, coerced_def, mark_ty)
        }
        _ => unreachable!("preprocess enforces TO and DEFAULT appear together"),
    };
    Ok(BoundCycleSpec {
        cols,
        mark_col: spec.mark_col.clone(),
        mark_val,
        default_val,
        mark_type,
        path_col: spec.path_col.clone(),
        path_type,
    })
}

fn bind_recursive_group(
    ctx: &mut BinderCtx<'_>,
    comp: &[usize],
    with_ctes: &[ast::Cte],
    cte_names: &[String],
    name_to_idx: &HashMap<String, usize>,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRecursiveGroup> {
    use crate::sql::ir::RecursiveMode;

    let is_mutual = comp.len() > 1;
    let group_idx_set: std::collections::BTreeSet<usize> = comp.iter().copied().collect();
    let member_ids: Vec<CteId> = comp.iter().map(|_| ctx.alloc_cte_id()).collect();
    let group_id_set: std::collections::BTreeSet<CteId> = member_ids.iter().copied().collect();

    struct MemberRaw<'a> {
        id: CteId,
        name: String,
        cte: &'a ast::Cte,
        key_spec: Option<CteKeySpec>,
        cycle_spec: Option<CteCycleSpec>,
        search_spec: Option<CteSearchSpec>,
        anchor_asts: Vec<&'a ast::SetExpr>,
        step_asts: Vec<&'a ast::SetExpr>,
    }

    let mut raw_members: Vec<MemberRaw<'_>> = Vec::with_capacity(comp.len());
    let mut group_quantifier: Option<bool> = None;
    let mut total_anchors = 0usize;

    for (&with_idx, &id) in comp.iter().zip(&member_ids) {
        let cte = &with_ctes[with_idx];
        let cte_name = &cte_names[with_idx];
        let loc = cte.alias.name.span.start;
        let key_spec = ctx.exts.keys.get(&loc).cloned();
        let cycle_spec = ctx.exts.cycles.get(&loc).cloned();
        let search_spec = ctx.exts.searches.get(&loc).cloned();
        if search_spec.is_some() && (is_mutual || key_spec.is_some()) {
            return Err(Error::SqlPlan(format!(
                "SEARCH clause is not supported on recursive CTE '{cte_name}', which {}",
                if is_mutual {
                    "is mutually recursive"
                } else {
                    "has USING KEY"
                }
            )));
        }

        if is_mutual && key_spec.is_some() {
            return Err(Error::SqlPlan(format!(
                "USING KEY is not supported in mutually recursive CTE '{cte_name}'"
            )));
        }
        if is_mutual && cycle_spec.is_some() {
            return Err(Error::SqlPlan(format!(
                "CYCLE clause is not supported on mutually recursive CTE '{cte_name}'"
            )));
        }
        if key_spec.is_some() && cycle_spec.is_some() {
            return Err(Error::SqlPlan(format!(
                "CYCLE clause is not supported with USING KEY on recursive CTE '{cte_name}'"
            )));
        }
        if cte.query.with.is_some() {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' cannot have a nested WITH clause on the recursive union itself"
            )));
        }
        refuse_ignored_clauses(&cte.query)?;
        if cte.query.order_by.is_some() || cte.query.limit_clause.is_some() {
            return Err(Error::SqlPlan(format!(
                "ORDER BY / LIMIT / OFFSET on recursive CTE '{cte_name}' is not supported"
            )));
        }

        let mut branches = Vec::new();
        let mut body = cte.query.body.as_ref();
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
            if key_spec.is_none()
                && group_quantifier
                    .replace(distinct)
                    .is_some_and(|prev| prev != distinct)
            {
                return Err(Error::SqlPlan(
                    "cannot mix UNION and UNION ALL in a recursive CTE or group".into(),
                ));
            }
            branches.push(right.as_ref());
            body = left;
        }
        branches.push(body);
        branches.reverse();

        let mut anchor_asts = Vec::new();
        let mut step_asts = Vec::new();
        for br in branches {
            let mut refs = std::collections::BTreeSet::new();
            let mut shadowed = std::collections::HashSet::new();
            collect_cte_refs_in_set_expr(br, name_to_idx, &mut shadowed, &mut refs);
            if refs.iter().any(|r| group_idx_set.contains(r)) {
                step_asts.push(br);
            } else {
                anchor_asts.push(br);
            }
        }
        if !is_mutual && anchor_asts.is_empty() {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' requires an anchor UNION [ALL] step"
            )));
        }
        if step_asts.is_empty() {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' requires at least one recursive step branch"
            )));
        }
        total_anchors += anchor_asts.len();
        raw_members.push(MemberRaw {
            id,
            name: cte_name.clone(),
            cte,
            key_spec,
            cycle_spec,
            search_spec,
            anchor_asts,
            step_asts,
        });
    }

    if total_anchors == 0 {
        return Err(Error::SqlPlan(
            "recursive group requires at least one anchor branch".into(),
        ));
    }

    // Default quantifier for a mutual group where every member with >1 branch was omitted:
    // if any member had UNION / UNION ALL, use that; otherwise UNION (set semantics).
    let distinct = group_quantifier.unwrap_or(true);

    // Step 1: Bind anchors for every member that has anchor branches and freeze their column types.
    let mut bound_anchors: Vec<Vec<BoundSetExpr>> = vec![Vec::new(); raw_members.len()];
    let mut frozen_base_cols: Vec<Option<Vec<ColumnMeta>>> = vec![None; raw_members.len()];
    let mut modes: Vec<Option<RecursiveMode>> = vec![None; raw_members.len()];
    let mut bound_paths: Vec<Option<BoundPathSpec>> = vec![None; raw_members.len()];

    for (mi, rm) in raw_members.iter().enumerate() {
        if rm.anchor_asts.is_empty() {
            continue;
        }
        let mut anchors = Vec::with_capacity(rm.anchor_asts.len());
        for anchor_ast in &rm.anchor_asts {
            anchors.push(bind_set_expr(ctx, anchor_ast, outer_scopes)?);
        }
        let (mut cols, untyped) = unify_branch_metadata(&anchors, &rm.name)?;
        apply_cte_column_aliases(&rm.name, &rm.cte.alias.columns, &mut cols)?;
        for (i, (&is_untyped, col)) in untyped.iter().zip(cols.iter()).enumerate() {
            if is_untyped {
                return Err(Error::SqlPlan(format!(
                    "recursive CTE '{}' column {} ('{}') has an untyped NULL or parameter in the anchor term; add an explicit CAST",
                    rm.name,
                    i + 1,
                    col.name
                )));
            }
        }
        let mode = build_member_mode(rm.key_spec.as_ref(), &cols, distinct)?;
        let path = bind_path_spec(
            &rm.name,
            rm.search_spec.as_ref(),
            rm.cycle_spec.as_ref(),
            &cols,
        )?;
        let feedback_cols = cols
            .iter()
            .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, true))
            .collect();
        ctx.cte_scopes.last_mut().unwrap().insert(
            rm.name.clone(),
            CteEntry::SelfRef {
                id: rm.id,
                columns: feedback_cols,
                keyed: mode.is_keyed(),
            },
        );
        bound_anchors[mi] = anchors;
        frozen_base_cols[mi] = Some(cols);
        modes[mi] = Some(mode);
        bound_paths[mi] = path;
    }

    // Step 2: Iteratively resolve types for mutual-recursion members without anchors by binding
    // any step branch whose group references are all already frozen.
    let mut frozen_with_indices: std::collections::BTreeSet<usize> = comp
        .iter()
        .enumerate()
        .filter_map(|(mi, &with_idx)| frozen_base_cols[mi].is_some().then_some(with_idx))
        .collect();
    loop {
        let mut progress = false;
        for (mi, rm) in raw_members.iter().enumerate() {
            if frozen_base_cols[mi].is_some() {
                continue;
            }
            let mut ready_branches = Vec::new();
            for step_ast in &rm.step_asts {
                let mut refs = std::collections::BTreeSet::new();
                let mut shadowed = std::collections::HashSet::new();
                collect_cte_refs_in_set_expr(step_ast, name_to_idx, &mut shadowed, &mut refs);
                let all_group_refs_frozen = refs
                    .iter()
                    .filter(|r| group_idx_set.contains(r))
                    .all(|r| frozen_with_indices.contains(r));
                if all_group_refs_frozen {
                    ready_branches.push(bind_set_expr(ctx, step_ast, outer_scopes)?);
                }
            }
            if ready_branches.is_empty() {
                continue;
            }
            let (mut cols, untyped) = unify_branch_metadata(&ready_branches, &rm.name)?;
            apply_cte_column_aliases(&rm.name, &rm.cte.alias.columns, &mut cols)?;
            for (i, (&is_untyped, col)) in untyped.iter().zip(cols.iter()).enumerate() {
                if is_untyped {
                    return Err(Error::SqlPlan(format!(
                        "recursive CTE '{}' column {} ('{}') has an untyped NULL or parameter; add an explicit CAST",
                        rm.name,
                        i + 1,
                        col.name
                    )));
                }
            }
            let mode = RecursiveMode::Fixpoint { distinct };
            let feedback_cols = cols
                .iter()
                .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, true))
                .collect();
            ctx.cte_scopes.last_mut().unwrap().insert(
                rm.name.clone(),
                CteEntry::SelfRef {
                    id: rm.id,
                    columns: feedback_cols,
                    keyed: false,
                },
            );
            frozen_base_cols[mi] = Some(cols);
            modes[mi] = Some(mode);
            frozen_with_indices.insert(comp[mi]);
            progress = true;
        }
        if !progress {
            break;
        }
    }

    for (mi, rm) in raw_members.iter().enumerate() {
        if frozen_base_cols[mi].is_none() {
            return Err(Error::SqlPlan(format!(
                "cannot infer column types for mutually recursive CTE '{}' without an anchor term",
                rm.name
            )));
        }
    }

    // Step 3: Bind and validate every step branch for every member in the group.
    let mut members = Vec::with_capacity(raw_members.len());
    for (mi, rm) in raw_members.into_iter().enumerate() {
        let base_cols = frozen_base_cols[mi].take().unwrap();
        let mode = modes[mi].take().unwrap();
        let path = bound_paths[mi].take();
        let anchors = std::mem::take(&mut bound_anchors[mi]);
        let mut output_columns = base_cols.clone();
        let mut bound_steps = Vec::with_capacity(rm.step_asts.len());

        for step_ast in rm.step_asts {
            let mut branch = bind_set_expr(ctx, step_ast, outer_scopes)?;
            if !mode.is_keyed() {
                let ref_count = validate_recursive_step_set_expr(
                    &mut branch,
                    &group_id_set,
                    &rm.name,
                    distinct,
                )?;
                if ref_count == 0 {
                    return Err(Error::SqlPlan(format!(
                        "recursive step branch of '{}' must reference a recursive group member",
                        rm.name
                    )));
                }
                if !distinct && ref_count > 1 {
                    return Err(Error::SqlPlan(format!(
                        "non-linear recursion in '{}' is not supported under UNION ALL",
                        rm.name
                    )));
                }
                if path.is_some() && ref_count > 1 {
                    return Err(Error::SqlPlan(format!(
                        "SEARCH / CYCLE clause is not supported on non-linear recursive CTE '{}'",
                        rm.name
                    )));
                }
            }
            if branch.output_columns().len() != base_cols.len() {
                return Err(Error::SqlPlan(format!(
                    "recursive CTE '{}' branches must have the same number of columns",
                    rm.name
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
                        "recursive CTE '{}' column {} ('{}') freezes type {} and cannot losslessly coerce recursive term type {}; add an explicit CAST",
                        rm.name,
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

        if let Some(path) = &path {
            output_columns.extend(path.columns());
        }

        members.push(BoundRecursiveMember {
            id: rm.id,
            name: rm.name,
            mode,
            anchors,
            steps: bound_steps,
            path,
            output_columns,
        });
    }

    // Step 4: Expose all completed group members in the enclosing CTE scope.
    for m in &members {
        ctx.cte_scopes.last_mut().unwrap().insert(
            m.name.clone(),
            CteEntry::Defined {
                id: m.id,
                columns: m.output_columns.clone(),
            },
        );
    }

    Ok(BoundRecursiveGroup { members })
}

fn unify_branch_metadata(
    branches: &[BoundSetExpr],
    cte_name: &str,
) -> Result<(Vec<ColumnMeta>, Vec<bool>)> {
    let first = branches
        .first()
        .ok_or_else(|| Error::SqlPlan(format!("recursive CTE '{cte_name}' has no branches")))?;
    let mut cols = first.output_columns().to_vec();
    let mut untyped = set_expr_untyped_nulls(first);
    for br in &branches[1..] {
        let br_cols = br.output_columns();
        if br_cols.len() != cols.len() {
            return Err(Error::SqlPlan(format!(
                "recursive CTE '{cte_name}' branches must have the same number of columns ({} vs {})",
                cols.len(),
                br_cols.len()
            )));
        }
        let br_untyped = set_expr_untyped_nulls(br);
        for i in 0..cols.len() {
            let ty = unify_column_types(
                cols[i].data_type,
                untyped[i],
                br_cols[i].data_type,
                br_untyped[i],
                &format!("recursive CTE '{cte_name}' column {}", i + 1),
            )?;
            cols[i].data_type = ty;
            cols[i].nullable |= br_cols[i].nullable;
            untyped[i] &= br_untyped[i];
        }
    }
    Ok((cols, untyped))
}

fn build_member_mode(
    key: Option<&CteKeySpec>,
    anchor_cols: &[ColumnMeta],
    distinct: bool,
) -> Result<crate::sql::ir::RecursiveMode> {
    if let Some(key) = key {
        let mut key_col_indices = Vec::new();
        for name in &key.key_cols {
            let mut matching = anchor_cols
                .iter()
                .enumerate()
                .filter(|(_, c)| &c.name == name);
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
        Ok(crate::sql::ir::RecursiveMode::Keyed {
            key_col_indices,
            keep_unchanged: key.keep_unchanged,
        })
    } else {
        Ok(crate::sql::ir::RecursiveMode::Fixpoint { distinct })
    }
}

fn expr_refs_recursive_group(
    expr: &HirExpr,
    group_ids: &std::collections::BTreeSet<CteId>,
) -> bool {
    match expr {
        HirExpr::ColumnRef { .. }
        | HirExpr::Param { .. }
        | HirExpr::Literal(_)
        | HirExpr::Duration(_) => false,
        HirExpr::Unary { expr, .. }
        | HirExpr::IsNull(expr)
        | HirExpr::IsNotNull(expr)
        | HirExpr::Cast { expr, .. } => expr_refs_recursive_group(expr, group_ids),
        HirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => collect_hir_chain(left, right, *op)
            .into_iter()
            .any(|e| expr_refs_recursive_group(e, group_ids)),
        HirExpr::Binary { left, right, .. } => {
            expr_refs_recursive_group(left, group_ids)
                || expr_refs_recursive_group(right, group_ids)
        }
        HirExpr::Between {
            expr, low, high, ..
        } => {
            expr_refs_recursive_group(expr, group_ids)
                || expr_refs_recursive_group(low, group_ids)
                || expr_refs_recursive_group(high, group_ids)
        }
        HirExpr::InList { expr, list, .. } => {
            expr_refs_recursive_group(expr, group_ids)
                || list.iter().any(|e| expr_refs_recursive_group(e, group_ids))
        }
        HirExpr::Like { expr, pattern, .. } => {
            expr_refs_recursive_group(expr, group_ids)
                || expr_refs_recursive_group(pattern, group_ids)
        }
        HirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
                || when_then.iter().any(|(w, t)| {
                    expr_refs_recursive_group(w, group_ids)
                        || expr_refs_recursive_group(t, group_ids)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
        }
        HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
            args.iter().any(|a| expr_refs_recursive_group(a, group_ids))
        }
        HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
            query_refs_recursive_group(q, group_ids)
        }
        HirExpr::InSubquery {
            exprs, subquery, ..
        } => {
            exprs
                .iter()
                .any(|e| expr_refs_recursive_group(e, group_ids))
                || query_refs_recursive_group(subquery, group_ids)
        }
        HirExpr::Window(w) => {
            w.args
                .iter()
                .any(|a| expr_refs_recursive_group(a, group_ids))
                || w.partition_by
                    .iter()
                    .any(|p| expr_refs_recursive_group(p, group_ids))
                || w.order_by
                    .iter()
                    .any(|o| expr_refs_recursive_group(&o.expr, group_ids))
        }
    }
}

fn cte_refs_recursive_group(cte: &BoundCte, group_ids: &std::collections::BTreeSet<CteId>) -> bool {
    match cte {
        BoundCte::NonRecursive { query, .. } => query_refs_recursive_group(query, group_ids),
        BoundCte::RecursiveGroup(group) => group.members.iter().any(|m| {
            m.anchors
                .iter()
                .any(|a| set_expr_refs_recursive_group(a, group_ids))
                || m.steps
                    .iter()
                    .any(|s| set_expr_refs_recursive_group(s, group_ids))
        }),
    }
}

fn query_refs_recursive_group(
    q: &BoundQuery,
    group_ids: &std::collections::BTreeSet<CteId>,
) -> bool {
    q.ctes
        .iter()
        .any(|c| cte_refs_recursive_group(c, group_ids))
        || set_expr_refs_recursive_group(&q.body, group_ids)
        || q.order_by
            .iter()
            .any(|o| expr_refs_recursive_group(&o.expr, group_ids))
}

fn set_expr_refs_recursive_group(
    se: &BoundSetExpr,
    group_ids: &std::collections::BTreeSet<CteId>,
) -> bool {
    match se {
        BoundSetExpr::Select(sel) => {
            if let Some(ref from) = sel.from {
                for rel in from.relations() {
                    match &rel.source {
                        BoundSource::RecursiveSelf(id) | BoundSource::RecursiveState(id)
                            if group_ids.contains(id) =>
                        {
                            return true;
                        }
                        BoundSource::Derived(sub) if query_refs_recursive_group(sub, group_ids) => {
                            return true;
                        }
                        BoundSource::TableFunc { args, .. }
                            if args.iter().any(|e| expr_refs_recursive_group(e, group_ids)) =>
                        {
                            return true;
                        }
                        _ => {}
                    }
                }
                for j in &from.joins {
                    if j.on
                        .as_ref()
                        .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
                    {
                        return true;
                    }
                }
            }
            sel.filter
                .as_ref()
                .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
                || sel
                    .group_by
                    .iter()
                    .any(|e| expr_refs_recursive_group(e, group_ids))
                || sel.aggregates.iter().any(|a| {
                    a.args
                        .iter()
                        .any(|e| expr_refs_recursive_group(e, group_ids))
                        || a.order_by
                            .iter()
                            .any(|o| expr_refs_recursive_group(&o.expr, group_ids))
                        || a.filter
                            .as_ref()
                            .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
                })
                || sel
                    .having
                    .as_ref()
                    .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
                || sel
                    .select_exprs
                    .iter()
                    .any(|e| expr_refs_recursive_group(e, group_ids))
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            set_expr_refs_recursive_group(left, group_ids)
                || set_expr_refs_recursive_group(right, group_ids)
        }
        BoundSetExpr::Values { rows, .. } => rows
            .iter()
            .any(|r| r.iter().any(|e| expr_refs_recursive_group(e, group_ids))),
        BoundSetExpr::Query(q) => query_refs_recursive_group(q, group_ids),
    }
}

/// Validate that every node on the feedback path of `group_ids` is monotone (positive),
/// returning the total number of `BoundSource::RecursiveSelf(id ∈ group_ids)` occurrences found.
fn validate_recursive_step_query(
    q: &mut BoundQuery,
    group_ids: &std::collections::BTreeSet<CteId>,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    for c in &q.ctes {
        if cte_refs_recursive_group(c, group_ids) {
            return Err(Error::SqlPlan(format!(
                "nested CTE cannot reference enclosing recursive CTE '{cte_name}'"
            )));
        }
    }
    for o in &q.order_by {
        if expr_refs_recursive_group(&o.expr, group_ids) {
            return Err(Error::SqlPlan(format!(
                "recursive self-reference '{cte_name}' is not supported inside ORDER BY"
            )));
        }
    }
    let count = validate_recursive_step_set_expr(&mut q.body, group_ids, cte_name, distinct)?;
    if count > 0 && (!q.order_by.is_empty() || q.limit.is_some() || q.offset.is_some()) {
        return Err(Error::SqlPlan(format!(
            "ORDER BY / LIMIT / OFFSET is not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
        )));
    }
    Ok(count)
}

fn validate_recursive_step_set_expr(
    se: &mut BoundSetExpr,
    group_ids: &std::collections::BTreeSet<CteId>,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    match se {
        BoundSetExpr::Values { rows, .. } => {
            for r in rows {
                for e in r {
                    if expr_refs_recursive_group(e, group_ids) {
                        return Err(Error::SqlPlan(format!(
                            "recursive self-reference '{cte_name}' is not supported inside VALUES"
                        )));
                    }
                }
            }
            Ok(0)
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            if set_expr_refs_recursive_group(left, group_ids)
                || set_expr_refs_recursive_group(right, group_ids)
            {
                return Err(Error::SqlPlan(format!(
                    "set operations (UNION / INTERSECT / EXCEPT) are not supported on the recursive feedback path of '{cte_name}'; use USING KEY"
                )));
            }
            Ok(0)
        }
        BoundSetExpr::Query(q) => validate_recursive_step_query(q, group_ids, cte_name, distinct),
        BoundSetExpr::Select(sel) => {
            validate_recursive_step_select(sel, group_ids, cte_name, distinct)
        }
    }
}

fn validate_recursive_step_select(
    sel: &mut BoundSelect,
    group_ids: &std::collections::BTreeSet<CteId>,
    cte_name: &str,
    distinct: bool,
) -> Result<usize> {
    // Reject any recursive group reference nested inside expression subqueries (EXISTS / IN / scalar).
    let expr_has_self = sel
        .filter
        .as_ref()
        .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
        || sel
            .group_by
            .iter()
            .any(|e| expr_refs_recursive_group(e, group_ids))
        || sel.aggregates.iter().any(|a| {
            a.args
                .iter()
                .any(|e| expr_refs_recursive_group(e, group_ids))
                || a.order_by
                    .iter()
                    .any(|o| expr_refs_recursive_group(&o.expr, group_ids))
                || a.filter
                    .as_ref()
                    .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
        })
        || sel
            .having
            .as_ref()
            .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
        || sel
            .select_exprs
            .iter()
            .any(|e| expr_refs_recursive_group(e, group_ids))
        || sel.from.as_ref().is_some_and(|f| {
            f.joins.iter().any(|j| {
                j.on.as_ref()
                    .is_some_and(|e| expr_refs_recursive_group(e, group_ids))
            })
        });
    if expr_has_self {
        return Err(Error::SqlPlan(format!(
            "recursive group reference in '{cte_name}' is not supported inside a subquery"
        )));
    }

    let Some(ref mut from) = sel.from else {
        return Ok(0);
    };

    let check_rel = |rel: &mut BoundRelation| -> Result<usize> {
        match &mut rel.source {
            BoundSource::RecursiveSelf(id) if group_ids.contains(id) => Ok(1),
            BoundSource::Derived(sub) => {
                validate_recursive_step_query(sub, group_ids, cte_name, distinct)
            }
            BoundSource::TableFunc { args, .. } => {
                if args.iter().any(|e| expr_refs_recursive_group(e, group_ids)) {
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
        // A derived right input (including a lateral input) may depend on outer
        // columns without naming any member of the recursive group.
        let preserved = j.kind == JoinKind::Left && !j.right_outer && rhs_self == 0;
        if touches_self && !preserved && !matches!(j.kind, JoinKind::Inner | JoinKind::Cross) {
            return Err(Error::SqlPlan(format!(
                "{:?} JOIN cannot null-extend recursive input '{cte_name}'",
                j.kind
            )));
        }
        total_self += rhs_self;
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

/// Refuse what the parser reads and nobody looks at. Without it, the result would be another one.
fn refuse_ignored_clauses(query: &ast::Query) -> Result<()> {
    let clause = if query.fetch.is_some() {
        "FETCH FIRST (use LIMIT)"
    } else if !query.locks.is_empty() {
        "FOR UPDATE and FOR SHARE"
    } else if query.for_clause.is_some() {
        "FOR XML, FOR JSON and FOR BROWSE"
    } else if query.settings.is_some() {
        "SETTINGS"
    } else if query.format_clause.is_some() {
        "FORMAT"
    } else if !query.pipe_operators.is_empty() {
        "|>"
    } else {
        return Ok(());
    };
    Err(Error::SqlPlan(format!("not supported: {clause}")))
}

/// [`refuse_ignored_clauses`] for a single `SELECT`.
fn refuse_ignored_select_clauses(select: &ast::Select) -> Result<()> {
    let clause = if select.qualify.is_some() {
        "QUALIFY (filter the window function in an outer query)"
    } else if select.top.is_some() {
        "TOP (use LIMIT)"
    } else if !select.connect_by.is_empty() {
        "CONNECT BY (use WITH RECURSIVE)"
    } else if !select.lateral_views.is_empty() {
        "LATERAL VIEW"
    } else if select.prewhere.is_some() {
        "PREWHERE"
    } else if !(select.cluster_by.is_empty()
        && select.distribute_by.is_empty()
        && select.sort_by.is_empty())
    {
        "CLUSTER BY, DISTRIBUTE BY and SORT BY"
    } else if select.exclude.is_some() {
        "EXCLUDE"
    } else if select.value_table_mode.is_some() {
        "SELECT AS STRUCT and SELECT AS VALUE"
    } else if select.select_modifiers.is_some() {
        "a modifier after SELECT"
    } else {
        return Ok(());
    };
    Err(Error::SqlPlan(format!("not supported: {clause}")))
}

/// Whether a key of `ORDER BY` is ascending.
pub(super) fn is_ascending(key: &ast::OrderByExpr) -> Result<bool> {
    match &key.options.sort {
        None | Some(ast::OrderBySort::Asc) => Ok(true),
        Some(ast::OrderBySort::Desc) => Ok(false),
        Some(ast::OrderBySort::Using(operator)) => Err(Error::SqlPlan(format!(
            "ORDER BY ... USING {operator} is not supported (use ASC or DESC)"
        ))),
    }
}

fn bind_query_body_and_tail(
    ctx: &mut BinderCtx<'_>,
    query: &ast::Query,
    ctes: Vec<BoundCte>,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    refuse_ignored_clauses(query)?;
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
            let bound_ob = bind_output_only_order_by(ctx, order_by_asts, &out_cols)?;
            (bound_body, bound_ob, out_cols)
        }
    };

    let (limit, offset) = match &query.limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset { limit, offset, .. }) => {
            let mut bind = |count, label| bind_row_count(ctx, count, label);
            let lim = limit.as_ref().map(|l| bind(l, "LIMIT")).transpose()?;
            let off = (offset.as_ref())
                .map(|o| bind(&o.value, "OFFSET"))
                .transpose()?;
            (lim, off)
        }
        Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (
            Some(bind_row_count(ctx, limit, "LIMIT")?),
            Some(bind_row_count(ctx, offset, "OFFSET")?),
        ),
    };

    Ok(BoundQuery {
        bindings: None,
        expanded_view: None,
        ctes,
        body: bound_body,
        order_by,
        limit,
        offset,
        output_columns,
    })
}

/// Bind the expression of a `LIMIT` or `OFFSET`. Its value is checked when the query runs, but if it
/// depends on a declared parameter type, its type is known already.
fn bind_row_count(ctx: &mut BinderCtx<'_>, count: &AstExpr, label: &str) -> Result<HirExpr> {
    let bound = bind_hir_expr(ctx, count, &Scope::empty(), &[], ExprFlags::SCALAR_ONLY)?;
    if matches!(ctx.parameters, Some(DeclaredParams::Types(_)))
        && bound.to_bound_expr()?.has_params()
    {
        let data_type = bound.inferred_type();
        if !data_type.is_some_and(is_bitwise_integer) {
            return Err(Error::SqlPlan(format!(
                "{label} must be an integer, got {}",
                data_type.map_or("an unknown type", |ty| ty.name())
            )));
        }
    }
    Ok(bound)
}

fn bind_output_only_order_by(
    ctx: &mut BinderCtx<'_>,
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
                hidden: false,
            })
            .collect(),
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    };
    let out_scope = Scope::from_single(&synthetic_rel);
    let mut order_by = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        let asc = is_ascending(oe)?;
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
            bind_hir_expr(ctx, &oe.expr, &out_scope, &[], ExprFlags::SCALAR_ONLY)?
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
                ast::SetQuantifier::All => true,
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
                    col_nullable[i] |= inferred.is_none() || empty_scope.hir_expr_is_nullable(&b);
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

#[doc(hidden)]
pub fn set_expr_untyped_nulls(expr: &BoundSetExpr) -> Vec<bool> {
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
    select: &ast::Select,
    order_by_asts: &[ast::OrderByExpr],
    outer_scopes: &[&Scope<'_>],
) -> Result<(BoundSelect, Vec<HirOrderBy>)> {
    ctx.named_windows
        .push(resolve_named_windows(&select.named_window)?);
    let result = bind_select_inner(ctx, select, order_by_asts, outer_scopes);
    ctx.named_windows.pop();
    result
}

fn bind_select_inner(
    ctx: &mut BinderCtx<'_>,
    select: &ast::Select,
    order_by_asts: &[ast::OrderByExpr],
    outer_scopes: &[&Scope<'_>],
) -> Result<(BoundSelect, Vec<HirOrderBy>)> {
    if select.into.is_some() {
        return Err(Error::SqlPlan(
            "SELECT ... INTO is only allowed in a top-level SELECT".into(),
        ));
    }
    refuse_ignored_select_clauses(select)?;
    let mut distinct_on_asts: &[AstExpr] = &[];
    let distinct = match &select.distinct {
        None => false,
        Some(ast::Distinct::Distinct) => true,
        Some(ast::Distinct::On(keys)) => {
            if keys.is_empty() {
                return Err(Error::SqlPlan(
                    "DISTINCT ON requires at least one expression".into(),
                ));
            }
            distinct_on_asts = keys;
            false
        }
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
        Some(f) => Scope::of_from(f),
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
    let mut group_by: Vec<HirExpr> = Vec::with_capacity(group_by_asts.len());
    for g in group_by_asts {
        let key = bind_hir_expr(ctx, g, &scope, outer_scopes, ExprFlags::SCALAR_ONLY)?;
        // In `GROUP BY x, x`, the second key changes nothing, and a plan has each column once.
        if !group_by.contains(&key) {
            group_by.push(key);
        }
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
    for key in distinct_on_asts {
        check_ast_expr_budget(key)?;
    }
    let window_exprs = select.named_window.iter().flat_map(|def| match &def.1 {
        ast::NamedWindowExpr::WindowSpec(spec) => spec
            .partition_by
            .iter()
            .chain(spec.order_by.iter().map(|o| &o.expr))
            .collect(),
        ast::NamedWindowExpr::NamedWindow(_) => Vec::new(),
    });
    let mut window_has_aggregate = false;
    for e in window_exprs {
        check_ast_expr_budget(e)?;
        window_has_aggregate |= expr_contains_aggregate(e);
    }

    // Detect if this is an aggregate/grouped query (excluding windowed aggregates like `SUM(x) OVER (...)`).
    let has_aggregates = select.having.is_some()
        || window_has_aggregate
        || distinct_on_asts.iter().any(expr_contains_aggregate)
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
                if bound_from.is_none() {
                    return Err(Error::SqlPlan("SELECT * requires a FROM clause".into()));
                }
                for (meta, value) in scope.star_columns(None) {
                    output_columns.push(meta);
                    select_exprs.push(value);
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
                for (index, c) in rel.user_slots() {
                    output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    select_exprs.push(HirExpr::ColumnRef {
                        depth: 0,
                        index,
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

    // Bind ORDER BY and DISTINCT ON: every item resolves to a slot in `select_exprs`
    // (appending hidden keys when not DISTINCT and not already projected).
    let mut bind_key = |ctx: &mut BinderCtx<'_>, e: &AstExpr| -> Result<(usize, HirExpr)> {
        let output_pos = match try_order_by_ordinal(e, output_columns.len())? {
            Some(pos) => Some(pos),
            None => try_order_by_alias(e, &output_columns),
        };
        let (index, name, data_type) = if let Some(pos) = output_pos {
            let meta = &output_columns[pos];
            (pos, meta.name.clone(), meta.data_type)
        } else {
            let expr = if is_grouped {
                bind_post_agg_expr(
                    ctx,
                    e,
                    &scope,
                    outer_scopes,
                    &group_by,
                    &mut aggregates,
                    true,
                )?
            } else {
                bind_hir_expr(ctx, e, &scope, outer_scopes, ExprFlags::SELECT)?
            };
            match select_exprs.iter().position(|selected| selected == &expr) {
                Some(pos) if pos < output_columns.len() => {
                    let meta = &output_columns[pos];
                    (pos, meta.name.clone(), meta.data_type)
                }
                _ if distinct => {
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY expression '{e}' must appear in SELECT DISTINCT list"
                    )));
                }
                existing => {
                    let data_type = expr.inferred_type().unwrap_or(DataType::VarChar);
                    let index = existing.unwrap_or(select_exprs.len());
                    if existing.is_none() {
                        select_exprs.push(expr);
                    }
                    (index, e.to_string(), data_type)
                }
            }
        };
        Ok((
            index,
            HirExpr::ColumnRef {
                depth: 0,
                index,
                name,
                data_type,
            },
        ))
    };

    let mut order_by = Vec::with_capacity(order_by_asts.len());
    let mut order_slots = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        let asc = is_ascending(oe)?;
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);
        let (index, expr) = bind_key(ctx, &oe.expr)?;
        order_slots.push((index, asc, nulls_first));
        order_by.push(HirOrderBy {
            expr,
            asc,
            nulls_first,
        });
    }

    let distinct_on = if distinct_on_asts.is_empty() {
        None
    } else {
        let mut keys = Vec::with_capacity(distinct_on_asts.len());
        for e in distinct_on_asts {
            let (index, _) = bind_key(ctx, e)?;
            if !keys.contains(&index) {
                keys.push(index);
            }
        }
        // The first ORDER BY items must be the DISTINCT ON keys, in any order. Otherwise the
        // rows of one key would not be adjacent in the requested order.
        let mut leading = std::collections::BTreeSet::new();
        for (index, ..) in &order_slots {
            if keys.contains(index) {
                leading.insert(*index);
            } else if leading.len() < keys.len() {
                return Err(Error::SqlPlan(
                    "SELECT DISTINCT ON expressions must match initial ORDER BY expressions".into(),
                ));
            } else {
                break;
            }
        }
        // Rows that ORDER BY leaves tied are told apart by the selected columns, so the
        // surviving row does not depend on the thread count or batch size.
        let mut order = order_slots;
        for index in 0..output_columns.len() {
            if !keys.contains(&index) && order.iter().all(|(i, ..)| *i != index) {
                order.push((index, true, false));
            }
        }
        Some(BoundDistinctOn { keys, order })
    };

    Ok((
        BoundSelect {
            from: bound_from,
            filter,
            distinct,
            distinct_on,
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

#[doc(hidden)]
pub fn bind_from_clauses(
    ctx: &mut BinderCtx<'_>,
    from: &[ast::TableWithJoins],
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundFrom> {
    let mut from_iter = from.iter();
    let first = from_iter.next().expect("non-empty FROM list");
    let base = bind_table_factor_query(ctx, &first.relation, 0, outer_scopes)?;
    let mut next_offset = base.width;
    let mut out = BoundFrom::new(base);

    for j in &first.joins {
        let left_width = next_offset;
        let (kind, right_outer, constraint, match_cond_ast) = match &j.join_operator {
            ast::JoinOperator::Inner(c) | ast::JoinOperator::Join(c) => {
                (JoinKind::Inner, false, Some(c), None)
            }
            ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => {
                (JoinKind::Left, false, Some(c), None)
            }
            ast::JoinOperator::Right(c) | ast::JoinOperator::RightOuter(c) => {
                (JoinKind::Left, true, Some(c), None)
            }
            ast::JoinOperator::FullOuter(c) => (JoinKind::Full, false, Some(c), None),
            ast::JoinOperator::CrossJoin(ast::JoinConstraint::None) => {
                (JoinKind::Cross, false, None, None)
            }
            ast::JoinOperator::AsOf {
                match_condition,
                constraint,
            } => (
                JoinKind::Asof,
                false,
                Some(constraint),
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
        let mut right = bind_join_right(
            ctx,
            &out,
            &j.relation,
            next_offset,
            is_lateral,
            outer_scopes,
        )?;
        next_offset += right.width;
        let asof_match = if let Some(mc_ast) = match_cond_ast {
            let join_scope = Scope::of_join(&out, &right);
            let mc_hir = bind_hir_expr(ctx, mc_ast, &join_scope, outer_scopes, ExprFlags::FILTER)?;
            Some(validate_asof_match_condition(mc_hir, left_width)?)
        } else {
            None
        };
        let mut merge = None;
        let on = match constraint {
            // The keys are optional for `ASOF JOIN`. The comparison is in its `MATCH_CONDITION`.
            None | Some(ast::JoinConstraint::None)
                if matches!(kind, JoinKind::Cross | JoinKind::Asof) =>
            {
                None
            }
            None | Some(ast::JoinConstraint::None) => {
                return Err(Error::SqlPlan(
                    "a JOIN needs ON, USING (...) or NATURAL. Use CROSS JOIN for all pairs".into(),
                ));
            }
            Some(ast::JoinConstraint::On(e)) => {
                let join_scope = Scope::of_join(&out, &right);
                Some(bind_hir_expr(
                    ctx,
                    e,
                    &join_scope,
                    outer_scopes,
                    ExprFlags::FILTER,
                )?)
            }
            Some(ast::JoinConstraint::Using(cols)) => {
                let mut names = Vec::with_capacity(cols.len());
                for col in cols {
                    let name = normalize_object_name(col)?;
                    if names.contains(&name) {
                        return Err(Error::SqlPlan(format!(
                            "column name '{name}' appears more than once in USING clause"
                        )));
                    }
                    names.push(name);
                }
                let (on, state) = merge_join_columns(&out, &right, &names, kind, right_outer)?;
                merge = Some(state);
                on
            }
            Some(ast::JoinConstraint::Natural) => {
                let names: Vec<String> = Scope::of_from(&out)
                    .star_columns(None)
                    .into_iter()
                    .map(|(meta, _)| meta.name)
                    .filter(|name| right.user_slots().any(|(_, c)| c.name == *name))
                    .collect();
                let (on, state) = merge_join_columns(&out, &right, &names, kind, right_outer)?;
                merge = Some(state);
                on
            }
            Some(other) => {
                return Err(Error::SqlPlan(format!(
                    "unsupported JOIN constraint (use ON, USING (...) or NATURAL): {other:?}"
                )));
            }
        };
        if kind == JoinKind::Asof
            && let Some(ref on_hir) = on
        {
            validate_asof_on_clause(on_hir, left_width)?;
        }
        if right_outer || kind == JoinKind::Full {
            for column in &mut out.base.columns {
                column.nullable = true;
            }
            for prev in &mut out.joins {
                for column in &mut prev.right.columns {
                    column.nullable = true;
                }
            }
            for column in &mut out.merged {
                column.nullable = true;
            }
        }
        if (!right_outer && kind == JoinKind::Left)
            || matches!(kind, JoinKind::Full | JoinKind::Asof)
        {
            for column in &mut right.columns {
                column.nullable = true;
            }
        }
        match merge {
            Some(merge) => {
                for (pos, column) in merge.columns {
                    match pos {
                        Some(pos) => out.merged[pos] = column,
                        None => out.merged.push(column),
                    }
                }
                out.star = Some(merge.star);
            }
            None => extend_star(&mut out, &right),
        }
        out.joins.push(BoundJoin {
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
        let right = bind_join_right(
            ctx,
            &out,
            &extra.relation,
            next_offset,
            is_lateral,
            outer_scopes,
        )?;
        next_offset += right.width;
        extend_star(&mut out, &right);
        out.joins.push(BoundJoin {
            kind: JoinKind::Cross,
            right_outer: false,
            is_lateral,
            right,
            on: None,
            asof_match: None,
        });
    }

    Ok(out)
}

fn bind_join_right(
    ctx: &mut BinderCtx<'_>,
    left: &BoundFrom,
    factor: &ast::TableFactor,
    offset: usize,
    is_lateral: bool,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    if !is_lateral {
        return bind_table_factor_query(ctx, factor, offset, outer_scopes);
    }
    let left_scope = Scope::of_from(left);
    let mut lateral_outers = outer_scopes.to_vec();
    lateral_outers.push(&left_scope);
    bind_table_factor_query(ctx, factor, offset, &lateral_outers)
}

fn extend_star(from: &mut BoundFrom, right: &BoundRelation) {
    if let Some(star) = &mut from.star {
        star.extend(right.user_slots().map(|(index, _)| StarItem::Slot(index)));
    }
}

/// The effect of `USING` / `NATURAL` on [`BoundFrom::merged`] and [`BoundFrom::star`].
struct JoinMerge {
    /// Merged columns, with the position of the earlier merge each one replaces.
    columns: Vec<(Option<usize>, MergedColumn)>,
    star: Vec<StarItem>,
}

/// Merge the columns `names` of both join sides. Returns the join condition and the new
/// column layout: merged columns, then the other left columns, then the other right columns.
fn merge_join_columns(
    left: &BoundFrom,
    right: &BoundRelation,
    names: &[String],
    kind: JoinKind,
    right_outer: bool,
) -> Result<(Option<HirExpr>, JoinMerge)> {
    let left_scope = Scope::of_from(left);
    let mut conditions = Vec::with_capacity(names.len());
    let mut columns = Vec::with_capacity(names.len());
    let mut taken = Vec::with_capacity(names.len() * 2);
    let mut star = Vec::new();
    let mut next_pos = left.merged.len();
    for name in names {
        let context = |e: Error| match e {
            Error::SqlPlan(msg) => {
                Error::SqlPlan(format!("{msg} on the left side of JOIN ... USING"))
            }
            e => e,
        };
        let (pos, l) = match left_scope.resolve_unqualified(name).map_err(context)? {
            ResolvedColumn::Slot(index, c) => {
                taken.push(StarItem::Slot(index));
                let column = MergedColumn {
                    name: name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    sources: vec![(index, c.data_type)],
                    hides: vec![index],
                };
                (None, column)
            }
            ResolvedColumn::Merged(pos, m) => {
                taken.push(StarItem::Merged(pos));
                (Some(pos), m.clone())
            }
        };
        let mut matches = right.user_slots().filter(|(_, c)| c.name == *name);
        let (r_index, r) = matches.next().ok_or_else(|| {
            Error::SqlPlan(format!(
                "unknown column '{name}' on the right side of JOIN ... USING"
            ))
        })?;
        if matches.next().is_some() {
            return Err(Error::SqlPlan(format!(
                "ambiguous column reference '{name}' on the right side of JOIN ... USING"
            )));
        }
        taken.push(StarItem::Slot(r_index));
        let data_type = if l.data_type == r.data_type {
            l.data_type
        } else {
            promote_numeric_type(l.data_type, r.data_type).ok_or_else(|| {
                Error::SqlPlan(format!(
                    "JOIN ... USING column '{name}' has incompatible types {} and {}",
                    l.data_type.name(),
                    r.data_type.name()
                ))
            })?
        };
        conditions.push(HirExpr::Binary {
            left: Box::new(l.value(0)),
            op: BinaryOp::Eq,
            right: Box::new(HirExpr::ColumnRef {
                depth: 0,
                index: r_index,
                name: name.clone(),
                data_type: r.data_type,
            }),
        });
        let right_source = (r_index, r.data_type);
        let (sources, nullable) = if right_outer {
            (vec![right_source], r.nullable)
        } else if kind == JoinKind::Full {
            let mut sources = l.sources;
            sources.push(right_source);
            (sources, l.nullable || r.nullable)
        } else {
            (l.sources, l.nullable)
        };
        let mut hides = l.hides;
        hides.push(r_index);
        star.push(StarItem::Merged(pos.unwrap_or_else(|| {
            next_pos += 1;
            next_pos - 1
        })));
        columns.push((
            pos,
            MergedColumn {
                name: name.clone(),
                data_type,
                nullable,
                sources,
                hides,
            },
        ));
    }
    let left_star = match &left.star {
        Some(star) => star.clone(),
        None => left
            .relations()
            .flat_map(BoundRelation::user_slots)
            .map(|(index, _)| StarItem::Slot(index))
            .collect(),
    };
    let right_star = right.user_slots().map(|(index, _)| StarItem::Slot(index));
    star.extend(
        left_star
            .into_iter()
            .chain(right_star)
            .filter(|item| !taken.contains(item)),
    );
    let on = (!conditions.is_empty()).then(|| fold_balanced_hir(conditions, BinaryOp::And));
    Ok((on, JoinMerge { columns, star }))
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
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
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
        AstExpr::Tuple(items) => stack.extend(items),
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

#[doc(hidden)]
pub fn expr_contains_aggregate(root: &AstExpr) -> bool {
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

#[doc(hidden)]
pub fn expr_contains_window(root: &AstExpr) -> bool {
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

/// Whether `query` has no clause that the bound query no longer shows.
#[doc(hidden)]
pub fn is_plain_select(query: &ast::Query, limit_all: bool) -> bool {
    let ast::SetExpr::Select(select) = &*query.body else {
        return false;
    };
    query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty()
        && !limit_all
        && select.distinct.is_none()
        && select.having.is_none()
        && select.named_window.is_empty()
        && matches!(&select.group_by, ast::GroupByExpr::Expressions(e, m)
            if e.is_empty() && m.is_empty())
}

/// The parser drops `LIMIT ALL`, which still makes a view read-only.
#[doc(hidden)]
pub fn has_limit_all(tokens: &[sqlparser::tokenizer::TokenWithSpan]) -> bool {
    let sig: Vec<&Token> = tokens
        .iter()
        .map(|t| &t.token)
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    sig.windows(2)
        .any(|w| is_unquoted_kw(w[0], "limit") && is_unquoted_kw(w[1], "all"))
}

#[cfg(test)]
mod tests {
    use super::tarjan_scc;
    use std::collections::BTreeSet;

    #[test]
    fn tarjan_emits_dependencies_before_dependents_and_groups_cycles() {
        // 0 -> 1 -> 2 -> 1, 3 -> 0, 4 alone.
        let deps: Vec<BTreeSet<usize>> = vec![
            BTreeSet::from([1]),
            BTreeSet::from([2]),
            BTreeSet::from([1]),
            BTreeSet::from([0]),
            BTreeSet::new(),
        ];
        let mut sccs = tarjan_scc(deps.len(), &deps);
        for comp in &mut sccs {
            comp.sort_unstable();
        }
        assert_eq!(sccs, vec![vec![1, 2], vec![0], vec![3], vec![4]]);
    }

    #[test]
    fn tarjan_walks_a_long_reference_chain_on_a_small_stack() {
        // F-02: the recursive version used one stack frame per CTE in the chain.
        const N: usize = 200_000;
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let deps: Vec<BTreeSet<usize>> = (0..N)
                    .map(|i| {
                        if i + 1 < N {
                            BTreeSet::from([i + 1])
                        } else {
                            BTreeSet::new()
                        }
                    })
                    .collect();
                tarjan_scc(N, &deps)
            })
            .unwrap();
        let sccs = handle.join().expect("Tarjan must not overflow the stack");
        assert_eq!(sccs.len(), N);
        assert!(sccs.iter().rev().map(|c| c[0]).eq(0..N));
    }
}
