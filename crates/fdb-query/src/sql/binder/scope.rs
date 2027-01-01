use super::*;
use crate::types::RelationId;

#[derive(Debug, Clone)]
pub(super) enum CteEntry {
    /// Completed CTE visible to subsequent CTEs and the main query.
    Defined { id: CteId, columns: Vec<ColumnMeta> },
    /// Active recursive CTE self-reference visible only while binding its recursive step.
    SelfRef {
        keyed: bool,
        id: CteId,
        columns: Vec<ColumnMeta>,
    },
    /// Name reserved in the current `WITH RECURSIVE` list before it is defined.
    /// Prevents self or forward references from accidentally binding a catalog table or outer CTE.
    Reserved { is_self: bool },
}

/// Declared parameters passed to [`BinderCtx`].
#[derive(Clone, Copy)]
pub(super) enum DeclaredParams<'db> {
    /// Declared types of `$1`, `$2`, ... (`LocalQuery`).
    Types(&'db [DataType]),
    /// Concrete values of `$1`, `$2`, ... (`create_in_memory_view_params`). Non-null values supply
    /// their [`DataType`]; [`Value::Null`] stays untyped like a SQL `NULL` literal.
    Values(&'db [Value]),
}

#[doc(hidden)]
pub struct BinderCtx<'db> {
    pub(super) db: &'db dyn RelationCatalog,
    pub(super) exts: &'db CteExtensions,
    /// Declared parameters for `$1`, `$2`, ... `None` in ordinary `fdb` statements, which learn
    /// parameter types from values at execution time.
    pub(super) parameters: Option<DeclaredParams<'db>>,
    pub(super) cte_scopes: Vec<HashMap<String, CteEntry>>,
    #[doc(hidden)]
    pub next_cte_id: u32,
    #[doc(hidden)]
    pub bindings: QueryBindings,
    pub(crate) expansion: ViewExpansion,
    /// Expression levels open on the current path, see [`MAX_PATH_EXPR_DEPTH`].
    expr_depth: usize,
    /// Active when probing whether a `WITH RECURSIVE` CTE actually references its group.
    pub(super) probing_self_ref: bool,
    pub(super) saw_self_ref: bool,
    /// `WINDOW` clauses of the `SELECT`s being bound, innermost last.
    pub(super) named_windows: Vec<HashMap<String, ast::WindowSpec>>,
}

impl<'db> BinderCtx<'db> {
    #[doc(hidden)]
    pub fn new(db: &'db dyn RelationCatalog, exts: &'db CteExtensions) -> Self {
        Self {
            db,
            exts,
            parameters: None,
            cte_scopes: Vec::new(),
            next_cte_id: 0,
            bindings: Default::default(),
            expansion: Default::default(),
            expr_depth: 0,
            probing_self_ref: false,
            saw_self_ref: false,
            named_windows: Vec::new(),
        }
    }

    /// Enter one expression level. Pair with [`Self::leave_expr`].
    pub(super) fn enter_expr(&mut self) -> Result<()> {
        if self.expr_depth >= MAX_PATH_EXPR_DEPTH {
            return Err(Error::SqlPlan("expression nesting too deep".into()));
        }
        self.expr_depth += 1;
        Ok(())
    }

    pub(super) fn leave_expr(&mut self) {
        self.expr_depth -= 1;
    }

    pub(super) fn alloc_cte_id(&mut self) -> CteId {
        let id = CteId(self.next_cte_id);
        self.next_cte_id += 1;
        id
    }

    fn lookup_cte(&self, name: &str) -> Option<&CteEntry> {
        for scope in self.cte_scopes.iter().rev() {
            if let Some(entry) = scope.get(name) {
                return Some(entry);
            }
        }
        None
    }
}

fn apply_column_aliases(
    columns: &mut [ScopeColumn],
    user_col_count: usize,
    alias: Option<&ast::TableAlias>,
    context: &str,
) -> Result<()> {
    let Some(alias) = alias else {
        return Ok(());
    };
    if alias.columns.is_empty() {
        return Ok(());
    }
    if alias.columns.len() > user_col_count {
        return Err(Error::SqlPlan(format!(
            "{context} specifies {} column aliases, but relation has only {user_col_count} columns",
            alias.columns.len()
        )));
    }
    for (col, alias_col) in columns.iter_mut().zip(alias.columns.iter()) {
        col.name = normalize_ident(&alias_col.name);
    }
    Ok(())
}

#[doc(hidden)]
pub fn bind_relation(
    db: &dyn RelationCatalog,
    name: &str,
    alias: Option<&ast::Ident>,
    offset: usize,
) -> Result<BoundRelation> {
    let rel_alias = alias
        .map(normalize_ident)
        .unwrap_or_else(|| name.to_string());

    if let Some(RelationTable {
        table_id,
        schema,
        indexes,
    }) = db.relation_table(name)?
    {
        let user_col_count = schema.columns.len();
        let mut columns = Vec::with_capacity(user_col_count + 1);
        for c in &schema.columns {
            columns.push(ScopeColumn {
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
                hidden: false,
            });
        }
        columns.push(ScopeColumn {
            name: "_row_id".to_string(),
            data_type: DataType::UInt64,
            nullable: false,
            is_system: true,
            hidden: false,
        });
        let width = columns.len();
        return Ok(BoundRelation {
            source: BoundSource::Table(table_id),
            name: schema.name,
            alias: rel_alias,
            offset,
            width,
            user_col_count,
            columns,
            schema_version: Some(schema.version),
            indexes,
            boundary: false,
        });
    }

    if let Some(view) = db.relation_view(name) {
        // Here and not only while reading, because a plan can do without the rows of a view.
        if !view.has_contents {
            return Err(Error::ViewWithoutContents(name.to_string()));
        }
        let cols = view.columns;
        let user_col_count = cols.len();
        let columns: Vec<ScopeColumn> = cols
            .into_iter()
            .map(|c| ScopeColumn {
                name: c.name,
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
                hidden: false,
            })
            .collect();
        let width = columns.len();
        return Ok(BoundRelation {
            source: BoundSource::View {
                registration_id: view.registration_id,
            },
            name: name.to_string(),
            alias: rel_alias,
            offset,
            width,
            user_col_count,
            columns,
            schema_version: None,
            indexes: Vec::new(),
            boundary: false,
        });
    }

    Err(Error::TableNotFound(name.to_string()))
}

/// Where a name in `FROM` is looked up.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RelationScope {
    /// `r`: the `WITH` queries, then the tables and views.
    Any,
    /// `public.r`: only the tables and views.
    Public,
    /// `recurring.r`: all rows of the `USING KEY` query `r`.
    Recurring,
}

pub(super) fn relation_name(name: &ast::ObjectName) -> Result<(String, RelationScope)> {
    if let [schema, relation] = name.0.as_slice()
        && let Some(schema) = schema.as_ident()
        && schema.quote_style.is_none()
        && schema.value.eq_ignore_ascii_case("recurring")
    {
        let relation = ast::ObjectName(vec![relation.clone()]);
        return Ok((normalize_object_name(&relation)?, RelationScope::Recurring));
    }
    let scope = match name.0.len() {
        1 => RelationScope::Any,
        _ => RelationScope::Public,
    };
    Ok((normalize_object_name(name)?, scope))
}

#[allow(clippy::too_many_arguments)]
fn reject_unsupported_table_modifiers(
    args: Option<&ast::TableFunctionArgs>,
    with_hints: &[AstExpr],
    version: Option<&ast::TableVersion>,
    with_ordinality: bool,
    partitions: &[ast::Ident],
    json_path: Option<&ast::JsonPath>,
    sample: Option<&ast::TableSampleKind>,
    index_directives: &[ast::TableIndexDirective],
    inheritance: Option<&ast::TableInheritance>,
) -> Result<()> {
    if args.is_some() {
        return Err(Error::SqlPlan(
            "table-valued function arguments in FROM are not supported".into(),
        ));
    }
    if !with_hints.is_empty() {
        return Err(Error::SqlPlan("table WITH hints are not supported".into()));
    }
    if version.is_some() {
        return Err(Error::SqlPlan(
            "table time-travel / version clauses are not supported".into(),
        ));
    }
    if with_ordinality {
        return Err(Error::SqlPlan("WITH ORDINALITY is not supported".into()));
    }
    if !partitions.is_empty() {
        return Err(Error::SqlPlan(
            "table PARTITION selection is not supported".into(),
        ));
    }
    if json_path.is_some() {
        return Err(Error::SqlPlan(
            "table JSON path expressions are not supported".into(),
        ));
    }
    if sample.is_some() {
        return Err(Error::SqlPlan("TABLESAMPLE is not supported".into()));
    }
    if !index_directives.is_empty() {
        return Err(Error::SqlPlan(
            "table index hints / directives are not supported".into(),
        ));
    }
    if inheritance.is_some() {
        return Err(Error::SqlPlan(
            "table inheritance modifiers (ONLY / *) are not supported".into(),
        ));
    }
    Ok(())
}

/// Name and alias of the target of a write.
#[doc(hidden)]
pub fn dml_table_factor(factor: ast::TableFactor) -> Result<(String, Option<ast::TableAlias>)> {
    match factor {
        ast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            reject_unsupported_table_modifiers(
                args.as_ref(),
                &with_hints,
                version.as_ref(),
                with_ordinality,
                &partitions,
                json_path.as_ref(),
                sample.as_ref(),
                &index_directives,
                inheritance.as_ref(),
            )?;
            Ok((normalize_object_name(&name)?, alias))
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported target table factor: {other}"
        ))),
    }
}

pub(super) fn is_lateral_table_factor(factor: &ast::TableFactor) -> bool {
    matches!(
        factor,
        ast::TableFactor::Derived { lateral: true, .. }
            | ast::TableFactor::Table { args: Some(_), .. }
            | ast::TableFactor::Function { .. }
            | ast::TableFactor::UNNEST { .. }
    )
}

pub(super) fn is_explicit_lateral_table_factor(factor: &ast::TableFactor) -> bool {
    matches!(
        factor,
        ast::TableFactor::Derived { lateral: true, .. }
            | ast::TableFactor::Function { lateral: true, .. }
    )
}

fn extract_table_func_arg_exprs<'a>(
    args: &'a [ast::FunctionArg],
    fn_name: &str,
) -> Result<Vec<&'a AstExpr>> {
    let mut exprs = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => exprs.push(e),
            _ => {
                return Err(Error::SqlPlan(format!(
                    "{fn_name} expects positional expression arguments"
                )));
            }
        }
    }
    Ok(exprs)
}

fn bind_table_function_factor(
    ctx: &mut BinderCtx<'_>,
    name: &ast::ObjectName,
    args: &[ast::FunctionArg],
    with_ordinality: bool,
    alias: Option<&ast::TableAlias>,
    offset: usize,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    let fname = normalize_object_name(name)?;
    let arg_exprs = extract_table_func_arg_exprs(args, &fname)?;
    match fname.as_str() {
        "generate_series" => bind_generate_series_factor(
            ctx,
            &arg_exprs,
            with_ordinality,
            alias,
            offset,
            outer_scopes,
        ),
        "unnest" => {
            let owned: Vec<AstExpr> = arg_exprs.into_iter().cloned().collect();
            bind_unnest_factor(ctx, &owned, with_ordinality, alias, offset, outer_scopes)
        }
        _ => Err(Error::SqlPlan(format!(
            "unsupported table-valued function '{fname}'"
        ))),
    }
}

fn bind_generate_series_factor(
    ctx: &mut BinderCtx<'_>,
    arg_exprs: &[&AstExpr],
    with_ordinality: bool,
    alias: Option<&ast::TableAlias>,
    offset: usize,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    if arg_exprs.len() < 2 || arg_exprs.len() > 3 {
        return Err(Error::SqlPlan(format!(
            "generate_series expects 2 or 3 arguments, got {}",
            arg_exprs.len()
        )));
    }
    let empty = Scope::empty();
    let mut bound_args = Vec::with_capacity(arg_exprs.len());
    for e in arg_exprs {
        bound_args.push(bind_hir_expr(
            ctx,
            e,
            &empty,
            outer_scopes,
            ExprFlags::SCALAR_ONLY,
        )?);
    }

    let t0 = bound_args[0].inferred_expr_type();
    let t1 = bound_args[1].inferred_expr_type();
    let t2 = bound_args.get(2).and_then(HirExpr::inferred_expr_type);

    let is_ts_mode = matches!(t0, Some(ExprType::Value(DataType::Timestamp)))
        || matches!(t1, Some(ExprType::Value(DataType::Timestamp)))
        || matches!(t2, Some(ExprType::Duration));

    let elem_type = if is_ts_mode {
        if bound_args.len() != 3 {
            return Err(Error::SqlPlan(
                "generate_series(TIMESTAMP, TIMESTAMP, INTERVAL) requires a step interval argument"
                    .into(),
            ));
        }
        for arg in &mut bound_args[..2] {
            match arg.inferred_expr_type() {
                None | Some(ExprType::Value(DataType::Timestamp)) => {}
                Some(ExprType::Value(DataType::VarChar)) => {
                    let inner = std::mem::replace(arg, HirExpr::Literal(Value::Null));
                    *arg = HirExpr::Cast {
                        expr: Box::new(inner),
                        target: DataType::Timestamp,
                    };
                }
                Some(other) => {
                    return Err(Error::SqlPlan(format!(
                        "generate_series timestamp bound expects TIMESTAMP, got {}",
                        other.name()
                    )));
                }
            }
        }
        match t2 {
            None | Some(ExprType::Duration) => {}
            Some(other) => {
                return Err(Error::SqlPlan(format!(
                    "generate_series timestamp step expects INTERVAL, got {}",
                    other.name()
                )));
            }
        }
        DataType::Timestamp
    } else {
        let is_int_type = |t: Option<ExprType>| {
            matches!(
                t,
                None | Some(ExprType::Value(
                    DataType::Int32 | DataType::Int64 | DataType::UInt64
                ))
            )
        };
        if !is_int_type(t0) || !is_int_type(t1) || !is_int_type(t2) {
            return Err(Error::SqlPlan(
                "generate_series expects integer arguments or (TIMESTAMP, TIMESTAMP, INTERVAL)"
                    .into(),
            ));
        }
        let d0 = t0.map(ExprType::data_type);
        let d1 = t1.map(ExprType::data_type);
        let d2 = t2.map(ExprType::data_type);
        let has_u64 = d0 == Some(DataType::UInt64) || d1 == Some(DataType::UInt64);
        if has_u64 {
            let non_u64_bound = |idx: usize, d: Option<DataType>| -> Result<()> {
                if matches!(d, Some(DataType::Int32 | DataType::Int64)) {
                    let ok_lit = matches!(
                        &bound_args[idx],
                        HirExpr::Literal(Value::Int32(n)) if *n >= 0
                    ) || matches!(
                        &bound_args[idx],
                        HirExpr::Literal(Value::Int64(n)) if *n >= 0
                    );
                    if !ok_lit {
                        return Err(Error::SqlPlan(
                            "generate_series cannot mix UINT64 with signed integer bounds; add an explicit CAST".into(),
                        ));
                    }
                }
                Ok(())
            };
            non_u64_bound(0, d0)?;
            non_u64_bound(1, d1)?;
            DataType::UInt64
        } else if matches!(d0, Some(DataType::Int32))
            && matches!(d1, Some(DataType::Int32))
            && matches!(d2, None | Some(DataType::Int32))
        {
            DataType::Int32
        } else {
            DataType::Int64
        }
    };

    let rel_alias = alias
        .map(|a| normalize_ident(&a.name))
        .unwrap_or_else(|| "generate_series".to_string());
    let mut columns = vec![ScopeColumn {
        name: rel_alias.clone(),
        data_type: elem_type,
        nullable: false,
        is_system: false,
        hidden: false,
    }];
    if with_ordinality {
        columns.push(ScopeColumn {
            name: "ordinality".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            is_system: false,
            hidden: false,
        });
    }
    let user_col_count = columns.len();
    apply_column_aliases(&mut columns, user_col_count, alias, &rel_alias)?;
    let width = columns.len();
    Ok(BoundRelation {
        source: BoundSource::TableFunc {
            kind: TableFuncKind::GenerateSeries {
                elem_type,
                with_ordinality,
            },
            args: bound_args,
        },
        name: "generate_series".to_string(),
        alias: rel_alias,
        offset,
        width,
        user_col_count,
        columns,
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    })
}

fn bind_unnest_factor(
    ctx: &mut BinderCtx<'_>,
    array_exprs: &[AstExpr],
    with_ordinality: bool,
    alias: Option<&ast::TableAlias>,
    offset: usize,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    if array_exprs.is_empty() {
        return Err(Error::SqlPlan(
            "unnest expects at least 1 array argument".into(),
        ));
    }
    let empty = Scope::empty();
    let mut bound_args = Vec::with_capacity(array_exprs.len());
    let mut elem_types = Vec::with_capacity(array_exprs.len());
    for e in array_exprs {
        let arg = bind_hir_expr(ctx, e, &empty, outer_scopes, ExprFlags::SCALAR_ONLY)?;
        let Some(dt) = arg.inferred_type() else {
            return Err(Error::SqlPlan(
                "cannot determine element type of untyped NULL in unnest; add an explicit CAST"
                    .into(),
            ));
        };
        let Some(elem_dt) = dt.element_type() else {
            return Err(Error::SqlPlan(format!(
                "unnest expects array argument, got {}",
                dt.name()
            )));
        };
        bound_args.push(arg);
        elem_types.push(elem_dt);
    }

    let rel_alias = alias
        .map(|a| normalize_ident(&a.name))
        .unwrap_or_else(|| "unnest".to_string());
    let mut columns = Vec::with_capacity(elem_types.len() + usize::from(with_ordinality));
    for (idx, dt) in elem_types.into_iter().enumerate() {
        let col_name = if bound_args.len() == 1 {
            rel_alias.clone()
        } else {
            format!("unnest_{}", idx + 1)
        };
        columns.push(ScopeColumn {
            name: col_name,
            data_type: dt,
            nullable: true,
            is_system: false,
            hidden: false,
        });
    }
    if with_ordinality {
        columns.push(ScopeColumn {
            name: "ordinality".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            is_system: false,
            hidden: false,
        });
    }
    let user_col_count = columns.len();
    apply_column_aliases(&mut columns, user_col_count, alias, &rel_alias)?;
    let width = columns.len();
    Ok(BoundRelation {
        source: BoundSource::TableFunc {
            kind: TableFuncKind::Unnest { with_ordinality },
            args: bound_args,
        },
        name: "unnest".to_string(),
        alias: rel_alias,
        offset,
        width,
        user_col_count,
        columns,
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    })
}

#[doc(hidden)]
pub fn bind_table_factor_query(
    ctx: &mut BinderCtx<'_>,
    factor: &ast::TableFactor,
    offset: usize,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    match factor {
        ast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if let Some(tf_args) = args {
                reject_unsupported_table_modifiers(
                    None,
                    with_hints,
                    version.as_ref(),
                    false,
                    partitions,
                    json_path.as_ref(),
                    sample.as_ref(),
                    index_directives,
                    inheritance.as_ref(),
                )?;
                if tf_args.settings.is_some() {
                    return Err(Error::SqlPlan(
                        "table function SETTINGS clause is not supported".into(),
                    ));
                }
                return bind_table_function_factor(
                    ctx,
                    name,
                    &tf_args.args,
                    *with_ordinality,
                    alias.as_ref(),
                    offset,
                    outer_scopes,
                );
            }
            reject_unsupported_table_modifiers(
                None,
                with_hints,
                version.as_ref(),
                *with_ordinality,
                partitions,
                json_path.as_ref(),
                sample.as_ref(),
                index_directives,
                inheritance.as_ref(),
            )?;
            let (tname, name_scope) = relation_name(name)?;
            let recurring = name_scope == RelationScope::Recurring;
            if recurring
                && !matches!(
                    ctx.lookup_cte(&tname),
                    Some(
                        CteEntry::SelfRef { keyed: true, .. }
                            | CteEntry::Reserved { is_self: true, .. }
                    )
                )
            {
                return Err(Error::SqlPlan(format!(
                    "recurring.{tname} is only visible inside its USING KEY step"
                )));
            }
            let cte = (name_scope != RelationScope::Public)
                .then(|| ctx.lookup_cte(&tname).cloned())
                .flatten();
            if let Some(entry) = cte {
                match entry {
                    CteEntry::Defined {
                        id,
                        columns: cte_cols,
                    } => {
                        let rel_alias = alias
                            .as_ref()
                            .map(|a| normalize_ident(&a.name))
                            .unwrap_or_else(|| tname.clone());
                        let user_col_count = cte_cols.len();
                        let mut columns: Vec<ScopeColumn> = cte_cols
                            .into_iter()
                            .map(|c| ScopeColumn {
                                name: c.name,
                                data_type: c.data_type,
                                nullable: c.nullable,
                                is_system: false,
                                hidden: false,
                            })
                            .collect();
                        apply_column_aliases(
                            &mut columns,
                            user_col_count,
                            alias.as_ref(),
                            &rel_alias,
                        )?;
                        let width = columns.len();
                        return Ok(BoundRelation {
                            source: BoundSource::Cte(id),
                            name: tname,
                            alias: rel_alias,
                            offset,
                            width,
                            user_col_count,
                            columns,
                            schema_version: None,
                            indexes: Vec::new(),
                            boundary: false,
                        });
                    }
                    CteEntry::SelfRef {
                        id,
                        columns: cte_cols,
                        ..
                    } => {
                        let rel_alias = alias
                            .as_ref()
                            .map(|a| normalize_ident(&a.name))
                            .unwrap_or_else(|| tname.clone());
                        let user_col_count = cte_cols.len();
                        let mut columns: Vec<ScopeColumn> = cte_cols
                            .into_iter()
                            .map(|c| ScopeColumn {
                                name: c.name,
                                data_type: c.data_type,
                                nullable: c.nullable,
                                is_system: false,
                                hidden: false,
                            })
                            .collect();
                        apply_column_aliases(
                            &mut columns,
                            user_col_count,
                            alias.as_ref(),
                            &rel_alias,
                        )?;
                        let width = columns.len();
                        return Ok(BoundRelation {
                            source: if recurring {
                                BoundSource::RecursiveState(id)
                            } else {
                                BoundSource::RecursiveSelf(id)
                            },
                            name: tname,
                            alias: rel_alias,
                            offset,
                            width,
                            user_col_count,
                            columns,
                            schema_version: None,
                            indexes: Vec::new(),
                            boundary: false,
                        });
                    }
                    CteEntry::Reserved { is_self: true } => {
                        if ctx.probing_self_ref {
                            ctx.saw_self_ref = true;
                        }
                        return Err(Error::SqlPlan(format!(
                            "recursive CTE '{tname}' must have the form '<anchor> UNION [ALL] <recursive step>'"
                        )));
                    }
                    CteEntry::Reserved { is_self: false, .. } => {
                        return Err(Error::SqlPlan(format!(
                            "CTE '{tname}' is referenced before its columns are resolved"
                        )));
                    }
                }
            }
            let ident = alias.as_ref().map(|a| &a.name);
            // Before anything else, so that a hidden relation never shows in another error.
            let access = ctx.db.read_access(&tname)?;
            let rel = match bind_relation(ctx.db, &tname, ident, offset) {
                Ok(rel) => {
                    ctx.bindings.record(&rel);
                    rel
                }
                Err(Error::TableNotFound(_)) => {
                    let views = ctx
                        .db
                        .ordinary_views()
                        .ok_or_else(|| Error::TableNotFound(tname.clone()))?;
                    let view = views
                        .view(&tname)
                        .ok_or_else(|| Error::TableNotFound(tname.clone()))?;
                    if let Some(previous) = ctx.bindings.views.insert(tname.clone(), view.id)
                        && previous != view.id
                    {
                        return Err(Error::SqlPlan(format!(
                            "view '{tname}' changed during binding"
                        )));
                    }
                    let boundary = ctx.db.view_boundaries();
                    let query = expand_definition(
                        views,
                        &view,
                        boundary,
                        &mut ctx.next_cte_id,
                        &mut ctx.expansion,
                    )
                    .map_err(|error| {
                        let failure = ViewFailure {
                            error,
                            exceeded: ctx.expansion.exceeded,
                            restricted: access.is_some(),
                        };
                        views.error(&view, failure)
                    })?;
                    if let Some(expanded) = &query.expanded_view {
                        ctx.bindings
                            .expanded_functions
                            .extend(expanded.functions.iter().copied());
                    }
                    let qualifier = ident.map(normalize_ident).unwrap_or_else(|| tname.clone());
                    BoundRelation {
                        // A restricted relation is one as a whole.
                        boundary: boundary && access.is_none(),
                        ..derived_relation(query, tname, qualifier, offset)
                    }
                }
                Err(e) => return Err(e),
            };
            let mut rel = match access {
                Some(access) => restricted_relation(ctx.db, rel, &access)?,
                None => rel,
            };
            apply_column_aliases(
                &mut rel.columns,
                rel.user_col_count,
                alias.as_ref(),
                &rel.alias,
            )?;
            Ok(rel)
        }
        ast::TableFactor::Function {
            lateral: _,
            name,
            args,
            with_ordinality,
            alias,
        } => bind_table_function_factor(
            ctx,
            name,
            args,
            *with_ordinality,
            alias.as_ref(),
            offset,
            outer_scopes,
        ),
        ast::TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset,
            with_offset_alias,
            with_ordinality,
        } => {
            if *with_offset || with_offset_alias.is_some() {
                return Err(Error::SqlPlan(
                    "UNNEST ... WITH OFFSET is not supported; use WITH ORDINALITY".into(),
                ));
            }
            bind_unnest_factor(
                ctx,
                array_exprs,
                *with_ordinality,
                alias.as_ref(),
                offset,
                outer_scopes,
            )
        }
        ast::TableFactor::Derived {
            lateral: _,
            subquery,
            alias,
            sample,
        } => {
            if sample.is_some() {
                return Err(Error::SqlPlan("TABLESAMPLE is not supported".into()));
            }
            let bound_sub = bind_query_ctx(ctx, subquery, outer_scopes)?;
            let rel_alias = alias
                .as_ref()
                .map(|a| normalize_ident(&a.name))
                .unwrap_or_default();
            let mut rel = derived_relation(bound_sub, rel_alias.clone(), rel_alias, offset);
            let col_alias_ctx = if rel.alias.is_empty() {
                "derived table"
            } else {
                &rel.alias
            };
            apply_column_aliases(
                &mut rel.columns,
                rel.user_col_count,
                alias.as_ref(),
                col_alias_ctx,
            )?;
            Ok(rel)
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported FROM table factor: {other}"
        ))),
    }
}

#[doc(hidden)]
pub fn derived_relation(
    query: BoundQuery,
    name: String,
    alias: String,
    offset: usize,
) -> BoundRelation {
    let width = query.output_columns.len();
    let columns = query
        .output_columns
        .iter()
        .map(|c| ScopeColumn {
            name: c.name.clone(),
            data_type: c.data_type,
            nullable: c.nullable,
            is_system: false,
            hidden: false,
        })
        .collect();
    BoundRelation {
        source: BoundSource::Derived(Box::new(query)),
        name,
        alias,
        offset,
        width,
        user_col_count: width,
        columns,
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    }
}

/// `relation` with the columns and rows that `access` allows. `_row_id` is not among them: its gaps
/// show how many hidden rows there are.
fn restricted_relation(
    db: &dyn RelationCatalog,
    relation: BoundRelation,
    access: &ReadAccess,
) -> Result<BoundRelation> {
    // The name was looked up twice.
    let same = match (&relation.source, access.relation) {
        (BoundSource::Table(table), RelationId::Table(id)) => *table == id,
        (BoundSource::View { registration_id }, RelationId::View(id)) => {
            db.registered_view(id) == Some(*registration_id)
        }
        (BoundSource::Derived(query), RelationId::View(id)) => {
            query.expanded_view.as_ref().is_some_and(|v| v.id == id)
        }
        _ => false,
    };
    if !same {
        return Err(Error::SqlPlan(format!(
            "relation '{}' changed during binding",
            relation.name
        )));
    }
    let shown = |(i, column): &(usize, &ScopeColumn)| !column.is_system && access.shows_column(*i);
    let (positions, columns): (Vec<_>, Vec<_>) = (relation.columns.iter().enumerate())
        .filter(shown)
        .map(|(i, column)| (i, column.clone()))
        .unzip();
    Ok(BoundRelation {
        name: relation.name.clone(),
        alias: relation.alias.clone(),
        offset: relation.offset,
        width: columns.len(),
        user_col_count: columns.len(),
        columns,
        schema_version: None,
        indexes: Vec::new(),
        boundary: true,
        source: BoundSource::Restricted(Box::new(RestrictedRelation {
            relation,
            columns: positions,
            condition: access.condition.clone(),
        })),
    })
}

#[doc(hidden)]
pub struct Scope<'a> {
    #[doc(hidden)]
    pub relations: Vec<&'a BoundRelation>,
    /// When `true` (used in `ON CONFLICT DO UPDATE`), unqualified column names resolve
    /// exclusively against `relations[0]` (the target table) rather than `excluded`.
    pub(super) unqualified_primary_only: bool,
    /// Columns merged by `USING` / `NATURAL` joins, see [`BoundFrom::merged`].
    merged: &'a [MergedColumn],
    star: Option<&'a [StarItem]>,
}

/// The target of an unqualified column name.
pub(super) enum ResolvedColumn<'a> {
    Slot(usize, &'a ScopeColumn),
    Merged(usize, &'a MergedColumn),
}

impl ResolvedColumn<'_> {
    fn value(&self, depth: usize) -> HirExpr {
        match self {
            Self::Slot(index, col) => HirExpr::ColumnRef {
                depth,
                index: *index,
                name: col.name.clone(),
                data_type: col.data_type,
            },
            Self::Merged(_, col) => col.value(depth),
        }
    }
}

impl<'a> Scope<'a> {
    pub(super) fn new(relations: Vec<&'a BoundRelation>) -> Self {
        Self {
            relations,
            unqualified_primary_only: false,
            merged: &[],
            star: None,
        }
    }

    /// Unqualified names only reach the first relation.
    #[doc(hidden)]
    pub fn primary_only(relations: Vec<&'a BoundRelation>) -> Self {
        Self {
            unqualified_primary_only: true,
            ..Self::new(relations)
        }
    }

    #[doc(hidden)]
    pub fn empty() -> Self {
        Self::new(Vec::new())
    }

    #[doc(hidden)]
    pub fn from_single(rel: &'a BoundRelation) -> Self {
        Self::new(vec![rel])
    }

    #[doc(hidden)]
    pub fn of_from(from: &'a BoundFrom) -> Self {
        Self {
            relations: from.relations().collect(),
            unqualified_primary_only: false,
            merged: &from.merged,
            star: from.star.as_deref(),
        }
    }

    /// The scope of an `ON` clause that joins `right` to `from`.
    pub(super) fn of_join(from: &'a BoundFrom, right: &'a BoundRelation) -> Self {
        let mut scope = Self::of_from(from);
        scope.relations.push(right);
        scope
    }

    #[doc(hidden)]
    pub fn for_on_conflict_update(target: &'a BoundRelation, excluded: &'a BoundRelation) -> Self {
        Self {
            unqualified_primary_only: true,
            ..Self::new(vec![target, excluded])
        }
    }

    /// The columns of `SELECT *`, leaving out the relation at offset `except`.
    #[doc(hidden)]
    pub fn star_columns(&self, except: Option<usize>) -> Vec<(ColumnMeta, HirExpr)> {
        let slot = |index: usize, c: &ScopeColumn| {
            (
                ColumnMeta::new(&c.name, c.data_type, c.nullable),
                HirExpr::ColumnRef {
                    depth: 0,
                    index,
                    name: c.name.clone(),
                    data_type: c.data_type,
                },
            )
        };
        let Some(star) = self.star else {
            return self
                .relations
                .iter()
                .filter(|rel| Some(rel.offset) != except)
                .flat_map(|rel| rel.user_slots())
                .map(|(index, c)| slot(index, c))
                .collect();
        };
        star.iter()
            .map(|item| match item {
                StarItem::Slot(index) => slot(*index, self.slot_column(*index)),
                StarItem::Merged(pos) => {
                    let m = &self.merged[*pos];
                    (
                        ColumnMeta::new(&m.name, m.data_type, m.nullable),
                        m.value(0),
                    )
                }
            })
            .collect()
    }

    fn slot_column(&self, index: usize) -> &'a ScopeColumn {
        self.relations
            .iter()
            .find_map(|rel| rel.columns.get(index.checked_sub(rel.offset)?))
            .expect("star item names a scope column")
    }

    #[doc(hidden)]
    pub fn hir_expr_is_nullable(&self, expr: &HirExpr) -> bool {
        match expr {
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } => self
                .relations
                .iter()
                .find_map(|rel| rel.columns.get(index.checked_sub(rel.offset)?))
                .is_none_or(|column| column.nullable),
            HirExpr::Literal(v) => matches!(v, Value::Null),
            HirExpr::Duration(_) => false,
            HirExpr::IsNull(_) | HirExpr::IsNotNull(_) | HirExpr::Exists { .. } => false,
            HirExpr::Window(w) => w.nullable,
            _ => true,
        }
    }

    pub(super) fn resolve_unqualified(&self, col_name: &str) -> Result<ResolvedColumn<'a>> {
        let mut found = None;
        let search_rels = if self.unqualified_primary_only {
            &self.relations[..self.relations.len().min(1)]
        } else {
            self.relations.as_slice()
        };
        let merged = self
            .merged
            .iter()
            .enumerate()
            .filter(|(_, m)| m.name == col_name)
            .map(|(pos, m)| ResolvedColumn::Merged(pos, m));
        let slots = search_rels
            .iter()
            .flat_map(|rel| {
                let offset = rel.offset;
                (rel.columns.iter().enumerate()).map(move |(i, c)| (offset + i, c))
            })
            .filter(|(index, c)| {
                c.name == col_name
                    && !c.hidden
                    && !self.merged.iter().any(|m| m.hides.contains(index))
            })
            .map(|(index, c)| ResolvedColumn::Slot(index, c));
        for candidate in merged.chain(slots) {
            if found.is_some() {
                return Err(Error::SqlPlan(format!(
                    "ambiguous column reference '{col_name}'"
                )));
            }
            found = Some(candidate);
        }
        found.ok_or_else(|| Error::SqlPlan(format!("unknown column '{col_name}'")))
    }

    fn resolve_qualified(&self, qualifier: &str, col_name: &str) -> Result<(usize, &ScopeColumn)> {
        let mut matched_rel = None;
        for rel in &self.relations {
            if rel.matches_qualifier(qualifier) {
                if matched_rel.is_some() {
                    return Err(Error::SqlPlan(format!(
                        "ambiguous table qualifier '{qualifier}'"
                    )));
                }
                matched_rel = Some(*rel);
            }
        }
        let rel = matched_rel
            .ok_or_else(|| Error::SqlPlan(format!("unknown table qualifier '{qualifier}'")))?;
        for (local_idx, col) in rel.columns.iter().enumerate() {
            if col.name == col_name && !col.hidden {
                return Ok((rel.offset + local_idx, col));
            }
        }
        Err(Error::SqlPlan(format!(
            "unknown column '{qualifier}.{col_name}'"
        )))
    }
}

pub(super) fn resolve_unqualified_chain(
    current: &Scope<'_>,
    outers: &[&Scope<'_>],
    col_name: &str,
) -> Result<HirExpr> {
    for (depth, scope) in std::iter::once(&current)
        .chain(outers.iter().rev())
        .enumerate()
    {
        match scope.resolve_unqualified(col_name) {
            Ok(col) => return Ok(col.value(depth)),
            Err(Error::SqlPlan(msg)) if msg.starts_with("ambiguous") => {
                return Err(Error::SqlPlan(msg));
            }
            Err(_) => {}
        }
    }
    Err(Error::SqlPlan(format!("unknown column '{col_name}'")))
}

pub(super) fn resolve_qualified_chain<'a>(
    current: &'a Scope<'a>,
    outers: &[&'a Scope<'a>],
    qualifier: &str,
    col_name: &str,
) -> Result<(usize, usize, &'a ScopeColumn)> {
    match current.resolve_qualified(qualifier, col_name) {
        Ok((idx, col)) => return Ok((0, idx, col)),
        Err(Error::SqlPlan(msg))
            if msg.starts_with("ambiguous") || msg.starts_with("unknown column") =>
        {
            return Err(Error::SqlPlan(msg));
        }
        Err(_) => {}
    }
    for (i, outer) in outers.iter().rev().enumerate() {
        match outer.resolve_qualified(qualifier, col_name) {
            Ok((idx, col)) => return Ok((i + 1, idx, col)),
            Err(Error::SqlPlan(msg))
                if msg.starts_with("ambiguous") || msg.starts_with("unknown column") =>
            {
                return Err(Error::SqlPlan(msg));
            }
            Err(_) => {}
        }
    }
    Err(Error::SqlPlan(format!(
        "unknown table qualifier '{qualifier}'"
    )))
}
