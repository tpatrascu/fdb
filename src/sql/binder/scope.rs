use super::*;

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

pub(super) struct BinderCtx<'db> {
    db: &'db dyn RelationCatalog,
    pub(super) keys: &'db CteKeys,
    pub(super) cte_scopes: Vec<HashMap<String, CteEntry>>,
    next_cte_id: u32,
    /// Expression levels open on the current path, see [`MAX_PATH_EXPR_DEPTH`].
    expr_depth: usize,
    /// Active when probing whether a `WITH RECURSIVE` CTE actually references itself.
    pub(super) probing_self_ref: bool,
    pub(super) saw_self_ref: bool,
}

impl<'db> BinderCtx<'db> {
    pub(super) fn new(db: &'db dyn RelationCatalog, keys: &'db CteKeys) -> Self {
        Self {
            db,
            keys,
            cte_scopes: Vec::new(),
            next_cte_id: 0,
            expr_depth: 0,
            probing_self_ref: false,
            saw_self_ref: false,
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

pub(super) fn bind_relation(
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
            });
        }
        columns.push(ScopeColumn {
            name: "_row_id".to_string(),
            data_type: DataType::UInt64,
            nullable: false,
            is_system: true,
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
        });
    }

    if let Some(view) = db.relation_view(name) {
        let cols = view.columns;
        let user_col_count = cols.len();
        let columns: Vec<ScopeColumn> = cols
            .into_iter()
            .map(|c| ScopeColumn {
                name: c.name,
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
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
        });
    }

    Err(Error::TableNotFound(name.to_string()))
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

pub(super) fn bind_table_factor_dml(
    db: &SessionCatalog<'_>,
    factor: ast::TableFactor,
    offset: usize,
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
            let tname = normalize_object_name(&name)?;
            bind_relation(db, &tname, alias.as_ref().map(|a| &a.name), offset)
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
    }];
    if with_ordinality {
        columns.push(ScopeColumn {
            name: "ordinality".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            is_system: false,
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
        });
    }
    if with_ordinality {
        columns.push(ScopeColumn {
            name: "ordinality".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            is_system: false,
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
    })
}

pub(super) fn bind_table_factor_query(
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
            let tname = normalize_object_name(name)?;
            let recurring = name.0.len() == 2
                && name.0[0].as_ident().is_some_and(|i| {
                    i.quote_style.is_none() && i.value.eq_ignore_ascii_case("recurring")
                });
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
            if let Some(entry) = ctx.lookup_cte(&tname).cloned() {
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
                            "forward reference to CTE '{tname}' in WITH RECURSIVE is not supported (mutual recursion is not supported)"
                        )));
                    }
                }
            }
            let mut rel = bind_relation(ctx.db, &tname, alias.as_ref().map(|a| &a.name), offset)?;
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
            let user_col_count = bound_sub.output_columns.len();
            let mut columns: Vec<ScopeColumn> = bound_sub
                .output_columns
                .iter()
                .map(|c| ScopeColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    is_system: false,
                })
                .collect();
            let col_alias_ctx = if rel_alias.is_empty() {
                "derived table"
            } else {
                &rel_alias
            };
            apply_column_aliases(&mut columns, user_col_count, alias.as_ref(), col_alias_ctx)?;
            let width = columns.len();
            Ok(BoundRelation {
                source: BoundSource::Derived(Box::new(bound_sub)),
                name: rel_alias.clone(),
                alias: rel_alias,
                offset,
                width,
                user_col_count,
                columns,
                schema_version: None,
                indexes: Vec::new(),
            })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported FROM table factor: {other}"
        ))),
    }
}

pub(super) struct Scope<'a> {
    pub(super) relations: Vec<&'a BoundRelation>,
    /// When `true` (used in `ON CONFLICT DO UPDATE`), unqualified column names resolve
    /// exclusively against `relations[0]` (the target table) rather than `excluded`.
    pub(super) unqualified_primary_only: bool,
}

impl<'a> Scope<'a> {
    pub(super) fn empty() -> Self {
        Self {
            relations: Vec::new(),
            unqualified_primary_only: false,
        }
    }

    pub(super) fn from_single(rel: &'a BoundRelation) -> Self {
        Self {
            relations: vec![rel],
            unqualified_primary_only: false,
        }
    }

    pub(super) fn for_on_conflict_update(
        target: &'a BoundRelation,
        excluded: &'a BoundRelation,
    ) -> Self {
        Self {
            relations: vec![target, excluded],
            unqualified_primary_only: true,
        }
    }

    pub(super) fn hir_expr_is_nullable(&self, expr: &HirExpr) -> bool {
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

    fn resolve_unqualified(&self, col_name: &str) -> Result<(usize, &ScopeColumn)> {
        let mut found: Option<(usize, &ScopeColumn)> = None;
        let search_rels = if self.unqualified_primary_only {
            &self.relations[..self.relations.len().min(1)]
        } else {
            self.relations.as_slice()
        };
        for rel in search_rels {
            for (local_idx, col) in rel.columns.iter().enumerate() {
                if col.name == col_name {
                    if found.is_some() {
                        return Err(Error::SqlPlan(format!(
                            "ambiguous column reference '{col_name}'"
                        )));
                    }
                    found = Some((rel.offset + local_idx, col));
                }
            }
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
            if col.name == col_name {
                return Ok((rel.offset + local_idx, col));
            }
        }
        Err(Error::SqlPlan(format!(
            "unknown column '{qualifier}.{col_name}'"
        )))
    }
}

pub(super) fn resolve_unqualified_chain<'a>(
    current: &'a Scope<'a>,
    outers: &[&'a Scope<'a>],
    col_name: &str,
) -> Result<(usize, usize, &'a ScopeColumn)> {
    match current.resolve_unqualified(col_name) {
        Ok((idx, col)) => return Ok((0, idx, col)),
        Err(Error::SqlPlan(msg)) if msg.starts_with("ambiguous") => {
            return Err(Error::SqlPlan(msg));
        }
        Err(_) => {}
    }
    for (i, outer) in outers.iter().rev().enumerate() {
        match outer.resolve_unqualified(col_name) {
            Ok((idx, col)) => return Ok((i + 1, idx, col)),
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
