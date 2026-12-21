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
    db: &Database,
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
            reject_unsupported_table_modifiers(
                args.as_ref(),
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
        ast::TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => {
            if *lateral {
                return Err(Error::SqlPlan(
                    "LATERAL derived tables are not yet supported".into(),
                ));
            }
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
