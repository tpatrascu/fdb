use super::*;

pub(super) fn bind_insert(
    db: &SessionCatalog<'_>,
    ins: ast::Insert,
    keys: &CteExtensions,
) -> Result<BoundInsert> {
    let table_name = match &ins.table {
        ast::TableObject::TableName(obj) => normalize_object_name(obj)?,
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT target: {other}"
            )));
        }
    };
    reject_view_target(db, &table_name)?;
    let table_id = db.table_id(&table_name)?;
    db.check_local_write(table_id)?;
    let schema = db.table_schema(table_id)?;

    let rel = bind_relation(
        db,
        &table_name,
        ins.table_alias.as_ref().map(|a| &a.alias),
        0,
    )?;
    let ordinals = if ins.columns.is_empty() {
        (0..schema.columns.len()).collect()
    } else {
        insert_ordinals(&rel, "table", &ins.columns)?
    };
    let col_mapping = insert_mapping(&schema, &ordinals)?;

    let query = ins
        .source
        .ok_or_else(|| Error::SqlPlan("INSERT requires VALUES or a SELECT source".into()))?;
    let source = bind_insert_source(
        db,
        *query,
        keys,
        ordinals.len(),
        ViewExpansion::default(),
        &bind_expr_no_scope,
    )?;

    let on_conflict = match ins.on {
        None => None,
        Some(ast::OnInsert::OnConflict(oc)) => Some(bind_on_conflict(&schema, &rel, oc)?),
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT ON clause: {other} (use ON CONFLICT)"
            )));
        }
    };

    let returning = ins
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundInsert {
        table_id,
        table_name,
        schema,
        col_mapping,
        source,
        on_conflict,
        returning,
    })
}

/// Positions in `rel` of the columns an `INSERT` lists.
pub(super) fn insert_ordinals(
    rel: &BoundRelation,
    kind: &str,
    columns: &[ast::ObjectName],
) -> Result<Vec<usize>> {
    let mut ordinals = Vec::with_capacity(columns.len());
    for column in columns {
        let cname = normalize_object_name(column)?;
        if cname == "_row_id" {
            return Err(Error::SqlPlan(format!(
                "cannot insert into system column '{cname}'"
            )));
        }
        let idx = user_column(rel, kind, &cname)?;
        if ordinals.contains(&idx) {
            return Err(Error::SqlPlan(format!(
                "duplicate target column '{cname}' in INSERT"
            )));
        }
        ordinals.push(idx);
    }
    Ok(ordinals)
}

fn user_column(rel: &BoundRelation, kind: &str, name: &str) -> Result<usize> {
    rel.columns
        .iter()
        .position(|c| !c.is_system && c.name == name)
        .ok_or_else(|| Error::SqlPlan(format!("unknown column '{name}' in {kind} '{}'", rel.name)))
}

/// For each table column, the source position that supplies it. A column without one must have
/// a default or accept NULL.
pub(super) fn insert_mapping(
    schema: &TableSchema,
    ordinals: &[usize],
) -> Result<Vec<Option<usize>>> {
    let mut mapping = vec![None; schema.columns.len()];
    for (src_pos, &idx) in ordinals.iter().enumerate() {
        mapping[idx] = Some(src_pos);
    }
    for (col, source) in schema.columns.iter().zip(&mapping) {
        if source.is_none() && !col.nullable && col.default.is_none() {
            return Err(Error::NotNullViolation {
                column: col.name.clone(),
            });
        }
    }
    Ok(mapping)
}

/// Whether `query` is a `VALUES` list and nothing else.
pub(super) fn is_plain_values(query: &ast::Query) -> bool {
    matches!(*query.body, ast::SetExpr::Values(_))
        && query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
}

pub(super) fn bind_values_rows(
    values: ast::Values,
    arity: usize,
    bind: &dyn Fn(&AstExpr) -> Result<BoundExpr>,
) -> Result<Vec<Vec<BoundExpr>>> {
    let mut rows = Vec::with_capacity(values.rows.len());
    for row in values.rows {
        if row.content.len() != arity {
            return Err(Error::SqlPlan(format!(
                "INSERT VALUES row has {} expressions, expected {arity}",
                row.content.len()
            )));
        }
        rows.push(row.content.iter().map(bind).collect::<Result<_>>()?);
    }
    Ok(rows)
}

/// `bind` binds the expressions of a `VALUES` list. `expansion` counts the views the target
/// has already expanded.
pub(super) fn bind_insert_source(
    db: &SessionCatalog<'_>,
    query: ast::Query,
    keys: &CteExtensions,
    arity: usize,
    expansion: ViewExpansion,
    bind: &dyn Fn(&AstExpr) -> Result<BoundExpr>,
) -> Result<BoundInsertSource> {
    if is_plain_values(&query)
        && let ast::SetExpr::Values(values) = *query.body
    {
        return Ok(BoundInsertSource::Values(bind_values_rows(
            values, arity, bind,
        )?));
    }
    let bound = bind_query_after(db, &query, keys, expansion)?;
    if bound.output_columns.len() != arity {
        return Err(Error::SqlPlan(format!(
            "INSERT SELECT returns {} columns, expected {arity}",
            bound.output_columns.len()
        )));
    }
    Ok(BoundInsertSource::Query(Box::new(bound)))
}

fn bind_on_conflict(
    schema: &TableSchema,
    target_rel: &BoundRelation,
    oc: ast::OnConflict,
) -> Result<BoundOnConflict> {
    let target = match oc.conflict_target {
        None => {
            if matches!(oc.action, ast::OnConflictAction::DoUpdate(_)) {
                return Err(Error::SqlPlan(
                    "ON CONFLICT DO UPDATE requires a conflict target (columns or ON CONSTRAINT)"
                        .into(),
                ));
            }
            BoundConflictTarget::AnyUnique
        }
        Some(ast::ConflictTarget::Columns { columns, predicate }) => {
            if predicate.is_some() {
                return Err(Error::SqlPlan(
                    "partial index predicates in ON CONFLICT are not supported".into(),
                ));
            }
            if columns.is_empty() {
                return Err(Error::SqlPlan(
                    "ON CONFLICT target must specify at least one column".into(),
                ));
            }
            let mut target_cols = Vec::with_capacity(columns.len());
            for ident in &columns {
                let cname = normalize_ident(ident);
                let idx = schema.column_index(&cname).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unknown column '{cname}' in ON CONFLICT target for table '{}'",
                        schema.name
                    ))
                })?;
                if target_cols.contains(&idx) {
                    return Err(Error::SqlPlan(format!(
                        "duplicate column '{cname}' in ON CONFLICT target"
                    )));
                }
                target_cols.push(idx);
            }
            let matched = target_rel.indexes.iter().find(|idx| {
                idx.unique
                    && idx.column_indices.len() == target_cols.len()
                    && target_cols.iter().all(|c| idx.column_indices.contains(c))
            });
            let idx = matched.ok_or_else(|| {
                Error::SqlPlan(
                    "there is no unique or exclusion constraint matching the ON CONFLICT specification"
                        .into(),
                )
            })?;
            BoundConflictTarget::Index {
                index_id: idx.index_id,
                column_indices: idx.column_indices.clone(),
            }
        }
        Some(ast::ConflictTarget::OnConstraint(obj)) => {
            let cname = normalize_object_name(&obj)?;
            let idx = target_rel
                .indexes
                .iter()
                .find(|idx| idx.unique && idx.name == cname)
                .ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unique constraint '{cname}' for table '{}' does not exist",
                        schema.name
                    ))
                })?;
            BoundConflictTarget::Index {
                index_id: idx.index_id,
                column_indices: idx.column_indices.clone(),
            }
        }
    };

    let action = match oc.action {
        ast::OnConflictAction::DoNothing => BoundConflictAction::DoNothing,
        ast::OnConflictAction::DoUpdate(do_upd) => {
            let excluded_cols = schema
                .columns
                .iter()
                .map(|c| ScopeColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    is_system: false,
                })
                .collect::<Vec<_>>();
            let excluded_rel = BoundRelation {
                source: target_rel.source.clone(),
                name: "excluded".to_string(),
                alias: "excluded".to_string(),
                offset: target_rel.width,
                width: excluded_cols.len(),
                user_col_count: excluded_cols.len(),
                columns: excluded_cols,
                schema_version: target_rel.schema_version,
                indexes: Vec::new(),
                boundary: false,
            };
            let scope = Scope::for_on_conflict_update(target_rel, &excluded_rel);

            let mut assignments = Vec::with_capacity(do_upd.assignments.len());
            let mut seen_cols = Vec::new();
            for asgn in do_upd.assignments {
                let cname = match asgn.target {
                    ast::AssignmentTarget::ColumnName(obj) => normalize_object_name(&obj)?,
                    ast::AssignmentTarget::Tuple(_) => {
                        return Err(Error::SqlPlan(
                            "tuple assignment in ON CONFLICT DO UPDATE is not supported".into(),
                        ));
                    }
                };
                if cname == "_row_id" {
                    return Err(Error::SqlPlan(format!(
                        "cannot UPDATE system column '{cname}'"
                    )));
                }
                let col_idx = schema.column_index(&cname).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unknown column '{cname}' in table '{}'",
                        schema.name
                    ))
                })?;
                if seen_cols.contains(&col_idx) {
                    return Err(Error::SqlPlan(format!(
                        "column '{cname}' assigned multiple times in ON CONFLICT DO UPDATE"
                    )));
                }
                seen_cols.push(col_idx);
                let rhs = bind_scalar_expr(&asgn.value, &scope)?;
                assignments.push((col_idx, rhs));
            }
            let selection = do_upd
                .selection
                .as_ref()
                .map(|e| bind_scalar_expr(e, &scope))
                .transpose()?;
            BoundConflictAction::DoUpdate {
                assignments,
                selection,
            }
        }
    };

    Ok(BoundOnConflict { target, action })
}

pub(super) fn check_update_form(upd: &ast::Update) -> Result<()> {
    if !upd.table.joins.is_empty() {
        return Err(Error::SqlPlan(
            "UPDATE with JOIN on the target table is not supported; use UPDATE ... FROM".into(),
        ));
    }
    if upd.limit.is_some() || !upd.order_by.is_empty() {
        return Err(Error::SqlPlan(
            "UPDATE with ORDER BY / LIMIT is not supported".into(),
        ));
    }
    Ok(())
}

/// Bind the `SET` list of an `UPDATE` as `(column of rel, value)` pairs.
pub(super) fn bind_assignments(
    assignments: Vec<ast::Assignment>,
    rel: &BoundRelation,
    kind: &str,
    bind: &dyn Fn(&AstExpr) -> Result<BoundExpr>,
) -> Result<Vec<(usize, BoundExpr)>> {
    let mut bound: Vec<(usize, BoundExpr)> = Vec::with_capacity(assignments.len());
    for asgn in assignments {
        let cname = extract_update_target_col(&asgn.target, rel)?;
        let col_idx = user_column(rel, kind, &cname)?;
        if bound.iter().any(|(col, _)| *col == col_idx) {
            return Err(Error::SqlPlan(format!(
                "column '{cname}' assigned multiple times in UPDATE"
            )));
        }
        bound.push((col_idx, bind(&asgn.value)?));
    }
    Ok(bound)
}

pub(super) fn bind_update(
    db: &SessionCatalog<'_>,
    upd: ast::Update,
    keys: &CteExtensions,
) -> Result<BoundUpdate> {
    check_update_form(&upd)?;
    if let Some(from_kind) = upd.from {
        let from_tables = match from_kind {
            ast::UpdateTableFromKind::BeforeSet(t) | ast::UpdateTableFromKind::AfterSet(t) => t,
        };
        if from_tables.is_empty() {
            return Err(Error::SqlPlan(
                "UPDATE ... FROM requires at least one table".into(),
            ));
        }
        return bind_update_from(
            db,
            keys,
            upd.table.relation,
            upd.assignments,
            from_tables,
            upd.selection,
            upd.returning,
        );
    }

    let rel = bind_table_factor_dml(db, upd.table.relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::RecursiveState(_)
        | BoundSource::Derived(_)
        | BoundSource::Restricted(_)
        | BoundSource::TableFunc { .. } => {
            return Err(Error::SqlPlan(format!("cannot UPDATE '{}'", rel.name)));
        }
    };
    let schema = db.table_schema(table_id)?;
    let scope = Scope::from_single(&rel);

    let assignments = bind_assignments(upd.assignments, &rel, "table", &|e| {
        bind_scalar_expr(e, &scope)
    })?;

    let filter = upd
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;

    let returning = upd
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundUpdate::Single(BoundSingleUpdate {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        assignments,
        filter,
        returning,
    }))
}

pub(super) fn extract_update_target_col(
    target: &ast::AssignmentTarget,
    rel: &BoundRelation,
) -> Result<String> {
    let obj = match target {
        ast::AssignmentTarget::ColumnName(obj) => obj,
        ast::AssignmentTarget::Tuple(_) => {
            return Err(Error::SqlPlan(
                "tuple assignment in UPDATE is not supported".into(),
            ));
        }
    };
    let cname = match obj.0.as_slice() {
        [part] => normalize_object_name(&ast::ObjectName(vec![part.clone()]))?,
        [qual, col] => {
            let q = normalize_object_name(&ast::ObjectName(vec![qual.clone()]))?;
            if q != rel.alias && q != rel.name {
                return Err(Error::SqlPlan(format!(
                    "UPDATE assignment target qualifier '{q}' does not match target table '{}'",
                    rel.alias
                )));
            }
            normalize_object_name(&ast::ObjectName(vec![col.clone()]))?
        }
        _ => {
            return Err(Error::SqlPlan(format!(
                "invalid UPDATE assignment target '{obj}'"
            )));
        }
    };
    if cname == "_row_id" {
        return Err(Error::SqlPlan(format!(
            "cannot UPDATE system column '{cname}'"
        )));
    }
    Ok(cname)
}

fn bind_update_from(
    db: &SessionCatalog<'_>,
    keys: &CteExtensions,
    target_factor: ast::TableFactor,
    assignments_ast: Vec<ast::Assignment>,
    from_tables: Vec<ast::TableWithJoins>,
    selection: Option<AstExpr>,
    returning_ast: Option<Vec<ast::SelectItem>>,
) -> Result<BoundUpdate> {
    let mut ctx = BinderCtx::new(db, keys);
    let mut bound_from = bind_from_clauses(&mut ctx, &from_tables, &[])?;
    let target_offset: usize = bound_from.relations().map(|r| r.width).sum();
    let target_rel = bind_table_factor_dml(db, target_factor, target_offset)?;
    ctx.bindings.record(&target_rel);
    let table_id = match target_rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::RecursiveState(_)
        | BoundSource::Derived(_)
        | BoundSource::Restricted(_)
        | BoundSource::TableFunc { .. } => {
            return Err(Error::SqlPlan(format!(
                "cannot UPDATE '{}'",
                target_rel.name
            )));
        }
    };
    if bound_from.relations().any(|r| r.alias == target_rel.alias) {
        return Err(Error::SqlPlan(format!(
            "table name '{}' specified more than once in UPDATE ... FROM; use a distinct table alias",
            target_rel.alias
        )));
    }
    let schema = db.table_schema(table_id)?;
    let target_user_cols = target_rel.user_col_count;
    let target_row_id_slot = target_offset + target_user_cols;
    let target_alias_for_check = target_rel.clone();

    // Place `from_tables` first and `CROSS JOIN target` last so any `LEFT`/`RIGHT`/`FULL` join
    // inside `from_tables` preserves exact semantics and never NULL-pads `target._row_id`.
    bound_from.joins.push(BoundJoin {
        kind: JoinKind::Cross,
        right_outer: false,
        is_lateral: false,
        right: target_rel,
        on: None,
        asof_match: None,
    });

    let scope = Scope::of_from(&bound_from);

    let mut assign_cols = Vec::with_capacity(assignments_ast.len());
    let mut assign_exprs = Vec::with_capacity(assignments_ast.len());
    for asgn in assignments_ast {
        let cname = extract_update_target_col(&asgn.target, &target_alias_for_check)?;
        let col_idx = schema.column_index(&cname).ok_or_else(|| {
            Error::SqlPlan(format!(
                "unknown column '{cname}' in table '{}'",
                schema.name
            ))
        })?;
        if assign_cols.contains(&col_idx) {
            return Err(Error::SqlPlan(format!(
                "column '{cname}' assigned multiple times in UPDATE"
            )));
        }
        if expr_contains_aggregate(&asgn.value) {
            return Err(Error::SqlPlan(
                "aggregate functions are not allowed in UPDATE SET".into(),
            ));
        }
        let rhs_hir = bind_hir_expr(&mut ctx, &asgn.value, &scope, &[], ExprFlags::FILTER)?;
        assign_cols.push(col_idx);
        assign_exprs.push(rhs_hir);
    }

    let filter = match selection.as_ref() {
        Some(e) => {
            if expr_contains_aggregate(e) {
                return Err(Error::SqlPlan(
                    "aggregate functions are not allowed in WHERE".into(),
                ));
            }
            Some(bind_hir_expr(&mut ctx, e, &scope, &[], ExprFlags::FILTER)?)
        }
        None => None,
    };

    let (ret_ref_cols, returning) = match returning_ast {
        Some(items) => {
            let raw_ret = bind_returning_multi(&target_alias_for_check, &scope, items)?;
            let mut refs = std::collections::BTreeSet::new();
            for e in &raw_ret.exprs {
                e.collect_col_refs(&mut refs);
            }
            let ref_cols: Vec<usize> = refs.into_iter().collect();
            let total_scope_width = target_offset + target_alias_for_check.width;
            let mut remap = vec![None; total_scope_width];
            for (slot, &col) in ref_cols.iter().enumerate() {
                remap[col] = Some(slot);
            }
            let remapped_exprs = raw_ret
                .exprs
                .iter()
                .map(|e| {
                    e.remap_columns(&remap).ok_or_else(|| {
                        Error::SqlExec("RETURNING expression reads an unmapped column".into())
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            (
                ref_cols,
                Some(BoundReturning {
                    columns: raw_ret.columns,
                    exprs: remapped_exprs,
                }),
            )
        }
        None => (Vec::new(), None),
    };

    // Build projection: `[_row_id, assign_rhs..., ret_ref_cols...]`.
    let mut select_exprs = Vec::with_capacity(1 + assign_exprs.len() + ret_ref_cols.len());
    let mut output_columns = Vec::with_capacity(1 + assign_exprs.len() + ret_ref_cols.len());
    select_exprs.push(HirExpr::ColumnRef {
        depth: 0,
        index: target_row_id_slot,
        name: "_row_id".into(),
        data_type: DataType::UInt64,
    });
    output_columns.push(ColumnMeta::new("_row_id", DataType::UInt64, false));

    for (j, (col_idx, rhs)) in assign_cols.iter().zip(assign_exprs).enumerate() {
        let ty = rhs
            .inferred_type()
            .unwrap_or(schema.columns[*col_idx].data_type);
        output_columns.push(ColumnMeta::new(format!("__assign_{j}"), ty, true));
        select_exprs.push(rhs);
    }

    for &scope_col in &ret_ref_cols {
        let sc = scope_column_at(&scope, scope_col)?;
        select_exprs.push(HirExpr::ColumnRef {
            depth: 0,
            index: scope_col,
            name: sc.name.clone(),
            data_type: sc.data_type,
        });
        output_columns.push(ColumnMeta::new(sc.name.clone(), sc.data_type, sc.nullable));
    }

    let query = BoundQuery {
        bindings: Some(Box::new(ctx.bindings)),
        expanded_view: None,
        ctes: Vec::new(),
        body: BoundSetExpr::Select(Box::new(BoundSelect {
            from: Some(bound_from),
            filter,
            distinct: false,
            distinct_on: None,
            group_by: Vec::new(),
            aggregates: Vec::new(),
            has_aggregates: false,
            having: None,
            select_exprs,
            output_columns: output_columns.clone(),
        })),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        output_columns,
    };

    Ok(BoundUpdate::Joined(BoundJoinUpdate {
        table_id,
        table_name: schema.name.clone(),
        schema,
        target_offset,
        assign_cols,
        ret_ref_cols,
        returning,
        query: Box::new(query),
    }))
}

pub(super) fn scope_column_at<'a>(scope: &'a Scope<'a>, idx: usize) -> Result<&'a ScopeColumn> {
    for rel in &scope.relations {
        if idx >= rel.offset && idx < rel.offset + rel.width {
            return Ok(&rel.columns[idx - rel.offset]);
        }
    }
    Err(Error::SqlPlan(format!(
        "internal error: scope column index {idx} out of bounds"
    )))
}

pub(super) fn delete_target(from: ast::FromTable) -> Result<ast::TableFactor> {
    let (ast::FromTable::WithFromKeyword(mut tables) | ast::FromTable::WithoutKeyword(mut tables)) =
        from;
    match tables.pop() {
        Some(target) if tables.is_empty() && target.joins.is_empty() => Ok(target.relation),
        _ => Err(Error::SqlPlan(
            "DELETE supports a single target table".into(),
        )),
    }
}

pub(super) fn bind_delete(
    db: &SessionCatalog<'_>,
    del: ast::Delete,
    keys: &CteExtensions,
) -> Result<BoundDelete> {
    if del.limit.is_some() || !del.order_by.is_empty() {
        return Err(Error::SqlPlan(
            "DELETE with ORDER BY / LIMIT is not supported".into(),
        ));
    }
    let target_factor = delete_target(del.from)?;
    if let Some(using_tables) = del.using {
        if using_tables.is_empty() {
            return Err(Error::SqlPlan(
                "DELETE ... USING requires at least one table".into(),
            ));
        }
        return bind_delete_using(
            db,
            keys,
            target_factor,
            using_tables,
            del.selection,
            del.returning,
        );
    }

    let rel = bind_table_factor_dml(db, target_factor, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::RecursiveState(_)
        | BoundSource::Derived(_)
        | BoundSource::Restricted(_)
        | BoundSource::TableFunc { .. } => {
            return Err(Error::SqlPlan(format!("cannot DELETE from '{}'", rel.name)));
        }
    };
    let schema = db.table_schema(table_id)?;
    let scope = Scope::from_single(&rel);
    let filter = del
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;
    let returning = del
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundDelete::Single(Box::new(BoundSingleDelete {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        filter,
        returning,
    })))
}

fn bind_delete_using(
    db: &SessionCatalog<'_>,
    keys: &CteExtensions,
    target_factor: ast::TableFactor,
    using_tables: Vec<ast::TableWithJoins>,
    selection: Option<AstExpr>,
    returning_ast: Option<Vec<ast::SelectItem>>,
) -> Result<BoundDelete> {
    let mut ctx = BinderCtx::new(db, keys);
    let mut bound_from = bind_from_clauses(&mut ctx, &using_tables, &[])?;
    let target_offset: usize = bound_from.relations().map(|r| r.width).sum();
    let target_rel = bind_table_factor_dml(db, target_factor, target_offset)?;
    ctx.bindings.record(&target_rel);
    let table_id = match target_rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::RecursiveState(_)
        | BoundSource::Derived(_)
        | BoundSource::Restricted(_)
        | BoundSource::TableFunc { .. } => {
            return Err(Error::SqlPlan(format!(
                "cannot DELETE from '{}'",
                target_rel.name
            )));
        }
    };
    if bound_from.relations().any(|r| r.alias == target_rel.alias) {
        return Err(Error::SqlPlan(format!(
            "table name '{}' specified more than once in DELETE ... USING; use a distinct table alias",
            target_rel.alias
        )));
    }
    let schema = db.table_schema(table_id)?;
    let target_row_id_slot = target_offset + target_rel.user_col_count;
    let target_rel_copy = target_rel.clone();

    bound_from.joins.push(BoundJoin {
        kind: JoinKind::Cross,
        right_outer: false,
        is_lateral: false,
        right: target_rel,
        on: None,
        asof_match: None,
    });

    let scope = Scope::of_from(&bound_from);

    let filter = match selection.as_ref() {
        Some(e) => {
            if expr_contains_aggregate(e) {
                return Err(Error::SqlPlan(
                    "aggregate functions are not allowed in WHERE".into(),
                ));
            }
            Some(bind_hir_expr(&mut ctx, e, &scope, &[], ExprFlags::FILTER)?)
        }
        None => None,
    };

    let mut select_exprs = vec![HirExpr::ColumnRef {
        depth: 0,
        index: target_row_id_slot,
        name: "_row_id".into(),
        data_type: DataType::UInt64,
    }];
    let mut output_columns = vec![ColumnMeta::new("_row_id", DataType::UInt64, false)];

    let returning_columns = if let Some(items) = returning_ast {
        let mut ret_cols = Vec::new();
        for item in items {
            match item {
                ast::SelectItem::Wildcard(_) => {
                    for (meta, value) in Scope::from_single(&target_rel_copy)
                        .star_columns(None)
                        .into_iter()
                        .chain(scope.star_columns(Some(target_offset)))
                    {
                        ret_cols.push(meta.clone());
                        output_columns.push(meta);
                        select_exprs.push(value);
                    }
                }
                ast::SelectItem::QualifiedWildcard(kind, _) => {
                    let qname = match kind {
                        ast::SelectItemQualifiedWildcardKind::ObjectName(obj) => {
                            normalize_object_name(&obj)?
                        }
                        other => {
                            return Err(Error::SqlPlan(format!(
                                "unsupported qualified wildcard in RETURNING: {other}"
                            )));
                        }
                    };
                    let mut matched: Option<&BoundRelation> = None;
                    for rel in &scope.relations {
                        if rel.matches_qualifier(&qname) {
                            if matched.is_some() {
                                return Err(Error::SqlPlan(format!(
                                    "ambiguous table qualifier '{qname}' in RETURNING {qname}.*"
                                )));
                            }
                            matched = Some(*rel);
                        }
                    }
                    let rel = matched.ok_or_else(|| {
                        Error::SqlPlan(format!(
                            "unknown table or alias '{qname}' in RETURNING {qname}.*"
                        ))
                    })?;
                    for (i, c) in rel.columns.iter().enumerate() {
                        if c.is_system {
                            continue;
                        }
                        let meta = ColumnMeta::new(&c.name, c.data_type, c.nullable);
                        ret_cols.push(meta.clone());
                        output_columns.push(meta);
                        select_exprs.push(HirExpr::ColumnRef {
                            depth: 0,
                            index: rel.offset + i,
                            name: c.name.clone(),
                            data_type: c.data_type,
                        });
                    }
                }
                ast::SelectItem::UnnamedExpr(e) => {
                    if expr_contains_aggregate(&e) {
                        return Err(Error::SqlPlan(
                            "aggregate functions are not allowed in RETURNING".into(),
                        ));
                    }
                    let alias = default_expr_name(&e);
                    let hir = bind_hir_expr(&mut ctx, &e, &scope, &[], ExprFlags::FILTER)?;
                    let ty = hir.inferred_type().unwrap_or(DataType::VarChar);
                    let nullable = scope.hir_expr_is_nullable(&hir);
                    let meta = ColumnMeta::new(alias, ty, nullable);
                    ret_cols.push(meta.clone());
                    output_columns.push(meta);
                    select_exprs.push(hir);
                }
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    if expr_contains_aggregate(&expr) {
                        return Err(Error::SqlPlan(
                            "aggregate functions are not allowed in RETURNING".into(),
                        ));
                    }
                    let hir = bind_hir_expr(&mut ctx, &expr, &scope, &[], ExprFlags::FILTER)?;
                    let ty = hir.inferred_type().unwrap_or(DataType::VarChar);
                    let nullable = scope.hir_expr_is_nullable(&hir);
                    let meta = ColumnMeta::new(normalize_ident(&alias), ty, nullable);
                    ret_cols.push(meta.clone());
                    output_columns.push(meta);
                    select_exprs.push(hir);
                }
                ast::SelectItem::ExprWithAliases { .. } => {
                    return Err(Error::SqlPlan(
                        "multiple column aliases are not supported in RETURNING".into(),
                    ));
                }
            }
        }
        Some(ret_cols)
    } else {
        None
    };

    let query = BoundQuery {
        bindings: Some(Box::new(ctx.bindings)),
        expanded_view: None,
        ctes: Vec::new(),
        body: BoundSetExpr::Select(Box::new(BoundSelect {
            from: Some(bound_from),
            filter,
            distinct: false,
            distinct_on: None,
            group_by: Vec::new(),
            aggregates: Vec::new(),
            has_aggregates: false,
            having: None,
            select_exprs,
            output_columns: output_columns.clone(),
        })),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        output_columns,
    };

    Ok(BoundDelete::Joined(BoundJoinDelete {
        table_id,
        table_name: schema.name.clone(),
        schema,
        returning_columns,
        query: Box::new(query),
    }))
}

pub(super) fn bind_returning_multi(
    target_rel: &BoundRelation,
    scope: &Scope<'_>,
    items: Vec<ast::SelectItem>,
) -> Result<BoundReturning> {
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for item in items {
        match item {
            ast::SelectItem::Wildcard(_) => {
                // Target table columns first, then FROM / USING tables (matching PostgreSQL).
                for (meta, value) in Scope::from_single(target_rel)
                    .star_columns(None)
                    .into_iter()
                    .chain(scope.star_columns(Some(target_rel.offset)))
                {
                    columns.push(meta);
                    exprs.push(value.to_bound_expr()?);
                }
            }
            ast::SelectItem::QualifiedWildcard(kind, _) => {
                let qname = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(obj) => {
                        normalize_object_name(&obj)?
                    }
                    other => {
                        return Err(Error::SqlPlan(format!(
                            "unsupported qualified wildcard in RETURNING: {other}"
                        )));
                    }
                };
                let mut matched: Option<&BoundRelation> = None;
                for rel in &scope.relations {
                    if rel.matches_qualifier(&qname) {
                        if matched.is_some() {
                            return Err(Error::SqlPlan(format!(
                                "ambiguous table qualifier '{qname}' in RETURNING {qname}.*"
                            )));
                        }
                        matched = Some(*rel);
                    }
                }
                let rel = matched.ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unknown table or alias '{qname}' in RETURNING {qname}.*"
                    ))
                })?;
                for (i, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    exprs.push(BoundExpr::ColumnRef {
                        index: rel.offset + i,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                check_ast_expr_budget(&e)?;
                if expr_contains_aggregate(&e) {
                    return Err(Error::SqlPlan(
                        "aggregate functions are not allowed in RETURNING".into(),
                    ));
                }
                let alias = default_expr_name(&e);
                let bound = bind_scalar_expr(&e, scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(alias, ty, true));
                exprs.push(bound);
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                check_ast_expr_budget(&expr)?;
                if expr_contains_aggregate(&expr) {
                    return Err(Error::SqlPlan(
                        "aggregate functions are not allowed in RETURNING".into(),
                    ));
                }
                let bound = bind_scalar_expr(&expr, scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(normalize_ident(&alias), ty, true));
                exprs.push(bound);
            }
            ast::SelectItem::ExprWithAliases { .. } => {
                return Err(Error::SqlPlan(
                    "multiple column aliases are not supported in RETURNING".into(),
                ));
            }
        }
    }
    Ok(BoundReturning { columns, exprs })
}

pub(super) fn bind_returning(
    rel: &BoundRelation,
    items: Vec<ast::SelectItem>,
) -> Result<BoundReturning> {
    let scope = Scope::from_single(rel);
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for item in items {
        match item {
            ast::SelectItem::Wildcard(_) => {
                for (i, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    exprs.push(BoundExpr::ColumnRef {
                        index: i,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                check_ast_expr_budget(&e)?;
                let alias = default_expr_name(&e);
                let bound = bind_scalar_expr(&e, &scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(alias, ty, true));
                exprs.push(bound);
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                let bound = bind_scalar_expr(&expr, &scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(normalize_ident(&alias), ty, true));
                exprs.push(bound);
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported RETURNING item: {other}"
                )));
            }
        }
    }
    Ok(BoundReturning { columns, exprs })
}
