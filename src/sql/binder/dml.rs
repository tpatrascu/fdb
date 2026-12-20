use super::*;

pub(super) fn bind_insert(db: &Database, ins: ast::Insert) -> Result<BoundInsert> {
    let table_name = match &ins.table {
        ast::TableObject::TableName(obj) => normalize_object_name(obj)?,
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT target: {other}"
            )));
        }
    };
    let table_id = db.table_id(&table_name)?;
    let schema = db.table_schema(table_id)?;

    let col_mapping = if ins.columns.is_empty() {
        (0..schema.columns.len()).map(Some).collect()
    } else {
        let mut mapping = vec![None; schema.columns.len()];
        for (src_pos, col_obj) in ins.columns.iter().enumerate() {
            let cname = normalize_object_name(col_obj)?;
            if cname == "_row_id" {
                return Err(Error::SqlPlan(format!(
                    "cannot insert into system column '{cname}'"
                )));
            }
            let idx = schema.column_index(&cname).ok_or_else(|| {
                Error::SqlPlan(format!(
                    "unknown column '{cname}' in table '{}'",
                    schema.name
                ))
            })?;
            if mapping[idx].is_some() {
                return Err(Error::SqlPlan(format!(
                    "duplicate target column '{cname}' in INSERT"
                )));
            }
            mapping[idx] = Some(src_pos);
        }
        for (idx, col) in schema.columns.iter().enumerate() {
            if mapping[idx].is_none() && !col.nullable && col.default.is_none() {
                return Err(Error::NotNullViolation {
                    column: col.name.clone(),
                });
            }
        }
        mapping
    };

    let expected_arity = if ins.columns.is_empty() {
        schema.columns.len()
    } else {
        ins.columns.len()
    };

    let query = ins
        .source
        .ok_or_else(|| Error::SqlPlan("INSERT requires VALUES or a SELECT source".into()))?;

    let source = match *query.body {
        ast::SetExpr::Values(values) => {
            let mut bound_rows = Vec::with_capacity(values.rows.len());
            for row in values.rows {
                let row_exprs = row.content;
                if row_exprs.len() != expected_arity {
                    return Err(Error::SqlPlan(format!(
                        "INSERT VALUES row has {} expressions, expected {expected_arity}",
                        row_exprs.len()
                    )));
                }
                let mut bound_row = Vec::with_capacity(row_exprs.len());
                for expr in row_exprs {
                    bound_row.push(bind_expr_no_scope(&expr)?);
                }
                bound_rows.push(bound_row);
            }
            BoundInsertSource::Values(bound_rows)
        }
        _ => {
            let bound_q = bind_query(db, &query)?;
            if bound_q.output_columns.len() != expected_arity {
                return Err(Error::SqlPlan(format!(
                    "INSERT SELECT returns {} columns, expected {expected_arity}",
                    bound_q.output_columns.len()
                )));
            }
            BoundInsertSource::Query(Box::new(bound_q))
        }
    };

    let target_alias = ins.table_alias.as_ref().map(|a| &a.alias);
    let on_conflict = match ins.on {
        None => None,
        Some(ast::OnInsert::OnConflict(oc)) => {
            let rel = bind_relation(db, &table_name, target_alias, 0)?;
            Some(bind_on_conflict(&schema, &rel, oc)?)
        }
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT ON clause: {other} (use ON CONFLICT)"
            )));
        }
    };

    let returning = if let Some(items) = ins.returning {
        let rel = bind_relation(db, &table_name, target_alias, 0)?;
        Some(bind_returning(&rel, items)?)
    } else {
        None
    };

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

pub(super) fn bind_update(db: &Database, upd: ast::Update) -> Result<BoundUpdate> {
    if !upd.table.joins.is_empty() || upd.from.is_some() {
        return Err(Error::SqlPlan(
            "UPDATE with JOIN/FROM is not yet supported".into(),
        ));
    }
    let rel = bind_table_factor_dml(db, upd.table.relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::Derived(_) => {
            return Err(Error::SqlPlan(format!("cannot UPDATE '{}'", rel.name)));
        }
    };
    let schema = db.table_schema(table_id)?;
    let scope = Scope::from_single(&rel);

    let mut assignments = Vec::with_capacity(upd.assignments.len());
    let mut seen_cols = Vec::new();
    for asgn in upd.assignments {
        let cname = match asgn.target {
            ast::AssignmentTarget::ColumnName(obj) => normalize_object_name(&obj)?,
            ast::AssignmentTarget::Tuple(_) => {
                return Err(Error::SqlPlan(
                    "tuple assignment in UPDATE is not supported".into(),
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
                "column '{cname}' assigned multiple times in UPDATE"
            )));
        }
        seen_cols.push(col_idx);
        let rhs = bind_scalar_expr(&asgn.value, &scope)?;
        assignments.push((col_idx, rhs));
    }

    let filter = upd
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;

    let returning = upd
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundUpdate {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        assignments,
        filter,
        returning,
    })
}

pub(super) fn bind_delete(db: &Database, del: ast::Delete) -> Result<BoundDelete> {
    if del.using.is_some() {
        return Err(Error::SqlPlan("DELETE USING is not yet supported".into()));
    }
    let from_tables = match del.from {
        ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t) => t,
    };
    if from_tables.len() != 1 || !from_tables[0].joins.is_empty() {
        return Err(Error::SqlPlan(
            "DELETE supports a single target table".into(),
        ));
    }
    let rel = bind_table_factor_dml(db, from_tables.into_iter().next().unwrap().relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. }
        | BoundSource::Cte(_)
        | BoundSource::RecursiveSelf(_)
        | BoundSource::Derived(_) => {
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

    Ok(BoundDelete {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        filter,
        returning,
    })
}

fn bind_returning(rel: &BoundRelation, items: Vec<ast::SelectItem>) -> Result<BoundReturning> {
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
