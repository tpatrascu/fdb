//! `MERGE INTO target USING source ON condition WHEN ...` (SES-7).
//!
//! The source is joined to the target, keeping the unmatched rows that some clause handles.
//! The executor reads the whole join before it writes, then picks the first clause that
//! applies to each row. Clause expressions are evaluated only for the rows that use them.

use super::*;
use crate::rights::Action;

/// Name of the column that is NULL when the join found no source row.
const SOURCE_MARKER: &str = "__merge_source";

pub(super) fn bind_merge(
    db: &SessionCatalog<'_>,
    merge: ast::Merge,
    keys: &CteExtensions,
) -> Result<BoundStatement> {
    let mut ctx = BinderCtx::new(db, keys);
    let has = |kinds: &[ast::MergeClauseKind]| {
        (merge.clauses.iter()).any(|c| kinds.contains(&c.clause_kind))
    };
    let by_source = has(&[ast::MergeClauseKind::NotMatchedBySource]);
    let by_target = has(&[
        ast::MergeClauseKind::NotMatched,
        ast::MergeClauseKind::NotMatchedByTarget,
    ]);
    if merge.clauses.is_empty() {
        return Err(Error::SqlPlan(
            "MERGE requires at least one WHEN clause".into(),
        ));
    }

    let source = if by_source {
        mark_source(merge.source)?
    } else {
        merge.source
    };
    let mut source_rel = bind_table_factor_query(&mut ctx, &source, 0, &[])?;
    let marker = by_source.then(|| source_rel.width - 1);
    if let Some(marker) = marker {
        source_rel.columns[marker].is_system = true;
        source_rel.user_col_count -= 1;
    }
    let target_offset = source_rel.width;
    let mut actions = Vec::new();
    for clause in &merge.clauses {
        actions.extend(match clause.action {
            ast::MergeAction::Insert(_) => Some(Action::Insert),
            ast::MergeAction::Update(_) => Some(Action::Update),
            ast::MergeAction::Delete { .. } => Some(Action::Delete),
            ast::MergeAction::DoNothing { .. } => None,
        });
    }
    let table = TableTarget::of_factor(db, merge.table, "MERGE into", &actions)?;
    let target = table.joined(target_offset)?;
    if source_rel.alias == target.alias {
        return Err(Error::SqlPlan(format!(
            "table name '{}' specified more than once in MERGE; use a distinct table alias",
            target.alias
        )));
    }
    let schema = &table.schema;
    let row_id_slot = target_offset + target.user_col_count;
    let scope_width = target_offset + target.width;

    let mut from = BoundFrom::new(source_rel.clone());
    from.joins.push(BoundJoin {
        kind: match (by_target, by_source) {
            (_, true) => JoinKind::Full,
            (true, false) => JoinKind::Left,
            (false, false) => JoinKind::Inner,
        },
        right_outer: false,
        is_lateral: false,
        right: target.clone(),
        on: None,
        asof_match: None,
    });
    let on = {
        let scope = Scope::of_from(&from);
        if expr_contains_aggregate(&merge.on) || expr_contains_window(&merge.on) {
            return Err(Error::SqlPlan(
                "aggregate and window functions are not allowed in MERGE ... ON".into(),
            ));
        }
        bind_hir_expr(&mut ctx, &merge.on, &scope, &[], ExprFlags::FILTER)?
    };
    if let Some(ty) = on.inferred_type()
        && ty != DataType::Bool
    {
        return Err(Error::SqlPlan(format!(
            "MERGE ... ON must be BOOL, got {}",
            ty.name()
        )));
    }
    from.joins[0].on = Some(on);
    let scope = Scope::of_from(&from);

    let mut clauses = Vec::with_capacity(merge.clauses.len());
    for clause in merge.clauses {
        // A clause sees only the sides that its rows have.
        let (when, clause_scope) = match clause.clause_kind {
            ast::MergeClauseKind::Matched => (MergeWhen::Matched, Scope::of_from(&from)),
            ast::MergeClauseKind::NotMatched | ast::MergeClauseKind::NotMatchedByTarget => (
                MergeWhen::NotMatchedByTarget,
                Scope::from_single(&source_rel),
            ),
            ast::MergeClauseKind::NotMatchedBySource => {
                (MergeWhen::NotMatchedBySource, Scope::from_single(&target))
            }
        };
        let predicate = clause
            .predicate
            .as_ref()
            .map(|p| bind_statement_expr(db, p, &clause_scope))
            .transpose()?;
        if let Some(ty) = predicate.as_ref().and_then(BoundExpr::inferred_type)
            && ty != DataType::Bool
        {
            return Err(Error::SqlPlan(format!(
                "MERGE WHEN condition must be BOOL, got {}",
                ty.name()
            )));
        }
        let action = match clause.action {
            ast::MergeAction::DoNothing { .. } => BoundMergeAction::DoNothing,
            ast::MergeAction::Delete { .. } => BoundMergeAction::Delete,
            ast::MergeAction::Update(update) => {
                bind_merge_update(db, update, &table, &clause_scope)?
            }
            ast::MergeAction::Insert(insert) => {
                bind_merge_insert(db, insert, &table, &clause_scope)?
            }
        };
        clauses.push(BoundMergeClause {
            when,
            predicate,
            action,
        });
    }

    let returning = match merge.output {
        None => None,
        Some(ast::OutputClause::Returning { select_items, .. }) => {
            Some(bind_merge_returning(db, &target, &scope, select_items)?)
        }
        Some(ast::OutputClause::Output { .. }) => {
            return Err(Error::SqlPlan(
                "OUTPUT is not supported in MERGE; use RETURNING".into(),
            ));
        }
    };

    let mut refs: std::collections::BTreeSet<usize> = marker.into_iter().collect();
    for clause in &clauses {
        if let Some(p) = &clause.predicate {
            p.collect_col_refs(&mut refs);
        }
        match &clause.action {
            BoundMergeAction::Insert(values) => {
                values
                    .iter()
                    .flatten()
                    .for_each(|e| e.collect_col_refs(&mut refs));
            }
            BoundMergeAction::Update(sets) => {
                sets.iter().for_each(|(_, e)| e.collect_col_refs(&mut refs));
            }
            BoundMergeAction::Delete | BoundMergeAction::DoNothing => {}
        }
    }
    for e in returning.iter().flat_map(|r| &r.exprs) {
        e.collect_col_refs(&mut refs);
    }
    refs.remove(&row_id_slot);
    let ref_cols: Vec<usize> = refs.into_iter().collect();

    // Project `[_row_id, ref_cols...]`.
    let mut select_exprs = Vec::with_capacity(1 + ref_cols.len());
    let mut output_columns = Vec::with_capacity(1 + ref_cols.len());
    for index in std::iter::once(row_id_slot).chain(ref_cols.iter().copied()) {
        let column = scope_column_at(&scope, index)?;
        let (name, data_type) = (column.name.clone(), column.data_type);
        output_columns.push(ColumnMeta::new(name.clone(), data_type, true));
        select_exprs.push(HirExpr::ColumnRef {
            depth: 0,
            index,
            name,
            data_type,
        });
    }
    drop(scope);
    ctx.bindings.record(&table.relation);
    let query = BoundQuery {
        bindings: Some(Box::new(ctx.bindings)),
        expanded_view: None,
        ctes: Vec::new(),
        body: BoundSetExpr::Select(Box::new(BoundSelect {
            from: Some(from),
            filter: None,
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
    let bound = BoundMerge {
        table_id: table.table_id,
        table_name: schema.name.clone(),
        schema: schema.clone(),
        target_offset,
        scope_width,
        source_marker: marker,
        ref_cols,
        clauses,
        returning,
        query: Box::new(query),
    };
    table.finish(BoundStatement::Merge(Box::new(bound)))
}

/// Wrap `source` as `(SELECT *, TRUE AS marker FROM source) AS name`.
fn mark_source(source: ast::TableFactor) -> Result<ast::TableFactor> {
    let name = match &source {
        ast::TableFactor::Table { name, alias, .. } => match alias {
            Some(alias) => alias.name.clone(),
            None => ast::Ident::with_quote('"', normalize_object_name(name)?),
        },
        ast::TableFactor::Derived {
            alias: Some(alias), ..
        } => alias.name.clone(),
        other => {
            return Err(Error::SqlPlan(format!(
                "MERGE source '{other}' requires an alias with WHEN NOT MATCHED BY SOURCE"
            )));
        }
    };
    let template = format!("(SELECT *, TRUE AS {SOURCE_MARKER} FROM s) AS s");
    let mut wrapped = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&template)
        .and_then(|mut p| p.parse_table_factor())
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    if let ast::TableFactor::Derived {
        subquery,
        alias: Some(alias),
        ..
    } = &mut wrapped
        && let ast::SetExpr::Select(select) = subquery.body.as_mut()
    {
        select.from[0].relation = source;
        alias.name = name;
    }
    Ok(wrapped)
}

fn bind_merge_update(
    db: &SessionCatalog<'_>,
    update: ast::MergeUpdateExpr,
    table: &TableTarget,
    scope: &Scope<'_>,
) -> Result<BoundMergeAction> {
    if update.update_predicate.is_some() || update.delete_predicate.is_some() {
        return Err(Error::SqlPlan(
            "WHERE in a MERGE action is not supported; use WHEN ... AND condition".into(),
        ));
    }
    let ast::MergeUpdateKind::Set(assignments) = update.kind else {
        return Err(Error::SqlPlan(
            "UPDATE SET * is not supported in MERGE".into(),
        ));
    };
    let mut sets: Vec<(usize, BoundExpr)> = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        let name = extract_update_target_col(&assignment.target, &table.relation)?;
        let col = table.column(Action::Update, &name)?;
        if sets.iter().any(|(c, _)| *c == col) {
            return Err(Error::SqlPlan(format!(
                "column '{name}' assigned multiple times in MERGE UPDATE"
            )));
        }
        sets.push((col, bind_statement_expr(db, &assignment.value, scope)?));
    }
    Ok(BoundMergeAction::Update(sets))
}

fn bind_merge_insert(
    db: &SessionCatalog<'_>,
    insert: ast::MergeInsertExpr,
    table: &TableTarget,
    scope: &Scope<'_>,
) -> Result<BoundMergeAction> {
    if insert.insert_predicate.is_some() {
        return Err(Error::SqlPlan(
            "WHERE in a MERGE action is not supported; use WHEN ... AND condition".into(),
        ));
    }
    let ast::MergeInsertKind::Values(values) = insert.kind else {
        return Err(Error::SqlPlan("MERGE INSERT requires a VALUES list".into()));
    };
    let [row] = values.rows.as_slice() else {
        return Err(Error::SqlPlan(
            "MERGE INSERT takes exactly one VALUES row".into(),
        ));
    };
    let schema = &table.schema;
    let columns = if insert.columns.is_empty() {
        insert_columns(schema.columns.len(), table.user.as_ref())?
    } else {
        let mut columns = Vec::with_capacity(insert.columns.len());
        for name in &insert.columns {
            let name = normalize_object_name(name)?;
            if name == "_row_id" {
                return Err(Error::SqlPlan(format!(
                    "cannot insert into system column '{name}'"
                )));
            }
            let col = table.column(Action::Insert, &name)?;
            if columns.contains(&col) {
                return Err(Error::SqlPlan(format!(
                    "duplicate target column '{name}' in MERGE INSERT"
                )));
            }
            columns.push(col);
        }
        columns
    };
    if row.content.len() != columns.len() {
        return Err(Error::SqlPlan(format!(
            "MERGE INSERT VALUES row has {} expressions, expected {}",
            row.content.len(),
            columns.len()
        )));
    }
    let mut bound = vec![None; schema.columns.len()];
    for (expr, col) in row.content.iter().zip(columns) {
        bound[col] = Some(bind_statement_expr(db, expr, scope)?);
    }
    for (i, (value, col)) in bound.iter().zip(&schema.columns).enumerate() {
        if value.is_none() && !col.nullable && col.default.is_none() {
            return Err(table.missing_value(i));
        }
    }
    Ok(BoundMergeAction::Insert(bound))
}

/// Bind `RETURNING` over the source and the new target row. As in PostgreSQL, `*` lists the
/// source columns first.
fn bind_merge_returning(
    db: &SessionCatalog<'_>,
    target: &BoundRelation,
    scope: &Scope<'_>,
    items: Vec<ast::SelectItem>,
) -> Result<BoundReturning> {
    let mut out = BoundReturning {
        columns: Vec::new(),
        exprs: Vec::new(),
    };
    for item in items {
        if matches!(item, ast::SelectItem::Wildcard(_)) {
            for (meta, value) in scope.star_columns(None) {
                out.columns.push(meta);
                out.exprs.push(value.to_bound_expr()?);
            }
        } else {
            let bound = bind_returning_multi(db, target, scope, vec![item])?;
            out.columns.extend(bound.columns);
            out.exprs.extend(bound.exprs);
        }
    }
    // An unmatched row has NULLs on one side.
    out.columns.iter_mut().for_each(|c| c.nullable = true);
    Ok(out)
}
