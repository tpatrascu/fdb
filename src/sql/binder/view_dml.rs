//! `INSERT`, `UPDATE` and `DELETE` with an ordinary view as their target.
//!
//! A trigger for the event on the named view handles the statement. Otherwise a chain of simple
//! projections and filters over one table is rewritten into a statement on that table. The
//! rewrite composes expressions down to base columns, so it keeps the table's index paths.
use super::trigger::{bind_stored_trigger, nullable_columns, reject_default};
use super::*;
use crate::db::TriggerGenerations;
use crate::page::meta::{TriggerEvent, ViewCheckOption};
use crate::sql::expr::combine_conjuncts;

/// What the binder has to know about a view reference that it expanded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExpandedView {
    pub id: ViewId,
    /// See [`is_plain_select`].
    pub plain: bool,
}

/// Whether `query` has no clause that the bound query no longer shows.
pub(super) fn is_plain_select(query: &ast::Query, limit_all: bool) -> bool {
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

/// One view between the target and the table.
struct ViewLevel {
    id: ViewId,
    name: String,
    check: ViewCheckOption,
    triggers: Vec<(TriggerEvent, String)>,
    generations: TriggerGenerations,
    /// Output expressions and the filter, over the columns of the level below.
    outputs: Vec<BoundExpr>,
    filter: Option<BoundExpr>,
}

/// An automatically updatable view.
struct ViewMapping {
    /// From the named view down to the one that reads the table.
    levels: Vec<ViewLevel>,
    /// The table column each output of the named view writes, unless it is read-only.
    writable: Vec<Option<usize>>,
    relation: BoundRelation,
    schema: TableSchema,
}

/// The parts of a query that is a plain projection and filter over one table or view.
type SimpleSelect<'a> = (&'a BoundRelation, Vec<BoundExpr>, Option<BoundExpr>);

fn simple_select(
    query: &BoundQuery,
    plain: bool,
) -> std::result::Result<SimpleSelect<'_>, &'static str> {
    const SHAPE: &str = "is not a plain projection and filter of one table or view";
    let BoundSetExpr::Select(select) = &query.body else {
        return Err(SHAPE);
    };
    let from = select.from.as_ref().ok_or("reads no table")?;
    if !plain
        || !query.ctes.is_empty()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
        || !from.joins.is_empty()
        || select.distinct
        || select.distinct_on.is_some()
        || !select.group_by.is_empty()
        || select.has_aggregates
        || !select.aggregates.is_empty()
        || select.having.is_some()
    {
        return Err(SHAPE);
    }
    // Subqueries and windows have no scalar form.
    let scalar = |e: &HirExpr| e.to_bound_expr().map_err(|_| SHAPE);
    let outputs = select
        .select_exprs
        .iter()
        .zip(&query.output_columns)
        .map(|(e, col)| Ok(typed(scalar(e)?, col.data_type)))
        .collect::<std::result::Result<_, _>>()?;
    let filter = select.filter.as_ref().map(scalar).transpose()?;
    Ok((&from.base, outputs, filter))
}

/// Reading a view converts each computed value to the type of its column. Keep that when the
/// expression is evaluated in place, since for example a `CASE` can yield a narrower type.
fn typed(expr: BoundExpr, data_type: DataType) -> BoundExpr {
    match &expr {
        BoundExpr::ColumnRef { .. } => expr,
        BoundExpr::Cast { target, .. } if *target == data_type => expr,
        BoundExpr::Literal(v) if value_data_type(v) == Some(data_type) => expr,
        _ => BoundExpr::Cast {
            expr: Box::new(expr),
            target: data_type,
        },
    }
}

impl ViewMapping {
    /// Classify the view `entry`, whose bound definition is `query`. The entry need not be in
    /// the catalog yet.
    fn new(
        db: &Database,
        entry: &OrdinaryViewEntry,
        generations: TriggerGenerations,
        query: &BoundQuery,
        plain: bool,
    ) -> Result<Self> {
        let mut levels = Vec::new();
        let mut next = Some((entry.clone(), generations, plain));
        let mut query = query;
        let table = loop {
            let (level, generations, plain) = next.take().expect("set before each round");
            let (rel, outputs, filter) = simple_select(query, plain).map_err(|why| {
                let who = if levels.is_empty() {
                    "it".to_string()
                } else {
                    format!("view '{}' below it", level.name)
                };
                Error::SqlPlan(format!(
                    "view '{}' is not automatically updatable: {who} {why}",
                    entry.name
                ))
            })?;
            levels.push(ViewLevel {
                id: level.view_id,
                check: level.check_option,
                triggers: level
                    .triggers
                    .iter()
                    .map(|t| (t.event, t.name.clone()))
                    .collect(),
                name: level.name,
                generations,
                outputs,
                filter,
            });
            match &rel.source {
                BoundSource::Table(_) => break rel,
                BoundSource::Derived(q) if q.expanded_view.is_some() => {
                    let source = q.expanded_view.expect("checked");
                    let (level, generations) = db
                        .ordinary_view_state(source.id)
                        .ok_or_else(|| changed(&rel.name))?;
                    next = Some((level, generations, source.plain));
                    query = q;
                }
                _ => {
                    return Err(Error::SqlPlan(format!(
                        "view '{}' is not automatically updatable: '{}' is not a table or view",
                        entry.name, rel.name
                    )));
                }
            }
        };

        let mut writable: Vec<_> = (0..table.user_col_count).map(Some).collect();
        for level in levels.iter().rev() {
            let bare = |e: &BoundExpr| match e {
                BoundExpr::ColumnRef { index, .. } => writable.get(*index).copied().flatten(),
                _ => None,
            };
            let mapped: Vec<_> = level.outputs.iter().map(bare).collect();
            // Two outputs could be given different values for the same column.
            writable = mapped
                .iter()
                .map(|col| col.filter(|_| mapped.iter().filter(|c| *c == col).count() == 1))
                .collect();
            if writable.iter().all(Option::is_none) {
                return Err(Error::SqlPlan(format!(
                    "view '{}' is not automatically updatable: view '{}' has no writable column",
                    entry.name, level.name
                )));
            }
        }

        // The definition only sees the columns the table had when the view was created.
        let relation = bind_relation(db, &table.name, None, 0)?;
        let BoundSource::Table(table_id) = relation.source else {
            return Err(changed(&table.name));
        };
        let schema = db.table_schema(table_id)?;
        if relation.source != table.source
            || relation.schema_version != table.schema_version
            || relation.schema_version != Some(schema.version)
        {
            return Err(changed(&table.name));
        }
        Ok(Self {
            levels,
            writable,
            relation,
            schema,
        })
    }

    /// Fail if a view below the named one has a trigger for `event`. An automatic write would
    /// pass it by.
    fn reject_lower_trigger(&self, event: TriggerEvent) -> Result<()> {
        for level in &self.levels[1..] {
            if let Some((_, trigger)) = level.triggers.iter().find(|(e, _)| *e == event) {
                return Err(Error::SqlPlan(format!(
                    "view '{}' does not support automatic {}: view '{}' below it has the INSTEAD \
                     OF trigger '{trigger}'",
                    self.levels[0].name,
                    event.name(),
                    level.name
                )));
            }
        }
        Ok(())
    }

    /// Rewrite an expression over the outputs of level `from - 1` into one over the table.
    fn compose(&self, mut expr: BoundExpr, from: usize) -> Result<BoundExpr> {
        for level in &self.levels[from..] {
            // Outputs that name a column twice can double the expression at every level.
            let (mut nodes, _) = expr.size();
            expr.visit_nodes(&mut |node| {
                if let BoundExpr::ColumnRef { index, .. } = node {
                    nodes += level.outputs.get(*index).map_or(0, |e| e.size().0);
                }
            });
            check_expr_size(nodes, 0)?;
            expr = expr
                .replace_columns(&|index, _, _| level.outputs.get(index).cloned())
                .ok_or_else(|| {
                    Error::SqlPlan(format!("view '{}' has no such column", level.name))
                })?;
            check_expr_size(0, expr.size().1)?;
        }
        Ok(expr)
    }

    fn compose_returning(
        &self,
        returning: Option<BoundReturning>,
    ) -> Result<Option<BoundReturning>> {
        returning
            .map(|r| {
                Ok(BoundReturning {
                    columns: r.columns,
                    exprs: r
                        .exprs
                        .into_iter()
                        .map(|e| self.compose(e, 0))
                        .collect::<Result<_>>()?,
                })
            })
            .transpose()
    }

    /// The filters of all levels, innermost first, and then the caller's predicate.
    fn visible(&self, predicate: Option<BoundExpr>) -> Result<Option<BoundExpr>> {
        let mut terms = Vec::new();
        for (i, level) in self.levels.iter().enumerate().rev() {
            if let Some(filter) = &level.filter {
                terms.push(self.compose(filter.clone(), i + 1)?);
            }
        }
        if let Some(predicate) = predicate {
            terms.push(self.compose(predicate, 0)?);
        }
        Ok(combine_conjuncts(terms))
    }

    /// Filters a new row must pass, innermost first.
    fn checks(&self) -> Result<Vec<ViewCheck>> {
        let mut cascade = false;
        let mut required = Vec::new();
        for (i, level) in self.levels.iter().enumerate() {
            cascade |= level.check == ViewCheckOption::Cascaded;
            if (cascade || level.check == ViewCheckOption::Local)
                && let Some(filter) = &level.filter
            {
                required.push(ViewCheck {
                    view: level.name.clone(),
                    predicate: self.compose(filter.clone(), i + 1)?,
                });
            }
        }
        required.reverse();
        Ok(required)
    }

    fn base_column(&self, ordinal: usize, columns: &[ColumnMeta]) -> Result<usize> {
        self.writable[ordinal].ok_or_else(|| {
            Error::SqlPlan(format!(
                "column '{}' of view '{}' is read-only",
                columns[ordinal].name, self.levels[0].name
            ))
        })
    }

    fn stamps(&self, event: TriggerEvent) -> Vec<TriggerStamp> {
        self.levels
            .iter()
            .map(|l| TriggerStamp {
                view: l.id,
                event,
                generation: l.generations.of(event),
            })
            .collect()
    }
}

fn changed(name: &str) -> Error {
    Error::SqlPlan(format!("relation '{name}' changed during binding"))
}

/// Only a view that accepts automatic inserts and updates can promise to check them.
pub(super) fn validate_check_option(
    db: &Database,
    entry: &OrdinaryViewEntry,
    query: &BoundQuery,
    plain: bool,
) -> Result<()> {
    if entry.check_option == ViewCheckOption::None {
        return Ok(());
    }
    let mapping = ViewMapping::new(db, entry, TriggerGenerations::default(), query, plain)
        .map_err(|e| Error::SqlPlan(format!("WITH CHECK OPTION: {}", message(e))))?;
    for event in [TriggerEvent::Insert, TriggerEvent::Update] {
        mapping
            .reject_lower_trigger(event)
            .map_err(|e| Error::SqlPlan(format!("WITH CHECK OPTION: {}", message(e))))?;
    }
    // Their expansion must fit the expression limits too.
    mapping.checks()?;
    Ok(())
}

fn message(error: Error) -> String {
    match error {
        Error::SqlPlan(m) => m,
        e => e.to_string(),
    }
}

/// The ordinary view that `name` means as the target of a write, if it means one.
pub(super) struct ViewTarget {
    entry: OrdinaryViewEntry,
    generations: TriggerGenerations,
    event: TriggerEvent,
}

pub(super) fn view_target(
    db: &SessionCatalog<'_>,
    name: &str,
    event: TriggerEvent,
) -> Option<ViewTarget> {
    if db.table_exists(name) {
        return None;
    }
    let (entry, generations) = db.ordinary_view_state(db.ordinary_view_id(name)?)?;
    Some(ViewTarget {
        entry,
        generations,
        event,
    })
}

/// The view an `UPDATE` or `DELETE` names, if its target is a plain name.
pub(super) fn factor_view_target(
    db: &SessionCatalog<'_>,
    factor: &ast::TableFactor,
    event: TriggerEvent,
) -> Result<Option<ViewTarget>> {
    match factor {
        ast::TableFactor::Table { name, .. } => {
            Ok(view_target(db, &normalize_object_name(name)?, event))
        }
        _ => Ok(None),
    }
}

/// The target view expanded under its name in the statement.
struct ExpandedTarget {
    relation: BoundRelation,
    plain: bool,
    next_cte_id: u32,
    expansion: ViewExpansion,
}

impl ExpandedTarget {
    fn query(&self) -> &BoundQuery {
        match &self.relation.source {
            BoundSource::Derived(query) => query,
            _ => unreachable!("a view expands to a query"),
        }
    }

    /// The target as a trigger's row image.
    fn image(&self) -> BoundRelation {
        BoundRelation {
            columns: nullable_columns(&self.query().output_columns),
            ..self.relation.clone()
        }
    }
}

enum Route {
    Automatic(Box<ViewMapping>),
    Trigger {
        name: String,
        condition: Option<BoundExpr>,
        actions: Vec<BoundStatement>,
    },
}

impl ViewTarget {
    fn unsupported<T>(&self, what: &str) -> Result<T> {
        Err(Error::SqlPlan(format!(
            "{what} is not supported with view '{}' as its target",
            self.entry.name
        )))
    }

    fn expand(&self, db: &Database, alias: Option<&ast::Ident>) -> Result<ExpandedTarget> {
        let mut next_cte_id = 0;
        let mut expansion = ViewExpansion::default();
        let query = expand_view(db, &self.entry, &mut next_cte_id, &mut expansion)?;
        let name = self.entry.name.clone();
        let alias = alias.map_or_else(|| name.clone(), normalize_ident);
        Ok(ExpandedTarget {
            plain: query.expanded_view.is_some_and(|v| v.plain),
            relation: derived_relation(query, name, alias, 0),
            next_cte_id,
            expansion,
        })
    }

    fn route(&self, db: &Database, target: &ExpandedTarget) -> Result<Route> {
        if let Some(trigger) = self.entry.trigger(self.event) {
            let body = bind_stored_trigger(db, &self.entry, trigger)?;
            return Ok(Route::Trigger {
                name: trigger.name.clone(),
                condition: body.condition,
                actions: body.actions,
            });
        }
        let mapping = ViewMapping::new(
            db,
            &self.entry,
            self.generations,
            target.query(),
            target.plain,
        )
        .map_err(|e| match e {
            Error::SqlPlan(m) => Error::SqlPlan(format!(
                "{m}; an INSTEAD OF {} trigger can handle the statement",
                self.event.name()
            )),
            e => e,
        })?;
        mapping.reject_lower_trigger(self.event)?;
        Ok(Route::Automatic(Box::new(mapping)))
    }

    /// `sources` are the names the rest of the statement used.
    fn finish(
        self,
        mut sources: QueryBindings,
        stamps: Vec<TriggerStamp>,
        route: BoundViewRoute,
    ) -> Result<BoundStatement> {
        let id = self.entry.view_id;
        let name = self.entry.name;
        if sources
            .views
            .insert(name.clone(), id)
            .is_some_and(|previous| previous != id)
        {
            return Err(changed(&name));
        }
        Ok(BoundStatement::ViewWrite(Box::new(BoundViewWrite {
            view: name,
            event: self.event,
            bindings: sources,
            stamps,
            route,
        })))
    }

    fn own_stamp(&self) -> Vec<TriggerStamp> {
        vec![TriggerStamp {
            view: self.entry.view_id,
            event: self.event,
            generation: self.generations.of(self.event),
        }]
    }

    pub(super) fn bind_insert(
        self,
        db: &SessionCatalog<'_>,
        ins: ast::Insert,
        keys: &CteExtensions,
    ) -> Result<BoundStatement> {
        if ins.on.is_some() {
            return self.unsupported("INSERT ... ON CONFLICT");
        }
        let Some(source) = ins.source else {
            return self.unsupported("INSERT without VALUES or a query");
        };
        let target = self.expand(db, ins.table_alias.as_ref().map(|a| &a.alias))?;
        let ordinals = if ins.columns.is_empty() {
            (0..self.entry.columns.len()).collect()
        } else {
            insert_ordinals(&target.relation, "view", &ins.columns)?
        };
        let route = self.route(db, &target)?;
        let base_columns = match &route {
            Route::Automatic(mapping) => ordinals
                .iter()
                .map(|&o| mapping.base_column(o, &self.entry.columns))
                .collect::<Result<Vec<_>>>()?,
            Route::Trigger { .. } => Vec::new(),
        };
        let returning_rel = match &route {
            Route::Automatic(_) => target.relation.clone(),
            Route::Trigger { .. } => target.image(),
        };
        let returning = ins
            .returning
            .map(|items| bind_returning(&returning_rel, items))
            .transpose()?;
        let expansion = ViewExpansion {
            depth: 0,
            ..target.expansion
        };
        let source = bind_insert_source(db, *source, keys, ordinals.len(), expansion, &|e| {
            reject_default(e)?;
            bind_expr_no_scope(e)
        })?;
        let sources = match &source {
            BoundInsertSource::Query(q) => q.bindings.as_deref().cloned().unwrap_or_default(),
            BoundInsertSource::Values(_) => QueryBindings::default(),
        };
        match route {
            Route::Automatic(mapping) => {
                let statement = BoundStatement::Insert(BoundInsert {
                    table_id: mapping.schema.table_id,
                    table_name: mapping.schema.name.clone(),
                    schema: mapping.schema.clone(),
                    col_mapping: insert_mapping(&mapping.schema, &base_columns)?,
                    source,
                    on_conflict: None,
                    returning: mapping.compose_returning(returning)?,
                });
                let route = BoundViewRoute::Automatic {
                    table: mapping.schema.name.clone(),
                    checks: mapping.checks()?,
                    statement: Box::new(statement),
                };
                let stamps = mapping.stamps(self.event);
                self.finish(sources, stamps, route)
            }
            Route::Trigger {
                name,
                condition,
                actions,
            } => {
                let mut mapping = vec![None; self.entry.columns.len()];
                for (position, ordinal) in ordinals.into_iter().enumerate() {
                    mapping[ordinal] = Some(position);
                }
                let stamps = self.own_stamp();
                let route = BoundViewRoute::Trigger(BoundTriggerWrite {
                    trigger: name,
                    columns: self.entry.columns.clone(),
                    input: BoundTriggerInput::Insert { source, mapping },
                    condition,
                    actions,
                    returning,
                });
                self.finish(sources, stamps, route)
            }
        }
    }

    pub(super) fn bind_update(
        self,
        db: &SessionCatalog<'_>,
        upd: ast::Update,
        keys: &CteExtensions,
    ) -> Result<BoundStatement> {
        check_update_form(&upd)?;
        if upd.from.is_some() {
            return self.unsupported("UPDATE ... FROM");
        }
        let (_, alias) = dml_table_factor(upd.table.relation)?;
        let target = self.expand(db, self.target_alias(alias.as_ref())?)?;
        let scope = Scope::from_single(&target.relation);
        let assignments = bind_assignments(upd.assignments, &target.relation, "view", &|e| {
            reject_default(e)?;
            bind_scalar_expr(e, &scope)
        })?;
        match self.route(db, &target)? {
            Route::Automatic(mapping) => {
                let assignments = assignments
                    .into_iter()
                    .map(|(ordinal, value)| {
                        Ok((
                            mapping.base_column(ordinal, &self.entry.columns)?,
                            mapping.compose(value, 0)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                let predicate = upd
                    .selection
                    .as_ref()
                    .map(|e| bind_scalar_expr(e, &scope))
                    .transpose()?;
                let returning = upd
                    .returning
                    .map(|items| bind_returning(&target.relation, items))
                    .transpose()?;
                let statement = BoundStatement::Update(BoundUpdate::Single(BoundSingleUpdate {
                    table_id: mapping.schema.table_id,
                    table_name: mapping.schema.name.clone(),
                    schema: mapping.schema.clone(),
                    relation: mapping.relation.clone(),
                    assignments,
                    filter: mapping.visible(predicate)?,
                    returning: mapping.compose_returning(returning)?,
                }));
                let route = BoundViewRoute::Automatic {
                    table: mapping.schema.name.clone(),
                    checks: mapping.checks()?,
                    statement: Box::new(statement),
                };
                let stamps = mapping.stamps(self.event);
                self.finish(QueryBindings::default(), stamps, route)
            }
            Route::Trigger {
                name,
                condition,
                actions,
            } => {
                let returning = upd
                    .returning
                    .map(|items| bind_returning(&target.image(), items))
                    .transpose()?;
                let query = self.candidates(db, target, upd.selection.as_ref(), keys)?;
                let stamps = self.own_stamp();
                let route = BoundViewRoute::Trigger(BoundTriggerWrite {
                    trigger: name,
                    columns: self.entry.columns.clone(),
                    input: BoundTriggerInput::Update { query, assignments },
                    condition,
                    actions,
                    returning,
                });
                self.finish(QueryBindings::default(), stamps, route)
            }
        }
    }

    pub(super) fn bind_delete(
        self,
        db: &SessionCatalog<'_>,
        del: ast::Delete,
        keys: &CteExtensions,
    ) -> Result<BoundStatement> {
        if del.limit.is_some() || !del.order_by.is_empty() {
            return self.unsupported("DELETE with ORDER BY / LIMIT");
        }
        if del.using.is_some() {
            return self.unsupported("DELETE ... USING");
        }
        let (_, alias) = dml_table_factor(delete_target(del.from)?)?;
        let target = self.expand(db, self.target_alias(alias.as_ref())?)?;
        match self.route(db, &target)? {
            Route::Automatic(mapping) => {
                let scope = Scope::from_single(&target.relation);
                let predicate = del
                    .selection
                    .as_ref()
                    .map(|e| bind_scalar_expr(e, &scope))
                    .transpose()?;
                let returning = del
                    .returning
                    .map(|items| bind_returning(&target.relation, items))
                    .transpose()?;
                let statement =
                    BoundStatement::Delete(BoundDelete::Single(Box::new(BoundSingleDelete {
                        table_id: mapping.schema.table_id,
                        table_name: mapping.schema.name.clone(),
                        schema: mapping.schema.clone(),
                        relation: mapping.relation.clone(),
                        filter: mapping.visible(predicate)?,
                        returning: mapping.compose_returning(returning)?,
                    })));
                let route = BoundViewRoute::Automatic {
                    table: mapping.schema.name.clone(),
                    checks: Vec::new(),
                    statement: Box::new(statement),
                };
                let stamps = mapping.stamps(self.event);
                self.finish(QueryBindings::default(), stamps, route)
            }
            Route::Trigger {
                name,
                condition,
                actions,
            } => {
                let returning = del
                    .returning
                    .map(|items| bind_returning(&target.image(), items))
                    .transpose()?;
                let query = self.candidates(db, target, del.selection.as_ref(), keys)?;
                let stamps = self.own_stamp();
                let route = BoundViewRoute::Trigger(BoundTriggerWrite {
                    trigger: name,
                    columns: self.entry.columns.clone(),
                    input: BoundTriggerInput::Delete { query },
                    condition,
                    actions,
                    returning,
                });
                self.finish(QueryBindings::default(), stamps, route)
            }
        }
    }

    fn target_alias<'a>(
        &self,
        alias: Option<&'a ast::TableAlias>,
    ) -> Result<Option<&'a ast::Ident>> {
        match alias {
            Some(a) if !a.columns.is_empty() => self.unsupported("a column alias list"),
            alias => Ok(alias.map(|a| &a.name)),
        }
    }

    /// `SELECT * FROM view WHERE predicate`, which keeps every occurrence of a repeated row.
    fn candidates(
        &self,
        db: &SessionCatalog<'_>,
        target: ExpandedTarget,
        predicate: Option<&AstExpr>,
        keys: &CteExtensions,
    ) -> Result<Box<BoundQuery>> {
        let mut ctx = BinderCtx::new(db, keys);
        ctx.next_cte_id = target.next_cte_id;
        let from = BoundFrom::new(target.relation);
        let scope = Scope::of_from(&from);
        let filter = predicate
            .map(|e| bind_hir_expr(&mut ctx, e, &scope, &[], ExprFlags::SCALAR_ONLY))
            .transpose()?;
        let (output_columns, select_exprs): (Vec<_>, Vec<_>) =
            scope.star_columns(None).into_iter().unzip();
        Ok(Box::new(BoundQuery {
            bindings: None,
            expanded_view: None,
            ctes: Vec::new(),
            body: BoundSetExpr::Select(Box::new(BoundSelect {
                from: Some(from),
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
        }))
    }
}
