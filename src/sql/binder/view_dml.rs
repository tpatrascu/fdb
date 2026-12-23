//! `INSERT`, `UPDATE` and `DELETE` with an ordinary view as their target.
//!
//! A trigger for the event on the named view handles the statement. Otherwise a chain of simple
//! projections and filters over one table is rewritten into a statement on that table. The
//! rewrite composes expressions down to base columns, so it keeps the table's index paths.
//!
//! [`resolve_view_chain`] classifies materialized views the same way, for Z-set deltas. SQL
//! statements cannot write to them. For a user, its right to the relation is one more view on top.
use std::sync::Arc;

use super::trigger::{bind_stored_trigger, nullable_columns, reject_default};
use super::*;
use crate::db::TriggerGenerations;
use crate::dbsp::view::MaterializedView;
use crate::ingest::RelationId;
use crate::page::meta::{TriggerEvent, ViewCheckOption};
use crate::rights::{Creator, WriteAccess, WritePolicies, WritePolicy, row_condition, unbound};
use crate::sql::expr::combine_conjuncts;
use crate::types::UserId;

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

/// One view between the target and the table, or what the creator of a view reads of the relation
/// below it.
#[derive(Default)]
struct ViewLevel {
    id: ViewId,
    name: String,
    /// The user that created the view.
    creator: Option<UserId>,
    /// Set if this is not a view, but the rights of the creator of the view above to `name`.
    right: Option<CreatorRight>,
    check: ViewCheckOption,
    triggers: Vec<(TriggerEvent, String)>,
    generations: TriggerGenerations,
    /// Output expressions and the filter, over the columns of the level below.
    outputs: Vec<BoundExpr>,
    filter: Option<BoundExpr>,
    /// Set for a materialized view.
    registration_id: Option<u64>,
}

struct CreatorRight {
    access: WriteAccess,
    /// All columns of the relation.
    columns: Vec<ColumnMeta>,
}

/// An automatically updatable view.
struct ViewMapping {
    /// From the named view down to the one that reads the table.
    levels: Vec<ViewLevel>,
    /// The table column each output of the named view writes, unless it is read-only.
    writable: Vec<Option<usize>>,
    /// The table column each output shows unchanged. Unlike `writable`, several can show one.
    bare: Vec<Option<usize>>,
    /// For the position of each [`CreatorRight`] in `levels`, the table column that each column of
    /// its relation writes.
    writable_below: Vec<(usize, Vec<Option<usize>>)>,
    /// The columns of the table that the lowest view can see.
    visible_columns: usize,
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

impl ViewLevel {
    fn ordinary(entry: &OrdinaryViewEntry, generations: TriggerGenerations) -> Self {
        let triggers = entry.triggers.iter();
        Self {
            id: entry.view_id,
            name: entry.name.clone(),
            creator: entry.creator,
            check: entry.check_option,
            triggers: triggers.map(|t| (t.event, t.name.clone())).collect(),
            generations,
            ..Self::default()
        }
    }

    fn materialized(db: &Database, view: &MaterializedView) -> Self {
        Self {
            id: view.view_id(),
            name: view.name().into(),
            creator: db.relation_creator(RelationId::View(view.view_id())),
            registration_id: Some(view.registration_id()),
            ..Self::default()
        }
    }

    /// What `creator` reads of a relation below its view.
    fn restriction(
        db: &Database,
        creator: &Creator,
        restricted: &RestrictedRelation,
    ) -> Result<Self> {
        let relation = &restricted.relation;
        let columns: Vec<_> = (relation.columns[..relation.user_col_count].iter())
            .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, c.nullable))
            .collect();
        let access = creator.write(db, &relation.name)?;
        let output = |&index: &usize| BoundExpr::ColumnRef {
            index,
            name: columns[index].name.clone(),
            data_type: columns[index].data_type,
        };
        Ok(Self {
            name: relation.name.clone(),
            filter: row_condition(access.read.right(), &columns)?,
            outputs: restricted.columns.iter().map(output).collect(),
            right: Some(CreatorRight { access, columns }),
            ..Self::default()
        })
    }

    fn is_view(&self) -> bool {
        self.right.is_none()
    }
}

/// Bind the definition of a materialized view against the columns its tables had when it was
/// created, and tell whether it [is plain](is_plain_select).
fn bind_materialized(db: &Database, view: &MaterializedView) -> Result<(BoundQuery, bool)> {
    // Its rows are gone or about to be if its creator lost a right.
    view.check_live()?;
    let catalog = SavedCatalog::of_view(db, view)?;
    bind_classified_definition(&catalog, view.sql_definition())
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
        Self::walk(db, ViewLevel::ordinary(entry, generations), query, plain)
    }

    /// Follow the definitions from the view `top` down to the table.
    fn walk(db: &Database, top: ViewLevel, query: &BoundQuery, plain: bool) -> Result<Self> {
        let top_name = top.name.clone();
        let mut levels = Vec::new();
        let mut next = Some((top, plain));
        let mut query = query;
        // A materialized view is not expanded where it is read, so its definition is bound here.
        let mut stored;
        let table = loop {
            let (level, plain) = next.take().expect("set before each round");
            let (rel, outputs, filter) = simple_select(query, plain).map_err(|why| {
                let who = if levels.is_empty() {
                    "it".to_string()
                } else {
                    format!("view '{}' below it", level.name)
                };
                Error::SqlPlan(format!(
                    "view '{top_name}' is not automatically updatable: {who} {why}"
                ))
            })?;
            let creator = level.creator;
            levels.push(ViewLevel {
                outputs,
                filter,
                ..level
            });
            let rel = match &rel.source {
                BoundSource::Restricted(restricted) => {
                    let creator = Creator::of(db, creator, &top_name)?;
                    let creator = creator.ok_or_else(|| changed(&rel.name))?;
                    // Its rights can have changed since the definition was bound.
                    let level = ViewLevel::restriction(db, &creator, restricted);
                    levels.push(level.map_err(|e| unbound(&top_name, e))?);
                    &restricted.relation
                }
                _ => rel,
            };
            match &rel.source {
                BoundSource::Table(_) => break rel,
                BoundSource::View { registration_id } => {
                    let view = db
                        .get_view(&rel.name)
                        .filter(|view| view.registration_id() == *registration_id)
                        .ok_or_else(|| changed(&rel.name))?;
                    let plain;
                    (stored, plain) = bind_materialized(db, &view)?;
                    next = Some((ViewLevel::materialized(db, &view), plain));
                    query = &stored;
                }
                BoundSource::Derived(q) if q.expanded_view.is_some() => {
                    let source = q.expanded_view.expect("checked");
                    let (level, generations) = db
                        .ordinary_view_state(source.id)
                        .ok_or_else(|| changed(&rel.name))?;
                    next = Some((ViewLevel::ordinary(&level, generations), source.plain));
                    query = q;
                }
                _ => {
                    return Err(Error::SqlPlan(format!(
                        "view '{top_name}' is not automatically updatable: '{}' is not a table or \
                         view",
                        rel.name
                    )));
                }
            }
        };

        let mut writable: Vec<_> = (0..table.user_col_count).map(Some).collect();
        let mut bare = writable.clone();
        let mut writable_below = Vec::new();
        for (i, level) in levels.iter().enumerate().rev() {
            if level.right.is_some() {
                writable_below.push((i, writable.clone()));
            }
            let through = |columns: &[Option<usize>]| -> Vec<Option<usize>> {
                let column = |e: &BoundExpr| match e {
                    BoundExpr::ColumnRef { index, .. } => columns.get(*index).copied().flatten(),
                    _ => None,
                };
                level.outputs.iter().map(column).collect()
            };
            bare = through(&bare);
            let mapped = through(&writable);
            // Two outputs could be given different values for the same column.
            writable = mapped
                .iter()
                .map(|col| col.filter(|_| mapped.iter().filter(|c| *c == col).count() == 1))
                .collect();
            if writable.iter().all(Option::is_none) {
                return Err(Error::SqlPlan(format!(
                    "view '{top_name}' is not automatically updatable: view '{}' has no writable \
                     column",
                    level.name
                )));
            }
        }

        // The definition only sees the columns the table had when the view was created. That of a
        // materialized view was also bound with the version from then. Columns are only appended.
        let saved = levels.iter().any(|level| level.registration_id.is_some());
        let relation = bind_relation(db, &table.name, None, 0)?;
        let BoundSource::Table(table_id) = relation.source else {
            return Err(changed(&table.name));
        };
        let schema = db.table_schema(table_id)?;
        if relation.source != table.source
            || relation.schema_version != table.schema_version && !saved
            || relation.schema_version != Some(schema.version)
        {
            return Err(changed(&table.name));
        }
        Ok(Self {
            levels,
            writable,
            bare,
            writable_below,
            visible_columns: table.user_col_count,
            relation,
            schema,
        })
    }

    /// The table `name` itself, without any view.
    fn of_table(db: &Database, name: &str) -> Result<Self> {
        let relation = bind_relation(db, name, None, 0)?;
        let BoundSource::Table(table_id) = relation.source else {
            return Err(changed(name));
        };
        let schema = db.table_schema(table_id)?;
        if relation.schema_version != Some(schema.version) {
            return Err(changed(name));
        }
        let columns: Vec<_> = (0..relation.user_col_count).map(Some).collect();
        Ok(Self {
            levels: Vec::new(),
            writable: columns.clone(),
            bare: columns,
            writable_below: Vec::new(),
            visible_columns: relation.user_col_count,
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

    /// The filters of the levels from `first` down to the table, innermost first.
    fn filters(&self, first: usize) -> Result<Vec<BoundExpr>> {
        let mut terms = Vec::new();
        for (i, level) in self.levels.iter().enumerate().skip(first).rev() {
            if let Some(filter) = &level.filter {
                terms.push(self.compose(filter.clone(), i + 1)?);
            }
        }
        Ok(terms)
    }

    /// What the creators of the views may write, each to the relation that its view reads, and what
    /// `access` allows for the named relation, whose columns are `columns`.
    fn policy(
        &self,
        name: &str,
        access: Option<(&WriteAccess, &[ColumnMeta])>,
    ) -> Result<Option<WritePolicy>> {
        let mut policy = WritePolicy::new(name);
        if let Some((access, columns)) = access {
            policy.limit(
                access,
                columns,
                &self.writable,
                self.visible(row_condition(access.read.right(), columns)?)?,
                &self.schema,
                |condition| self.compose(condition, 0),
            )?;
        }
        for (level, writable) in &self.writable_below {
            let right = self.levels[*level].right.as_ref().expect("recorded for it");
            policy.limit(
                &right.access,
                &right.columns,
                writable,
                combine_conjuncts(self.filters(*level)?),
                &self.schema,
                |condition| self.compose(condition, level + 1),
            )?;
        }
        Ok(policy.has_limits().then_some(policy))
    }

    /// [`Self::policy`] for a statement of the host.
    fn policies(&self, name: &str) -> Result<Option<Arc<WritePolicies>>> {
        let policy = self.policy(name, None)?;
        let table = |policy| [(self.schema.table_id, Arc::new(policy))].into();
        Ok(policy.map(table).map(Arc::new))
    }

    /// The filters of all levels, innermost first, and then the caller's predicate.
    fn visible(&self, predicate: Option<BoundExpr>) -> Result<Option<BoundExpr>> {
        let mut terms = self.filters(0)?;
        if let Some(predicate) = predicate {
            terms.push(self.compose(predicate, 0)?);
        }
        Ok(combine_conjuncts(terms))
    }

    /// Filters a new row must pass, innermost first. The rights of creators are not among them, see
    /// [`Self::policy`].
    fn checks(&self) -> Result<Vec<ViewCheck>> {
        let mut cascade = false;
        let mut required = Vec::new();
        for (i, level) in (self.levels.iter().enumerate()).filter(|(_, level)| level.is_view()) {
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
            .filter(|level| level.is_view())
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

/// A chain of views that Z-set deltas can be written through, see [`crate::ingest`].
pub(crate) struct ViewChain {
    /// The columns of the highest level.
    pub columns: Vec<ColumnMeta>,
    /// The table at the bottom.
    pub table: TableSchema,
    /// From the view that reads the table up to the named one, each with the right of its creator
    /// below it. For a user, its right to read the named relation follows.
    pub levels: Vec<ViewChainLevel>,
    /// The table column each output writes, unless it is read-only.
    pub writable: Vec<Option<usize>>,
    /// The table column each output shows unchanged.
    pub bare: Vec<Option<usize>>,
    /// What the user and the creators of the views may write to the table.
    pub policy: Option<WritePolicy>,
}

pub(crate) struct ViewChainLevel {
    pub name: String,
    /// `None` for the right of a user or a creator.
    pub identity: Option<ViewIdentity>,
    /// Over the columns of the level below.
    pub filter: Option<BoundExpr>,
    /// Each has the type of its column, see [`typed`].
    pub outputs: Vec<BoundExpr>,
}

/// What a view was when it was resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ViewIdentity {
    Ordinary {
        id: ViewId,
        generations: TriggerGenerations,
    },
    Materialized {
        name: String,
        registration_id: u64,
    },
}

/// Classify the ordinary or materialized view `name`. `None` if there is no such view.
///
/// With `access`, the relation is the one that a user names, which can also be a table. The chain
/// then only shows what the user reads.
///
/// Fails with [`Error::SqlPlan`] if deltas cannot be written through it.
pub(crate) fn resolve_view_chain(
    db: &Database,
    name: &str,
    access: Option<&WriteAccess>,
) -> Result<Option<ViewChain>> {
    let mapping;
    let mut columns;
    let relation;
    if access.is_some()
        && let Ok(id) = db.table_id(name)
    {
        mapping = ViewMapping::of_table(db, name)?;
        if mapping.schema.table_id != id {
            return Err(changed(name));
        }
        relation = RelationId::Table(id);
        columns = (mapping.schema.columns.iter())
            .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, c.nullable))
            .collect();
    } else if let Some(id) = db.ordinary_view_id(name) {
        relation = RelationId::View(id);
        let (entry, generations) = db.ordinary_view_state(id).ok_or_else(|| changed(name))?;
        let query = expand_view(db, &entry, false, &mut 0, &mut ViewExpansion::default())?;
        let plain = query.expanded_view.is_some_and(|view| view.plain);
        mapping = ViewMapping::new(db, &entry, generations, &query, plain)?;
        columns = entry.columns;
    } else if let Some(view) = db.get_view(name) {
        let (query, plain) = bind_materialized(db, &view)?;
        mapping = ViewMapping::walk(db, ViewLevel::materialized(db, &view), &query, plain)?;
        columns = view_columns(&view);
        relation = RelationId::View(view.view_id());
    } else {
        return Ok(None);
    }
    // A delta can contain any change, and a trigger may do something else with it.
    for level in &mapping.levels {
        if let Some((event, trigger)) = level.triggers.first() {
            return Err(Error::SqlPlan(format!(
                "view '{}' has the INSTEAD OF {} trigger '{trigger}'",
                level.name,
                event.name()
            )));
        }
    }

    let policy = mapping.policy(name, access.map(|access| (access, columns.as_slice())))?;
    let mut right = None;
    // The outputs of the named relation that the chain shows.
    let mut shown: Vec<usize> = (0..columns.len()).collect();
    if let Some(access) = access {
        // The name was looked up twice.
        if access.read.relation != relation {
            return Err(changed(name));
        }
        shown.retain(|&column| access.read.shows_column(column));
        let filter = row_condition(access.read.right(), &columns)?;
        let output = |&index: &usize| BoundExpr::ColumnRef {
            index,
            name: columns[index].name.clone(),
            data_type: columns[index].data_type,
        };
        right = Some(ViewChainLevel {
            name: name.into(),
            identity: None,
            filter,
            outputs: shown.iter().map(output).collect(),
        });
        columns = shown.iter().map(|&c| columns[c].clone()).collect();
    }

    let mut levels = Vec::with_capacity(mapping.levels.len() + 1);
    let mut width = mapping.visible_columns;
    for level in mapping.levels.into_iter().rev() {
        let mut in_range = true;
        for expr in level.outputs.iter().chain(&level.filter) {
            expr.visit_nodes(&mut |node| {
                in_range &= !matches!(node, BoundExpr::ColumnRef { index, .. } if *index >= width);
            });
        }
        if !in_range {
            return Err(Error::SqlPlan(format!(
                "view '{}' reads a system column",
                level.name
            )));
        }
        width = level.outputs.len();
        levels.push(ViewChainLevel {
            identity: match level.registration_id {
                Some(registration_id) => Some(ViewIdentity::Materialized {
                    name: level.name.clone(),
                    registration_id,
                }),
                None if level.is_view() => Some(ViewIdentity::Ordinary {
                    id: level.id,
                    generations: level.generations,
                }),
                None => None,
            },
            name: level.name,
            filter: level.filter,
            outputs: level.outputs,
        });
    }
    levels.extend(right);
    Ok(Some(ViewChain {
        columns,
        table: mapping.schema,
        levels,
        writable: shown.iter().map(|&c| mapping.writable[c]).collect(),
        bare: shown.iter().map(|&c| mapping.bare[c]).collect(),
        policy,
    }))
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
        let query = expand_view(db, &self.entry, false, &mut next_cte_id, &mut expansion)?;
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
        db.check_local_write(mapping.schema.table_id)?;
        Ok(Route::Automatic(Box::new(mapping)))
    }

    /// `sources` are the names the rest of the statement used.
    fn finish(
        self,
        mut sources: QueryBindings,
        stamps: Vec<TriggerStamp>,
        policies: Option<Arc<WritePolicies>>,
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
            policies,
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
                let policies = mapping.policies(&self.entry.name)?;
                self.finish(sources, stamps, policies, route)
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
                self.finish(sources, stamps, None, route)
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
                let policies = mapping.policies(&self.entry.name)?;
                self.finish(QueryBindings::default(), stamps, policies, route)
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
                self.finish(QueryBindings::default(), stamps, None, route)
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
                let policies = mapping.policies(&self.entry.name)?;
                self.finish(QueryBindings::default(), stamps, policies, route)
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
                self.finish(QueryBindings::default(), stamps, None, route)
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
