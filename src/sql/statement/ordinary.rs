//! Ordinary views: how they are created and checked, and what their definitions mean.
use super::trigger::bind_stored_trigger;
use super::view_dml::validate_check_option;
use super::*;
use crate::rights::{Creator, RightsStamp, rights_changed, unbound};
use crate::sql::ir::lower::{collect_subtree_col_refs, lower_query};
use crate::sql::ir::{NodeId, RelNode, TableColRef};
use crate::sql::opt::stats::node_has_non_deterministic_expr;
use crate::udf::{MetadataOnlyUdf, UdfCallable, WorkerKey};
use std::collections::{BTreeSet, HashSet};

pub(super) fn reject_view_target(db: &SessionCatalog<'_>, name: &str) -> Result<()> {
    if !db.table_exists(name) && db.ordinary_view_id(name).is_some() {
        return Err(Error::SqlPlan(format!(
            "view '{name}' cannot be the target of this statement"
        )));
    }
    Ok(())
}

/// What the token scan of `CREATE VIEW` found. The parser does not keep the query text, and does
/// not know the check clause.
pub(super) struct ViewDefinition {
    pub sql: String,
    pub check_option: ViewCheckOption,
}

pub(super) fn bind_create_view(
    db: &SessionCatalog<'_>,
    cv: ast::CreateView,
    keys: &CteExtensions,
    definition: Option<&ViewDefinition>,
) -> Result<BoundStatement> {
    if cv.or_replace
        || cv.or_alter
        || cv.temporary
        || cv.secure
        || cv.with_no_schema_binding
        || cv.copy_grants
        || cv.to.is_some()
        || cv.params.is_some()
        || cv.comment.is_some()
        || !cv.cluster_by.is_empty()
        || cv.options != ast::CreateTableOptions::None
        || cv
            .columns
            .iter()
            .any(|c| c.data_type.is_some() || c.options.is_some())
    {
        return Err(Error::SqlPlan("unsupported CREATE VIEW options".into()));
    }
    let name = normalize_object_name(&cv.name)?;
    if name.is_empty() {
        return Err(Error::SqlPlan("view name cannot be empty".into()));
    }
    let (sql_definition, check_option) = match definition {
        Some(d) => (d.sql.clone(), d.check_option),
        None => (cv.query.to_string(), ViewCheckOption::None),
    };
    if let Some(caller) = &db.caller {
        caller.check_create_view()?;
    }
    let tokens = definition_tokens(&sql_definition, "views")?;
    let plain = is_plain_select(&cv.query, has_limit_all(&tokens));
    let mut query = bind_query(db, &cv.query, keys)?;
    if !cv.columns.is_empty() && cv.columns.len() != query.output_columns.len() {
        return Err(Error::SqlPlan(
            "CREATE VIEW column list must match query width".into(),
        ));
    }
    for (col, alias) in query.output_columns.iter_mut().zip(cv.columns) {
        col.name = normalize_ident(&alias.name);
    }
    validate_definition(&query)?;
    let bindings = query.bindings.take().expect("root query");
    if bindings.materialized || bindings.tables.keys().any(|id| id.is_temp()) {
        return Err(Error::SqlPlan(
            "ordinary views may only reference permanent tables and ordinary views".into(),
        ));
    }
    let function_ids = bindings.direct_function_ids();
    let mut entry = OrdinaryViewEntry {
        view_id: ViewId::default(),
        name,
        sql_definition,
        columns: Vec::new(),
        source_view_ids: bindings.view_ids(),
        table_bindings: bindings.tables.into_values().collect(),
        function_ids,
        check_option,
        triggers: Vec::new(),
        creator: db.caller.map(|caller| caller.user),
    };
    validate_check_option(db, &entry, &query, plain)?;
    entry.columns = query.output_columns;
    Ok(BoundStatement::CreateView {
        sources: bindings.views.into_iter().collect(),
        entry: Box::new(entry),
        if_not_exists: cv.if_not_exists,
    })
}

fn validate_definition(query: &BoundQuery) -> Result<()> {
    let mut seen = HashSet::new();
    if query.output_columns.is_empty() || set_expr_untyped_nulls(&query.body).contains(&true) {
        return Err(Error::SqlPlan(
            "a view requires typed columns (cast untyped NULL)".into(),
        ));
    }
    for col in &query.output_columns {
        if col.name.is_empty()
            || RESERVED_COLUMN_NAMES.contains(&col.name.as_str())
            || !seen.insert(&col.name)
        {
            return Err(Error::SqlPlan(format!(
                "invalid or duplicate view column '{}'",
                col.name
            )));
        }
    }
    // Apply NU-24 before lowering or optimization can remove any expression or CTE.
    if query
        .bindings
        .as_ref()
        .is_some_and(|b| b.functions.values().any(|f| !f.0.immutable))
    {
        return Err(Error::SqlPlan(
            "volatile functions are not allowed in views".into(),
        ));
    }
    // Validate before optimization. A scan declares a RowId even for SELECT *,
    // so only reject actual references. Include disconnected, unused CTEs.
    let graph = lower_query(query)?;
    let mut consumed = BTreeSet::from_iter(graph.output_cols.iter().copied());
    let mut seen = BTreeSet::new();
    for (i, node) in graph.nodes.iter().enumerate() {
        if node_has_non_deterministic_expr(node) {
            return Err(Error::SqlPlan(
                "volatile functions are not allowed in views".into(),
            ));
        }
        collect_subtree_col_refs(&graph, NodeId(i as u32), &mut seen, &mut consumed);
    }
    if graph.nodes.iter().any(|node| {
        matches!(node, RelNode::Scan { cols, .. }
        if cols.iter().any(|(col, id)| *col == TableColRef::RowId && consumed.contains(id)))
    }) {
        return Err(Error::SqlPlan("_row_id is not allowed in views".into()));
    }
    Ok(())
}

struct OrdinaryCatalog<'a> {
    db: &'a Database,
    tables: &'a [ViewTableBinding],
    functions: &'a [crate::exec::udf::FunctionId],
    creator: Option<Creator>,
    invoker: Option<RightsStamp>,
    boundaries: bool,
    metadata_only: bool,
}

impl RelationCatalog for OrdinaryCatalog<'_> {
    fn lookup_udf(
        &self,
        name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        let snapshot = self.db.function_snapshot();
        let Some(def) = snapshot.get_by_name(name) else {
            return Ok(None);
        };
        if let Some(creator) = &self.creator
            && !creator.can_execute(def.id)
        {
            return Ok(None);
        }
        if !self.functions.contains(&def.id) {
            return Err(Error::InvalidSchema(format!(
                "unknown view function dependency '{name}'"
            )));
        }
        if self.metadata_only {
            return Ok(Some(MetadataOnlyUdf::resolved(def)));
        }
        if !self.db.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: crate::error::UdfUnavailableReason::Disabled,
            });
        }
        let effective = self.creator.as_ref().map(Creator::stamp);
        let key = WorkerKey::for_call(self.db, def.id, effective, self.invoker);
        Ok(Some(
            UdfCallable::new(self.db.udf_runtime().clone(), key, def.clone()).into_resolved(),
        ))
    }

    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |creator: &Creator| creator.read(self.db, name);
        self.creator.as_ref().map(read).transpose()
    }
    fn ordinary_views(&self) -> Option<&dyn OrdinaryViews> {
        Some(self)
    }
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        self.db.registered_view(id)
    }
    fn view_boundaries(&self) -> bool {
        self.boundaries
    }
    fn relation_view(&self, _: &str) -> Option<RelationView> {
        None
    }

    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let Some(mut table) = self.db.relation_table(name)? else {
            return Ok(None);
        };
        let binding = self
            .tables
            .iter()
            .find(|b| b.table_id == table.table_id)
            .ok_or_else(|| Error::InvalidSchema(format!("unknown view dependency '{name}'")))?;
        let visible = binding.visible_columns as usize;
        if !is_schema_prefix(
            binding.schema_version,
            binding.visible_columns,
            &table.schema,
        ) {
            return Err(Error::InvalidSchema(format!(
                "invalid view binding for '{name}'"
            )));
        }
        // Keep the live version for execution stamps. Only name resolution
        // and star expansion use the column prefix visible at CREATE.
        table.schema.columns.truncate(visible);
        Ok(Some(table))
    }
}

/// Whether a table had `columns` columns at `version`, given that every version since has
/// appended one.
pub(super) fn is_schema_prefix(version: u32, columns: u32, schema: &TableSchema) -> bool {
    version > 0
        && schema
            .version
            .checked_sub(version)
            .is_some_and(|added| schema.columns.len() == columns as usize + added as usize)
}

/// Bind everything the catalog stores about a view: its query, check option and triggers.
pub(crate) fn validate_ordinary_view(db: &Database, entry: &OrdinaryViewEntry) -> Result<()> {
    validate_ordinary_view_mode(db, entry, false)
}

/// Validate a stored ordinary view during `Database::open` without requiring UDFs to be enabled
/// or touching UDF runtime machinery (NU-28).
pub(crate) fn validate_ordinary_view_metadata(
    db: &Database,
    entry: &OrdinaryViewEntry,
) -> Result<()> {
    validate_ordinary_view_mode(db, entry, true)
}

fn validate_ordinary_view_mode(
    db: &Database,
    entry: &OrdinaryViewEntry,
    metadata_only: bool,
) -> Result<()> {
    let bound = expand_view(
        db,
        entry,
        false,
        None,
        metadata_only,
        &mut 0,
        &mut ViewExpansion::default(),
    )?;
    validate_definition(&bound)?;
    let plain = bound.expanded_view.as_ref().is_some_and(|v| v.plain);
    validate_check_option(db, entry, &bound, plain)?;
    for trigger in &entry.triggers {
        validate_trigger(db, entry, trigger)?;
    }
    Ok(())
}

pub(crate) fn validate_trigger(
    db: &Database,
    entry: &OrdinaryViewEntry,
    trigger: &ViewTrigger,
) -> Result<()> {
    bind_stored_trigger(db, entry, trigger)
        .map(|_| ())
        .map_err(|e| {
            e.explained(|e| Error::InvalidSchema(format!("trigger '{}': {e}", trigger.name)))
        })
}

/// Bind the definition of a view with the current rights of its creator. `boundaries` applies to
/// the views that it reads. `invoker` partitions UDF workers across distinct callers of the same
/// creator's ordinary view (NU-1).
///
/// If a user created the view and the definition no longer binds, this is
/// [`Error::RightsChanged`]: with the same rights, nothing that a view depends on can change so
/// that it stops to bind.
pub(crate) fn expand_view(
    db: &Database,
    entry: &OrdinaryViewEntry,
    boundaries: bool,
    invoker: Option<RightsStamp>,
    metadata_only: bool,
    next_cte_id: &mut u32,
    expansion: &mut ViewExpansion,
) -> Result<BoundQuery> {
    let view = OrdinaryView::from(entry.clone());
    let provider = OrdinaryViewProvider {
        db,
        invoker,
        metadata_only,
    };
    expand_definition(&provider, &view, boundaries, next_cte_id, expansion)
        .map_err(|error| definition_error(&view, error, expansion.exceeded))
}

/// The error of a definition that does not bind. `exceeded` as in [`ViewFailure`].
fn definition_error(view: &OrdinaryView, error: Error, exceeded: bool) -> Error {
    if view.creator.is_none() || exceeded {
        error
    } else {
        unbound(&view.name, error)
    }
}

impl From<OrdinaryViewEntry> for OrdinaryView {
    fn from(entry: OrdinaryViewEntry) -> Self {
        Self {
            id: entry.view_id,
            name: entry.name,
            sql: entry.sql_definition,
            columns: entry.columns,
            source_views: entry.source_view_ids,
            tables: entry.table_bindings,
            functions: entry.function_ids,
            creator: entry.creator,
        }
    }
}

struct OrdinaryViewProvider<'a> {
    db: &'a Database,
    invoker: Option<RightsStamp>,
    metadata_only: bool,
}

impl OrdinaryViews for OrdinaryViewProvider<'_> {
    fn view(&self, name: &str) -> Option<OrdinaryView> {
        self.db.ordinary_view(name).map(OrdinaryView::from)
    }

    fn catalog<'a>(
        &'a self,
        view: &'a OrdinaryView,
        boundaries: bool,
    ) -> Result<Box<dyn RelationCatalog + 'a>> {
        Ok(Box::new(OrdinaryCatalog {
            db: self.db,
            tables: &view.tables,
            functions: &view.functions,
            creator: Creator::of(self.db, view.creator, &view.name)?,
            invoker: self.invoker,
            boundaries,
            metadata_only: self.metadata_only,
        }))
    }

    fn error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error {
        ordinary_view_error(self.db, view, failure)
    }
}

fn ordinary_view_error(db: &Database, view: &OrdinaryView, failure: ViewFailure) -> Error {
    let ViewFailure {
        error,
        exceeded,
        restricted,
    } = failure;
    let name = &view.name;
    let error = definition_error(view, error, exceeded);
    if matches!(error, Error::Cancelled) {
        return error;
    }
    if restricted && matches!(error, Error::RightsChanged(_)) {
        // The view that lost its right can be a hidden one below this one.
        return rights_changed(name);
    }
    if restricted
        && !exceeded
        && !matches!(
            error,
            Error::MemoryLimitExceeded { .. } | Error::UdfUnavailable { .. }
        )
    {
        // It can name what the user does not see. Users only get to know that something is
        // wrong with the schema.
        return Error::InvalidSchema(format!("view '{name}': {error}"));
    }
    // Nothing protects the sources once the view itself is dropped.
    if db.ordinary_view_id(name) == Some(view.id) {
        error
    } else {
        Error::SqlPlan(format!("view '{name}' changed during binding"))
    }
}

impl OrdinaryViews for Database {
    fn view(&self, name: &str) -> Option<OrdinaryView> {
        self.ordinary_view(name).map(OrdinaryView::from)
    }

    fn catalog<'a>(
        &'a self,
        view: &'a OrdinaryView,
        boundaries: bool,
    ) -> Result<Box<dyn RelationCatalog + 'a>> {
        Ok(Box::new(OrdinaryCatalog {
            db: self,
            tables: &view.tables,
            functions: &view.functions,
            creator: Creator::of(self, view.creator, &view.name)?,
            invoker: None,
            boundaries,
            metadata_only: false,
        }))
    }

    fn error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error {
        ordinary_view_error(self, view, failure)
    }
}

impl OrdinaryViews for SessionCatalog<'_> {
    fn view(&self, name: &str) -> Option<OrdinaryView> {
        self.db.ordinary_view(name).map(OrdinaryView::from)
    }

    fn catalog<'a>(
        &'a self,
        view: &'a OrdinaryView,
        boundaries: bool,
    ) -> Result<Box<dyn RelationCatalog + 'a>> {
        Ok(Box::new(OrdinaryCatalog {
            db: self.db,
            tables: &view.tables,
            functions: &view.functions,
            creator: Creator::of(self.db, view.creator, &view.name)?,
            invoker: self.caller.map(|c| c.stamp()),
            boundaries,
            metadata_only: false,
        }))
    }

    fn error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error {
        ordinary_view_error(self.db, view, failure)
    }
}

impl OrdinaryViews for OrdinaryCatalog<'_> {
    fn view(&self, name: &str) -> Option<OrdinaryView> {
        self.db.ordinary_view(name).map(OrdinaryView::from)
    }

    fn catalog<'a>(
        &'a self,
        view: &'a OrdinaryView,
        boundaries: bool,
    ) -> Result<Box<dyn RelationCatalog + 'a>> {
        Ok(Box::new(OrdinaryCatalog {
            db: self.db,
            tables: &view.tables,
            functions: &view.functions,
            creator: Creator::of(self.db, view.creator, &view.name)?,
            invoker: self.invoker,
            boundaries,
            metadata_only: self.metadata_only,
        }))
    }

    fn error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error {
        ordinary_view_error(self.db, view, failure)
    }
}

impl BoundStatement {
    /// The outer query owns the bindings for its subqueries and CTEs.
    pub(crate) fn query_bindings(&self) -> Option<&QueryBindings> {
        let q = match self {
            Self::Query(q) | Self::CreateMaterializedView { query: q, .. } => q,
            Self::CreateTableAs { query, .. } => query,
            Self::Insert(BoundInsert {
                source: BoundInsertSource::Query(q),
                ..
            }) => q,
            Self::Update(BoundUpdate::Joined(u)) => &u.query,
            Self::Delete(BoundDelete::Joined(d)) => &d.query,
            Self::Merge(m) => &m.query,
            Self::ViewWrite(w) => return Some(&w.bindings),
            Self::Explain { statement, .. } => return statement.query_bindings(),
            _ => return None,
        };
        q.bindings.as_deref()
    }

    pub(crate) fn trigger_stamps(&self) -> &[TriggerStamp] {
        match self {
            Self::ViewWrite(w) => &w.stamps,
            Self::Explain { statement, .. } => statement.trigger_stamps(),
            _ => &[],
        }
    }
}

pub(super) fn reject_view_functions(query: &BoundQuery) -> Result<()> {
    if query
        .bindings
        .as_ref()
        .is_some_and(|b| !b.functions.is_empty())
    {
        return Err(Error::SqlPlan(
            "native functions are not supported in view definitions".into(),
        ));
    }
    Ok(())
}

pub(crate) fn reject_ordinary_sources(query: &BoundQuery) -> Result<()> {
    reject_view_functions(query)?;
    if query.bindings.as_ref().is_some_and(|b| !b.views.is_empty()) {
        return Err(Error::ViewNotIncremental(
            "materialized views cannot reference ordinary views".into(),
        ));
    }
    Ok(())
}
