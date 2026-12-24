//! Expand a stored query like a derived table, in an isolated name scope.
use super::trigger::bind_stored_trigger;
use super::view_dml::{ExpandedView, is_plain_select, validate_check_option};
use super::*;
use crate::rights::{Creator, ReadAccess, unbound};
use crate::sql::ir::lower::{collect_subtree_col_refs, lower_query};
use crate::sql::ir::{NodeId, RelNode, TableColRef};
use crate::sql::opt::stats::node_has_non_deterministic_expr;
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Only names resolved in the caller's scope can be shadowed by a temporary
/// table. Capture them before a rewrite can remove a join or an unused CTE.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct QueryBindings {
    pub tables: BTreeMap<TableId, ViewTableBinding>,
    pub views: BTreeMap<String, ViewId>,
    materialized: bool,
}

impl QueryBindings {
    pub(super) fn record(&mut self, rel: &BoundRelation) {
        match rel.source {
            BoundSource::Table(table_id) => {
                self.tables.insert(
                    table_id,
                    ViewTableBinding {
                        table_id,
                        schema_version: rel.schema_version.expect("table schema version"),
                        visible_columns: rel.user_col_count as u32,
                    },
                );
            }
            BoundSource::View { .. } => self.materialized = true,
            _ => {}
        }
    }

    fn view_ids(&self) -> Vec<ViewId> {
        let mut ids: Vec<_> = self.views.values().copied().collect();
        ids.sort_unstable();
        ids
    }
}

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
    let mut entry = OrdinaryViewEntry {
        view_id: ViewId::default(),
        name,
        sql_definition,
        columns: Vec::new(),
        source_view_ids: bindings.view_ids(),
        table_bindings: bindings.tables.into_values().collect(),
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

/// The parser drops `LIMIT ALL`, which still makes a view read-only.
pub(super) fn has_limit_all(tokens: &[sqlparser::tokenizer::TokenWithSpan]) -> bool {
    let sig: Vec<&Token> = tokens
        .iter()
        .map(|t| &t.token)
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    sig.windows(2)
        .any(|w| is_unquoted_kw(w[0], "limit") && is_unquoted_kw(w[1], "all"))
}

/// Tokens of SQL that the catalog stores. `owner` says whose, for errors.
pub(super) fn definition_tokens(
    sql: &str,
    owner: &str,
) -> Result<Vec<sqlparser::tokenizer::TokenWithSpan>> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    if tokens
        .iter()
        .any(|t| matches!(t.token, Token::Placeholder(_)))
    {
        return Err(Error::SqlPlan(format!(
            "parameters are not allowed in {owner}"
        )));
    }
    Ok(tokens)
}

struct OrdinaryCatalog<'a> {
    db: &'a Database,
    entry: &'a OrdinaryViewEntry,
    creator: Option<Creator>,
    boundaries: bool,
}

impl RelationCatalog for OrdinaryCatalog<'_> {
    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |creator: &Creator| creator.read(self.db, name);
        self.creator.as_ref().map(read).transpose()
    }
    fn ordinary_database(&self) -> Option<&Database> {
        Some(self.db)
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
            .entry
            .table_bindings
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

#[derive(Clone, Copy, Default)]
pub(super) struct ViewExpansion {
    pub(super) depth: usize,
    pub(super) count: usize,
    /// Set if a limit is the reason why the statement cannot be bound.
    pub(super) exceeded: bool,
}

/// Bind everything the catalog stores about a view: its query, check option and triggers.
pub(crate) fn validate_ordinary_view(db: &Database, entry: &OrdinaryViewEntry) -> Result<()> {
    let bound = expand_view(db, entry, false, &mut 0, &mut ViewExpansion::default())?;
    validate_definition(&bound)?;
    let plain = bound.expanded_view.is_some_and(|v| v.plain);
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
/// the views that it reads.
///
/// If a user created the view and the definition no longer binds, this is
/// [`Error::RightsChanged`]: with the same rights, nothing that a view depends on can change so
/// that it stops to bind.
pub(super) fn expand_view(
    db: &Database,
    entry: &OrdinaryViewEntry,
    boundaries: bool,
    next_cte_id: &mut u32,
    expansion: &mut ViewExpansion,
) -> Result<BoundQuery> {
    expand_definition(db, entry, boundaries, next_cte_id, expansion).map_err(|err| {
        if entry.creator.is_none() || expansion.exceeded {
            err
        } else {
            unbound(&entry.name, err)
        }
    })
}

fn expand_definition(
    db: &Database,
    entry: &OrdinaryViewEntry,
    boundaries: bool,
    next_cte_id: &mut u32,
    expansion: &mut ViewExpansion,
) -> Result<BoundQuery> {
    // Limit both chains and exponentially branching graphs before building HIR.
    if expansion.depth >= 32 || expansion.count >= 256 {
        expansion.exceeded = true;
        return Err(Error::SqlPlan(
            "ordinary view expansion limit exceeded".into(),
        ));
    }
    let catalog = OrdinaryCatalog {
        db,
        entry,
        creator: Creator::of(db, entry.creator, &entry.name)?,
        boundaries,
    };
    let tokens = definition_tokens(&entry.sql_definition, "views")?;
    let limit_all = has_limit_all(&tokens);
    parse_single_statement(
        tokens,
        "empty view definition",
        "expected a single view query",
        |stmt, keys| {
            let AstStmt::Query(query) = stmt else {
                return Err(Error::SqlPlan("a view definition must be a query".into()));
            };
            check_ast_query_budget(&query)?;
            let plain = is_plain_select(&query, limit_all);
            let mut ctx = BinderCtx::new(&catalog, keys);
            ctx.next_cte_id = *next_cte_id;
            ctx.expansion = ViewExpansion {
                depth: expansion.depth + 1,
                count: expansion.count + 1,
                ..*expansion
            };
            let bound = bind_query_ctx(&mut ctx, &query, &[]);
            *next_cte_id = ctx.next_cte_id;
            *expansion = ViewExpansion {
                depth: expansion.depth,
                ..ctx.expansion
            };
            let mut bound = bound?;
            if ctx.bindings.view_ids() != entry.source_view_ids
                || !ctx
                    .bindings
                    .tables
                    .keys()
                    .copied()
                    .eq(entry.table_bindings.iter().map(|b| b.table_id))
                || bound.output_columns.len() != entry.columns.len()
            {
                return Err(Error::InvalidSchema(format!(
                    "view '{}' bindings changed",
                    entry.name
                )));
            }
            for (col, saved) in bound.output_columns.iter_mut().zip(&entry.columns) {
                col.name.clone_from(&saved.name);
                if col != saved {
                    return Err(Error::InvalidSchema(format!(
                        "view '{}' output changed",
                        entry.name
                    )));
                }
            }
            bound.expanded_view = Some(ExpandedView {
                id: entry.view_id,
                plain,
            });
            Ok(bound)
        },
    )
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

impl BoundQuery {
    pub(crate) fn reject_ordinary_sources(&self) -> Result<()> {
        if self.bindings.as_ref().is_some_and(|b| !b.views.is_empty()) {
            return Err(Error::ViewNotIncremental(
                "materialized views cannot reference ordinary views".into(),
            ));
        }
        Ok(())
    }
}
