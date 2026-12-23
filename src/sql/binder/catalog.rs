use super::*;
use crate::dbsp::view::MaterializedView;
use crate::ingest::RelationId;
use crate::rights::{Caller, Creator, ReadAccess};
use crate::types::UserId;

/// Base table metadata a relation reference binds against.
pub(crate) struct RelationTable {
    pub table_id: TableId,
    pub schema: TableSchema,
    pub indexes: Vec<IndexDef>,
}

/// Materialized view metadata a relation reference binds against.
pub(crate) struct RelationView {
    pub registration_id: u64,
    pub columns: Vec<ColumnMeta>,
}

/// Name resolution for queries. The live catalog implements it for statements, and
/// [`SavedCatalog`] for rebinding a stored view definition.
pub(crate) trait RelationCatalog {
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>>;
    fn relation_view(&self, name: &str) -> Option<RelationView>;
    fn ordinary_database(&self) -> Option<&Database> {
        None
    }
    /// Whether every ordinary view is a boundary (UP-10), see `SqlSession::set_view_boundaries`.
    fn view_boundaries(&self) -> bool {
        false
    }
    /// The registration of a materialized view that a name can refer to.
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        let view = self.ordinary_database()?.view_by_id(id)?;
        Some(view.registration_id())
    }
    /// How the user of a statement or the creator of a definition reads a relation, or an error if
    /// it may not. `None` for the host.
    fn read_access(&self, _name: &str) -> Result<Option<ReadAccess>> {
        Ok(None)
    }
}

impl RelationCatalog for Database {
    fn ordinary_database(&self) -> Option<&Database> {
        Some(self)
    }
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        SessionCatalog::permanent(self).relation_table(name)
    }
    fn relation_view(&self, name: &str) -> Option<RelationView> {
        SessionCatalog::permanent(self).relation_view(name)
    }
}

impl RelationCatalog for SessionCatalog<'_> {
    fn ordinary_database(&self) -> Option<&Database> {
        Some(self.db)
    }
    fn view_boundaries(&self) -> bool {
        self.view_boundaries
    }
    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |caller: Caller<'_>| caller.read(self.db, name);
        self.caller.map(read).transpose()
    }
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let Ok(table_id) = self.table_id(name) else {
            return Ok(None);
        };
        self.check_complete_table(table_id)?;
        Ok(Some(RelationTable {
            table_id,
            schema: self.table_schema(table_id)?,
            indexes: self.list_indexes(table_id)?,
        }))
    }

    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.get_view(name).map(|view| RelationView {
            registration_id: view.registration_id(),
            columns: view_columns(&view),
        })
    }
}

/// The relations one stored view definition was created against: each base table cut to the
/// columns it had then, and only the upstream views the catalog entry names.
///
/// Binding against the current schema instead would let a later `ADD COLUMN` change `SELECT *`,
/// make an unqualified name ambiguous, or move the `_row_id` column that follows the user
/// columns.
pub(crate) struct SavedCatalog<'a> {
    db: &'a Database,
    tables: &'a [ViewTableBinding],
    views: &'a [ViewId],
    creator: Option<Creator>,
}

impl<'a> SavedCatalog<'a> {
    /// The view need not be in the catalog yet. Fails if `creator` no longer exists.
    pub(crate) fn new(
        db: &'a Database,
        entry: &'a ViewCatalogEntry,
        creator: Option<UserId>,
    ) -> Result<Self> {
        Ok(Self {
            db,
            tables: &entry.table_bindings,
            views: &entry.source_view_ids,
            creator: Creator::of(db, creator, &entry.name)?,
        })
    }

    /// The same for a registered view. An in-memory view has no catalog entry.
    pub(super) fn of_view(db: &'a Database, view: &'a MaterializedView) -> Result<Self> {
        let creator = db.relation_creator(RelationId::View(view.view_id()));
        Ok(Self {
            db,
            tables: view.table_bindings(),
            views: view.source_view_ids(),
            creator: Creator::of(db, creator, view.name())?,
        })
    }
}

impl RelationCatalog for SavedCatalog<'_> {
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        let view = self.db.view_by_id(id)?;
        Some(view.registration_id())
    }

    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |creator: &Creator| creator.read(self.db, name);
        self.creator.as_ref().map(read).transpose()
    }

    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let Some(mut table) = self.db.relation_table(name)? else {
            return Ok(None);
        };
        let Some(binding) = self.tables.iter().find(|b| b.table_id == table.table_id) else {
            return Err(Error::InvalidSchema(format!(
                "stored view definition names table '{name}', which its catalog entry does not list"
            )));
        };
        let visible = binding.visible_columns as usize;
        if visible > table.schema.columns.len() || binding.schema_version > table.schema.version {
            return Err(Error::InvalidSchema(format!(
                "stored view definition expects {visible} columns of table '{name}' at schema \
                 version {}, but the catalog has {} at version {}",
                binding.schema_version,
                table.schema.columns.len(),
                table.schema.version
            )));
        }
        table.schema.columns.truncate(visible);
        table.schema.version = binding.schema_version;
        table.indexes.clear();
        Ok(Some(table))
    }

    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.db
            .get_view(name)
            .filter(|view| self.views.contains(&view.view_id()))
            .map(|view| RelationView {
                registration_id: view.registration_id(),
                columns: view_columns(&view),
            })
    }
}

/// Bind the stored text of a view definition. Only a single query is accepted, so a catalog
/// page can never make recovery run DDL or DML. The parser limits are those of `CREATE`.
pub(crate) fn bind_view_definition(catalog: &dyn RelationCatalog, sql: &str) -> Result<BoundQuery> {
    bind_classified_definition(catalog, sql).map(|(query, _)| query)
}

/// Like [`bind_view_definition`], and tell whether the query [is plain](is_plain_select).
pub(super) fn bind_classified_definition(
    catalog: &dyn RelationCatalog,
    sql: &str,
) -> Result<(BoundQuery, bool)> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    let limit_all = has_limit_all(&tokens);
    parse_single_statement(
        tokens,
        "empty materialized view definition",
        "a materialized view definition must be a single query",
        |stmt, keys| match stmt {
            AstStmt::Query(query) => {
                let plain = is_plain_select(&query, limit_all);
                Ok((bind_query(catalog, &query, keys)?, plain))
            }
            _ => Err(Error::SqlPlan(
                "a materialized view definition must be a query".into(),
            )),
        },
    )
}
