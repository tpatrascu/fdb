use super::*;
use crate::db::Database;
use crate::rights::ReadAccess;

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

/// Bind the stored text of a view definition. Only a single query is accepted, so a catalog
/// page can never make recovery run DDL or DML. The parser limits are those of `CREATE`.
pub(crate) fn bind_view_definition(catalog: &dyn RelationCatalog, sql: &str) -> Result<BoundQuery> {
    bind_classified_definition(catalog, sql).map(|(query, _)| query)
}

/// Like [`bind_view_definition`], and tell whether the query [is plain](is_plain_select).
pub(crate) fn bind_classified_definition(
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
