use std::sync::Arc;

use super::*;
use crate::sql::ir::MirExpr;
use crate::types::RelationId;

/// Base table metadata a relation reference binds against.
#[doc(hidden)]
pub struct RelationTable {
    pub table_id: TableId,
    pub schema: TableSchema,
    pub indexes: Vec<IndexDef>,
}

/// Materialized view metadata a relation reference binds against.
#[doc(hidden)]
pub struct RelationView {
    pub registration_id: u64,
    pub columns: Vec<ColumnMeta>,
    /// Whether it has rows to read. A query over any other view fails.
    pub has_contents: bool,
}

/// What the user of a statement or the creator of a definition reads of one relation (UP-9).
#[doc(hidden)]
pub struct ReadAccess {
    /// What the name meant when the rights were looked up.
    #[doc(hidden)]
    pub relation: RelationId,
    /// Ascending positions. `None` for all columns, also those added later.
    #[doc(hidden)]
    pub columns: Option<Vec<u32>>,
    /// Over the columns of the relation, where `ColId(i)` is column `i`. Only the rows for which it
    /// is `TRUE` are readable.
    #[doc(hidden)]
    pub condition: Option<Arc<MirExpr>>,
}

impl ReadAccess {
    #[doc(hidden)]
    pub fn shows_column(&self, position: usize) -> bool {
        has_column(self.columns.as_deref(), position)
    }
}

/// Whether `columns` has the column at `position`, see [`ReadAccess::columns`].
#[doc(hidden)]
pub fn has_column(columns: Option<&[u32]>, position: usize) -> bool {
    columns.is_none_or(|columns| {
        u32::try_from(position).is_ok_and(|p| columns.binary_search(&p).is_ok())
    })
}

/// Name resolution for queries. In `fdb`, the live catalog implements it for statements, and
/// others for the stored definitions of views.
#[doc(hidden)]
pub trait RelationCatalog {
    /// Resolve a callable in this binding context. Closed contexts and hidden names return None.
    fn lookup_udf(&self, name: &str) -> Result<Option<crate::exec::udf::ResolvedUdf>>;
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>>;
    fn relation_view(&self, name: &str) -> Option<RelationView>;
    /// The views that are replaced by their definitions, if there can be any.
    fn ordinary_views(&self) -> Option<&dyn OrdinaryViews> {
        None
    }
    /// Whether every ordinary view is a boundary (UP-10), see `SqlSession::set_view_boundaries`.
    fn view_boundaries(&self) -> bool {
        false
    }
    /// The registration of a materialized view that a name can refer to.
    fn registered_view(&self, id: ViewId) -> Option<u64>;
    /// How the user of a statement or the creator of a definition reads a relation, or an error if
    /// it may not. `None` for the host, which reads everything. There is no default, because a
    /// catalog that forgets this would show all rows.
    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>>;
}

/// Bind the stored text of a view definition. Only a single query is accepted, so a catalog
/// page can never make recovery run DDL or DML. The parser limits are those of `CREATE`.
#[doc(hidden)]
pub fn bind_view_definition(catalog: &dyn RelationCatalog, sql: &str) -> Result<BoundQuery> {
    bind_classified_definition(catalog, sql).map(|(query, _)| query)
}

/// Like [`bind_view_definition`], where `parameters` are the types of `$1`, `$2` and so on. In the
/// definitions of `fdb`, parameters have no type, and checking the view refuses them.
#[doc(hidden)]
pub fn bind_parameterized_definition(
    catalog: &dyn RelationCatalog,
    sql: &str,
    parameters: &[DataType],
) -> Result<BoundQuery> {
    bind_definition(catalog, sql, Some(DeclaredParams::Types(parameters))).map(|(query, _)| query)
}

/// Like [`bind_view_definition`], where `values` are the concrete values of `$1`, `$2` and so on.
/// Each non-null value is validated against its own [`DataType`] (catching malformed lists) and
/// supplies its type during binding; [`Value::Null`] stays untyped like a SQL `NULL` literal.
#[doc(hidden)]
pub fn bind_parameterized_values(
    catalog: &dyn RelationCatalog,
    sql: &str,
    values: &[Value],
) -> Result<BoundQuery> {
    for (number, value) in (1..).zip(values.iter()) {
        if let Some(dt) = value_data_type(value) {
            value.validate_for_column(&crate::types::ColumnDef::new(
                format!("${number}"),
                dt,
                true,
            ))?;
        }
    }
    bind_definition(catalog, sql, Some(DeclaredParams::Values(values))).map(|(query, _)| query)
}

/// Like [`bind_view_definition`], and tell whether the query [is plain](is_plain_select).
#[doc(hidden)]
pub fn bind_classified_definition(
    catalog: &dyn RelationCatalog,
    sql: &str,
) -> Result<(BoundQuery, bool)> {
    bind_definition(catalog, sql, None)
}

fn bind_definition(
    catalog: &dyn RelationCatalog,
    sql: &str,
    parameters: Option<DeclaredParams<'_>>,
) -> Result<(BoundQuery, bool)> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    let limit_all = has_limit_all(&tokens);
    parse_single_statement(
        tokens,
        "empty materialized view definition",
        "a materialized view definition must be a single query",
        |stmt, exts| match stmt {
            AstStmt::Query(query) => {
                let plain = is_plain_select(&query, limit_all);
                let mut ctx = BinderCtx::new(catalog, exts);
                ctx.parameters = parameters;
                Ok((bind_root_query(ctx, &query)?, plain))
            }
            _ => Err(Error::SqlPlan(
                "a materialized view definition must be a query".into(),
            )),
        },
    )
}
