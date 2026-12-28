//! Replace an ordinary view by its definition, bound like a derived table with its own names.

use super::*;

/// The stored definition of an ordinary view.
#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct OrdinaryView {
    #[doc(hidden)]
    pub id: ViewId,
    #[doc(hidden)]
    pub name: String,
    /// The query alone, without a check clause.
    #[doc(hidden)]
    pub sql: String,
    #[doc(hidden)]
    pub columns: Vec<ColumnMeta>,
    /// Ascending, like the tables.
    #[doc(hidden)]
    pub source_views: Vec<ViewId>,
    /// The tables as they were when the view was created.
    #[doc(hidden)]
    pub tables: Vec<ViewTableBinding>,
    /// Native scalar functions directly referenced by the view, ascending and unique.
    #[doc(hidden)]
    pub functions: Vec<crate::exec::udf::FunctionId>,
    /// The user with whose rights the definition runs, `None` for the host. The binder only hands
    /// it to [`OrdinaryViews::catalog`].
    #[doc(hidden)]
    pub creator: Option<UserId>,
}

/// Where the binder finds ordinary views.
#[doc(hidden)]
pub trait OrdinaryViews {
    fn view(&self, name: &str) -> Option<OrdinaryView>;

    /// What the names in the definition of `view` mean: the tables as they were, with the rights
    /// that its creator has now. An error if the creator is gone. `boundaries` is
    /// [`RelationCatalog::view_boundaries`] for the views that it reads.
    fn catalog<'a>(
        &'a self,
        view: &'a OrdinaryView,
        boundaries: bool,
    ) -> Result<Box<dyn RelationCatalog + 'a>>;

    /// What a statement gets to see that names `view`.
    fn error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error;
}

/// Why the definition of a view cannot be used.
#[doc(hidden)]
pub struct ViewFailure {
    /// It can name what the user of the statement does not see.
    #[doc(hidden)]
    pub error: Error,
    /// Whether [a limit](ViewExpansion::exceeded) is the reason.
    #[doc(hidden)]
    pub exceeded: bool,
    /// Whether the view was read with [rights](ReadAccess), so not by the host.
    #[doc(hidden)]
    pub restricted: bool,
}

#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct ViewExpansion {
    #[doc(hidden)]
    pub depth: usize,
    #[doc(hidden)]
    pub count: usize,
    /// Set if a limit is the reason why the statement cannot be bound.
    #[doc(hidden)]
    pub exceeded: bool,
}

/// Bind the definition of `view`. The error is not yet meant for the user of a statement, see
/// [`OrdinaryViews::error`].
#[doc(hidden)]
pub fn expand_definition(
    views: &dyn OrdinaryViews,
    view: &OrdinaryView,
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
    let catalog = views.catalog(view, boundaries)?;
    let tokens = definition_tokens(&view.sql, "views")?;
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
            let mut ctx = BinderCtx::new(&*catalog, keys);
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
            if ctx.bindings.view_ids() != view.source_views
                || !ctx
                    .bindings
                    .tables
                    .keys()
                    .copied()
                    .eq(view.tables.iter().map(|b| b.table_id))
                || ctx.bindings.direct_function_ids() != view.functions
                || bound.output_columns.len() != view.columns.len()
            {
                return Err(Error::InvalidSchema(format!(
                    "view '{}' bindings changed",
                    view.name
                )));
            }
            for (col, saved) in bound.output_columns.iter_mut().zip(&view.columns) {
                col.name.clone_from(&saved.name);
                if col != saved {
                    return Err(Error::InvalidSchema(format!(
                        "view '{}' output changed",
                        view.name
                    )));
                }
            }
            bound.expanded_view = Some(ExpandedView {
                id: view.id,
                plain,
                functions: ctx.bindings.all_function_ids(),
            });
            Ok(bound)
        },
    )
}

/// Tokens of SQL that the catalog stores. `owner` says whose, for errors.
#[doc(hidden)]
pub fn definition_tokens(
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
