//! Conditions on the rows of one table, for CDC and for rights.

use super::*;

/// Bind against the enrollment schema even if the table has since been dropped.
/// Also returns how many leading columns the expression needs.
pub(crate) fn bind_cdc_predicate(
    schema: &TableSchema,
    sql: &str,
) -> Result<(crate::exec::vec_expr::VecExpr, usize)> {
    let columns = schema.columns.iter();
    let columns = columns.map(|c| ColumnMeta::new(c.name.clone(), c.data_type, c.nullable));
    bind_row_predicate(&schema.name, columns, sql, "CDC", |expr| {
        let mut invalid = false;
        expr.visit_nodes(&mut |node| {
            if let BoundExpr::InList { list, .. } = node {
                for item in list {
                    let mut refs = std::collections::BTreeSet::new();
                    item.collect_col_refs(&mut refs);
                    invalid |= !refs.is_empty();
                }
            }
        });
        if invalid {
            return Err(Error::SqlPlan("CDC excludes nonconstant IN lists".into()));
        }
        let mut operands = std::collections::BTreeSet::new();
        expr.collect_col_refs(&mut operands);
        Ok((
            crate::exec::vec_expr::VecExpr::from_bound(&expr).compile(),
            operands.last().map_or(0, |index| index + 1),
        ))
    })
}

/// Bind `sql` as a deterministic predicate on the rows of one relation. `role` says in errors what
/// needs it. `check` gets the bound expression while the stack still has room for it.
pub(crate) fn bind_row_predicate<T>(
    relation: &str,
    columns: impl Iterator<Item = ColumnMeta>,
    sql: &str,
    role: &str,
    check: impl FnOnce(BoundExpr) -> Result<T>,
) -> Result<T> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    let depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    crate::stack::with_syntax_headroom(depth.recursive, depth.levels, || {
        let mut parser = Parser::new(&dialect)
            .with_recursion_limit(384)
            .with_tokens_with_locations(tokens);
        let ast = parser
            .parse_expr()
            .map_err(|e| Error::SqlParse(e.to_string()))?;
        if parser.peek_token().token != Token::EOF {
            return Err(Error::SqlParse(format!(
                "{role} requires exactly one expression, found '{}' after it",
                parser.peek_token().token
            )));
        }
        let columns: Vec<_> = columns
            .map(|c| ScopeColumn {
                name: c.name,
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
                hidden: false,
            })
            .collect();
        let relation = BoundRelation {
            // Only the columns are used.
            source: BoundSource::Table(TableId::default()),
            name: relation.into(),
            alias: relation.into(),
            offset: 0,
            width: columns.len(),
            user_col_count: columns.len(),
            columns,
            schema_version: None,
            indexes: vec![],
            boundary: false,
        };
        let expr = bind_scalar_expr(&ast, &Scope::from_single(&relation))?;
        if expr.inferred_type() != Some(DataType::Bool) || expr.has_params() {
            return Err(Error::SqlPlan(format!(
                "{role} requires a Boolean expression without parameters"
            )));
        }
        let mut invalid = false;
        expr.visit_nodes(&mut |node| match node {
            BoundExpr::ColumnRef { name, .. } if name == "_row_id" => invalid = true,
            BoundExpr::ScalarFunc { func, .. } if func.is_non_deterministic() => invalid = true,
            _ => {}
        });
        if invalid {
            return Err(Error::SqlPlan(format!(
                "{role} excludes _row_id and nondeterministic functions"
            )));
        }
        check(expr)
    })
}
