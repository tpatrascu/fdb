use super::*;

/// Parse a SQL string into a single `BoundStatement`.
pub fn parse_and_bind(db: &Database, sql: &str) -> Result<BoundStatement> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    let significant: Vec<&Token> = tokens
        .iter()
        .map(|token| &token.token)
        .filter(|token| !matches!(token, Token::Whitespace(_) | Token::SemiColon))
        .collect();
    if let [Token::Word(word)] = significant.as_slice()
        && word.quote_style.is_none()
        && word.value.eq_ignore_ascii_case("checkpoint")
    {
        return Ok(BoundStatement::Checkpoint);
    }
    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("show"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("indexes"))
    {
        if significant.len() == 2 {
            return Ok(BoundStatement::ShowIndexes { table_name: None });
        }
        if significant.len() == 4
            && matches!(significant[2], Token::Word(w) if w.quote_style.is_none() && (w.value.eq_ignore_ascii_case("on") || w.value.eq_ignore_ascii_case("from")))
            && let Token::Word(tbl) = significant[3]
        {
            let name = if tbl.quote_style.is_some() {
                tbl.value.clone()
            } else {
                tbl.value.to_ascii_lowercase()
            };
            return Ok(BoundStatement::ShowIndexes {
                table_name: Some(name),
            });
        }
    }

    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
    {
        return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
    }

    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("logical"))
    {
        if significant.len() >= 3
            && matches!(significant[2], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        {
            return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
        }
        let rest_tokens = slice_tokens_after_nth_sig(&tokens, 2);
        let inner = parse_and_bind_non_explain_tokens(
            db,
            sql,
            rest_tokens,
            "EXPLAIN LOGICAL requires a SQL statement",
            "expected a single SQL statement after EXPLAIN LOGICAL",
        )?;
        return Ok(BoundStatement::Explain {
            mode: ExplainMode::Logical,
            statement: Box::new(inner),
        });
    }

    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("dbsp"))
    {
        if significant.len() >= 3
            && matches!(significant[2], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        {
            return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
        }
        let rest_tokens = slice_tokens_after_nth_sig(&tokens, 2);
        let inner = parse_and_bind_non_explain_tokens(
            db,
            sql,
            rest_tokens,
            "EXPLAIN DBSP requires a SQL statement",
            "expected a single SQL statement after EXPLAIN DBSP",
        )
        .map_err(view_bind_error)?;
        return Ok(BoundStatement::Explain {
            mode: ExplainMode::Dbsp,
            statement: Box::new(inner),
        });
    }

    if significant.len() >= 4
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("create"))
        && matches!(significant[2], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("materialized"))
        && matches!(significant[3], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("view"))
    {
        let rest_tokens = slice_tokens_after_nth_sig(&tokens, 1);
        let inner = parse_and_bind_non_explain_tokens(
            db,
            sql,
            rest_tokens,
            "EXPLAIN requires a SQL statement",
            "expected a single SQL statement after EXPLAIN",
        )?;
        return Ok(BoundStatement::Explain {
            mode: ExplainMode::Physical,
            statement: Box::new(inner),
        });
    }

    parse_and_bind_tokens(
        db,
        sql,
        tokens,
        "empty SQL statement",
        "expected a single SQL statement per execute call",
    )
}

fn slice_tokens_after_nth_sig(
    tokens: &[sqlparser::tokenizer::TokenWithSpan],
    nth: usize,
) -> Vec<sqlparser::tokenizer::TokenWithSpan> {
    let mut seen = 0usize;
    for (idx, twl) in tokens.iter().enumerate() {
        if !matches!(twl.token, Token::Whitespace(_) | Token::SemiColon) {
            seen += 1;
            if seen == nth {
                return tokens[(idx + 1)..].to_vec();
            }
        }
    }
    Vec::new()
}

fn parse_and_bind_non_explain_tokens(
    db: &Database,
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
) -> Result<BoundStatement> {
    let inner = parse_and_bind_tokens(db, sql, tokens, empty_msg, multi_msg)?;
    if matches!(inner, BoundStatement::Explain { .. }) {
        return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
    }
    Ok(inner)
}

fn location_to_byte_offset(sql: &str, loc: Location) -> usize {
    let mut cur = Location::from((1, 1));
    for (offset, ch) in sql.char_indices() {
        if cur == loc {
            return offset;
        }
        if ch == '\n' {
            cur.line += 1;
            cur.column = 1;
        } else {
            cur.column += 1;
        }
    }
    sql.len()
}

fn is_unquoted_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

type PreprocessedCreateMvTokens = (
    Vec<sqlparser::tokenizer::TokenWithSpan>,
    Option<(ViewRefreshMode, String)>,
);

/// Preprocess `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>`
/// to extract the optional `REFRESH` mode and raw SQL query slice after `AS`.
fn preprocess_create_mv_tokens(
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
) -> Result<PreprocessedCreateMvTokens> {
    let sig_indices: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(idx, twl)| (!matches!(twl.token, Token::Whitespace(_))).then_some(idx))
        .skip_while(|&idx| matches!(tokens[idx].token, Token::SemiColon))
        .collect();
    if sig_indices.len() < 4
        || !is_unquoted_kw(&tokens[sig_indices[0]].token, "create")
        || !is_unquoted_kw(&tokens[sig_indices[1]].token, "materialized")
        || !is_unquoted_kw(&tokens[sig_indices[2]].token, "view")
    {
        return Ok((tokens, None));
    }

    let mut k = 3usize;
    if k + 2 < sig_indices.len()
        && is_unquoted_kw(&tokens[sig_indices[k]].token, "if")
        && is_unquoted_kw(&tokens[sig_indices[k + 1]].token, "not")
        && is_unquoted_kw(&tokens[sig_indices[k + 2]].token, "exists")
    {
        k += 3;
    }

    // Consume view name (`ident` or `schema.ident`).
    if k >= sig_indices.len() {
        return Ok((tokens, None));
    }
    k += 1;
    while k + 1 < sig_indices.len() && matches!(tokens[sig_indices[k]].token, Token::Period) {
        k += 2;
    }

    if k < sig_indices.len() && matches!(tokens[sig_indices[k]].token, Token::LParen) {
        let mut depth = 0;
        while k < sig_indices.len() {
            match tokens[sig_indices[k]].token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::SemiColon => break,
                _ => {}
            }
            k += 1;
            if depth == 0 {
                break;
            }
        }
    }

    let mut refresh_mode = ViewRefreshMode::Sync;
    let mut remove_range: Option<(usize, usize)> = None;
    if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "refresh") {
        if k + 1 >= sig_indices.len() {
            return Err(Error::SqlParse(
                "expected SYNC or ASYNC after REFRESH in CREATE MATERIALIZED VIEW".into(),
            ));
        }
        let mode_tok = &tokens[sig_indices[k + 1]].token;
        refresh_mode = if is_unquoted_kw(mode_tok, "sync") {
            ViewRefreshMode::Sync
        } else if is_unquoted_kw(mode_tok, "async") {
            ViewRefreshMode::Async
        } else {
            return Err(Error::SqlParse(format!(
                "invalid REFRESH mode '{mode_tok}' in CREATE MATERIALIZED VIEW; expected SYNC or ASYNC"
            )));
        };
        remove_range = Some((sig_indices[k], sig_indices[k + 1]));
        k += 2;
    }

    let sql_definition =
        if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "as") {
            let as_end = location_to_byte_offset(sql, tokens[sig_indices[k]].span.end);
            let end = tokens
                .iter()
                .skip(sig_indices[k] + 1)
                .find(|t| matches!(t.token, Token::SemiColon))
                .map_or(sql.len(), |t| location_to_byte_offset(sql, t.span.start));
            sql[as_end..end]
                .trim()
                .trim_end_matches(';')
                .trim()
                .to_string()
        } else {
            String::new()
        };

    let clean_tokens = match remove_range {
        Some((start, end)) => tokens
            .into_iter()
            .enumerate()
            .filter_map(|(idx, tok)| (idx < start || idx > end).then_some(tok))
            .collect(),
        None => tokens,
    };

    Ok((clean_tokens, Some((refresh_mode, sql_definition))))
}

fn parse_and_bind_tokens(
    db: &Database,
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
) -> Result<BoundStatement> {
    let (clean_tokens, mv_meta) = preprocess_create_mv_tokens(sql, tokens)?;
    let mut bound = parse_single_statement(clean_tokens, empty_msg, multi_msg, |stmt| {
        bind_statement(db, stmt)
    })?;
    if let (
        BoundStatement::CreateMaterializedView {
            refresh_mode,
            sql_definition,
            ..
        },
        Some((mode, def)),
    ) = (&mut bound, mv_meta)
    {
        *refresh_mode = mode;
        *sql_definition = def;
    }
    Ok(bound)
}

/// Parse exactly one statement and bind it, within the token and recursion limits of every
/// SQL entry point.
pub(super) fn parse_single_statement<T>(
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
    bind: impl FnOnce(AstStmt) -> Result<T>,
) -> Result<T> {
    let depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    // sqlparser grows the stack itself, but its debug frames can cross the 128 KiB
    // it keeps free. Reserve the stack up front, and bind inside so that the AST
    // is dropped there as well.
    crate::stack::with_syntax_headroom(depth.recursive, depth.levels, || {
        let mut stmts = Parser::new(&PostgreSqlDialect {})
            .with_recursion_limit(384)
            .with_tokens_with_locations(tokens)
            .parse_statements()
            .map_err(|e| Error::SqlParse(e.to_string()))?;
        if stmts.is_empty() {
            return Err(Error::SqlParse(empty_msg.into()));
        }
        if stmts.len() > 1 {
            return Err(Error::SqlParse(multi_msg.into()));
        }
        bind(stmts.remove(0))
    })
}

/// Split a SQL script into statement text for sequential execution.
pub fn parse_sql_statements(sql: &str) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    let lexed = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location_into_buf(&mut tokens)
        .is_ok();
    // The tokenizer measures columns in characters. Map delimiter spans back to byte offsets
    // in the original UTF-8 input without reserializing literals or identifiers.
    let mut semicolons = sql
        .char_indices()
        .scan(Location::from((1, 1)), |location, (offset, ch)| {
            let start = *location;
            if ch == '\n' {
                location.line += 1;
                location.column = 1;
            } else {
                location.column += 1;
            }
            Some((start, offset, ch))
        })
        .filter(|(_, _, ch)| *ch == ';');
    let mut statements = Vec::new();
    let mut start = 0;
    let mut has_statement = false;
    for token in tokens {
        match token.token {
            Token::SemiColon => {
                let (_, offset, _) = semicolons
                    .find(|(loc, _, _)| *loc == token.span.start)
                    .ok_or_else(|| {
                        Error::SqlParse(format!("cannot locate delimiter{}", token.span.start))
                    })?;
                if has_statement {
                    statements.push(sql[start..offset].trim().to_owned());
                }
                start = offset + 1;
                has_statement = false;
            }
            Token::Whitespace(_) => {}
            _ => has_statement = true,
        }
    }
    // Leave lexical errors in the tail so prior complete statements can still execute in order.
    if has_statement || !lexed {
        statements.push(sql[start..].trim().to_owned());
    }
    Ok(statements)
}

/// Whether a SQL input buffer has no pending statement or ends at a statement delimiter.
pub fn statement_buffer_complete(sql: &str) -> bool {
    Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .is_ok_and(|tokens| {
            tokens
                .iter()
                .rfind(|token| !matches!(token, Token::Whitespace(_)))
                .is_none_or(|token| matches!(token, Token::SemiColon))
        })
}

/// Bind against the enrollment schema even if the table has since been dropped.
/// Also returns how many leading columns the expression needs.
pub(crate) fn bind_cdc_predicate(
    schema: &TableSchema,
    sql: &str,
) -> Result<(crate::exec::vec_expr::VecExpr, usize)> {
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
            return Err(Error::SqlParse(
                "expected exactly one CDC expression".into(),
            ));
        }
        let width = schema.columns.len();
        let relation = BoundRelation {
            source: BoundSource::Table(schema.table_id),
            name: schema.name.clone(),
            alias: schema.name.clone(),
            offset: 0,
            width,
            user_col_count: width,
            columns: schema
                .columns
                .iter()
                .map(|c| ScopeColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    is_system: false,
                })
                .collect(),
            schema_version: Some(schema.version),
            indexes: vec![],
        };
        let expr = bind_scalar_expr(&ast, &Scope::from_single(&relation))?;
        if expr.inferred_type() != Some(DataType::Bool) || expr.has_params() {
            return Err(Error::SqlPlan(
                "CDC requires a Boolean expression without parameters".into(),
            ));
        }
        let mut invalid = false;
        expr.visit_nodes(&mut |node| match node {
            BoundExpr::ColumnRef { name, .. } if name == "_row_id" => invalid = true,
            BoundExpr::InList { list, .. } => {
                for item in list {
                    let mut refs = std::collections::BTreeSet::new();
                    item.collect_col_refs(&mut refs);
                    invalid |= !refs.is_empty();
                }
            }
            _ => {}
        });
        if invalid {
            return Err(Error::SqlPlan(
                "CDC excludes _row_id and nonconstant IN lists".into(),
            ));
        }
        let mut operands = std::collections::BTreeSet::new();
        expr.collect_col_refs(&mut operands);
        Ok((
            crate::exec::vec_expr::VecExpr::from_bound(&expr).compile(),
            operands.last().map_or(0, |index| index + 1),
        ))
    })
}
