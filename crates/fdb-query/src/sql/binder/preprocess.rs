use super::*;

#[doc(hidden)]
pub fn parse_pg_ident(tok: &Token) -> Result<String> {
    match tok {
        Token::Word(w) => {
            if w.quote_style.is_some() {
                if w.value.is_empty() {
                    return Err(Error::SqlParse("empty quoted identifier".into()));
                }
                Ok(w.value.clone())
            } else {
                Ok(w.value.to_ascii_lowercase())
            }
        }
        other => Err(Error::SqlParse(format!(
            "expected identifier, found '{other}'"
        ))),
    }
}

#[doc(hidden)]
pub fn is_unquoted_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

/// Parse exactly one statement and bind it, within the token and recursion limits of every
/// SQL entry point.
#[doc(hidden)]
pub fn parse_single_statement<T>(
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
    bind: impl FnOnce(AstStmt, &CteExtensions) -> Result<T>,
) -> Result<T> {
    let depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    // sqlparser grows the stack itself, but its debug frames can cross the 128 KiB
    // it keeps free. Reserve the stack up front, and bind inside so that the AST
    // is dropped there as well.
    crate::stack::with_syntax_headroom(depth.recursive, depth.levels, || {
        stop::check()?;
        let (tokens, exts) = preprocess_cte_extensions(tokens)?;
        stop::check()?;
        let mut stmts = Parser::new(&PostgreSqlDialect {})
            .with_recursion_limit(384)
            .with_tokens_with_locations(tokens)
            .parse_statements()
            .map_err(|e| Error::SqlParse(e.to_string()))?;
        stop::check()?;
        if stmts.is_empty() {
            return Err(Error::SqlParse(empty_msg.into()));
        }
        if stmts.len() > 1 {
            return Err(Error::SqlParse(multi_msg.into()));
        }
        bind(stmts.remove(0), &exts)
    })
}

#[derive(Clone)]
pub(super) struct CteKeySpec {
    pub key_cols: Vec<String>,
    pub keep_unchanged: bool,
}

#[derive(Clone)]
pub(super) struct CteCycleSpec {
    pub cols: Vec<String>,
    pub mark_col: String,
    pub mark_val: Option<AstExpr>,
    pub default_val: Option<AstExpr>,
    pub path_col: String,
}

/// `SEARCH {DEPTH | BREADTH} FIRST BY cols SET seq_col`.
#[derive(Clone)]
pub(super) struct CteSearchSpec {
    pub depth_first: bool,
    pub cols: Vec<String>,
    pub seq_col: String,
}

// The alias token's source location uniquely identifies (WITH block, ordinal), even
// for shadowed names and nested WITH queries.
#[derive(Default, Clone)]
#[doc(hidden)]
pub struct CteExtensions {
    pub(super) keys: HashMap<Location, CteKeySpec>,
    pub(super) cycles: HashMap<Location, CteCycleSpec>,
    pub(super) searches: HashMap<Location, CteSearchSpec>,
}

type SpannedTokens = Vec<sqlparser::tokenizer::TokenWithSpan>;

fn parse_single_expr_tokens(tokens: SpannedTokens, ctx_label: &str) -> Result<AstExpr> {
    if tokens.is_empty() {
        return Err(Error::SqlParse(format!(
            "expected expression for {ctx_label}"
        )));
    }
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .with_recursion_limit(128)
        .with_tokens_with_locations(tokens);
    let expr = parser
        .parse_expr()
        .map_err(|e| Error::SqlParse(format!("invalid {ctx_label} expression: {e}")))?;
    if parser.peek_token().token != Token::EOF {
        return Err(Error::SqlParse(format!(
            "unexpected trailing token '{}' in {ctx_label}",
            parser.peek_token().token
        )));
    }
    Ok(expr)
}

fn preprocess_cte_extensions(mut tokens: SpannedTokens) -> Result<(SpannedTokens, CteExtensions)> {
    let mut exts = CteExtensions::default();
    if !tokens.iter().any(|t| {
        is_unquoted_kw(&t.token, "using")
            || is_unquoted_kw(&t.token, "cycle")
            || is_unquoted_kw(&t.token, "search")
    }) {
        return Ok((tokens, exts));
    }
    let sig: Vec<_> = tokens
        .iter()
        .enumerate()
        .filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let tok = |i: usize| sig.get(i).map(|(_, t)| &t.token);
    let kw = |i, word| tok(i).is_some_and(|t| is_unquoted_kw(t, word));
    // Match parentheses once. Walk every WITH, skipping whole bodies when
    // locating the next sibling, without recursing on user-controlled nesting.
    let mut end = vec![None; sig.len()];
    let mut stack = Vec::new();
    for (i, (_, t)) in sig.iter().enumerate() {
        match t.token {
            Token::LParen => stack.push(i),
            Token::RParen => {
                if let Some(start) = stack.pop() {
                    end[start] = Some(i + 1);
                }
            }
            _ => {}
        }
    }
    let mut strip = vec![false; tokens.len()];
    for start in 0..sig.len() {
        if !kw(start, "with") {
            continue;
        }
        let mut i = start + 1 + usize::from(kw(start + 1, "recursive"));
        while matches!(tok(i), Some(Token::Word(_))) {
            let alias = sig[i].1.span.start;
            i += 1;
            if let Some(Some(after)) = end.get(i) {
                i = *after;
            }
            if kw(i, "using") && kw(i + 1, "key") && matches!(tok(i + 2), Some(Token::LParen)) {
                let from = sig[i].0;
                i += 3;
                let mut key_cols = Vec::new();
                loop {
                    key_cols.push(parse_pg_ident(tok(i).ok_or_else(|| {
                        Error::SqlParse("expected USING KEY column".into())
                    })?)?);
                    i += 1;
                    match tok(i) {
                        Some(Token::Comma) => i += 1,
                        Some(Token::RParen) => {
                            i += 1;
                            break;
                        }
                        _ => {
                            return Err(Error::SqlParse("expected ',' or ')' in USING KEY".into()));
                        }
                    }
                }
                let keep_unchanged = kw(i, "keep") && kw(i + 1, "unchanged");
                if keep_unchanged {
                    i += 2;
                }
                if !kw(i, "as") {
                    return Err(Error::SqlParse("expected AS after USING KEY".into()));
                }
                strip[from..sig[i].0].fill(true);
                exts.keys.insert(
                    alias,
                    CteKeySpec {
                        key_cols,
                        keep_unchanged,
                    },
                );
            }
            if !kw(i, "as") {
                break;
            }
            i += 1;
            if kw(i, "not") {
                i += 1;
            }
            if kw(i, "materialized") {
                i += 1;
            }
            let Some(Some(after)) = end.get(i) else { break };
            let mut pos = *after;
            let column_list = |pos: &mut usize, clause: &str| -> Result<Vec<String>> {
                let mut cols = Vec::new();
                loop {
                    cols.push(parse_pg_ident(tok(*pos).ok_or_else(|| {
                        Error::SqlParse(format!("expected column name after {clause}"))
                    })?)?);
                    *pos += 1;
                    if !matches!(tok(*pos), Some(Token::Comma)) {
                        return Ok(cols);
                    }
                    *pos += 1;
                }
            };
            if kw(pos, "search") {
                let from = sig[pos].0;
                let depth_first = kw(pos + 1, "depth");
                if !(depth_first || kw(pos + 1, "breadth"))
                    || !kw(pos + 2, "first")
                    || !kw(pos + 3, "by")
                {
                    return Err(Error::SqlParse(
                        "expected DEPTH FIRST BY or BREADTH FIRST BY after SEARCH".into(),
                    ));
                }
                pos += 4;
                let cols = column_list(&mut pos, "SEARCH ... FIRST BY")?;
                if !kw(pos, "set") {
                    return Err(Error::SqlParse("expected SET after SEARCH columns".into()));
                }
                pos += 1;
                let seq_col = parse_pg_ident(tok(pos).ok_or_else(|| {
                    Error::SqlParse("expected column name after SEARCH ... SET".into())
                })?)?;
                strip[from..=sig[pos].0].fill(true);
                pos += 1;
                let spec = CteSearchSpec {
                    depth_first,
                    cols,
                    seq_col,
                };
                exts.searches.insert(alias, spec);
            }
            if kw(pos, "cycle") {
                let from = sig[pos].0;
                pos += 1;
                let cycle_cols = column_list(&mut pos, "CYCLE")?;
                if !kw(pos, "set") {
                    return Err(Error::SqlParse("expected SET after CYCLE column".into()));
                }
                pos += 1;
                let mark_col = parse_pg_ident(tok(pos).ok_or_else(|| {
                    Error::SqlParse("expected mark column name after CYCLE ... SET".into())
                })?)?;
                pos += 1;
                let (mark_val, default_val) = if kw(pos, "to") {
                    pos += 1;
                    let mark_start = pos;
                    let mut pdepth = 0usize;
                    while pos < sig.len() && !(pdepth == 0 && kw(pos, "default")) {
                        match tok(pos) {
                            Some(Token::LParen) => pdepth += 1,
                            Some(Token::RParen) => pdepth = pdepth.saturating_sub(1),
                            Some(Token::SemiColon) => break,
                            _ => {}
                        }
                        pos += 1;
                    }
                    if pos >= sig.len() || !kw(pos, "default") {
                        return Err(Error::SqlParse(
                            "expected DEFAULT after CYCLE ... TO <value>".into(),
                        ));
                    }
                    let mark_tokens: SpannedTokens = sig[mark_start..pos]
                        .iter()
                        .map(|(_, t)| (*t).clone())
                        .collect();
                    let mark_expr = parse_single_expr_tokens(mark_tokens, "CYCLE TO")?;
                    pos += 1;
                    let def_start = pos;
                    let mut pdepth = 0usize;
                    while pos < sig.len() && !(pdepth == 0 && kw(pos, "using")) {
                        match tok(pos) {
                            Some(Token::LParen) => pdepth += 1,
                            Some(Token::RParen) => pdepth = pdepth.saturating_sub(1),
                            Some(Token::SemiColon) => break,
                            _ => {}
                        }
                        pos += 1;
                    }
                    if pos >= sig.len() || !kw(pos, "using") {
                        return Err(Error::SqlParse(
                            "expected USING after CYCLE ... DEFAULT <value>".into(),
                        ));
                    }
                    let def_tokens: SpannedTokens = sig[def_start..pos]
                        .iter()
                        .map(|(_, t)| (*t).clone())
                        .collect();
                    let def_expr = parse_single_expr_tokens(def_tokens, "CYCLE DEFAULT")?;
                    (Some(mark_expr), Some(def_expr))
                } else if kw(pos, "default") {
                    return Err(Error::SqlParse(
                        "CYCLE DEFAULT requires a preceding TO value".into(),
                    ));
                } else {
                    (None, None)
                };
                if !kw(pos, "using") {
                    return Err(Error::SqlParse(
                        "expected USING <path_column> in CYCLE clause".into(),
                    ));
                }
                pos += 1;
                let path_col = parse_pg_ident(tok(pos).ok_or_else(|| {
                    Error::SqlParse("expected path column name after CYCLE ... USING".into())
                })?)?;
                let end_tok_idx = sig[pos].0;
                pos += 1;
                strip[from..=end_tok_idx].fill(true);
                exts.cycles.insert(
                    alias,
                    CteCycleSpec {
                        cols: cycle_cols,
                        mark_col,
                        mark_val,
                        default_val,
                        path_col,
                    },
                );
            }
            if kw(pos, "search") {
                return Err(Error::SqlParse(
                    "SEARCH must be written once, before CYCLE".into(),
                ));
            }
            if !matches!(tok(pos), Some(Token::Comma)) {
                break;
            }
            i = pos + 1;
        }
    }
    let mut remove = strip.into_iter();
    tokens.retain(|_| !remove.next().unwrap());
    Ok((tokens, exts))
}
