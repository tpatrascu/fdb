use super::*;

/// Parse a SQL string into a single `BoundStatement`.
pub fn parse_and_bind(db: &Database, sql: &str) -> Result<BoundStatement> {
    parse_session(&SessionCatalog::permanent(db), sql)
}

pub(crate) fn parse_session(db: &SessionCatalog<'_>, sql: &str) -> Result<BoundStatement> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    let significant: Vec<&Token> = tokens
        .iter()
        .map(|token| &token.token)
        .filter(|token| !matches!(token, Token::Whitespace(_) | Token::SemiColon))
        .collect();
    // A transaction can always be ended.
    let ends = ["commit", "end", "rollback", "abort"];
    let ends = |token: &&Token| ends.iter().any(|kw| is_unquoted_kw(token, kw));
    let _shield = significant.first().is_some_and(ends).then(stop::shield);
    // The parser cannot be interrupted, so a statement with a long text is cancelled between the
    // passes over it.
    stop::check()?;

    if db.caller.is_some() {
        check_user_command(&significant)?;
        let messages = (
            "empty SQL statement",
            "expected a single SQL statement per execute call",
        );
        let bound = parse_and_bind_tokens(db, sql, tokens, messages.0, messages.1)?;
        return match bound.refused_for_users() {
            None => Ok(bound),
            Some(name) => Err(refused_statement(name)),
        };
    }

    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
    {
        return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
    }
    if significant.len() >= 3
        && is_unquoted_kw(significant[0], "explain")
        && is_unquoted_kw(significant[1], "analyze")
        && is_unquoted_kw(significant[2], "explain")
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
        )?;
        return Ok(BoundStatement::Explain {
            mode: ExplainMode::Dbsp,
            statement: Box::new(inner),
        });
    }

    if significant.len() >= 2
        && is_unquoted_kw(significant[0], "explain")
        && starts_with_custom_statement(&significant[1..])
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

pub(super) fn starts_with_custom_statement(sig: &[&Token]) -> bool {
    if sig.is_empty() {
        return false;
    }
    if sig.len() == 1 && is_unquoted_kw(sig[0], "checkpoint") {
        return true;
    }
    if sig.len() >= 2
        && is_unquoted_kw(sig[0], "show")
        && (is_unquoted_kw(sig[1], "indexes")
            || is_unquoted_kw(sig[1], "cdc")
            || is_unquoted_kw(sig[1], "ingest")
            || is_unquoted_kw(sig[1], "subscriptions"))
    {
        return true;
    }
    if is_create_trigger(sig) || is_trigger_command(sig) || is_rights_command(sig) {
        return true;
    }
    if sig.len() >= 3
        && is_unquoted_kw(sig[0], "create")
        && is_unquoted_kw(sig[1], "materialized")
        && is_unquoted_kw(sig[2], "view")
    {
        return true;
    }
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "alter") {
        if is_unquoted_kw(sig[1], "database") {
            return true;
        }
        if sig.len() >= 3
            && is_unquoted_kw(sig[1], "materialized")
            && is_unquoted_kw(sig[2], "view")
        {
            return true;
        }
        if is_unquoted_kw(sig[1], "table")
            && let Ok((_, after_name)) = consume_object_name(sig, 2)
            && after_name < sig.len()
        {
            let next = sig[after_name];
            if is_unquoted_kw(next, "enable") || is_unquoted_kw(next, "disable") {
                return true;
            }
            if (is_unquoted_kw(next, "set") || is_unquoted_kw(next, "reset"))
                && sig
                    .get(after_name + 1)
                    .is_some_and(|t| is_unquoted_kw(t, "cdc"))
            {
                return true;
            }
        }
    }
    false
}

/// `DROP TRIGGER` or `SHOW TRIGGERS`.
pub(super) fn is_trigger_command(sig: &[&Token]) -> bool {
    matches!(sig, [verb, object, ..]
        if (is_unquoted_kw(verb, "drop") && is_unquoted_kw(object, "trigger"))
            || (is_unquoted_kw(verb, "show") && is_unquoted_kw(object, "triggers")))
}

fn parse_trigger_command(sig: &[&Token]) -> Result<BoundStatement> {
    let show = is_unquoted_kw(sig[0], "show");
    let mut k = 2;
    let mut if_exists = false;
    let mut name = String::new();
    if !show {
        if let Some([a, b]) = sig.get(k..k + 2)
            && is_unquoted_kw(a, "if")
            && is_unquoted_kw(b, "exists")
        {
            if_exists = true;
            k += 2;
        }
        let token = sig
            .get(k)
            .ok_or_else(|| Error::SqlParse("expected a trigger name".into()))?;
        name = parse_pg_ident(token)?;
        k += 1;
    }
    let mut view = None;
    if sig.get(k).is_some_and(|t| is_unquoted_kw(t, "on")) {
        let (name, after) = consume_object_name(sig, k + 1)?;
        view = Some(name);
        k = after;
    }
    if let Some(extra) = sig.get(k) {
        return Err(Error::SqlParse(format!(
            "unexpected '{extra}' after {}",
            if show {
                "SHOW TRIGGERS"
            } else {
                "DROP TRIGGER"
            }
        )));
    }
    if show {
        return Ok(BoundStatement::ShowTriggers { view });
    }
    Ok(BoundStatement::DropTrigger {
        view: view.ok_or_else(|| {
            Error::SqlParse("DROP TRIGGER requires ON and the name of its view".into())
        })?,
        name,
        if_exists,
    })
}

pub(super) fn parse_pg_ident(tok: &Token) -> Result<String> {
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

pub(super) fn consume_object_name(sig: &[&Token], mut idx: usize) -> Result<(String, usize)> {
    if idx >= sig.len() {
        return Err(Error::SqlParse("expected object name".into()));
    }
    let mut name = parse_pg_ident(sig[idx])?;
    idx += 1;
    while idx < sig.len() && matches!(sig[idx], Token::Period) {
        idx += 1;
        if idx >= sig.len() {
            return Err(Error::SqlParse("expected identifier after '.'".into()));
        }
        name = parse_pg_ident(sig[idx])?;
        idx += 1;
    }
    Ok((name, idx))
}

fn parse_u64_token(tok: &Token, key: &str) -> Result<u64> {
    match tok {
        Token::Number(s, false) => s.parse::<u64>().map_err(|_| {
            Error::SqlPlan(format!(
                "invalid non-negative integer '{s}' for CDC option '{key}'"
            ))
        }),
        other => Err(Error::SqlParse(format!(
            "expected non-negative integer for CDC option '{key}', found '{other}'"
        ))),
    }
}

fn parse_usize_token(tok: &Token, key: &str) -> Result<usize> {
    let val = parse_u64_token(tok, key)?;
    usize::try_from(val).map_err(|_| {
        Error::SqlPlan(format!(
            "value {val} for CDC option '{key}' exceeds platform limit"
        ))
    })
}

fn parse_retention_option_list(
    sig: &[&Token],
    mut idx: usize,
) -> Result<Vec<BoundRetentionFieldUpdate>> {
    if idx >= sig.len() || !matches!(sig[idx], Token::LParen) {
        return Err(Error::SqlParse(
            "expected '(' after SET CDC RETENTION".into(),
        ));
    }
    idx += 1;
    if idx < sig.len() && matches!(sig[idx], Token::RParen) {
        return Err(Error::SqlParse(
            "CDC RETENTION option list cannot be empty".into(),
        ));
    }
    let mut updates = Vec::new();
    let mut seen = std::collections::HashSet::new();
    loop {
        if idx >= sig.len() {
            return Err(Error::SqlParse(
                "unterminated '(' in SET CDC RETENTION".into(),
            ));
        }
        let key = parse_pg_ident(sig[idx])?;
        idx += 1;
        if !seen.insert(key.clone()) {
            return Err(Error::SqlPlan(format!(
                "duplicate CDC retention option '{key}'"
            )));
        }
        if idx >= sig.len() || !matches!(sig[idx], Token::Eq) {
            return Err(Error::SqlParse(format!(
                "expected '=' after CDC retention option '{key}'"
            )));
        }
        idx += 1;
        if idx >= sig.len() {
            return Err(Error::SqlParse(format!(
                "expected value or DEFAULT after '{key} ='"
            )));
        }
        let val_tok = sig[idx];
        idx += 1;
        let is_default = is_unquoted_kw(val_tok, "default");
        let update = match key.as_str() {
            "min_retention_secs" => BoundRetentionFieldUpdate::MinRetentionSecs(if is_default {
                None
            } else {
                Some(parse_u64_token(val_tok, &key)?)
            }),
            "max_retention_secs" => BoundRetentionFieldUpdate::MaxRetentionSecs(if is_default {
                None
            } else {
                Some(parse_u64_token(val_tok, &key)?)
            }),
            "max_retention_bytes" => BoundRetentionFieldUpdate::MaxRetentionBytes(if is_default {
                None
            } else {
                Some(parse_usize_token(val_tok, &key)?)
            }),
            _ => {
                return Err(Error::SqlPlan(format!(
                    "unknown CDC retention option '{key}'; expected min_retention_secs, \
                     max_retention_secs, or max_retention_bytes"
                )));
            }
        };
        updates.push(update);
        if idx >= sig.len() {
            return Err(Error::SqlParse(
                "expected ',' or ')' in SET CDC RETENTION".into(),
            ));
        }
        if matches!(sig[idx], Token::Comma) {
            idx += 1;
            continue;
        }
        if matches!(sig[idx], Token::RParen) {
            idx += 1;
            break;
        }
        return Err(Error::SqlParse(format!(
            "expected ',' or ')' in SET CDC RETENTION, found '{}'",
            sig[idx]
        )));
    }
    if idx != sig.len() {
        return Err(Error::SqlParse(format!(
            "unexpected trailing token '{}' after SET CDC RETENTION",
            sig[idx]
        )));
    }
    Ok(updates)
}

fn parse_db_cdc_option_list(sig: &[&Token], mut idx: usize) -> Result<Vec<BoundCdcDbOption>> {
    if idx >= sig.len() || !matches!(sig[idx], Token::LParen) {
        return Err(Error::SqlParse(
            "expected '(' or CAPTURE after ALTER DATABASE SET CDC".into(),
        ));
    }
    idx += 1;
    if idx < sig.len() && matches!(sig[idx], Token::RParen) {
        return Err(Error::SqlParse("CDC option list cannot be empty".into()));
    }
    let mut opts = Vec::new();
    let mut seen = std::collections::HashSet::new();
    loop {
        if idx >= sig.len() {
            return Err(Error::SqlParse(
                "unterminated '(' in ALTER DATABASE SET CDC".into(),
            ));
        }
        let key = parse_pg_ident(sig[idx])?;
        idx += 1;
        if !seen.insert(key.clone()) {
            return Err(Error::SqlPlan(format!("duplicate CDC option '{key}'")));
        }
        if idx >= sig.len() || !matches!(sig[idx], Token::Eq) {
            return Err(Error::SqlParse(format!(
                "expected '=' after CDC option '{key}'"
            )));
        }
        idx += 1;
        if idx >= sig.len() {
            return Err(Error::SqlParse(format!("expected value after '{key} ='")));
        }
        let val_tok = sig[idx];
        idx += 1;
        let opt = match key.as_str() {
            "segment_size_bytes" => {
                BoundCdcDbOption::SegmentSizeBytes(parse_usize_token(val_tok, &key)?)
            }
            "min_retention_secs" => {
                BoundCdcDbOption::MinRetentionSecs(parse_u64_token(val_tok, &key)?)
            }
            "max_retention_secs" => {
                BoundCdcDbOption::MaxRetentionSecs(parse_u64_token(val_tok, &key)?)
            }
            "max_retention_bytes" => {
                BoundCdcDbOption::MaxRetentionBytes(parse_usize_token(val_tok, &key)?)
            }
            "view_min_retention_secs" => {
                BoundCdcDbOption::ViewMinRetentionSecs(parse_u64_token(val_tok, &key)?)
            }
            "view_max_retention_secs" => {
                BoundCdcDbOption::ViewMaxRetentionSecs(parse_u64_token(val_tok, &key)?)
            }
            "view_max_retention_bytes" => {
                BoundCdcDbOption::ViewMaxRetentionBytes(parse_usize_token(val_tok, &key)?)
            }
            "wal_chunk_rows" => BoundCdcDbOption::WalChunkRows(parse_usize_token(val_tok, &key)?),
            "wal_chunk_bytes" => BoundCdcDbOption::WalChunkBytes(parse_usize_token(val_tok, &key)?),
            "max_txn_frame_bytes" => {
                BoundCdcDbOption::MaxTxnFrameBytes(parse_usize_token(val_tok, &key)?)
            }
            "max_txn_delta_rows" => {
                BoundCdcDbOption::MaxTxnDeltaRows(parse_usize_token(val_tok, &key)?)
            }
            "max_txn_delta_bytes" => {
                BoundCdcDbOption::MaxTxnDeltaBytes(parse_usize_token(val_tok, &key)?)
            }
            "sync_on_append" => {
                if is_unquoted_kw(val_tok, "true") {
                    BoundCdcDbOption::SyncOnAppend(true)
                } else if is_unquoted_kw(val_tok, "false") {
                    BoundCdcDbOption::SyncOnAppend(false)
                } else {
                    return Err(Error::SqlParse(format!(
                        "expected true or false for CDC option 'sync_on_append', found '{val_tok}'"
                    )));
                }
            }
            _ => {
                return Err(Error::SqlPlan(format!("unknown CDC option '{key}'")));
            }
        };
        opts.push(opt);
        if idx >= sig.len() {
            return Err(Error::SqlParse(
                "expected ',' or ')' in ALTER DATABASE SET CDC".into(),
            ));
        }
        if matches!(sig[idx], Token::Comma) {
            idx += 1;
            continue;
        }
        if matches!(sig[idx], Token::RParen) {
            idx += 1;
            break;
        }
        return Err(Error::SqlParse(format!(
            "expected ',' or ')' in ALTER DATABASE SET CDC, found '{}'",
            sig[idx]
        )));
    }
    if idx != sig.len() {
        return Err(Error::SqlParse(format!(
            "unexpected trailing token '{}' after ALTER DATABASE SET CDC",
            sig[idx]
        )));
    }
    Ok(opts)
}

fn try_parse_custom_statement(
    db: &SessionCatalog<'_>,
    tokens: &[sqlparser::tokenizer::TokenWithSpan],
    multi_msg: &str,
) -> Result<Option<BoundStatement>> {
    let mut non_ws: Vec<&Token> = tokens
        .iter()
        .map(|t| &t.token)
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    while non_ws.last().is_some_and(|t| matches!(t, Token::SemiColon)) {
        non_ws.pop();
    }
    if non_ws.is_empty() {
        return Ok(None);
    }
    // Check if the statement starts with one of our custom syntaxes before enforcing
    // single-statement semicolon separation.
    let sig_prefix: Vec<&Token> = non_ws
        .iter()
        .copied()
        .take_while(|t| !matches!(t, Token::SemiColon))
        .collect();
    let is_custom = is_trigger_command(&sig_prefix)
        || !sig_prefix.is_empty()
            && ((sig_prefix.len() == 1 && is_unquoted_kw(sig_prefix[0], "checkpoint"))
                || (sig_prefix.len() >= 2
                    && is_unquoted_kw(sig_prefix[0], "show")
                    && (is_unquoted_kw(sig_prefix[1], "cdc")
                        || is_unquoted_kw(sig_prefix[1], "ingest")
                        || is_unquoted_kw(sig_prefix[1], "subscriptions")
                        || is_unquoted_kw(sig_prefix[1], "indexes")))
                || (sig_prefix.len() >= 2
                    && is_unquoted_kw(sig_prefix[0], "alter")
                    && (is_unquoted_kw(sig_prefix[1], "database")
                        || (sig_prefix.len() >= 3
                            && is_unquoted_kw(sig_prefix[1], "materialized")
                            && is_unquoted_kw(sig_prefix[2], "view"))
                        || (is_unquoted_kw(sig_prefix[1], "table")
                            && consume_object_name(&sig_prefix, 2).ok().is_some_and(
                                |(_, idx)| {
                                    sig_prefix.get(idx).is_some_and(|next| {
                                        is_unquoted_kw(next, "enable")
                                            || is_unquoted_kw(next, "disable")
                                            || ((is_unquoted_kw(next, "set")
                                                || is_unquoted_kw(next, "reset"))
                                                && sig_prefix
                                                    .get(idx + 1)
                                                    .is_some_and(|t| is_unquoted_kw(t, "cdc")))
                                    })
                                },
                            )))));
    if !is_custom {
        return Ok(None);
    }
    if non_ws.iter().any(|t| matches!(t, Token::SemiColon)) {
        return Err(Error::SqlParse(multi_msg.into()));
    }
    let _depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    let sig = &non_ws;
    if is_trigger_command(sig) {
        return parse_trigger_command(sig).map(Some);
    }

    // CHECKPOINT
    if sig.len() == 1 && is_unquoted_kw(sig[0], "checkpoint") {
        return Ok(Some(BoundStatement::Checkpoint));
    }

    // SHOW INDEXES [ON|FROM <table>]
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "show") && is_unquoted_kw(sig[1], "indexes") {
        if sig.len() == 2 {
            return Ok(Some(BoundStatement::ShowIndexes { table_name: None }));
        }
        if sig.len() >= 4 && (is_unquoted_kw(sig[2], "on") || is_unquoted_kw(sig[2], "from")) {
            let (name, end) = consume_object_name(sig, 3)?;
            if end == sig.len() {
                return Ok(Some(BoundStatement::ShowIndexes {
                    table_name: Some(name),
                }));
            }
        }
        return Err(Error::SqlParse(
            "expected SHOW INDEXES [ON|FROM <table>]".into(),
        ));
    }

    // SHOW CDC CONFIG | SHOW CDC OBJECTS
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "show") && is_unquoted_kw(sig[1], "cdc") {
        if sig.len() == 3 && is_unquoted_kw(sig[2], "config") {
            return Ok(Some(BoundStatement::ShowCdcConfig));
        }
        if sig.len() == 3 && is_unquoted_kw(sig[2], "objects") {
            return Ok(Some(BoundStatement::ShowCdcObjects));
        }
        return Err(Error::SqlParse(
            "expected SHOW CDC CONFIG or SHOW CDC OBJECTS".into(),
        ));
    }

    // SHOW INGEST STREAMS
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "show") && is_unquoted_kw(sig[1], "ingest") {
        if sig.len() == 3 && is_unquoted_kw(sig[2], "streams") {
            return Ok(Some(BoundStatement::ShowIngestStreams));
        }
        return Err(Error::SqlParse("expected SHOW INGEST STREAMS".into()));
    }

    // SHOW SUBSCRIPTIONS
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "show") && is_unquoted_kw(sig[1], "subscriptions") {
        if sig.len() == 2 {
            return Ok(Some(BoundStatement::ShowSubscriptions));
        }
        return Err(Error::SqlParse("expected SHOW SUBSCRIPTIONS".into()));
    }

    // ALTER DATABASE ...
    if sig.len() >= 2 && is_unquoted_kw(sig[0], "alter") && is_unquoted_kw(sig[1], "database") {
        if sig.len() >= 4 && is_unquoted_kw(sig[2], "reset") && is_unquoted_kw(sig[3], "cdc") {
            if sig.len() != 4 {
                return Err(Error::SqlParse(format!(
                    "unexpected trailing token '{}' after ALTER DATABASE RESET CDC",
                    sig[4]
                )));
            }
            return Ok(Some(BoundStatement::AlterDatabaseSetCdc {
                action: BoundAlterDatabaseCdc::Reset,
            }));
        }
        if sig.len() >= 4 && is_unquoted_kw(sig[2], "set") && is_unquoted_kw(sig[3], "cdc") {
            if sig.len() >= 5 && is_unquoted_kw(sig[4], "capture") {
                if sig.len() == 6 && is_unquoted_kw(sig[5], "auto") {
                    return Ok(Some(BoundStatement::AlterDatabaseSetCdc {
                        action: BoundAlterDatabaseCdc::SetCaptureAuto,
                    }));
                }
                if sig.len() == 7
                    && is_unquoted_kw(sig[5], "all")
                    && is_unquoted_kw(sig[6], "tables")
                {
                    return Ok(Some(BoundStatement::AlterDatabaseSetCdc {
                        action: BoundAlterDatabaseCdc::SetCaptureAllTables,
                    }));
                }
                if sig.len() >= 6 && is_unquoted_kw(sig[5], "tables") {
                    let mut idx = 6;
                    if idx >= sig.len() || !matches!(sig[idx], Token::LParen) {
                        return Err(Error::SqlParse(
                            "expected '(' after ALTER DATABASE SET CDC CAPTURE TABLES".into(),
                        ));
                    }
                    idx += 1;
                    if idx < sig.len() && matches!(sig[idx], Token::RParen) {
                        return Err(Error::SqlPlan(
                            "CDC CAPTURE TABLES list cannot be empty; use CAPTURE AUTO instead"
                                .into(),
                        ));
                    }
                    let mut table_names = Vec::new();
                    let mut table_ids = Vec::new();
                    let mut seen = std::collections::HashSet::new();
                    loop {
                        let (name, next_idx) = consume_object_name(sig, idx)?;
                        idx = next_idx;
                        let tid = db.table_id(&name)?;
                        if tid.is_temp() {
                            return Err(Error::SqlPlan(
                                "CDC cannot capture temporary tables".into(),
                            ));
                        }
                        if !seen.insert(tid) {
                            return Err(Error::SqlPlan(format!(
                                "duplicate table '{name}' in ALTER DATABASE SET CDC CAPTURE TABLES"
                            )));
                        }
                        table_names.push(name);
                        table_ids.push(tid);
                        if idx >= sig.len() {
                            return Err(Error::SqlParse(
                                "unterminated '(' in ALTER DATABASE SET CDC CAPTURE TABLES".into(),
                            ));
                        }
                        if matches!(sig[idx], Token::Comma) {
                            idx += 1;
                            continue;
                        }
                        if matches!(sig[idx], Token::RParen) {
                            idx += 1;
                            break;
                        }
                        return Err(Error::SqlParse(format!(
                            "expected ',' or ')' in CDC CAPTURE TABLES, found '{}'",
                            sig[idx]
                        )));
                    }
                    if idx != sig.len() {
                        return Err(Error::SqlParse(format!(
                            "unexpected trailing token '{}' after CDC CAPTURE TABLES",
                            sig[idx]
                        )));
                    }
                    return Ok(Some(BoundStatement::AlterDatabaseSetCdc {
                        action: BoundAlterDatabaseCdc::SetCaptureTables {
                            table_names,
                            table_ids,
                        },
                    }));
                }
                return Err(Error::SqlParse(
                    "expected AUTO, ALL TABLES, or TABLES (...) after ALTER DATABASE SET CDC CAPTURE"
                        .into(),
                ));
            }
            let opts = parse_db_cdc_option_list(sig, 4)?;
            return Ok(Some(BoundStatement::AlterDatabaseSetCdc {
                action: BoundAlterDatabaseCdc::SetOptions(opts),
            }));
        }
        return Err(Error::SqlParse(
            "expected SET CDC (...) / SET CDC CAPTURE ... / RESET CDC after ALTER DATABASE".into(),
        ));
    }

    // ALTER TABLE <name> ENABLE|DISABLE CDC | SET|RESET CDC RETENTION ...
    if sig.len() >= 3 && is_unquoted_kw(sig[0], "alter") && is_unquoted_kw(sig[1], "table") {
        let (table_name, idx) = consume_object_name(sig, 2)?;
        let table_id = db.table_id(&table_name)?;
        if table_id.is_temp() {
            return Err(Error::SqlPlan("CDC cannot capture temporary tables".into()));
        }
        if idx < sig.len()
            && (is_unquoted_kw(sig[idx], "enable") || is_unquoted_kw(sig[idx], "disable"))
        {
            let enable = is_unquoted_kw(sig[idx], "enable");
            if idx + 1 >= sig.len() || !is_unquoted_kw(sig[idx + 1], "cdc") {
                return Err(Error::SqlParse(
                    "expected CDC after ENABLE/DISABLE in ALTER TABLE".into(),
                ));
            }
            if idx + 2 != sig.len() {
                return Err(Error::SqlParse(format!(
                    "unexpected trailing token '{}' after ALTER TABLE ... CDC",
                    sig[idx + 2]
                )));
            }
            return Ok(Some(BoundStatement::AlterTableSetCdc {
                table_name,
                table_id,
                enable,
            }));
        }
        if idx + 2 < sig.len()
            && is_unquoted_kw(sig[idx], "set")
            && is_unquoted_kw(sig[idx + 1], "cdc")
            && is_unquoted_kw(sig[idx + 2], "retention")
        {
            let updates = parse_retention_option_list(sig, idx + 3)?;
            return Ok(Some(BoundStatement::AlterTableSetCdcRetention {
                table_name,
                table_id,
                action: BoundRetentionAction::Set(updates),
            }));
        }
        if idx + 2 < sig.len()
            && is_unquoted_kw(sig[idx], "reset")
            && is_unquoted_kw(sig[idx + 1], "cdc")
            && is_unquoted_kw(sig[idx + 2], "retention")
        {
            if idx + 3 != sig.len() {
                return Err(Error::SqlParse(format!(
                    "unexpected trailing token '{}' after RESET CDC RETENTION",
                    sig[idx + 3]
                )));
            }
            return Ok(Some(BoundStatement::AlterTableSetCdcRetention {
                table_name,
                table_id,
                action: BoundRetentionAction::Reset,
            }));
        }
        return Err(Error::SqlParse(
            "expected ENABLE CDC, DISABLE CDC, SET CDC RETENTION (...), or RESET CDC RETENTION"
                .into(),
        ));
    }

    // ALTER MATERIALIZED VIEW <name> SET|RESET CDC RETENTION ...
    if sig.len() >= 3
        && is_unquoted_kw(sig[0], "alter")
        && is_unquoted_kw(sig[1], "materialized")
        && is_unquoted_kw(sig[2], "view")
    {
        let (view_name, idx) = consume_object_name(sig, 3)?;
        let view = db
            .get_view(&view_name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{view_name}' not found")))?;
        let view_id = view.view_id();
        let set = idx < sig.len() && is_unquoted_kw(sig[idx], "set");
        let reset = idx < sig.len() && is_unquoted_kw(sig[idx], "reset");
        if (set || reset) && matches!(sig.get(idx + 1), Some(Token::LParen)) {
            let (ttl_secs, end) = if set {
                let (value, end) = parse_single_option(sig, idx + 1, "ttl_secs")?;
                (Some(parse_ttl_secs(value)?), end)
            } else {
                match sig.get(idx + 1..idx + 4) {
                    Some([Token::LParen, name, Token::RParen])
                        if parse_pg_ident(name)? == "ttl_secs" =>
                    {
                        (None, idx + 4)
                    }
                    _ => return Err(Error::SqlParse("expected RESET (ttl_secs)".into())),
                }
            };
            if let Some(extra) = sig.get(end) {
                return Err(Error::SqlParse(format!(
                    "unexpected trailing token '{extra}' after ALTER MATERIALIZED VIEW"
                )));
            }
            return Ok(Some(BoundStatement::AlterViewSetTtl {
                view_name,
                ttl_secs,
            }));
        }
        if idx + 2 < sig.len()
            && is_unquoted_kw(sig[idx], "set")
            && is_unquoted_kw(sig[idx + 1], "cdc")
            && is_unquoted_kw(sig[idx + 2], "retention")
        {
            let updates = parse_retention_option_list(sig, idx + 3)?;
            return Ok(Some(BoundStatement::AlterViewSetCdcRetention {
                view_name,
                view_id,
                action: BoundRetentionAction::Set(updates),
            }));
        }
        if idx + 2 < sig.len()
            && is_unquoted_kw(sig[idx], "reset")
            && is_unquoted_kw(sig[idx + 1], "cdc")
            && is_unquoted_kw(sig[idx + 2], "retention")
        {
            if idx + 3 != sig.len() {
                return Err(Error::SqlParse(format!(
                    "unexpected trailing token '{}' after RESET CDC RETENTION",
                    sig[idx + 3]
                )));
            }
            return Ok(Some(BoundStatement::AlterViewSetCdcRetention {
                view_name,
                view_id,
                action: BoundRetentionAction::Reset,
            }));
        }
        return Err(Error::SqlParse(
            "expected SET (ttl_secs = N), RESET (ttl_secs), SET CDC RETENTION (...) or RESET CDC \
             RETENTION after ALTER MATERIALIZED VIEW"
                .into(),
        ));
    }

    Ok(None)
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
    db: &SessionCatalog<'_>,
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

pub(super) fn is_unquoted_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

/// Parse `(<key> = <value>)` at `idx`. Returns the value and the index after `)`.
fn parse_single_option<'t>(sig: &[&'t Token], idx: usize, key: &str) -> Result<(&'t Token, usize)> {
    match sig.get(idx..idx + 5) {
        Some([Token::LParen, name, Token::Eq, value, Token::RParen])
            if parse_pg_ident(name)? == key =>
        {
            Ok((value, idx + 5))
        }
        _ => Err(Error::SqlParse(format!("expected ({key} = <integer>)"))),
    }
}

/// Parse `(limit_bytes = N, limit_step_ms = N)` at `idx`, with one or both of them in any order.
/// Returns them and the position after the closing parenthesis.
fn parse_in_memory_limits(
    sig: &[&Token],
    mut idx: usize,
) -> Result<(Option<usize>, Option<u32>, usize)> {
    let (mut limit_bytes, mut limit_step_ms) = (None, None);
    // After `(` or `,`, which the caller and the end of this loop have checked.
    while let Some([name, Token::Eq, value, end]) = sig.get(idx + 1..idx + 5) {
        let repeated = match parse_pg_ident(name)?.as_str() {
            key @ "limit_bytes" => {
                let bytes = parse_u64_token(value, key)?;
                limit_bytes
                    .replace(usize::try_from(bytes).unwrap_or(usize::MAX))
                    .is_some()
            }
            key @ "limit_step_ms" => {
                let ms = u32::try_from(parse_u64_token(value, key)?).map_err(|_| {
                    Error::SqlPlan(format!("limit_step_ms must be at most {}", u32::MAX))
                })?;
                limit_step_ms.replace(ms).is_some()
            }
            _ => break,
        };
        if repeated {
            return Err(Error::SqlParse(format!(
                "{name} given twice in CREATE MATERIALIZED VIEW"
            )));
        }
        idx += 4;
        match end {
            Token::Comma => {}
            Token::RParen => return Ok((limit_bytes, limit_step_ms, idx + 1)),
            _ => break,
        }
    }
    Err(Error::SqlParse(
        "expected (limit_bytes = <integer>, limit_step_ms = <integer>), or one of them".into(),
    ))
}

fn parse_ttl_secs(value: &Token) -> Result<u32> {
    match u32::try_from(parse_u64_token(value, "ttl_secs")?) {
        Ok(0) => Err(Error::SqlPlan(
            "ttl_secs must be at least 1; use ALTER MATERIALIZED VIEW ... RESET (ttl_secs) to \
             remove a TTL"
                .into(),
        )),
        Ok(secs) => Ok(secs),
        Err(_) => Err(Error::SqlPlan(format!(
            "ttl_secs must be at most {}",
            u32::MAX
        ))),
    }
}

type PreprocessedCreateViewTokens = (
    Vec<sqlparser::tokenizer::TokenWithSpan>,
    Option<(ViewOptions, ViewDefinition)>,
);

/// Preprocess `CREATE [MATERIALIZED] VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC]
/// [IN MEMORY [(limit_bytes = N, limit_step_ms = N)]] [WITH (ttl_secs = N)] AS <query>` to extract
/// the options and the raw SQL query slice after `AS`. The clauses, and the limits, may come in any
/// order.
fn preprocess_create_view_tokens(
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
) -> Result<PreprocessedCreateViewTokens> {
    let sig_indices: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(idx, twl)| (!matches!(twl.token, Token::Whitespace(_))).then_some(idx))
        .skip_while(|&idx| matches!(tokens[idx].token, Token::SemiColon))
        .collect();
    if sig_indices.len() < 4 || !is_unquoted_kw(&tokens[sig_indices[0]].token, "create") {
        return Ok((tokens, None));
    }
    let materialized = is_unquoted_kw(&tokens[sig_indices[1]].token, "materialized");
    let view_idx = 1 + usize::from(materialized);
    if !is_unquoted_kw(&tokens[sig_indices[view_idx]].token, "view") {
        return Ok((tokens, None));
    }

    let mut k = view_idx + 1;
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

    let clauses_start = k;
    let mut refresh_mode = None;
    let mut ttl_secs = None;
    let mut storage = None;
    let repeated =
        |clause: &str| Error::SqlParse(format!("{clause} given twice in CREATE MATERIALIZED VIEW"));
    while materialized && k < sig_indices.len() {
        let tok = &tokens[sig_indices[k]].token;
        if is_unquoted_kw(tok, "refresh") {
            if refresh_mode.is_some() {
                return Err(repeated("REFRESH"));
            }
            if k + 1 >= sig_indices.len() {
                return Err(Error::SqlParse(
                    "expected SYNC or ASYNC after REFRESH in CREATE MATERIALIZED VIEW".into(),
                ));
            }
            let mode_tok = &tokens[sig_indices[k + 1]].token;
            refresh_mode = Some(if is_unquoted_kw(mode_tok, "sync") {
                ViewRefreshMode::Sync
            } else if is_unquoted_kw(mode_tok, "async") {
                ViewRefreshMode::Async
            } else {
                return Err(Error::SqlParse(format!(
                    "invalid REFRESH mode '{mode_tok}' in CREATE MATERIALIZED VIEW; expected SYNC or ASYNC"
                )));
            });
            k += 2;
        } else if is_unquoted_kw(tok, "in") {
            if storage.is_some() {
                return Err(repeated("IN MEMORY"));
            }
            if !sig_indices
                .get(k + 1)
                .is_some_and(|&i| is_unquoted_kw(&tokens[i].token, "memory"))
            {
                return Err(Error::SqlParse(
                    "expected MEMORY after IN in CREATE MATERIALIZED VIEW".into(),
                ));
            }
            k += 2;
            let (mut limit_bytes, mut limit_step_ms) = (None, None);
            if sig_indices
                .get(k)
                .is_some_and(|&i| matches!(tokens[i].token, Token::LParen))
            {
                let sig: Vec<&Token> = sig_indices.iter().map(|&i| &tokens[i].token).collect();
                (limit_bytes, limit_step_ms, k) = parse_in_memory_limits(&sig, k)?;
            }
            storage = Some(RequestedStorage::InMemory {
                limit_bytes,
                limit_step_ms,
            });
        } else if is_unquoted_kw(tok, "with") {
            if ttl_secs.is_some() {
                return Err(repeated("WITH"));
            }
            let sig: Vec<&Token> = sig_indices.iter().map(|&i| &tokens[i].token).collect();
            let (value, next) = parse_single_option(&sig, k + 1, "ttl_secs")?;
            ttl_secs = Some(parse_ttl_secs(value)?);
            k = next;
        } else {
            break;
        }
    }
    let mut remove_range =
        (k > clauses_start).then(|| (sig_indices[clauses_start], sig_indices[k - 1]));

    let mut check_option = ViewCheckOption::None;
    let sql_definition =
        if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "as") {
            let as_end = location_to_byte_offset(sql, tokens[sig_indices[k]].span.end);
            // The end of the query, as a position in `sig_indices`.
            let mut last = (k + 1..sig_indices.len())
                .find(|&i| matches!(tokens[sig_indices[i]].token, Token::SemiColon))
                .unwrap_or(sig_indices.len());
            let query: Vec<&Token> = sig_indices[k + 1..last]
                .iter()
                .map(|&i| &tokens[i].token)
                .collect();
            if let Some((option, len)) = trailing_check_clause(&query) {
                if materialized {
                    return Err(Error::SqlParse(
                        "a materialized view cannot have a check option".into(),
                    ));
                }
                if trailing_check_clause(&query[..query.len() - len]).is_some() {
                    return Err(Error::SqlParse(
                        "WITH CHECK OPTION given twice in CREATE VIEW".into(),
                    ));
                }
                check_option = option;
                remove_range = Some((sig_indices[last - len], sig_indices[last - 1]));
                last -= len;
            }
            let end = sig_indices.get(last).map_or(sql.len(), |&i| {
                location_to_byte_offset(sql, tokens[i].span.start)
            });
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

    let options = ViewOptions {
        refresh_mode: refresh_mode.unwrap_or(ViewRefreshMode::Sync),
        ttl_secs,
        storage: storage.unwrap_or_default(),
    };
    let definition = ViewDefinition {
        sql: sql_definition,
        check_option,
    };
    Ok((clean_tokens, Some((options, definition))))
}

/// The `WITH [LOCAL | CASCADED] CHECK OPTION` that ends `query`, and its token count. Being last,
/// it cannot be nested in anything.
fn trailing_check_clause(query: &[&Token]) -> Option<(ViewCheckOption, usize)> {
    let (rest, [check, option]) = query.split_last_chunk::<2>()?;
    if !is_unquoted_kw(check, "check") || !is_unquoted_kw(option, "option") {
        return None;
    }
    match rest {
        [.., with] if is_unquoted_kw(with, "with") => Some((ViewCheckOption::Cascaded, 3)),
        [.., with, mode] if is_unquoted_kw(with, "with") => {
            if is_unquoted_kw(mode, "local") {
                Some((ViewCheckOption::Local, 4))
            } else if is_unquoted_kw(mode, "cascaded") {
                Some((ViewCheckOption::Cascaded, 4))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Preprocess `CREATE [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <name> (col1, col2, ...) [ON COMMIT ...] AS <query>`
/// to strip bare untyped column alias lists that `sqlparser`'s PostgreSQL `CREATE TABLE` parser
/// otherwise rejects as missing column data types.
fn preprocess_ctas_tokens(
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
) -> Result<(
    Vec<sqlparser::tokenizer::TokenWithSpan>,
    Option<Vec<String>>,
)> {
    let sig_indices: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(idx, twl)| (!matches!(twl.token, Token::Whitespace(_))).then_some(idx))
        .skip_while(|&idx| matches!(tokens[idx].token, Token::SemiColon))
        .collect();
    let mut k = 0usize;
    if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "explain") {
        k += 1;
    }
    if sig_indices.len().saturating_sub(k) < 4
        || !is_unquoted_kw(&tokens[sig_indices[k]].token, "create")
    {
        return Ok((tokens, None));
    }
    k += 1;
    if k < sig_indices.len()
        && (is_unquoted_kw(&tokens[sig_indices[k]].token, "temp")
            || is_unquoted_kw(&tokens[sig_indices[k]].token, "temporary"))
    {
        k += 1;
    }
    if k >= sig_indices.len() || !is_unquoted_kw(&tokens[sig_indices[k]].token, "table") {
        return Ok((tokens, None));
    }
    k += 1;
    if k + 2 < sig_indices.len()
        && is_unquoted_kw(&tokens[sig_indices[k]].token, "if")
        && is_unquoted_kw(&tokens[sig_indices[k + 1]].token, "not")
        && is_unquoted_kw(&tokens[sig_indices[k + 2]].token, "exists")
    {
        k += 3;
    }
    if k >= sig_indices.len() {
        return Ok((tokens, None));
    }
    // Consume table name (`ident` or `schema.ident`).
    k += 1;
    while k + 1 < sig_indices.len() && matches!(tokens[sig_indices[k]].token, Token::Period) {
        k += 2;
    }
    if k >= sig_indices.len() || !matches!(tokens[sig_indices[k]].token, Token::LParen) {
        return Ok((tokens, None));
    }

    let open_k = k;
    let mut depth = 0usize;
    let mut close_k = None;
    while k < sig_indices.len() {
        match tokens[sig_indices[k]].token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    close_k = Some(k);
                    k += 1;
                    break;
                }
            }
            Token::SemiColon => break,
            _ => {}
        }
        k += 1;
    }
    let Some(close_k) = close_k else {
        return Ok((tokens, None));
    };

    // Skip optional `ON COMMIT {PRESERVE ROWS | DELETE ROWS | DROP}` before `AS`.
    let mut after_k = k;
    if after_k + 2 < sig_indices.len()
        && is_unquoted_kw(&tokens[sig_indices[after_k]].token, "on")
        && is_unquoted_kw(&tokens[sig_indices[after_k + 1]].token, "commit")
    {
        after_k += 2;
        if after_k < sig_indices.len()
            && is_unquoted_kw(&tokens[sig_indices[after_k]].token, "drop")
        {
            after_k += 1;
        } else if after_k + 1 < sig_indices.len()
            && (is_unquoted_kw(&tokens[sig_indices[after_k]].token, "preserve")
                || is_unquoted_kw(&tokens[sig_indices[after_k]].token, "delete"))
            && is_unquoted_kw(&tokens[sig_indices[after_k + 1]].token, "rows")
        {
            after_k += 2;
        }
    }
    if after_k >= sig_indices.len() || !is_unquoted_kw(&tokens[sig_indices[after_k]].token, "as") {
        return Ok((tokens, None));
    }

    // Check whether the parenthesized list is a comma-separated list of bare identifiers.
    let inner_sig = &sig_indices[(open_k + 1)..close_k];
    if inner_sig.is_empty() {
        return Err(Error::SqlParse(
            "CREATE TABLE ... AS column alias list cannot be empty".into(),
        ));
    }
    let mut aliases = Vec::new();
    let mut i = 0usize;
    let mut all_bare_idents = true;
    while i < inner_sig.len() {
        let tok = &tokens[inner_sig[i]].token;
        if let Token::Word(_) = tok {
            aliases.push(parse_pg_ident(tok)?);
            i += 1;
            if i < inner_sig.len() {
                if matches!(tokens[inner_sig[i]].token, Token::Comma) {
                    i += 1;
                    if i == inner_sig.len() {
                        all_bare_idents = false;
                        break;
                    }
                } else {
                    all_bare_idents = false;
                    break;
                }
            }
        } else {
            all_bare_idents = false;
            break;
        }
    }
    if !all_bare_idents {
        return Ok((tokens, None));
    }

    let start = sig_indices[open_k];
    let end = sig_indices[close_k];
    let clean_tokens = tokens
        .into_iter()
        .enumerate()
        .filter_map(|(idx, tok)| (idx < start || idx > end).then_some(tok))
        .collect();
    Ok((clean_tokens, Some(aliases)))
}

fn parse_and_bind_tokens(
    db: &SessionCatalog<'_>,
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
) -> Result<BoundStatement> {
    let start: Vec<&Token> = tokens
        .iter()
        .map(|t| &t.token)
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .skip_while(|t| matches!(t, Token::SemiColon))
        .take_while(|t| !matches!(t, Token::SemiColon))
        .collect();
    if let Some(kind) = command_kind(&start) {
        db.allowed.check(kind)?;
    }
    if is_create_trigger(&start) {
        return bind_create_trigger(db, parse_create_trigger(sql, &tokens)?);
    }
    if let Some(statement) = parse_rights_command(sql, &tokens, multi_msg)? {
        return Ok(statement);
    }
    if let Some(custom) = try_parse_custom_statement(db, &tokens, multi_msg)? {
        return Ok(custom);
    }
    stop::check()?;
    let (clean_tokens, view_meta) = preprocess_create_view_tokens(sql, tokens)?;
    let (clean_tokens, ctas_aliases) = preprocess_ctas_tokens(clean_tokens)?;
    let mut bound = parse_single_statement(clean_tokens, empty_msg, multi_msg, |stmt, keys| {
        if let Some(kind) = ast_kind(&stmt) {
            db.allowed.check(kind)?;
        }
        bind_statement_with_ctas(
            db,
            stmt,
            ctas_aliases,
            keys,
            view_meta.as_ref().map(|(_, definition)| definition),
        )
    })?;
    if let (
        BoundStatement::CreateMaterializedView {
            options,
            sql_definition,
            ..
        },
        Some((given, def)),
    ) = (&mut bound, view_meta)
    {
        *options = given;
        *sql_definition = def.sql;
    }
    Ok(bound)
}

/// Parse exactly one statement and bind it, within the token and recursion limits of every
/// SQL entry point.
pub(super) fn parse_single_statement<T>(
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
    let mut scanner = StatementScanner::default();
    for token in tokens {
        let ends = scanner.push(&token.token);
        match token.token {
            Token::SemiColon if ends => {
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
            let mut scanner = StatementScanner::default();
            let mut complete = true;
            for token in &tokens {
                let ends = scanner.push(token);
                if !matches!(token, Token::Whitespace(_)) {
                    complete = ends;
                }
            }
            complete
        })
}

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
pub(super) struct CteExtensions {
    pub keys: HashMap<Location, CteKeySpec>,
    pub cycles: HashMap<Location, CteCycleSpec>,
    pub searches: HashMap<Location, CteSearchSpec>,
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
