//! Syntax of the statements about users and rights.

use sqlparser::tokenizer::TokenWithSpan;

use super::*;
use crate::rights::Action;

pub(super) fn is_rights_command(sig: &[&Token]) -> bool {
    let is = |at: usize, words: &[&str]| {
        sig.get(at)
            .is_some_and(|t| words.iter().any(|word| is_unquoted_kw(t, word)))
    };
    is(0, &["grant", "revoke"])
        || is(0, &["create", "drop"]) && is(1, &["user"])
        || is(0, &["show"]) && is(1, &["users", "grants"])
}

/// Parse one statement that changes users or rights.
pub(crate) fn parse_rights_statement(sql: &str) -> Result<RightsStatement> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    match parse_rights_command(sql, &tokens, "expected one statement in each string")? {
        Some(BoundStatement::ChangeRights(statement)) => Ok(statement),
        _ => Err(Error::SqlParse(
            "expected CREATE USER, DROP USER, GRANT or REVOKE".into(),
        )),
    }
}

/// `None` if `tokens`, which are a part of `sql`, are some other statement.
pub(super) fn parse_rights_command(
    sql: &str,
    tokens: &[TokenWithSpan],
    multi_msg: &str,
) -> Result<Option<BoundStatement>> {
    let mut spanned: Vec<&TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .skip_while(|t| matches!(t.token, Token::SemiColon))
        .collect();
    while spanned
        .last()
        .is_some_and(|t| matches!(t.token, Token::SemiColon))
    {
        spanned.pop();
    }
    let sig: Vec<&Token> = spanned.iter().map(|t| &t.token).collect();
    if !is_rights_command(&sig) {
        return Ok(None);
    }
    if sig.iter().any(|t| matches!(t, Token::SemiColon)) {
        return Err(Error::SqlParse(multi_msg.into()));
    }
    let _depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    let mut input = Input { sig: &sig, at: 0 };
    let statement = if input.eat("show") {
        parse_show(&mut input)?
    } else if input.eat("grant") {
        BoundStatement::ChangeRights(parse_grant(&mut input, |condition| {
            let ranges = token_ranges(sql, &spanned[condition..]);
            let end = ranges.last().map_or(sql.len(), |r| r.end);
            sql[ranges[0].start..end].to_string()
        })?)
    } else if input.eat("revoke") {
        BoundStatement::ChangeRights(parse_revoke(&mut input)?)
    } else {
        let create = input.eat("create");
        if !create {
            input.expect("drop")?;
        }
        input.expect("user")?;
        let name = input.name("a user name")?;
        BoundStatement::ChangeRights(if create {
            RightsStatement::CreateUser(name)
        } else {
            RightsStatement::DropUser(name)
        })
    };
    input.end()?;
    Ok(Some(statement))
}

struct Input<'a> {
    sig: &'a [&'a Token],
    at: usize,
}

impl Input<'_> {
    fn unexpected(&self, expected: &str) -> Error {
        Error::SqlParse(match self.sig.get(self.at) {
            Some(token) => format!("expected {expected}, found '{token}'"),
            None => format!("expected {expected}"),
        })
    }

    fn eat(&mut self, word: &str) -> bool {
        let found = (self.sig.get(self.at)).is_some_and(|t| is_unquoted_kw(t, word));
        self.at += usize::from(found);
        found
    }

    fn eat_token(&mut self, token: &Token) -> bool {
        let found = self.sig.get(self.at) == Some(&token);
        self.at += usize::from(found);
        found
    }

    fn expect(&mut self, word: &str) -> Result<()> {
        if self.eat(word) {
            return Ok(());
        }
        Err(self.unexpected(&word.to_ascii_uppercase()))
    }

    /// A name without a qualifier.
    fn name(&mut self, what: &str) -> Result<String> {
        let Some(token @ Token::Word(_)) = self.sig.get(self.at) else {
            return Err(self.unexpected(what));
        };
        self.at += 1;
        parse_pg_ident(token)
    }

    /// Table names may be qualified, like in every other statement.
    fn relation(&mut self) -> Result<String> {
        let (name, after) = consume_object_name(self.sig, self.at)?;
        self.at = after;
        Ok(name)
    }

    /// `None` for `DATABASE`.
    fn relation_or_database(&mut self) -> Result<Option<String>> {
        self.expect("on")?;
        if self.eat("database") {
            return Ok(None);
        }
        self.relation().map(Some)
    }

    fn action(&mut self) -> Result<Action> {
        for action in Action::ALL.into_iter().filter(|a| !a.is_for_database()) {
            if self.eat(action.name()) {
                return Ok(action);
            }
        }
        if self.eat("create") {
            if self.eat("table") {
                return Ok(Action::CreateTable);
            }
            if self.eat("view") {
                return Ok(Action::CreateView);
            }
            return Err(self.unexpected("TABLE or VIEW"));
        }
        Err(self.unexpected("SELECT, INSERT, UPDATE, DELETE, CREATE TABLE or CREATE VIEW"))
    }

    fn columns(&mut self) -> Result<Option<Vec<String>>> {
        if !self.eat_token(&Token::LParen) {
            return Ok(None);
        }
        let mut columns = Vec::new();
        loop {
            columns.push(self.name("a column name")?);
            if self.eat_token(&Token::RParen) {
                return Ok(Some(columns));
            }
            if !self.eat_token(&Token::Comma) {
                return Err(self.unexpected("',' or ')'"));
            }
        }
    }

    fn end(&self) -> Result<()> {
        if self.at == self.sig.len() {
            return Ok(());
        }
        Err(self.unexpected("the end of the statement"))
    }
}

/// `condition` returns the text from a token to the end.
fn parse_grant(
    input: &mut Input<'_>,
    condition: impl FnOnce(usize) -> String,
) -> Result<RightsStatement> {
    let mut actions = Vec::new();
    loop {
        let action = input.action()?;
        let columns = input.columns()?;
        if columns.is_some() && (action == Action::Delete || action.is_for_database()) {
            return Err(Error::SqlPlan(format!(
                "{} cannot be limited to columns",
                action.name()
            )));
        }
        actions.push((action, columns));
        if !input.eat_token(&Token::Comma) {
            break;
        }
    }
    let relation = input.relation_or_database()?;
    check_actions(actions.iter().map(|(a, _)| *a), relation.is_none())?;
    input.expect("to")?;
    let user = input.name("a user name")?;
    let mut sql = None;
    if input.eat("where") {
        if relation.is_none() {
            return Err(Error::SqlPlan(
                "a right to the database cannot have a condition".into(),
            ));
        }
        if input.at == input.sig.len() {
            return Err(input.unexpected("a condition after WHERE"));
        }
        sql = Some(condition(input.at));
        input.at = input.sig.len();
    }
    Ok(RightsStatement::Grant {
        actions,
        relation,
        user,
        condition: sql,
    })
}

fn parse_revoke(input: &mut Input<'_>) -> Result<RightsStatement> {
    let mut actions = Vec::new();
    let all = input.eat("all");
    if all {
        actions.extend(Action::ALL.into_iter().filter(|a| !a.is_for_database()));
    } else {
        loop {
            actions.push(input.action()?);
            if input.sig.get(input.at) == Some(&&Token::LParen) {
                return Err(Error::SqlPlan(
                    "REVOKE removes the right to all columns, use GRANT to change its columns"
                        .into(),
                ));
            }
            if !input.eat_token(&Token::Comma) {
                break;
            }
        }
    }
    let relation = input.relation_or_database()?;
    check_actions(actions.iter().copied(), relation.is_none())?;
    input.expect("from")?;
    let user = input.name("a user name")?;
    Ok(RightsStatement::Revoke {
        actions,
        relation,
        user,
    })
}

fn check_actions(actions: impl Iterator<Item = Action>, database: bool) -> Result<()> {
    let mut seen = Vec::new();
    for action in actions {
        let name = action.name();
        if seen.contains(&action) {
            return Err(Error::SqlPlan(format!("{name} is listed twice")));
        }
        if action.is_for_database() != database {
            return Err(Error::SqlPlan(if database {
                format!("{name} is a right to a table or view, not to the database")
            } else {
                format!("{name} is a right to the database, use ON DATABASE")
            }));
        }
        seen.push(action);
    }
    Ok(())
}

fn parse_show(input: &mut Input<'_>) -> Result<BoundStatement> {
    if input.eat("users") {
        return Ok(BoundStatement::ShowUsers);
    }
    input.expect("grants")?;
    let (mut relation, mut user) = (None, None);
    if input.eat("on") {
        relation = Some(input.relation()?);
    } else if input.eat("for") {
        user = Some(input.name("a user name")?);
    }
    Ok(BoundStatement::ShowGrants { relation, user })
}
