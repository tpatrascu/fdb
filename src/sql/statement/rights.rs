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

    /// `DATABASE`, `FUNCTION <name>`, or a relation name.
    fn target(&mut self) -> Result<ParsedTarget> {
        self.expect("on")?;
        if self.eat("database") {
            return Ok(ParsedTarget::Database);
        }
        if self.eat("function") {
            return Ok(ParsedTarget::Function(self.name("a function name")?));
        }
        for kw in ["table", "view", "schema", "sequence", "index", "trigger"] {
            if self.sig.get(self.at).is_some_and(|t| is_unquoted_kw(t, kw))
                && self.sig.get(self.at + 1).is_some_and(|t| {
                    matches!(t, Token::Word(_))
                        && !is_unquoted_kw(t, "to")
                        && !is_unquoted_kw(t, "from")
                })
            {
                return Err(Error::SqlPlan(format!(
                    "ON {} is not supported in GRANT/REVOKE",
                    kw.to_ascii_uppercase()
                )));
            }
        }
        self.relation().map(ParsedTarget::Relation)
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
        Err(self.unexpected("SELECT, INSERT, UPDATE, DELETE, EXECUTE, CREATE TABLE or CREATE VIEW"))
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

enum ParsedTarget {
    Database,
    Relation(String),
    Function(String),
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
        if columns.is_some() && (action == Action::Delete || !action.is_for_relation()) {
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
    let target = input.target()?;
    check_actions(actions.iter().map(|(a, _)| *a), &target)?;
    input.expect("to")?;
    let user = input.name("a user name")?;
    let mut sql = None;
    if input.eat("where") {
        match target {
            ParsedTarget::Database => {
                return Err(Error::SqlPlan(
                    "a right to the database cannot have a condition".into(),
                ));
            }
            ParsedTarget::Function(_) => {
                return Err(Error::SqlPlan(
                    "a right to a function cannot have a condition".into(),
                ));
            }
            ParsedTarget::Relation(_) => {}
        }
        if input.at == input.sig.len() {
            return Err(input.unexpected("a condition after WHERE"));
        }
        sql = Some(condition(input.at));
        input.at = input.sig.len();
    }
    Ok(match target {
        ParsedTarget::Database => RightsStatement::Grant {
            actions,
            relation: None,
            user,
            condition: sql,
        },
        ParsedTarget::Relation(relation) => RightsStatement::Grant {
            actions,
            relation: Some(relation),
            user,
            condition: sql,
        },
        ParsedTarget::Function(function) => RightsStatement::GrantFunction { function, user },
    })
}

fn parse_revoke(input: &mut Input<'_>) -> Result<RightsStatement> {
    let mut actions = Vec::new();
    let all = input.eat("all");
    if all {
        actions.extend(Action::ALL.into_iter().filter(|a| a.is_for_relation()));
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
    let target = input.target()?;
    check_actions(actions.iter().copied(), &target)?;
    input.expect("from")?;
    let user = input.name("a user name")?;
    Ok(match target {
        ParsedTarget::Database => RightsStatement::Revoke {
            actions,
            relation: None,
            user,
        },
        ParsedTarget::Relation(relation) => RightsStatement::Revoke {
            actions,
            relation: Some(relation),
            user,
        },
        ParsedTarget::Function(function) => RightsStatement::RevokeFunction { function, user },
    })
}

fn check_actions(actions: impl Iterator<Item = Action>, target: &ParsedTarget) -> Result<()> {
    let mut seen = Vec::new();
    for action in actions {
        let name = action.name();
        if seen.contains(&action) {
            return Err(Error::SqlPlan(format!("{name} is listed twice")));
        }
        match target {
            ParsedTarget::Database if !action.is_for_database() => {
                return Err(Error::SqlPlan(if action.is_for_function() {
                    format!("{name} is a right to a function, use ON FUNCTION")
                } else {
                    format!("{name} is a right to a table or view, not to the database")
                }));
            }
            ParsedTarget::Function(_) if !action.is_for_function() => {
                return Err(Error::SqlPlan(format!(
                    "{name} is not a right to a function"
                )));
            }
            ParsedTarget::Relation(_) if !action.is_for_relation() => {
                return Err(Error::SqlPlan(if action.is_for_function() {
                    format!("{name} is a right to a function, use ON FUNCTION")
                } else {
                    format!("{name} is a right to the database, use ON DATABASE")
                }));
            }
            _ => {}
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
    let (mut relation, mut function, mut user) = (None, None, None);
    if input.eat("on") {
        if input.eat("function") {
            function = Some(input.name("a function name")?);
        } else {
            relation = Some(input.relation()?);
        }
    } else if input.eat("for") {
        user = Some(input.name("a user name")?);
    }
    Ok(BoundStatement::ShowGrants {
        relation,
        function,
        user,
    })
}
