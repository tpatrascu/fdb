//! `INSTEAD OF` triggers: where their statements end, and how their bodies are parsed and bound.
use super::*;
use crate::page::meta::{TriggerAction, TriggerEvent, ViewTrigger};
use sqlparser::tokenizer::TokenWithSpan;
use std::ops::Range;

/// Finds the semicolons that end statements in a token stream. Those inside a trigger body
/// separate its actions.
///
/// Scripts, the REPL and trigger parsing depend on agreeing about this: an action that escaped
/// its trigger would run as a statement of its own. A malformed trigger therefore extends too
/// far rather than ending too early.
#[derive(Default)]
pub(super) struct StatementScanner {
    state: ScanState,
}

#[derive(Default, Clone, Copy)]
enum ScanState {
    #[default]
    Empty,
    /// Only words that can precede `TRIGGER` so far.
    Prefix {
        create: bool,
    },
    Plain,
    /// Between `CREATE TRIGGER` and the body. `name_next` holds where `begin` would be a name.
    Header {
        name_next: bool,
    },
    Body {
        depth: usize,
        action_start: bool,
    },
    AfterBody,
}

impl StatementScanner {
    /// Take the next token. Returns whether it ends the current statement.
    pub(super) fn push(&mut self, token: &Token) -> bool {
        const PREFIX: [&str; 14] = [
            "explain",
            "logical",
            "analyze",
            "verbose",
            "dbsp",
            "true",
            "false",
            "or",
            "replace",
            "alter",
            "temp",
            "temporary",
            "constraint",
            "create",
        ];
        let is = |word| is_unquoted_kw(token, word);
        self.state = match (self.state, token) {
            (state, Token::Whitespace(_)) => state,
            (ScanState::Body { depth, .. }, Token::SemiColon) => ScanState::Body {
                depth,
                action_start: true,
            },
            (_, Token::SemiColon) => {
                self.state = ScanState::Empty;
                return true;
            }
            (state @ (ScanState::Empty | ScanState::Prefix { .. }), _) => {
                let create = matches!(state, ScanState::Prefix { create: true });
                if create && is("trigger") {
                    ScanState::Header { name_next: true }
                } else if matches!(token, Token::LParen | Token::RParen | Token::Comma)
                    || PREFIX.into_iter().any(is)
                {
                    ScanState::Prefix {
                        create: create || is("create"),
                    }
                } else {
                    ScanState::Plain
                }
            }
            (ScanState::Header { name_next: false }, _) if is("begin") => ScanState::Body {
                depth: 1,
                action_start: true,
            },
            (ScanState::Header { .. }, _) => ScanState::Header {
                name_next: is("on") || matches!(token, Token::Period),
            },
            (
                ScanState::Body {
                    depth,
                    action_start,
                },
                _,
            ) => {
                // Only the start of an action can open or close a block. An `END` anywhere else
                // belongs to a `CASE` or is a mistake.
                if action_start && is("begin") {
                    ScanState::Body {
                        depth: depth + 1,
                        action_start: true,
                    }
                } else if action_start && is("end") {
                    match depth {
                        1 => ScanState::AfterBody,
                        _ => ScanState::Body {
                            depth: depth - 1,
                            action_start: false,
                        },
                    }
                } else {
                    ScanState::Body {
                        depth,
                        action_start: false,
                    }
                }
            }
            (state @ (ScanState::Plain | ScanState::AfterBody), _) => state,
        };
        false
    }
}

/// `CREATE TRIGGER` split into its parts. Expressions and actions are still text, because the
/// catalog keeps them that way and binds them again from it.
pub(super) struct ParsedTrigger {
    name: String,
    view: String,
    event: TriggerEvent,
    condition: Option<String>,
    actions: Vec<String>,
}

pub(super) fn is_create_trigger(sig: &[&Token]) -> bool {
    matches!(sig, [create, trigger, ..]
        if is_unquoted_kw(create, "create") && is_unquoted_kw(trigger, "trigger"))
}

/// Byte ranges of `tokens` in `sql`. The tokenizer counts characters, not bytes.
pub(super) fn token_ranges(sql: &str, tokens: &[&TokenWithSpan]) -> Vec<Range<usize>> {
    let mut at = Location::from((1, 1));
    let mut chars = sql.char_indices();
    let mut offset = 0;
    let mut seek = |target: Location| {
        while at != target {
            let Some((start, ch)) = chars.next() else {
                return sql.len();
            };
            offset = start + ch.len_utf8();
            if ch == '\n' {
                at.line += 1;
                at.column = 1;
            } else {
                at.column += 1;
            }
        }
        offset
    };
    tokens
        .iter()
        .map(|t| seek(t.span.start)..seek(t.span.end))
        .collect()
}

pub(super) fn parse_create_trigger(sql: &str, tokens: &[TokenWithSpan]) -> Result<ParsedTrigger> {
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
    let expect = |at: usize, words: &[&str]| -> Result<usize> {
        for (i, word) in words.iter().enumerate() {
            if !sig.get(at + i).is_some_and(|t| is_unquoted_kw(t, word)) {
                return Err(Error::SqlParse(format!(
                    "expected {} in CREATE TRIGGER, found {}",
                    words.join(" ").to_uppercase(),
                    sig.get(at + i)
                        .map_or("the end".to_string(), |t| format!("'{t}'"))
                )));
            }
        }
        Ok(at + words.len())
    };
    let missing = || Error::SqlParse("unexpected end of CREATE TRIGGER".into());

    let mut k = expect(0, &["create", "trigger"])?;
    let name = parse_pg_ident(sig.get(k).ok_or_else(missing)?)?;
    k = expect(k + 1, &["instead", "of"])?;
    let event = match *sig.get(k).ok_or_else(missing)? {
        t if is_unquoted_kw(t, "insert") => TriggerEvent::Insert,
        t if is_unquoted_kw(t, "update") => TriggerEvent::Update,
        t if is_unquoted_kw(t, "delete") => TriggerEvent::Delete,
        t => {
            return Err(Error::SqlParse(format!(
                "expected INSERT, UPDATE or DELETE in CREATE TRIGGER, found '{t}'"
            )));
        }
    };
    if sig
        .get(k + 1)
        .is_some_and(|t| is_unquoted_kw(t, "or") || is_unquoted_kw(t, "of"))
    {
        return Err(Error::SqlParse(
            "a trigger handles exactly one event, without a column list".into(),
        ));
    }
    k = expect(k + 1, &["on"])?;
    let (view, after_view) = consume_object_name(&sig, k)?;
    k = expect(after_view, &["for", "each", "row"])?;

    let ranges = token_ranges(sql, &spanned);
    let slice = |first: usize, last: usize| sql[ranges[first].start..ranges[last].end].to_string();
    let mut condition = None;
    if sig.get(k).is_some_and(|t| is_unquoted_kw(t, "when")) {
        let open = k + 1;
        if !matches!(sig.get(open), Some(Token::LParen)) {
            return Err(Error::SqlParse(
                "expected a parenthesized condition after WHEN".into(),
            ));
        }
        let mut depth = 0usize;
        let close = (open..sig.len())
            .find(|&i| {
                match sig[i] {
                    Token::LParen => depth += 1,
                    Token::RParen => depth -= 1,
                    _ => {}
                }
                depth == 0
            })
            .ok_or_else(missing)?;
        if close == open + 1 {
            return Err(Error::SqlParse("empty WHEN condition".into()));
        }
        condition = Some(slice(open + 1, close - 1));
        k = close + 1;
    }
    k = expect(k, &["begin"])?;

    let mut actions = Vec::new();
    loop {
        let first = *sig
            .get(k)
            .ok_or_else(|| Error::SqlParse("trigger body is missing END".into()))?;
        if is_unquoted_kw(first, "end") {
            break;
        }
        if matches!(first, Token::SemiColon) {
            return Err(Error::SqlParse("empty action in trigger body".into()));
        }
        if is_unquoted_kw(first, "begin") {
            return Err(Error::SqlPlan(
                "nested blocks are not allowed in a trigger body".into(),
            ));
        }
        let end = (k..sig.len())
            .find(|&i| matches!(sig[i], Token::SemiColon))
            .ok_or_else(|| {
                Error::SqlParse(
                    "trigger body is not terminated: end every action with ';' and the body with \
                     END"
                    .into(),
                )
            })?;
        actions.push(slice(k, end - 1));
        k = end + 1;
    }
    if let Some(extra) = sig.get(k + 1) {
        return Err(Error::SqlParse(format!(
            "unexpected '{extra}' after the END of a trigger"
        )));
    }
    if actions.is_empty() {
        return Err(Error::SqlParse(
            "a trigger body needs at least one action".into(),
        ));
    }
    Ok(ParsedTrigger {
        name,
        view,
        event,
        condition,
        actions,
    })
}

pub(super) fn bind_create_trigger(
    db: &SessionCatalog<'_>,
    parsed: ParsedTrigger,
) -> Result<BoundStatement> {
    let view = parsed.view;
    if db.table_exists(&view) || db.get_view(&view).is_some() {
        return Err(Error::SqlPlan(format!("'{view}' is not an ordinary view")));
    }
    let entry = db
        .ordinary_view(&view)
        .ok_or_else(|| Error::SqlPlan(format!("view '{view}' not found")))?;
    let trigger = ViewTrigger {
        name: parsed.name,
        event: parsed.event,
        condition: parsed.condition,
        actions: Vec::new(),
    };
    bind_condition(&entry, &trigger)?;
    let actions = parsed
        .actions
        .into_iter()
        .map(|sql| Ok(bind_action(db, &entry, trigger.event, &sql, None)?.0))
        .collect::<Result<_>>()?;
    Ok(BoundStatement::CreateTrigger {
        view_id: entry.view_id,
        view,
        trigger: Box::new(ViewTrigger { actions, ..trigger }),
    })
}

/// A trigger ready to plan. [`BoundExpr::Transition`] stands for its row fields.
pub(super) struct BoundTriggerBody {
    pub condition: Option<BoundExpr>,
    pub actions: Vec<BoundStatement>,
}

/// Bind a stored trigger against the current catalog. Temporary tables are not visible to it.
pub(super) fn bind_stored_trigger(
    db: &Database,
    entry: &OrdinaryViewEntry,
    trigger: &ViewTrigger,
) -> Result<BoundTriggerBody> {
    let catalog = SessionCatalog::permanent(db);
    Ok(BoundTriggerBody {
        condition: bind_condition(entry, trigger)?,
        actions: trigger
            .actions
            .iter()
            .map(|a| Ok(bind_action(&catalog, entry, trigger.event, &a.sql, Some(a))?.1))
            .collect::<Result<_>>()?,
    })
}

const OLD: &str = "old";
const NEW: &str = "new";

fn is_image(qualifier: &str) -> bool {
    qualifier == OLD || qualifier == NEW
}

/// The row images of `event` as relations that start at slot `offset`: `OLD`, then `NEW`.
fn image_relations(
    entry: &OrdinaryViewEntry,
    event: TriggerEvent,
    offset: usize,
) -> Vec<BoundRelation> {
    let names: &[&str] = match event {
        TriggerEvent::Insert => &[NEW],
        TriggerEvent::Update => &[OLD, NEW],
        TriggerEvent::Delete => &[OLD],
    };
    let width = entry.columns.len();
    names
        .iter()
        .enumerate()
        .map(|(i, name)| BoundRelation {
            columns: nullable_columns(&entry.columns),
            ..unnamed_relation(name, offset + i * width, width)
        })
        .collect()
}

fn unnamed_relation(name: &str, offset: usize, width: usize) -> BoundRelation {
    BoundRelation {
        source: BoundSource::Cte(CteId(u32::MAX)),
        name: name.to_string(),
        alias: name.to_string(),
        offset,
        width,
        user_col_count: width,
        columns: Vec::new(),
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    }
}

/// Nothing holds the fields of a proposed row to what the query promises about its results.
pub(super) fn nullable_columns(columns: &[ColumnMeta]) -> Vec<ScopeColumn> {
    columns
        .iter()
        .map(|c| ScopeColumn {
            name: c.name.clone(),
            data_type: c.data_type,
            nullable: true,
            is_system: false,
            hidden: false,
        })
        .collect()
}

/// Names one expression of a trigger can use: its target's row, if it has one, and the images.
/// Unqualified names only reach the target.
struct BodyScope {
    relations: Vec<BoundRelation>,
}

impl BodyScope {
    fn new(entry: &OrdinaryViewEntry, event: TriggerEvent, target: Option<&BoundRelation>) -> Self {
        let target = target
            .cloned()
            .unwrap_or_else(|| unnamed_relation("", 0, 0));
        let images = image_relations(entry, event, target.width);
        Self {
            relations: std::iter::once(target).chain(images).collect(),
        }
    }

    fn bind(&self, expr: &AstExpr) -> Result<BoundExpr> {
        reject_default(expr)?;
        let scope = Scope::primary_only(self.relations.iter().collect());
        let bound = bind_scalar_expr(expr, &scope)?;
        let mut volatile = false;
        bound.visit_nodes(&mut |node| {
            volatile |=
                matches!(node, BoundExpr::ScalarFunc { func, .. } if func.is_non_deterministic());
        });
        if volatile {
            return Err(Error::SqlPlan(
                "volatile functions are not allowed in triggers".into(),
            ));
        }
        let (target, images) = self.relations.split_first().expect("target relation");
        let bound = bound.replace_columns(&|index, name, data_type| {
            let name = name.to_string();
            if index < target.width {
                return Some(BoundExpr::ColumnRef {
                    index,
                    name,
                    data_type,
                });
            }
            let image = images
                .iter()
                .find(|r| (r.offset..r.offset + r.width).contains(&index))?;
            Some(BoundExpr::Transition {
                index: index - target.width,
                name: format!("{}.{name}", image.name.to_uppercase()),
                data_type,
            })
        });
        bound.ok_or_else(|| Error::SqlPlan("trigger expression reads an unknown slot".into()))
    }

    fn bind_predicate(&self, expr: &AstExpr) -> Result<BoundExpr> {
        let bound = self.bind(expr)?;
        if !matches!(bound, BoundExpr::Literal(Value::Null))
            && bound.inferred_type() != Some(DataType::Bool)
        {
            return Err(Error::SqlPlan(
                "a trigger condition must be a Boolean expression".into(),
            ));
        }
        Ok(bound)
    }
}

/// `DEFAULT` parses as a column name, so it would silently read a column called that.
pub(super) fn reject_default(expr: &AstExpr) -> Result<()> {
    match expr {
        AstExpr::Identifier(ident)
            if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default") =>
        {
            Err(Error::SqlPlan(
                "DEFAULT is not supported when writing to a view or in a trigger".into(),
            ))
        }
        _ => Ok(()),
    }
}

fn bind_condition(entry: &OrdinaryViewEntry, trigger: &ViewTrigger) -> Result<Option<BoundExpr>> {
    let Some(sql) = &trigger.condition else {
        return Ok(None);
    };
    let tokens = definition_tokens(sql, "triggers")?;
    let depth = check_token_budget(tokens.iter().map(|t| &t.token))?;
    crate::stack::with_syntax_headroom(depth.recursive, depth.levels, || {
        let mut parser = Parser::new(&PostgreSqlDialect {})
            .with_recursion_limit(384)
            .with_tokens_with_locations(tokens);
        let ast = parser
            .parse_expr()
            .map_err(|e| Error::SqlParse(format!("invalid WHEN condition: {e}")))?;
        if parser.peek_token().token != Token::EOF {
            return Err(Error::SqlParse(format!(
                "unexpected '{}' in WHEN condition",
                parser.peek_token().token
            )));
        }
        BodyScope::new(entry, trigger.event, None)
            .bind_predicate(&ast)
            .map(Some)
    })
}

/// Bind one action. `saved` is what the catalog recorded when the trigger was created: columns
/// added to the table since are invisible to a positional `INSERT`.
fn bind_action(
    db: &SessionCatalog<'_>,
    entry: &OrdinaryViewEntry,
    event: TriggerEvent,
    sql: &str,
    saved: Option<&TriggerAction>,
) -> Result<(TriggerAction, BoundStatement)> {
    let unsupported = |what: &str| {
        Err(Error::SqlPlan(format!(
            "{what} is not supported in a trigger body"
        )))
    };
    let tokens = definition_tokens(sql, "triggers")?;
    let (relation, schema, target_ordinals, statement) = parse_single_statement(
        tokens,
        "empty trigger action",
        "expected a single statement as trigger action",
        |stmt, _| match stmt {
            AstStmt::Insert(ins) => {
                let ast::TableObject::TableName(name) = &ins.table else {
                    return unsupported("this INSERT target");
                };
                if ins.on.is_some() {
                    return unsupported("ON CONFLICT");
                }
                if ins.returning.is_some() {
                    return unsupported("RETURNING");
                }
                let Some(source) = ins.source else {
                    return unsupported("INSERT without VALUES");
                };
                if !is_plain_values(&source) {
                    return unsupported("INSERT from a query");
                }
                let ast::SetExpr::Values(values) = *source.body else {
                    unreachable!("checked above");
                };
                let alias = ins.table_alias.as_ref().map(|a| &a.alias);
                let (rel, schema) = action_target(db, &normalize_object_name(name)?, alias)?;
                let ordinals = if ins.columns.is_empty() {
                    let visible =
                        saved.map_or(schema.columns.len(), |a| a.visible_columns as usize);
                    (0..visible.min(schema.columns.len())).collect()
                } else {
                    insert_ordinals(&rel, None, "table", &ins.columns)?
                };
                let scope = BodyScope::new(entry, event, None);
                let rows = bind_values_rows(values, ordinals.len(), &|e| scope.bind(e))?;
                let missing = |column: usize| Error::NotNullViolation {
                    column: schema.columns[column].name.clone(),
                };
                let bound = BoundStatement::Insert(BoundInsert {
                    table_id: schema.table_id,
                    table_name: schema.name.clone(),
                    col_mapping: insert_mapping(&schema, &ordinals, &missing)?,
                    schema: schema.clone(),
                    source: BoundInsertSource::Values(rows),
                    on_conflict: None,
                    returning: None,
                });
                Ok((rel, schema, ordinals, bound))
            }
            AstStmt::Update(upd) => {
                check_update_form(&upd)?;
                if upd.from.is_some() {
                    return unsupported("UPDATE ... FROM");
                }
                if upd.returning.is_some() {
                    return unsupported("RETURNING");
                }
                let (name, alias) = dml_table_factor(upd.table.relation)?;
                let (rel, schema) = action_target(db, &name, alias.as_ref().map(|a| &a.name))?;
                for a in &upd.assignments {
                    if let ast::AssignmentTarget::ColumnName(obj) = &a.target
                        && let [qualifier, _] = obj.0.as_slice()
                        && is_image(&normalize_object_name(&ast::ObjectName(vec![
                            qualifier.clone(),
                        ]))?)
                    {
                        return Err(Error::SqlPlan(format!(
                            "cannot assign to trigger row field '{obj}'"
                        )));
                    }
                }
                let scope = BodyScope::new(entry, event, Some(&rel));
                let assignments =
                    bind_assignments(upd.assignments, &rel, None, "table", &|e| scope.bind(e))?;
                let filter = upd
                    .selection
                    .as_ref()
                    .map(|e| scope.bind_predicate(e))
                    .transpose()?;
                let ordinals = assignments.iter().map(|(col, _)| *col).collect();
                let bound = BoundStatement::Update(BoundUpdate::Single(BoundSingleUpdate {
                    table_id: schema.table_id,
                    table_name: schema.name.clone(),
                    schema: schema.clone(),
                    relation: rel.clone(),
                    assignments,
                    filter,
                    returning: None,
                }));
                Ok((rel, schema, ordinals, bound))
            }
            AstStmt::Delete(del) => {
                if del.using.is_some() {
                    return unsupported("DELETE ... USING");
                }
                if del.returning.is_some() {
                    return unsupported("RETURNING");
                }
                let (name, alias) = dml_table_factor(delete_target(del.from)?)?;
                if del.limit.is_some() || !del.order_by.is_empty() {
                    return unsupported("DELETE with ORDER BY / LIMIT");
                }
                let (rel, schema) = action_target(db, &name, alias.as_ref().map(|a| &a.name))?;
                let scope = BodyScope::new(entry, event, Some(&rel));
                let filter = del
                    .selection
                    .as_ref()
                    .map(|e| scope.bind_predicate(e))
                    .transpose()?;
                let bound =
                    BoundStatement::Delete(BoundDelete::Single(Box::new(BoundSingleDelete {
                        table_id: schema.table_id,
                        table_name: schema.name.clone(),
                        schema: schema.clone(),
                        relation: rel.clone(),
                        filter,
                        returning: None,
                    })));
                Ok((rel, schema, Vec::new(), bound))
            }
            _ => Err(Error::SqlPlan(
                "a trigger action must be INSERT ... VALUES, UPDATE or DELETE on a table".into(),
            )),
        },
    )?;
    let action = TriggerAction {
        sql: sql.to_string(),
        table_id: schema.table_id,
        schema_version: schema.version,
        visible_columns: relation.user_col_count as u32,
        target_ordinals: target_ordinals.into_iter().map(|o| o as u32).collect(),
    };
    if let Some(saved) = saved
        && (saved.table_id != action.table_id
            || saved.target_ordinals != action.target_ordinals
            || !is_schema_prefix(saved.schema_version, saved.visible_columns, &schema))
    {
        return Err(Error::InvalidSchema(format!(
            "trigger action on table '{}' does not match its saved binding",
            schema.name
        )));
    }
    Ok((action, statement))
}

/// The permanent table an action writes, with its current columns.
fn action_target(
    db: &SessionCatalog<'_>,
    name: &str,
    alias: Option<&ast::Ident>,
) -> Result<(BoundRelation, TableSchema)> {
    if !db.table_exists(name)
        && (db.ordinary_view_id(name).is_some() || db.get_view(name).is_some())
    {
        return Err(Error::SqlPlan(format!(
            "a trigger action cannot write to view '{name}'"
        )));
    }
    let table_id = db.table_id(name)?;
    if table_id.is_temp() {
        return Err(Error::SqlPlan(format!(
            "a trigger action cannot write to temporary table '{name}'"
        )));
    }
    db.check_local_write(table_id)?;
    let rel = bind_relation(db, name, alias, 0)?;
    let schema = db.table_schema(table_id)?;
    if rel.source != BoundSource::Table(table_id) || rel.schema_version != Some(schema.version) {
        return Err(Error::SqlPlan(format!(
            "table '{name}' changed during binding"
        )));
    }
    if is_image(&rel.alias) {
        return Err(Error::SqlPlan(format!(
            "'{}' names a trigger row here; give table '{name}' another alias",
            rel.alias
        )));
    }
    Ok((rel, schema))
}
