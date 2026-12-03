//! SQL parser wrapper and semantic binder (`sqlparser::ast::Statement` -> typed `BoundStatement`).

use sqlparser::ast::{self, Expr as AstExpr, Statement as AstStmt, Value as AstValue};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::db::Database;
use crate::error::{Error, Result};
use crate::sql::expr::{BinaryOp, BoundExpr, ScalarFunc, UnaryOp, eval_expr};
use crate::sql::types::{
    ColumnMeta, coerce_value, normalize_ident, normalize_object_name, sql_data_type_to_fdb,
};
use crate::sql::views::view_columns;
use crate::types::{ColumnDef, DataType, IndexDef, IndexId, TableId, TableSchema, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundTableIndexSpec {
    pub name: String,
    pub column_indices: Vec<usize>,
    pub unique: bool,
    pub is_primary: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundStatement {
    Query(BoundQuery),
    CreateTable {
        name: String,
        columns: Vec<ColumnDef>,
        indexes: Vec<BoundTableIndexSpec>,
        if_not_exists: bool,
    },
    AlterTableAddColumn {
        table_name: String,
        table_id: TableId,
        schema_version: u32,
        column: ColumnDef,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
    CreateIndex {
        name: String,
        table_name: String,
        table_id: TableId,
        schema_version: u32,
        column_indices: Vec<usize>,
        unique: bool,
        if_not_exists: bool,
    },
    DropIndex {
        name: String,
        if_exists: bool,
    },
    ShowIndexes {
        table_name: Option<String>,
    },
    CreateMaterializedView {
        name: String,
        query: BoundQuery,
        if_not_exists: bool,
    },
    DropMaterializedView {
        name: String,
        if_exists: bool,
    },
    Insert(BoundInsert),
    Update(BoundUpdate),
    Delete(BoundDelete),
    BeginTxn,
    CommitTxn,
    RollbackTxn,
    ShowTables,
    DescribeTable {
        name: String,
    },
    Vacuum {
        table_name: Option<String>,
    },
    Checkpoint,
    Explain(Box<BoundStatement>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSource {
    Table(TableId),
    View { registration_id: u64 },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundRelation {
    pub source: BoundSource,
    pub name: String,
    pub alias: String,
    /// Column offset in the combined `FROM` row.
    pub offset: usize,
    /// Total slot width in the combined `FROM` row (for base tables: `user_cols + 2` for `_row_id`, `_weight`).
    pub width: usize,
    pub user_col_count: usize,
    pub columns: Vec<ScopeColumn>,
    pub schema_version: Option<u32>,
    pub indexes: Vec<IndexDef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScopeColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub is_system: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Cross,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundJoin {
    pub kind: JoinKind,
    pub right: BoundRelation,
    pub on: Option<BoundExpr>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundFrom {
    pub base: BoundRelation,
    pub joins: Vec<BoundJoin>,
}

impl BoundFrom {
    pub fn relations(&self) -> impl Iterator<Item = &BoundRelation> {
        std::iter::once(&self.base).chain(self.joins.iter().map(|j| &j.right))
    }

    pub fn total_width(&self) -> usize {
        self.base.width + self.joins.iter().map(|j| j.right.width).sum::<usize>()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundAggregate {
    pub kind: AggKind,
    pub arg: Option<BoundExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSelectExpr {
    Expr(BoundExpr),
    Aggregate(BoundAggregate),
    /// Expression referencing post-aggregate columns (`[group_by..., aggregates...]`).
    PostAgg(BoundExpr),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundSelectItem {
    pub expr: BoundSelectExpr,
    pub alias: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundOrderBy {
    pub expr: BoundExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundQuery {
    pub from: Option<BoundFrom>,
    pub filter: Option<BoundExpr>,
    pub select_items: Vec<BoundSelectItem>,
    pub distinct: bool,
    pub group_by: Vec<BoundExpr>,
    pub aggregates: Vec<BoundAggregate>,
    pub has_aggregates: bool,
    /// Projected expressions followed by any hidden sort keys, evaluated against
    /// `[group_keys..., agg_results...]` when grouped/aggregated.
    pub post_agg_select: Vec<BoundExpr>,
    /// `HAVING` predicate evaluated against `[group_keys..., agg_results...]`.
    pub having: Option<BoundExpr>,
    /// `ORDER BY` evaluated against the projected row (including hidden keys) or input row.
    pub order_by: Vec<BoundOrderBy>,
    /// Whether `order_by` references projected columns (true) or input `FROM` columns (false).
    pub order_by_uses_output: bool,
    pub limit: Option<BoundExpr>,
    pub offset: Option<BoundExpr>,
    pub output_columns: Vec<ColumnMeta>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundInsertSource {
    Values(Vec<Vec<BoundExpr>>),
    Query(Box<BoundQuery>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundConflictTarget {
    /// Matches a conflict on any unique/primary-key index of the table (`DO NOTHING` only).
    AnyUnique,
    /// Matches a conflict on a specific unique/primary-key index resolved at bind time.
    Index {
        index_id: IndexId,
        column_indices: Vec<usize>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundConflictAction {
    DoNothing,
    DoUpdate {
        /// `(target_user_col_idx, rhs_expr)` bound against `[target_cols..., _row_id, _weight, excluded_cols...]`.
        assignments: Vec<(usize, BoundExpr)>,
        /// Optional `WHERE` predicate bound against the same combined row.
        selection: Option<BoundExpr>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundOnConflict {
    pub target: BoundConflictTarget,
    pub action: BoundConflictAction,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundInsert {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    /// For each target table column `0..schema.columns.len()`, either `Some(src_pos)` or `None` (use default/null).
    pub col_mapping: Vec<Option<usize>>,
    pub source: BoundInsertSource,
    pub on_conflict: Option<BoundOnConflict>,
    pub returning: Option<BoundReturning>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundUpdate {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    pub relation: BoundRelation,
    /// `(target_user_col_idx, rhs_expr)` where `rhs_expr` is bound against `relation`.
    pub assignments: Vec<(usize, BoundExpr)>,
    pub filter: Option<BoundExpr>,
    pub returning: Option<BoundReturning>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundDelete {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    pub relation: BoundRelation,
    pub filter: Option<BoundExpr>,
    pub returning: Option<BoundReturning>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundReturning {
    pub columns: Vec<ColumnMeta>,
    pub exprs: Vec<BoundExpr>,
}

/// Parse a SQL string into a single `BoundStatement`.
pub fn parse_and_bind(db: &Database, sql: &str) -> Result<BoundStatement> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql.trim())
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

    let mut stmts = Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    if stmts.is_empty() {
        return Err(Error::SqlParse("empty SQL statement".into()));
    }
    if stmts.len() > 1 {
        return Err(Error::SqlParse(
            "expected a single SQL statement per execute call".into(),
        ));
    }
    bind_statement(db, stmts.remove(0))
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

pub fn bind_statement(db: &Database, stmt: AstStmt) -> Result<BoundStatement> {
    match stmt {
        AstStmt::Query(q) => Ok(BoundStatement::Query(bind_query(db, *q)?)),
        AstStmt::CreateTable(ct) => bind_create_table(ct),
        AstStmt::CreateIndex(ci) => bind_create_index(db, ci),
        AstStmt::AlterTable(at) => bind_alter_table(db, at),
        AstStmt::Drop {
            object_type,
            if_exists,
            names,
            ..
        } => {
            if names.len() != 1 {
                return Err(Error::SqlPlan(
                    "DROP supports exactly one object name at a time".into(),
                ));
            }
            let name = normalize_object_name(&names[0])?;
            match object_type {
                ast::ObjectType::Table => Ok(BoundStatement::DropTable { name, if_exists }),
                ast::ObjectType::Index => Ok(BoundStatement::DropIndex { name, if_exists }),
                ast::ObjectType::MaterializedView | ast::ObjectType::View => {
                    Ok(BoundStatement::DropMaterializedView { name, if_exists })
                }
                other => Err(Error::SqlPlan(format!("DROP {other} is not supported"))),
            }
        }
        AstStmt::CreateView(cv) => {
            if !cv.materialized {
                return Err(Error::SqlPlan(
                    "use CREATE MATERIALIZED VIEW to create a live DBSP view".into(),
                ));
            }
            let name = normalize_object_name(&cv.name)?;
            let query = bind_query(db, *cv.query)?;
            Ok(BoundStatement::CreateMaterializedView {
                name,
                query,
                if_not_exists: cv.if_not_exists,
            })
        }
        AstStmt::Insert(ins) => Ok(BoundStatement::Insert(bind_insert(db, ins)?)),
        AstStmt::Update(upd) => Ok(BoundStatement::Update(bind_update(db, upd)?)),
        AstStmt::Delete(del) => Ok(BoundStatement::Delete(bind_delete(db, del)?)),
        AstStmt::StartTransaction { .. } => Ok(BoundStatement::BeginTxn),
        AstStmt::Commit { .. } => Ok(BoundStatement::CommitTxn),
        AstStmt::Rollback { .. } => Ok(BoundStatement::RollbackTxn),
        AstStmt::ShowTables { .. } => Ok(BoundStatement::ShowTables),
        AstStmt::ExplainTable { table_name, .. } => Ok(BoundStatement::DescribeTable {
            name: normalize_object_name(&table_name)?,
        }),
        AstStmt::Vacuum(v) => {
            let table_name = match v.table_name {
                Some(obj) => Some(normalize_object_name(&obj)?),
                None => None,
            };
            Ok(BoundStatement::Vacuum { table_name })
        }
        AstStmt::Explain { statement, .. } => {
            let inner = bind_statement(db, *statement)?;
            Ok(BoundStatement::Explain(Box::new(inner)))
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL statement: {other}"
        ))),
    }
}

struct InlineColumnConstraint {
    name: Option<String>,
    unique: bool,
    is_primary: bool,
}

fn bind_column_def(c: ast::ColumnDef) -> Result<(ColumnDef, Vec<InlineColumnConstraint>)> {
    let name = normalize_ident(&c.name);
    if name == "_row_id" || name == "_weight" {
        return Err(Error::SqlPlan(format!(
            "column name '{name}' is reserved for fdb system columns"
        )));
    }
    let data_type = sql_data_type_to_fdb(&c.data_type)?;
    let mut nullable = true;
    let mut default = None;
    let mut col_constraints = Vec::new();
    for opt in c.options {
        let opt_name = opt.name.as_ref().map(normalize_ident);
        match opt.option {
            ast::ColumnOption::NotNull => nullable = false,
            ast::ColumnOption::Null => nullable = true,
            ast::ColumnOption::Default(expr) => {
                let bound = bind_expr_no_scope(&expr)?;
                let raw = eval_expr(&bound, &[], &[])?;
                default = Some(coerce_value(raw, data_type)?);
            }
            ast::ColumnOption::PrimaryKey(pk) => {
                check_constraint_characteristics("PRIMARY KEY", pk.characteristics.as_ref())?;
                check_index_type(pk.index_type.as_ref(), &pk.index_options)?;
                check_constraint_include("PRIMARY KEY", &pk.include)?;
                nullable = false;
                let cname = opt_name.or_else(|| pk.name.as_ref().map(normalize_ident));
                col_constraints.push(InlineColumnConstraint {
                    name: cname,
                    unique: true,
                    is_primary: true,
                });
            }
            ast::ColumnOption::Unique(u) => {
                if matches!(u.nulls_distinct, ast::NullsDistinctOption::NotDistinct) {
                    return Err(Error::SqlPlan(
                        "UNIQUE NULLS NOT DISTINCT is not supported".into(),
                    ));
                }
                check_constraint_characteristics("UNIQUE", u.characteristics.as_ref())?;
                check_index_type(u.index_type.as_ref(), &u.index_options)?;
                check_constraint_include("UNIQUE", &u.include)?;
                let cname = opt_name.or_else(|| u.name.as_ref().map(normalize_ident));
                col_constraints.push(InlineColumnConstraint {
                    name: cname,
                    unique: true,
                    is_primary: false,
                });
            }
            _ => {}
        }
    }
    let mut def = ColumnDef::new(name, data_type, nullable);
    if let Some(v) = default {
        def = def.with_default(v);
    }
    Ok((def, col_constraints))
}

/// Reject `PRIMARY KEY` / `UNIQUE` clauses that `sqlparser` accepts but this engine does not
/// implement, instead of parsing them and silently building something else.
///
/// Constraint validation here is immediate on every write, so reporting success for
/// `DEFERRABLE INITIALLY DEFERRED` (or `NOT ENFORCED`) would promise a guarantee the engine
/// never provides. `NOT DEFERRABLE` and `INITIALLY IMMEDIATE` describe what the engine already
/// does and are accepted.
fn check_constraint_characteristics(
    kind: &str,
    characteristics: Option<&ast::ConstraintCharacteristics>,
) -> Result<()> {
    let Some(characteristics) = characteristics else {
        return Ok(());
    };
    if characteristics.deferrable == Some(true)
        || matches!(
            characteristics.initially,
            Some(ast::DeferrableInitial::Deferred)
        )
    {
        return Err(Error::SqlPlan(format!(
            "deferred {kind} constraints are not supported: {kind} is validated immediately on \
             every write"
        )));
    }
    if characteristics.enforced == Some(false) {
        return Err(Error::SqlPlan(format!(
            "NOT ENFORCED {kind} constraints are not supported"
        )));
    }
    Ok(())
}

/// Reject index access methods other than the B+ tree, which is the only structure `fdb`
/// builds. Accepting `USING HASH` would create a B+ tree under a name that promises otherwise.
///
/// `sqlparser` records `USING` in *two* places depending on where it appears in the statement:
/// the dedicated `index_type` / `using` field when it precedes the column list, and
/// `index_options` when it follows. Both have to be checked, or the trailing spelling
/// (`CREATE INDEX i ON t (a) USING HASH`) slips through.
fn check_index_type(
    index_type: Option<&ast::IndexType>,
    index_options: &[ast::IndexOption],
) -> Result<()> {
    let trailing = index_options.iter().filter_map(|opt| match opt {
        ast::IndexOption::Using(index_type) => Some(index_type),
        _ => None,
    });
    for index_type in index_type.into_iter().chain(trailing) {
        if !matches!(index_type, ast::IndexType::BTree) {
            return Err(Error::SqlPlan(format!(
                "index method {index_type} is not supported: every fdb index is a B+ tree"
            )));
        }
    }
    Ok(())
}

/// Reject an `INCLUDE` list on a `PRIMARY KEY` / `UNIQUE` constraint. `CREATE INDEX ... INCLUDE`
/// is already rejected, and silently dropping the covered columns here would be the same defect.
fn check_constraint_include(kind: &str, include: &[ast::Ident]) -> Result<()> {
    if include.is_empty() {
        return Ok(());
    }
    Err(Error::SqlPlan(format!(
        "{kind} ... INCLUDE is not supported"
    )))
}

fn extract_index_column_name(ic: &ast::IndexColumn) -> Result<String> {
    if matches!(ic.column.options.sort, Some(ast::OrderBySort::Desc)) {
        return Err(Error::SqlPlan(
            "DESC index key ordering is not yet supported".into(),
        ));
    }
    if ic.column.options.nulls_first == Some(true) {
        return Err(Error::SqlPlan(
            "NULLS FIRST index ordering is not supported (indexes use NULLS LAST)".into(),
        ));
    }
    if ic.operator_class.is_some() {
        return Err(Error::SqlPlan(
            "index operator classes are not supported".into(),
        ));
    }
    match &ic.column.expr {
        AstExpr::Identifier(ident) => Ok(normalize_ident(ident)),
        other => Err(Error::SqlPlan(format!(
            "expression index '{other}' is not supported; specify plain column names"
        ))),
    }
}

fn bind_create_table(ct: ast::CreateTable) -> Result<BoundStatement> {
    let name = normalize_object_name(&ct.name)?;
    let mut columns = Vec::with_capacity(ct.columns.len());
    let mut indexes: Vec<BoundTableIndexSpec> = Vec::new();
    let mut has_primary = false;

    for col in ct.columns {
        let col_idx = columns.len();
        let (col_def, col_constraints) = bind_column_def(col)?;
        let col_name = col_def.name.clone();
        columns.push(col_def);
        for InlineColumnConstraint {
            name: opt_name,
            unique,
            is_primary,
        } in col_constraints
        {
            if is_primary {
                if has_primary {
                    return Err(Error::SqlPlan(format!(
                        "multiple primary keys are not allowed on table '{name}'"
                    )));
                }
                has_primary = true;
            }
            let idx_name = opt_name.unwrap_or_else(|| {
                if is_primary {
                    format!("{name}_pkey")
                } else {
                    format!("{name}_{col_name}_key")
                }
            });
            indexes.push(BoundTableIndexSpec {
                name: idx_name,
                column_indices: vec![col_idx],
                unique,
                is_primary,
            });
        }
    }

    for constraint in ct.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(pk) => {
                check_constraint_characteristics("PRIMARY KEY", pk.characteristics.as_ref())?;
                check_index_type(pk.index_type.as_ref(), &pk.index_options)?;
                check_constraint_include("PRIMARY KEY", &pk.include)?;
                if has_primary {
                    return Err(Error::SqlPlan(format!(
                        "multiple primary keys are not allowed on table '{name}'"
                    )));
                }
                has_primary = true;
                if pk.columns.is_empty() {
                    return Err(Error::SqlPlan(
                        "PRIMARY KEY constraint must specify at least one column".into(),
                    ));
                }
                let mut col_indices = Vec::with_capacity(pk.columns.len());
                for ic in &pk.columns {
                    let cname = extract_index_column_name(ic)?;
                    let idx = columns
                        .iter()
                        .position(|c| c.name == cname)
                        .ok_or_else(|| {
                            Error::SqlPlan(format!(
                                "PRIMARY KEY references unknown column '{cname}' in table '{name}'"
                            ))
                        })?;
                    if col_indices.contains(&idx) {
                        return Err(Error::SqlPlan(format!(
                            "duplicate column '{cname}' in PRIMARY KEY"
                        )));
                    }
                    columns[idx].nullable = false;
                    col_indices.push(idx);
                }
                let idx_name = pk
                    .name
                    .as_ref()
                    .or(pk.index_name.as_ref())
                    .map(normalize_ident)
                    .unwrap_or_else(|| format!("{name}_pkey"));
                indexes.push(BoundTableIndexSpec {
                    name: idx_name,
                    column_indices: col_indices,
                    unique: true,
                    is_primary: true,
                });
            }
            ast::TableConstraint::Unique(u) => {
                if matches!(u.nulls_distinct, ast::NullsDistinctOption::NotDistinct) {
                    return Err(Error::SqlPlan(
                        "UNIQUE NULLS NOT DISTINCT is not supported".into(),
                    ));
                }
                check_constraint_characteristics("UNIQUE", u.characteristics.as_ref())?;
                check_index_type(u.index_type.as_ref(), &u.index_options)?;
                check_constraint_include("UNIQUE", &u.include)?;
                if u.columns.is_empty() {
                    return Err(Error::SqlPlan(
                        "UNIQUE constraint must specify at least one column".into(),
                    ));
                }
                let mut col_indices = Vec::with_capacity(u.columns.len());
                let mut col_names = Vec::with_capacity(u.columns.len());
                for ic in &u.columns {
                    let cname = extract_index_column_name(ic)?;
                    let idx = columns
                        .iter()
                        .position(|c| c.name == cname)
                        .ok_or_else(|| {
                            Error::SqlPlan(format!(
                                "UNIQUE references unknown column '{cname}' in table '{name}'"
                            ))
                        })?;
                    if col_indices.contains(&idx) {
                        return Err(Error::SqlPlan(format!(
                            "duplicate column '{cname}' in UNIQUE constraint"
                        )));
                    }
                    col_indices.push(idx);
                    col_names.push(cname);
                }
                let idx_name = u
                    .name
                    .as_ref()
                    .or(u.index_name.as_ref())
                    .map(normalize_ident)
                    .unwrap_or_else(|| format!("{name}_{}_key", col_names.join("_")));
                indexes.push(BoundTableIndexSpec {
                    name: idx_name,
                    column_indices: col_indices,
                    unique: true,
                    is_primary: false,
                });
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported table constraint: {other}"
                )));
            }
        }
    }

    Ok(BoundStatement::CreateTable {
        name,
        columns,
        indexes,
        if_not_exists: ct.if_not_exists,
    })
}

fn bind_create_index(db: &Database, ci: ast::CreateIndex) -> Result<BoundStatement> {
    if ci.predicate.is_some() {
        return Err(Error::SqlPlan(
            "partial indexes (CREATE INDEX ... WHERE) are not supported".into(),
        ));
    }
    if !ci.include.is_empty() {
        return Err(Error::SqlPlan(
            "CREATE INDEX ... INCLUDE is not supported".into(),
        ));
    }
    if ci.nulls_distinct == Some(false) {
        return Err(Error::SqlPlan(
            "NULLS NOT DISTINCT indexes are not supported".into(),
        ));
    }
    check_index_type(ci.using.as_ref(), &ci.index_options)?;
    if ci.concurrently {
        return Err(Error::SqlPlan(
            "CREATE INDEX CONCURRENTLY is not supported: index builds take the table's DDL lock"
                .into(),
        ));
    }
    let table_name = normalize_object_name(&ci.table_name)?;
    let table_id = db.table_id(&table_name)?;
    let schema = db.table_schema(table_id)?;
    if ci.columns.is_empty() {
        return Err(Error::SqlPlan(
            "CREATE INDEX must specify at least one column".into(),
        ));
    }
    let mut column_indices = Vec::with_capacity(ci.columns.len());
    let mut col_names = Vec::with_capacity(ci.columns.len());
    for ic in &ci.columns {
        let cname = extract_index_column_name(ic)?;
        if cname == "_row_id" || cname == "_weight" {
            return Err(Error::SqlPlan(format!(
                "cannot create secondary index on system column '{cname}'"
            )));
        }
        let idx = schema.column_index(&cname).ok_or_else(|| {
            Error::SqlPlan(format!(
                "unknown column '{cname}' in table '{}'",
                schema.name
            ))
        })?;
        if column_indices.contains(&idx) {
            return Err(Error::SqlPlan(format!(
                "duplicate column '{cname}' in CREATE INDEX"
            )));
        }
        column_indices.push(idx);
        col_names.push(cname);
    }
    let name = match ci.name {
        Some(obj) => normalize_object_name(&obj)?,
        None => format!("{table_name}_{}_idx", col_names.join("_")),
    };
    Ok(BoundStatement::CreateIndex {
        name,
        table_name,
        table_id,
        schema_version: schema.version,
        column_indices,
        unique: ci.unique,
        if_not_exists: ci.if_not_exists,
    })
}

fn bind_alter_table(db: &Database, at: ast::AlterTable) -> Result<BoundStatement> {
    let table_name = normalize_object_name(&at.name)?;
    let table_id = db.table_id(&table_name)?;
    let schema_version = db.table_schema(table_id)?.version;
    if at.operations.len() != 1 {
        return Err(Error::SqlPlan(
            "ALTER TABLE supports one operation per statement".into(),
        ));
    }
    match at.operations.into_iter().next().unwrap() {
        ast::AlterTableOperation::AddColumn { column_def, .. } => {
            let (column, col_constraints) = bind_column_def(column_def)?;
            if !col_constraints.is_empty() {
                return Err(Error::SqlPlan(
                    "PRIMARY KEY / UNIQUE constraints in ALTER TABLE ADD COLUMN are not supported; use CREATE UNIQUE INDEX".into(),
                ));
            }
            Ok(BoundStatement::AlterTableAddColumn {
                table_name,
                table_id,
                schema_version,
                column,
            })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported ALTER TABLE operation: {other}"
        ))),
    }
}

fn bind_relation(
    db: &Database,
    name: &str,
    alias: Option<&ast::Ident>,
    offset: usize,
) -> Result<BoundRelation> {
    let rel_alias = alias
        .map(normalize_ident)
        .unwrap_or_else(|| name.to_string());

    if let Ok(table_id) = db.table_id(name) {
        let schema = db.table_schema(table_id)?;
        let user_col_count = schema.columns.len();
        let mut columns = Vec::with_capacity(user_col_count + 2);
        for c in &schema.columns {
            columns.push(ScopeColumn {
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
            });
        }
        columns.push(ScopeColumn {
            name: "_row_id".to_string(),
            data_type: DataType::UInt64,
            nullable: false,
            is_system: true,
        });
        columns.push(ScopeColumn {
            name: "_weight".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            is_system: true,
        });
        let width = columns.len();
        let indexes = db.list_indexes(table_id)?;
        return Ok(BoundRelation {
            source: BoundSource::Table(table_id),
            name: schema.name,
            alias: rel_alias,
            offset,
            width,
            user_col_count,
            columns,
            schema_version: Some(schema.version),
            indexes,
        });
    }

    if let Some(view) = db.get_view(name) {
        let cols = view_columns(db, &view)?;
        let user_col_count = cols.len();
        let columns: Vec<ScopeColumn> = cols
            .into_iter()
            .map(|c| ScopeColumn {
                name: c.name,
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
            })
            .collect();
        let width = columns.len();
        return Ok(BoundRelation {
            source: BoundSource::View {
                registration_id: view.registration_id(),
            },
            name: name.to_string(),
            alias: rel_alias,
            offset,
            width,
            user_col_count,
            columns,
            schema_version: None,
            indexes: Vec::new(),
        });
    }

    Err(Error::TableNotFound(name.to_string()))
}

fn bind_table_factor(
    db: &Database,
    factor: ast::TableFactor,
    offset: usize,
) -> Result<BoundRelation> {
    match factor {
        ast::TableFactor::Table { name, alias, .. } => {
            let tname = normalize_object_name(&name)?;
            bind_relation(db, &tname, alias.as_ref().map(|a| &a.name), offset)
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported FROM table factor: {other}"
        ))),
    }
}

struct Scope<'a> {
    relations: Vec<&'a BoundRelation>,
    /// When `true` (used in `ON CONFLICT DO UPDATE`), unqualified column names resolve
    /// exclusively against `relations[0]` (the target table) rather than `excluded`.
    unqualified_primary_only: bool,
}

impl<'a> Scope<'a> {
    fn empty() -> Self {
        Self {
            relations: Vec::new(),
            unqualified_primary_only: false,
        }
    }

    fn from_single(rel: &'a BoundRelation) -> Self {
        Self {
            relations: vec![rel],
            unqualified_primary_only: false,
        }
    }

    fn for_on_conflict_update(target: &'a BoundRelation, excluded: &'a BoundRelation) -> Self {
        Self {
            relations: vec![target, excluded],
            unqualified_primary_only: true,
        }
    }

    fn expr_is_nullable(&self, expr: &BoundExpr) -> bool {
        let BoundExpr::ColumnRef { index, .. } = expr else {
            return true;
        };
        self.relations
            .iter()
            .find_map(|rel| rel.columns.get(index.checked_sub(rel.offset)?))
            .is_none_or(|column| column.nullable)
    }

    fn resolve_unqualified(&self, col_name: &str) -> Result<(usize, &ScopeColumn)> {
        let mut found: Option<(usize, &ScopeColumn)> = None;
        let search_rels = if self.unqualified_primary_only {
            &self.relations[..self.relations.len().min(1)]
        } else {
            self.relations.as_slice()
        };
        for rel in search_rels {
            for (local_idx, col) in rel.columns.iter().enumerate() {
                if col.name == col_name {
                    if found.is_some() {
                        return Err(Error::SqlPlan(format!(
                            "ambiguous column reference '{col_name}'"
                        )));
                    }
                    found = Some((rel.offset + local_idx, col));
                }
            }
        }
        found.ok_or_else(|| Error::SqlPlan(format!("unknown column '{col_name}'")))
    }

    fn resolve_qualified(&self, qualifier: &str, col_name: &str) -> Result<(usize, &ScopeColumn)> {
        let mut matched_rel = None;
        for rel in &self.relations {
            if rel.alias == qualifier || rel.name == qualifier {
                if matched_rel.is_some() {
                    return Err(Error::SqlPlan(format!(
                        "ambiguous table qualifier '{qualifier}'"
                    )));
                }
                matched_rel = Some(*rel);
            }
        }
        let rel = matched_rel
            .ok_or_else(|| Error::SqlPlan(format!("unknown table qualifier '{qualifier}'")))?;
        for (local_idx, col) in rel.columns.iter().enumerate() {
            if col.name == col_name {
                return Ok((rel.offset + local_idx, col));
            }
        }
        Err(Error::SqlPlan(format!(
            "unknown column '{qualifier}.{col_name}'"
        )))
    }
}

fn bind_insert(db: &Database, ins: ast::Insert) -> Result<BoundInsert> {
    let table_name = match &ins.table {
        ast::TableObject::TableName(obj) => normalize_object_name(obj)?,
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT target: {other}"
            )));
        }
    };
    let table_id = db.table_id(&table_name)?;
    let schema = db.table_schema(table_id)?;

    let col_mapping = if ins.columns.is_empty() {
        (0..schema.columns.len()).map(Some).collect()
    } else {
        let mut mapping = vec![None; schema.columns.len()];
        for (src_pos, col_obj) in ins.columns.iter().enumerate() {
            let cname = normalize_object_name(col_obj)?;
            if cname == "_row_id" || cname == "_weight" {
                return Err(Error::SqlPlan(format!(
                    "cannot insert into system column '{cname}'"
                )));
            }
            let idx = schema.column_index(&cname).ok_or_else(|| {
                Error::SqlPlan(format!(
                    "unknown column '{cname}' in table '{}'",
                    schema.name
                ))
            })?;
            if mapping[idx].is_some() {
                return Err(Error::SqlPlan(format!(
                    "duplicate target column '{cname}' in INSERT"
                )));
            }
            mapping[idx] = Some(src_pos);
        }
        for (idx, col) in schema.columns.iter().enumerate() {
            if mapping[idx].is_none() && !col.nullable && col.default.is_none() {
                return Err(Error::NotNullViolation {
                    column: col.name.clone(),
                });
            }
        }
        mapping
    };

    let expected_arity = if ins.columns.is_empty() {
        schema.columns.len()
    } else {
        ins.columns.len()
    };

    let query = ins
        .source
        .ok_or_else(|| Error::SqlPlan("INSERT requires VALUES or a SELECT source".into()))?;

    let source = match *query.body {
        ast::SetExpr::Values(values) => {
            let mut bound_rows = Vec::with_capacity(values.rows.len());
            for row in values.rows {
                let row_exprs = row.content;
                if row_exprs.len() != expected_arity {
                    return Err(Error::SqlPlan(format!(
                        "INSERT VALUES row has {} expressions, expected {expected_arity}",
                        row_exprs.len()
                    )));
                }
                let mut bound_row = Vec::with_capacity(row_exprs.len());
                for expr in row_exprs {
                    bound_row.push(bind_expr_no_scope(&expr)?);
                }
                bound_rows.push(bound_row);
            }
            BoundInsertSource::Values(bound_rows)
        }
        other => {
            let q = ast::Query {
                body: Box::new(other),
                ..*query
            };
            let bound_q = bind_query(db, q)?;
            if bound_q.output_columns.len() != expected_arity {
                return Err(Error::SqlPlan(format!(
                    "INSERT SELECT returns {} columns, expected {expected_arity}",
                    bound_q.output_columns.len()
                )));
            }
            BoundInsertSource::Query(Box::new(bound_q))
        }
    };

    let target_alias = ins.table_alias.as_ref().map(|a| &a.alias);
    let on_conflict = match ins.on {
        None => None,
        Some(ast::OnInsert::OnConflict(oc)) => {
            let rel = bind_relation(db, &table_name, target_alias, 0)?;
            Some(bind_on_conflict(&schema, &rel, oc)?)
        }
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported INSERT ON clause: {other} (use ON CONFLICT)"
            )));
        }
    };

    let returning = if let Some(items) = ins.returning {
        let rel = bind_relation(db, &table_name, target_alias, 0)?;
        Some(bind_returning(&rel, items)?)
    } else {
        None
    };

    Ok(BoundInsert {
        table_id,
        table_name,
        schema,
        col_mapping,
        source,
        on_conflict,
        returning,
    })
}

fn bind_on_conflict(
    schema: &TableSchema,
    target_rel: &BoundRelation,
    oc: ast::OnConflict,
) -> Result<BoundOnConflict> {
    let target = match oc.conflict_target {
        None => {
            if matches!(oc.action, ast::OnConflictAction::DoUpdate(_)) {
                return Err(Error::SqlPlan(
                    "ON CONFLICT DO UPDATE requires a conflict target (columns or ON CONSTRAINT)"
                        .into(),
                ));
            }
            BoundConflictTarget::AnyUnique
        }
        Some(ast::ConflictTarget::Columns { columns, predicate }) => {
            if predicate.is_some() {
                return Err(Error::SqlPlan(
                    "partial index predicates in ON CONFLICT are not supported".into(),
                ));
            }
            if columns.is_empty() {
                return Err(Error::SqlPlan(
                    "ON CONFLICT target must specify at least one column".into(),
                ));
            }
            let mut target_cols = Vec::with_capacity(columns.len());
            for ident in &columns {
                let cname = normalize_ident(ident);
                let idx = schema.column_index(&cname).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unknown column '{cname}' in ON CONFLICT target for table '{}'",
                        schema.name
                    ))
                })?;
                if target_cols.contains(&idx) {
                    return Err(Error::SqlPlan(format!(
                        "duplicate column '{cname}' in ON CONFLICT target"
                    )));
                }
                target_cols.push(idx);
            }
            let matched = target_rel.indexes.iter().find(|idx| {
                idx.unique
                    && idx.column_indices.len() == target_cols.len()
                    && target_cols.iter().all(|c| idx.column_indices.contains(c))
            });
            let idx = matched.ok_or_else(|| {
                Error::SqlPlan(
                    "there is no unique or exclusion constraint matching the ON CONFLICT specification"
                        .into(),
                )
            })?;
            BoundConflictTarget::Index {
                index_id: idx.index_id,
                column_indices: idx.column_indices.clone(),
            }
        }
        Some(ast::ConflictTarget::OnConstraint(obj)) => {
            let cname = normalize_object_name(&obj)?;
            let idx = target_rel
                .indexes
                .iter()
                .find(|idx| idx.unique && idx.name == cname)
                .ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unique constraint '{cname}' for table '{}' does not exist",
                        schema.name
                    ))
                })?;
            BoundConflictTarget::Index {
                index_id: idx.index_id,
                column_indices: idx.column_indices.clone(),
            }
        }
    };

    let action = match oc.action {
        ast::OnConflictAction::DoNothing => BoundConflictAction::DoNothing,
        ast::OnConflictAction::DoUpdate(do_upd) => {
            let excluded_cols = schema
                .columns
                .iter()
                .map(|c| ScopeColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    is_system: false,
                })
                .collect::<Vec<_>>();
            let excluded_rel = BoundRelation {
                source: target_rel.source.clone(),
                name: "excluded".to_string(),
                alias: "excluded".to_string(),
                offset: target_rel.width,
                width: excluded_cols.len(),
                user_col_count: excluded_cols.len(),
                columns: excluded_cols,
                schema_version: target_rel.schema_version,
                indexes: Vec::new(),
            };
            let scope = Scope::for_on_conflict_update(target_rel, &excluded_rel);

            let mut assignments = Vec::with_capacity(do_upd.assignments.len());
            let mut seen_cols = Vec::new();
            for asgn in do_upd.assignments {
                let cname = match asgn.target {
                    ast::AssignmentTarget::ColumnName(obj) => normalize_object_name(&obj)?,
                    ast::AssignmentTarget::Tuple(_) => {
                        return Err(Error::SqlPlan(
                            "tuple assignment in ON CONFLICT DO UPDATE is not supported".into(),
                        ));
                    }
                };
                if cname == "_row_id" || cname == "_weight" {
                    return Err(Error::SqlPlan(format!(
                        "cannot UPDATE system column '{cname}'"
                    )));
                }
                let col_idx = schema.column_index(&cname).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "unknown column '{cname}' in table '{}'",
                        schema.name
                    ))
                })?;
                if seen_cols.contains(&col_idx) {
                    return Err(Error::SqlPlan(format!(
                        "column '{cname}' assigned multiple times in ON CONFLICT DO UPDATE"
                    )));
                }
                seen_cols.push(col_idx);
                let rhs = bind_scalar_expr(&asgn.value, &scope)?;
                assignments.push((col_idx, rhs));
            }
            let selection = do_upd
                .selection
                .as_ref()
                .map(|e| bind_scalar_expr(e, &scope))
                .transpose()?;
            BoundConflictAction::DoUpdate {
                assignments,
                selection,
            }
        }
    };

    Ok(BoundOnConflict { target, action })
}

fn bind_update(db: &Database, upd: ast::Update) -> Result<BoundUpdate> {
    if !upd.table.joins.is_empty() || upd.from.is_some() {
        return Err(Error::SqlPlan(
            "UPDATE with JOIN/FROM is not yet supported".into(),
        ));
    }
    let rel = bind_table_factor(db, upd.table.relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. } => {
            return Err(Error::SqlPlan(format!(
                "cannot UPDATE materialized view '{}'",
                rel.name
            )));
        }
    };
    let schema = db.table_schema(table_id)?;
    let scope = Scope::from_single(&rel);

    let mut assignments = Vec::with_capacity(upd.assignments.len());
    let mut seen_cols = Vec::new();
    for asgn in upd.assignments {
        let cname = match asgn.target {
            ast::AssignmentTarget::ColumnName(obj) => normalize_object_name(&obj)?,
            ast::AssignmentTarget::Tuple(_) => {
                return Err(Error::SqlPlan(
                    "tuple assignment in UPDATE is not supported".into(),
                ));
            }
        };
        if cname == "_row_id" || cname == "_weight" {
            return Err(Error::SqlPlan(format!(
                "cannot UPDATE system column '{cname}'"
            )));
        }
        let col_idx = schema.column_index(&cname).ok_or_else(|| {
            Error::SqlPlan(format!(
                "unknown column '{cname}' in table '{}'",
                schema.name
            ))
        })?;
        if seen_cols.contains(&col_idx) {
            return Err(Error::SqlPlan(format!(
                "column '{cname}' assigned multiple times in UPDATE"
            )));
        }
        seen_cols.push(col_idx);
        let rhs = bind_scalar_expr(&asgn.value, &scope)?;
        assignments.push((col_idx, rhs));
    }

    let filter = upd
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;

    let returning = upd
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundUpdate {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        assignments,
        filter,
        returning,
    })
}

fn bind_delete(db: &Database, del: ast::Delete) -> Result<BoundDelete> {
    if del.using.is_some() {
        return Err(Error::SqlPlan("DELETE USING is not yet supported".into()));
    }
    let from_tables = match del.from {
        ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t) => t,
    };
    if from_tables.len() != 1 || !from_tables[0].joins.is_empty() {
        return Err(Error::SqlPlan(
            "DELETE supports a single target table".into(),
        ));
    }
    let rel = bind_table_factor(db, from_tables.into_iter().next().unwrap().relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. } => {
            return Err(Error::SqlPlan(format!(
                "cannot DELETE from materialized view '{}'",
                rel.name
            )));
        }
    };
    let schema = db.table_schema(table_id)?;
    let scope = Scope::from_single(&rel);
    let filter = del
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;
    let returning = del
        .returning
        .map(|items| bind_returning(&rel, items))
        .transpose()?;

    Ok(BoundDelete {
        table_id,
        table_name: schema.name.clone(),
        schema,
        relation: rel,
        filter,
        returning,
    })
}

fn bind_returning(rel: &BoundRelation, items: Vec<ast::SelectItem>) -> Result<BoundReturning> {
    let scope = Scope::from_single(rel);
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for item in items {
        match item {
            ast::SelectItem::Wildcard(_) => {
                for (i, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    exprs.push(BoundExpr::ColumnRef {
                        index: i,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                let alias = default_expr_name(&e);
                let bound = bind_scalar_expr(&e, &scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(alias, ty, true));
                exprs.push(bound);
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                let bound = bind_scalar_expr(&expr, &scope)?;
                let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
                columns.push(ColumnMeta::new(normalize_ident(&alias), ty, true));
                exprs.push(bound);
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported RETURNING item: {other}"
                )));
            }
        }
    }
    Ok(BoundReturning { columns, exprs })
}

fn bind_query(db: &Database, query: ast::Query) -> Result<BoundQuery> {
    if query.with.is_some() {
        return Err(Error::SqlPlan("CTEs (WITH) are not yet supported".into()));
    }
    let select = match *query.body {
        ast::SetExpr::Select(s) => *s,
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported query body (expected SELECT): {other}"
            )));
        }
    };

    let distinct = match select.distinct {
        None => false,
        Some(ast::Distinct::Distinct) => true,
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported DISTINCT form: {other}"
            )));
        }
    };

    // Bind FROM and JOINs
    let bound_from = if select.from.is_empty() {
        None
    } else {
        let mut from_iter = select.from.into_iter();
        let first = from_iter.next().unwrap();
        let base = bind_table_factor(db, first.relation, 0)?;
        let mut next_offset = base.width;
        let mut joins: Vec<BoundJoin> = Vec::new();

        for j in first.joins {
            let mut right = bind_table_factor(db, j.relation, next_offset)?;
            next_offset += right.width;
            let (kind, on_ast) = match j.join_operator {
                ast::JoinOperator::Inner(c) | ast::JoinOperator::Join(c) => {
                    (JoinKind::Inner, extract_join_on(c)?)
                }
                ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => {
                    (JoinKind::Left, extract_join_on(c)?)
                }
                ast::JoinOperator::CrossJoin(_) => (JoinKind::Cross, None),
                other => {
                    return Err(Error::SqlPlan(format!("unsupported JOIN type: {other:?}")));
                }
            };
            // Bind ON against base + prior joins + right
            let mut rel_refs: Vec<&BoundRelation> = Vec::with_capacity(joins.len() + 2);
            rel_refs.push(&base);
            for prev in &joins {
                rel_refs.push(&prev.right);
            }
            rel_refs.push(&right);
            let join_scope = Scope {
                relations: rel_refs,
                unqualified_primary_only: false,
            };
            let on = on_ast
                .as_ref()
                .map(|e| bind_scalar_expr(e, &join_scope))
                .transpose()?;
            if kind == JoinKind::Left {
                for column in &mut right.columns {
                    column.nullable = true;
                }
            }
            joins.push(BoundJoin { kind, right, on });
        }

        // Comma-separated FROM tables become CROSS JOINs
        for extra in from_iter {
            if !extra.joins.is_empty() {
                return Err(Error::SqlPlan(
                    "mixing comma-joins with explicit JOINs is not supported".into(),
                ));
            }
            let right = bind_table_factor(db, extra.relation, next_offset)?;
            next_offset += right.width;
            joins.push(BoundJoin {
                kind: JoinKind::Cross,
                right,
                on: None,
            });
        }

        Some(BoundFrom { base, joins })
    };

    let scope = match &bound_from {
        Some(f) => Scope {
            relations: f.relations().collect(),
            unqualified_primary_only: false,
        },
        None => Scope::empty(),
    };

    // Bind WHERE
    let filter = select
        .selection
        .as_ref()
        .map(|e| bind_scalar_expr(e, &scope))
        .transpose()?;

    // Bind GROUP BY
    let group_by_asts = match select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) => exprs,
        ast::GroupByExpr::All(_) => {
            return Err(Error::SqlPlan("GROUP BY ALL is not supported".into()));
        }
    };
    let mut group_by = Vec::with_capacity(group_by_asts.len());
    for g in &group_by_asts {
        group_by.push(bind_scalar_expr(g, &scope)?);
    }

    let order_by_asts = match query.order_by.map(|order| order.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => exprs,
        Some(ast::OrderByKind::All(_)) => {
            return Err(Error::SqlPlan("ORDER BY ALL is not supported".into()));
        }
        None => Vec::new(),
    };

    // Detect if this is an aggregate/grouped query
    let has_aggregates = select.having.is_some()
        || order_by_asts
            .iter()
            .any(|order| expr_contains_aggregate(&order.expr))
        || select.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                expr_contains_aggregate(e)
            }
            _ => false,
        });

    let is_grouped = has_aggregates || !group_by.is_empty();
    let mut aggregates: Vec<BoundAggregate> = Vec::new();
    let mut select_items = Vec::new();
    let mut post_agg_select = Vec::new();
    let mut output_columns = Vec::new();

    for item in select.projection {
        match item {
            ast::SelectItem::Wildcard(_) => {
                if is_grouped {
                    return Err(Error::SqlPlan(
                        "SELECT * cannot be used with GROUP BY or aggregates".into(),
                    ));
                }
                let Some(ref from) = bound_from else {
                    return Err(Error::SqlPlan("SELECT * requires a FROM clause".into()));
                };
                for rel in from.relations() {
                    for (local_idx, c) in rel.columns.iter().enumerate() {
                        if c.is_system {
                            continue;
                        }
                        let expr = BoundExpr::ColumnRef {
                            index: rel.offset + local_idx,
                            name: c.name.clone(),
                            data_type: c.data_type,
                        };
                        output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                        select_items.push(BoundSelectItem {
                            expr: BoundSelectExpr::Expr(expr),
                            alias: c.name.clone(),
                            data_type: c.data_type,
                            nullable: c.nullable,
                        });
                    }
                }
            }
            ast::SelectItem::QualifiedWildcard(kind, _) => {
                if is_grouped {
                    return Err(Error::SqlPlan(
                        "SELECT table.* cannot be used with GROUP BY or aggregates".into(),
                    ));
                }
                let qual = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(obj) => {
                        normalize_object_name(&obj)?
                    }
                    other => {
                        return Err(Error::SqlPlan(format!(
                            "unsupported qualified wildcard: {other}"
                        )));
                    }
                };
                let rel = scope
                    .relations
                    .iter()
                    .find(|r| r.alias == qual || r.name == qual)
                    .ok_or_else(|| {
                        Error::SqlPlan(format!("unknown table qualifier '{qual}' in {qual}.*"))
                    })?;
                for (local_idx, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    let expr = BoundExpr::ColumnRef {
                        index: rel.offset + local_idx,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    };
                    output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    select_items.push(BoundSelectItem {
                        expr: BoundSelectExpr::Expr(expr),
                        alias: c.name.clone(),
                        data_type: c.data_type,
                        nullable: c.nullable,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                let alias = default_expr_name(&e);
                bind_select_expr_item(
                    &e,
                    alias,
                    &scope,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_items,
                    &mut post_agg_select,
                    &mut output_columns,
                )?;
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                bind_select_expr_item(
                    &expr,
                    normalize_ident(&alias),
                    &scope,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_items,
                    &mut post_agg_select,
                    &mut output_columns,
                )?;
            }
            ast::SelectItem::ExprWithAliases { .. } => {
                return Err(Error::SqlPlan(
                    "multiple aliases per SELECT expression are not supported".into(),
                ));
            }
        }
    }

    // Bind HAVING against `[group_by..., aggregates...]`
    let having = if let Some(ref h) = select.having {
        Some(bind_post_agg_expr(h, &scope, &group_by, &mut aggregates)?)
    } else {
        None
    };

    // Bind ORDER BY
    let mut order_by = Vec::new();
    let order_by_uses_output = is_grouped || distinct;
    for oe in order_by_asts {
        let asc = !matches!(oe.options.sort, Some(ast::OrderBySort::Desc));
        // PostgreSQL convention: ASC -> NULLS LAST, DESC -> NULLS FIRST.
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);
        let output_pos = try_order_by_ordinal(&oe.expr, output_columns.len())
            .or_else(|| try_order_by_alias(&oe.expr, &output_columns));

        let bound_ob = if let Some(pos) = output_pos {
            if order_by_uses_output {
                BoundExpr::ColumnRef {
                    index: pos,
                    name: output_columns[pos].name.clone(),
                    data_type: output_columns[pos].data_type,
                }
            } else {
                match &select_items[pos].expr {
                    BoundSelectExpr::Expr(expr) => expr.clone(),
                    _ => unreachable!(),
                }
            }
        } else if order_by_uses_output {
            let (expr, projected_pos) = if is_grouped {
                let expr = bind_post_agg_expr(&oe.expr, &scope, &group_by, &mut aggregates)?;
                let pos = post_agg_select
                    .iter()
                    .position(|selected| selected == &expr);
                (expr, pos)
            } else {
                let expr = bind_scalar_expr(&oe.expr, &scope)?;
                let pos = select_items.iter().position(
                    |item| matches!(&item.expr, BoundSelectExpr::Expr(selected) if selected == &expr),
                );
                (expr, pos)
            };
            if let Some(pos) = projected_pos.filter(|&pos| pos < output_columns.len()) {
                BoundExpr::ColumnRef {
                    index: pos,
                    name: output_columns[pos].name.clone(),
                    data_type: output_columns[pos].data_type,
                }
            } else if distinct {
                return Err(Error::SqlPlan(format!(
                    "ORDER BY expression '{}' must appear in SELECT DISTINCT list",
                    oe.expr
                )));
            } else {
                let data_type = expr.inferred_type().unwrap_or(DataType::VarChar);
                let index = projected_pos.unwrap_or(post_agg_select.len());
                if projected_pos.is_none() {
                    post_agg_select.push(expr);
                }
                BoundExpr::ColumnRef {
                    index,
                    name: oe.expr.to_string(),
                    data_type,
                }
            }
        } else {
            bind_scalar_expr(&oe.expr, &scope)?
        };

        order_by.push(BoundOrderBy {
            expr: bound_ob,
            asc,
            nulls_first,
        });
    }

    // Bind LIMIT / OFFSET
    let (limit, offset) = match query.limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset { limit, offset, .. }) => {
            let lim = limit.as_ref().map(bind_expr_no_scope).transpose()?;
            let off = offset
                .as_ref()
                .map(|o| bind_expr_no_scope(&o.value))
                .transpose()?;
            (lim, off)
        }
        Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (
            Some(bind_expr_no_scope(&limit)?),
            Some(bind_expr_no_scope(&offset)?),
        ),
    };

    Ok(BoundQuery {
        from: bound_from,
        filter,
        select_items,
        distinct,
        group_by,
        aggregates,
        has_aggregates,
        post_agg_select,
        having,
        order_by,
        order_by_uses_output,
        limit,
        offset,
        output_columns,
    })
}

#[allow(clippy::too_many_arguments)]
fn bind_select_expr_item(
    expr: &AstExpr,
    alias: String,
    scope: &Scope<'_>,
    is_grouped: bool,
    group_by: &[BoundExpr],
    aggregates: &mut Vec<BoundAggregate>,
    select_items: &mut Vec<BoundSelectItem>,
    post_agg_select: &mut Vec<BoundExpr>,
    output_columns: &mut Vec<ColumnMeta>,
) -> Result<()> {
    if is_grouped {
        // Also record clean direct form (for DBSP materialized view compiler)
        let direct = if let Some(agg) = try_bind_aggregate(expr, scope)? {
            let idx = push_or_find_agg(aggregates, agg.clone());
            let post_expr = BoundExpr::ColumnRef {
                index: group_by.len() + idx,
                name: format!("__agg_{idx}"),
                data_type: agg.output_type,
            };
            post_agg_select.push(post_expr);
            let ty = agg.output_type;
            let nullable = !matches!(agg.kind, AggKind::CountStar | AggKind::Count);
            output_columns.push(ColumnMeta::new(&alias, ty, nullable));
            select_items.push(BoundSelectItem {
                expr: BoundSelectExpr::Aggregate(agg),
                alias,
                data_type: ty,
                nullable,
            });
            return Ok(());
        } else {
            let post_expr = bind_post_agg_expr(expr, scope, group_by, aggregates)?;
            let ty = post_expr.inferred_type().unwrap_or(DataType::VarChar);
            // If expression is directly a group-by column ref, record its original expr for views.rs
            let sel_expr = if let BoundExpr::ColumnRef { index, .. } = &post_expr
                && *index < group_by.len()
            {
                BoundSelectExpr::Expr(group_by[*index].clone())
            } else {
                BoundSelectExpr::PostAgg(post_expr.clone())
            };
            post_agg_select.push(post_expr);
            (sel_expr, ty)
        };
        let nullable = match &direct.0 {
            BoundSelectExpr::Expr(expr) => scope.expr_is_nullable(expr),
            _ => true,
        };
        output_columns.push(ColumnMeta::new(&alias, direct.1, nullable));
        select_items.push(BoundSelectItem {
            expr: direct.0,
            alias,
            data_type: direct.1,
            nullable,
        });
    } else {
        let bound = bind_scalar_expr(expr, scope)?;
        let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
        let nullable = scope.expr_is_nullable(&bound);
        output_columns.push(ColumnMeta::new(&alias, ty, nullable));
        select_items.push(BoundSelectItem {
            expr: BoundSelectExpr::Expr(bound),
            alias,
            data_type: ty,
            nullable,
        });
    }
    Ok(())
}

fn push_or_find_agg(aggregates: &mut Vec<BoundAggregate>, agg: BoundAggregate) -> usize {
    if let Some(pos) = aggregates.iter().position(|existing| existing == &agg) {
        pos
    } else {
        let pos = aggregates.len();
        aggregates.push(agg);
        pos
    }
}

fn bind_post_agg_expr(
    expr: &AstExpr,
    scope: &Scope<'_>,
    group_by: &[BoundExpr],
    aggregates: &mut Vec<BoundAggregate>,
) -> Result<BoundExpr> {
    if let Some(agg) = try_bind_aggregate(expr, scope)? {
        let ty = agg.output_type;
        let idx = push_or_find_agg(aggregates, agg);
        return Ok(BoundExpr::ColumnRef {
            index: group_by.len() + idx,
            name: format!("__agg_{idx}"),
            data_type: ty,
        });
    }
    // Check if this whole subexpression matches a GROUP BY expression
    if !expr_contains_aggregate(expr)
        && let Ok(bound) = bind_scalar_expr(expr, scope)
    {
        if let Some(gpos) = group_by.iter().position(|g| g == &bound) {
            let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
            return Ok(BoundExpr::ColumnRef {
                index: gpos,
                name: format!("__grp_{gpos}"),
                data_type: ty,
            });
        }
        // Constants / params with no column refs are valid in post-agg expressions
        let mut refs = std::collections::BTreeSet::new();
        bound.collect_col_refs(&mut refs);
        if refs.is_empty() {
            return Ok(bound);
        }
    }

    // Recurse structurally on compound expressions over group keys & aggregates
    match expr {
        AstExpr::Nested(inner) => bind_post_agg_expr(inner, scope, group_by, aggregates),
        AstExpr::UnaryOp { op, expr: inner } => Ok(BoundExpr::Unary {
            op: map_unary_op(op)?,
            expr: Box::new(bind_post_agg_expr(inner, scope, group_by, aggregates)?),
        }),
        AstExpr::BinaryOp { left, op, right } => Ok(BoundExpr::Binary {
            left: Box::new(bind_post_agg_expr(left, scope, group_by, aggregates)?),
            op: map_binary_op(op)?,
            right: Box::new(bind_post_agg_expr(right, scope, group_by, aggregates)?),
        }),
        AstExpr::IsNull(e) => Ok(BoundExpr::IsNull(Box::new(bind_post_agg_expr(
            e, scope, group_by, aggregates,
        )?))),
        AstExpr::IsNotNull(e) => Ok(BoundExpr::IsNotNull(Box::new(bind_post_agg_expr(
            e, scope, group_by, aggregates,
        )?))),
        AstExpr::Cast {
            expr: inner,
            data_type,
            ..
        } => Ok(BoundExpr::Cast {
            expr: Box::new(bind_post_agg_expr(inner, scope, group_by, aggregates)?),
            target: sql_data_type_to_fdb(data_type)?,
        }),
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = operand
                .as_ref()
                .map(|o| bind_post_agg_expr(o, scope, group_by, aggregates).map(Box::new))
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_post_agg_expr(&cw.condition, scope, group_by, aggregates)?,
                    bind_post_agg_expr(&cw.result, scope, group_by, aggregates)?,
                ));
            }
            let el = else_result
                .as_ref()
                .map(|e| bind_post_agg_expr(e, scope, group_by, aggregates).map(Box::new))
                .transpose()?;
            Ok(BoundExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Function(f) => {
            let func = resolve_scalar_func(f)?;
            let raw_args = extract_function_args(&f.args)?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_post_agg_expr(&a, scope, group_by, aggregates)?);
            }
            validate_scalar_arity(func, args.len())?;
            Ok(BoundExpr::ScalarFunc { func, args })
        }
        other => Err(Error::SqlPlan(format!(
            "column or expression '{other}' must appear in GROUP BY or be used in an aggregate function"
        ))),
    }
}

fn extract_join_on(constraint: ast::JoinConstraint) -> Result<Option<AstExpr>> {
    match constraint {
        ast::JoinConstraint::On(e) => Ok(Some(e)),
        ast::JoinConstraint::None => Ok(None),
        other => Err(Error::SqlPlan(format!(
            "unsupported JOIN constraint (use ON ...): {other:?}"
        ))),
    }
}

fn try_order_by_ordinal(expr: &AstExpr, n_cols: usize) -> Option<usize> {
    if let AstExpr::Value(vs) = expr
        && let AstValue::Number(s, _) = &vs.value
        && let Ok(n) = s.parse::<usize>()
        && n >= 1
        && n <= n_cols
    {
        return Some(n - 1);
    }
    None
}

fn try_order_by_alias(expr: &AstExpr, output_columns: &[ColumnMeta]) -> Option<usize> {
    if let AstExpr::Identifier(ident) = expr {
        let name = normalize_ident(ident);
        return output_columns.iter().position(|c| c.name == name);
    }
    None
}

fn expr_contains_aggregate(expr: &AstExpr) -> bool {
    match expr {
        AstExpr::Function(f) => {
            let name = normalize_object_name(&f.name).unwrap_or_default();
            if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
                return true;
            }
            if let ast::FunctionArguments::List(list) = &f.args {
                return list.args.iter().any(|a| match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } => expr_contains_aggregate(e),
                    _ => false,
                });
            }
            false
        }
        AstExpr::Nested(e)
        | AstExpr::UnaryOp { expr: e, .. }
        | AstExpr::IsNull(e)
        | AstExpr::IsNotNull(e)
        | AstExpr::Cast { expr: e, .. } => expr_contains_aggregate(e),
        AstExpr::BinaryOp { left, right, .. } => {
            expr_contains_aggregate(left) || expr_contains_aggregate(right)
        }
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_contains_aggregate)
                || conditions.iter().any(|cw| {
                    expr_contains_aggregate(&cw.condition) || expr_contains_aggregate(&cw.result)
                })
                || else_result.as_deref().is_some_and(expr_contains_aggregate)
        }
        AstExpr::Between {
            expr, low, high, ..
        } => {
            expr_contains_aggregate(expr)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        AstExpr::In { expr, target, .. } => {
            expr_contains_aggregate(expr)
                || match target {
                    ast::InTarget::List(list) => list.iter().any(expr_contains_aggregate),
                    _ => false,
                }
        }
        _ => false,
    }
}

fn try_bind_aggregate(expr: &AstExpr, scope: &Scope<'_>) -> Result<Option<BoundAggregate>> {
    let AstExpr::Function(f) = expr else {
        return Ok(None);
    };
    let name = normalize_object_name(&f.name)?;
    if !matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
        return Ok(None);
    }
    let ast::FunctionArguments::List(list) = &f.args else {
        return Err(Error::SqlPlan(format!(
            "aggregate {name} requires an argument list"
        )));
    };
    let distinct = matches!(
        list.duplicate_treatment,
        Some(ast::DuplicateTreatment::Distinct)
    );
    if list.args.len() != 1 {
        return Err(Error::SqlPlan(format!(
            "aggregate {name} expects 1 argument, got {}",
            list.args.len()
        )));
    }
    let arg_expr = match &list.args[0] {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
            if name != "count" {
                return Err(Error::SqlPlan(format!(
                    "aggregate {name}(*) is not valid; only COUNT(*) supports wildcard"
                )));
            }
            if distinct {
                return Err(Error::SqlPlan("COUNT(DISTINCT *) is not valid".into()));
            }
            return Ok(Some(BoundAggregate {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            }));
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => bind_scalar_expr(e, scope)?,
        other => {
            return Err(Error::SqlPlan(format!(
                "unsupported argument in aggregate {name}: {other}"
            )));
        }
    };

    let arg_ty = arg_expr.inferred_type();
    let (kind, output_type) = match name.as_str() {
        "count" => (AggKind::Count, DataType::Int64),
        "sum" => {
            let out_ty = match arg_ty {
                Some(DataType::Float32 | DataType::Float64) => DataType::Float64,
                Some(DataType::UInt64) => DataType::UInt64,
                _ => DataType::Int64,
            };
            (AggKind::Sum, out_ty)
        }
        "avg" => (AggKind::Avg, DataType::Float64),
        "min" => (AggKind::Min, arg_ty.unwrap_or(DataType::VarChar)),
        "max" => (AggKind::Max, arg_ty.unwrap_or(DataType::VarChar)),
        _ => unreachable!(),
    };

    Ok(Some(BoundAggregate {
        kind,
        arg: Some(arg_expr),
        distinct,
        output_type,
    }))
}

fn bind_expr_no_scope(expr: &AstExpr) -> Result<BoundExpr> {
    bind_scalar_expr(expr, &Scope::empty())
}

fn bind_scalar_expr(expr: &AstExpr, scope: &Scope<'_>) -> Result<BoundExpr> {
    match expr {
        AstExpr::Identifier(ident) => {
            let name = normalize_ident(ident);
            let (index, col) = scope.resolve_unqualified(&name)?;
            Ok(BoundExpr::ColumnRef {
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            })
        }
        AstExpr::CompoundIdentifier(idents) => {
            if idents.len() != 2 {
                return Err(Error::SqlPlan(format!(
                    "unsupported compound identifier '{expr}'"
                )));
            }
            let qual = normalize_ident(&idents[0]);
            let col_name = normalize_ident(&idents[1]);
            let (index, col) = scope.resolve_qualified(&qual, &col_name)?;
            Ok(BoundExpr::ColumnRef {
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            })
        }
        AstExpr::Value(vs) => bind_literal_value(&vs.value),
        AstExpr::TypedString(ts) => {
            let target = sql_data_type_to_fdb(&ts.data_type)?;
            let raw = match &ts.value.value {
                AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => s.clone(),
                other => other.to_string(),
            };
            Ok(BoundExpr::Literal(coerce_value(
                Value::VarChar(raw),
                target,
            )?))
        }
        AstExpr::Nested(inner) => bind_scalar_expr(inner, scope),
        AstExpr::UnaryOp { op, expr } => Ok(BoundExpr::Unary {
            op: map_unary_op(op)?,
            expr: Box::new(bind_scalar_expr(expr, scope)?),
        }),
        AstExpr::BinaryOp { left, op, right } => Ok(BoundExpr::Binary {
            left: Box::new(bind_scalar_expr(left, scope)?),
            op: map_binary_op(op)?,
            right: Box::new(bind_scalar_expr(right, scope)?),
        }),
        AstExpr::IsNull(e) => Ok(BoundExpr::IsNull(Box::new(bind_scalar_expr(e, scope)?))),
        AstExpr::IsNotNull(e) => Ok(BoundExpr::IsNotNull(Box::new(bind_scalar_expr(e, scope)?))),
        AstExpr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(BoundExpr::Between {
            expr: Box::new(bind_scalar_expr(expr, scope)?),
            low: Box::new(bind_scalar_expr(low, scope)?),
            high: Box::new(bind_scalar_expr(high, scope)?),
            negated: *negated,
        }),
        AstExpr::In {
            expr,
            target,
            negated,
            ..
        } => match target {
            ast::InTarget::List(list) => {
                let mut bound_list = Vec::with_capacity(list.len());
                for item in list {
                    bound_list.push(bind_scalar_expr(item, scope)?);
                }
                Ok(BoundExpr::InList {
                    expr: Box::new(bind_scalar_expr(expr, scope)?),
                    list: bound_list,
                    negated: *negated,
                })
            }
            other => Err(Error::SqlPlan(format!(
                "unsupported IN target (only IN (...) value lists are supported): {other}"
            ))),
        },
        AstExpr::Like {
            negated,
            expr,
            pattern,
            ..
        } => Ok(BoundExpr::Like {
            expr: Box::new(bind_scalar_expr(expr, scope)?),
            pattern: Box::new(bind_scalar_expr(pattern, scope)?),
            negated: *negated,
            case_insensitive: false,
        }),
        AstExpr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => Ok(BoundExpr::Like {
            expr: Box::new(bind_scalar_expr(expr, scope)?),
            pattern: Box::new(bind_scalar_expr(pattern, scope)?),
            negated: *negated,
            case_insensitive: true,
        }),
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = operand
                .as_ref()
                .map(|o| bind_scalar_expr(o, scope).map(Box::new))
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_scalar_expr(&cw.condition, scope)?,
                    bind_scalar_expr(&cw.result, scope)?,
                ));
            }
            let el = else_result
                .as_ref()
                .map(|e| bind_scalar_expr(e, scope).map(Box::new))
                .transpose()?;
            Ok(BoundExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Cast {
            expr, data_type, ..
        } => Ok(BoundExpr::Cast {
            expr: Box::new(bind_scalar_expr(expr, scope)?),
            target: sql_data_type_to_fdb(data_type)?,
        }),
        AstExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut args = vec![bind_scalar_expr(expr, scope)?];
            let from = substring_from
                .as_ref()
                .map(|e| bind_scalar_expr(e, scope))
                .transpose()?
                .unwrap_or(BoundExpr::Literal(Value::Int64(1)));
            args.push(from);
            if let Some(len) = substring_for {
                args.push(bind_scalar_expr(len, scope)?);
            }
            Ok(BoundExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args,
            })
        }
        AstExpr::Trim { expr, .. } => Ok(BoundExpr::ScalarFunc {
            func: ScalarFunc::Trim,
            args: vec![bind_scalar_expr(expr, scope)?],
        }),
        AstExpr::Function(f) => {
            let func = resolve_scalar_func(f)?;
            let raw_args = extract_function_args(&f.args)?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_scalar_expr(&a, scope)?);
            }
            validate_scalar_arity(func, args.len())?;
            Ok(BoundExpr::ScalarFunc { func, args })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL expression: {other}"
        ))),
    }
}

fn bind_literal_value(v: &AstValue) -> Result<BoundExpr> {
    match v {
        AstValue::Null => Ok(BoundExpr::Literal(Value::Null)),
        AstValue::Boolean(b) => Ok(BoundExpr::Literal(Value::Bool(*b))),
        AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => {
            Ok(BoundExpr::Literal(Value::VarChar(s.clone())))
        }
        AstValue::HexStringLiteral(h) => {
            let bytes = decode_hex_bytes(h)?;
            Ok(BoundExpr::Literal(Value::VarBytes(bytes)))
        }
        AstValue::Number(s, _) => {
            if let Ok(i) = s.parse::<i64>() {
                Ok(BoundExpr::Literal(Value::Int64(i)))
            } else if let Ok(u) = s.parse::<u64>() {
                Ok(BoundExpr::Literal(Value::UInt64(u)))
            } else if let Ok(f) = s.parse::<f64>() {
                Ok(BoundExpr::Literal(Value::Float64(f)))
            } else {
                Err(Error::SqlParse(format!("invalid numeric literal '{s}'")))
            }
        }
        AstValue::Placeholder(p) => {
            let idx = if let Some(num) = p.strip_prefix('$') {
                num.parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .ok_or_else(|| {
                        Error::SqlParse(format!("invalid parameter placeholder '{p}'"))
                    })?
            } else {
                return Err(Error::SqlParse(format!(
                    "use PostgreSQL positional parameters ($1, $2, ...), got '{p}'"
                )));
            };
            Ok(BoundExpr::Param { index: idx })
        }
        other => Err(Error::SqlPlan(format!("unsupported SQL literal: {other}"))),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    let s = hex
        .strip_prefix("0x")
        .or_else(|| hex.strip_prefix("0X"))
        .unwrap_or(hex);
    if !s.len().is_multiple_of(2) {
        return Err(Error::SqlParse(format!(
            "hex literal '{hex}' must have an even number of digits"
        )));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for pair in s.as_bytes().chunks_exact(2) {
        let pair_str = std::str::from_utf8(pair).unwrap();
        let b = u8::from_str_radix(pair_str, 16)
            .map_err(|_| Error::SqlParse(format!("invalid hex literal '{hex}'")))?;
        out.push(b);
    }
    Ok(out)
}

fn map_unary_op(op: &ast::UnaryOperator) -> Result<UnaryOp> {
    match op {
        ast::UnaryOperator::Minus => Ok(UnaryOp::Neg),
        ast::UnaryOperator::Plus => Ok(UnaryOp::Pos),
        ast::UnaryOperator::Not => Ok(UnaryOp::Not),
        other => Err(Error::SqlPlan(format!(
            "unsupported unary operator: {other}"
        ))),
    }
}

fn map_binary_op(op: &ast::BinaryOperator) -> Result<BinaryOp> {
    match op {
        ast::BinaryOperator::Plus => Ok(BinaryOp::Add),
        ast::BinaryOperator::Minus => Ok(BinaryOp::Sub),
        ast::BinaryOperator::Multiply => Ok(BinaryOp::Mul),
        ast::BinaryOperator::Divide => Ok(BinaryOp::Div),
        ast::BinaryOperator::Modulo => Ok(BinaryOp::Mod),
        ast::BinaryOperator::Eq => Ok(BinaryOp::Eq),
        ast::BinaryOperator::NotEq => Ok(BinaryOp::Ne),
        ast::BinaryOperator::Lt => Ok(BinaryOp::Lt),
        ast::BinaryOperator::LtEq => Ok(BinaryOp::Le),
        ast::BinaryOperator::Gt => Ok(BinaryOp::Gt),
        ast::BinaryOperator::GtEq => Ok(BinaryOp::Ge),
        ast::BinaryOperator::And => Ok(BinaryOp::And),
        ast::BinaryOperator::Or => Ok(BinaryOp::Or),
        ast::BinaryOperator::StringConcat => Ok(BinaryOp::Concat),
        other => Err(Error::SqlPlan(format!(
            "unsupported binary operator: {other}"
        ))),
    }
}

fn resolve_scalar_func(f: &ast::Function) -> Result<ScalarFunc> {
    let name = normalize_object_name(&f.name)?;
    match name.as_str() {
        "lower" => Ok(ScalarFunc::Lower),
        "upper" => Ok(ScalarFunc::Upper),
        "length" | "char_length" | "character_length" => Ok(ScalarFunc::Length),
        "substring" | "substr" => Ok(ScalarFunc::Substring),
        "trim" => Ok(ScalarFunc::Trim),
        "concat" => Ok(ScalarFunc::Concat),
        "coalesce" => Ok(ScalarFunc::Coalesce),
        "nullif" => Ok(ScalarFunc::NullIf),
        "abs" => Ok(ScalarFunc::Abs),
        other => Err(Error::SqlPlan(format!("unknown SQL function '{other}'"))),
    }
}

fn extract_function_args(args: &ast::FunctionArguments) -> Result<Vec<AstExpr>> {
    let ast::FunctionArguments::List(list) = args else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => out.push(e.clone()),
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported function argument: {other}"
                )));
            }
        }
    }
    Ok(out)
}

fn validate_scalar_arity(func: ScalarFunc, n: usize) -> Result<()> {
    let ok = match func {
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Length
        | ScalarFunc::Trim
        | ScalarFunc::Abs => n == 1,
        ScalarFunc::Substring => n == 2 || n == 3,
        ScalarFunc::NullIf => n == 2,
        ScalarFunc::Coalesce | ScalarFunc::Concat => n >= 1,
    };
    if !ok {
        return Err(Error::SqlPlan(format!(
            "wrong number of arguments ({n}) for function {func:?}"
        )));
    }
    Ok(())
}

fn default_expr_name(expr: &AstExpr) -> String {
    match expr {
        AstExpr::Identifier(i) => normalize_ident(i),
        AstExpr::CompoundIdentifier(parts) => parts
            .last()
            .map(normalize_ident)
            .unwrap_or_else(|| expr.to_string()),
        AstExpr::Function(f) => normalize_object_name(&f.name).unwrap_or_else(|_| "func".into()),
        other => other.to_string(),
    }
}
