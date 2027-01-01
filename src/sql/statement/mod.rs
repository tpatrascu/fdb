//! Every statement that is not only a query: how it is parsed, bound and checked.
//!
//! The binder of `fdb-query` binds the queries and expressions in it. The names that it has to make
//! public for that are listed below.

use sqlparser::ast::{self, Expr as AstExpr, Statement as AstStmt};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use super::binder::{
    BinderCtx, BoundFrom, BoundJoin, BoundQuery, BoundRelation, BoundSelect, BoundSetExpr,
    BoundSource, CteExtensions, CteId, ExprFlags, HirExpr, JoinKind, OrdinaryView, OrdinaryViews,
    QueryBindings, ReadAccess, RelationCatalog, RelationTable, RelationView, RestrictedRelation,
    Scope, ScopeColumn, ViewExpansion, ViewFailure, bind_classified_definition, bind_expr_no_scope,
    bind_from_clauses, bind_hir_expr, bind_query, bind_query_after, bind_relation,
    bind_scalar_expr, bind_statement_expr, bind_table_factor_query, check_ast_expr_budget,
    check_expr_size, check_token_budget, default_expr_name, definition_tokens, derived_relation,
    dml_table_factor, expand_definition, expr_contains_aggregate, expr_contains_window,
    has_limit_all, is_plain_select, is_unquoted_kw, parse_pg_ident, parse_single_statement,
    set_expr_untyped_nulls,
};
use super::temp_store::SessionCatalog;
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::stop;
use crate::ingest::RelationId;
use crate::page::meta::{
    OrdinaryViewEntry, RequestedStorage, TriggerEvent, ViewCatalogEntry, ViewCheckOption,
    ViewOptions, ViewRefreshMode, ViewTableBinding, ViewTrigger,
};
use crate::rights::RightsStatement;
use crate::sql::expr::{BoundExpr, eval_expr};
use crate::sql::types::{
    ColumnMeta, coerce_value, name_without_schema, normalize_ident, normalize_object_name,
    sql_data_type_to_fdb, value_data_type,
};
use crate::sql::views::view_columns;
use crate::types::{
    ColumnDef, DataType, IndexId, RESERVED_COLUMN_NAMES, StatementKind, TableId, TableSchema,
    Value, ViewId,
};

mod catalog;
pub(crate) use catalog::*;
mod hir;
pub use hir::*;
mod parse;
pub use parse::*;
mod predicate;
pub(crate) use predicate::*;
mod ddl;
use ddl::*;
mod dml;
use dml::*;
mod merge;
use merge::*;
mod ordinary;
use ordinary::*;
pub(crate) use ordinary::{
    expand_view, reject_ordinary_sources, validate_ordinary_view, validate_ordinary_view_metadata,
    validate_trigger,
};
mod trigger;
use trigger::*;
mod view_dml;
use view_dml::*;
pub(crate) use view_dml::{ViewChain, ViewIdentity, resolve_view_chain};
mod user;
use user::*;
mod user_dml;
use user_dml::*;
mod kind;
pub(crate) use kind::AllowedKinds;
use kind::*;
mod rights;
pub(crate) use rights::parse_rights_statement;
use rights::*;

pub fn bind_statement(db: &Database, stmt: AstStmt) -> Result<BoundStatement> {
    bind_statement_with_ctas(
        &SessionCatalog::permanent(db),
        stmt,
        None,
        &CteExtensions::default(),
        None,
    )
}

fn bind_statement_with_ctas(
    db: &SessionCatalog<'_>,
    stmt: AstStmt,
    ctas_aliases: Option<Vec<String>>,
    keys: &CteExtensions,
    definition: Option<&ViewDefinition>,
) -> Result<BoundStatement> {
    if db.caller.is_some() {
        check_user_statement(&stmt)?;
    }
    match stmt {
        AstStmt::Query(mut q) => match take_select_into(&mut q) {
            Some(into) => bind_select_into(db, into, &q, keys),
            None => Ok(BoundStatement::Query(bind_query(db, &q, keys)?)),
        },
        AstStmt::Merge(merge) => bind_merge(db, merge, keys),
        AstStmt::CreateTable(ct) => bind_create_table(db, ct, ctas_aliases, keys),
        AstStmt::CreateFunction(cf) => bind_create_function(db, cf),
        AstStmt::DropFunction(df) => bind_drop_function(db, df),
        AstStmt::ShowFunctions { filter } => {
            if filter.is_some() {
                return Err(Error::SqlPlan(
                    "SHOW FUNCTIONS filters are not supported".into(),
                ));
            }
            Ok(BoundStatement::ShowFunctions)
        }
        AstStmt::Truncate(tr) => bind_truncate(db, tr),
        AstStmt::CreateIndex(ci) => bind_create_index(db, ci),
        AstStmt::AlterTable(at) => bind_alter_table(db, at),
        AstStmt::Drop {
            object_type,
            cascade,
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
            // Dropping a table or index is checked while it runs, like a view.
            match object_type {
                ast::ObjectType::Table => Ok(BoundStatement::DropTable { name, if_exists }),
                ast::ObjectType::Index => Ok(BoundStatement::DropIndex { name, if_exists }),
                ast::ObjectType::View => {
                    if cascade {
                        return Err(Error::SqlPlan("DROP VIEW CASCADE is not supported".into()));
                    }
                    Ok(BoundStatement::DropView { name, if_exists })
                }
                ast::ObjectType::MaterializedView => {
                    Ok(BoundStatement::DropMaterializedView { name, if_exists })
                }
                other => Err(Error::SqlPlan(format!("DROP {other} is not supported"))),
            }
        }
        AstStmt::CreateView(cv) => {
            if !cv.materialized {
                return bind_create_view(db, cv, keys, definition);
            }
            if let Some(caller) = &db.caller {
                caller.check_create_view()?;
            }
            let name = normalize_object_name(&cv.name)?;
            let mut query = bind_query(db, &cv.query, keys)?;
            if query
                .bindings
                .as_ref()
                .is_some_and(|b| b.functions.values().any(|f| !f.0.immutable))
            {
                return Err(Error::ViewNotIncremental(
                    "non-immutable native functions are not allowed in materialized views".into(),
                ));
            }
            if cv.columns.len() > query.output_columns.len() {
                return Err(Error::SqlPlan(
                    "too many materialized view column aliases".into(),
                ));
            }
            for (col, alias) in query.output_columns.iter_mut().zip(cv.columns) {
                col.name = normalize_ident(&alias.name);
            }
            Ok(BoundStatement::CreateMaterializedView {
                name,
                sql_definition: String::new(),
                query,
                options: ViewRefreshMode::Sync.into(),
                if_not_exists: cv.if_not_exists,
            })
        }
        AstStmt::Insert(ins) => {
            let view = match &ins.table {
                ast::TableObject::TableName(name) => {
                    view_target(db, &normalize_object_name(name)?, TriggerEvent::Insert)
                }
                _ => None,
            };
            match view {
                Some(view) => view.bind_insert(db, ins, keys),
                None => bind_insert(db, ins, keys),
            }
        }
        AstStmt::Update(upd) => {
            match factor_view_target(db, &upd.table.relation, TriggerEvent::Update)? {
                Some(view) => view.bind_update(db, upd, keys),
                None => bind_update(db, upd, keys),
            }
        }
        AstStmt::Delete(del) => {
            let (ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from)) =
                &del.from;
            let view = match from.as_slice() {
                [target] => factor_view_target(db, &target.relation, TriggerEvent::Delete)?,
                _ => None,
            };
            match view {
                Some(view) => view.bind_delete(db, del, keys),
                None => bind_delete(db, del, keys),
            }
        }
        AstStmt::StartTransaction { .. } => Ok(BoundStatement::BeginTxn),
        AstStmt::Commit { .. } => Ok(BoundStatement::CommitTxn),
        AstStmt::Rollback { .. } => Ok(BoundStatement::RollbackTxn),
        AstStmt::ShowTables { .. } => Ok(BoundStatement::ShowTables),
        AstStmt::ShowVariable { variable } => {
            if variable.len() == 1 {
                let ident = &variable[0];
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("all") {
                    return Ok(BoundStatement::ShowSetting { key: None });
                }
                let name = normalize_ident(ident);
                let key = crate::sql::settings::SettingKey::from_name(&name)?;
                return Ok(BoundStatement::ShowSetting { key: Some(key) });
            }
            let rendered: Vec<String> = variable.iter().map(ToString::to_string).collect();
            Err(Error::SqlPlan(format!(
                "unsupported SHOW statement: SHOW {}",
                rendered.join(" ")
            )))
        }
        AstStmt::Set(set_stmt) => match set_stmt {
            ast::Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } => {
                if hivevar {
                    return Err(Error::SqlPlan("SET HIVEVAR is not supported".into()));
                }
                let local = match scope {
                    None | Some(ast::ContextModifier::Session) => false,
                    Some(ast::ContextModifier::Local) => true,
                    Some(ast::ContextModifier::Global) => {
                        return Err(Error::SqlPlan(
                            "SET GLOBAL is not supported; use SET [SESSION | LOCAL]".into(),
                        ));
                    }
                };
                if variable.0.len() != 1 {
                    return Err(Error::SqlPlan(format!(
                        "unrecognized configuration parameter '{variable}'"
                    )));
                }
                let name = normalize_object_name(&variable)?;
                let key = crate::sql::settings::SettingKey::from_name(&name)?;
                if values.len() != 1 {
                    return Err(Error::SqlPlan(format!(
                        "SET '{name}' expects exactly one value"
                    )));
                }
                let value = match &values[0] {
                    AstExpr::Identifier(ident)
                        if ident.quote_style.is_none()
                            && ident.value.eq_ignore_ascii_case("default") =>
                    {
                        BoundSetValue::Default
                    }
                    // Keyword-valued settings accept bare words: `SET multiway_join = off`.
                    AstExpr::Identifier(ident)
                        if ident.quote_style.is_none()
                            && key == crate::sql::settings::SettingKey::MultiwayJoin =>
                    {
                        let val = Value::VarChar(ident.value.to_ascii_lowercase());
                        crate::sql::settings::validate_setting_value(&db.config().exec, key, &val)?;
                        BoundSetValue::Expr(BoundExpr::Literal(val))
                    }
                    expr => {
                        let bound = bind_expr_no_scope(expr)?;
                        if !bound.has_params() {
                            let val = eval_expr(&bound, &[], &[])?;
                            crate::sql::settings::validate_setting_value(
                                &db.config().exec,
                                key,
                                &val,
                            )?;
                        }
                        BoundSetValue::Expr(bound)
                    }
                };
                Ok(BoundStatement::SetSetting { key, local, value })
            }
            other => Err(Error::SqlPlan(format!(
                "unsupported SET statement: {other}"
            ))),
        },
        AstStmt::Reset(reset_stmt) => match reset_stmt.reset {
            ast::Reset::ALL => Ok(BoundStatement::ResetSetting { key: None }),
            ast::Reset::ConfigurationParameter(obj) => {
                if obj.0.len() != 1 {
                    return Err(Error::SqlPlan(format!(
                        "unrecognized configuration parameter '{obj}'"
                    )));
                }
                let name = normalize_object_name(&obj)?;
                let key = crate::sql::settings::SettingKey::from_name(&name)?;
                Ok(BoundStatement::ResetSetting { key: Some(key) })
            }
            ast::Reset::SessionAuthorization => Err(Error::SqlPlan(
                "RESET SESSION AUTHORIZATION is not supported".into(),
            )),
        },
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
        AstStmt::Explain {
            describe_alias: _,
            analyze,
            verbose,
            query_plan,
            estimate,
            statement,
            format,
            options,
        } => {
            // `EXPLAIN (ANALYZE [TRUE | FALSE]) ...` is the parenthesized form of `ANALYZE`.
            let mut analyze = analyze;
            for opt in options.iter().flatten() {
                if !opt.name.value.eq_ignore_ascii_case("analyze") {
                    return Err(Error::SqlPlan(format!(
                        "EXPLAIN option {} is not supported",
                        opt.name.value.to_uppercase()
                    )));
                }
                analyze = match &opt.arg {
                    None => true,
                    Some(ast::Expr::Value(v)) => match &v.value {
                        ast::Value::Boolean(b) => *b,
                        _ => {
                            return Err(Error::SqlPlan(
                                "EXPLAIN option ANALYZE takes TRUE or FALSE".into(),
                            ));
                        }
                    },
                    Some(_) => {
                        return Err(Error::SqlPlan(
                            "EXPLAIN option ANALYZE takes TRUE or FALSE".into(),
                        ));
                    }
                };
            }
            if verbose {
                return Err(Error::SqlPlan("EXPLAIN VERBOSE is not supported".into()));
            }
            if query_plan {
                return Err(Error::SqlPlan("EXPLAIN QUERY PLAN is not supported".into()));
            }
            if estimate {
                return Err(Error::SqlPlan("EXPLAIN ESTIMATE is not supported".into()));
            }
            if let Some(fmt) = format {
                return Err(Error::SqlPlan(format!(
                    "EXPLAIN FORMAT {fmt} is not supported"
                )));
            }
            let inner = bind_statement_with_ctas(db, *statement, ctas_aliases, keys, definition)?;
            if matches!(inner, BoundStatement::Explain { .. }) {
                return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
            }
            Ok(BoundStatement::Explain {
                mode: if analyze {
                    ExplainMode::Analyze
                } else {
                    ExplainMode::Physical
                },
                statement: Box::new(inner),
            })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL statement: {other}"
        ))),
    }
}
