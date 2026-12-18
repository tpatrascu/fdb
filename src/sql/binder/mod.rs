//! SQL parser wrapper and semantic binder (`sqlparser::ast::Statement` -> typed `BoundStatement` / HIR).

use std::collections::HashMap;

use sqlparser::ast::{self, Expr as AstExpr, Statement as AstStmt, Value as AstValue};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::db::Database;
use crate::error::{Error, Result};
use crate::page::meta::{ViewCatalogEntry, ViewRefreshMode, ViewTableBinding};
use crate::sql::expr::{BinaryOp, BoundExpr, ScalarFunc, UnaryOp, eval_expr, fold_balanced_bound};
use crate::sql::types::{
    ColumnMeta, coerce_value, infer_binary_type, infer_unary_type, normalize_ident,
    normalize_object_name, promote_numeric_type, sql_data_type_to_fdb, unify_branch_types,
    value_data_type,
};
use crate::sql::views::view_columns;
use crate::types::{ColumnDef, DataType, IndexDef, IndexId, TableId, TableSchema, Value, ViewId};

pub fn bind_statement(db: &Database, stmt: AstStmt) -> Result<BoundStatement> {
    match stmt {
        AstStmt::Query(q) => Ok(BoundStatement::Query(bind_query(db, &q)?)),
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
            let mut query = bind_query(db, &cv.query).map_err(view_bind_error)?;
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
                refresh_mode: ViewRefreshMode::Sync,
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
            if analyze {
                return Err(Error::SqlPlan("EXPLAIN ANALYZE is not supported".into()));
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
            if options.as_ref().is_some_and(|opts| !opts.is_empty()) {
                return Err(Error::SqlPlan(
                    "EXPLAIN (...) options are not supported".into(),
                ));
            }
            let inner = bind_statement(db, *statement)?;
            if matches!(inner, BoundStatement::Explain { .. }) {
                return Err(Error::SqlPlan("nested EXPLAIN is not supported".into()));
            }
            Ok(BoundStatement::Explain {
                mode: ExplainMode::Physical,
                statement: Box::new(inner),
            })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL statement: {other}"
        ))),
    }
}

mod catalog;
pub(crate) use catalog::*;
mod hir;
pub use hir::*;
mod preprocess;
pub use preprocess::*;
mod ddl;
use ddl::*;
mod scope;
use scope::*;
mod dml;
use dml::*;
mod query;
use query::*;
mod aggregate;
use aggregate::*;
mod window;
pub(crate) use window::*;
mod budget;
use budget::*;
mod expr;
use expr::*;
