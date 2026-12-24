//! Semantic binder: `sqlparser::ast::Query` -> [`BoundQuery`], the typed HIR.
//!
//! All other statements are bound in `sql/statement/`, which uses this module for the queries and
//! expressions in them. Nothing here may use `sql/statement/` or the storage, apart from the
//! exceptions in `tests/layer_tests.rs`. The names of both are public here.

use std::collections::HashMap;

use sqlparser::ast::{self, Expr as AstExpr, Statement as AstStmt, Value as AstValue};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::error::{Error, Result};
use crate::exec::stop;
use crate::sql::expr::{BinaryOp, BoundExpr, ScalarFunc, UnaryOp, eval_expr, fold_balanced_bound};
use crate::sql::types::{
    ColumnMeta, ExprType, coerce_value, infer_binary_type, infer_unary_type, normalize_ident,
    normalize_object_name, promote_numeric_type, sql_data_type_to_fdb, unify_branch_types,
    unify_expr_types, value_data_type,
};
use crate::types::{
    DataType, IndexDef, TableId, TableSchema, UserId, Value, ViewId, ViewTableBinding,
};

pub use super::statement::*;
pub use crate::types::StatementKind;

mod catalog;
pub(crate) use catalog::*;
mod ordinary;
pub(crate) use ordinary::*;
mod hir;
pub use hir::*;
mod preprocess;
pub(crate) use preprocess::*;
mod scope;
pub(crate) use scope::*;
mod query;
pub(crate) use query::*;
mod aggregate;
use aggregate::*;
mod window;
use window::*;
mod budget;
pub(crate) use budget::*;
mod expr;
pub(crate) use expr::*;
mod row;
use row::*;
