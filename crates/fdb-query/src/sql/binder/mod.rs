//! Semantic binder: `sqlparser::ast::Query` -> [`BoundQuery`], the typed HIR.
//!
//! All other statements are bound in `sql/statement/` of `fdb`, which uses this module for the
//! queries and expressions in them. `fdb::sql::binder` has the names of both.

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
    ColumnMeta, ExprType, coerce_value, infer_binary_type, infer_unary_type, is_bitwise_integer,
    normalize_ident, normalize_object_name, promote_numeric_type, sql_data_type_to_fdb,
    unify_branch_types, unify_expr_types, value_data_type,
};
use crate::types::{
    DataType, IndexDef, TableId, TableSchema, UserId, Value, ViewId, ViewTableBinding,
};

pub use crate::types::StatementKind;

mod catalog;
#[doc(hidden)]
pub use catalog::*;
mod ordinary;
#[doc(hidden)]
pub use ordinary::*;
mod hir;
pub use hir::*;
mod preprocess;
#[doc(hidden)]
pub use preprocess::*;
mod scope;
#[doc(hidden)]
pub use scope::*;
mod query;
#[doc(hidden)]
pub use query::*;
mod aggregate;
use aggregate::*;
mod window;
use window::*;
mod budget;
#[doc(hidden)]
pub use budget::*;
mod expr;
#[doc(hidden)]
pub use expr::*;
mod row;
use row::*;
