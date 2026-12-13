//! SQL parser wrapper and semantic binder (`sqlparser::ast::Statement` -> typed `BoundStatement` / HIR).

use std::collections::HashMap;

use sqlparser::ast::{self, Expr as AstExpr, Statement as AstStmt, Value as AstValue};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::db::Database;
use crate::error::{Error, Result};
use crate::page::meta::ViewRefreshMode;
use crate::sql::expr::{BinaryOp, BoundExpr, ScalarFunc, UnaryOp, eval_expr, fold_balanced_bound};
use crate::sql::types::{
    ColumnMeta, coerce_value, normalize_ident, normalize_object_name, promote_numeric_type,
    sql_data_type_to_fdb, value_data_type,
};
use crate::sql::views::view_columns;
use crate::types::{ColumnDef, DataType, IndexDef, IndexId, TableId, TableSchema, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplainMode {
    Physical,
    Logical,
    Dbsp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CteId(pub u32);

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
        sql_definition: String,
        query: BoundQuery,
        refresh_mode: ViewRefreshMode,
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
    Explain {
        mode: ExplainMode,
        statement: Box<BoundStatement>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSource {
    Table(TableId),
    View { registration_id: u64 },
    Cte(CteId),
    Derived(Box<BoundQuery>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundRelation {
    pub source: BoundSource,
    pub name: String,
    pub alias: String,
    /// Column offset in the combined `FROM` row.
    pub offset: usize,
    /// Total slot width in the combined `FROM` row (for base tables: `user_cols + 1` for `_row_id`).
    pub width: usize,
    pub user_col_count: usize,
    pub columns: Vec<ScopeColumn>,
    pub schema_version: Option<u32>,
    pub indexes: Vec<IndexDef>,
}

impl BoundRelation {
    /// Returns `true` if `qualifier` matches this relation's visible SQL qualifier.
    ///
    /// In SQL, an explicit table alias hides the underlying base table/CTE/view name,
    /// while an un-aliased table/CTE/view uses its own name as `alias`. Un-aliased
    /// derived tables have an empty `alias` and cannot be referenced by a qualifier.
    pub(crate) fn matches_qualifier(&self, qualifier: &str) -> bool {
        !self.alias.is_empty() && self.alias == qualifier
    }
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
    Semi,
    Anti,
    Cross,
    Single,
    Mark { is_in: bool },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundJoin {
    pub kind: JoinKind,
    pub right: BoundRelation,
    pub on: Option<HirExpr>,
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
pub struct HirAggregate {
    pub kind: AggKind,
    pub arg: Option<HirExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFuncKind {
    RowNumber,
    Rank,
    DenseRank,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFrameUnits {
    Rows,
    Range,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFrameBoundSpec {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    UnboundedFollowing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WindowFrameSpec {
    pub units: WindowFrameUnits,
    pub start: WindowFrameBoundSpec,
    pub end: WindowFrameBoundSpec,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HirOrderBy {
    pub expr: HirExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundOrderBy {
    pub expr: BoundExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HirWindowExpr {
    pub func: WindowFuncKind,
    pub args: Vec<HirExpr>,
    pub partition_by: Vec<HirExpr>,
    pub order_by: Vec<HirOrderBy>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
    pub nullable: bool,
}

/// High-level IR expression bound against lexical query scopes (supports correlated outer refs,
/// scalar/EXISTS/IN subqueries, and window functions before lowering to `PlanGraph`).
#[derive(Debug, Clone, PartialEq)]
pub enum HirExpr {
    ColumnRef {
        /// `0` = current query scope; `>= 1` = enclosing outer query scope depth.
        depth: usize,
        index: usize,
        name: String,
        data_type: DataType,
    },
    Param {
        index: usize,
    },
    Literal(Value),
    Unary {
        op: UnaryOp,
        expr: Box<HirExpr>,
    },
    Binary {
        left: Box<HirExpr>,
        op: BinaryOp,
        right: Box<HirExpr>,
    },
    IsNull(Box<HirExpr>),
    IsNotNull(Box<HirExpr>),
    Between {
        expr: Box<HirExpr>,
        low: Box<HirExpr>,
        high: Box<HirExpr>,
        negated: bool,
    },
    InList {
        expr: Box<HirExpr>,
        list: Vec<HirExpr>,
        negated: bool,
    },
    Like {
        expr: Box<HirExpr>,
        pattern: Box<HirExpr>,
        negated: bool,
        case_insensitive: bool,
    },
    Case {
        operand: Option<Box<HirExpr>>,
        when_then: Vec<(HirExpr, HirExpr)>,
        else_expr: Option<Box<HirExpr>>,
    },
    Cast {
        expr: Box<HirExpr>,
        target: DataType,
    },
    ScalarFunc {
        func: ScalarFunc,
        args: Vec<HirExpr>,
    },
    ScalarSubquery(Box<BoundQuery>),
    Exists {
        subquery: Box<BoundQuery>,
        negated: bool,
    },
    InSubquery {
        expr: Box<HirExpr>,
        subquery: Box<BoundQuery>,
        negated: bool,
    },
    Window(Box<HirWindowExpr>),
}

/// Iteratively collect all contiguous operands of a `BinaryOp::And` or `BinaryOp::Or` tree
/// in exact left-to-right order.
pub(crate) fn collect_hir_chain<'a>(
    left: &'a HirExpr,
    right: &'a HirExpr,
    target: BinaryOp,
) -> Vec<&'a HirExpr> {
    let mut out = Vec::new();
    let mut stack = vec![right, left];
    while let Some(cur) = stack.pop() {
        if let HirExpr::Binary { left, op, right } = cur
            && *op == target
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(cur);
        }
    }
    out
}

/// Fold a non-empty list of `HirExpr`s into a balanced binary tree of `op` nodes
/// (height `ceil(log2(N))`), preserving exact left-to-right leaf order with zero recursion.
pub(crate) fn fold_balanced_hir(mut items: Vec<HirExpr>, op: BinaryOp) -> HirExpr {
    debug_assert!(!items.is_empty());
    while items.len() > 1 {
        let mut next = Vec::with_capacity(items.len().div_ceil(2));
        let mut iter = items.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(HirExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                });
            } else {
                next.push(left);
            }
        }
        items = next;
    }
    items.pop().unwrap()
}

impl HirExpr {
    pub fn inferred_type(&self) -> Option<DataType> {
        match self {
            HirExpr::ColumnRef { data_type, .. } => Some(*data_type),
            HirExpr::Param { .. } => None,
            HirExpr::Literal(v) => value_data_type(v),
            HirExpr::Unary {
                op: UnaryOp::Not, ..
            } => Some(DataType::Bool),
            HirExpr::Unary { expr, .. } => expr.inferred_type(),
            HirExpr::Binary { op, left, right } => match op {
                BinaryOp::Eq
                | BinaryOp::Ne
                | BinaryOp::Lt
                | BinaryOp::Le
                | BinaryOp::Gt
                | BinaryOp::Ge
                | BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom
                | BinaryOp::And
                | BinaryOp::Or => Some(DataType::Bool),
                BinaryOp::Concat => Some(DataType::VarChar),
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    match (left.inferred_type(), right.inferred_type()) {
                        (Some(a), Some(b)) => promote_numeric_type(a, b),
                        (Some(t), None) | (None, Some(t)) => Some(t),
                        (None, None) => None,
                    }
                }
            },
            HirExpr::IsNull(_)
            | HirExpr::IsNotNull(_)
            | HirExpr::Between { .. }
            | HirExpr::InList { .. }
            | HirExpr::Like { .. }
            | HirExpr::Exists { .. }
            | HirExpr::InSubquery { .. } => Some(DataType::Bool),
            HirExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                for (_, then_e) in when_then {
                    if let Some(t) = then_e.inferred_type() {
                        return Some(t);
                    }
                }
                else_expr.as_deref().and_then(HirExpr::inferred_type)
            }
            HirExpr::Cast { target, .. } => Some(*target),
            HirExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Lower
                | ScalarFunc::Upper
                | ScalarFunc::Substring
                | ScalarFunc::Trim
                | ScalarFunc::Concat => Some(DataType::VarChar),
                ScalarFunc::Length => Some(DataType::Int64),
                ScalarFunc::Coalesce => args.iter().find_map(HirExpr::inferred_type),
                ScalarFunc::NullIf | ScalarFunc::Abs => {
                    args.first().and_then(HirExpr::inferred_type)
                }
            },
            HirExpr::ScalarSubquery(q) => q.output_columns.first().map(|c| c.data_type),
            HirExpr::Window(w) => Some(w.output_type),
        }
    }

    pub fn has_local_col_refs(&self) -> bool {
        match self {
            HirExpr::ColumnRef { depth, .. } => *depth == 0,
            HirExpr::Param { .. } | HirExpr::Literal(_) => false,
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => expr.has_local_col_refs(),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_hir_chain(left, right, *op)
                .into_iter()
                .any(HirExpr::has_local_col_refs),
            HirExpr::Binary { left, right, .. } => {
                left.has_local_col_refs() || right.has_local_col_refs()
            }
            HirExpr::Between {
                expr, low, high, ..
            } => expr.has_local_col_refs() || low.has_local_col_refs() || high.has_local_col_refs(),
            HirExpr::InList { expr, list, .. } => {
                expr.has_local_col_refs() || list.iter().any(HirExpr::has_local_col_refs)
            }
            HirExpr::Like { expr, pattern, .. } => {
                expr.has_local_col_refs() || pattern.has_local_col_refs()
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand.as_deref().is_some_and(HirExpr::has_local_col_refs)
                    || when_then
                        .iter()
                        .any(|(w, t)| w.has_local_col_refs() || t.has_local_col_refs())
                    || else_expr
                        .as_deref()
                        .is_some_and(HirExpr::has_local_col_refs)
            }
            HirExpr::ScalarFunc { args, .. } => args.iter().any(HirExpr::has_local_col_refs),
            HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
                q.references_outer_depth(1)
            }
            HirExpr::InSubquery { expr, subquery, .. } => {
                expr.has_local_col_refs() || subquery.references_outer_depth(1)
            }
            HirExpr::Window(w) => {
                w.args.iter().any(HirExpr::has_local_col_refs)
                    || w.partition_by.iter().any(HirExpr::has_local_col_refs)
                    || w.order_by.iter().any(|o| o.expr.has_local_col_refs())
            }
        }
    }

    pub fn references_outer_depth(&self, target_depth: usize) -> bool {
        match self {
            HirExpr::ColumnRef { depth, .. } => *depth == target_depth,
            HirExpr::Param { .. } | HirExpr::Literal(_) => false,
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => expr.references_outer_depth(target_depth),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_hir_chain(left, right, *op)
                .into_iter()
                .any(|e| e.references_outer_depth(target_depth)),
            HirExpr::Binary { left, right, .. } => {
                left.references_outer_depth(target_depth)
                    || right.references_outer_depth(target_depth)
            }
            HirExpr::Between {
                expr, low, high, ..
            } => {
                expr.references_outer_depth(target_depth)
                    || low.references_outer_depth(target_depth)
                    || high.references_outer_depth(target_depth)
            }
            HirExpr::InList { expr, list, .. } => {
                expr.references_outer_depth(target_depth)
                    || list.iter().any(|e| e.references_outer_depth(target_depth))
            }
            HirExpr::Like { expr, pattern, .. } => {
                expr.references_outer_depth(target_depth)
                    || pattern.references_outer_depth(target_depth)
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand
                    .as_deref()
                    .is_some_and(|e| e.references_outer_depth(target_depth))
                    || when_then.iter().any(|(w, t)| {
                        w.references_outer_depth(target_depth)
                            || t.references_outer_depth(target_depth)
                    })
                    || else_expr
                        .as_deref()
                        .is_some_and(|e| e.references_outer_depth(target_depth))
            }
            HirExpr::ScalarFunc { args, .. } => {
                args.iter().any(|a| a.references_outer_depth(target_depth))
            }
            HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
                q.references_outer_depth(target_depth + 1)
            }
            HirExpr::InSubquery { expr, subquery, .. } => {
                expr.references_outer_depth(target_depth)
                    || subquery.references_outer_depth(target_depth + 1)
            }
            HirExpr::Window(w) => {
                w.args
                    .iter()
                    .any(|a| a.references_outer_depth(target_depth))
                    || w.partition_by
                        .iter()
                        .any(|p| p.references_outer_depth(target_depth))
                    || w.order_by
                        .iter()
                        .any(|o| o.expr.references_outer_depth(target_depth))
            }
        }
    }

    /// Convert a pure scalar, depth-0 `HirExpr` (no subqueries or windows) to `BoundExpr`.
    pub fn to_bound_expr(&self) -> Result<BoundExpr> {
        Ok(match self {
            HirExpr::ColumnRef {
                depth: 0,
                index,
                name,
                data_type,
            } => BoundExpr::ColumnRef {
                index: *index,
                name: name.clone(),
                data_type: *data_type,
            },
            HirExpr::ColumnRef { depth, .. } => {
                return Err(Error::SqlPlan(format!(
                    "correlated outer column reference (depth {depth}) is not allowed in this context"
                )));
            }
            HirExpr::Param { index } => BoundExpr::Param { index: *index },
            HirExpr::Literal(v) => BoundExpr::Literal(v.clone()),
            HirExpr::Unary { op, expr } => BoundExpr::Unary {
                op: *op,
                expr: Box::new(expr.to_bound_expr()?),
            },
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_hir_chain(left, right, *op);
                let mut bound = Vec::with_capacity(chain.len());
                for item in chain {
                    bound.push(item.to_bound_expr()?);
                }
                fold_balanced_bound(bound, *op)
            }
            HirExpr::Binary { left, op, right } => BoundExpr::Binary {
                left: Box::new(left.to_bound_expr()?),
                op: *op,
                right: Box::new(right.to_bound_expr()?),
            },
            HirExpr::IsNull(e) => BoundExpr::IsNull(Box::new(e.to_bound_expr()?)),
            HirExpr::IsNotNull(e) => BoundExpr::IsNotNull(Box::new(e.to_bound_expr()?)),
            HirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => BoundExpr::Between {
                expr: Box::new(expr.to_bound_expr()?),
                low: Box::new(low.to_bound_expr()?),
                high: Box::new(high.to_bound_expr()?),
                negated: *negated,
            },
            HirExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    out.push(item.to_bound_expr()?);
                }
                BoundExpr::InList {
                    expr: Box::new(expr.to_bound_expr()?),
                    list: out,
                    negated: *negated,
                }
            }
            HirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => BoundExpr::Like {
                expr: Box::new(expr.to_bound_expr()?),
                pattern: Box::new(pattern.to_bound_expr()?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand = operand
                    .as_ref()
                    .map(|o| o.to_bound_expr().map(Box::new))
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((w.to_bound_expr()?, t.to_bound_expr()?));
                }
                let else_expr = else_expr
                    .as_ref()
                    .map(|e| e.to_bound_expr().map(Box::new))
                    .transpose()?;
                BoundExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            HirExpr::Cast { expr, target } => BoundExpr::Cast {
                expr: Box::new(expr.to_bound_expr()?),
                target: *target,
            },
            HirExpr::ScalarFunc { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(a.to_bound_expr()?);
                }
                BoundExpr::ScalarFunc {
                    func: *func,
                    args: out,
                }
            }
            HirExpr::ScalarSubquery(_) | HirExpr::Exists { .. } | HirExpr::InSubquery { .. } => {
                return Err(Error::SqlPlan(
                    "subqueries are not allowed in this expression context".into(),
                ));
            }
            HirExpr::Window(_) => {
                return Err(Error::SqlPlan(
                    "window functions are not allowed in this expression context".into(),
                ));
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundCte {
    pub id: CteId,
    pub name: String,
    pub query: BoundQuery,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundSelect {
    pub from: Option<BoundFrom>,
    pub filter: Option<HirExpr>,
    pub distinct: bool,
    pub group_by: Vec<HirExpr>,
    pub aggregates: Vec<HirAggregate>,
    pub has_aggregates: bool,
    pub having: Option<HirExpr>,
    /// Output projection expressions (`0..output_columns.len()`) followed by any hidden
    /// `ORDER BY` expressions. When `has_aggregates || !group_by.is_empty()`, depth-0 column
    /// references index `[group_by..., aggregates...]`; otherwise they index the `FROM` scope.
    pub select_exprs: Vec<HirExpr>,
    pub output_columns: Vec<ColumnMeta>,
}

impl BoundSelect {
    pub fn is_grouped(&self) -> bool {
        self.has_aggregates || !self.group_by.is_empty()
    }

    pub fn references_outer_depth(&self, depth: usize) -> bool {
        if let Some(ref from) = self.from {
            for rel in from.relations() {
                if let BoundSource::Derived(sub) = &rel.source
                    && sub.references_outer_depth(depth)
                {
                    return true;
                }
            }
            for j in &from.joins {
                if j.on
                    .as_ref()
                    .is_some_and(|e| e.references_outer_depth(depth))
                {
                    return true;
                }
            }
        }
        self.filter
            .as_ref()
            .is_some_and(|e| e.references_outer_depth(depth))
            || self
                .group_by
                .iter()
                .any(|e| e.references_outer_depth(depth))
            || self.aggregates.iter().any(|a| {
                a.arg
                    .as_ref()
                    .is_some_and(|e| e.references_outer_depth(depth))
            })
            || self
                .having
                .as_ref()
                .is_some_and(|e| e.references_outer_depth(depth))
            || self
                .select_exprs
                .iter()
                .any(|e| e.references_outer_depth(depth))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSetExpr {
    Select(Box<BoundSelect>),
    SetOperation {
        op: SetOpKind,
        all: bool,
        left: Box<BoundSetExpr>,
        right: Box<BoundSetExpr>,
        output_columns: Vec<ColumnMeta>,
    },
    Values {
        rows: Vec<Vec<HirExpr>>,
        output_columns: Vec<ColumnMeta>,
    },
    Query(Box<BoundQuery>),
}

impl BoundSetExpr {
    pub fn output_columns(&self) -> &[ColumnMeta] {
        match self {
            BoundSetExpr::Select(s) => &s.output_columns,
            BoundSetExpr::SetOperation { output_columns, .. }
            | BoundSetExpr::Values { output_columns, .. } => output_columns,
            BoundSetExpr::Query(q) => &q.output_columns,
        }
    }

    pub fn references_outer_depth(&self, depth: usize) -> bool {
        match self {
            BoundSetExpr::Select(s) => s.references_outer_depth(depth),
            BoundSetExpr::SetOperation { left, right, .. } => {
                left.references_outer_depth(depth) || right.references_outer_depth(depth)
            }
            BoundSetExpr::Values { rows, .. } => rows
                .iter()
                .any(|r| r.iter().any(|e| e.references_outer_depth(depth))),
            BoundSetExpr::Query(q) => q.references_outer_depth(depth),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundQuery {
    pub ctes: Vec<BoundCte>,
    pub body: BoundSetExpr,
    /// Always bound against the body's projected slots (`0..select_exprs.len()` for `Select`,
    /// or `0..output_columns.len()` for set operations / values / nested query).
    pub order_by: Vec<HirOrderBy>,
    pub limit: Option<BoundExpr>,
    pub offset: Option<BoundExpr>,
    pub output_columns: Vec<ColumnMeta>,
}

impl BoundQuery {
    pub fn references_outer_depth(&self, depth: usize) -> bool {
        self.ctes
            .iter()
            .any(|c| c.query.references_outer_depth(depth))
            || self.body.references_outer_depth(depth)
            || self
                .order_by
                .iter()
                .any(|o| o.expr.references_outer_depth(depth))
    }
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
        /// `(target_user_col_idx, rhs_expr)` bound against `[target_cols..., _row_id, excluded_cols...]`.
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

    if significant.len() >= 2
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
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

    if significant.len() >= 4
        && matches!(significant[0], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("explain"))
        && matches!(significant[1], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("create"))
        && matches!(significant[2], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("materialized"))
        && matches!(significant[3], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("view"))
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
    db: &Database,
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

fn is_unquoted_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

type PreprocessedCreateMvTokens = (
    Vec<sqlparser::tokenizer::TokenWithSpan>,
    Option<(ViewRefreshMode, String)>,
);

/// Preprocess `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>`
/// to extract the optional `REFRESH` mode and raw SQL query slice after `AS`.
fn preprocess_create_mv_tokens(
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
) -> Result<PreprocessedCreateMvTokens> {
    let sig_indices: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(idx, twl)| {
            (!matches!(twl.token, Token::Whitespace(_) | Token::SemiColon)).then_some(idx)
        })
        .collect();
    if sig_indices.len() < 4
        || !is_unquoted_kw(&tokens[sig_indices[0]].token, "create")
        || !is_unquoted_kw(&tokens[sig_indices[1]].token, "materialized")
        || !is_unquoted_kw(&tokens[sig_indices[2]].token, "view")
    {
        return Ok((tokens, None));
    }

    let mut k = 3usize;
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

    let mut refresh_mode = ViewRefreshMode::Sync;
    let mut remove_range: Option<(usize, usize)> = None;
    if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "refresh") {
        if k + 1 >= sig_indices.len() {
            return Err(Error::SqlParse(
                "expected SYNC or ASYNC after REFRESH in CREATE MATERIALIZED VIEW".into(),
            ));
        }
        let mode_tok = &tokens[sig_indices[k + 1]].token;
        refresh_mode = if is_unquoted_kw(mode_tok, "sync") {
            ViewRefreshMode::Sync
        } else if is_unquoted_kw(mode_tok, "async") {
            ViewRefreshMode::Async
        } else {
            return Err(Error::SqlParse(format!(
                "invalid REFRESH mode '{mode_tok}' in CREATE MATERIALIZED VIEW; expected SYNC or ASYNC"
            )));
        };
        remove_range = Some((sig_indices[k], sig_indices[k + 1]));
        k += 2;
    }

    let sql_definition =
        if k < sig_indices.len() && is_unquoted_kw(&tokens[sig_indices[k]].token, "as") {
            let as_end = location_to_byte_offset(sql, tokens[sig_indices[k]].span.end);
            sql[as_end..]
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

    Ok((clean_tokens, Some((refresh_mode, sql_definition))))
}

fn parse_and_bind_tokens(
    db: &Database,
    sql: &str,
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
    empty_msg: &str,
    multi_msg: &str,
) -> Result<BoundStatement> {
    let dialect = PostgreSqlDialect {};
    let (clean_tokens, mv_meta) = preprocess_create_mv_tokens(sql, tokens)?;
    let mut stmts = Parser::new(&dialect)
        .with_tokens_with_locations(clean_tokens)
        .parse_statements()
        .map_err(|e| Error::SqlParse(e.to_string()))?;
    if stmts.is_empty() {
        return Err(Error::SqlParse(empty_msg.into()));
    }
    if stmts.len() > 1 {
        return Err(Error::SqlParse(multi_msg.into()));
    }
    let mut bound = bind_statement(db, stmts.remove(0))?;
    if let (
        BoundStatement::CreateMaterializedView {
            refresh_mode,
            sql_definition,
            ..
        },
        Some((mode, def)),
    ) = (&mut bound, mv_meta)
    {
        *refresh_mode = mode;
        *sql_definition = def;
    }
    Ok(bound)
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

struct InlineColumnConstraint {
    name: Option<String>,
    unique: bool,
    is_primary: bool,
}

/// Identifiers fdb refuses to accept as *user-supplied* column names (R24).
///
/// `_row_id` is also a readable virtual column on base-table scans. `_weight` is **not** a
/// column at all: the Phase 4A cutover removed the virtual weight column and Z-set weights now
/// travel out of band in the CDC weights array. It stays reserved here so a `CREATE TABLE` /
/// `ALTER TABLE ADD COLUMN` cannot mint an ordinary user column whose name a CDC consumer
/// keying on `_weight` would mistake for the Z-set weight. Reserving the *name* deliberately
/// does not resurrect it as something readable -- `SELECT _weight` remains an unknown column.
///
/// This list is only consulted where a *new* name is being introduced. The sites that resolve
/// an identifier against an existing schema (`CREATE INDEX`, `INSERT` target list, `UPDATE` /
/// `ON CONFLICT DO UPDATE` assignment targets) keep testing `_row_id` alone: that one really is
/// a system column there, whereas `_weight` names nothing, so those sites correctly fall
/// through to their "unknown column" error rather than claiming `_weight` is a system column.
const RESERVED_COLUMN_NAMES: [&str; 2] = ["_row_id", "_weight"];

fn bind_column_def(c: ast::ColumnDef) -> Result<(ColumnDef, Vec<InlineColumnConstraint>)> {
    let name = normalize_ident(&c.name);
    if RESERVED_COLUMN_NAMES.contains(&name.as_str()) {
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
        if cname == "_row_id" {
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

#[derive(Debug, Clone)]
struct CteEntry {
    id: CteId,
    columns: Vec<ColumnMeta>,
}

struct BinderCtx<'db> {
    db: &'db Database,
    cte_scopes: Vec<HashMap<String, CteEntry>>,
    next_cte_id: u32,
}

impl<'db> BinderCtx<'db> {
    fn new(db: &'db Database) -> Self {
        Self {
            db,
            cte_scopes: Vec::new(),
            next_cte_id: 0,
        }
    }

    fn alloc_cte_id(&mut self) -> CteId {
        let id = CteId(self.next_cte_id);
        self.next_cte_id += 1;
        id
    }

    fn lookup_cte(&self, name: &str) -> Option<&CteEntry> {
        for scope in self.cte_scopes.iter().rev() {
            if let Some(entry) = scope.get(name) {
                return Some(entry);
            }
        }
        None
    }
}

fn apply_column_aliases(
    columns: &mut [ScopeColumn],
    user_col_count: usize,
    alias: Option<&ast::TableAlias>,
    context: &str,
) -> Result<()> {
    let Some(alias) = alias else {
        return Ok(());
    };
    if alias.columns.is_empty() {
        return Ok(());
    }
    if alias.columns.len() > user_col_count {
        return Err(Error::SqlPlan(format!(
            "{context} specifies {} column aliases, but relation has only {user_col_count} columns",
            alias.columns.len()
        )));
    }
    for (col, alias_col) in columns.iter_mut().zip(alias.columns.iter()) {
        col.name = normalize_ident(&alias_col.name);
    }
    Ok(())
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
        let mut columns = Vec::with_capacity(user_col_count + 1);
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
        let cols = view_columns(&view);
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

#[allow(clippy::too_many_arguments)]
fn reject_unsupported_table_modifiers(
    args: Option<&ast::TableFunctionArgs>,
    with_hints: &[AstExpr],
    version: Option<&ast::TableVersion>,
    with_ordinality: bool,
    partitions: &[ast::Ident],
    json_path: Option<&ast::JsonPath>,
    sample: Option<&ast::TableSampleKind>,
    index_directives: &[ast::TableIndexDirective],
    inheritance: Option<&ast::TableInheritance>,
) -> Result<()> {
    if args.is_some() {
        return Err(Error::SqlPlan(
            "table-valued function arguments in FROM are not supported".into(),
        ));
    }
    if !with_hints.is_empty() {
        return Err(Error::SqlPlan("table WITH hints are not supported".into()));
    }
    if version.is_some() {
        return Err(Error::SqlPlan(
            "table time-travel / version clauses are not supported".into(),
        ));
    }
    if with_ordinality {
        return Err(Error::SqlPlan("WITH ORDINALITY is not supported".into()));
    }
    if !partitions.is_empty() {
        return Err(Error::SqlPlan(
            "table PARTITION selection is not supported".into(),
        ));
    }
    if json_path.is_some() {
        return Err(Error::SqlPlan(
            "table JSON path expressions are not supported".into(),
        ));
    }
    if sample.is_some() {
        return Err(Error::SqlPlan("TABLESAMPLE is not supported".into()));
    }
    if !index_directives.is_empty() {
        return Err(Error::SqlPlan(
            "table index hints / directives are not supported".into(),
        ));
    }
    if inheritance.is_some() {
        return Err(Error::SqlPlan(
            "table inheritance modifiers (ONLY / *) are not supported".into(),
        ));
    }
    Ok(())
}

fn bind_table_factor_dml(
    db: &Database,
    factor: ast::TableFactor,
    offset: usize,
) -> Result<BoundRelation> {
    match factor {
        ast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            reject_unsupported_table_modifiers(
                args.as_ref(),
                &with_hints,
                version.as_ref(),
                with_ordinality,
                &partitions,
                json_path.as_ref(),
                sample.as_ref(),
                &index_directives,
                inheritance.as_ref(),
            )?;
            let tname = normalize_object_name(&name)?;
            bind_relation(db, &tname, alias.as_ref().map(|a| &a.name), offset)
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported target table factor: {other}"
        ))),
    }
}

fn bind_table_factor_query(
    ctx: &mut BinderCtx<'_>,
    factor: ast::TableFactor,
    offset: usize,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundRelation> {
    match factor {
        ast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            reject_unsupported_table_modifiers(
                args.as_ref(),
                &with_hints,
                version.as_ref(),
                with_ordinality,
                &partitions,
                json_path.as_ref(),
                sample.as_ref(),
                &index_directives,
                inheritance.as_ref(),
            )?;
            let tname = normalize_object_name(&name)?;
            if let Some(cte) = ctx.lookup_cte(&tname).cloned() {
                let rel_alias = alias
                    .as_ref()
                    .map(|a| normalize_ident(&a.name))
                    .unwrap_or_else(|| tname.clone());
                let user_col_count = cte.columns.len();
                let mut columns: Vec<ScopeColumn> = cte
                    .columns
                    .into_iter()
                    .map(|c| ScopeColumn {
                        name: c.name,
                        data_type: c.data_type,
                        nullable: c.nullable,
                        is_system: false,
                    })
                    .collect();
                apply_column_aliases(&mut columns, user_col_count, alias.as_ref(), &rel_alias)?;
                let width = columns.len();
                return Ok(BoundRelation {
                    source: BoundSource::Cte(cte.id),
                    name: tname,
                    alias: rel_alias,
                    offset,
                    width,
                    user_col_count,
                    columns,
                    schema_version: None,
                    indexes: Vec::new(),
                });
            }
            let mut rel = bind_relation(ctx.db, &tname, alias.as_ref().map(|a| &a.name), offset)?;
            apply_column_aliases(
                &mut rel.columns,
                rel.user_col_count,
                alias.as_ref(),
                &rel.alias,
            )?;
            Ok(rel)
        }
        ast::TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => {
            if lateral {
                return Err(Error::SqlPlan(
                    "LATERAL derived tables are not yet supported".into(),
                ));
            }
            if sample.is_some() {
                return Err(Error::SqlPlan("TABLESAMPLE is not supported".into()));
            }
            let bound_sub = bind_query_ctx(ctx, *subquery, outer_scopes)?;
            let rel_alias = alias
                .as_ref()
                .map(|a| normalize_ident(&a.name))
                .unwrap_or_default();
            let user_col_count = bound_sub.output_columns.len();
            let mut columns: Vec<ScopeColumn> = bound_sub
                .output_columns
                .iter()
                .map(|c| ScopeColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                    is_system: false,
                })
                .collect();
            let col_alias_ctx = if rel_alias.is_empty() {
                "derived table"
            } else {
                &rel_alias
            };
            apply_column_aliases(&mut columns, user_col_count, alias.as_ref(), col_alias_ctx)?;
            let width = columns.len();
            Ok(BoundRelation {
                source: BoundSource::Derived(Box::new(bound_sub)),
                name: rel_alias.clone(),
                alias: rel_alias,
                offset,
                width,
                user_col_count,
                columns,
                schema_version: None,
                indexes: Vec::new(),
            })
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

    fn hir_expr_is_nullable(&self, expr: &HirExpr) -> bool {
        match expr {
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } => self
                .relations
                .iter()
                .find_map(|rel| rel.columns.get(index.checked_sub(rel.offset)?))
                .is_none_or(|column| column.nullable),
            HirExpr::Literal(v) => matches!(v, Value::Null),
            HirExpr::IsNull(_) | HirExpr::IsNotNull(_) | HirExpr::Exists { .. } => false,
            HirExpr::Window(w) => w.nullable,
            _ => true,
        }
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
            if rel.matches_qualifier(qualifier) {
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

fn resolve_unqualified_chain<'a>(
    current: &'a Scope<'a>,
    outers: &[&'a Scope<'a>],
    col_name: &str,
) -> Result<(usize, usize, &'a ScopeColumn)> {
    match current.resolve_unqualified(col_name) {
        Ok((idx, col)) => return Ok((0, idx, col)),
        Err(Error::SqlPlan(msg)) if msg.starts_with("ambiguous") => {
            return Err(Error::SqlPlan(msg));
        }
        Err(_) => {}
    }
    for (i, outer) in outers.iter().rev().enumerate() {
        match outer.resolve_unqualified(col_name) {
            Ok((idx, col)) => return Ok((i + 1, idx, col)),
            Err(Error::SqlPlan(msg)) if msg.starts_with("ambiguous") => {
                return Err(Error::SqlPlan(msg));
            }
            Err(_) => {}
        }
    }
    Err(Error::SqlPlan(format!("unknown column '{col_name}'")))
}

fn resolve_qualified_chain<'a>(
    current: &'a Scope<'a>,
    outers: &[&'a Scope<'a>],
    qualifier: &str,
    col_name: &str,
) -> Result<(usize, usize, &'a ScopeColumn)> {
    match current.resolve_qualified(qualifier, col_name) {
        Ok((idx, col)) => return Ok((0, idx, col)),
        Err(Error::SqlPlan(msg))
            if msg.starts_with("ambiguous") || msg.starts_with("unknown column") =>
        {
            return Err(Error::SqlPlan(msg));
        }
        Err(_) => {}
    }
    for (i, outer) in outers.iter().rev().enumerate() {
        match outer.resolve_qualified(qualifier, col_name) {
            Ok((idx, col)) => return Ok((i + 1, idx, col)),
            Err(Error::SqlPlan(msg))
                if msg.starts_with("ambiguous") || msg.starts_with("unknown column") =>
            {
                return Err(Error::SqlPlan(msg));
            }
            Err(_) => {}
        }
    }
    Err(Error::SqlPlan(format!(
        "unknown table qualifier '{qualifier}'"
    )))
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
            if cname == "_row_id" {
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
                if cname == "_row_id" {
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
    let rel = bind_table_factor_dml(db, upd.table.relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. } | BoundSource::Cte(_) | BoundSource::Derived(_) => {
            return Err(Error::SqlPlan(format!("cannot UPDATE '{}'", rel.name)));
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
        if cname == "_row_id" {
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
    let rel = bind_table_factor_dml(db, from_tables.into_iter().next().unwrap().relation, 0)?;
    let table_id = match rel.source {
        BoundSource::Table(tid) => tid,
        BoundSource::View { .. } | BoundSource::Cte(_) | BoundSource::Derived(_) => {
            return Err(Error::SqlPlan(format!("cannot DELETE from '{}'", rel.name)));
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
                check_ast_expr_budget(&e)?;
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

#[derive(Clone, Copy)]
struct ExprFlags {
    allow_subqueries: bool,
    allow_windows: bool,
    subquery_context: &'static str,
}

impl ExprFlags {
    const SCALAR_ONLY: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "this clause",
    };
    const VALUES: Self = Self {
        allow_subqueries: false,
        allow_windows: false,
        subquery_context: "VALUES expressions",
    };
    const FILTER: Self = Self {
        allow_subqueries: true,
        allow_windows: false,
        subquery_context: "this clause",
    };
    const SELECT: Self = Self {
        allow_subqueries: true,
        allow_windows: true,
        subquery_context: "this clause",
    };
}

fn bind_query(db: &Database, query: ast::Query) -> Result<BoundQuery> {
    check_ast_query_budget(&query)?;
    let mut ctx = BinderCtx::new(db);
    bind_query_ctx(&mut ctx, query, &[])
}

fn bind_query_ctx(
    ctx: &mut BinderCtx<'_>,
    query: ast::Query,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    if let Some(with) = query.with {
        if with.recursive {
            return Err(Error::SqlPlan(
                "WITH RECURSIVE is not yet supported (scheduled for Phase 7)".into(),
            ));
        }
        ctx.cte_scopes.push(HashMap::new());
        let result = (|| -> Result<BoundQuery> {
            let mut ctes = Vec::with_capacity(with.cte_tables.len());
            for cte in with.cte_tables {
                let cte_name = normalize_ident(&cte.alias.name);
                if ctx.cte_scopes.last().unwrap().contains_key(&cte_name) {
                    return Err(Error::SqlPlan(format!(
                        "WITH query name '{cte_name}' specified more than once"
                    )));
                }
                let mut bound_cte_query = bind_query_ctx(ctx, *cte.query, outer_scopes)?;
                if !cte.alias.columns.is_empty() {
                    if cte.alias.columns.len() != bound_cte_query.output_columns.len() {
                        return Err(Error::SqlPlan(format!(
                            "CTE '{cte_name}' specifies {} column aliases, but query returns {} columns",
                            cte.alias.columns.len(),
                            bound_cte_query.output_columns.len()
                        )));
                    }
                    for (col, alias_col) in bound_cte_query
                        .output_columns
                        .iter_mut()
                        .zip(cte.alias.columns.iter())
                    {
                        col.name = normalize_ident(&alias_col.name);
                    }
                }
                let id = ctx.alloc_cte_id();
                let entry = CteEntry {
                    id,
                    columns: bound_cte_query.output_columns.clone(),
                };
                ctx.cte_scopes
                    .last_mut()
                    .unwrap()
                    .insert(cte_name.clone(), entry);
                ctes.push(BoundCte {
                    id,
                    name: cte_name,
                    query: bound_cte_query,
                });
            }
            bind_query_body_and_tail(
                ctx,
                *query.body,
                query.order_by,
                query.limit_clause,
                ctes,
                outer_scopes,
            )
        })();
        ctx.cte_scopes.pop();
        result
    } else {
        bind_query_body_and_tail(
            ctx,
            *query.body,
            query.order_by,
            query.limit_clause,
            Vec::new(),
            outer_scopes,
        )
    }
}

fn bind_query_body_and_tail(
    ctx: &mut BinderCtx<'_>,
    body: ast::SetExpr,
    order_by_clause: Option<ast::OrderBy>,
    limit_clause: Option<ast::LimitClause>,
    ctes: Vec<BoundCte>,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundQuery> {
    let order_by_asts = match order_by_clause.map(|o| o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => exprs,
        Some(ast::OrderByKind::All(_)) => {
            return Err(Error::SqlPlan("ORDER BY ALL is not supported".into()));
        }
        None => Vec::new(),
    };

    let (bound_body, order_by, output_columns) = match body {
        ast::SetExpr::Select(s) => {
            let (bound_sel, bound_ob) = bind_select(ctx, *s, &order_by_asts, outer_scopes)?;
            let out_cols = bound_sel.output_columns.clone();
            (
                BoundSetExpr::Select(Box::new(bound_sel)),
                bound_ob,
                out_cols,
            )
        }
        other => {
            let bound_body = bind_set_expr(ctx, other, outer_scopes)?;
            let out_cols = bound_body.output_columns().to_vec();
            let bound_ob = bind_output_only_order_by(&order_by_asts, &out_cols)?;
            (bound_body, bound_ob, out_cols)
        }
    };

    let (limit, offset) = match limit_clause {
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
        ctes,
        body: bound_body,
        order_by,
        limit,
        offset,
        output_columns,
    })
}

fn bind_output_only_order_by(
    order_by_asts: &[ast::OrderByExpr],
    output_columns: &[ColumnMeta],
) -> Result<Vec<HirOrderBy>> {
    if order_by_asts.is_empty() {
        return Ok(Vec::new());
    }
    let synthetic_rel = BoundRelation {
        source: BoundSource::Cte(CteId(u32::MAX)),
        name: String::new(),
        alias: String::new(),
        offset: 0,
        width: output_columns.len(),
        user_col_count: output_columns.len(),
        columns: output_columns
            .iter()
            .map(|c| ScopeColumn {
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
                is_system: false,
            })
            .collect(),
        schema_version: None,
        indexes: Vec::new(),
    };
    let out_scope = Scope::from_single(&synthetic_rel);
    let mut order_by = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        check_ast_expr_budget(&oe.expr)?;
        let asc = !matches!(oe.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);
        let output_pos = match try_order_by_ordinal(&oe.expr, output_columns.len())? {
            Some(pos) => Some(pos),
            None => try_order_by_alias(&oe.expr, output_columns),
        };
        let bound_expr = if let Some(pos) = output_pos {
            HirExpr::ColumnRef {
                depth: 0,
                index: pos,
                name: output_columns[pos].name.clone(),
                data_type: output_columns[pos].data_type,
            }
        } else {
            // Allow expressions over the set-op output columns (no subqueries/windows).
            let mut dummy_ctx = None;
            bind_hir_expr_inner(
                &mut dummy_ctx,
                &oe.expr,
                &out_scope,
                &[],
                ExprFlags::SCALAR_ONLY,
            )?
        };
        order_by.push(HirOrderBy {
            expr: bound_expr,
            asc,
            nulls_first,
        });
    }
    Ok(order_by)
}

fn bind_set_expr(
    ctx: &mut BinderCtx<'_>,
    expr: ast::SetExpr,
    outer_scopes: &[&Scope<'_>],
) -> Result<BoundSetExpr> {
    match expr {
        ast::SetExpr::Select(s) => {
            let (bound_sel, _) = bind_select(ctx, *s, &[], outer_scopes)?;
            Ok(BoundSetExpr::Select(Box::new(bound_sel)))
        }
        ast::SetExpr::Query(q) => {
            let bound_q = bind_query_ctx(ctx, *q, outer_scopes)?;
            Ok(BoundSetExpr::Query(Box::new(bound_q)))
        }
        ast::SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let set_op = match op {
                ast::SetOperator::Union => SetOpKind::Union,
                ast::SetOperator::Intersect => SetOpKind::Intersect,
                ast::SetOperator::Except | ast::SetOperator::Minus => SetOpKind::Except,
            };
            let all = match set_quantifier {
                ast::SetQuantifier::All => {
                    if set_op != SetOpKind::Union {
                        return Err(Error::SqlPlan(format!(
                            "{op} ALL is not supported (use {op} or UNION ALL)"
                        )));
                    }
                    true
                }
                ast::SetQuantifier::None | ast::SetQuantifier::Distinct => false,
                other => {
                    return Err(Error::SqlPlan(format!(
                        "unsupported set quantifier '{other}'"
                    )));
                }
            };
            let bound_left = bind_set_expr(ctx, *left, outer_scopes)?;
            let bound_right = bind_set_expr(ctx, *right, outer_scopes)?;
            let l_cols = bound_left.output_columns();
            let r_cols = bound_right.output_columns();
            if l_cols.len() != r_cols.len() {
                return Err(Error::SqlPlan(format!(
                    "{op} branches must have the same number of columns ({} vs {})",
                    l_cols.len(),
                    r_cols.len()
                )));
            }
            let l_untyped = set_expr_untyped_nulls(&bound_left);
            let r_untyped = set_expr_untyped_nulls(&bound_right);
            let mut output_columns = Vec::with_capacity(l_cols.len());
            for i in 0..l_cols.len() {
                let ty = unify_column_types(
                    l_cols[i].data_type,
                    l_untyped[i],
                    r_cols[i].data_type,
                    r_untyped[i],
                    &format!("{op} column {}", i + 1),
                )?;
                output_columns.push(ColumnMeta::new(
                    l_cols[i].name.clone(),
                    ty,
                    l_cols[i].nullable || r_cols[i].nullable,
                ));
            }
            Ok(BoundSetExpr::SetOperation {
                op: set_op,
                all,
                left: Box::new(bound_left),
                right: Box::new(bound_right),
                output_columns,
            })
        }
        ast::SetExpr::Values(values) => {
            if values.rows.is_empty() {
                return Err(Error::SqlPlan("VALUES requires at least one row".into()));
            }
            let empty_scope = Scope::empty();
            let mut bound_rows = Vec::with_capacity(values.rows.len());
            let mut width: Option<usize> = None;
            let mut col_types: Vec<Option<DataType>> = Vec::new();
            let mut col_nullable: Vec<bool> = Vec::new();

            for row in values.rows {
                let exprs = row.content;
                match width {
                    None => {
                        width = Some(exprs.len());
                        col_types = vec![None; exprs.len()];
                        col_nullable = vec![false; exprs.len()];
                    }
                    Some(w) if w != exprs.len() => {
                        return Err(Error::SqlPlan(format!(
                            "VALUES rows must all have the same length ({w} vs {})",
                            exprs.len()
                        )));
                    }
                    _ => {}
                }
                let mut bound_row = Vec::with_capacity(exprs.len());
                for (i, e) in exprs.iter().enumerate() {
                    let b = bind_hir_expr(ctx, e, &empty_scope, outer_scopes, ExprFlags::VALUES)?;
                    let inferred = b.inferred_type();
                    if inferred.is_none() || matches!(b, HirExpr::Literal(Value::Null)) {
                        col_nullable[i] = true;
                    }
                    if let Some(ty) = inferred {
                        col_types[i] = Some(match col_types[i] {
                            None => ty,
                            Some(prev) => unify_column_types(
                                prev,
                                false,
                                ty,
                                false,
                                &format!("VALUES column {}", i + 1),
                            )?,
                        });
                    }
                    bound_row.push(b);
                }
                bound_rows.push(bound_row);
            }
            let output_columns = col_types
                .into_iter()
                .zip(col_nullable)
                .enumerate()
                .map(|(i, (ty, nullable))| {
                    ColumnMeta::new(
                        format!("column{}", i + 1),
                        ty.unwrap_or(DataType::VarChar),
                        nullable,
                    )
                })
                .collect();
            Ok(BoundSetExpr::Values {
                rows: bound_rows,
                output_columns,
            })
        }
        other => Err(Error::SqlPlan(format!("unsupported query body: {other}"))),
    }
}

fn set_expr_untyped_nulls(expr: &BoundSetExpr) -> Vec<bool> {
    match expr {
        BoundSetExpr::Select(s) => s
            .select_exprs
            .iter()
            .take(s.output_columns.len())
            .map(|e| e.inferred_type().is_none())
            .collect(),
        BoundSetExpr::Values {
            rows,
            output_columns,
        } => (0..output_columns.len())
            .map(|i| rows.iter().all(|r| r[i].inferred_type().is_none()))
            .collect(),
        BoundSetExpr::Query(q) => set_expr_untyped_nulls(&q.body),
        BoundSetExpr::SetOperation { left, right, .. } => {
            let l = set_expr_untyped_nulls(left);
            let r = set_expr_untyped_nulls(right);
            l.into_iter().zip(r).map(|(a, b)| a && b).collect()
        }
    }
}

fn unify_column_types(
    a: DataType,
    a_untyped: bool,
    b: DataType,
    b_untyped: bool,
    context: &str,
) -> Result<DataType> {
    if a_untyped {
        return Ok(b);
    }
    if b_untyped {
        return Ok(a);
    }
    if a == b {
        return Ok(a);
    }
    if let Some(promoted) = promote_numeric_type(a, b) {
        return Ok(promoted);
    }
    match (a, b) {
        (DataType::Timestamp, DataType::VarChar) | (DataType::VarChar, DataType::Timestamp) => {
            Ok(DataType::Timestamp)
        }
        _ => Err(Error::SqlPlan(format!(
            "{context} has incompatible types {} and {}",
            a.name(),
            b.name()
        ))),
    }
}

fn bind_select(
    ctx: &mut BinderCtx<'_>,
    select: ast::Select,
    order_by_asts: &[ast::OrderByExpr],
    outer_scopes: &[&Scope<'_>],
) -> Result<(BoundSelect, Vec<HirOrderBy>)> {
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
        let base = bind_table_factor_query(ctx, first.relation, 0, outer_scopes)?;
        let mut next_offset = base.width;
        let mut joins: Vec<BoundJoin> = Vec::new();

        for j in first.joins {
            let mut right = bind_table_factor_query(ctx, j.relation, next_offset, outer_scopes)?;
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
                .map(|e| bind_hir_expr(ctx, e, &join_scope, outer_scopes, ExprFlags::FILTER))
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
            let right = bind_table_factor_query(ctx, extra.relation, next_offset, outer_scopes)?;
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
        .map(|e| bind_hir_expr(ctx, e, &scope, outer_scopes, ExprFlags::FILTER))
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
        group_by.push(bind_hir_expr(
            ctx,
            g,
            &scope,
            outer_scopes,
            ExprFlags::SCALAR_ONLY,
        )?);
    }

    // Validate AST expression depth/complexity budgets upfront before any inspection
    // (`expr_contains_aggregate`, `default_expr_name`) touches projection / HAVING / ORDER BY.
    for item in &select.projection {
        if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } =
            item
        {
            check_ast_expr_budget(e)?;
        }
    }
    if let Some(ref h) = select.having {
        check_ast_expr_budget(h)?;
    }
    for order in order_by_asts {
        check_ast_expr_budget(&order.expr)?;
    }

    // Detect if this is an aggregate/grouped query (excluding windowed aggregates like `SUM(x) OVER (...)`).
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
    let mut aggregates: Vec<HirAggregate> = Vec::new();
    let mut select_exprs: Vec<HirExpr> = Vec::new();
    let mut output_columns: Vec<ColumnMeta> = Vec::new();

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
                        output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                        select_exprs.push(HirExpr::ColumnRef {
                            depth: 0,
                            index: rel.offset + local_idx,
                            name: c.name.clone(),
                            data_type: c.data_type,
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
                let mut matched_rel = None;
                for r in &scope.relations {
                    if r.matches_qualifier(&qual) {
                        if matched_rel.is_some() {
                            return Err(Error::SqlPlan(format!(
                                "ambiguous table qualifier '{qual}' in {qual}.*"
                            )));
                        }
                        matched_rel = Some(*r);
                    }
                }
                let rel = matched_rel.ok_or_else(|| {
                    Error::SqlPlan(format!("unknown table qualifier '{qual}' in {qual}.*"))
                })?;
                for (local_idx, c) in rel.columns.iter().enumerate() {
                    if c.is_system {
                        continue;
                    }
                    output_columns.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
                    select_exprs.push(HirExpr::ColumnRef {
                        depth: 0,
                        index: rel.offset + local_idx,
                        name: c.name.clone(),
                        data_type: c.data_type,
                    });
                }
            }
            ast::SelectItem::UnnamedExpr(e) => {
                let alias = default_expr_name(&e);
                bind_select_expr_item(
                    ctx,
                    &e,
                    alias,
                    &scope,
                    outer_scopes,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_exprs,
                    &mut output_columns,
                )?;
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                bind_select_expr_item(
                    ctx,
                    &expr,
                    normalize_ident(&alias),
                    &scope,
                    outer_scopes,
                    is_grouped,
                    &group_by,
                    &mut aggregates,
                    &mut select_exprs,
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

    // Bind HAVING against `[group_by..., aggregates...]` (no windows allowed in HAVING).
    let having = if let Some(ref h) = select.having {
        Some(bind_post_agg_expr(
            ctx,
            h,
            &scope,
            outer_scopes,
            &group_by,
            &mut aggregates,
            false,
        )?)
    } else {
        None
    };

    // Bind ORDER BY: every item resolves to a slot in `select_exprs` (appending hidden sort
    // keys to `select_exprs` when not DISTINCT and not already projected).
    let mut order_by = Vec::with_capacity(order_by_asts.len());
    for oe in order_by_asts {
        let asc = !matches!(oe.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = oe.options.nulls_first.unwrap_or(!asc);

        let output_pos = match try_order_by_ordinal(&oe.expr, output_columns.len())? {
            Some(pos) => Some(pos),
            None => try_order_by_alias(&oe.expr, &output_columns),
        };

        let bound_ob = if let Some(pos) = output_pos {
            HirExpr::ColumnRef {
                depth: 0,
                index: pos,
                name: output_columns[pos].name.clone(),
                data_type: output_columns[pos].data_type,
            }
        } else {
            let expr = if is_grouped {
                bind_post_agg_expr(
                    ctx,
                    &oe.expr,
                    &scope,
                    outer_scopes,
                    &group_by,
                    &mut aggregates,
                    true,
                )?
            } else {
                bind_hir_expr(ctx, &oe.expr, &scope, outer_scopes, ExprFlags::SELECT)?
            };
            let existing = select_exprs.iter().position(|selected| selected == &expr);
            if let Some(pos) = existing.filter(|&p| p < output_columns.len()) {
                HirExpr::ColumnRef {
                    depth: 0,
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
                let index = existing.unwrap_or(select_exprs.len());
                if existing.is_none() {
                    select_exprs.push(expr);
                }
                HirExpr::ColumnRef {
                    depth: 0,
                    index,
                    name: oe.expr.to_string(),
                    data_type,
                }
            }
        };

        order_by.push(HirOrderBy {
            expr: bound_ob,
            asc,
            nulls_first,
        });
    }

    Ok((
        BoundSelect {
            from: bound_from,
            filter,
            distinct,
            group_by,
            aggregates,
            has_aggregates,
            having,
            select_exprs,
            output_columns,
        },
        order_by,
    ))
}

#[allow(clippy::too_many_arguments)]
fn bind_select_expr_item(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    alias: String,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    is_grouped: bool,
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    select_exprs: &mut Vec<HirExpr>,
    output_columns: &mut Vec<ColumnMeta>,
) -> Result<()> {
    if is_grouped {
        let post_expr =
            bind_post_agg_expr(ctx, expr, scope, outer_scopes, group_by, aggregates, true)?;
        let ty = post_expr.inferred_type().unwrap_or(DataType::VarChar);
        let nullable = match &post_expr {
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } if *index < group_by.len() => scope.hir_expr_is_nullable(&group_by[*index]),
            HirExpr::ColumnRef {
                depth: 0, index, ..
            } => {
                let agg_idx = *index - group_by.len();
                !matches!(
                    aggregates[agg_idx].kind,
                    AggKind::CountStar | AggKind::Count
                )
            }
            HirExpr::Window(w) => w.nullable,
            HirExpr::Literal(v) => matches!(v, Value::Null),
            _ => true,
        };
        output_columns.push(ColumnMeta::new(&alias, ty, nullable));
        select_exprs.push(post_expr);
    } else {
        let bound = bind_hir_expr(ctx, expr, scope, outer_scopes, ExprFlags::SELECT)?;
        let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
        let nullable = scope.hir_expr_is_nullable(&bound);
        output_columns.push(ColumnMeta::new(&alias, ty, nullable));
        select_exprs.push(bound);
    }
    Ok(())
}

fn push_or_find_agg(aggregates: &mut Vec<HirAggregate>, agg: HirAggregate) -> usize {
    if let Some(pos) = aggregates.iter().position(|existing| existing == &agg) {
        pos
    } else {
        let pos = aggregates.len();
        aggregates.push(agg);
        pos
    }
}

/// Rewrite depth-1 references inside a subquery bound inside `HAVING` or grouped `SELECT`
/// from `FROM` scope indices into post-agg `[group_by...]` slot indices.
fn remap_post_agg_subquery_depth1(
    q: &mut BoundQuery,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    for cte in &mut q.ctes {
        remap_post_agg_subquery_depth1(&mut cte.query, group_by, target_depth)?;
    }
    remap_post_agg_set_expr(&mut q.body, group_by, target_depth)?;
    for ob in &mut q.order_by {
        remap_post_agg_hir_expr(&mut ob.expr, group_by, target_depth)?;
    }
    Ok(())
}

fn remap_post_agg_set_expr(
    se: &mut BoundSetExpr,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    match se {
        BoundSetExpr::Select(s) => {
            if let Some(ref mut from) = s.from {
                if let BoundSource::Derived(ref mut sub) = from.base.source {
                    remap_post_agg_subquery_depth1(sub, group_by, target_depth)?;
                }
                for j in &mut from.joins {
                    if let BoundSource::Derived(ref mut sub) = j.right.source {
                        remap_post_agg_subquery_depth1(sub, group_by, target_depth)?;
                    }
                    if let Some(ref mut on) = j.on {
                        remap_post_agg_hir_expr(on, group_by, target_depth)?;
                    }
                }
            }
            if let Some(ref mut f) = s.filter {
                remap_post_agg_hir_expr(f, group_by, target_depth)?;
            }
            for g in &mut s.group_by {
                remap_post_agg_hir_expr(g, group_by, target_depth)?;
            }
            for a in &mut s.aggregates {
                if let Some(ref mut arg) = a.arg {
                    remap_post_agg_hir_expr(arg, group_by, target_depth)?;
                }
            }
            if let Some(ref mut h) = s.having {
                remap_post_agg_hir_expr(h, group_by, target_depth)?;
            }
            for e in &mut s.select_exprs {
                remap_post_agg_hir_expr(e, group_by, target_depth)?;
            }
            Ok(())
        }
        BoundSetExpr::SetOperation { left, right, .. } => {
            remap_post_agg_set_expr(left, group_by, target_depth)?;
            remap_post_agg_set_expr(right, group_by, target_depth)
        }
        BoundSetExpr::Values { rows, .. } => {
            for r in rows {
                for e in r {
                    remap_post_agg_hir_expr(e, group_by, target_depth)?;
                }
            }
            Ok(())
        }
        BoundSetExpr::Query(q) => remap_post_agg_subquery_depth1(q, group_by, target_depth),
    }
}

/// Returns `true` if `inner` (evaluated inside a subquery nested `target_depth` levels
/// beneath a grouped query) is structurally identical to `outer_group` (a `GROUP BY`
/// expression of that grouped query).
///
/// Depth mapping:
/// - `inner` depth `< target_depth`: inner-only column, never matches `outer_group`.
/// - `inner` depth `== target_depth`: maps to `outer_group` depth `0` (grouped query's `FROM`).
/// - `inner` depth `> target_depth`: maps to `outer_group` depth `d - target_depth`.
fn hir_expr_eq_at_depth(inner: &HirExpr, outer_group: &HirExpr, target_depth: usize) -> bool {
    match (inner, outer_group) {
        (
            HirExpr::ColumnRef {
                depth: id,
                index: ii,
                data_type: it,
                ..
            },
            HirExpr::ColumnRef {
                depth: od,
                index: oi,
                data_type: ot,
                ..
            },
        ) => id.checked_sub(target_depth) == Some(*od) && ii == oi && it == ot,
        (HirExpr::Param { index: a }, HirExpr::Param { index: b }) => a == b,
        (HirExpr::Literal(a), HirExpr::Literal(b)) => a == b,
        (HirExpr::Unary { op: op1, expr: e1 }, HirExpr::Unary { op: op2, expr: e2 }) => {
            op1 == op2 && hir_expr_eq_at_depth(e1, e2, target_depth)
        }
        (
            HirExpr::Binary {
                left: l1,
                op: op1,
                right: r1,
            },
            HirExpr::Binary {
                left: l2,
                op: op2,
                right: r2,
            },
        ) => {
            op1 == op2
                && hir_expr_eq_at_depth(l1, l2, target_depth)
                && hir_expr_eq_at_depth(r1, r2, target_depth)
        }
        (HirExpr::IsNull(a), HirExpr::IsNull(b))
        | (HirExpr::IsNotNull(a), HirExpr::IsNotNull(b)) => {
            hir_expr_eq_at_depth(a, b, target_depth)
        }
        (
            HirExpr::Between {
                expr: e1,
                low: l1,
                high: h1,
                negated: n1,
            },
            HirExpr::Between {
                expr: e2,
                low: l2,
                high: h2,
                negated: n2,
            },
        ) => {
            n1 == n2
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && hir_expr_eq_at_depth(l1, l2, target_depth)
                && hir_expr_eq_at_depth(h1, h2, target_depth)
        }
        (
            HirExpr::InList {
                expr: e1,
                list: ls1,
                negated: n1,
            },
            HirExpr::InList {
                expr: e2,
                list: ls2,
                negated: n2,
            },
        ) => {
            n1 == n2
                && ls1.len() == ls2.len()
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && ls1
                    .iter()
                    .zip(ls2.iter())
                    .all(|(a, b)| hir_expr_eq_at_depth(a, b, target_depth))
        }
        (
            HirExpr::Like {
                expr: e1,
                pattern: p1,
                negated: n1,
                case_insensitive: ci1,
            },
            HirExpr::Like {
                expr: e2,
                pattern: p2,
                negated: n2,
                case_insensitive: ci2,
            },
        ) => {
            n1 == n2
                && ci1 == ci2
                && hir_expr_eq_at_depth(e1, e2, target_depth)
                && hir_expr_eq_at_depth(p1, p2, target_depth)
        }
        (
            HirExpr::Case {
                operand: o1,
                when_then: wt1,
                else_expr: el1,
            },
            HirExpr::Case {
                operand: o2,
                when_then: wt2,
                else_expr: el2,
            },
        ) => {
            let op_eq = match (o1, o2) {
                (Some(a), Some(b)) => hir_expr_eq_at_depth(a, b, target_depth),
                (None, None) => true,
                _ => false,
            };
            let el_eq = match (el1, el2) {
                (Some(a), Some(b)) => hir_expr_eq_at_depth(a, b, target_depth),
                (None, None) => true,
                _ => false,
            };
            op_eq
                && el_eq
                && wt1.len() == wt2.len()
                && wt1.iter().zip(wt2.iter()).all(|((w1, t1), (w2, t2))| {
                    hir_expr_eq_at_depth(w1, w2, target_depth)
                        && hir_expr_eq_at_depth(t1, t2, target_depth)
                })
        }
        (
            HirExpr::Cast {
                expr: e1,
                target: t1,
            },
            HirExpr::Cast {
                expr: e2,
                target: t2,
            },
        ) => t1 == t2 && hir_expr_eq_at_depth(e1, e2, target_depth),
        (
            HirExpr::ScalarFunc { func: f1, args: a1 },
            HirExpr::ScalarFunc { func: f2, args: a2 },
        ) => {
            f1 == f2
                && a1.len() == a2.len()
                && a1
                    .iter()
                    .zip(a2.iter())
                    .all(|(x, y)| hir_expr_eq_at_depth(x, y, target_depth))
        }
        _ => false,
    }
}

fn remap_post_agg_hir_expr(
    expr: &mut HirExpr,
    group_by: &[HirExpr],
    target_depth: usize,
) -> Result<()> {
    if expr.references_outer_depth(target_depth)
        && let Some(gpos) = group_by
            .iter()
            .position(|g| hir_expr_eq_at_depth(expr, g, target_depth))
    {
        let name = match expr {
            HirExpr::ColumnRef { name, .. } => name.clone(),
            _ => format!("__grp_{gpos}"),
        };
        let data_type = expr.inferred_type().unwrap_or(DataType::VarChar);
        *expr = HirExpr::ColumnRef {
            depth: target_depth,
            index: gpos,
            name,
            data_type,
        };
        return Ok(());
    }
    match expr {
        HirExpr::ColumnRef { depth, name, .. } if *depth == target_depth => Err(Error::SqlPlan(
            format!("correlated column '{name}' in subquery must appear in GROUP BY"),
        )),
        HirExpr::ColumnRef { .. } | HirExpr::Param { .. } | HirExpr::Literal(_) => Ok(()),
        HirExpr::Unary { expr: e, .. }
        | HirExpr::IsNull(e)
        | HirExpr::IsNotNull(e)
        | HirExpr::Cast { expr: e, .. } => remap_post_agg_hir_expr(e, group_by, target_depth),
        HirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let target_op = *op;
            let mut stack: Vec<&mut HirExpr> = vec![right.as_mut(), left.as_mut()];
            while let Some(cur) = stack.pop() {
                let unwind = matches!(cur, HirExpr::Binary { op: cop, .. } if *cop == target_op)
                    && !(cur.references_outer_depth(target_depth)
                        && group_by
                            .iter()
                            .any(|g| hir_expr_eq_at_depth(cur, g, target_depth)));
                if unwind {
                    if let HirExpr::Binary {
                        left: l, right: r, ..
                    } = cur
                    {
                        stack.push(r.as_mut());
                        stack.push(l.as_mut());
                    }
                } else {
                    remap_post_agg_hir_expr(cur, group_by, target_depth)?;
                }
            }
            Ok(())
        }
        HirExpr::Binary { left, right, .. } => {
            remap_post_agg_hir_expr(left, group_by, target_depth)?;
            remap_post_agg_hir_expr(right, group_by, target_depth)
        }
        HirExpr::Between {
            expr: e, low, high, ..
        } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            remap_post_agg_hir_expr(low, group_by, target_depth)?;
            remap_post_agg_hir_expr(high, group_by, target_depth)
        }
        HirExpr::InList { expr: e, list, .. } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            for item in list {
                remap_post_agg_hir_expr(item, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::Like {
            expr: e, pattern, ..
        } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            remap_post_agg_hir_expr(pattern, group_by, target_depth)
        }
        HirExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(op) = operand {
                remap_post_agg_hir_expr(op, group_by, target_depth)?;
            }
            for (w, t) in when_then {
                remap_post_agg_hir_expr(w, group_by, target_depth)?;
                remap_post_agg_hir_expr(t, group_by, target_depth)?;
            }
            if let Some(el) = else_expr {
                remap_post_agg_hir_expr(el, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::ScalarFunc { args, .. } => {
            for a in args {
                remap_post_agg_hir_expr(a, group_by, target_depth)?;
            }
            Ok(())
        }
        HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
            remap_post_agg_subquery_depth1(q, group_by, target_depth + 1)
        }
        HirExpr::InSubquery {
            expr: e, subquery, ..
        } => {
            remap_post_agg_hir_expr(e, group_by, target_depth)?;
            remap_post_agg_subquery_depth1(subquery, group_by, target_depth + 1)
        }
        HirExpr::Window(w) => {
            for a in &mut w.args {
                remap_post_agg_hir_expr(a, group_by, target_depth)?;
            }
            for p in &mut w.partition_by {
                remap_post_agg_hir_expr(p, group_by, target_depth)?;
            }
            for o in &mut w.order_by {
                remap_post_agg_hir_expr(&mut o.expr, group_by, target_depth)?;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn bind_post_agg_expr(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    allow_windows: bool,
) -> Result<HirExpr> {
    check_ast_expr_budget(expr)?;
    bind_post_agg_expr_inner(
        ctx,
        expr,
        scope,
        outer_scopes,
        group_by,
        aggregates,
        allow_windows,
    )
}

#[allow(clippy::too_many_arguments)]
fn bind_post_agg_expr_inner(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
    allow_windows: bool,
) -> Result<HirExpr> {
    // Window function over post-aggregate expressions (e.g., `RANK() OVER (ORDER BY SUM(x) DESC)`).
    if let AstExpr::Function(f) = expr
        && f.over.is_some()
    {
        if !allow_windows {
            return Err(Error::SqlPlan(
                "window functions are not allowed in HAVING or nested inside another window function"
                    .into(),
            ));
        }
        return bind_window_function_post_agg(ctx, f, scope, outer_scopes, group_by, aggregates);
    }

    if let Some(agg) = try_bind_aggregate(ctx, expr, scope, outer_scopes)? {
        let ty = agg.output_type;
        let idx = push_or_find_agg(aggregates, agg);
        return Ok(HirExpr::ColumnRef {
            depth: 0,
            index: group_by.len() + idx,
            name: format!("__agg_{idx}"),
            data_type: ty,
        });
    }

    // Check if this whole subexpression matches a GROUP BY expression or has no local column refs
    // (constants, parameters, or correlated outer column refs).
    if !expr_contains_aggregate(expr)
        && !expr_contains_window(expr)
        && !expr_contains_subquery(expr)
        && let Ok(bound) = {
            let mut opt_ctx = Some(&mut *ctx);
            bind_hir_expr_inner(
                &mut opt_ctx,
                expr,
                scope,
                outer_scopes,
                ExprFlags::SCALAR_ONLY,
            )
        }
    {
        if let Some(gpos) = group_by.iter().position(|g| g == &bound) {
            let ty = bound.inferred_type().unwrap_or(DataType::VarChar);
            return Ok(HirExpr::ColumnRef {
                depth: 0,
                index: gpos,
                name: format!("__grp_{gpos}"),
                data_type: ty,
            });
        }
        if !bound.has_local_col_refs() {
            return Ok(bound);
        }
    }

    // Recurse structurally on compound expressions over group keys & aggregates.
    match expr {
        AstExpr::Nested(inner) => bind_post_agg_expr_inner(
            ctx,
            inner,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        ),
        AstExpr::UnaryOp { op, expr: inner } => Ok(HirExpr::Unary {
            op: map_unary_op(op)?,
            expr: Box::new(bind_post_agg_expr_inner(
                ctx,
                inner,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let mapped = map_binary_op(op)?;
            let chain = collect_ast_chain(left, right, op);
            let mut bound_items = Vec::with_capacity(chain.len());
            for item in chain {
                bound_items.push(bind_post_agg_expr_inner(
                    ctx,
                    item,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?);
            }
            Ok(fold_balanced_hir(bound_items, mapped))
        }
        AstExpr::BinaryOp { left, op, right } => Ok(HirExpr::Binary {
            left: Box::new(bind_post_agg_expr_inner(
                ctx,
                left,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            op: map_binary_op(op)?,
            right: Box::new(bind_post_agg_expr_inner(
                ctx,
                right,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::IsNull(e) => Ok(HirExpr::IsNull(Box::new(bind_post_agg_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        )?))),
        AstExpr::IsNotNull(e) => Ok(HirExpr::IsNotNull(Box::new(bind_post_agg_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            allow_windows,
        )?))),
        AstExpr::IsDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_post_agg_expr_inner(
                ctx,
                l,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            op: BinaryOp::IsDistinctFrom,
            right: Box::new(bind_post_agg_expr_inner(
                ctx,
                r,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::IsNotDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_post_agg_expr_inner(
                ctx,
                l,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            op: BinaryOp::IsNotDistinctFrom,
            right: Box::new(bind_post_agg_expr_inner(
                ctx,
                r,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
        }),
        AstExpr::Between {
            expr: e,
            negated,
            low,
            high,
        } => Ok(HirExpr::Between {
            expr: Box::new(bind_post_agg_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            low: Box::new(bind_post_agg_expr_inner(
                ctx,
                low,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            high: Box::new(bind_post_agg_expr_inner(
                ctx,
                high,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
            negated: *negated,
        }),
        AstExpr::In {
            expr: e,
            target,
            negated,
            ..
        } => {
            let lhs = bind_post_agg_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?;
            match target {
                ast::InTarget::List(list) => {
                    let mut out = Vec::with_capacity(list.len());
                    for item in list {
                        out.push(bind_post_agg_expr_inner(
                            ctx,
                            item,
                            scope,
                            outer_scopes,
                            group_by,
                            aggregates,
                            allow_windows,
                        )?);
                    }
                    Ok(HirExpr::InList {
                        expr: Box::new(lhs),
                        list: out,
                        negated: *negated,
                    })
                }
                ast::InTarget::Subquery(sub) => {
                    let mut child_outers = outer_scopes.to_vec();
                    child_outers.push(scope);
                    let mut bound_sub = bind_query_ctx(ctx, (**sub).clone(), &child_outers)?;
                    if bound_sub.output_columns.len() != 1 {
                        return Err(Error::SqlPlan(format!(
                            "IN subquery must return exactly 1 column, got {}",
                            bound_sub.output_columns.len()
                        )));
                    }
                    remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
                    Ok(HirExpr::InSubquery {
                        expr: Box::new(lhs),
                        subquery: Box::new(bound_sub),
                        negated: *negated,
                    })
                }
                other => Err(Error::SqlPlan(format!("unsupported IN target: {other}"))),
            }
        }
        AstExpr::Exists { subquery, negated } => {
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let mut bound_sub = bind_query_ctx(ctx, (**subquery).clone(), &child_outers)?;
            remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
            Ok(HirExpr::Exists {
                subquery: Box::new(bound_sub),
                negated: *negated,
            })
        }
        AstExpr::Subquery(sub) => {
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let mut bound_sub = bind_query_ctx(ctx, (**sub).clone(), &child_outers)?;
            if bound_sub.output_columns.len() != 1 {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery must return exactly 1 column, got {}",
                    bound_sub.output_columns.len()
                )));
            }
            remap_post_agg_subquery_depth1(&mut bound_sub, group_by, 1)?;
            Ok(HirExpr::ScalarSubquery(Box::new(bound_sub)))
        }
        AstExpr::Cast {
            expr: inner,
            data_type,
            ..
        } => Ok(HirExpr::Cast {
            expr: Box::new(bind_post_agg_expr_inner(
                ctx,
                inner,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                allow_windows,
            )?),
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
                .map(|o| {
                    bind_post_agg_expr_inner(
                        ctx,
                        o,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )
                    .map(Box::new)
                })
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_post_agg_expr_inner(
                        ctx,
                        &cw.condition,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                    bind_post_agg_expr_inner(
                        ctx,
                        &cw.result,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )?,
                ));
            }
            let el = else_result
                .as_ref()
                .map(|e| {
                    bind_post_agg_expr_inner(
                        ctx,
                        e,
                        scope,
                        outer_scopes,
                        group_by,
                        aggregates,
                        allow_windows,
                    )
                    .map(Box::new)
                })
                .transpose()?;
            Ok(HirExpr::Case {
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
                args.push(bind_post_agg_expr_inner(
                    ctx,
                    &a,
                    scope,
                    outer_scopes,
                    group_by,
                    aggregates,
                    allow_windows,
                )?);
            }
            validate_scalar_arity(func, args.len())?;
            Ok(HirExpr::ScalarFunc { func, args })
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

fn try_order_by_ordinal(expr: &AstExpr, n_cols: usize) -> Result<Option<usize>> {
    match expr {
        AstExpr::Value(vs) => {
            if let AstValue::Number(s, _) = &vs.value {
                if let Ok(n) = s.parse::<usize>() {
                    if n >= 1 && n <= n_cols {
                        return Ok(Some(n - 1));
                    }
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {s} is not in select list (1..={n_cols})"
                    )));
                }
                if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {s} is not in select list (1..={n_cols})"
                    )));
                }
                return Err(Error::SqlPlan(format!(
                    "non-integer constant '{s}' in ORDER BY"
                )));
            }
            Ok(None)
        }
        AstExpr::UnaryOp {
            op: op @ (ast::UnaryOperator::Minus | ast::UnaryOperator::Plus),
            expr: inner,
        } => {
            if let AstExpr::Value(vs) = inner.as_ref()
                && let AstValue::Number(s, _) = &vs.value
            {
                let sign = if matches!(op, ast::UnaryOperator::Minus) {
                    "-"
                } else {
                    "+"
                };
                if matches!(op, ast::UnaryOperator::Plus)
                    && let Ok(n) = s.parse::<usize>()
                    && n >= 1
                    && n <= n_cols
                {
                    return Ok(Some(n - 1));
                }
                if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::SqlPlan(format!(
                        "ORDER BY position {sign}{s} is not in select list (1..={n_cols})"
                    )));
                }
                return Err(Error::SqlPlan(format!(
                    "non-integer constant '{sign}{s}' in ORDER BY"
                )));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn try_order_by_alias(expr: &AstExpr, output_columns: &[ColumnMeta]) -> Option<usize> {
    if let AstExpr::Identifier(ident) = expr {
        let name = normalize_ident(ident);
        return output_columns.iter().position(|c| c.name == name);
    }
    None
}

fn push_ast_expr_children<'a>(expr: &'a AstExpr, stack: &mut Vec<&'a AstExpr>) {
    match expr {
        AstExpr::Nested(e)
        | AstExpr::UnaryOp { expr: e, .. }
        | AstExpr::IsNull(e)
        | AstExpr::IsNotNull(e)
        | AstExpr::Cast { expr: e, .. } => stack.push(e),
        AstExpr::BinaryOp { left, right, .. }
        | AstExpr::IsDistinctFrom(left, right)
        | AstExpr::IsNotDistinctFrom(left, right) => {
            stack.push(right);
            stack.push(left);
        }
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(e) = else_result {
                stack.push(e);
            }
            for cw in conditions {
                stack.push(&cw.result);
                stack.push(&cw.condition);
            }
            if let Some(o) = operand {
                stack.push(o);
            }
        }
        AstExpr::Between {
            expr, low, high, ..
        } => {
            stack.push(high);
            stack.push(low);
            stack.push(expr);
        }
        AstExpr::In { expr, target, .. } => {
            if let ast::InTarget::List(list) = target {
                for item in list {
                    stack.push(item);
                }
            }
            stack.push(expr);
        }
        AstExpr::Like { expr, pattern, .. } | AstExpr::ILike { expr, pattern, .. } => {
            stack.push(pattern);
            stack.push(expr);
        }
        AstExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            if let Some(f) = substring_for {
                stack.push(f);
            }
            if let Some(f) = substring_from {
                stack.push(f);
            }
            stack.push(expr);
        }
        AstExpr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            if let Some(chars) = trim_characters {
                for c in chars {
                    stack.push(c);
                }
            }
            if let Some(w) = trim_what {
                stack.push(w);
            }
            stack.push(expr);
        }
        _ => {}
    }
}

fn expr_contains_aggregate(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Function(f) => {
                if f.over.is_none() {
                    let name = normalize_object_name(&f.name).unwrap_or_default();
                    if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
                        return true;
                    }
                }
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
                if let Some(ast::WindowType::WindowSpec(spec)) = &f.over {
                    for p in &spec.partition_by {
                        stack.push(p);
                    }
                    for o in &spec.order_by {
                        stack.push(&o.expr);
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

fn expr_contains_window(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Function(f) => {
                if f.over.is_some() {
                    return true;
                }
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

fn expr_contains_subquery(root: &AstExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            AstExpr::Subquery(_) | AstExpr::Exists { .. } => return true,
            AstExpr::In { expr, target, .. } => {
                match target {
                    ast::InTarget::Subquery(_) => return true,
                    ast::InTarget::List(list) => {
                        for item in list {
                            stack.push(item);
                        }
                    }
                    _ => {}
                }
                stack.push(expr);
            }
            AstExpr::Function(f) => {
                if let ast::FunctionArguments::List(list) = &f.args {
                    for a in &list.args {
                        match a {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push(e),
                            _ => {}
                        }
                    }
                }
            }
            other => push_ast_expr_children(other, &mut stack),
        }
    }
    false
}

fn try_bind_aggregate(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
) -> Result<Option<HirAggregate>> {
    let AstExpr::Function(f) = expr else {
        return Ok(None);
    };
    if f.over.is_some() {
        return Ok(None);
    }
    let name = normalize_object_name(&f.name)?;
    if !matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
        return Ok(None);
    }
    if f.filter.is_some() {
        return Err(Error::SqlPlan(
            "aggregate FILTER (WHERE ...) is not yet supported".into(),
        ));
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
            return Ok(Some(HirAggregate {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            }));
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
            bind_hir_expr(ctx, e, scope, outer_scopes, ExprFlags::FILTER)?
        }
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

    Ok(Some(HirAggregate {
        kind,
        arg: Some(arg_expr),
        distinct,
        output_type,
    }))
}

fn bind_window_frame(
    frame: Option<&ast::WindowFrame>,
    has_order_by: bool,
) -> Result<WindowFrameSpec> {
    let Some(wf) = frame else {
        return Ok(if has_order_by {
            WindowFrameSpec {
                units: WindowFrameUnits::Range,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            }
        } else {
            WindowFrameSpec {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::UnboundedFollowing,
            }
        });
    };

    let units = match wf.units {
        ast::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
        ast::WindowFrameUnits::Range => WindowFrameUnits::Range,
        ast::WindowFrameUnits::Groups => {
            return Err(Error::SqlPlan(
                "GROUPS window frame is not supported".into(),
            ));
        }
    };

    let parse_bound = |b: &ast::WindowFrameBound| -> Result<WindowFrameBoundSpec> {
        match b {
            ast::WindowFrameBound::CurrentRow => Ok(WindowFrameBoundSpec::CurrentRow),
            ast::WindowFrameBound::Preceding(None) => Ok(WindowFrameBoundSpec::UnboundedPreceding),
            ast::WindowFrameBound::Following(None) => Ok(WindowFrameBoundSpec::UnboundedFollowing),
            ast::WindowFrameBound::Preceding(Some(e)) => {
                if units == WindowFrameUnits::Range {
                    return Err(Error::SqlPlan(
                        "RANGE window frames with numeric/interval offsets are scheduled for Phase 7"
                            .into(),
                    ));
                }
                let bound = bind_expr_no_scope(e)?;
                let val = eval_expr(&bound, &[], &[])?;
                let n = match coerce_value(val, DataType::Int64)? {
                    Value::Int64(n) if n >= 0 => n as u64,
                    _ => {
                        return Err(Error::SqlPlan(
                            "window frame PRECEDING offset must be a non-negative integer".into(),
                        ));
                    }
                };
                Ok(WindowFrameBoundSpec::Preceding(n))
            }
            ast::WindowFrameBound::Following(Some(e)) => {
                if units == WindowFrameUnits::Range {
                    return Err(Error::SqlPlan(
                        "RANGE window frames with numeric/interval offsets are scheduled for Phase 7"
                            .into(),
                    ));
                }
                let bound = bind_expr_no_scope(e)?;
                let val = eval_expr(&bound, &[], &[])?;
                let n = match coerce_value(val, DataType::Int64)? {
                    Value::Int64(n) if n >= 0 => n as u64,
                    _ => {
                        return Err(Error::SqlPlan(
                            "window frame FOLLOWING offset must be a non-negative integer".into(),
                        ));
                    }
                };
                Ok(WindowFrameBoundSpec::Following(n))
            }
        }
    };

    let start = parse_bound(&wf.start_bound)?;
    let end = match &wf.end_bound {
        Some(eb) => parse_bound(eb)?,
        None => WindowFrameBoundSpec::CurrentRow,
    };

    if start == WindowFrameBoundSpec::UnboundedFollowing {
        return Err(Error::SqlPlan(
            "window frame start cannot be UNBOUNDED FOLLOWING".into(),
        ));
    }
    if end == WindowFrameBoundSpec::UnboundedPreceding {
        return Err(Error::SqlPlan(
            "window frame end cannot be UNBOUNDED PRECEDING".into(),
        ));
    }
    if matches!(
        (start, end),
        (
            WindowFrameBoundSpec::CurrentRow,
            WindowFrameBoundSpec::Preceding(_)
        ) | (
            WindowFrameBoundSpec::Following(_),
            WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::CurrentRow
        )
    ) {
        return Err(Error::SqlPlan("invalid window frame bounds".into()));
    }

    Ok(WindowFrameSpec { units, start, end })
}

fn resolve_window_kind_and_type(
    name: &str,
    has_wildcard: bool,
    args: &[HirExpr],
) -> Result<(WindowFuncKind, DataType, bool)> {
    match name {
        "row_number" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("ROW_NUMBER() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::RowNumber, DataType::Int64, false))
        }
        "rank" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("RANK() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::Rank, DataType::Int64, false))
        }
        "dense_rank" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("DENSE_RANK() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::DenseRank, DataType::Int64, false))
        }
        "lag" => {
            if !(1..=3).contains(&args.len()) || has_wildcard {
                return Err(Error::SqlPlan("LAG expects 1 to 3 arguments".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Lag, ty, true))
        }
        "lead" => {
            if !(1..=3).contains(&args.len()) || has_wildcard {
                return Err(Error::SqlPlan("LEAD expects 1 to 3 arguments".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Lead, ty, true))
        }
        "first_value" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan("FIRST_VALUE expects 1 argument".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::FirstValue, ty, true))
        }
        "last_value" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan("LAST_VALUE expects 1 argument".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::LastValue, ty, true))
        }
        "count" => {
            if has_wildcard {
                Ok((WindowFuncKind::CountStar, DataType::Int64, false))
            } else if args.len() == 1 {
                Ok((WindowFuncKind::Count, DataType::Int64, false))
            } else {
                Err(Error::SqlPlan(
                    "COUNT window function expects 1 argument".into(),
                ))
            }
        }
        "sum" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "SUM window function expects 1 argument".into(),
                ));
            }
            let ty = match args[0].inferred_type() {
                Some(DataType::Float32 | DataType::Float64) => DataType::Float64,
                Some(DataType::UInt64) => DataType::UInt64,
                _ => DataType::Int64,
            };
            Ok((WindowFuncKind::Sum, ty, true))
        }
        "avg" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "AVG window function expects 1 argument".into(),
                ));
            }
            Ok((WindowFuncKind::Avg, DataType::Float64, true))
        }
        "min" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "MIN window function expects 1 argument".into(),
                ));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Min, ty, true))
        }
        "max" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "MAX window function expects 1 argument".into(),
                ));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Max, ty, true))
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported window function '{other}'"
        ))),
    }
}

fn extract_window_spec(f: &ast::Function) -> Result<&ast::WindowSpec> {
    if f.filter.is_some() {
        return Err(Error::SqlPlan(
            "window FILTER (WHERE ...) is not supported".into(),
        ));
    }
    if f.null_treatment.is_some() {
        return Err(Error::SqlPlan(
            "IGNORE/RESPECT NULLS in window functions is not supported".into(),
        ));
    }
    match f.over.as_ref() {
        Some(ast::WindowType::WindowSpec(spec)) => {
            if spec.window_name.is_some() {
                return Err(Error::SqlPlan(
                    "named WINDOW references are not yet supported".into(),
                ));
            }
            Ok(spec)
        }
        Some(ast::WindowType::NamedWindow(_)) => Err(Error::SqlPlan(
            "named WINDOW definitions are not yet supported".into(),
        )),
        None => unreachable!(),
    }
}

fn extract_window_raw_args(f: &ast::Function) -> Result<(bool, Vec<AstExpr>)> {
    let ast::FunctionArguments::List(list) = &f.args else {
        return Ok((false, Vec::new()));
    };
    if matches!(
        list.duplicate_treatment,
        Some(ast::DuplicateTreatment::Distinct)
    ) {
        return Err(Error::SqlPlan(
            "DISTINCT is not supported inside window functions".into(),
        ));
    }
    let mut has_wildcard = false;
    let mut exprs = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
                has_wildcard = true;
            }
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                exprs.push(e.clone());
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported window function argument: {other}"
                )));
            }
        }
    }
    Ok((has_wildcard, exprs))
}

fn bind_window_function(
    ctx: &mut BinderCtx<'_>,
    f: &ast::Function,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
) -> Result<HirExpr> {
    let spec = extract_window_spec(f)?;
    let name = normalize_object_name(&f.name)?;
    let (has_wildcard, raw_args) = extract_window_raw_args(f)?;
    let mut args = Vec::with_capacity(raw_args.len());
    for a in &raw_args {
        args.push(bind_hir_expr(
            ctx,
            a,
            scope,
            outer_scopes,
            ExprFlags::FILTER,
        )?);
    }
    let (func, output_type, nullable) = resolve_window_kind_and_type(&name, has_wildcard, &args)?;
    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        partition_by.push(bind_hir_expr(
            ctx,
            p,
            scope,
            outer_scopes,
            ExprFlags::FILTER,
        )?);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for o in &spec.order_by {
        let asc = !matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = o.options.nulls_first.unwrap_or(!asc);
        order_by.push(HirOrderBy {
            expr: bind_hir_expr(ctx, &o.expr, scope, outer_scopes, ExprFlags::FILTER)?,
            asc,
            nulls_first,
        });
    }
    let frame = bind_window_frame(spec.window_frame.as_ref(), !order_by.is_empty())?;
    Ok(HirExpr::Window(Box::new(HirWindowExpr {
        func,
        args,
        partition_by,
        order_by,
        frame,
        output_type,
        nullable,
    })))
}

fn bind_window_function_post_agg(
    ctx: &mut BinderCtx<'_>,
    f: &ast::Function,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
) -> Result<HirExpr> {
    let spec = extract_window_spec(f)?;
    let name = normalize_object_name(&f.name)?;
    let (has_wildcard, raw_args) = extract_window_raw_args(f)?;
    let mut args = Vec::with_capacity(raw_args.len());
    for a in &raw_args {
        args.push(bind_post_agg_expr(
            ctx,
            a,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            false,
        )?);
    }
    let (func, output_type, nullable) = resolve_window_kind_and_type(&name, has_wildcard, &args)?;
    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        partition_by.push(bind_post_agg_expr(
            ctx,
            p,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            false,
        )?);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for o in &spec.order_by {
        let asc = !matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = o.options.nulls_first.unwrap_or(!asc);
        order_by.push(HirOrderBy {
            expr: bind_post_agg_expr(
                ctx,
                &o.expr,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                false,
            )?,
            asc,
            nulls_first,
        });
    }
    let frame = bind_window_frame(spec.window_frame.as_ref(), !order_by.is_empty())?;
    Ok(HirExpr::Window(Box::new(HirWindowExpr {
        func,
        args,
        partition_by,
        order_by,
        frame,
        output_type,
        nullable,
    })))
}

const MAX_EXPR_DEPTH: usize = 128;
const MAX_EXPR_NODES: usize = 8192;

/// Maximum *relational nesting* depth of a query: one unit per derived table, parenthesized
/// subquery, CTE, or nested join along a path from the root.
///
/// Binding a relation recurses (`bind_query_ctx` -> `bind_set_expr` -> `bind_select` ->
/// `bind_table_factor_query` -> ...), and so does every later stage that walks the result
/// (`lower::lower_query`, `PlanGraph::topological_order`, `planner::lower_node_uncached`, and
/// pipeline construction). Without a budget, a deep enough relation aborts the whole process on
/// a stack overflow instead of returning an error.
///
/// Budgeted separately from [`MAX_SET_OP_BRANCHES`] because the two cost very different amounts
/// of stack per level, and a single counter would have to cap the cheap dimension at the
/// expensive one's limit.
///
/// Calibrated by measurement, not from a per-level cost model, because **stack usage here is not
/// monotonic in nesting depth**. Sweeping nesting depth x set-op branches through a full
/// `SqlSession::execute` on a 2 MiB stack (Rust's default for a spawned thread; the main thread
/// gets 8 MiB) found a sharp, fully deterministic spike at *exactly* 20 nesting levels combined
/// with >= 2 set-op branches -- it overflowed 5/5 runs while 19 and 21 levels passed 5/5, for
/// every branch count tried, and it disappears with a 64 MiB stack. The cause is not a
/// hard-coded threshold in the optimizer (searched) and remains unexplained; it is tracked as a
/// defect in its own right. Because depth therefore cannot *prove* a stack bound, this budget
/// sits four levels below that spike rather than just under it.
const MAX_RELATION_NESTING_DEPTH: usize = 16;

/// Maximum number of branches in one set-operation chain (`A UNION ALL B UNION ALL ...`) along
/// a path.
///
/// This is the only shape that is unbounded without a budget here: sqlparser parses a flat
/// chain in a loop rather than recursively, so its own recursion counter never trips and a
/// 5000-branch chain used to abort the process. Nested derived tables and nested
/// `IN (SELECT ...)` are already rejected by that counter (at depth ~24 and ~40).
///
/// A set-op branch is far cheaper than a nesting level, so it gets its own, much larger budget.
/// Measured on a 2 MiB stack: a chain alone is safe to 36 branches and aborts at 37; combined
/// with the full [`MAX_RELATION_NESTING_DEPTH`] it is safe to 35 and aborts at 36. 32 leaves
/// four branches of headroom in that worst combination (verified 5/5 at 16 x 32) while keeping
/// ordinary SQL -- a union over two dozen monthly or regional partition tables -- working.
const MAX_SET_OP_BRANCHES: usize = 32;

/// One node of the relational AST, for the iterative [`check_ast_query_budget`] walk.
enum RelRef<'a> {
    Query(&'a ast::Query),
    SetExpr(&'a ast::SetExpr),
    Factor(&'a ast::TableFactor),
    Joins(&'a ast::TableWithJoins),
}

/// Iteratively validate relational nesting depth and set-operation chain length before binding,
/// so a deeply nested relation returns `Err(Error::SqlPlan)` instead of aborting the process on
/// a stack overflow.
///
/// Called once from [`bind_query`] -- the outermost, non-recursive entry point -- so the walk is
/// a single `O(nodes)` pass rather than one per nesting level.
///
/// Both counters accumulate along a path and are never reset at a query-block boundary,
/// because the frames really do stack up: a 31-branch chain whose branch contains 16 levels of
/// nesting wrapping another 31-branch chain puts all of it on one stack. Carrying the counters
/// **per path** is what keeps that honest without over-restricting siblings -- a derived table
/// beside a union chain (`FROM (a UNION b), (SELECT ...)`) never sees that chain's branch count,
/// while one nested *inside* a branch does.
///
/// Subqueries in *expression* position (`IN (SELECT ...)`, `EXISTS (...)`, a scalar
/// `(SELECT ...)`) are deliberately not crossed into: sqlparser's own recursion counter rejects
/// those shapes well below these budgets, and both were measured safe to that cap on a 2 MiB
/// stack. Only the relational spine needs bounding here.
fn check_ast_query_budget(root: &ast::Query) -> Result<()> {
    // (node, relational nesting depth, set-operation branches seen on this path)
    let mut stack: Vec<(RelRef<'_>, usize, usize)> = vec![(RelRef::Query(root), 0, 1)];

    while let Some((node, nesting, branches)) = stack.pop() {
        if nesting > MAX_RELATION_NESTING_DEPTH {
            return Err(Error::SqlPlan("query nesting too deep".into()));
        }
        if branches > MAX_SET_OP_BRANCHES {
            return Err(Error::SqlPlan("set operation chain too long".into()));
        }
        match node {
            RelRef::Query(query) => {
                if let Some(with) = &query.with {
                    for cte in &with.cte_tables {
                        stack.push((RelRef::Query(&cte.query), nesting + 1, branches));
                    }
                }
                stack.push((RelRef::SetExpr(&query.body), nesting, branches));
            }
            RelRef::SetExpr(set_expr) => match set_expr {
                ast::SetExpr::SetOperation { left, right, .. } => {
                    // A left-nested chain of N branches has N - 1 `SetOperation` nodes on its
                    // leftmost path, so counting one branch per node (plus the 1 the walk
                    // starts with) makes `branches` the real branch count.
                    stack.push((RelRef::SetExpr(right), nesting, branches + 1));
                    stack.push((RelRef::SetExpr(left), nesting, branches + 1));
                }
                ast::SetExpr::Query(inner) => {
                    stack.push((RelRef::Query(inner), nesting + 1, branches));
                }
                ast::SetExpr::Select(select) => {
                    for twj in &select.from {
                        stack.push((RelRef::Joins(twj), nesting, branches));
                    }
                }
                ast::SetExpr::Values(_)
                | ast::SetExpr::Insert(_)
                | ast::SetExpr::Update(_)
                | ast::SetExpr::Delete(_)
                | ast::SetExpr::Merge(_)
                | ast::SetExpr::Table(_) => {}
            },
            RelRef::Joins(twj) => {
                stack.push((RelRef::Factor(&twj.relation), nesting, branches));
                for join in &twj.joins {
                    stack.push((RelRef::Factor(&join.relation), nesting, branches));
                }
            }
            RelRef::Factor(factor) => match factor {
                ast::TableFactor::Derived { subquery, .. } => {
                    stack.push((RelRef::Query(subquery), nesting + 1, branches));
                }
                ast::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => {
                    stack.push((RelRef::Joins(table_with_joins), nesting + 1, branches));
                }
                _ => {}
            },
        }
    }

    Ok(())
}

/// Iteratively validate AST expression nesting depth and total node complexity before
/// binding so adversarial queries return `Err(Error::SqlPlan)` instead of overflowing the stack.
///
/// Flat chains of the same `AND` / `OR` operator do not increment nesting depth (they are
/// unwound iteratively and folded into balanced trees), while all other nesting increments depth.
fn check_ast_expr_budget(root: &AstExpr) -> Result<()> {
    let mut stack: Vec<(&AstExpr, usize)> = vec![(root, 0)];
    let mut node_count: usize = 0;

    while let Some((expr, depth)) = stack.pop() {
        node_count += 1;
        if node_count > MAX_EXPR_NODES {
            return Err(Error::SqlPlan(
                "expression complexity limit exceeded".into(),
            ));
        }
        if depth > MAX_EXPR_DEPTH {
            return Err(Error::SqlPlan("expression nesting too deep".into()));
        }

        match expr {
            AstExpr::BinaryOp { left, op, right }
                if matches!(op, ast::BinaryOperator::And | ast::BinaryOperator::Or) =>
            {
                let left_depth = if matches!(
                    left.as_ref(),
                    AstExpr::BinaryOp { op: lop, .. } if lop == op
                ) {
                    depth
                } else {
                    depth + 1
                };
                let right_depth = if matches!(
                    right.as_ref(),
                    AstExpr::BinaryOp { op: rop, .. } if rop == op
                ) {
                    depth
                } else {
                    depth + 1
                };
                stack.push((right, right_depth));
                stack.push((left, left_depth));
            }
            AstExpr::BinaryOp { left, right, .. }
            | AstExpr::IsDistinctFrom(left, right)
            | AstExpr::IsNotDistinctFrom(left, right) => {
                stack.push((right, depth + 1));
                stack.push((left, depth + 1));
            }
            AstExpr::Nested(inner)
            | AstExpr::UnaryOp { expr: inner, .. }
            | AstExpr::IsNull(inner)
            | AstExpr::IsNotNull(inner)
            | AstExpr::Cast { expr: inner, .. } => {
                stack.push((inner, depth + 1));
            }
            AstExpr::Between {
                expr, low, high, ..
            } => {
                stack.push((high, depth + 1));
                stack.push((low, depth + 1));
                stack.push((expr, depth + 1));
            }
            AstExpr::In { expr, target, .. } => {
                if let ast::InTarget::List(list) = target {
                    for item in list {
                        stack.push((item, depth + 1));
                    }
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Like { expr, pattern, .. } | AstExpr::ILike { expr, pattern, .. } => {
                stack.push((pattern, depth + 1));
                stack.push((expr, depth + 1));
            }
            AstExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(el) = else_result {
                    stack.push((el, depth + 1));
                }
                for cw in conditions {
                    stack.push((&cw.result, depth + 1));
                    stack.push((&cw.condition, depth + 1));
                }
                if let Some(op) = operand {
                    stack.push((op, depth + 1));
                }
            }
            AstExpr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                if let Some(f) = substring_for {
                    stack.push((f, depth + 1));
                }
                if let Some(f) = substring_from {
                    stack.push((f, depth + 1));
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                if let Some(chars) = trim_characters {
                    for c in chars {
                        stack.push((c, depth + 1));
                    }
                }
                if let Some(w) = trim_what {
                    stack.push((w, depth + 1));
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Function(f) => {
                if let ast::FunctionArguments::List(list) = &f.args {
                    for arg in &list.args {
                        match arg {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push((e, depth + 1)),
                            _ => {}
                        }
                    }
                }
                if let Some(ast::WindowType::WindowSpec(spec)) = &f.over {
                    for p in &spec.partition_by {
                        stack.push((p, depth + 1));
                    }
                    for o in &spec.order_by {
                        stack.push((&o.expr, depth + 1));
                    }
                }
            }
            _ => {}
        }
    }

    Ok(())
}

/// Iteratively collect all contiguous operands of an `AstExpr::BinaryOp` with `target`
/// (`And` / `Or`) in exact left-to-right order.
fn collect_ast_chain<'a>(
    left: &'a AstExpr,
    right: &'a AstExpr,
    target: &ast::BinaryOperator,
) -> Vec<&'a AstExpr> {
    let mut out = Vec::new();
    let mut stack = vec![right, left];
    while let Some(cur) = stack.pop() {
        if let AstExpr::BinaryOp { left, op, right } = cur
            && op == target
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(cur);
        }
    }
    out
}

fn bind_expr_no_scope(expr: &AstExpr) -> Result<BoundExpr> {
    bind_scalar_expr(expr, &Scope::empty())
}

fn bind_scalar_expr(expr: &AstExpr, scope: &Scope<'_>) -> Result<BoundExpr> {
    check_ast_expr_budget(expr)?;
    let mut no_ctx = None;
    let hir = bind_hir_expr_inner(&mut no_ctx, expr, scope, &[], ExprFlags::SCALAR_ONLY)?;
    hir.to_bound_expr()
}

fn bind_hir_expr(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    check_ast_expr_budget(expr)?;
    let mut opt_ctx = Some(ctx);
    bind_hir_expr_inner(&mut opt_ctx, expr, scope, outer_scopes, flags)
}

fn bind_hir_expr_inner(
    ctx: &mut Option<&mut BinderCtx<'_>>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    match expr {
        AstExpr::Identifier(ident) => {
            let name = normalize_ident(ident);
            let (depth, index, col) = resolve_unqualified_chain(scope, outer_scopes, &name)?;
            Ok(HirExpr::ColumnRef {
                depth,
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
            let (depth, index, col) =
                resolve_qualified_chain(scope, outer_scopes, &qual, &col_name)?;
            Ok(HirExpr::ColumnRef {
                depth,
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            })
        }
        AstExpr::Value(vs) => bind_literal_value_hir(&vs.value),
        AstExpr::TypedString(ts) => {
            let target = sql_data_type_to_fdb(&ts.data_type)?;
            let raw = match &ts.value.value {
                AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => s.clone(),
                other => other.to_string(),
            };
            Ok(HirExpr::Literal(coerce_value(Value::VarChar(raw), target)?))
        }
        AstExpr::Nested(inner) => bind_hir_expr_inner(ctx, inner, scope, outer_scopes, flags),
        AstExpr::UnaryOp { op, expr } => Ok(HirExpr::Unary {
            op: map_unary_op(op)?,
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
        }),
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let mapped = map_binary_op(op)?;
            let chain = collect_ast_chain(left, right, op);
            let mut bound_items = Vec::with_capacity(chain.len());
            for item in chain {
                bound_items.push(bind_hir_expr_inner(ctx, item, scope, outer_scopes, flags)?);
            }
            Ok(fold_balanced_hir(bound_items, mapped))
        }
        AstExpr::BinaryOp { left, op, right } => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, left, scope, outer_scopes, flags)?),
            op: map_binary_op(op)?,
            right: Box::new(bind_hir_expr_inner(ctx, right, scope, outer_scopes, flags)?),
        }),
        AstExpr::IsNull(e) => Ok(HirExpr::IsNull(Box::new(bind_hir_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            flags,
        )?))),
        AstExpr::IsNotNull(e) => Ok(HirExpr::IsNotNull(Box::new(bind_hir_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            flags,
        )?))),
        AstExpr::IsDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, l, scope, outer_scopes, flags)?),
            op: BinaryOp::IsDistinctFrom,
            right: Box::new(bind_hir_expr_inner(ctx, r, scope, outer_scopes, flags)?),
        }),
        AstExpr::IsNotDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, l, scope, outer_scopes, flags)?),
            op: BinaryOp::IsNotDistinctFrom,
            right: Box::new(bind_hir_expr_inner(ctx, r, scope, outer_scopes, flags)?),
        }),
        AstExpr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(HirExpr::Between {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            low: Box::new(bind_hir_expr_inner(ctx, low, scope, outer_scopes, flags)?),
            high: Box::new(bind_hir_expr_inner(ctx, high, scope, outer_scopes, flags)?),
            negated: *negated,
        }),
        AstExpr::In {
            expr,
            target,
            negated,
            ..
        } => match target {
            ast::InTarget::List(list) => {
                let lhs = bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?;
                let mut bound_list = Vec::with_capacity(list.len());
                for item in list {
                    bound_list.push(bind_hir_expr_inner(ctx, item, scope, outer_scopes, flags)?);
                }
                Ok(HirExpr::InList {
                    expr: Box::new(lhs),
                    list: bound_list,
                    negated: *negated,
                })
            }
            ast::InTarget::Subquery(sub) => {
                if !flags.allow_subqueries {
                    return Err(Error::SqlPlan(format!(
                        "IN (subquery) is not allowed in {}",
                        flags.subquery_context
                    )));
                }
                let lhs = bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?;
                let binder_ctx = ctx
                    .as_deref_mut()
                    .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(scope);
                let bound_sub = bind_query_ctx(binder_ctx, (**sub).clone(), &child_outers)?;
                if bound_sub.output_columns.len() != 1 {
                    return Err(Error::SqlPlan(format!(
                        "IN subquery must return exactly 1 column, got {}",
                        bound_sub.output_columns.len()
                    )));
                }
                Ok(HirExpr::InSubquery {
                    expr: Box::new(lhs),
                    subquery: Box::new(bound_sub),
                    negated: *negated,
                })
            }
            other => Err(Error::SqlPlan(format!("unsupported IN target: {other}"))),
        },
        AstExpr::Exists { subquery, negated } => {
            if !flags.allow_subqueries {
                return Err(Error::SqlPlan(format!(
                    "EXISTS (subquery) is not allowed in {}",
                    flags.subquery_context
                )));
            }
            let binder_ctx = ctx
                .as_deref_mut()
                .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let bound_sub = bind_query_ctx(binder_ctx, (**subquery).clone(), &child_outers)?;
            Ok(HirExpr::Exists {
                subquery: Box::new(bound_sub),
                negated: *negated,
            })
        }
        AstExpr::Subquery(sub) => {
            if !flags.allow_subqueries {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery is not allowed in {}",
                    flags.subquery_context
                )));
            }
            let binder_ctx = ctx
                .as_deref_mut()
                .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let bound_sub = bind_query_ctx(binder_ctx, (**sub).clone(), &child_outers)?;
            if bound_sub.output_columns.len() != 1 {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery must return exactly 1 column, got {}",
                    bound_sub.output_columns.len()
                )));
            }
            Ok(HirExpr::ScalarSubquery(Box::new(bound_sub)))
        }
        AstExpr::Like {
            negated,
            expr,
            pattern,
            ..
        } => Ok(HirExpr::Like {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            pattern: Box::new(bind_hir_expr_inner(
                ctx,
                pattern,
                scope,
                outer_scopes,
                flags,
            )?),
            negated: *negated,
            case_insensitive: false,
        }),
        AstExpr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => Ok(HirExpr::Like {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            pattern: Box::new(bind_hir_expr_inner(
                ctx,
                pattern,
                scope,
                outer_scopes,
                flags,
            )?),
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
                .map(|o| bind_hir_expr_inner(ctx, o, scope, outer_scopes, flags).map(Box::new))
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_hir_expr_inner(ctx, &cw.condition, scope, outer_scopes, flags)?,
                    bind_hir_expr_inner(ctx, &cw.result, scope, outer_scopes, flags)?,
                ));
            }
            let el = else_result
                .as_ref()
                .map(|e| bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags).map(Box::new))
                .transpose()?;
            Ok(HirExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Cast {
            expr, data_type, ..
        } => Ok(HirExpr::Cast {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            target: sql_data_type_to_fdb(data_type)?,
        }),
        AstExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut args = vec![bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?];
            let from = substring_from
                .as_ref()
                .map(|e| bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags))
                .transpose()?
                .unwrap_or(HirExpr::Literal(Value::Int64(1)));
            args.push(from);
            if let Some(len) = substring_for {
                args.push(bind_hir_expr_inner(ctx, len, scope, outer_scopes, flags)?);
            }
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args,
            })
        }
        AstExpr::Trim { expr, .. } => Ok(HirExpr::ScalarFunc {
            func: ScalarFunc::Trim,
            args: vec![bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?],
        }),
        AstExpr::Function(f) => {
            if f.over.is_some() {
                if !flags.allow_windows {
                    return Err(Error::SqlPlan(
                        "window functions are only allowed in SELECT and ORDER BY".into(),
                    ));
                }
                let binder_ctx = ctx
                    .as_deref_mut()
                    .ok_or_else(|| Error::SqlPlan("window function not allowed here".into()))?;
                return bind_window_function(binder_ctx, f, scope, outer_scopes);
            }
            let func = resolve_scalar_func(f)?;
            let raw_args = extract_function_args(&f.args)?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_hir_expr_inner(ctx, &a, scope, outer_scopes, flags)?);
            }
            validate_scalar_arity(func, args.len())?;
            Ok(HirExpr::ScalarFunc { func, args })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL expression: {other}"
        ))),
    }
}

fn bind_literal_value_hir(v: &AstValue) -> Result<HirExpr> {
    match v {
        AstValue::Null => Ok(HirExpr::Literal(Value::Null)),
        AstValue::Boolean(b) => Ok(HirExpr::Literal(Value::Bool(*b))),
        AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => {
            Ok(HirExpr::Literal(Value::VarChar(s.clone())))
        }
        AstValue::HexStringLiteral(h) => {
            let bytes = decode_hex_bytes(h)?;
            Ok(HirExpr::Literal(Value::VarBytes(bytes)))
        }
        AstValue::Number(s, _) => {
            if let Ok(i) = s.parse::<i64>() {
                Ok(HirExpr::Literal(Value::Int64(i)))
            } else if let Ok(u) = s.parse::<u64>() {
                Ok(HirExpr::Literal(Value::UInt64(u)))
            } else if let Ok(f) = s.parse::<f64>() {
                Ok(HirExpr::Literal(Value::Float64(f)))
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
            Ok(HirExpr::Param { index: idx })
        }
        other => Err(Error::SqlPlan(format!("unsupported SQL literal: {other}"))),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    let s = hex
        .strip_prefix("0x")
        .or_else(|| hex.strip_prefix("0X"))
        .unwrap_or(hex);
    if !s.is_ascii() {
        return Err(Error::SqlParse(format!("invalid hex literal '{hex}'")));
    }
    if !s.len().is_multiple_of(2) {
        return Err(Error::SqlParse(format!(
            "hex literal '{hex}' must have an even number of digits"
        )));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for pair in s.as_bytes().chunks_exact(2) {
        let pair_str = std::str::from_utf8(pair)
            .map_err(|_| Error::SqlParse(format!("invalid hex literal '{hex}'")))?;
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
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let parts: Vec<String> = collect_ast_chain(left, right, op)
                .into_iter()
                .map(ToString::to_string)
                .collect();
            parts.join(&format!(" {op} "))
        }
        other => other.to_string(),
    }
}
