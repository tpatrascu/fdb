use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::*;
use crate::sql::ir::MirExpr;
use crate::types::OrdValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CteId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFuncKind {
    /// `generate_series(start, stop [, step]) [WITH ORDINALITY]`:
    /// integer (`Int32` | `Int64` | `UInt64`) or `Timestamp` with a `Duration` step.
    GenerateSeries {
        elem_type: DataType,
        with_ordinality: bool,
    },
    /// `unnest(a1 [, a2 ...]) [WITH ORDINALITY]`:
    /// peels one outer dimension from each array argument, zip-padding shorter arrays with NULL.
    Unnest { with_ordinality: bool },
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSource {
    Table(TableId),
    View {
        registration_id: u64,
    },
    Cte(CteId),
    RecursiveSelf(CteId),
    RecursiveState(CteId),
    Derived(Box<BoundQuery>),
    TableFunc {
        kind: TableFuncKind,
        args: Vec<HirExpr>,
    },
    /// What a user reads of a table or view (UP-9), always a
    /// [`RelNode::Boundary`](crate::sql::ir::RelNode::Boundary).
    Restricted(Box<RestrictedRelation>),
}

impl BoundSource {
    /// The query of a derived table or an ordinary view.
    pub(crate) fn derived_query(&self) -> Option<&BoundQuery> {
        match self {
            Self::Derived(query) => Some(query),
            Self::Restricted(restricted) => match &restricted.relation.source {
                Self::Derived(query) => Some(query),
                _ => None,
            },
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RestrictedRelation {
    /// The table or view as the host reads it. It refers to nothing outside.
    pub relation: BoundRelation,
    /// The positions in `relation` of the columns that the user reads.
    #[doc(hidden)]
    pub columns: Vec<usize>,
    /// Only rows for which this is `TRUE`. `ColId(i)` is column `i` of `relation`.
    #[doc(hidden)]
    pub condition: Option<Arc<MirExpr>>,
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
    /// Lower a derived relation below a [`RelNode::Boundary`](crate::sql::ir::RelNode::Boundary),
    /// because it hides rows from the statement that reads it.
    pub boundary: bool,
}

impl BoundRelation {
    /// Scope slots and columns that `SELECT *` shows.
    #[doc(hidden)]
    pub fn user_slots(&self) -> impl Iterator<Item = (usize, &ScopeColumn)> {
        (self.columns.iter().enumerate())
            .filter(|(_, c)| !c.is_system && !c.hidden)
            .map(|(i, c)| (self.offset + i, c))
    }

    /// Returns `true` if `qualifier` matches this relation's visible SQL qualifier.
    ///
    /// In SQL, an explicit table alias hides the underlying base table/CTE/view name,
    /// while an un-aliased table/CTE/view uses its own name as `alias`. Un-aliased
    /// derived tables have an empty `alias` and cannot be referenced by a qualifier.
    #[doc(hidden)]
    pub fn matches_qualifier(&self, qualifier: &str) -> bool {
        !self.alias.is_empty() && self.alias == qualifier
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScopeColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub is_system: bool,
    /// Set for a column of the target of a write that the user may not read. No name leads to it, but
    /// it keeps its slot.
    pub hidden: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Full,
    Semi,
    Anti,
    Cross,
    Single,
    Mark { is_in: bool },
    Asof,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundAsofMatch {
    pub left_ts: HirExpr,
    pub right_ts: HirExpr,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundJoin {
    pub kind: JoinKind,
    /// True when originally written as `RIGHT [OUTER] JOIN` (normalized during IR lowering by
    /// swapping inputs into `JoinKind::Left` while preserving `SELECT *` column order).
    pub right_outer: bool,
    /// True when the right relation was bound with preceding `FROM` relations in scope as
    /// `depth = 1` (explicit `LATERAL` derived table/function or implicit lateral table function).
    pub is_lateral: bool,
    pub right: BoundRelation,
    pub on: Option<HirExpr>,
    pub asof_match: Option<BoundAsofMatch>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundFrom {
    pub base: BoundRelation,
    pub joins: Vec<BoundJoin>,
    /// Columns merged by `USING` or `NATURAL` joins.
    pub merged: Vec<MergedColumn>,
    /// `SELECT *` order, set once a join has merged columns. Otherwise relation order applies.
    pub star: Option<Vec<StarItem>>,
}

/// A join column that `USING` or `NATURAL` merged into one unqualified name.
#[derive(Debug, Clone, PartialEq)]
pub struct MergedColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    /// Slots whose first non-NULL value is the merged value. Only `FULL` joins need several.
    pub sources: Vec<(usize, DataType)>,
    /// Every slot the merge hides from unqualified lookup and `SELECT *`.
    pub hides: Vec<usize>,
}

impl MergedColumn {
    pub(crate) fn value(&self, depth: usize) -> HirExpr {
        let mut parts: Vec<HirExpr> = self
            .sources
            .iter()
            .map(|&(index, data_type)| {
                let col = HirExpr::ColumnRef {
                    depth,
                    index,
                    name: self.name.clone(),
                    data_type,
                };
                if data_type == self.data_type {
                    col
                } else {
                    HirExpr::Cast {
                        expr: Box::new(col),
                        target: self.data_type,
                    }
                }
            })
            .collect();
        if parts.len() == 1 {
            return parts.pop().unwrap();
        }
        HirExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: parts,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StarItem {
    Slot(usize),
    /// Position in [`BoundFrom::merged`].
    Merged(usize),
}

impl BoundFrom {
    #[doc(hidden)]
    pub fn new(base: BoundRelation) -> Self {
        Self {
            base,
            joins: Vec::new(),
            merged: Vec::new(),
            star: None,
        }
    }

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
    ArgMin,
    ArgMax,
    ArrayAgg,
    StringAgg,
    /// `BIT_AND(x)` over `INT`, `BIGINT` or `UINT64`.
    BitAnd,
    /// `BIT_OR(x)`.
    BitOr,
    /// `BIT_XOR(x)`.
    BitXor,
    /// `VAR_POP`, `VAR_SAMP` and, with `sqrt`, `STDDEV_POP`, `STDDEV_SAMP`.
    Variance {
        sample: bool,
        sqrt: bool,
    },
    /// `MODE() WITHIN GROUP (ORDER BY x)`. Among equally frequent values the first one in the
    /// `ORDER BY` direction wins.
    Mode,
}

impl AggKind {
    /// SQL name of an aggregate without an incremental form, which views reject.
    pub(crate) fn batch_only_name(self) -> Option<&'static str> {
        match self {
            Self::Mode => Some("MODE"),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundAggregate {
    pub kind: AggKind,
    pub args: Vec<BoundExpr>,
    pub filter: Option<BoundExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HirAggregate {
    pub kind: AggKind,
    pub args: Vec<HirExpr>,
    pub filter: Option<HirExpr>,
    pub distinct: bool,
    pub order_by: Vec<HirOrderBy>,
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
    /// `NTH_VALUE(x, n)`: `x` at the `n`th row of the frame, or NULL.
    NthValue,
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
    /// RANGE with fixed-duration offsets over one TIMESTAMP.
    RangeMicros,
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
#[derive(Debug, Clone)]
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
        /// Only known if it was declared, see [`bind_parameterized_definition`].
        data_type: Option<DataType>,
    },
    Literal(Value),
    /// Fixed duration literal in microseconds (distinct from plain `BIGINT` until lowered).
    Duration(i64),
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
    Udf {
        func: crate::exec::udf::UdfCall,
        args: Vec<HirExpr>,
    },
    ScalarSubquery(Box<BoundQuery>),
    Exists {
        subquery: Box<BoundQuery>,
        negated: bool,
    },
    /// `exprs op ANY (subquery)`, or its negation. `IN` is `= ANY`, and `x op ALL (q)` is bound
    /// as `NOT (x inverse-op ANY (q))`. Several `exprs` form a row compared column by column.
    InSubquery {
        exprs: Vec<HirExpr>,
        op: BinaryOp,
        subquery: Box<BoundQuery>,
        negated: bool,
    },
    Window(Box<HirWindowExpr>),
}

/// Literals are compared like the comparisons of SQL do it, as for [`MirExpr`]: `0.0` is another one
/// than `-0.0`, and NaN is equal to itself. Otherwise two aggregates of the two zeros would be one,
/// and an expression with NaN would not be found in `GROUP BY`.
impl PartialEq for HirExpr {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::ColumnRef {
                    depth,
                    index,
                    name,
                    data_type,
                },
                Self::ColumnRef {
                    depth: d,
                    index: i,
                    name: n,
                    data_type: t,
                },
            ) => depth == d && index == i && name == n && data_type == t,
            (
                Self::Param { index, data_type },
                Self::Param {
                    index: i,
                    data_type: t,
                },
            ) => index == i && data_type == t,
            (Self::Literal(a), Self::Literal(b)) => is_same_literal(a, b),
            (Self::Duration(a), Self::Duration(b)) => a == b,
            (Self::Unary { op, expr }, Self::Unary { op: o, expr: e }) => op == o && expr == e,
            (
                Self::Binary { left, op, right },
                Self::Binary {
                    left: l,
                    op: o,
                    right: r,
                },
            ) => op == o && left == l && right == r,
            (Self::IsNull(a), Self::IsNull(b)) | (Self::IsNotNull(a), Self::IsNotNull(b)) => a == b,
            (
                Self::Between {
                    expr,
                    low,
                    high,
                    negated,
                },
                Self::Between {
                    expr: e,
                    low: l,
                    high: h,
                    negated: n,
                },
            ) => negated == n && expr == e && low == l && high == h,
            (
                Self::InList {
                    expr,
                    list,
                    negated,
                },
                Self::InList {
                    expr: e,
                    list: l,
                    negated: n,
                },
            ) => negated == n && expr == e && list == l,
            (
                Self::Like {
                    expr,
                    pattern,
                    negated,
                    case_insensitive,
                },
                Self::Like {
                    expr: e,
                    pattern: p,
                    negated: n,
                    case_insensitive: c,
                },
            ) => negated == n && case_insensitive == c && expr == e && pattern == p,
            (
                Self::Case {
                    operand,
                    when_then,
                    else_expr,
                },
                Self::Case {
                    operand: o,
                    when_then: w,
                    else_expr: e,
                },
            ) => operand == o && when_then == w && else_expr == e,
            (Self::Cast { expr, target }, Self::Cast { expr: e, target: t }) => {
                target == t && expr == e
            }
            (Self::ScalarFunc { func, args }, Self::ScalarFunc { func: f, args: a }) => {
                func == f && args == a
            }
            (Self::Udf { func, args }, Self::Udf { func: f, args: a }) => func == f && args == a,
            (Self::ScalarSubquery(a), Self::ScalarSubquery(b)) => a == b,
            (
                Self::Exists { subquery, negated },
                Self::Exists {
                    subquery: s,
                    negated: n,
                },
            ) => negated == n && subquery == s,
            (
                Self::InSubquery {
                    exprs,
                    op,
                    subquery,
                    negated,
                },
                Self::InSubquery {
                    exprs: e,
                    op: o,
                    subquery: s,
                    negated: n,
                },
            ) => negated == n && op == o && exprs == e && subquery == s,
            (Self::Window(a), Self::Window(b)) => a == b,
            // Without a wildcard, so that a new variant has to be added here.
            (
                Self::ColumnRef { .. }
                | Self::Param { .. }
                | Self::Literal(_)
                | Self::Duration(_)
                | Self::Unary { .. }
                | Self::Binary { .. }
                | Self::IsNull(_)
                | Self::IsNotNull(_)
                | Self::Between { .. }
                | Self::InList { .. }
                | Self::Like { .. }
                | Self::Case { .. }
                | Self::Cast { .. }
                | Self::ScalarFunc { .. }
                | Self::Udf { .. }
                | Self::ScalarSubquery(_)
                | Self::Exists { .. }
                | Self::InSubquery { .. }
                | Self::Window(_),
                _,
            ) => false,
        }
    }
}

/// Whether SQL cannot tell the two apart.
pub(super) fn is_same_literal(a: &Value, b: &Value) -> bool {
    OrdValue::cmp_value(a, b) == std::cmp::Ordering::Equal
}

/// The common type of the results of a `CASE`, `COALESCE`, `GREATEST` or `LEAST`. It looks at each
/// arm once, or nested expressions would take exponential time.
fn arms_expr_type<'a>(arms: impl Iterator<Item = &'a HirExpr>) -> Option<ExprType> {
    let arms: Vec<(&HirExpr, Option<ExprType>)> =
        arms.map(|arm| (arm, arm.inferred_expr_type())).collect();
    match unify_expr_types(arms.iter().map(|(_, ty)| *ty)) {
        Some(ExprType::Duration)
            if (arms.iter()).any(|(arm, ty)| ty.is_none() && !arm.is_known_null()) =>
        {
            None
        }
        unified => unified,
    }
}

/// Give the results of a `CASE`, `COALESCE`, `GREATEST` or `LEAST` the type `FLOAT64` if there are
/// integers and floats among them, as `UNION` and PostgreSQL do. Without it, `BIGINT` and a float
/// have no common type, and whoever reads the result has to guess one.
pub(crate) fn unify_numeric_arms<'a>(arms: impl Iterator<Item = &'a mut HirExpr>) {
    let arms: Vec<&mut HirExpr> = arms.collect();
    let types: Vec<ExprType> = (arms.iter())
        .filter_map(|arm| arm.inferred_expr_type())
        .collect();
    let is_float =
        |t: &ExprType| matches!(t, ExprType::Value(DataType::Float32 | DataType::Float64));
    let is_number =
        |t: &ExprType| matches!(t, ExprType::Value(t) if promote_numeric_type(*t, *t).is_some());
    if unify_expr_types(types.iter().copied().map(Some)).is_some()
        || !types.iter().any(is_float)
        || !types.iter().all(is_number)
    {
        return;
    }
    for arm in arms {
        if !matches!(arm.inferred_type(), None | Some(DataType::Float64)) {
            let expr = Box::new(std::mem::replace(arm, HirExpr::Literal(Value::Null)));
            *arm = HirExpr::Cast {
                expr,
                target: DataType::Float64,
            };
        }
    }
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
            HirExpr::Param { data_type, .. } => *data_type,
            HirExpr::Literal(v) => value_data_type(v),
            HirExpr::Duration(_) => Some(DataType::Int64),
            HirExpr::Unary { op, expr } => infer_unary_type(*op, || expr.inferred_type()),
            HirExpr::Binary { op, left, right } => {
                infer_binary_type(*op, || (left.inferred_type(), right.inferred_type()))
            }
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
            } => unify_branch_types(
                when_then
                    .iter()
                    .map(|(_, e)| e)
                    .chain(else_expr.as_deref())
                    .map(|e| e.inferred_type()),
            ),
            HirExpr::Cast { target, .. } => Some(*target),
            HirExpr::Udf { func, .. } => Some(func.result_type()),
            HirExpr::ScalarFunc { func, args } => {
                func.inferred_type(args.iter().map(|e| e.inferred_type()))
            }
            HirExpr::ScalarSubquery(q) => q.output_columns.first().map(|c| c.data_type),
            HirExpr::Window(w) => Some(w.output_type),
        }
    }

    /// True if `self` statically evaluates only to an untyped SQL `NULL` (with no parameters).
    pub(crate) fn is_known_null(&self) -> bool {
        match self {
            HirExpr::Literal(Value::Null) => true,
            HirExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                when_then.iter().all(|(_, t)| t.is_known_null())
                    && else_expr.as_deref().is_none_or(HirExpr::is_known_null)
            }
            HirExpr::ScalarFunc {
                func: ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least,
                args,
            } => args.iter().all(HirExpr::is_known_null),
            _ => false,
        }
    }

    /// Infer binder-level expression type, preserving duration identity separately from `Int64`.
    pub(crate) fn inferred_expr_type(&self) -> Option<ExprType> {
        match self {
            HirExpr::ColumnRef { data_type, .. } => Some(ExprType::Value(*data_type)),
            HirExpr::Param { data_type, .. } => data_type.map(ExprType::Value),
            HirExpr::Literal(v) => value_data_type(v).map(ExprType::Value),
            HirExpr::Duration(_) => Some(ExprType::Duration),
            HirExpr::Unary { op, expr } => match op {
                UnaryOp::Not => Some(ExprType::Value(DataType::Bool)),
                UnaryOp::BitwiseNot => expr.inferred_type().map(ExprType::Value),
                UnaryOp::Pos | UnaryOp::Neg => match expr.inferred_expr_type() {
                    Some(ExprType::Duration) => Some(ExprType::Duration),
                    Some(ExprType::Value(dt)) => {
                        infer_unary_type(*op, || Some(dt)).map(ExprType::Value)
                    }
                    None => None,
                },
            },
            HirExpr::Binary { op, left, right } => match op {
                BinaryOp::TsAdd | BinaryOp::TsSub => Some(ExprType::Value(DataType::Timestamp)),
                BinaryOp::TsDiff => Some(ExprType::Duration),
                BinaryOp::Add | BinaryOp::Sub => {
                    let lt = left.inferred_expr_type();
                    let rt = right.inferred_expr_type();
                    match (lt, rt) {
                        (Some(ExprType::Duration), Some(ExprType::Duration)) => {
                            Some(ExprType::Duration)
                        }
                        (Some(ExprType::Duration), None) if right.is_known_null() => {
                            Some(ExprType::Duration)
                        }
                        (None, Some(ExprType::Duration)) if left.is_known_null() => {
                            Some(ExprType::Duration)
                        }
                        _ => infer_binary_type(*op, || {
                            (lt.map(ExprType::data_type), rt.map(ExprType::data_type))
                        })
                        .map(ExprType::Value),
                    }
                }
                _ => infer_binary_type(*op, || (left.inferred_type(), right.inferred_type()))
                    .map(ExprType::Value),
            },
            HirExpr::IsNull(_)
            | HirExpr::IsNotNull(_)
            | HirExpr::Between { .. }
            | HirExpr::InList { .. }
            | HirExpr::Like { .. }
            | HirExpr::Exists { .. }
            | HirExpr::InSubquery { .. } => Some(ExprType::Value(DataType::Bool)),
            HirExpr::Case {
                when_then,
                else_expr,
                ..
            } => arms_expr_type(when_then.iter().map(|(_, e)| e).chain(else_expr.as_deref())),
            HirExpr::Cast { target, .. } => Some(ExprType::Value(*target)),
            HirExpr::Udf { func, .. } => Some(ExprType::Value(func.result_type())),
            HirExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least => {
                    arms_expr_type(args.iter())
                }
                ScalarFunc::NullIf | ScalarFunc::Abs => {
                    args.first().and_then(HirExpr::inferred_expr_type)
                }
                _ => func
                    .inferred_type(args.iter().map(HirExpr::inferred_type))
                    .map(ExprType::Value),
            },
            HirExpr::ScalarSubquery(q) => q
                .output_columns
                .first()
                .map(|c| ExprType::Value(c.data_type)),
            HirExpr::Window(w) => Some(ExprType::Value(w.output_type)),
        }
    }

    pub fn has_local_col_refs(&self) -> bool {
        match self {
            HirExpr::ColumnRef { depth, .. } => *depth == 0,
            HirExpr::Param { .. } | HirExpr::Literal(_) | HirExpr::Duration(_) => false,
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
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
                args.iter().any(HirExpr::has_local_col_refs)
            }
            HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
                q.references_outer_depth(1)
            }
            HirExpr::InSubquery {
                exprs, subquery, ..
            } => {
                exprs.iter().any(HirExpr::has_local_col_refs) || subquery.references_outer_depth(1)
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
            HirExpr::Param { .. } | HirExpr::Literal(_) | HirExpr::Duration(_) => false,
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
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
                args.iter().any(|a| a.references_outer_depth(target_depth))
            }
            HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
                q.references_outer_depth(target_depth + 1)
            }
            HirExpr::InSubquery {
                exprs, subquery, ..
            } => {
                exprs.iter().any(|e| e.references_outer_depth(target_depth))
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

    pub fn references_outer_ge(&self, min_depth: usize) -> bool {
        match self {
            HirExpr::ColumnRef { depth, .. } => *depth >= min_depth,
            HirExpr::Param { .. } | HirExpr::Literal(_) | HirExpr::Duration(_) => false,
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => expr.references_outer_ge(min_depth),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_hir_chain(left, right, *op)
                .into_iter()
                .any(|e| e.references_outer_ge(min_depth)),
            HirExpr::Binary { left, right, .. } => {
                left.references_outer_ge(min_depth) || right.references_outer_ge(min_depth)
            }
            HirExpr::Between {
                expr, low, high, ..
            } => {
                expr.references_outer_ge(min_depth)
                    || low.references_outer_ge(min_depth)
                    || high.references_outer_ge(min_depth)
            }
            HirExpr::InList { expr, list, .. } => {
                expr.references_outer_ge(min_depth)
                    || list.iter().any(|e| e.references_outer_ge(min_depth))
            }
            HirExpr::Like { expr, pattern, .. } => {
                expr.references_outer_ge(min_depth) || pattern.references_outer_ge(min_depth)
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand
                    .as_deref()
                    .is_some_and(|e| e.references_outer_ge(min_depth))
                    || when_then.iter().any(|(w, t)| {
                        w.references_outer_ge(min_depth) || t.references_outer_ge(min_depth)
                    })
                    || else_expr
                        .as_deref()
                        .is_some_and(|e| e.references_outer_ge(min_depth))
            }
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
                args.iter().any(|a| a.references_outer_ge(min_depth))
            }
            HirExpr::ScalarSubquery(q) | HirExpr::Exists { subquery: q, .. } => {
                q.references_outer_ge(min_depth + 1)
            }
            HirExpr::InSubquery {
                exprs, subquery, ..
            } => {
                exprs.iter().any(|e| e.references_outer_ge(min_depth))
                    || subquery.references_outer_ge(min_depth + 1)
            }
            HirExpr::Window(w) => {
                w.args.iter().any(|a| a.references_outer_ge(min_depth))
                    || w.partition_by
                        .iter()
                        .any(|p| p.references_outer_ge(min_depth))
                    || w.order_by
                        .iter()
                        .any(|o| o.expr.references_outer_ge(min_depth))
            }
        }
    }

    pub fn contains_subquery(&self) -> bool {
        match self {
            HirExpr::ScalarSubquery(_) | HirExpr::Exists { .. } | HirExpr::InSubquery { .. } => {
                true
            }
            HirExpr::ColumnRef { .. }
            | HirExpr::Param { .. }
            | HirExpr::Literal(_)
            | HirExpr::Duration(_) => false,
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => expr.contains_subquery(),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_hir_chain(left, right, *op)
                .into_iter()
                .any(HirExpr::contains_subquery),
            HirExpr::Binary { left, right, .. } => {
                left.contains_subquery() || right.contains_subquery()
            }
            HirExpr::Between {
                expr, low, high, ..
            } => expr.contains_subquery() || low.contains_subquery() || high.contains_subquery(),
            HirExpr::InList { expr, list, .. } => {
                expr.contains_subquery() || list.iter().any(HirExpr::contains_subquery)
            }
            HirExpr::Like { expr, pattern, .. } => {
                expr.contains_subquery() || pattern.contains_subquery()
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand.as_deref().is_some_and(HirExpr::contains_subquery)
                    || when_then
                        .iter()
                        .any(|(w, t)| w.contains_subquery() || t.contains_subquery())
                    || else_expr.as_deref().is_some_and(HirExpr::contains_subquery)
            }
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
                args.iter().any(HirExpr::contains_subquery)
            }
            HirExpr::Window(w) => {
                w.args.iter().any(HirExpr::contains_subquery)
                    || w.partition_by.iter().any(HirExpr::contains_subquery)
                    || w.order_by.iter().any(|o| o.expr.contains_subquery())
            }
        }
    }

    pub fn contains_window(&self) -> bool {
        match self {
            HirExpr::Window(_) => true,
            HirExpr::ColumnRef { .. }
            | HirExpr::Param { .. }
            | HirExpr::Literal(_)
            | HirExpr::Duration(_)
            | HirExpr::ScalarSubquery(_)
            | HirExpr::Exists { .. } => false,
            HirExpr::InSubquery { exprs, .. } => exprs.iter().any(HirExpr::contains_window),
            HirExpr::Unary { expr, .. }
            | HirExpr::IsNull(expr)
            | HirExpr::IsNotNull(expr)
            | HirExpr::Cast { expr, .. } => expr.contains_window(),
            HirExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => collect_hir_chain(left, right, *op)
                .into_iter()
                .any(HirExpr::contains_window),
            HirExpr::Binary { left, right, .. } => {
                left.contains_window() || right.contains_window()
            }
            HirExpr::Between {
                expr, low, high, ..
            } => expr.contains_window() || low.contains_window() || high.contains_window(),
            HirExpr::InList { expr, list, .. } => {
                expr.contains_window() || list.iter().any(HirExpr::contains_window)
            }
            HirExpr::Like { expr, pattern, .. } => {
                expr.contains_window() || pattern.contains_window()
            }
            HirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand.as_deref().is_some_and(HirExpr::contains_window)
                    || when_then
                        .iter()
                        .any(|(w, t)| w.contains_window() || t.contains_window())
                    || else_expr.as_deref().is_some_and(HirExpr::contains_window)
            }
            HirExpr::ScalarFunc { args, .. } | HirExpr::Udf { args, .. } => {
                args.iter().any(HirExpr::contains_window)
            }
        }
    }

    /// Convert a pure scalar, depth-0 `HirExpr` (no subqueries or windows) to `BoundExpr`.
    pub fn to_bound_expr(&self) -> Result<BoundExpr> {
        crate::stack::try_guarded(|| self.to_bound_node())
    }

    fn to_bound_node(&self) -> Result<BoundExpr> {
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
            HirExpr::Param { index, .. } => BoundExpr::Param { index: *index },
            HirExpr::Literal(v) => BoundExpr::Literal(v.clone()),
            HirExpr::Duration(us) => BoundExpr::Literal(Value::Int64(*us)),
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
            HirExpr::Udf { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(a.to_bound_expr()?);
                }
                BoundExpr::Udf {
                    func: func.clone(),
                    args: out,
                }
            }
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
pub struct BoundCycleSpec {
    pub cols: Vec<usize>,
    pub mark_col: String,
    pub mark_val: Value,
    pub default_val: Value,
    pub mark_type: DataType,
    pub path_col: String,
    /// One array element per row on the path: the value of a single `CYCLE` column, or the row
    /// text of several.
    pub path_type: DataType,
}

/// `SEARCH ... FIRST BY cols SET seq_col`.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundSearchSpec {
    pub cols: Vec<usize>,
    pub seq_col: String,
    /// Depth first: an array of the `cols` values of every row on the path. Breadth first:
    /// `BIGINT`, the depth.
    pub seq_type: DataType,
}

/// Columns that `SEARCH` and `CYCLE` add to a recursive CTE.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundPathSpec {
    pub search: Option<BoundSearchSpec>,
    pub cycle: Option<BoundCycleSpec>,
}

impl BoundPathSpec {
    /// The added columns, which follow the columns of the CTE.
    pub(crate) fn columns(&self) -> Vec<ColumnMeta> {
        let search = self.search.iter();
        let mut out: Vec<_> = search
            .map(|s| ColumnMeta::new(s.seq_col.clone(), s.seq_type, false))
            .collect();
        if let Some(c) = &self.cycle {
            out.push(ColumnMeta::new(c.mark_col.clone(), c.mark_type, false));
            out.push(ColumnMeta::new(c.path_col.clone(), c.path_type, false));
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundRecursiveMember {
    pub id: CteId,
    pub name: String,
    pub mode: crate::sql::ir::RecursiveMode,
    pub anchors: Vec<BoundSetExpr>,
    pub steps: Vec<BoundSetExpr>,
    pub path: Option<BoundPathSpec>,
    pub output_columns: Vec<ColumnMeta>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundRecursiveGroup {
    pub members: Vec<BoundRecursiveMember>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundCte {
    NonRecursive {
        id: CteId,
        name: String,
        query: Box<BoundQuery>,
        /// `AS MATERIALIZED` (`Some(true)`) or `AS NOT MATERIALIZED` (`Some(false)`).
        materialized: Option<bool>,
    },
    RecursiveGroup(BoundRecursiveGroup),
}

/// `DISTINCT ON (...)`: keep the first row of each group of equal keys in `order`. Both lists
/// hold positions in [`BoundSelect::select_exprs`].
#[derive(Debug, Clone, PartialEq)]
pub struct BoundDistinctOn {
    pub keys: Vec<usize>,
    /// `(position, asc, nulls_first)`.
    pub order: Vec<(usize, bool, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundSelect {
    pub from: Option<BoundFrom>,
    pub filter: Option<HirExpr>,
    pub distinct: bool,
    pub distinct_on: Option<BoundDistinctOn>,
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
            match &from.base.source {
                BoundSource::Derived(sub) if sub.references_outer_depth(depth) => return true,
                BoundSource::TableFunc { args, .. }
                    if args.iter().any(|e| e.references_outer_depth(depth)) =>
                {
                    return true;
                }
                _ => {}
            }
            for j in &from.joins {
                let rhs_depth = if j.is_lateral { depth + 1 } else { depth };
                match &j.right.source {
                    BoundSource::Derived(sub) if sub.references_outer_depth(rhs_depth) => {
                        return true;
                    }
                    BoundSource::TableFunc { args, .. }
                        if args.iter().any(|e| e.references_outer_depth(rhs_depth)) =>
                    {
                        return true;
                    }
                    _ => {}
                }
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
                a.args.iter().any(|e| e.references_outer_depth(depth))
                    || a.order_by
                        .iter()
                        .any(|o| o.expr.references_outer_depth(depth))
                    || a.filter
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

    pub fn references_outer_ge(&self, min_depth: usize) -> bool {
        if let Some(ref from) = self.from {
            match &from.base.source {
                BoundSource::Derived(sub) if sub.references_outer_ge(min_depth) => return true,
                BoundSource::TableFunc { args, .. }
                    if args.iter().any(|e| e.references_outer_ge(min_depth)) =>
                {
                    return true;
                }
                _ => {}
            }
            for j in &from.joins {
                let rhs_depth = if j.is_lateral {
                    min_depth + 1
                } else {
                    min_depth
                };
                match &j.right.source {
                    BoundSource::Derived(sub) if sub.references_outer_ge(rhs_depth) => {
                        return true;
                    }
                    BoundSource::TableFunc { args, .. }
                        if args.iter().any(|e| e.references_outer_ge(rhs_depth)) =>
                    {
                        return true;
                    }
                    _ => {}
                }
                if j.on
                    .as_ref()
                    .is_some_and(|e| e.references_outer_ge(min_depth))
                {
                    return true;
                }
            }
        }
        self.filter
            .as_ref()
            .is_some_and(|e| e.references_outer_ge(min_depth))
            || self
                .group_by
                .iter()
                .any(|e| e.references_outer_ge(min_depth))
            || self.aggregates.iter().any(|a| {
                a.args.iter().any(|e| e.references_outer_ge(min_depth))
                    || a.order_by
                        .iter()
                        .any(|o| o.expr.references_outer_ge(min_depth))
                    || a.filter
                        .as_ref()
                        .is_some_and(|e| e.references_outer_ge(min_depth))
            })
            || self
                .having
                .as_ref()
                .is_some_and(|e| e.references_outer_ge(min_depth))
            || self
                .select_exprs
                .iter()
                .any(|e| e.references_outer_ge(min_depth))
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

    pub fn references_outer_ge(&self, min_depth: usize) -> bool {
        match self {
            BoundSetExpr::Select(s) => s.references_outer_ge(min_depth),
            BoundSetExpr::SetOperation { left, right, .. } => {
                left.references_outer_ge(min_depth) || right.references_outer_ge(min_depth)
            }
            BoundSetExpr::Values { rows, .. } => rows
                .iter()
                .any(|r| r.iter().any(|e| e.references_outer_ge(min_depth))),
            BoundSetExpr::Query(q) => q.references_outer_ge(min_depth),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundQuery {
    /// Direct catalog references at the query root, before simplification.
    #[doc(hidden)]
    pub bindings: Option<Box<QueryBindings>>,
    /// Set if this is the definition of a view that the statement names.
    #[doc(hidden)]
    pub expanded_view: Option<ExpandedView>,
    pub ctes: Vec<BoundCte>,
    pub body: BoundSetExpr,
    /// Always bound against the body's projected slots (`0..select_exprs.len()` for `Select`,
    /// or `0..output_columns.len()` for set operations / values / nested query).
    pub order_by: Vec<HirOrderBy>,
    /// Without columns, like the offset.
    pub limit: Option<HirExpr>,
    pub offset: Option<HirExpr>,
    pub output_columns: Vec<ColumnMeta>,
}

impl BoundCte {
    pub fn references_outer_depth(&self, depth: usize) -> bool {
        match self {
            BoundCte::NonRecursive { query, .. } => query.references_outer_depth(depth),
            BoundCte::RecursiveGroup(group) => group.members.iter().any(|m| {
                m.anchors.iter().any(|a| a.references_outer_depth(depth))
                    || m.steps.iter().any(|s| s.references_outer_depth(depth))
            }),
        }
    }

    pub fn references_outer_ge(&self, min_depth: usize) -> bool {
        match self {
            BoundCte::NonRecursive { query, .. } => query.references_outer_ge(min_depth),
            BoundCte::RecursiveGroup(group) => group.members.iter().any(|m| {
                m.anchors.iter().any(|a| a.references_outer_ge(min_depth))
                    || m.steps.iter().any(|s| s.references_outer_ge(min_depth))
            }),
        }
    }
}

impl BoundQuery {
    /// Views have no row order. The `ORDER BY` of a `DISTINCT ON` query still picks the rows,
    /// which [`BoundDistinctOn`] records, so a view leaves out the sort of the result.
    #[doc(hidden)]
    pub fn sorts_only_for_distinct_on(&self) -> bool {
        matches!(&self.body, BoundSetExpr::Select(sel) if sel.distinct_on.is_some())
            && self.limit.is_none()
            && self.offset.is_none()
    }

    pub fn references_outer_depth(&self, depth: usize) -> bool {
        crate::stack::guarded(|| {
            self.ctes.iter().any(|c| c.references_outer_depth(depth))
                || self.body.references_outer_depth(depth)
                || self
                    .order_by
                    .iter()
                    .any(|o| o.expr.references_outer_depth(depth))
        })
    }

    pub fn references_outer_ge(&self, min_depth: usize) -> bool {
        crate::stack::guarded(|| {
            self.ctes.iter().any(|c| c.references_outer_ge(min_depth))
                || self.body.references_outer_ge(min_depth)
                || self
                    .order_by
                    .iter()
                    .any(|o| o.expr.references_outer_ge(min_depth))
        })
    }
}

impl WindowFrameSpec {
    pub(crate) fn has_range_offset(self) -> bool {
        use WindowFrameBoundSpec::*;
        self.units != WindowFrameUnits::Rows
            && [self.start, self.end]
                .iter()
                .any(|b| matches!(b, Preceding(_) | Following(_)))
    }

    pub(crate) fn validate_order(self, count: usize, ty: Option<DataType>) -> Result<()> {
        if self.has_range_offset()
            && !(count == 1
                && matches!(
                    (self.units, ty),
                    (
                        WindowFrameUnits::Range,
                        Some(DataType::Int32 | DataType::Int64 | DataType::UInt64)
                    ) | (WindowFrameUnits::RangeMicros, Some(DataType::Timestamp))
                ))
        {
            return Err(Error::SqlPlan("offset RANGE requires one integral ORDER BY with integer offsets or one TIMESTAMP with INTERVAL offsets".into()));
        }
        Ok(())
    }
}

impl WindowFrameBoundSpec {
    pub(crate) fn distance(self) -> Option<i128> {
        match self {
            Self::Preceding(n) => Some(-i128::from(n)),
            Self::Following(n) => Some(i128::from(n)),
            Self::CurrentRow => Some(0),
            _ => None,
        }
    }
}

/// Only names resolved in the caller's scope can be shadowed by a temporary
/// table. Capture them before a rewrite can remove a join or an unused CTE.
#[derive(Debug, Clone, Default, PartialEq)]
#[doc(hidden)]
pub struct QueryBindings {
    /// Direct dependencies, recorded before simplification and column pruning.
    pub functions: BTreeMap<String, crate::exec::udf::UdfCall>,
    /// Native functions referenced inside expanded ordinary views (kept distinct from direct calls).
    pub expanded_functions: BTreeSet<crate::exec::udf::FunctionId>,
    pub tables: BTreeMap<TableId, ViewTableBinding>,
    pub views: BTreeMap<String, ViewId>,
    pub materialized: bool,
}

impl QueryBindings {
    #[doc(hidden)]
    pub fn record(&mut self, rel: &BoundRelation) {
        match rel.source {
            BoundSource::Table(table_id) => {
                self.tables.insert(
                    table_id,
                    ViewTableBinding {
                        table_id,
                        schema_version: rel.schema_version.expect("table schema version"),
                        visible_columns: rel.user_col_count as u32,
                    },
                );
            }
            BoundSource::View { .. } => self.materialized = true,
            _ => {}
        }
    }

    #[doc(hidden)]
    pub fn view_ids(&self) -> Vec<ViewId> {
        let mut ids: Vec<_> = self.views.values().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Sorted, unique IDs of native functions referenced directly by this query or view.
    #[doc(hidden)]
    pub fn direct_function_ids(&self) -> Vec<crate::exec::udf::FunctionId> {
        let mut ids: Vec<_> = self.functions.values().map(|f| f.0.id).collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Sorted, unique IDs of all native functions referenced directly or through expanded views.
    #[doc(hidden)]
    pub fn all_function_ids(&self) -> Vec<crate::exec::udf::FunctionId> {
        let mut ids: Vec<_> = self
            .functions
            .values()
            .map(|f| f.0.id)
            .chain(self.expanded_functions.iter().copied())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }
}

/// What the binder has to know about a view reference that it expanded.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ExpandedView {
    pub id: ViewId,
    /// See [`is_plain_select`].
    pub plain: bool,
    /// All native functions referenced directly or transitively by this expanded view.
    pub functions: Vec<crate::exec::udf::FunctionId>,
}
