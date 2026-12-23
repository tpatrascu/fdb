use std::sync::Arc;

use super::view_dml::ExpandedView;
use super::*;
use crate::sql::ir::MirExpr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplainMode {
    Physical,
    /// `EXPLAIN ANALYZE`: run the query and annotate the physical plan with measurements.
    Analyze,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundCdcDbOption {
    SegmentSizeBytes(usize),
    MinRetentionSecs(u64),
    MaxRetentionSecs(u64),
    MaxRetentionBytes(usize),
    ViewMinRetentionSecs(u64),
    ViewMaxRetentionSecs(u64),
    ViewMaxRetentionBytes(usize),
    WalChunkRows(usize),
    WalChunkBytes(usize),
    MaxTxnFrameBytes(usize),
    MaxTxnDeltaRows(usize),
    MaxTxnDeltaBytes(usize),
    SyncOnAppend(bool),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundAlterDatabaseCdc {
    SetOptions(Vec<BoundCdcDbOption>),
    SetCaptureAuto,
    SetCaptureAllTables,
    SetCaptureTables {
        table_names: Vec<String>,
        table_ids: Vec<TableId>,
    },
    Reset,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundRetentionFieldUpdate {
    MinRetentionSecs(Option<u64>),
    MaxRetentionSecs(Option<u64>),
    MaxRetentionBytes(Option<usize>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundRetentionAction {
    Set(Vec<BoundRetentionFieldUpdate>),
    Reset,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundStatement {
    Query(BoundQuery),
    CreateTable {
        temporary: Option<sqlparser::ast::OnCommit>,
        name: String,
        columns: Vec<ColumnDef>,
        indexes: Vec<BoundTableIndexSpec>,
        if_not_exists: bool,
    },
    CreateTableAs {
        temporary: Option<sqlparser::ast::OnCommit>,
        name: String,
        columns: Vec<ColumnDef>,
        query: Box<BoundQuery>,
        if_not_exists: bool,
        with_data: bool,
    },
    Truncate {
        tables: Vec<String>,
    },
    RenameTable {
        table_id: TableId,
        new_name: String,
        schema_version: u32,
    },
    AlterTableAddColumn {
        table_name: String,
        table_id: TableId,
        schema_version: u32,
        column: ColumnDef,
    },
    AlterDatabaseSetCdc {
        action: BoundAlterDatabaseCdc,
    },
    AlterTableSetCdc {
        table_name: String,
        table_id: TableId,
        enable: bool,
    },
    AlterTableSetCdcRetention {
        table_name: String,
        table_id: TableId,
        action: BoundRetentionAction,
    },
    /// `None` removes the TTL.
    AlterViewSetTtl {
        view_name: String,
        ttl_secs: Option<u32>,
    },
    AlterViewSetCdcRetention {
        view_name: String,
        view_id: ViewId,
        action: BoundRetentionAction,
    },
    ShowCdcConfig,
    ShowCdcObjects,
    ShowIngestStreams,
    ShowSubscriptions,
    ChangeRights(RightsStatement),
    ShowUsers,
    /// Only the rights to one relation or of one user, if given.
    ShowGrants {
        relation: Option<String>,
        user: Option<String>,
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
    CreateView {
        sources: Vec<(String, ViewId)>,
        entry: Box<OrdinaryViewEntry>,
        if_not_exists: bool,
    },
    DropView {
        name: String,
        if_exists: bool,
    },
    CreateMaterializedView {
        name: String,
        sql_definition: String,
        query: BoundQuery,
        options: ViewOptions,
        if_not_exists: bool,
    },
    DropMaterializedView {
        name: String,
        if_exists: bool,
    },
    CreateTrigger {
        view_id: ViewId,
        view: String,
        trigger: Box<ViewTrigger>,
    },
    DropTrigger {
        view: String,
        name: String,
        if_exists: bool,
    },
    ShowTriggers {
        view: Option<String>,
    },
    Insert(BoundInsert),
    Update(BoundUpdate),
    Delete(BoundDelete),
    /// `INSERT`, `UPDATE` or `DELETE` with an ordinary view as its target.
    ViewWrite(Box<BoundViewWrite>),
    Merge(Box<BoundMerge>),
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
    SetSetting {
        key: crate::sql::settings::SettingKey,
        local: bool,
        value: BoundSetValue,
    },
    ResetSetting {
        key: Option<crate::sql::settings::SettingKey>,
    },
    ShowSetting {
        key: Option<crate::sql::settings::SettingKey>,
    },
    Explain {
        mode: ExplainMode,
        statement: Box<BoundStatement>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundSetValue {
    Default,
    Expr(BoundExpr),
}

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
    pub(crate) columns: Vec<usize>,
    /// Only rows for which this is `TRUE`. `ColId(i)` is column `i` of `relation`.
    pub(crate) condition: Option<Arc<MirExpr>>,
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
    pub(crate) fn user_slots(&self) -> impl Iterator<Item = (usize, &ScopeColumn)> {
        (self.columns.iter().enumerate())
            .filter(|(_, c)| !c.is_system && !c.hidden)
            .map(|(i, c)| (self.offset + i, c))
    }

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
    pub(crate) fn new(base: BoundRelation) -> Self {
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
            HirExpr::Param { .. } => None,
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
            } => {
                let branches: Vec<&HirExpr> = when_then
                    .iter()
                    .map(|(_, e)| e)
                    .chain(else_expr.as_deref())
                    .collect();
                let has_unknown_non_null = branches
                    .iter()
                    .any(|b| b.inferred_expr_type().is_none() && !b.is_known_null());
                let unified = unify_expr_types(branches.iter().map(|b| b.inferred_expr_type()));
                match unified {
                    Some(ExprType::Duration) if has_unknown_non_null => None,
                    other => other,
                }
            }
            HirExpr::Cast { target, .. } => Some(ExprType::Value(*target)),
            HirExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least => {
                    let has_unknown_non_null = args
                        .iter()
                        .any(|a| a.inferred_expr_type().is_none() && !a.is_known_null());
                    let unified = unify_expr_types(args.iter().map(HirExpr::inferred_expr_type));
                    match unified {
                        Some(ExprType::Duration) if has_unknown_non_null => None,
                        other => other,
                    }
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
            HirExpr::ScalarFunc { args, .. } => args.iter().any(HirExpr::has_local_col_refs),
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
            HirExpr::ScalarFunc { args, .. } => {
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
            HirExpr::ScalarFunc { args, .. } => {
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
            HirExpr::ScalarFunc { args, .. } => args.iter().any(HirExpr::contains_subquery),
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
            HirExpr::ScalarFunc { args, .. } => args.iter().any(HirExpr::contains_window),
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
            HirExpr::Param { index } => BoundExpr::Param { index: *index },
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
    pub(crate) bindings: Option<Box<QueryBindings>>,
    /// Set if this is the definition of a view that the statement names.
    pub(crate) expanded_view: Option<ExpandedView>,
    pub ctes: Vec<BoundCte>,
    pub body: BoundSetExpr,
    /// Always bound against the body's projected slots (`0..select_exprs.len()` for `Select`,
    /// or `0..output_columns.len()` for set operations / values / nested query).
    pub order_by: Vec<HirOrderBy>,
    pub limit: Option<BoundExpr>,
    pub offset: Option<BoundExpr>,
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
    pub(crate) fn sorts_only_for_distinct_on(&self) -> bool {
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
    /// Over the columns of the table. A conflicting row for which this is not `TRUE` is hidden from
    /// the user.
    pub(crate) visible: Option<BoundExpr>,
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
pub enum BoundUpdate {
    Single(BoundSingleUpdate),
    Joined(BoundJoinUpdate),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundSingleUpdate {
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
pub struct BoundJoinUpdate {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    /// Starting scope column offset of the target table in `query`'s `FROM` scope.
    pub target_offset: usize,
    /// Target user column index for each projected assignment RHS (`query` columns `1..=len`).
    pub assign_cols: Vec<usize>,
    /// Sorted full-scope column indices projected after the assignment RHSs for `RETURNING`.
    pub ret_ref_cols: Vec<usize>,
    /// `RETURNING` expressions remapped to `0..ret_ref_cols.len()`.
    pub returning: Option<BoundReturning>,
    /// Query emitting `[_row_id, assign_rhs..., ret_ref_cols...]`.
    pub query: Box<BoundQuery>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundDelete {
    Single(Box<BoundSingleDelete>),
    Joined(BoundJoinDelete),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundSingleDelete {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    pub relation: BoundRelation,
    pub filter: Option<BoundExpr>,
    pub returning: Option<BoundReturning>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundJoinDelete {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    /// Output metadata for `RETURNING` (`query` columns `1..` match these).
    pub returning_columns: Option<Vec<ColumnMeta>>,
    /// Query emitting `[_row_id, returning_exprs...]`.
    pub query: Box<BoundQuery>,
}

/// Which rows of the join a `MERGE` clause applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeWhen {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundMergeAction {
    /// One value per table column. `None` takes the column default.
    Insert(Vec<Option<BoundExpr>>),
    Update(Vec<(usize, BoundExpr)>),
    Delete,
    DoNothing,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundMergeClause {
    pub when: MergeWhen,
    pub predicate: Option<BoundExpr>,
    pub action: BoundMergeAction,
}

/// `MERGE INTO`. All expressions are bound to the join row: the source columns, then the target
/// columns and `_row_id` from `target_offset`.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundMerge {
    pub table_id: TableId,
    pub table_name: String,
    pub schema: TableSchema,
    pub target_offset: usize,
    pub scope_width: usize,
    /// Join column that is NULL when there is no source row. Set if a clause needs it.
    pub source_marker: Option<usize>,
    /// Join columns that `query` returns after `_row_id`.
    pub ref_cols: Vec<usize>,
    pub clauses: Vec<BoundMergeClause>,
    pub returning: Option<BoundReturning>,
    pub query: Box<BoundQuery>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundViewWrite {
    pub view: String,
    pub event: TriggerEvent,
    /// The target and what the statement itself names. The names inside the view and its
    /// trigger are not the caller's.
    pub(crate) bindings: QueryBindings,
    pub(crate) stamps: Vec<TriggerStamp>,
    /// What the user and the creators of the views may write to the table of an automatic write.
    pub(crate) policies: Option<Arc<crate::rights::WritePolicies>>,
    /// Set for an automatic write of a user.
    pub(crate) written: Option<Arc<crate::rights::Written>>,
    pub route: BoundViewRoute,
}

/// Whether a view has a trigger for an event, as a number that changes whenever one is created
/// or dropped. An automatic write depends on every view it passes having none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TriggerStamp {
    pub view: ViewId,
    pub event: TriggerEvent,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundViewRoute {
    /// There is no view. The statement of a user writes to a table that it names.
    Table {
        statement: Box<BoundStatement>,
    },
    /// The statement rewritten to write the table at the bottom of the view chain.
    Automatic {
        table: String,
        checks: Vec<ViewCheck>,
        statement: Box<BoundStatement>,
    },
    Trigger(BoundTriggerWrite),
}

/// A filter that a new table row must satisfy because of a `WITH CHECK OPTION`.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewCheck {
    pub view: String,
    /// Over the columns of the table.
    pub predicate: BoundExpr,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundTriggerWrite {
    pub trigger: String,
    /// Columns of the view, and so of `OLD` and `NEW`.
    pub columns: Vec<ColumnMeta>,
    pub input: BoundTriggerInput,
    pub condition: Option<BoundExpr>,
    /// What the user may write to the view. `None` for the host.
    pub(crate) policy: Option<Arc<crate::rights::WritePolicy>>,
    /// Statements whose [`BoundExpr::Transition`] slots index `OLD` followed by `NEW`, or the
    /// one of them that the event has.
    pub actions: Vec<BoundStatement>,
    /// Over the columns of the view.
    pub returning: Option<BoundReturning>,
}

/// Where the rows that fire a trigger come from.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundTriggerInput {
    Insert {
        source: BoundInsertSource,
        /// For each view column, its position in a source row.
        mapping: Vec<Option<usize>>,
    },
    Update {
        query: Box<BoundQuery>,
        assignments: Vec<(usize, BoundExpr)>,
    },
    Delete {
        query: Box<BoundQuery>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundReturning {
    pub columns: Vec<ColumnMeta>,
    pub exprs: Vec<BoundExpr>,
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
