//! What binding makes of a statement that is not a query.

use std::sync::Arc;

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplainMode {
    Physical,
    /// `EXPLAIN ANALYZE`: run the query and annotate the physical plan with measurements.
    Analyze,
    Logical,
    Dbsp,
}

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
    /// Only the rights to one relation, one function, or of one user, if given.
    ShowGrants {
        relation: Option<String>,
        function: Option<String>,
        user: Option<String>,
    },
    CreateFunction {
        spec: crate::udf::FunctionSpec,
        file: crate::udf::OpaqueBytes,
    },
    DropFunction {
        name: String,
        if_exists: bool,
    },
    ShowFunctions,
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
