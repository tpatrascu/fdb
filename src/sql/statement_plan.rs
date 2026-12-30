//! Plans of all statements, and what they were made for: [`PlannedStatement`], [`PhysicalPlan`],
//! reading and writing one row by its key, `INSERT`, `UPDATE` and `DELETE`, and `EXPLAIN`. The
//! [`planner`](super::planner) plans the queries in them.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::{Arc, Weak};

use arrow_schema::{Field, Schema};

use super::prepared::TableRead;
use super::temp_store::SessionCatalog;
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::pipeline::plan::{OpDesc, PipelinePlan, SourceDesc, StreamingStageDesc};
use crate::exec::pipeline::scan::RowIdBounds;
use crate::exec::vec_expr::VecExpr;
use crate::page::meta::{
    OrdinaryViewEntry, RequestedStorage, TriggerEvent, ViewOptions, ViewRefreshMode, ViewTrigger,
};
use crate::rights::{RightsStamp, RightsStatement, WritePolicies, WritePolicy, Written};
use crate::sql::binder::{
    BoundAlterDatabaseCdc, BoundConflictTarget, BoundDelete, BoundInsert, BoundInsertSource,
    BoundMerge, BoundOnConflict, BoundQuery, BoundRelation, BoundRetentionAction, BoundReturning,
    BoundStatement, BoundTableIndexSpec, BoundTriggerInput, BoundUpdate, BoundViewRoute,
    BoundViewWrite, ExplainMode, StatementKind, TriggerStamp, ViewCheck, reject_ordinary_sources,
};
use crate::sql::expr::{BinaryOp, BoundExpr, combine_conjuncts, split_conjuncts};
use crate::sql::ir::lower::lower_query;
use crate::sql::ir::{ColId, MirExpr, PlanGraph, RelNode, TableColRef};
use crate::sql::opt::access_path::{
    IndexCandidate, extract_row_id_point_lookup as mir_extract_row_id_point_lookup, pick_index,
    scan_score,
};
use crate::sql::opt::stats::{self, TableStatsProvider};
use crate::sql::planner::{PlanStamps, expr_compatible_with_index_col, optimize_query, plan_query};
use crate::sql::types::ColumnMeta;
use crate::sql::views::explain_dbsp_query;
use crate::types::{ColumnDef, DataType, IndexId, TableId, TableSchema, ViewId};

/// A plan of a [`PreparedStatement`](super::prepared::PreparedStatement) with everything that it
/// depends on. Never changes.
#[derive(Debug)]
pub(crate) struct PlannedStatement {
    pub plan: Arc<PhysicalPlan>,
    pub function_stamps: Vec<crate::exec::udf::FunctionId>,
    pub live_functions: Vec<crate::exec::udf::UdfCall>,
    /// `(table_id, schema_version)` pairs validated before execution.
    pub schema_stamps: Vec<(TableId, u32)>,
    /// Named view registrations referenced by the bound statement.
    pub view_stamps: Vec<(String, u64)>,
    pub ordinary_stamps: Vec<(String, ViewId)>,
    /// Triggers, or their absence, that the write route depends on.
    pub trigger_stamps: Vec<TriggerStamp>,
    /// When a query expands a view, only its own names can be shadowed.
    pub direct_tables: Vec<TableId>,
    /// Permanent indexes that the plan reads. Only a stream validates them, before each batch. Before
    /// an execution, `reads` decides.
    pub index_stamps: Vec<(IndexId, TableId)>,
    /// The tables that the plan was made for. Another plan is made if their indexes change.
    pub reads: Vec<TableRead>,
    /// Snapshot of [`crate::sql::settings::SessionSettings::plan_settings_stamp`] at prepare time.
    pub plan_settings_stamp: u64,
    pub session_id: Option<u64>,
    pub temp_schema_stamps: Vec<(TableId, u32)>,
    /// Names that DDL resolves again on every run. See [`NameStamp`].
    pub name_stamps: Vec<NameStamp>,
    pub database: Option<Weak<Database>>,
    /// The user that the statement was prepared for, `None` for the host.
    pub rights: Option<RightsStamp>,
    /// The creators of the ordinary views that the statement uses, also below other views, because
    /// they were bound with their rights. Materialized views are not included: they are dropped if
    /// rights that they depend on change.
    pub creators: Vec<RightsStamp>,
    /// The first snapshot in which every index is unique that the plan relies on.
    pub unique_from: u64,
    pub kind: StatementKind,
}

impl PlannedStatement {
    /// Only after rights and permanent IDs have been checked. The pool rechecks
    /// retirement under its own lock. Never retain a lease between operators.
    pub(crate) fn start_functions(&self, _db: &Database) -> Option<crate::udf::CallContextGuard> {
        use crate::udf::{CallOptions, with_call_context};
        if self.live_functions.is_empty() || !self.plan.uses_views() {
            return None;
        }
        for (i, func) in self.live_functions.iter().enumerate() {
            if !self.live_functions[..i]
                .iter()
                .any(|prev| Arc::ptr_eq(&prev.0.implementation, &func.0.implementation))
            {
                func.0.implementation.pre_wake();
            }
        }
        Some(with_call_context(
            CallOptions {
                last_use: self.single_native_call(),
                deadline: None,
                retry_on_worker_fault: false,
            },
            None,
        ))
    }

    /// The final part of a single-row statement can put its worker to sleep
    /// immediately. Keep normal polling whenever a later call is possible.
    pub(crate) fn single_native_call(&self) -> bool {
        self.live_functions.len() == 1
            && match &*self.plan {
                PhysicalPlan::PointGet { .. }
                | PhysicalPlan::PointUpdate { .. }
                | PhysicalPlan::PointDelete { .. } => true,
                PhysicalPlan::ValuesInsert { rows, .. } => rows.len() == 1,
                PhysicalPlan::Query { plan, .. } => {
                    plan.stages.is_empty()
                        && plan.final_stage.ops.iter().all(|op| {
                            matches!(
                                op,
                                OpDesc::Filter { .. }
                                    | OpDesc::Project { .. }
                                    | OpDesc::LimitOffset { .. }
                            )
                        })
                        && matches!(&plan.final_stage.source, SourceDesc::Values { rows, .. } if rows.len() == 1)
                }
                _ => false,
            }
    }

    /// Whether a plan of the same statement depends on the same objects, apart from indexes, and
    /// returns the same columns. The order of the stamps can differ with the plan.
    pub fn depends_on_same(&self, other: &Self) -> bool {
        fn same<T: PartialEq>(a: &[T], b: &[T]) -> bool {
            a.iter().all(|x| b.contains(x)) && b.iter().all(|x| a.contains(x))
        }
        same(&self.schema_stamps, &other.schema_stamps)
            && same(&self.temp_schema_stamps, &other.temp_schema_stamps)
            && same(&self.view_stamps, &other.view_stamps)
            && same(&self.ordinary_stamps, &other.ordinary_stamps)
            && same(&self.trigger_stamps, &other.trigger_stamps)
            && same(&self.function_stamps, &other.function_stamps)
            && same(&self.name_stamps, &other.name_stamps)
            && same(&self.creators, &other.creators)
            && self.rights == other.rights
            && self.plan_settings_stamp == other.plan_settings_stamp
            && self.plan.query_columns() == other.plan.query_columns()
    }

    /// Whether the definition of an ordinary view is part of the statement.
    pub(crate) fn reads_ordinary_views(&self) -> bool {
        !self.ordinary_stamps.is_empty()
    }
}

/// A table or index name that a DDL statement looks up when it runs, and whether it named a
/// temporary object when the statement was prepared.
///
/// Such statements carry no schema stamp: `DROP TABLE IF EXISTS t` must keep working after
/// it dropped `t`, and after `t` is recreated. Only a change of namespace invalidates them,
/// so a statement prepared against a temp table never reaches the permanent one it shadowed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NameStamp {
    pub name: String,
    pub index: bool,
    pub temp: bool,
}

impl PhysicalPlan {
    /// Whether running this plan is use of the views it was planned against. Explaining a query
    /// reads no rows, and creating a view reads its sources for the engine.
    pub(crate) fn uses_views(&self) -> bool {
        !matches!(
            self,
            Self::Explain(_) | Self::ExplainText(_) | Self::CreateMaterializedView { .. }
        )
    }

    /// What errors may say about the table that a statement of a user writes.
    pub(crate) fn written(&self) -> Option<&Arc<Written>> {
        match self {
            Self::ViewWrite(write) => write.written.as_ref(),
            _ => None,
        }
    }

    /// Whether this only reads tables and views.
    pub(crate) fn is_query(&self) -> bool {
        matches!(self, Self::PointGet { .. } | Self::Query { .. })
    }

    /// The columns of a query. Those of `RETURNING` do not depend on the plan.
    fn query_columns(&self) -> Option<&[ColumnMeta]> {
        match self {
            Self::PointGet { output_columns, .. } | Self::Query { output_columns, .. } => {
                Some(output_columns)
            }
            _ => None,
        }
    }

    /// Whether the plan could be another one with other indexes. It cannot if it only needs one row
    /// by its `RowId`, or if it changes the schema.
    pub(crate) fn depends_on_indexes(&self) -> bool {
        match self {
            Self::Query { .. }
            | Self::InsertSelect { .. }
            | Self::ScanUpdate { .. }
            | Self::JoinUpdate { .. }
            | Self::ScanDelete { .. }
            | Self::JoinDelete { .. }
            | Self::Merge { .. }
            | Self::CreateTableAs { .. }
            | Self::ExplainText(_) => true,
            Self::ValuesInsert { on_conflict, .. } => on_conflict.is_some(),
            Self::ViewWrite(write) => match &write.route {
                ViewRoutePlan::Table(plan) | ViewRoutePlan::Automatic { plan, .. } => {
                    plan.depends_on_indexes()
                }
                ViewRoutePlan::Trigger(_) => true,
            },
            Self::Explain(plan) | Self::ExplainAnalyze(plan) => plan.depends_on_indexes(),
            _ => false,
        }
    }

    /// The `(name, is_index)` pairs this plan resolves at execution time.
    pub(crate) fn resolved_names(&self) -> Vec<(&str, bool)> {
        match self {
            PhysicalPlan::DropTable { name, .. }
            | PhysicalPlan::DropView { name, .. }
            | PhysicalPlan::DropMaterializedView { name, .. }
            | PhysicalPlan::DescribeTable { name } => {
                vec![(name, false)]
            }
            PhysicalPlan::Truncate { tables } => {
                tables.iter().map(|n| (n.as_str(), false)).collect()
            }
            PhysicalPlan::Vacuum { table_name } | PhysicalPlan::ShowIndexes { table_name } => {
                table_name.iter().map(|n| (n.as_str(), false)).collect()
            }
            PhysicalPlan::DropTrigger { view, .. } => vec![(view, false)],
            PhysicalPlan::ShowTriggers { view } => {
                view.iter().map(|n| (n.as_str(), false)).collect()
            }
            PhysicalPlan::DropIndex { name, .. } => vec![(name, true)],
            _ => vec![],
        }
    }
}

#[derive(Debug, Clone)]
pub struct ViewWritePlan {
    pub view: String,
    pub event: TriggerEvent,
    /// What the user and the creators of the views may write to the table of an automatic write.
    pub(crate) policies: Option<Arc<WritePolicies>>,
    /// Set for an automatic write of a user.
    pub(crate) written: Option<Arc<Written>>,
    pub route: ViewRoutePlan,
}

#[derive(Debug, Clone)]
pub enum ViewRoutePlan {
    /// A write of a user to a table that it names.
    Table(Box<PhysicalPlan>),
    /// A write of the table below the view.
    Automatic {
        table: String,
        /// Bound to table columns for an `INSERT`, and to the scanned columns for an `UPDATE`.
        checks: Vec<ViewCheck>,
        plan: Box<PhysicalPlan>,
    },
    Trigger(TriggerPlan),
}

/// See [`crate::sql::binder::BoundTriggerWrite`].
#[derive(Debug, Clone)]
pub struct TriggerPlan {
    pub trigger: String,
    pub columns: Vec<ColumnMeta>,
    pub input: TriggerInputPlan,
    pub condition: Option<BoundExpr>,
    /// What the user may write to the view. `None` for the host.
    pub(crate) policy: Option<Arc<WritePolicy>>,
    pub actions: Vec<PhysicalPlan>,
    pub returning: Option<BoundReturning>,
}

#[derive(Debug, Clone)]
pub enum TriggerInputPlan {
    Values {
        rows: Vec<Vec<BoundExpr>>,
        mapping: Vec<Option<usize>>,
    },
    Query {
        plan: Box<PipelinePlan>,
        mapping: Vec<Option<usize>>,
    },
    Update {
        plan: Box<PipelinePlan>,
        assignments: Vec<(usize, BoundExpr)>,
    },
    Delete {
        plan: Box<PipelinePlan>,
    },
}

#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// OLTP fast path: direct B+ tree point lookup via `Transaction::get_projected`.
    PointGet {
        table_id: TableId,
        table_name: String,
        row_id_expr: BoundExpr,
        projection: Vec<usize>,
        include_row_id: bool,
        residual_filter: Option<BoundExpr>,
        output_exprs: Vec<BoundExpr>,
        output_columns: Vec<ColumnMeta>,
    },
    /// General vectorized push-pipeline DAG (with upstream breaker stages and final stream stage).
    Query {
        plan: Box<PipelinePlan>,
        output_columns: Vec<ColumnMeta>,
    },
    /// OLTP fast path: direct scalar `VALUES` insert via `Transaction::insert`.
    ValuesInsert {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        col_mapping: Vec<Option<usize>>,
        rows: Vec<Vec<BoundExpr>>,
        on_conflict: Option<BoundOnConflict>,
        returning: Option<BoundReturning>,
    },
    InsertSelect {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        col_mapping: Vec<Option<usize>>,
        plan: Box<PipelinePlan>,
        on_conflict: Option<BoundOnConflict>,
        returning: Option<BoundReturning>,
    },
    /// OLTP fast path: single-row point update via `Transaction::update`.
    PointUpdate {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        row_id_expr: BoundExpr,
        assignments: Vec<(usize, BoundExpr)>,
        residual_filter: Option<BoundExpr>,
        returning: Option<BoundReturning>,
    },
    ScanUpdate {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        scan: Box<PipelinePlan>,
        assignments: Vec<(usize, BoundExpr)>,
        returning: Option<BoundReturning>,
        /// Table columns of each scanned row, which ends with `_row_id`. `assignments` and
        /// `returning` are bound to these slots.
        cols: Vec<usize>,
    },
    /// Multi-table `UPDATE ... FROM` executed through a full optimized `PipelinePlan`.
    JoinUpdate {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        /// Starting scope offset of the target table inside `plan`.
        target_offset: usize,
        /// Target user column indices matching `plan` output slots `1..=len`.
        assign_cols: Vec<usize>,
        /// Sorted full-scope column indices matching `plan` output slots `1+assign_cols.len()..`.
        ret_ref_cols: Vec<usize>,
        returning: Option<BoundReturning>,
        plan: Box<PipelinePlan>,
    },
    /// OLTP fast path: single-row point delete via `Transaction::delete`.
    PointDelete {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        row_id_expr: BoundExpr,
        residual_filter: Option<BoundExpr>,
        returning: Option<BoundReturning>,
    },
    ScanDelete {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        scan: Box<PipelinePlan>,
        returning: Option<BoundReturning>,
        /// Table columns of each scanned row, which ends with `_row_id`. `returning` is bound to
        /// these slots.
        cols: Vec<usize>,
    },
    /// Multi-table `DELETE ... USING` executed through a full optimized `PipelinePlan`.
    JoinDelete {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        returning_columns: Option<Vec<ColumnMeta>>,
        plan: Box<PipelinePlan>,
    },
    /// `MERGE`. `plan` returns the rows of `merge.query`.
    /// A write whose target is an ordinary view.
    ViewWrite(Box<ViewWritePlan>),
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
    Merge {
        merge: Box<BoundMerge>,
        plan: Box<PipelinePlan>,
    },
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
        plan: Box<PipelinePlan>,
        if_not_exists: bool,
        with_data: bool,
    },
    Truncate {
        tables: Vec<String>,
    },
    RenameTable {
        table_id: TableId,
        new_name: String,
    },
    AlterTableAddColumn {
        table_name: String,
        table_id: TableId,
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
        query: Box<BoundQuery>,
        options: ViewOptions,
        if_not_exists: bool,
    },
    DropMaterializedView {
        name: String,
        if_exists: bool,
    },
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
        value: crate::sql::binder::BoundSetValue,
    },
    ResetSetting {
        key: Option<crate::sql::settings::SettingKey>,
    },
    ShowSetting {
        key: Option<crate::sql::settings::SettingKey>,
    },
    Explain(Box<PhysicalPlan>),
    /// `EXPLAIN ANALYZE` of a [`PhysicalPlan::Query`]: run it, then render its plan with
    /// per-stage measurements and recursion statistics.
    ExplainAnalyze(Box<PhysicalPlan>),
    /// Pre-formatted `EXPLAIN LOGICAL` output.
    ExplainText(String),
}

/// Plan a bound statement. Without `optimize_enabled`, only decorrelate it: no logical rewrites, join
/// reordering or index shortcuts. That is for tests that compare the results.
pub(crate) fn plan_statement(
    db: &SessionCatalog<'_>,
    stmt: BoundStatement,
    optimize_enabled: bool,
) -> Result<PlannedStatement> {
    let kind = stmt.kind();
    let mut ordinary_stamps = Vec::new();
    let mut direct_tables = Vec::new();
    if let BoundStatement::CreateView { sources, entry, .. } = &stmt {
        ordinary_stamps.clone_from(sources);
        direct_tables.extend(entry.table_bindings.iter().map(|b| b.table_id));
    } else if let BoundStatement::CreateTrigger {
        view_id,
        view,
        trigger,
    } = &stmt
    {
        ordinary_stamps.push((view.clone(), *view_id));
        direct_tables.extend(trigger.actions.iter().map(|a| a.table_id));
    } else if let Some(bindings) = stmt.query_bindings().filter(|b| !b.views.is_empty()) {
        ordinary_stamps.extend(bindings.views.iter().map(|(name, id)| (name.clone(), *id)));
        direct_tables.extend(bindings.tables.keys().copied());
        if let BoundStatement::Insert(insert) = &stmt {
            direct_tables.push(insert.table_id);
        }
    }
    let trigger_stamps = stmt.trigger_stamps().to_vec();
    let mut stamps = PlanStamps::default();
    if let Some(bindings) = stmt.query_bindings() {
        for id in bindings.all_function_ids() {
            stamps.add_function(id);
        }
    }
    let plan = plan_stmt_inner(db, stmt, optimize_enabled, &mut stamps)?;
    // After planning, so that it covers every index that the plan may rely on.
    let unique_from = db.unique_from().min(db.read_ts.unwrap_or(u64::MAX));
    Ok(PlannedStatement {
        plan: Arc::new(plan),
        function_stamps: stamps.functions,
        live_functions: stamps.live_functions,
        schema_stamps: stamps.tables,
        ordinary_stamps,
        trigger_stamps,
        direct_tables,
        view_stamps: stamps.views,
        index_stamps: stamps.indexes,
        reads: vec![],
        plan_settings_stamp: 0,
        database: None,
        rights: None,
        creators: Vec::new(),
        unique_from,
        kind,
        session_id: None,
        temp_schema_stamps: vec![],
        name_stamps: vec![],
    })
}

fn plan_stmt_inner(
    db: &SessionCatalog<'_>,
    stmt: BoundStatement,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    match stmt {
        BoundStatement::Query(q) => plan_select(db, &q, optimize_enabled, stamps),
        BoundStatement::Insert(ins) => plan_insert(db, ins, optimize_enabled, stamps),
        BoundStatement::Update(upd) => plan_update(db, upd, &mut [], optimize_enabled, stamps),
        BoundStatement::Delete(del) => plan_delete(db, del, optimize_enabled, stamps),
        BoundStatement::ViewWrite(write) => plan_view_write(db, *write, optimize_enabled, stamps),
        BoundStatement::CreateTrigger {
            view_id,
            view,
            trigger,
        } => {
            for action in &trigger.actions {
                stamps.add_table(action.table_id, action.schema_version);
            }
            Ok(PhysicalPlan::CreateTrigger {
                view_id,
                view,
                trigger,
            })
        }
        BoundStatement::DropTrigger {
            view,
            name,
            if_exists,
        } => Ok(PhysicalPlan::DropTrigger {
            view,
            name,
            if_exists,
        }),
        BoundStatement::ShowTriggers { view } => Ok(PhysicalPlan::ShowTriggers { view }),
        BoundStatement::Merge(merge) => {
            use crate::sql::binder::BoundMergeAction;
            stamps.add_table(merge.table_id, merge.schema.version);
            stamp_returning(stamps, &merge.returning);
            for clause in &merge.clauses {
                if let Some(expr) = &clause.predicate {
                    stamps.add_scalar(expr);
                }
                match &clause.action {
                    BoundMergeAction::Insert(values) => {
                        for expr in values.iter().flatten() {
                            stamps.add_scalar(expr);
                        }
                    }
                    BoundMergeAction::Update(assignments) => {
                        for (_, expr) in assignments {
                            stamps.add_scalar(expr);
                        }
                    }
                    _ => {}
                }
            }
            let mut plan = plan_rows(db, &merge.query, optimize_enabled, stamps)?.0;
            // Inserts assign `RowId`s in row order, as for `INSERT ... SELECT`.
            plan.serial = true;
            let plan = Box::new(plan);
            Ok(PhysicalPlan::Merge { merge, plan })
        }
        BoundStatement::CreateTable {
            temporary,
            name,
            columns,
            indexes,
            if_not_exists,
        } => Ok(PhysicalPlan::CreateTable {
            temporary,
            name,
            columns,
            indexes,
            if_not_exists,
        }),
        BoundStatement::CreateTableAs {
            temporary,
            name,
            mut columns,
            query,
            if_not_exists,
            with_data,
        } => {
            let (mut plan, returned) = plan_rows(db, &query, optimize_enabled, stamps)?;
            for (col, returned) in columns.iter_mut().zip(&returned) {
                col.data_type = returned.data_type;
            }
            plan.serial = true;
            Ok(PhysicalPlan::CreateTableAs {
                temporary,
                name,
                columns,
                plan: Box::new(plan),
                if_not_exists,
                with_data,
            })
        }
        BoundStatement::Truncate { tables } => Ok(PhysicalPlan::Truncate { tables }),
        BoundStatement::RenameTable {
            table_id,
            schema_version,
            new_name,
        } => {
            stamps.add_table(table_id, schema_version);
            Ok(PhysicalPlan::RenameTable { table_id, new_name })
        }
        BoundStatement::AlterTableAddColumn {
            table_name,
            table_id,
            schema_version,
            column,
        } => {
            stamps.add_table(table_id, schema_version);
            Ok(PhysicalPlan::AlterTableAddColumn {
                table_name,
                table_id,
                column,
            })
        }
        BoundStatement::AlterDatabaseSetCdc { action } => {
            if let BoundAlterDatabaseCdc::SetCaptureTables { table_ids, .. } = &action {
                for &id in table_ids {
                    stamps.add_table(id, db.table_schema_version(id)?);
                }
            }
            Ok(PhysicalPlan::AlterDatabaseSetCdc { action })
        }
        BoundStatement::AlterTableSetCdc {
            table_name,
            table_id,
            enable,
        } => {
            stamps.add_table(table_id, db.table_schema_version(table_id)?);
            Ok(PhysicalPlan::AlterTableSetCdc {
                table_name,
                table_id,
                enable,
            })
        }
        BoundStatement::AlterTableSetCdcRetention {
            table_name,
            table_id,
            action,
        } => {
            stamps.add_table(table_id, db.table_schema_version(table_id)?);
            Ok(PhysicalPlan::AlterTableSetCdcRetention {
                table_name,
                table_id,
                action,
            })
        }
        BoundStatement::AlterViewSetTtl {
            view_name,
            ttl_secs,
        } => Ok(PhysicalPlan::AlterViewSetTtl {
            view_name,
            ttl_secs,
        }),
        BoundStatement::AlterViewSetCdcRetention {
            view_name,
            view_id,
            action,
        } => Ok(PhysicalPlan::AlterViewSetCdcRetention {
            view_name,
            view_id,
            action,
        }),
        BoundStatement::ShowCdcConfig => Ok(PhysicalPlan::ShowCdcConfig),
        BoundStatement::ShowCdcObjects => Ok(PhysicalPlan::ShowCdcObjects),
        BoundStatement::ShowIngestStreams => Ok(PhysicalPlan::ShowIngestStreams),
        BoundStatement::ShowSubscriptions => Ok(PhysicalPlan::ShowSubscriptions),
        BoundStatement::ChangeRights(statement) => Ok(PhysicalPlan::ChangeRights(statement)),
        BoundStatement::ShowUsers => Ok(PhysicalPlan::ShowUsers),
        BoundStatement::ShowGrants {
            relation,
            function,
            user,
        } => Ok(PhysicalPlan::ShowGrants {
            relation,
            function,
            user,
        }),
        BoundStatement::CreateFunction { spec, file } => {
            Ok(PhysicalPlan::CreateFunction { spec, file })
        }
        BoundStatement::DropFunction { name, if_exists } => {
            Ok(PhysicalPlan::DropFunction { name, if_exists })
        }
        BoundStatement::ShowFunctions => Ok(PhysicalPlan::ShowFunctions),
        BoundStatement::DropTable { name, if_exists } => {
            Ok(PhysicalPlan::DropTable { name, if_exists })
        }
        BoundStatement::CreateIndex {
            name,
            table_name,
            table_id,
            schema_version,
            column_indices,
            unique,
            if_not_exists,
        } => {
            stamps.add_table(table_id, schema_version);
            Ok(PhysicalPlan::CreateIndex {
                name,
                table_name,
                table_id,
                column_indices,
                unique,
                if_not_exists,
            })
        }
        BoundStatement::DropIndex { name, if_exists } => {
            Ok(PhysicalPlan::DropIndex { name, if_exists })
        }
        BoundStatement::ShowIndexes { table_name } => Ok(PhysicalPlan::ShowIndexes { table_name }),
        BoundStatement::CreateView {
            entry,
            if_not_exists,
            ..
        } => {
            for b in &entry.table_bindings {
                stamps.add_table(b.table_id, b.schema_version);
            }
            Ok(PhysicalPlan::CreateView {
                entry,
                if_not_exists,
            })
        }
        BoundStatement::DropView { name, if_exists } => {
            Ok(PhysicalPlan::DropView { name, if_exists })
        }
        BoundStatement::CreateMaterializedView {
            name,
            sql_definition,
            query,
            options,
            if_not_exists,
        } => {
            reject_ordinary_sources(&query)?;
            // Collect stamps by lowering the view query (validating references).
            stamps.add_graph(&lower_query(&query)?);
            if stamps.tables.iter().any(|(id, _)| id.is_temp()) {
                return Err(Error::ViewNotIncremental(
                    "materialized views cannot reference temporary tables".into(),
                ));
            }
            Ok(PhysicalPlan::CreateMaterializedView {
                name,
                sql_definition,
                query: Box::new(query),
                options,
                if_not_exists,
            })
        }
        BoundStatement::DropMaterializedView { name, if_exists } => {
            Ok(PhysicalPlan::DropMaterializedView { name, if_exists })
        }
        BoundStatement::BeginTxn => Ok(PhysicalPlan::BeginTxn),
        BoundStatement::CommitTxn => Ok(PhysicalPlan::CommitTxn),
        BoundStatement::RollbackTxn => Ok(PhysicalPlan::RollbackTxn),
        BoundStatement::ShowTables => Ok(PhysicalPlan::ShowTables),
        BoundStatement::DescribeTable { name } => Ok(PhysicalPlan::DescribeTable { name }),
        BoundStatement::Vacuum { table_name } => Ok(PhysicalPlan::Vacuum { table_name }),
        BoundStatement::Checkpoint => Ok(PhysicalPlan::Checkpoint),
        BoundStatement::SetSetting { key, local, value } => {
            Ok(PhysicalPlan::SetSetting { key, local, value })
        }
        BoundStatement::ResetSetting { key } => Ok(PhysicalPlan::ResetSetting { key }),
        BoundStatement::ShowSetting { key } => Ok(PhysicalPlan::ShowSetting { key }),
        BoundStatement::Explain { mode, statement } => match mode {
            ExplainMode::Physical => {
                let p = plan_stmt_inner(db, *statement, optimize_enabled, stamps)?;
                Ok(PhysicalPlan::Explain(Box::new(p)))
            }
            ExplainMode::Analyze => {
                if !matches!(*statement, BoundStatement::Query(_)) {
                    return Err(Error::SqlPlan(
                        "EXPLAIN ANALYZE supports only queries (SELECT, VALUES, WITH)".into(),
                    ));
                }
                let p = plan_stmt_inner(db, *statement, optimize_enabled, stamps)?;
                match p {
                    PhysicalPlan::Query { .. } => Ok(PhysicalPlan::ExplainAnalyze(Box::new(p))),
                    // A primary-key point lookup runs no pipeline worth measuring.
                    other => Ok(PhysicalPlan::Explain(Box::new(other))),
                }
            }
            ExplainMode::Logical => match *statement {
                BoundStatement::Query(q) => explain_logical(db, &q, optimize_enabled, stamps),
                BoundStatement::Insert(BoundInsert {
                    source: BoundInsertSource::Query(q),
                    ..
                })
                | BoundStatement::CreateTableAs { query: q, .. } => {
                    explain_logical(db, &q, optimize_enabled, stamps)
                }
                BoundStatement::Update(BoundUpdate::Joined(j)) => {
                    explain_logical(db, &j.query, optimize_enabled, stamps)
                }
                BoundStatement::Merge(m) => explain_logical(db, &m.query, optimize_enabled, stamps),
                BoundStatement::Delete(BoundDelete::Joined(j)) => {
                    explain_logical(db, &j.query, optimize_enabled, stamps)
                }
                other => {
                    let p = plan_stmt_inner(db, other, optimize_enabled, stamps)?;
                    Ok(PhysicalPlan::ExplainText(p.explain()))
                }
            },
            ExplainMode::Dbsp => match *statement {
                BoundStatement::Query(q) => {
                    stamps.add_graph(&lower_query(&q)?);
                    let text = explain_dbsp_query(db, &q, ViewRefreshMode::Sync.into())?;
                    Ok(PhysicalPlan::ExplainText(text))
                }
                BoundStatement::CreateMaterializedView { query, options, .. } => {
                    stamps.add_graph(&lower_query(&query)?);
                    let text = explain_dbsp_query(db, &query, options)?;
                    Ok(PhysicalPlan::ExplainText(text))
                }
                _ => Err(Error::SqlPlan(
                    "EXPLAIN DBSP requires a SELECT query or CREATE MATERIALIZED VIEW statement"
                        .into(),
                )),
            },
        },
    }
}

fn plan_select(
    db: &SessionCatalog<'_>,
    query: &BoundQuery,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    let query = optimize_query(db, query, optimize_enabled)?;
    if optimize_enabled && let Some(pg) = try_lower_point_get(&query.graph, &query.output_columns)?
    {
        stamps.add_all(query.stamps);
        return Ok(pg);
    }
    let query = query.plan(db)?;
    stamps.add_all(query.stamps);
    Ok(PhysicalPlan::Query {
        plan: Box::new(query.plan),
        output_columns: query.output_columns,
    })
}

/// The plan of a query that is part of a statement, and the columns that it returns.
fn plan_rows(
    db: &SessionCatalog<'_>,
    query: &BoundQuery,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<(PipelinePlan, Vec<ColumnMeta>)> {
    let query = plan_query(db, query, optimize_enabled)?;
    stamps.add_all(query.stamps);
    Ok((query.plan, query.output_columns))
}

fn explain_logical(
    db: &SessionCatalog<'_>,
    query: &BoundQuery,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    let graph = optimize_query(db, query, optimize_enabled)?.graph;
    stamps.add_graph(&graph);
    let meta = stats::compute_meta(&graph, db)?;
    Ok(PhysicalPlan::ExplainText(
        graph.explain_logical(Some(&meta)),
    ))
}

/// Detect the OLTP `PointGet` fast path on an optimized `PlanGraph`:
/// root is `Scan` or `Project(Scan)` with `_row_id = <no-col-expr>` in `pushed_filters`.
fn try_lower_point_get(
    graph: &PlanGraph,
    output_columns: &[ColumnMeta],
) -> Result<Option<PhysicalPlan>> {
    let (scan_id, proj_exprs_opt) = match graph.node(graph.root) {
        RelNode::Scan { .. } => (graph.root, None),
        RelNode::Project { input, exprs } if matches!(graph.node(*input), RelNode::Scan { .. }) => {
            (*input, Some(exprs))
        }
        _ => return Ok(None),
    };

    let RelNode::Scan {
        table_id,
        table_name,
        cols,
        pushed_filters,
        ..
    } = graph.node(scan_id)
    else {
        return Ok(None);
    };

    let Some(rid_cid) = cols
        .iter()
        .find(|&&(tcr, _)| tcr == TableColRef::RowId)
        .map(|&(_, c)| c)
    else {
        return Ok(None);
    };

    let Some((row_id_mir, residual_mirs)) =
        mir_extract_row_id_point_lookup(pushed_filters, rid_cid)
    else {
        return Ok(None);
    };

    // Determine exact columns needed by residual + output_cols.
    let mut needed: BTreeSet<ColId> = BTreeSet::new();
    for r in &residual_mirs {
        r.collect_cols(&mut needed);
    }
    let out_mirs: Vec<MirExpr> = if let Some(proj_exprs) = proj_exprs_opt {
        let map: BTreeMap<ColId, &MirExpr> = proj_exprs.iter().map(|(c, e)| (*c, e)).collect();
        let mut out = Vec::with_capacity(graph.output_cols.len());
        for c in &graph.output_cols {
            let e = (*map.get(c).unwrap()).clone();
            e.collect_cols(&mut needed);
            out.push(e);
        }
        out
    } else {
        for &c in &graph.output_cols {
            needed.insert(c);
        }
        graph.output_cols.iter().map(|&c| MirExpr::Col(c)).collect()
    };

    // PointGet compact row layout: `[projection...][(_row_id)?]`
    let mut projection = Vec::new();
    let mut col_slots: BTreeMap<ColId, usize> = BTreeMap::new();
    let mut include_row_id = false;
    let mut rid_col_id = None;

    for &(tcr, cid) in cols {
        if !needed.contains(&cid) {
            continue;
        }
        match tcr {
            TableColRef::User(u) => {
                col_slots.insert(cid, projection.len());
                projection.push(u);
            }
            TableColRef::RowId => {
                include_row_id = true;
                rid_col_id = Some(cid);
            }
        }
    }
    if include_row_id {
        col_slots.insert(rid_col_id.unwrap(), projection.len());
    }

    let empty_slots = BTreeMap::new();
    let row_id_expr = row_id_mir.to_bound_expr(&empty_slots, &graph.cols)?;
    let residual_filter = MirExpr::combine_conjuncts(residual_mirs)
        .map(|m| m.to_bound_expr(&col_slots, &graph.cols))
        .transpose()?;
    let output_exprs = out_mirs
        .iter()
        .map(|m| m.to_bound_expr(&col_slots, &graph.cols))
        .collect::<Result<Vec<_>>>()?;

    Ok(Some(PhysicalPlan::PointGet {
        table_id: *table_id,
        table_name: table_name.clone(),
        row_id_expr,
        projection,
        include_row_id,
        residual_filter,
        output_exprs,
        output_columns: output_columns.to_vec(),
    }))
}

// =========================================================================
// DML Planning (OLTP fast paths: ValuesInsert, InsertSelect, Point/Scan Update/Delete)
// =========================================================================

fn stamp_returning(stamps: &mut PlanStamps, returning: &Option<BoundReturning>) {
    if let Some(ret) = returning {
        for expr in &ret.exprs {
            stamps.add_scalar(expr);
        }
    }
}

fn plan_insert(
    db: &SessionCatalog<'_>,
    ins: BoundInsert,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    stamps.add_table(ins.table_id, ins.schema.version);
    stamp_returning(stamps, &ins.returning);
    if let BoundInsertSource::Values(rows) = &ins.source {
        for expr in rows.iter().flatten() {
            stamps.add_scalar(expr);
        }
    }
    if let Some(BoundOnConflict {
        action:
            crate::sql::binder::BoundConflictAction::DoUpdate {
                assignments,
                selection,
            },
        ..
    }) = &ins.on_conflict
    {
        for (_, expr) in assignments {
            stamps.add_scalar(expr);
        }
        if let Some(expr) = selection {
            stamps.add_scalar(expr);
        }
    }
    if let Some(ref oc) = ins.on_conflict
        && let BoundConflictTarget::Index { index_id, .. } = oc.target
    {
        stamps.add_index(index_id, ins.table_id);
    }
    match ins.source {
        BoundInsertSource::Values(rows) => Ok(PhysicalPlan::ValuesInsert {
            table_id: ins.table_id,
            table_name: ins.table_name,
            schema: ins.schema,
            col_mapping: ins.col_mapping,
            rows,
            on_conflict: ins.on_conflict,
            returning: ins.returning,
        }),
        BoundInsertSource::Query(q) => {
            // `execute_insert_or_upsert_row` assigns `RowId`s in the order the source rows are
            // produced, so a parallel source scan would make the persisted `RowId`s (and any
            // later unordered scan of the target) race-dependent.
            let plan = plan_serial_query(db, &q, optimize_enabled, stamps)?;
            Ok(PhysicalPlan::InsertSelect {
                table_id: ins.table_id,
                table_name: ins.table_name,
                schema: ins.schema,
                col_mapping: ins.col_mapping,
                plan: Box::new(plan),
                on_conflict: ins.on_conflict,
                returning: ins.returning,
            })
        }
    }
}

/// Plan a query whose rows a write consumes in the order they are produced.
fn plan_serial_query(
    db: &SessionCatalog<'_>,
    query: &BoundQuery,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PipelinePlan> {
    let mut plan = plan_rows(db, query, optimize_enabled, stamps)?.0;
    plan.serial = true;
    Ok(plan)
}

fn plan_view_write(
    db: &SessionCatalog<'_>,
    write: BoundViewWrite,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    let route = match write.route {
        BoundViewRoute::Table { statement } => ViewRoutePlan::Table(Box::new(plan_stmt_inner(
            db,
            *statement,
            optimize_enabled,
            stamps,
        )?)),
        BoundViewRoute::Automatic {
            table,
            mut checks,
            statement,
        } => {
            for check in &checks {
                stamps.add_scalar(&check.predicate);
            }
            let plan = match *statement {
                BoundStatement::Update(upd) => {
                    plan_update(db, upd, &mut checks, optimize_enabled, stamps)?
                }
                other => plan_stmt_inner(db, other, optimize_enabled, stamps)?,
            };
            ViewRoutePlan::Automatic {
                table,
                checks,
                plan: Box::new(plan),
            }
        }
        BoundViewRoute::Trigger(trigger) => {
            stamp_returning(stamps, &trigger.returning);
            match &trigger.input {
                BoundTriggerInput::Insert {
                    source: BoundInsertSource::Values(rows),
                    ..
                } => {
                    for expr in rows.iter().flatten() {
                        stamps.add_scalar(expr);
                    }
                }
                BoundTriggerInput::Update { assignments, .. } => {
                    for (_, expr) in assignments {
                        stamps.add_scalar(expr);
                    }
                }
                _ => {}
            }
            let mut plan_query =
                |q: &BoundQuery| plan_serial_query(db, q, optimize_enabled, stamps).map(Box::new);
            let input = match trigger.input {
                BoundTriggerInput::Insert { source, mapping } => match source {
                    BoundInsertSource::Values(rows) => TriggerInputPlan::Values { rows, mapping },
                    BoundInsertSource::Query(q) => TriggerInputPlan::Query {
                        plan: plan_query(&q)?,
                        mapping,
                    },
                },
                BoundTriggerInput::Update { query, assignments } => TriggerInputPlan::Update {
                    plan: plan_query(&query)?,
                    assignments,
                },
                BoundTriggerInput::Delete { query } => TriggerInputPlan::Delete {
                    plan: plan_query(&query)?,
                },
            };
            let mut actions = Vec::with_capacity(trigger.actions.len());
            for action in trigger.actions {
                actions.push(plan_stmt_inner(db, action, optimize_enabled, stamps)?);
            }
            ViewRoutePlan::Trigger(TriggerPlan {
                trigger: trigger.trigger,
                columns: trigger.columns,
                input,
                condition: trigger.condition,
                policy: trigger.policy,
                actions,
                returning: trigger.returning,
            })
        }
    };
    Ok(PhysicalPlan::ViewWrite(Box::new(ViewWritePlan {
        view: write.view,
        event: write.event,
        policies: write.policies,
        written: write.written,
        route,
    })))
}

/// `checks` are remapped from table columns to the slots of the planned scan.
fn plan_update(
    db: &SessionCatalog<'_>,
    upd: BoundUpdate,
    checks: &mut [ViewCheck],
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    match upd {
        BoundUpdate::Single(upd) => {
            stamp_returning(stamps, &upd.returning);
            for (_, expr) in &upd.assignments {
                stamps.add_scalar(expr);
            }
            if let Some(expr) = &upd.filter {
                stamps.add_scalar(expr);
            }
            stamps.add_table(upd.table_id, upd.schema.version);
            let row_id_slot = upd.relation.user_col_count;
            if checks.is_empty()
                && let Some(ref filter) = upd.filter
                && let Some((row_id_expr, residual)) =
                    extract_row_id_point_lookup(filter, row_id_slot)
            {
                return Ok(PhysicalPlan::PointUpdate {
                    table_id: upd.table_id,
                    table_name: upd.table_name,
                    schema: upd.schema,
                    row_id_expr,
                    assignments: upd.assignments,
                    residual_filter: residual,
                    returning: upd.returning,
                });
            }

            let row_id_slot = upd.relation.user_col_count;
            let exprs = upd
                .assignments
                .iter()
                .map(|(_, rhs)| rhs)
                .chain(checks.iter().map(|c| &c.predicate));
            let layout = DmlRowLayout::new(row_id_slot, exprs, upd.returning.as_ref());
            for check in checks {
                check.predicate = layout.remap(&check.predicate)?;
            }
            let scan = build_mapped_scan_for_dml(
                db,
                &upd.relation,
                upd.table_id,
                upd.filter.as_ref(),
                &layout.cols,
                stamps,
            )?;
            Ok(PhysicalPlan::ScanUpdate {
                table_id: upd.table_id,
                table_name: upd.table_name,
                schema: upd.schema,
                scan: Box::new(scan),
                assignments: upd
                    .assignments
                    .iter()
                    .map(|(col, rhs)| Ok((*col, layout.remap(rhs)?)))
                    .collect::<Result<_>>()?,
                returning: layout.remap_returning(upd.returning)?,
                cols: layout.cols,
            })
        }
        BoundUpdate::Joined(upd) => {
            stamp_returning(stamps, &upd.returning);
            stamps.add_table(upd.table_id, upd.schema.version);
            let plan = plan_rows(db, &upd.query, optimize_enabled, stamps)?.0;
            Ok(PhysicalPlan::JoinUpdate {
                table_id: upd.table_id,
                table_name: upd.table_name,
                schema: upd.schema,
                target_offset: upd.target_offset,
                assign_cols: upd.assign_cols,
                ret_ref_cols: upd.ret_ref_cols,
                returning: upd.returning,
                plan: Box::new(plan),
            })
        }
    }
}

fn plan_delete(
    db: &SessionCatalog<'_>,
    del: BoundDelete,
    optimize_enabled: bool,
    stamps: &mut PlanStamps,
) -> Result<PhysicalPlan> {
    match del {
        BoundDelete::Single(del) => {
            stamp_returning(stamps, &del.returning);
            if let Some(expr) = &del.filter {
                stamps.add_scalar(expr);
            }
            stamps.add_table(del.table_id, del.schema.version);
            let row_id_slot = del.relation.user_col_count;
            if let Some(ref filter) = del.filter
                && let Some((row_id_expr, residual)) =
                    extract_row_id_point_lookup(filter, row_id_slot)
            {
                return Ok(PhysicalPlan::PointDelete {
                    table_id: del.table_id,
                    table_name: del.table_name,
                    schema: del.schema,
                    row_id_expr,
                    residual_filter: residual,
                    returning: del.returning,
                });
            }

            let layout = DmlRowLayout::new(row_id_slot, std::iter::empty(), del.returning.as_ref());
            let scan = build_mapped_scan_for_dml(
                db,
                &del.relation,
                del.table_id,
                del.filter.as_ref(),
                &layout.cols,
                stamps,
            )?;
            Ok(PhysicalPlan::ScanDelete {
                table_id: del.table_id,
                table_name: del.table_name,
                schema: del.schema,
                scan: Box::new(scan),
                returning: layout.remap_returning(del.returning)?,
                cols: layout.cols,
            })
        }
        BoundDelete::Joined(del) => {
            stamps.add_table(del.table_id, del.schema.version);
            let (plan, returned) = plan_rows(db, &del.query, optimize_enabled, stamps)?;
            let returning_columns = del.returning_columns.map(|mut cols| {
                for (col, returned) in cols.iter_mut().zip(returned.iter().skip(1)) {
                    col.data_type = returned.data_type;
                }
                cols
            });
            Ok(PhysicalPlan::JoinDelete {
                table_id: del.table_id,
                table_name: del.table_name,
                schema: del.schema,
                returning_columns,
                plan: Box::new(plan),
            })
        }
    }
}

/// Row shape a scanned UPDATE or DELETE hands to the executor: the table columns its
/// assignments and RETURNING list read, in table order, then `_row_id`.
///
/// Storage reads the complete old image itself when it applies a change, so indexes,
/// constraints, conflict checks and CDC never depend on what this scan projects.
struct DmlRowLayout {
    cols: Vec<usize>,
    /// Slot of every bound column (the user columns, then `_row_id`) in that row.
    slots: Vec<Option<usize>>,
}

impl DmlRowLayout {
    fn new<'a>(
        row_id_slot: usize,
        exprs: impl Iterator<Item = &'a BoundExpr>,
        returning: Option<&'a BoundReturning>,
    ) -> Self {
        let mut refs = BTreeSet::new();
        for expr in exprs.chain(returning.iter().flat_map(|r| &r.exprs)) {
            expr.collect_col_refs(&mut refs);
        }
        let cols: Vec<usize> = refs.into_iter().filter(|&c| c < row_id_slot).collect();
        let mut slots = vec![None; row_id_slot + 1];
        for (slot, &col) in cols.iter().enumerate() {
            slots[col] = Some(slot);
        }
        slots[row_id_slot] = Some(cols.len());
        Self { cols, slots }
    }

    fn remap(&self, expr: &BoundExpr) -> Result<BoundExpr> {
        expr.remap_columns(&self.slots)
            .ok_or_else(|| Error::SqlExec("DML expression reads an unmapped column".into()))
    }

    fn remap_returning(&self, returning: Option<BoundReturning>) -> Result<Option<BoundReturning>> {
        returning
            .map(|r| {
                Ok(BoundReturning {
                    exprs: r
                        .exprs
                        .iter()
                        .map(|e| self.remap(e))
                        .collect::<Result<_>>()?,
                    columns: r.columns,
                })
            })
            .transpose()
    }
}

/// Only the prefix can supply a storage predicate, point key or index bound.
/// Move total guards ahead of immutable calls without crossing a volatile site.
fn dml_predicates(filter: &BoundExpr) -> (Vec<BoundExpr>, usize) {
    let mut terms = split_conjuncts(filter);
    let Some(first) = terms.iter().position(BoundExpr::has_udf) else {
        let n = terms.len();
        return (terms, n);
    };
    let mut movable = true;
    let (guards, suffix): (Vec<_>, Vec<_>) = terms.drain(first..).partition(|expr| {
        expr.visit_nodes(&mut |node| match node {
            BoundExpr::Udf { func, .. } => movable &= func.0.immutable,
            BoundExpr::ScalarFunc { func, .. } => movable &= !func.is_non_deterministic(),
            _ => {}
        });
        movable
            && expr.inferred_type() == Some(DataType::Bool)
            && !VecExpr::from_bound(expr).is_fallible()
    });
    terms.extend(guards);
    let n = terms.len();
    terms.extend(suffix);
    (terms, n)
}

/// Scan `cols` and `_row_id` of the rows that match `filter`. Columns that only the filter reads
/// are scanned but not returned.
fn build_mapped_scan_for_dml(
    db: &SessionCatalog<'_>,
    rel: &BoundRelation,
    table_id: TableId,
    filter: Option<&BoundExpr>,
    cols: &[usize],
    stamps: &mut PlanStamps,
) -> Result<PipelinePlan> {
    let n_user = rel.user_col_count;
    let (conjuncts, prefix) = filter.map(dml_predicates).unwrap_or_default();
    let mut scanned: BTreeSet<usize> = cols.iter().copied().collect();
    for conj in &conjuncts {
        conj.collect_col_refs(&mut scanned);
    }
    scanned.remove(&n_user);
    let projection: Vec<usize> = scanned.into_iter().collect();

    // The scan emits `_row_id` first, then `projection`.
    let mut remap = vec![None; rel.width];
    let mut batch_col_types = vec![DataType::UInt64];
    let mut scan_fields = vec![Field::new(
        "_row_id",
        DataType::UInt64.to_arrow_type(),
        true,
    )];
    for (slot, &col) in projection.iter().enumerate() {
        let c = &rel.columns[col];
        remap[col] = Some(1 + slot);
        batch_col_types.push(c.data_type);
        scan_fields.push(Field::new(&c.name, c.data_type.to_arrow_type(), true));
    }
    remap[n_user] = Some(0);
    let scan_schema = Arc::new(Schema::new(scan_fields));

    let mut bounds = RowIdBounds::default();
    let mut filters = Vec::with_capacity(conjuncts.len());
    for conj in &conjuncts[..prefix] {
        extract_row_id_bound(conj, n_user, &mut bounds);
    }
    for conj in &conjuncts {
        filters.push(conj.remap_columns(&remap).ok_or_else(|| {
            Error::SqlExec("DML predicate reads a column outside its table".into())
        })?);
    }

    // Keep the entire predicate suffix outside storage once a native
    // expression occurs. This preserves guards and releases page latches.
    let mut ops = Vec::new();
    for expr in filters.drain(prefix..) {
        ops.push(OpDesc::Filter {
            predicate: VecExpr::from_bound(&expr),
        });
    }
    let projected_bytes = batch_col_types
        .iter()
        .map(|&ty| stats::estimate_type_bytes(ty))
        .sum();
    let row_id_bounds = usize::from(bounds.lower.is_some()) + usize::from(bounds.upper.is_some());
    let picked = (!rel.indexes.is_empty() && prefix > 0)
        .then(|| db.table_stats(table_id))
        .flatten()
        .and_then(|tstats| {
            let candidates = dml_index_candidates(db, rel, &conjuncts[..prefix]);
            pick_index(candidates, &tstats, projected_bytes, row_id_bounds)
        });
    let (choice, cost) = picked.map_or((None, None), |(path, cost)| (Some(path), cost));
    let use_index = cost.is_none_or(|cost| cost.prefers_index());
    let recheck = cost.is_some()
        && choice.as_ref().is_some_and(|idx| {
            [&idx.range_lower, &idx.range_upper]
                .into_iter()
                .flatten()
                .any(|(expr, _)| expr.has_params())
        });
    let source = if let Some(choice) = choice.as_ref().filter(|_| use_index || recheck) {
        stamps.add_index(choice.index_id, table_id);
        SourceDesc::IndexScan {
            table_id,
            table_name: rel.name.clone(),
            index_id: choice.index_id,
            index_name: choice.index_name.clone(),
            is_unique: choice.is_unique,
            key_col_types: choice.key_col_types.clone(),
            eq_prefix: choice.eq_prefix.clone(),
            range_lower: choice.range_lower.clone(),
            range_upper: choice.range_upper.clone(),
            projection,
            include_row_id: true,
            output_schema: scan_schema,
            filters,
            limit_hint: None,
            cost,
            range_scan: recheck.then(|| Box::new((batch_col_types, bounds))),
        }
    } else {
        SourceDesc::PaxScan {
            table_id,
            table_name: rel.name.clone(),
            projection,
            include_row_id: true,
            batch_col_types,
            row_id_bounds: bounds,
            filters,
            limit_hint: None,
            rejected_index: choice.zip(cost).map(|(path, cost)| (path.index_name, cost)),
        }
    };

    let mut reorder_exprs = Vec::with_capacity(cols.len() + 1);
    let mut out_fields = Vec::with_capacity(cols.len() + 1);
    let mut output_types = Vec::with_capacity(cols.len() + 1);
    for &col in cols {
        let c = &rel.columns[col];
        reorder_exprs.push(VecExpr::Column {
            index: remap[col].expect("returned columns are scanned"),
            name: c.name.clone(),
            data_type: c.data_type,
        });
        out_fields.push(Field::new(&c.name, c.data_type.to_arrow_type(), true));
        output_types.push(c.data_type);
    }
    reorder_exprs.push(VecExpr::Column {
        index: 0,
        name: "_row_id".into(),
        data_type: DataType::UInt64,
    });
    out_fields.push(Field::new(
        "_row_id",
        DataType::UInt64.to_arrow_type(),
        true,
    ));
    output_types.push(DataType::UInt64);

    let output_schema = Arc::new(Schema::new(out_fields));
    ops.push(OpDesc::Project {
        exprs: reorder_exprs,
        output_schema: Arc::clone(&output_schema),
        output_types,
    });
    let plan = PipelinePlan {
        num_spools: 0,
        num_hash_joins: 0,
        num_nljs: 0,
        num_temporal_joins: 0,
        stages: Vec::new(),
        // `ScanUpdate` / `ScanDelete` apply row mutations and emit `RETURNING` rows in scan
        // order, so this plan must reproduce source order exactly on every execution.
        serial: true,
        final_stage: StreamingStageDesc { source, ops },
        output_schema,
    };
    // Trivially valid today (no spools or joins), but the check must not be skippable.
    plan.validate()?;
    Ok(plan)
}

struct IndexScanChoice {
    index_id: IndexId,
    index_name: String,
    is_unique: bool,
    key_col_types: Vec<DataType>,
    eq_prefix: Vec<BoundExpr>,
    range_lower: Option<(BoundExpr, bool)>,
    range_upper: Option<(BoundExpr, bool)>,
}

/// Every index whose leading key columns are constrained by `local_filters`.
fn dml_index_candidates(
    db: &SessionCatalog<'_>,
    rel: &BoundRelation,
    local_filters: &[BoundExpr],
) -> Vec<IndexCandidate<IndexScanChoice>> {
    let n_user = rel.user_col_count;
    let mut eq_map: std::collections::HashMap<usize, BoundExpr> = std::collections::HashMap::new();
    let mut lower_map: std::collections::HashMap<usize, (BoundExpr, bool)> =
        std::collections::HashMap::new();
    let mut upper_map: std::collections::HashMap<usize, (BoundExpr, bool)> =
        std::collections::HashMap::new();

    for conj in local_filters {
        match conj {
            BoundExpr::Binary { left, op, right } => {
                let (col_idx, eff_op, val_expr) = match (left.as_ref(), right.as_ref()) {
                    (BoundExpr::ColumnRef { index, .. }, rhs)
                        if *index < n_user && has_no_col_refs(rhs) =>
                    {
                        (*index, *op, rhs)
                    }
                    (lhs, BoundExpr::ColumnRef { index, .. })
                        if *index < n_user && has_no_col_refs(lhs) =>
                    {
                        let flipped = match op {
                            BinaryOp::Eq => BinaryOp::Eq,
                            BinaryOp::Lt => BinaryOp::Gt,
                            BinaryOp::Le => BinaryOp::Ge,
                            BinaryOp::Gt => BinaryOp::Lt,
                            BinaryOp::Ge => BinaryOp::Le,
                            _ => continue,
                        };
                        (*index, flipped, lhs)
                    }
                    _ => continue,
                };
                let col_type = rel.columns[col_idx].data_type;
                if !expr_compatible_with_index_col(val_expr, col_type) {
                    continue;
                }
                match eff_op {
                    BinaryOp::Eq => {
                        eq_map.entry(col_idx).or_insert_with(|| val_expr.clone());
                    }
                    BinaryOp::Ge => {
                        lower_map.entry(col_idx).or_insert((val_expr.clone(), true));
                    }
                    BinaryOp::Gt => {
                        lower_map
                            .entry(col_idx)
                            .or_insert((val_expr.clone(), false));
                    }
                    BinaryOp::Le => {
                        upper_map.entry(col_idx).or_insert((val_expr.clone(), true));
                    }
                    BinaryOp::Lt => {
                        upper_map
                            .entry(col_idx)
                            .or_insert((val_expr.clone(), false));
                    }
                    _ => {}
                }
            }
            BoundExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if let BoundExpr::ColumnRef { index, .. } = expr.as_ref()
                    && *index < n_user
                    && has_no_col_refs(low)
                    && has_no_col_refs(high)
                {
                    let col_type = rel.columns[*index].data_type;
                    if expr_compatible_with_index_col(low, col_type) {
                        lower_map.entry(*index).or_insert(((**low).clone(), true));
                    }
                    if expr_compatible_with_index_col(high, col_type) {
                        upper_map.entry(*index).or_insert(((**high).clone(), true));
                    }
                }
            }
            _ => {}
        }
    }

    let mut candidates = Vec::new();
    for idx in &rel.indexes {
        let mut eq_prefix = Vec::new();
        let mut key_col_types = Vec::new();
        for &col_idx in &idx.column_indices {
            if let Some(expr) = eq_map.get(&col_idx) {
                eq_prefix.push(expr.clone());
                key_col_types.push(rel.columns[col_idx].data_type);
            } else {
                break;
            }
        }
        let mut range_lower = None;
        let mut range_upper = None;
        if eq_prefix.len() < idx.column_indices.len() {
            let next_col = idx.column_indices[eq_prefix.len()];
            range_lower = lower_map.get(&next_col).cloned();
            range_upper = upper_map.get(&next_col).cloned();
            if range_lower.is_some() || range_upper.is_some() {
                key_col_types.push(rel.columns[next_col].data_type);
            }
        }
        if eq_prefix.is_empty() && range_lower.is_none() && range_upper.is_none() {
            continue;
        }
        let score = scan_score(
            idx,
            eq_prefix.len(),
            range_lower.is_some(),
            range_upper.is_some(),
        );
        let matches = db.index_matches(
            idx,
            &stats::IndexProbe {
                key_col_types: &key_col_types,
                eq_prefix: &eq_prefix,
                range_lower: range_lower.as_ref(),
                range_upper: range_upper.as_ref(),
            },
        );
        candidates.push(IndexCandidate {
            path: IndexScanChoice {
                index_id: idx.index_id,
                index_name: idx.name.clone(),
                is_unique: idx.unique,
                key_col_types,
                eq_prefix,
                range_lower,
                range_upper,
            },
            score,
            matches,
        });
    }
    candidates
}

fn extract_row_id_point_lookup(
    filter: &BoundExpr,
    row_id_slot: usize,
) -> Option<(BoundExpr, Option<BoundExpr>)> {
    let (conjuncts, prefix) = dml_predicates(filter);
    let mut found_idx = None;
    let mut found_expr = None;
    for (i, conj) in conjuncts[..prefix].iter().enumerate() {
        if let BoundExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = conj
        {
            match (left.as_ref(), right.as_ref()) {
                (BoundExpr::ColumnRef { index, .. }, rhs)
                    if *index == row_id_slot && has_no_col_refs(rhs) =>
                {
                    found_idx = Some(i);
                    found_expr = Some(rhs.clone());
                    break;
                }
                (lhs, BoundExpr::ColumnRef { index, .. })
                    if *index == row_id_slot && has_no_col_refs(lhs) =>
                {
                    found_idx = Some(i);
                    found_expr = Some(lhs.clone());
                    break;
                }
                _ => {}
            }
        }
    }
    let idx = found_idx?;
    let residual: Vec<BoundExpr> = conjuncts
        .into_iter()
        .enumerate()
        .filter_map(|(i, e)| (i != idx).then_some(e))
        .collect();
    Some((found_expr.unwrap(), combine_conjuncts(residual)))
}

fn extract_row_id_bound(conj: &BoundExpr, row_id_slot: usize, bounds: &mut RowIdBounds) {
    let BoundExpr::Binary { left, op, right } = conj else {
        return;
    };
    let (effective_op, val_expr) = match (left.as_ref(), right.as_ref()) {
        (BoundExpr::ColumnRef { index, .. }, rhs)
            if *index == row_id_slot && has_no_col_refs(rhs) =>
        {
            (*op, rhs.clone())
        }
        (lhs, BoundExpr::ColumnRef { index, .. })
            if *index == row_id_slot && has_no_col_refs(lhs) =>
        {
            let flipped = match op {
                BinaryOp::Eq => BinaryOp::Eq,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::Le => BinaryOp::Ge,
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Ge => BinaryOp::Le,
                _ => return,
            };
            (flipped, lhs.clone())
        }
        _ => return,
    };
    match effective_op {
        BinaryOp::Eq => {
            bounds.lower = Some((val_expr.clone(), true));
            bounds.upper = Some((val_expr, true));
        }
        BinaryOp::Ge => bounds.lower = Some((val_expr, true)),
        BinaryOp::Gt => bounds.lower = Some((val_expr, false)),
        BinaryOp::Le => bounds.upper = Some((val_expr, true)),
        BinaryOp::Lt => bounds.upper = Some((val_expr, false)),
        _ => {}
    }
}

fn has_no_col_refs(expr: &BoundExpr) -> bool {
    let mut refs = BTreeSet::new();
    expr.collect_col_refs(&mut refs);
    refs.is_empty() && !expr.has_udf()
}

// =========================================================================
// EXPLAIN Formatting
// =========================================================================

impl ViewWritePlan {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        let (view, event) = (&self.view, self.event.name());
        let (condition, input, actions) = match &self.route {
            ViewRoutePlan::Table(plan) => {
                let _ = writeln!(out, "{pad}TableWrite [table={view}, event={event}]");
                return plan.fmt_explain(out, indent + 1);
            }
            ViewRoutePlan::Automatic {
                table,
                checks,
                plan,
            } => {
                let _ = writeln!(
                    out,
                    "{pad}ViewWrite [view={view}, event={event}, route=automatic, table={table}]"
                );
                for check in checks {
                    let _ = writeln!(
                        out,
                        "{pad}  Check [view={}, filter={}]",
                        check.view, check.predicate
                    );
                }
                return plan.fmt_explain(out, indent + 1);
            }
            ViewRoutePlan::Trigger(t) => {
                let _ = writeln!(
                    out,
                    "{pad}ViewWrite [view={view}, event={event}, route=trigger, trigger={}]",
                    t.trigger
                );
                (&t.condition, &t.input, &t.actions)
            }
        };
        if let Some(condition) = condition {
            let _ = writeln!(out, "{pad}  When [{condition}]");
        }
        match input {
            TriggerInputPlan::Values { rows, .. } => {
                let _ = writeln!(out, "{pad}  Rows [values={}]", rows.len());
            }
            TriggerInputPlan::Query { plan, .. }
            | TriggerInputPlan::Update { plan, .. }
            | TriggerInputPlan::Delete { plan } => {
                let _ = writeln!(out, "{pad}  Rows");
                plan.fmt_explain(out, indent + 2);
            }
        }
        for (i, action) in actions.iter().enumerate() {
            if !out.ends_with('\n') {
                out.push('\n');
            }
            let _ = writeln!(out, "{pad}  Action {}", i + 1);
            action.fmt_explain(out, indent + 2);
        }
    }
}

impl PhysicalPlan {
    /// Format a human-readable tree for `EXPLAIN <statement>`.
    pub fn explain(&self) -> String {
        let mut out = String::new();
        self.fmt_explain(&mut out, 0);
        out
    }

    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            PhysicalPlan::PointGet {
                table_name,
                row_id_expr,
                projection,
                residual_filter,
                output_exprs,
                ..
            } => {
                for expr in output_exprs.iter().filter(|e| e.has_udf()) {
                    let _ = writeln!(out, "{pad}Project [{expr}]");
                }
                let _ = write!(
                    out,
                    "{pad}PointGet [table={table_name}, row_id={row_id_expr}, projection={projection:?}"
                );
                if let Some(f) = residual_filter {
                    let _ = write!(out, ", filter={f}");
                }
                out.push(']');
            }
            PhysicalPlan::Query { plan, .. } => {
                plan.fmt_explain(out, indent);
            }
            PhysicalPlan::ValuesInsert {
                table_name,
                rows,
                on_conflict,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}ValuesInsert [table={table_name}, rows={}",
                    rows.len()
                );
                if on_conflict.is_some() {
                    let _ = write!(out, ", on_conflict=true");
                }
                out.push(']');
            }
            PhysicalPlan::InsertSelect {
                table_name,
                plan,
                on_conflict,
                ..
            } => {
                if on_conflict.is_some() {
                    let _ = writeln!(
                        out,
                        "{pad}InsertSelect [table={table_name}, on_conflict=true]"
                    );
                } else {
                    let _ = writeln!(out, "{pad}InsertSelect [table={table_name}]");
                }
                plan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::PointUpdate {
                table_name,
                row_id_expr,
                assignments,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PointUpdate [table={table_name}, row_id={row_id_expr}, cols={}]",
                    assignments.len()
                );
            }
            PhysicalPlan::ScanUpdate {
                table_name,
                scan,
                assignments,
                ..
            } => {
                let _ = writeln!(
                    out,
                    "{pad}ScanUpdate [table={table_name}, cols={}]",
                    assignments.len()
                );
                scan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::JoinUpdate {
                table_name,
                assign_cols,
                plan,
                ..
            } => {
                let _ = writeln!(
                    out,
                    "{pad}JoinUpdate [table={table_name}, cols={}]",
                    assign_cols.len()
                );
                plan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::PointDelete {
                table_name,
                row_id_expr,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PointDelete [table={table_name}, row_id={row_id_expr}]"
                );
            }
            PhysicalPlan::ScanDelete {
                table_name, scan, ..
            } => {
                let _ = writeln!(out, "{pad}ScanDelete [table={table_name}]");
                scan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::JoinDelete {
                table_name, plan, ..
            } => {
                let _ = writeln!(out, "{pad}JoinDelete [table={table_name}]");
                plan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::Merge { merge, plan } => {
                let _ = writeln!(
                    out,
                    "{pad}Merge [table={}, clauses={}]",
                    merge.table_name,
                    merge.clauses.len()
                );
                plan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::CreateTable { name, .. } => {
                let _ = write!(out, "{pad}CreateTable [table={name}]");
            }
            PhysicalPlan::CreateTableAs {
                name,
                with_data,
                plan,
                ..
            } => {
                let _ = writeln!(
                    out,
                    "{pad}CreateTableAs [table={name}, with_data={with_data}]"
                );
                plan.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::Truncate { tables } => {
                let _ = write!(out, "{pad}Truncate [tables={}]", tables.join(", "));
            }
            PhysicalPlan::RenameTable { table_id, new_name } => {
                let _ = write!(
                    out,
                    "{pad}RenameTable [table={}, name={new_name}]",
                    table_id.0
                );
            }
            PhysicalPlan::AlterTableAddColumn {
                table_name, column, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}AlterTableAddColumn [table={table_name}, column={}]",
                    column.name
                );
            }
            PhysicalPlan::AlterDatabaseSetCdc { action } => {
                let _ = write!(out, "{pad}AlterDatabaseSetCdc [action={action:?}]");
            }
            PhysicalPlan::AlterTableSetCdc {
                table_name, enable, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}AlterTableSetCdc [table={table_name}, enable={enable}]"
                );
            }
            PhysicalPlan::AlterTableSetCdcRetention {
                table_name, action, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}AlterTableSetCdcRetention [table={table_name}, action={action:?}]"
                );
            }
            PhysicalPlan::AlterViewSetTtl {
                view_name,
                ttl_secs,
            } => {
                let _ = write!(
                    out,
                    "{pad}AlterViewSetTtl [view={view_name}, ttl_secs={ttl_secs:?}]"
                );
            }
            PhysicalPlan::AlterViewSetCdcRetention {
                view_name, action, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}AlterViewSetCdcRetention [view={view_name}, action={action:?}]"
                );
            }
            PhysicalPlan::ShowCdcConfig => {
                let _ = write!(out, "{pad}ShowCdcConfig");
            }
            PhysicalPlan::ShowCdcObjects => {
                let _ = write!(out, "{pad}ShowCdcObjects");
            }
            PhysicalPlan::ShowIngestStreams => {
                let _ = write!(out, "{pad}ShowIngestStreams");
            }
            PhysicalPlan::ShowSubscriptions => {
                let _ = write!(out, "{pad}ShowSubscriptions");
            }
            PhysicalPlan::ChangeRights(statement) => {
                let _ = write!(out, "{pad}ChangeRights [{}]", statement.tag());
            }
            PhysicalPlan::ShowUsers => {
                let _ = write!(out, "{pad}ShowUsers");
            }
            PhysicalPlan::ShowGrants { .. } => {
                let _ = write!(out, "{pad}ShowGrants");
            }
            PhysicalPlan::CreateFunction { spec, file } => {
                let params: Vec<&str> = spec.parameters.iter().map(|t| t.name()).collect();
                let _ = write!(
                    out,
                    "{pad}CreateFunction [name={}, signature=({}) -> {}, export={}, immutable={}, bytes={}]",
                    spec.name,
                    params.join(", "),
                    spec.return_type.name(),
                    spec.export.as_deref().unwrap_or(&spec.name),
                    spec.immutable,
                    file.0.len()
                );
            }
            PhysicalPlan::DropFunction { name, if_exists } => {
                let _ = write!(
                    out,
                    "{pad}DropFunction [name={name}, if_exists={if_exists}]"
                );
            }
            PhysicalPlan::ShowFunctions => {
                let _ = write!(out, "{pad}ShowFunctions");
            }
            PhysicalPlan::DropTable { name, .. } => {
                let _ = write!(out, "{pad}DropTable [table={name}]");
            }
            PhysicalPlan::CreateIndex {
                name,
                table_name,
                unique,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}CreateIndex [index={name}, table={table_name}, unique={unique}]"
                );
            }
            PhysicalPlan::DropIndex { name, .. } => {
                let _ = write!(out, "{pad}DropIndex [index={name}]");
            }
            PhysicalPlan::ShowIndexes { table_name } => {
                let _ = write!(out, "{pad}ShowIndexes [table={table_name:?}]");
            }
            PhysicalPlan::CreateMaterializedView { name, options, .. } => {
                let _ = write!(
                    out,
                    "{pad}CreateMaterializedView [view={name}, refresh={:?}",
                    options.refresh_mode
                );
                if let RequestedStorage::InMemory {
                    limit_bytes,
                    limit_step_ms,
                    contents,
                } = options.storage
                {
                    out.push_str(", in_memory");
                    if let Some(bytes) = limit_bytes {
                        let _ = write!(out, ", limit_bytes={bytes}");
                    }
                    if let Some(ms) = limit_step_ms {
                        let _ = write!(out, ", limit_step_ms={ms}");
                    }
                    if !contents {
                        out.push_str(", contents=none");
                    }
                }
                if let Some(ttl) = options.ttl_secs {
                    let _ = write!(out, ", ttl_secs={ttl}");
                }
                out.push(']');
            }
            PhysicalPlan::CreateView { entry, .. } => {
                let _ = write!(out, "{pad}CreateView [view={}]", entry.name);
            }
            PhysicalPlan::CreateTrigger { view, trigger, .. } => {
                let _ = write!(
                    out,
                    "{pad}CreateTrigger [trigger={}, view={view}, event={}, actions={}]",
                    trigger.name,
                    trigger.event.name(),
                    trigger.actions.len()
                );
            }
            PhysicalPlan::DropTrigger { view, name, .. } => {
                let _ = write!(out, "{pad}DropTrigger [trigger={name}, view={view}]");
            }
            PhysicalPlan::ShowTriggers { view } => {
                let _ = write!(out, "{pad}ShowTriggers [view={view:?}]");
            }
            PhysicalPlan::ViewWrite(write) => write.fmt_explain(out, indent),
            PhysicalPlan::DropView { name, .. } => {
                let _ = write!(out, "{pad}DropView [view={name}]");
            }
            PhysicalPlan::DropMaterializedView { name, .. } => {
                let _ = write!(out, "{pad}DropMaterializedView [view={name}]");
            }
            PhysicalPlan::BeginTxn => {
                let _ = write!(out, "{pad}BeginTxn");
            }
            PhysicalPlan::CommitTxn => {
                let _ = write!(out, "{pad}CommitTxn");
            }
            PhysicalPlan::RollbackTxn => {
                let _ = write!(out, "{pad}RollbackTxn");
            }
            PhysicalPlan::ShowTables => {
                let _ = write!(out, "{pad}ShowTables");
            }
            PhysicalPlan::DescribeTable { name } => {
                let _ = write!(out, "{pad}DescribeTable [table={name}]");
            }
            PhysicalPlan::Vacuum { table_name } => {
                let _ = write!(out, "{pad}Vacuum [table={table_name:?}]");
            }
            PhysicalPlan::Checkpoint => {
                let _ = write!(out, "{pad}Checkpoint");
            }
            PhysicalPlan::SetSetting { key, local, .. } => {
                let scope = if *local { "LOCAL" } else { "SESSION" };
                let _ = write!(out, "{pad}SetSetting [scope={scope}, name={}]", key.name());
            }
            PhysicalPlan::ResetSetting { key } => {
                let name = key.map_or("ALL", |k| k.name());
                let _ = write!(out, "{pad}ResetSetting [name={name}]");
            }
            PhysicalPlan::ShowSetting { key } => {
                let name = key.map_or("ALL", |k| k.name());
                let _ = write!(out, "{pad}ShowSetting [name={name}]");
            }
            PhysicalPlan::Explain(inner) => {
                let _ = writeln!(out, "{pad}Explain");
                inner.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::ExplainAnalyze(inner) => {
                let _ = writeln!(out, "{pad}ExplainAnalyze");
                inner.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::ExplainText(text) => {
                out.push_str(text);
            }
        }
    }
}
