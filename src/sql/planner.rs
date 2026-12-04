//! Target lowering from optimized `PlanGraph` -> `PhysicalPlan` / `QueryNode`
//! (with OLTP fast paths, `IndexScan`, `IndexNestedLoopJoin`, CTE spooling, and `EXPLAIN`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Weak;

use crate::db::Database;
use crate::error::{Error, Result};
use crate::sql::binder::{
    BoundAggregate, BoundConflictTarget, BoundDelete, BoundInsert, BoundInsertSource,
    BoundOnConflict, BoundOrderBy, BoundQuery, BoundRelation, BoundReturning, BoundStatement,
    BoundTableIndexSpec, BoundUpdate, ExplainMode, JoinKind, WindowFrameSpec, WindowFuncKind,
};
use crate::sql::expr::{BinaryOp, BoundExpr, combine_conjuncts, split_conjuncts};
use crate::sql::ir::lower::lower_query;
use crate::sql::ir::{
    ColId, JoinEqKey, MirExpr, MirRowIdBounds, NodeId, PlanGraph, RelNode, TableColRef,
};
use crate::sql::opt::access_path::extract_row_id_point_lookup as mir_extract_row_id_point_lookup;
use crate::sql::opt::{self, stats};
use crate::sql::types::ColumnMeta;
use crate::sql::views::view_columns;
use crate::types::{ColumnDef, DataType, IndexId, TableId, TableSchema};

#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub plan: PhysicalPlan,
    /// `(table_id, schema_version)` pairs validated before execution.
    pub schema_stamps: Vec<(TableId, u32)>,
    /// Named view registrations referenced by the bound statement.
    pub view_stamps: Vec<(String, u64)>,
    /// `(index_id, table_id)` pairs validated before execution.
    pub index_stamps: Vec<(IndexId, TableId)>,
    pub(crate) database: Option<Weak<Database>>,
}

#[derive(Debug, Clone)]
pub struct BoundWindowFunc {
    pub func: WindowFuncKind,
    pub args: Vec<BoundExpr>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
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
        include_weight: bool,
        residual_filter: Option<BoundExpr>,
        output_exprs: Vec<BoundExpr>,
        output_columns: Vec<ColumnMeta>,
    },
    /// General query operator tree (plus topologically-ordered shared CTE/domain spools).
    Query {
        cte_spools: Vec<QueryNode>,
        root: Box<QueryNode>,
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
        cte_spools: Vec<QueryNode>,
        input: Box<QueryNode>,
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
        scan: Box<QueryNode>,
        assignments: Vec<(usize, BoundExpr)>,
        returning: Option<BoundReturning>,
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
        scan: Box<QueryNode>,
        returning: Option<BoundReturning>,
    },
    CreateTable {
        name: String,
        columns: Vec<ColumnDef>,
        indexes: Vec<BoundTableIndexSpec>,
        if_not_exists: bool,
    },
    AlterTableAddColumn {
        table_name: String,
        table_id: TableId,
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
        query: Box<BoundQuery>,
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
    Explain(Box<PhysicalPlan>),
    /// Pre-formatted `EXPLAIN LOGICAL` output.
    ExplainText(String),
}

/// Optional `RowId` range constraint extracted from `WHERE _row_id >= / > / <= / < ...`.
#[derive(Debug, Clone, Default)]
pub struct RowIdBounds {
    pub lower: Option<(BoundExpr, bool)>,
    pub upper: Option<(BoundExpr, bool)>,
}

#[derive(Debug, Clone)]
pub enum QueryNode {
    /// Zero-row relation.
    Empty,
    /// Constant / expression row source (`VALUES (...)` or 1-row 0-col empty row for `SELECT 1 + 2`).
    Values {
        rows: Vec<Vec<BoundExpr>>,
    },
    /// Reference to a shared CTE / decorrelation domain evaluated once in `cte_spools[spool_id]`.
    SpoolRef {
        spool_id: usize,
    },
    /// Vectorized PAX leaf scan with projection, `RowId` range, and `ColumnPredicate` pushdown.
    PaxScan {
        table_id: TableId,
        table_name: String,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        batch_col_types: Vec<DataType>,
        row_id_bounds: RowIdBounds,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
    },
    /// Secondary B+ tree index scan followed by projected PAX point lookups + MVCC recheck.
    IndexScan {
        table_id: TableId,
        table_name: String,
        index_id: IndexId,
        index_name: String,
        is_unique: bool,
        key_col_types: Vec<DataType>,
        eq_prefix: Vec<BoundExpr>,
        range_lower: Option<(BoundExpr, bool)>,
        range_upper: Option<(BoundExpr, bool)>,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
    },
    /// Scan a registered live DBSP materialized view snapshot.
    ViewScan {
        view_name: String,
        registration_id: u64,
        width: usize,
        filter: Option<BoundExpr>,
    },
    Filter {
        input: Box<QueryNode>,
        predicate: BoundExpr,
    },
    Project {
        input: Box<QueryNode>,
        exprs: Vec<BoundExpr>,
    },
    UnionAll {
        inputs: Vec<QueryNode>,
    },
    /// Z-set distinct over positive (+1) and negated (-1) inputs (used by `EXCEPT`).
    ZSetDistinct {
        positive: Vec<QueryNode>,
        negative: Vec<QueryNode>,
    },
    HashJoin {
        left: Box<QueryNode>,
        right: Box<QueryNode>,
        kind: JoinKind,
        left_width: usize,
        right_width: usize,
        left_keys: Vec<BoundExpr>,
        right_keys: Vec<BoundExpr>,
        null_safe: Vec<bool>,
        residual_on: Option<BoundExpr>,
    },
    /// Index nested-loop join probing a right-side secondary B+ tree index per outer row.
    IndexNestedLoopJoin {
        left: Box<QueryNode>,
        kind: JoinKind,
        left_width: usize,
        right_width: usize,
        right_table_id: TableId,
        right_table_name: String,
        right_index_id: IndexId,
        right_index_name: String,
        key_col_types: Vec<DataType>,
        probe_exprs: Vec<BoundExpr>,
        right_projection: Vec<usize>,
        right_include_row_id: bool,
        right_include_weight: bool,
        right_widen_exprs: Vec<BoundExpr>,
        right_filters: Vec<BoundExpr>,
        residual_on: Option<BoundExpr>,
    },
    NestedLoopJoin {
        left: Box<QueryNode>,
        right: Box<QueryNode>,
        kind: JoinKind,
        left_width: usize,
        right_width: usize,
        on: Option<BoundExpr>,
    },
    HashAggregate {
        input: Box<QueryNode>,
        group_by: Vec<BoundExpr>,
        aggregates: Vec<BoundAggregate>,
        having: Option<BoundExpr>,
        post_select: Vec<BoundExpr>,
    },
    Distinct {
        input: Box<QueryNode>,
    },
    Window {
        input: Box<QueryNode>,
        partition_by: Vec<BoundExpr>,
        order_by: Vec<BoundOrderBy>,
        funcs: Vec<BoundWindowFunc>,
    },
    Sort {
        input: Box<QueryNode>,
        order_by: Vec<BoundOrderBy>,
    },
    LimitOffset {
        input: Box<QueryNode>,
        limit: Option<BoundExpr>,
        offset: Option<BoundExpr>,
    },
}

/// Optimize and plan a bound SQL statement into a cached `PreparedStatement`.
pub fn plan_statement(db: &Database, stmt: BoundStatement) -> Result<PreparedStatement> {
    plan_statement_with_mode(db, stmt, true)
}

/// Plan a bound SQL statement using only Phase 1 decorrelation (no logical rewrites,
/// join reordering, or index shortcuts), for differential equivalence testing.
pub fn plan_statement_unoptimized(
    db: &Database,
    stmt: BoundStatement,
) -> Result<PreparedStatement> {
    plan_statement_with_mode(db, stmt, false)
}

fn plan_statement_with_mode(
    db: &Database,
    stmt: BoundStatement,
    optimize_enabled: bool,
) -> Result<PreparedStatement> {
    let mut stamps = Vec::new();
    let mut view_stamps = Vec::new();
    let mut index_stamps = Vec::new();
    let plan = plan_stmt_inner(
        db,
        stmt,
        optimize_enabled,
        &mut stamps,
        &mut view_stamps,
        &mut index_stamps,
    )?;
    Ok(PreparedStatement {
        plan,
        schema_stamps: stamps,
        view_stamps,
        index_stamps,
        database: None,
    })
}

fn push_stamp(stamps: &mut Vec<(TableId, u32)>, tid: TableId, ver: u32) {
    if !stamps.iter().any(|&(t, _)| t == tid) {
        stamps.push((tid, ver));
    }
}

fn push_view_stamp(view_stamps: &mut Vec<(String, u64)>, name: String, reg_id: u64) {
    if !view_stamps.iter().any(|(n, r)| n == &name && *r == reg_id) {
        view_stamps.push((name, reg_id));
    }
}

fn push_index_stamp(index_stamps: &mut Vec<(IndexId, TableId)>, iid: IndexId, tid: TableId) {
    if !index_stamps.iter().any(|&(i, _)| i == iid) {
        index_stamps.push((iid, tid));
    }
}

fn plan_stmt_inner(
    db: &Database,
    stmt: BoundStatement,
    optimize_enabled: bool,
    stamps: &mut Vec<(TableId, u32)>,
    view_stamps: &mut Vec<(String, u64)>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<PhysicalPlan> {
    match stmt {
        BoundStatement::Query(q) => {
            plan_query_top(db, q, optimize_enabled, stamps, view_stamps, index_stamps)
        }
        BoundStatement::Insert(ins) => {
            plan_insert(db, ins, optimize_enabled, stamps, view_stamps, index_stamps)
        }
        BoundStatement::Update(upd) => plan_update(upd, stamps, index_stamps),
        BoundStatement::Delete(del) => plan_delete(del, stamps, index_stamps),
        BoundStatement::CreateTable {
            name,
            columns,
            indexes,
            if_not_exists,
        } => Ok(PhysicalPlan::CreateTable {
            name,
            columns,
            indexes,
            if_not_exists,
        }),
        BoundStatement::AlterTableAddColumn {
            table_name,
            table_id,
            schema_version,
            column,
        } => {
            push_stamp(stamps, table_id, schema_version);
            Ok(PhysicalPlan::AlterTableAddColumn {
                table_name,
                table_id,
                column,
            })
        }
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
            push_stamp(stamps, table_id, schema_version);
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
        BoundStatement::CreateMaterializedView {
            name,
            query,
            if_not_exists,
        } => {
            // Collect stamps by lowering the view query (validating references).
            let raw = lower_query(&query)?;
            collect_graph_stamps(&raw, stamps, view_stamps);
            Ok(PhysicalPlan::CreateMaterializedView {
                name,
                query: Box::new(query),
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
        BoundStatement::Explain { mode, statement } => match mode {
            ExplainMode::Physical => {
                let p = plan_stmt_inner(
                    db,
                    *statement,
                    optimize_enabled,
                    stamps,
                    view_stamps,
                    index_stamps,
                )?;
                Ok(PhysicalPlan::Explain(Box::new(p)))
            }
            ExplainMode::Logical => match *statement {
                BoundStatement::Query(q) => {
                    let raw = lower_query(&q)?;
                    let graph = if optimize_enabled {
                        opt::optimize(raw, db)?
                    } else {
                        opt::decorrelate_only(raw)?
                    };
                    collect_graph_stamps(&graph, stamps, view_stamps);
                    let meta = stats::compute_meta(&graph, db)?;
                    Ok(PhysicalPlan::ExplainText(
                        graph.explain_logical(Some(&meta)),
                    ))
                }
                BoundStatement::Insert(BoundInsert {
                    source: BoundInsertSource::Query(q),
                    ..
                }) => {
                    let raw = lower_query(&q)?;
                    let graph = if optimize_enabled {
                        opt::optimize(raw, db)?
                    } else {
                        opt::decorrelate_only(raw)?
                    };
                    collect_graph_stamps(&graph, stamps, view_stamps);
                    let meta = stats::compute_meta(&graph, db)?;
                    Ok(PhysicalPlan::ExplainText(
                        graph.explain_logical(Some(&meta)),
                    ))
                }
                other => {
                    let p = plan_stmt_inner(
                        db,
                        other,
                        optimize_enabled,
                        stamps,
                        view_stamps,
                        index_stamps,
                    )?;
                    Ok(PhysicalPlan::ExplainText(p.explain()))
                }
            },
        },
    }
}

fn collect_graph_stamps(
    graph: &PlanGraph,
    stamps: &mut Vec<(TableId, u32)>,
    view_stamps: &mut Vec<(String, u64)>,
) {
    let Ok(topo) = graph.topological_order() else {
        return;
    };
    for id in topo {
        match graph.node(id) {
            RelNode::Scan {
                table_id,
                schema_version,
                ..
            } => {
                push_stamp(stamps, *table_id, *schema_version);
            }
            RelNode::ViewScan {
                view_name,
                registration_id,
                ..
            } => {
                push_view_stamp(view_stamps, view_name.clone(), *registration_id);
            }
            _ => {}
        }
    }
}

fn plan_query_top(
    db: &Database,
    q: BoundQuery,
    optimize_enabled: bool,
    stamps: &mut Vec<(TableId, u32)>,
    view_stamps: &mut Vec<(String, u64)>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<PhysicalPlan> {
    let output_columns = q.output_columns.clone();
    let raw = lower_query(&q)?;
    // Collect stamps from the raw graph too so prepared statement invalidation still triggers
    // even if constant folding / Empty propagation eliminated a table scan!
    collect_graph_stamps(&raw, stamps, view_stamps);

    let graph = if optimize_enabled {
        opt::optimize(raw, db)?
    } else {
        opt::decorrelate_only(raw)?
    };
    collect_graph_stamps(&graph, stamps, view_stamps);

    if optimize_enabled && let Some(pg) = try_lower_point_get(&graph, &output_columns)? {
        return Ok(pg);
    }

    let (cte_spools, root) = lower_graph_to_query_node(db, &graph, optimize_enabled, index_stamps)?;
    Ok(PhysicalPlan::Query {
        cte_spools,
        root: Box::new(root),
        output_columns,
    })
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

    // PointGet compact row layout: `[projection...][(_row_id)?][(_weight)?]`
    let mut projection = Vec::new();
    let mut col_slots: BTreeMap<ColId, usize> = BTreeMap::new();
    let mut include_row_id = false;
    let mut include_weight = false;
    let mut rid_col_id = None;
    let mut wt_col_id = None;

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
            TableColRef::Weight => {
                include_weight = true;
                wt_col_id = Some(cid);
            }
        }
    }
    let mut next_slot = projection.len();
    if include_row_id {
        col_slots.insert(rid_col_id.unwrap(), next_slot);
        next_slot += 1;
    }
    if include_weight {
        col_slots.insert(wt_col_id.unwrap(), next_slot);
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
        include_weight,
        residual_filter,
        output_exprs,
        output_columns: output_columns.to_vec(),
    }))
}

struct PhysicalLowerer<'a> {
    db: &'a Database,
    graph: &'a PlanGraph,
    schemas: Vec<Vec<ColId>>,
    ref_counts: Vec<u32>,
    optimize_enabled: bool,
    index_stamps: &'a mut Vec<(IndexId, TableId)>,
    cte_spools: Vec<QueryNode>,
    spool_ids: BTreeMap<NodeId, (usize, Vec<ColId>)>,
}

fn lower_graph_to_query_node(
    db: &Database,
    graph: &PlanGraph,
    optimize_enabled: bool,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<(Vec<QueryNode>, QueryNode)> {
    let schemas = graph.compute_output_schemas()?;
    let ref_counts = graph.compute_ref_counts();
    let topo = graph.topological_order()?;

    let mut lowerer = PhysicalLowerer {
        db,
        graph,
        schemas,
        ref_counts,
        optimize_enabled,
        index_stamps,
        cte_spools: Vec::new(),
        spool_ids: BTreeMap::new(),
    };

    // Materialize shared DAG nodes (`ref_count > 1`, excluding root) in topological order.
    for &id in &topo {
        if id != graph.root && lowerer.ref_counts[id.0 as usize] > 1 {
            let (qnode, cols) = lowerer.lower_node_uncached(id, None)?;
            let spool_id = lowerer.cte_spools.len();
            lowerer.cte_spools.push(qnode);
            lowerer.spool_ids.insert(id, (spool_id, cols));
        }
    }

    let (mut root_node, root_cols) = lowerer.lower_node(graph.root, None)?;

    // Align final row layout to `graph.output_cols` if order/subset differs.
    if root_cols != graph.output_cols {
        let slots = cols_to_slot_map(&root_cols);
        let exprs = graph
            .output_cols
            .iter()
            .map(|&c| MirExpr::Col(c).to_bound_expr(&slots, &graph.cols))
            .collect::<Result<Vec<_>>>()?;
        root_node = QueryNode::Project {
            input: Box::new(root_node),
            exprs,
        };
    }

    Ok((lowerer.cte_spools, root_node))
}

impl<'a> PhysicalLowerer<'a> {
    fn lower_node(
        &mut self,
        id: NodeId,
        limit_hint: Option<BoundExpr>,
    ) -> Result<(QueryNode, Vec<ColId>)> {
        if let Some((spool_id, cols)) = self.spool_ids.get(&id) {
            return Ok((
                QueryNode::SpoolRef {
                    spool_id: *spool_id,
                },
                cols.clone(),
            ));
        }
        self.lower_node_uncached(id, limit_hint)
    }

    fn lower_node_uncached(
        &mut self,
        id: NodeId,
        limit_hint: Option<BoundExpr>,
    ) -> Result<(QueryNode, Vec<ColId>)> {
        match self.graph.node(id) {
            RelNode::Empty { cols } => Ok((QueryNode::Empty, cols.clone())),
            RelNode::Values { cols, rows } => {
                let empty_slots = BTreeMap::new();
                let mut bound_rows = Vec::with_capacity(rows.len());
                for r in rows {
                    let mut br = Vec::with_capacity(r.len());
                    for e in r {
                        br.push(e.to_bound_expr(&empty_slots, &self.graph.cols)?);
                    }
                    bound_rows.push(br);
                }
                Ok((QueryNode::Values { rows: bound_rows }, cols.clone()))
            }
            RelNode::Scan {
                table_id,
                table_name,
                cols,
                row_id_range,
                pushed_filters,
                index_hint,
                ..
            } => {
                // Canonical scan row layout: `[_row_id?][_weight?][projection...]`
                let mut projection = Vec::new();
                let mut user_cids = Vec::new();
                let mut rid_cid = None;
                let mut wt_cid = None;
                for &(tcr, cid) in cols {
                    match tcr {
                        TableColRef::User(u) => {
                            projection.push(u);
                            user_cids.push(cid);
                        }
                        TableColRef::RowId => rid_cid = Some(cid),
                        TableColRef::Weight => wt_cid = Some(cid),
                    }
                }
                let include_row_id = rid_cid.is_some();
                let include_weight = wt_cid.is_some();

                let mut scan_cols = Vec::with_capacity(cols.len());
                let mut batch_col_types = Vec::with_capacity(cols.len());
                if let Some(c) = rid_cid {
                    scan_cols.push(c);
                    batch_col_types.push(DataType::UInt64);
                }
                if let Some(c) = wt_cid {
                    scan_cols.push(c);
                    batch_col_types.push(DataType::Int64);
                }
                for c in user_cids {
                    scan_cols.push(c);
                    batch_col_types.push(self.graph.col_info(c).data_type);
                }

                let slots = cols_to_slot_map(&scan_cols);
                let filters = pushed_filters
                    .iter()
                    .map(|f| f.to_bound_expr(&slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;

                let empty_slots = BTreeMap::new();
                let node = if self.optimize_enabled
                    && let Some(idx) = index_hint
                {
                    push_index_stamp(self.index_stamps, idx.index_id, *table_id);
                    let eq_prefix = idx
                        .eq_prefix
                        .iter()
                        .map(|e| e.to_bound_expr(&empty_slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    let range_lower = idx
                        .range_lower
                        .as_ref()
                        .map(|(e, incl)| {
                            Ok::<_, Error>((
                                e.to_bound_expr(&empty_slots, &self.graph.cols)?,
                                *incl,
                            ))
                        })
                        .transpose()?;
                    let range_upper = idx
                        .range_upper
                        .as_ref()
                        .map(|(e, incl)| {
                            Ok::<_, Error>((
                                e.to_bound_expr(&empty_slots, &self.graph.cols)?,
                                *incl,
                            ))
                        })
                        .transpose()?;
                    QueryNode::IndexScan {
                        table_id: *table_id,
                        table_name: table_name.clone(),
                        index_id: idx.index_id,
                        index_name: idx.index_name.clone(),
                        is_unique: idx.is_unique,
                        key_col_types: idx.key_col_types.clone(),
                        eq_prefix,
                        range_lower,
                        range_upper,
                        projection,
                        include_row_id,
                        include_weight,
                        filters,
                        limit_hint,
                    }
                } else {
                    let row_id_bounds = match row_id_range {
                        Some(rr) => lower_row_id_bounds(rr, &self.graph.cols)?,
                        None => RowIdBounds::default(),
                    };
                    QueryNode::PaxScan {
                        table_id: *table_id,
                        table_name: table_name.clone(),
                        projection,
                        include_row_id,
                        include_weight,
                        batch_col_types,
                        row_id_bounds,
                        filters,
                        limit_hint,
                    }
                };

                // Reorder columns if `scan_cols` differs from `cols` order? No: return `scan_cols`
                // directly because every parent resolves via `cols_to_slot_map(&child_cols)`!
                Ok((node, scan_cols))
            }
            RelNode::ViewScan {
                view_name,
                registration_id,
                cols,
            } => {
                let full_width = self
                    .db
                    .get_view(view_name)
                    .and_then(|v| view_columns(self.db, &v).ok())
                    .map_or(cols.len(), |c| c.len());
                let scan = QueryNode::ViewScan {
                    view_name: view_name.clone(),
                    registration_id: *registration_id,
                    width: full_width,
                    filter: None,
                };
                let is_full_identity = cols.len() == full_width
                    && cols.iter().enumerate().all(|(i, &(v_idx, _))| i == v_idx);
                let out_cols: Vec<ColId> = cols.iter().map(|(_, c)| *c).collect();
                if is_full_identity {
                    Ok((scan, out_cols))
                } else {
                    let exprs: Vec<BoundExpr> = cols
                        .iter()
                        .map(|&(v_idx, cid)| {
                            let info = self.graph.col_info(cid);
                            BoundExpr::ColumnRef {
                                index: v_idx,
                                name: info.name.clone(),
                                data_type: info.data_type,
                            }
                        })
                        .collect();
                    Ok((
                        QueryNode::Project {
                            input: Box::new(scan),
                            exprs,
                        },
                        out_cols,
                    ))
                }
            }
            RelNode::Filter { input, predicates } => {
                let (in_node, in_cols) = self.lower_node(*input, None)?;
                let slots = cols_to_slot_map(&in_cols);
                let bound_preds = predicates
                    .iter()
                    .map(|p| p.to_bound_expr(&slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let Some(pred) = combine_conjuncts(bound_preds) else {
                    return Ok((in_node, in_cols));
                };
                Ok((
                    QueryNode::Filter {
                        input: Box::new(in_node),
                        predicate: pred,
                    },
                    in_cols,
                ))
            }
            RelNode::Project { input, exprs } => {
                let (in_node, in_cols) = self.lower_node(*input, limit_hint)?;
                let slots = cols_to_slot_map(&in_cols);
                let mut bound_exprs = Vec::with_capacity(exprs.len());
                let mut out_cols = Vec::with_capacity(exprs.len());
                for (cid, e) in exprs {
                    bound_exprs.push(e.to_bound_expr(&slots, &self.graph.cols)?);
                    out_cols.push(*cid);
                }
                Ok((
                    QueryNode::Project {
                        input: Box::new(in_node),
                        exprs: bound_exprs,
                    },
                    out_cols,
                ))
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let mut lowered = Vec::with_capacity(inputs.len());
                for &ch in inputs {
                    let (mut cn, c_cols) = self.lower_node(ch, None)?;
                    // Ensure branch column order matches `schemas[ch]` (which matches `output_cols` by position).
                    let expected = &self.schemas[ch.0 as usize];
                    if &c_cols != expected {
                        let slots = cols_to_slot_map(&c_cols);
                        let exprs = expected
                            .iter()
                            .map(|&c| MirExpr::Col(c).to_bound_expr(&slots, &self.graph.cols))
                            .collect::<Result<Vec<_>>>()?;
                        cn = QueryNode::Project {
                            input: Box::new(cn),
                            exprs,
                        };
                    }
                    lowered.push(cn);
                }
                Ok((QueryNode::UnionAll { inputs: lowered }, output_cols.clone()))
            }
            RelNode::Negate { .. } => Err(Error::SqlPlan(
                "standalone Z-set Negate outside Distinct/EXCEPT is not supported in batch execution"
                    .into(),
            )),
            RelNode::Distinct { input } => {
                // Recognize Z-set EXCEPT pattern: `Distinct(UnionAll([pos..., Negate(neg)...]))`
                if let RelNode::UnionAll {
                    inputs,
                    output_cols,
                } = self.graph.node(*input)
                {
                    let has_negate = inputs
                        .iter()
                        .any(|&ch| matches!(self.graph.node(ch), RelNode::Negate { .. }));
                    if has_negate {
                        let mut positive = Vec::new();
                        let mut negative = Vec::new();
                        for &ch in inputs {
                            let (is_neg, actual_id) = match self.graph.node(ch) {
                                RelNode::Negate { input: inner } => (true, *inner),
                                _ => (false, ch),
                            };
                            let (mut cn, c_cols) = self.lower_node(actual_id, None)?;
                            let expected = &self.schemas[actual_id.0 as usize];
                            if &c_cols != expected {
                                let slots = cols_to_slot_map(&c_cols);
                                let exprs = expected
                                    .iter()
                                    .map(|&c| {
                                        MirExpr::Col(c).to_bound_expr(&slots, &self.graph.cols)
                                    })
                                    .collect::<Result<Vec<_>>>()?;
                                cn = QueryNode::Project {
                                    input: Box::new(cn),
                                    exprs,
                                };
                            }
                            if is_neg {
                                negative.push(cn);
                            } else {
                                positive.push(cn);
                            }
                        }
                        return Ok((
                            QueryNode::ZSetDistinct { positive, negative },
                            output_cols.clone(),
                        ));
                    }
                }

                let (in_node, in_cols) = self.lower_node(*input, None)?;
                Ok((
                    QueryNode::Distinct {
                        input: Box::new(in_node),
                    },
                    in_cols,
                ))
            }
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
            } => self.lower_join(*left, *right, *kind, *mark_col, eq_keys, residual),
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                let (in_node, in_cols) = self.lower_node(*input, None)?;
                let slots = cols_to_slot_map(&in_cols);
                let bound_gb = group_by
                    .iter()
                    .map(|&c| MirExpr::Col(c).to_bound_expr(&slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let mut bound_aggs = Vec::with_capacity(aggs.len());
                let mut out_cols = group_by.clone();
                for (cid, a) in aggs {
                    let arg = a
                        .arg
                        .as_ref()
                        .map(|e| e.to_bound_expr(&slots, &self.graph.cols))
                        .transpose()?;
                    bound_aggs.push(BoundAggregate {
                        kind: a.kind,
                        arg,
                        distinct: a.distinct,
                        output_type: a.output_type,
                    });
                    out_cols.push(*cid);
                }
                let post_select: Vec<BoundExpr> = out_cols
                    .iter()
                    .enumerate()
                    .map(|(i, &cid)| {
                        let info = self.graph.col_info(cid);
                        BoundExpr::ColumnRef {
                            index: i,
                            name: info.name.clone(),
                            data_type: info.data_type,
                        }
                    })
                    .collect();
                Ok((
                    QueryNode::HashAggregate {
                        input: Box::new(in_node),
                        group_by: bound_gb,
                        aggregates: bound_aggs,
                        having: None,
                        post_select,
                    },
                    out_cols,
                ))
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => {
                let (in_node, mut in_cols) = self.lower_node(*input, None)?;
                let slots = cols_to_slot_map(&in_cols);
                let bound_part = partition_by
                    .iter()
                    .map(|p| p.to_bound_expr(&slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let bound_ord = order_by
                    .iter()
                    .map(|o| {
                        Ok::<_, Error>(BoundOrderBy {
                            expr: o.expr.to_bound_expr(&slots, &self.graph.cols)?,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut bound_funcs = Vec::with_capacity(funcs.len());
                for (cid, f) in funcs {
                    let args = f
                        .args
                        .iter()
                        .map(|a| a.to_bound_expr(&slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    bound_funcs.push(BoundWindowFunc {
                        func: f.func,
                        args,
                        frame: f.frame,
                        output_type: f.output_type,
                    });
                    in_cols.push(*cid);
                }
                Ok((
                    QueryNode::Window {
                        input: Box::new(in_node),
                        partition_by: bound_part,
                        order_by: bound_ord,
                        funcs: bound_funcs,
                    },
                    in_cols,
                ))
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                let empty_slots = BTreeMap::new();
                let bound_limit = limit
                    .as_ref()
                    .map(|l| l.to_bound_expr(&empty_slots, &self.graph.cols))
                    .transpose()?;
                let bound_offset = offset
                    .as_ref()
                    .map(|o| o.to_bound_expr(&empty_slots, &self.graph.cols))
                    .transpose()?;

                // Push `limit_hint` into a direct Scan/Project(Scan) when there is no ORDER BY or OFFSET.
                let scan_limit = if self.optimize_enabled
                    && order_by.is_empty()
                    && bound_offset.is_none()
                    && self.can_push_limit_hint(*input)
                {
                    bound_limit.clone()
                } else {
                    None
                };

                let (mut node, cols) = self.lower_node(*input, scan_limit)?;
                if !order_by.is_empty() {
                    let slots = cols_to_slot_map(&cols);
                    let bound_ob = order_by
                        .iter()
                        .map(|o| {
                            Ok::<_, Error>(BoundOrderBy {
                                expr: o.expr.to_bound_expr(&slots, &self.graph.cols)?,
                                asc: o.asc,
                                nulls_first: o.nulls_first,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    node = QueryNode::Sort {
                        input: Box::new(node),
                        order_by: bound_ob,
                    };
                }
                if bound_limit.is_some() || bound_offset.is_some() {
                    node = QueryNode::LimitOffset {
                        input: Box::new(node),
                        limit: bound_limit,
                        offset: bound_offset,
                    };
                }
                Ok((node, cols))
            }
            RelNode::Apply { .. } => Err(Error::SqlPlan(
                "internal error: undecorrelated Apply reached physical lowering".into(),
            )),
        }
    }

    fn can_push_limit_hint(&self, id: NodeId) -> bool {
        if self.ref_counts[id.0 as usize] > 1 {
            return false;
        }
        match self.graph.node(id) {
            RelNode::Scan { .. } => true,
            RelNode::Project { input, .. } => self.can_push_limit_hint(*input),
            _ => false,
        }
    }

    fn node_is_filtered_or_selective(&self, id: NodeId) -> bool {
        match self.graph.node(id) {
            RelNode::Empty { .. } | RelNode::Values { .. } | RelNode::Filter { .. } => true,
            RelNode::Scan {
                pushed_filters,
                row_id_range,
                index_hint,
                ..
            } => !pushed_filters.is_empty() || row_id_range.is_some() || index_hint.is_some(),
            RelNode::Project { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Window { input, .. } => self.node_is_filtered_or_selective(*input),
            RelNode::TopK { input, limit, .. } => {
                limit.is_some() || self.node_is_filtered_or_selective(*input)
            }
            _ => false,
        }
    }

    fn lower_join(
        &mut self,
        left: NodeId,
        right: NodeId,
        kind: JoinKind,
        mark_col: Option<ColId>,
        eq_keys: &[JoinEqKey],
        residual: &[MirExpr],
    ) -> Result<(QueryNode, Vec<ColId>)> {
        let can_try_inlj = self.optimize_enabled
            && !eq_keys.is_empty()
            && eq_keys.iter().all(|k| !k.null_safe)
            && matches!(
                kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
            );

        let left_is_scan = self.ref_counts[left.0 as usize] == 1
            && matches!(self.graph.node(left), RelNode::Scan { .. });
        let right_is_scan = self.ref_counts[right.0 as usize] == 1
            && matches!(self.graph.node(right), RelNode::Scan { .. });

        // For Inner joins where `right` is already selective (e.g., PK/index filter placed on
        // the right by build-side orientation) while `left` is an unfiltered indexed scan,
        // prefer probing `left`'s index from the selective `right` outer!
        if can_try_inlj && kind == JoinKind::Inner && left_is_scan {
            let right_selective = self.node_is_filtered_or_selective(right);
            let left_selective = self.node_is_filtered_or_selective(left);
            if right_selective && !left_selective {
                let (r_node, r_cols) = self.lower_node(right, None)?;
                let flipped_eq: Vec<JoinEqKey> = eq_keys
                    .iter()
                    .map(|k| JoinEqKey {
                        left: k.right.clone(),
                        right: k.left.clone(),
                        null_safe: k.null_safe,
                    })
                    .collect();
                if let Some((inlj, out_cols)) = self.try_build_inlj(
                    r_node,
                    &r_cols,
                    left,
                    JoinKind::Inner,
                    &flipped_eq,
                    residual,
                    true,
                )? {
                    return Ok((inlj, out_cols));
                }
            }
        }

        // Try IndexNestedLoopJoin with `right` as the indexed inner side.
        if can_try_inlj && right_is_scan {
            let (l_node, l_cols) = self.lower_node(left, None)?;
            let outer_selective = query_node_is_selective(&l_node);
            if let Some((inlj, out_cols)) = self.try_build_inlj(
                l_node,
                &l_cols,
                right,
                kind,
                eq_keys,
                residual,
                outer_selective,
            )? {
                return Ok((inlj, out_cols));
            }
        }

        // Standard HashJoin or NestedLoopJoin.
        let (l_node, l_cols) = self.lower_node(left, None)?;
        let (r_node, r_cols) = self.lower_node(right, None)?;
        let l_width = l_cols.len();
        let r_width = r_cols.len();
        let l_slots = cols_to_slot_map(&l_cols);
        let r_slots = cols_to_slot_map(&r_cols);
        let mut combined_slots = l_slots.clone();
        for (&cid, &r_slot) in &r_slots {
            combined_slots.insert(cid, l_width + r_slot);
        }

        let out_cols = match kind {
            JoinKind::Semi | JoinKind::Anti => l_cols.clone(),
            JoinKind::Mark { .. } => {
                let mut c = l_cols.clone();
                if let Some(mc) = mark_col {
                    c.push(mc);
                }
                c
            }
            JoinKind::Inner | JoinKind::Left | JoinKind::Cross | JoinKind::Single => {
                let mut c = l_cols.clone();
                c.extend_from_slice(&r_cols);
                c
            }
        };

        if !eq_keys.is_empty() {
            let mut left_keys = Vec::with_capacity(eq_keys.len());
            let mut right_keys = Vec::with_capacity(eq_keys.len());
            let mut null_safe = Vec::with_capacity(eq_keys.len());
            for k in eq_keys {
                left_keys.push(k.left.to_bound_expr(&l_slots, &self.graph.cols)?);
                right_keys.push(k.right.to_bound_expr(&r_slots, &self.graph.cols)?);
                null_safe.push(k.null_safe);
            }
            let bound_res = residual
                .iter()
                .map(|r| r.to_bound_expr(&combined_slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            let residual_on = combine_conjuncts(bound_res);
            Ok((
                QueryNode::HashJoin {
                    left: Box::new(l_node),
                    right: Box::new(r_node),
                    kind,
                    left_width: l_width,
                    right_width: r_width,
                    left_keys,
                    right_keys,
                    null_safe,
                    residual_on,
                },
                out_cols,
            ))
        } else {
            let bound_on = residual
                .iter()
                .map(|r| r.to_bound_expr(&combined_slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            let on = combine_conjuncts(bound_on);
            Ok((
                QueryNode::NestedLoopJoin {
                    left: Box::new(l_node),
                    right: Box::new(r_node),
                    kind,
                    left_width: l_width,
                    right_width: r_width,
                    on,
                },
                out_cols,
            ))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_build_inlj(
        &mut self,
        outer_node: QueryNode,
        outer_cols: &[ColId],
        inner_scan_id: NodeId,
        kind: JoinKind,
        eq_keys: &[JoinEqKey],
        residual: &[MirExpr],
        outer_selective: bool,
    ) -> Result<Option<(QueryNode, Vec<ColId>)>> {
        let RelNode::Scan {
            table_id: right_table_id,
            table_name: right_table_name,
            cols: right_scan_cols,
            pushed_filters: right_pushed_filters,
            ..
        } = self.graph.node(inner_scan_id)
        else {
            return Ok(None);
        };

        let Ok(indexes) = self.db.list_indexes(*right_table_id) else {
            return Ok(None);
        };
        if indexes.is_empty() {
            return Ok(None);
        }
        let Ok(schema) = self.db.table_schema(*right_table_id) else {
            return Ok(None);
        };

        let outer_slots = cols_to_slot_map(outer_cols);
        let mut right_cid_to_user: BTreeMap<ColId, usize> = BTreeMap::new();
        for &(tcr, cid) in right_scan_cols {
            if let TableColRef::User(u) = tcr {
                right_cid_to_user.insert(cid, u);
            }
        }

        // Map right user col -> (probe BoundExpr on outer, from_join_key)
        let mut probe_map: BTreeMap<usize, (BoundExpr, bool)> = BTreeMap::new();
        for k in eq_keys {
            if let MirExpr::Col(rc) = k.right
                && let Some(&u) = right_cid_to_user.get(&rc)
            {
                let col_type = schema.columns[u].data_type;
                let probe_b = k.left.to_bound_expr(&outer_slots, &self.graph.cols)?;
                if expr_compatible_with_index_col(&probe_b, col_type) {
                    probe_map.entry(u).or_insert((probe_b, true));
                }
            }
        }
        let empty_slots = BTreeMap::new();
        for conj in right_pushed_filters {
            if let MirExpr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = conj
            {
                let pair = match (left.as_ref(), right.as_ref()) {
                    (MirExpr::Col(c), rhs) if !rhs.has_cols() => {
                        right_cid_to_user.get(c).map(|&u| (u, rhs))
                    }
                    (lhs, MirExpr::Col(c)) if !lhs.has_cols() => {
                        right_cid_to_user.get(c).map(|&u| (u, lhs))
                    }
                    _ => None,
                };
                if let Some((u, val_mir)) = pair {
                    let col_type = schema.columns[u].data_type;
                    let val_b = val_mir.to_bound_expr(&empty_slots, &self.graph.cols)?;
                    if expr_compatible_with_index_col(&val_b, col_type) {
                        probe_map.entry(u).or_insert((val_b, false));
                    }
                }
            }
        }

        type JoinScore = (u8, usize, u8, usize, u32);
        struct Cand {
            score: JoinScore,
            index_id: IndexId,
            index_name: String,
            key_col_types: Vec<DataType>,
            probe_exprs: Vec<BoundExpr>,
        }
        let mut best: Option<Cand> = None;
        for idx in &indexes {
            let mut probe_exprs = Vec::new();
            let mut key_col_types = Vec::new();
            let mut uses_join_key = false;
            for &col_idx in &idx.column_indices {
                if let Some((expr, from_join)) = probe_map.get(&col_idx) {
                    probe_exprs.push(expr.clone());
                    key_col_types.push(schema.columns[col_idx].data_type);
                    uses_join_key |= *from_join;
                } else {
                    break;
                }
            }
            if probe_exprs.is_empty() || !uses_join_key {
                continue;
            }
            let exact_unique = idx.unique && probe_exprs.len() == idx.column_indices.len();
            if !exact_unique && !outer_selective {
                continue;
            }
            let score = (
                u8::from(exact_unique),
                probe_exprs.len(),
                u8::from(idx.unique),
                usize::MAX - idx.column_indices.len(),
                u32::MAX - idx.index_id.0,
            );
            if best.as_ref().is_none_or(|c| score > c.score) {
                best = Some(Cand {
                    score,
                    index_id: idx.index_id,
                    index_name: idx.name.clone(),
                    key_col_types,
                    probe_exprs,
                });
            }
        }

        let Some(cand) = best else {
            return Ok(None);
        };

        push_index_stamp(self.index_stamps, cand.index_id, *right_table_id);

        // Build compact right fetch layout `[_row_id?][_weight?][right_projection...]`.
        let mut right_projection = Vec::new();
        let mut user_cids = Vec::new();
        let mut rid_cid = None;
        let mut wt_cid = None;
        for &(tcr, cid) in right_scan_cols {
            match tcr {
                TableColRef::User(u) => {
                    right_projection.push(u);
                    user_cids.push(cid);
                }
                TableColRef::RowId => rid_cid = Some(cid),
                TableColRef::Weight => wt_cid = Some(cid),
            }
        }
        let right_include_row_id = rid_cid.is_some();
        let right_include_weight = wt_cid.is_some();
        let mut right_cols = Vec::with_capacity(right_scan_cols.len());
        if let Some(c) = rid_cid {
            right_cols.push(c);
        }
        if let Some(c) = wt_cid {
            right_cols.push(c);
        }
        right_cols.extend(user_cids);

        let right_width = right_cols.len();
        let right_slots = cols_to_slot_map(&right_cols);
        let right_widen_exprs: Vec<BoundExpr> = right_cols
            .iter()
            .enumerate()
            .map(|(i, &cid)| {
                let info = self.graph.col_info(cid);
                BoundExpr::ColumnRef {
                    index: i,
                    name: info.name.clone(),
                    data_type: info.data_type,
                }
            })
            .collect();

        let right_filters = right_pushed_filters
            .iter()
            .map(|f| f.to_bound_expr(&right_slots, &self.graph.cols))
            .collect::<Result<Vec<_>>>()?;

        // Full ON predicate (including eq_keys for MVCC recheck!) bound to combined row.
        let mut combined_slots = outer_slots;
        for (&cid, &slot) in &right_slots {
            combined_slots.insert(cid, outer_cols.len() + slot);
        }
        let mut on_conjuncts = Vec::with_capacity(eq_keys.len() + residual.len());
        for k in eq_keys {
            on_conjuncts.push(BoundExpr::Binary {
                left: Box::new(k.left.to_bound_expr(&combined_slots, &self.graph.cols)?),
                op: BinaryOp::Eq,
                right: Box::new(k.right.to_bound_expr(&combined_slots, &self.graph.cols)?),
            });
        }
        for r in residual {
            on_conjuncts.push(r.to_bound_expr(&combined_slots, &self.graph.cols)?);
        }
        let residual_on = combine_conjuncts(on_conjuncts);

        let out_cols = match kind {
            JoinKind::Semi | JoinKind::Anti => outer_cols.to_vec(),
            _ => {
                let mut c = outer_cols.to_vec();
                c.extend_from_slice(&right_cols);
                c
            }
        };

        Ok(Some((
            QueryNode::IndexNestedLoopJoin {
                left: Box::new(outer_node),
                kind,
                left_width: outer_cols.len(),
                right_width,
                right_table_id: *right_table_id,
                right_table_name: right_table_name.clone(),
                right_index_id: cand.index_id,
                right_index_name: cand.index_name,
                key_col_types: cand.key_col_types,
                probe_exprs: cand.probe_exprs,
                right_projection,
                right_include_row_id,
                right_include_weight,
                right_widen_exprs,
                right_filters,
                residual_on,
            },
            out_cols,
        )))
    }
}

fn cols_to_slot_map(cols: &[ColId]) -> BTreeMap<ColId, usize> {
    cols.iter().enumerate().map(|(i, &c)| (c, i)).collect()
}

fn lower_row_id_bounds(
    bounds: &MirRowIdBounds,
    cols: &[crate::sql::ir::ColInfo],
) -> Result<RowIdBounds> {
    let empty = BTreeMap::new();
    let lower = bounds
        .lower
        .as_ref()
        .map(|(e, incl)| Ok::<_, Error>((e.to_bound_expr(&empty, cols)?, *incl)))
        .transpose()?;
    let upper = bounds
        .upper
        .as_ref()
        .map(|(e, incl)| Ok::<_, Error>((e.to_bound_expr(&empty, cols)?, *incl)))
        .transpose()?;
    Ok(RowIdBounds { lower, upper })
}

// =========================================================================
// DML Planning (OLTP fast paths: ValuesInsert, InsertSelect, Point/Scan Update/Delete)
// =========================================================================

fn plan_insert(
    db: &Database,
    ins: BoundInsert,
    optimize_enabled: bool,
    stamps: &mut Vec<(TableId, u32)>,
    view_stamps: &mut Vec<(String, u64)>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<PhysicalPlan> {
    push_stamp(stamps, ins.table_id, ins.schema.version);
    if let Some(ref oc) = ins.on_conflict
        && let BoundConflictTarget::Index { index_id, .. } = oc.target
    {
        push_index_stamp(index_stamps, index_id, ins.table_id);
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
            let raw = lower_query(&q)?;
            collect_graph_stamps(&raw, stamps, view_stamps);
            let graph = if optimize_enabled {
                opt::optimize(raw, db)?
            } else {
                opt::decorrelate_only(raw)?
            };
            collect_graph_stamps(&graph, stamps, view_stamps);
            let (cte_spools, input) =
                lower_graph_to_query_node(db, &graph, optimize_enabled, index_stamps)?;
            Ok(PhysicalPlan::InsertSelect {
                table_id: ins.table_id,
                table_name: ins.table_name,
                schema: ins.schema,
                col_mapping: ins.col_mapping,
                cte_spools,
                input: Box::new(input),
                on_conflict: ins.on_conflict,
                returning: ins.returning,
            })
        }
    }
}

fn plan_update(
    upd: BoundUpdate,
    stamps: &mut Vec<(TableId, u32)>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<PhysicalPlan> {
    push_stamp(stamps, upd.table_id, upd.schema.version);
    let row_id_slot = upd.relation.user_col_count;
    if let Some(ref filter) = upd.filter
        && let Some((row_id_expr, residual)) = extract_row_id_point_lookup(filter, row_id_slot)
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

    let (scan, _) = build_full_table_scan_for_dml(
        &upd.relation,
        upd.table_id,
        upd.filter.as_ref(),
        index_stamps,
    );
    Ok(PhysicalPlan::ScanUpdate {
        table_id: upd.table_id,
        table_name: upd.table_name,
        schema: upd.schema,
        scan: Box::new(scan),
        assignments: upd.assignments,
        returning: upd.returning,
    })
}

fn plan_delete(
    del: BoundDelete,
    stamps: &mut Vec<(TableId, u32)>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> Result<PhysicalPlan> {
    push_stamp(stamps, del.table_id, del.schema.version);
    let row_id_slot = del.relation.user_col_count;
    if let Some(ref filter) = del.filter
        && let Some((row_id_expr, residual)) = extract_row_id_point_lookup(filter, row_id_slot)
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

    let (scan, _) = build_full_table_scan_for_dml(
        &del.relation,
        del.table_id,
        del.filter.as_ref(),
        index_stamps,
    );
    Ok(PhysicalPlan::ScanDelete {
        table_id: del.table_id,
        table_name: del.table_name,
        schema: del.schema,
        scan: Box::new(scan),
        returning: del.returning,
    })
}

fn build_full_table_scan_for_dml(
    rel: &BoundRelation,
    table_id: TableId,
    filter: Option<&BoundExpr>,
    index_stamps: &mut Vec<(IndexId, TableId)>,
) -> (QueryNode, Vec<Option<usize>>) {
    let n_user = rel.user_col_count;
    let projection: Vec<usize> = (0..n_user).collect();
    let mut remap = vec![None; rel.width];
    for (u, slot) in remap.iter_mut().enumerate().take(n_user) {
        *slot = Some(2 + u);
    }
    remap[n_user] = Some(0);
    remap[n_user + 1] = Some(1);

    let mut batch_col_types = Vec::with_capacity(n_user + 2);
    batch_col_types.push(DataType::UInt64);
    batch_col_types.push(DataType::Int64);
    for c in &rel.columns[..n_user] {
        batch_col_types.push(c.data_type);
    }

    let conjuncts: Vec<BoundExpr> = filter.map(split_conjuncts).unwrap_or_default();
    let mut bounds = RowIdBounds::default();
    let mut filters = Vec::new();
    for conj in &conjuncts {
        extract_row_id_bound(conj, n_user, &mut bounds);
        if let Some(remapped) = conj.remap_columns(&remap) {
            filters.push(remapped);
        }
    }

    let scan = if let Some(choice) = choose_best_index_scan_dml(rel, &conjuncts) {
        push_index_stamp(index_stamps, choice.index_id, table_id);
        QueryNode::IndexScan {
            table_id,
            table_name: rel.name.clone(),
            index_id: choice.index_id,
            index_name: choice.index_name,
            is_unique: choice.is_unique,
            key_col_types: choice.key_col_types,
            eq_prefix: choice.eq_prefix,
            range_lower: choice.range_lower,
            range_upper: choice.range_upper,
            projection,
            include_row_id: true,
            include_weight: true,
            filters,
            limit_hint: None,
        }
    } else {
        QueryNode::PaxScan {
            table_id,
            table_name: rel.name.clone(),
            projection,
            include_row_id: true,
            include_weight: true,
            batch_col_types,
            row_id_bounds: bounds,
            filters,
            limit_hint: None,
        }
    };

    let mut reorder_exprs = Vec::with_capacity(rel.width);
    for (u, c) in rel.columns[..n_user].iter().enumerate() {
        reorder_exprs.push(BoundExpr::ColumnRef {
            index: 2 + u,
            name: c.name.clone(),
            data_type: c.data_type,
        });
    }
    reorder_exprs.push(BoundExpr::ColumnRef {
        index: 0,
        name: "_row_id".into(),
        data_type: DataType::UInt64,
    });
    reorder_exprs.push(BoundExpr::ColumnRef {
        index: 1,
        name: "_weight".into(),
        data_type: DataType::Int64,
    });

    (
        QueryNode::Project {
            input: Box::new(scan),
            exprs: reorder_exprs,
        },
        remap,
    )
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

fn is_numeric_type(dt: DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

fn expr_compatible_with_index_col(expr: &BoundExpr, col_type: DataType) -> bool {
    match expr.inferred_type() {
        None => true,
        Some(t) if t == col_type => true,
        Some(t) if is_numeric_type(t) && is_numeric_type(col_type) => true,
        Some(DataType::VarChar) if col_type == DataType::Timestamp => true,
        _ => false,
    }
}

fn choose_best_index_scan_dml(
    rel: &BoundRelation,
    local_filters: &[BoundExpr],
) -> Option<IndexScanChoice> {
    if rel.indexes.is_empty() || local_filters.is_empty() {
        return None;
    }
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

    type ScanScore = (u8, usize, u8, u8, u8, usize, u32);
    let mut best: Option<(ScanScore, IndexScanChoice)> = None;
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
        let exact_unique = idx.unique && eq_prefix.len() == idx.column_indices.len();
        let has_both = range_lower.is_some() && range_upper.is_some();
        let has_range = range_lower.is_some() || range_upper.is_some();
        let score = (
            u8::from(exact_unique),
            eq_prefix.len(),
            u8::from(has_both),
            u8::from(has_range),
            u8::from(idx.unique),
            usize::MAX - idx.column_indices.len(),
            u32::MAX - idx.index_id.0,
        );
        let choice = IndexScanChoice {
            index_id: idx.index_id,
            index_name: idx.name.clone(),
            is_unique: idx.unique,
            key_col_types,
            eq_prefix,
            range_lower,
            range_upper,
        };
        if best.as_ref().is_none_or(|(s, _)| score > *s) {
            best = Some((score, choice));
        }
    }
    best.map(|(_, c)| c)
}

fn query_node_is_selective(node: &QueryNode) -> bool {
    match node {
        QueryNode::Empty | QueryNode::Values { .. } => true,
        QueryNode::IndexScan { .. }
        | QueryNode::IndexNestedLoopJoin { .. }
        | QueryNode::Filter { .. } => true,
        QueryNode::PaxScan {
            row_id_bounds,
            filters,
            limit_hint,
            ..
        } => {
            !filters.is_empty()
                || row_id_bounds.lower.is_some()
                || row_id_bounds.upper.is_some()
                || limit_hint.is_some()
        }
        QueryNode::ViewScan { filter, .. } => filter.is_some(),
        QueryNode::SpoolRef { .. } => false,
        QueryNode::Project { input, .. }
        | QueryNode::Distinct { input }
        | QueryNode::Window { input, .. }
        | QueryNode::Sort { input, .. } => query_node_is_selective(input),
        QueryNode::LimitOffset { input, limit, .. } => {
            limit.is_some() || query_node_is_selective(input)
        }
        QueryNode::HashAggregate { input, having, .. } => {
            having.is_some() || query_node_is_selective(input)
        }
        QueryNode::HashJoin { left, right, .. } | QueryNode::NestedLoopJoin { left, right, .. } => {
            query_node_is_selective(left) || query_node_is_selective(right)
        }
        QueryNode::UnionAll { inputs } => inputs.iter().all(query_node_is_selective),
        QueryNode::ZSetDistinct { positive, .. } => positive.iter().all(query_node_is_selective),
    }
}

fn extract_row_id_point_lookup(
    filter: &BoundExpr,
    row_id_slot: usize,
) -> Option<(BoundExpr, Option<BoundExpr>)> {
    let conjuncts = split_conjuncts(filter);
    let mut found_idx = None;
    let mut found_expr = None;
    for (i, conj) in conjuncts.iter().enumerate() {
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
    refs.is_empty()
}

// =========================================================================
// EXPLAIN Formatting
// =========================================================================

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
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PointGet [table={table_name}, row_id={row_id_expr}, projection={projection:?}"
                );
                if let Some(f) = residual_filter {
                    let _ = write!(out, ", filter={f}");
                }
                out.push(']');
            }
            PhysicalPlan::Query {
                cte_spools, root, ..
            } => {
                for (i, sp) in cte_spools.iter().enumerate() {
                    let _ = writeln!(out, "{pad}Spool #{i}:");
                    sp.fmt_explain(out, indent + 1);
                    out.push('\n');
                }
                root.fmt_explain(out, indent);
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
                cte_spools,
                input,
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
                for (i, sp) in cte_spools.iter().enumerate() {
                    let _ = writeln!(out, "{pad}  Spool #{i}:");
                    sp.fmt_explain(out, indent + 2);
                    out.push('\n');
                }
                input.fmt_explain(out, indent + 1);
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
            PhysicalPlan::CreateTable { name, .. } => {
                let _ = write!(out, "{pad}CreateTable [table={name}]");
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
            PhysicalPlan::CreateMaterializedView { name, .. } => {
                let _ = write!(out, "{pad}CreateMaterializedView [view={name}]");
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
            PhysicalPlan::Explain(inner) => {
                let _ = writeln!(out, "{pad}Explain");
                inner.fmt_explain(out, indent + 1);
            }
            PhysicalPlan::ExplainText(text) => {
                out.push_str(text);
            }
        }
    }
}

impl QueryNode {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            QueryNode::Empty => {
                let _ = write!(out, "{pad}Empty");
            }
            QueryNode::Values { rows } => {
                let _ = write!(out, "{pad}Values [rows={}]", rows.len());
            }
            QueryNode::SpoolRef { spool_id } => {
                let _ = write!(out, "{pad}SpoolRef [spool=#{spool_id}]");
            }
            QueryNode::PaxScan {
                table_name,
                projection,
                include_row_id,
                filters,
                limit_hint,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PaxScan [table={table_name}, projection={projection:?}, row_id={include_row_id}"
                );
                if !filters.is_empty() {
                    let fs: Vec<String> = filters.iter().map(ToString::to_string).collect();
                    let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
                }
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                out.push(']');
            }
            QueryNode::IndexScan {
                table_name,
                index_name,
                is_unique,
                eq_prefix,
                range_lower,
                range_upper,
                projection,
                limit_hint,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}IndexScan [table={table_name}, index={index_name}, unique={is_unique}, eq_prefix={}, range=({},{})",
                    eq_prefix.len(),
                    range_lower.is_some(),
                    range_upper.is_some(),
                );
                let _ = write!(out, ", projection={projection:?}");
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                out.push(']');
            }
            QueryNode::ViewScan {
                view_name, filter, ..
            } => {
                let _ = write!(out, "{pad}MaterializedViewScan [view={view_name}");
                if let Some(f) = filter {
                    let _ = write!(out, ", filter={f}");
                }
                out.push(']');
            }
            QueryNode::Filter { input, predicate } => {
                let _ = writeln!(out, "{pad}Filter [predicate={predicate}]");
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::Project { input, exprs } => {
                let _ = writeln!(out, "{pad}Project [cols={}]", exprs.len());
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::UnionAll { inputs } => {
                let _ = writeln!(out, "{pad}UnionAll [branches={}]", inputs.len());
                for (i, ch) in inputs.iter().enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    ch.fmt_explain(out, indent + 1);
                }
            }
            QueryNode::ZSetDistinct { positive, negative } => {
                let _ = writeln!(
                    out,
                    "{pad}ZSetDistinct [pos={}, neg={}]",
                    positive.len(),
                    negative.len()
                );
                for (i, ch) in positive.iter().chain(negative.iter()).enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    ch.fmt_explain(out, indent + 1);
                }
            }
            QueryNode::HashJoin {
                left,
                right,
                kind,
                left_keys,
                right_keys,
                ..
            } => {
                let pairs: Vec<String> = left_keys
                    .iter()
                    .zip(right_keys.iter())
                    .map(|(l, r)| format!("{l} = {r}"))
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}HashJoin [{kind:?}, on=[{}]]",
                    pairs.join(" AND ")
                );
                left.fmt_explain(out, indent + 1);
                out.push('\n');
                right.fmt_explain(out, indent + 1);
            }
            QueryNode::IndexNestedLoopJoin {
                left,
                kind,
                right_table_name,
                right_index_name,
                probe_exprs,
                ..
            } => {
                let probes: Vec<String> = probe_exprs.iter().map(ToString::to_string).collect();
                let _ = writeln!(
                    out,
                    "{pad}IndexNestedLoopJoin [{kind:?}, table={right_table_name}, index={right_index_name}, probes=[{}]]",
                    probes.join(", ")
                );
                left.fmt_explain(out, indent + 1);
            }
            QueryNode::NestedLoopJoin {
                left,
                right,
                kind,
                on,
                ..
            } => {
                let _ = writeln!(out, "{pad}NestedLoopJoin [{kind:?}, on={on:?}]");
                left.fmt_explain(out, indent + 1);
                out.push('\n');
                right.fmt_explain(out, indent + 1);
            }
            QueryNode::HashAggregate {
                input,
                group_by,
                aggregates,
                having,
                ..
            } => {
                let _ = writeln!(
                    out,
                    "{pad}HashAggregate [groups={}, aggs={}, having={}]",
                    group_by.len(),
                    aggregates.len(),
                    having.is_some()
                );
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::Distinct { input } => {
                let _ = writeln!(out, "{pad}Distinct");
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => {
                let _ = writeln!(
                    out,
                    "{pad}Window [partition={}, order={}, funcs={}]",
                    partition_by.len(),
                    order_by.len(),
                    funcs.len()
                );
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::Sort { input, order_by } => {
                let _ = writeln!(out, "{pad}Sort [keys={}]", order_by.len());
                input.fmt_explain(out, indent + 1);
            }
            QueryNode::LimitOffset {
                input,
                limit,
                offset,
            } => {
                let _ = writeln!(out, "{pad}LimitOffset [limit={limit:?}, offset={offset:?}]");
                input.fmt_explain(out, indent + 1);
            }
        }
    }
}
