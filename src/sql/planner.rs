//! Rule-based physical query planner with OLTP point-lookup fast paths,
//! projection & predicate pushdown, `RowId` range extraction, and `EXPLAIN` formatting.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Weak;

use crate::db::Database;
use crate::error::Result;
use crate::sql::binder::{
    BoundAggregate, BoundDelete, BoundFrom, BoundInsert, BoundInsertSource, BoundOrderBy,
    BoundQuery, BoundRelation, BoundReturning, BoundSelectExpr, BoundSource, BoundStatement,
    BoundUpdate, JoinKind,
};
use crate::sql::expr::{BinaryOp, BoundExpr, combine_conjuncts, split_conjuncts};
use crate::sql::types::ColumnMeta;
use crate::types::{ColumnDef, DataType, TableId, TableSchema};

#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub plan: PhysicalPlan,
    /// `(table_id, schema_version)` pairs validated before execution.
    pub schema_stamps: Vec<(TableId, u32)>,
    /// Named view registrations referenced by the bound statement.
    pub view_stamps: Vec<(String, u64)>,
    pub(crate) database: Option<Weak<Database>>,
}

#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// OLTP fast path: direct B+ tree point lookup via `Transaction::get_projected`.
    PointGet {
        table_id: TableId,
        table_name: String,
        row_id_expr: BoundExpr,
        /// User column indices to fetch via `get_projected`.
        projection: Vec<usize>,
        /// Original relation width (for remapping `_row_id`/`_weight` cleanly).
        include_row_id: bool,
        include_weight: bool,
        residual_filter: Option<BoundExpr>,
        /// Output expressions remapped to the fetched compact row `[proj..., (_row_id), (_weight)]`.
        output_exprs: Vec<BoundExpr>,
        output_columns: Vec<ColumnMeta>,
    },
    /// General query operator tree returning rows + column metadata.
    Query {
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
        returning: Option<BoundReturning>,
    },
    InsertSelect {
        table_id: TableId,
        table_name: String,
        schema: TableSchema,
        col_mapping: Vec<Option<usize>>,
        input: Box<QueryNode>,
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
}

/// Optional `RowId` range constraint extracted from `WHERE _row_id >= / > / <= / < ...`.
#[derive(Debug, Clone, Default)]
pub struct RowIdBounds {
    pub lower: Option<(BoundExpr, bool)>, // (expr, inclusive)
    pub upper: Option<(BoundExpr, bool)>, // (expr, inclusive)
}

#[derive(Debug, Clone)]
pub enum QueryNode {
    /// Constant single-row source (for `SELECT 1 + 2` without `FROM`).
    SingleEmptyRow,
    /// Vectorized PAX leaf scan with projection, `RowId` range, and `ColumnPredicate` pushdown.
    PaxScan {
        table_id: TableId,
        table_name: String,
        /// User column indices projected from PAX leaves.
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        /// Types of each column in the Arrow batch (`[_row_id?][_weight?][proj...]`).
        batch_col_types: Vec<DataType>,
        row_id_bounds: RowIdBounds,
        /// Conjuncts bound to Arrow batch column positions; converted to `ColumnPredicate` at runtime if possible, else evaluated as residual.
        filters: Vec<BoundExpr>,
        /// Optional early-stop row limit when safe to stop leaf streaming early.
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
    HashJoin {
        left: Box<QueryNode>,
        right: Box<QueryNode>,
        kind: JoinKind,
        left_width: usize,
        right_width: usize,
        left_keys: Vec<BoundExpr>,
        right_keys: Vec<BoundExpr>,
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

pub fn plan_statement(stmt: BoundStatement) -> Result<PreparedStatement> {
    let view_stamps = statement_view_stamps(&stmt);
    let mut stamps = Vec::new();
    let plan = plan_stmt_inner(stmt, &mut stamps)?;
    Ok(PreparedStatement {
        plan,
        schema_stamps: stamps,
        view_stamps,
        database: None,
    })
}

fn statement_view_stamps(stmt: &BoundStatement) -> Vec<(String, u64)> {
    let query = match stmt {
        BoundStatement::Query(query) | BoundStatement::CreateMaterializedView { query, .. } => {
            query
        }
        BoundStatement::Insert(BoundInsert {
            source: BoundInsertSource::Query(query),
            ..
        }) => query,
        BoundStatement::Explain(inner) => return statement_view_stamps(inner),
        _ => return Vec::new(),
    };
    query
        .from
        .iter()
        .flat_map(BoundFrom::relations)
        .filter_map(|relation| match relation.source {
            BoundSource::View { registration_id } => Some((relation.name.clone(), registration_id)),
            BoundSource::Table(_) => None,
        })
        .collect()
}

fn push_stamp(stamps: &mut Vec<(TableId, u32)>, tid: TableId, ver: u32) {
    if !stamps.iter().any(|&(t, _)| t == tid) {
        stamps.push((tid, ver));
    }
}

fn plan_stmt_inner(stmt: BoundStatement, stamps: &mut Vec<(TableId, u32)>) -> Result<PhysicalPlan> {
    match stmt {
        BoundStatement::Query(q) => plan_query_top(q, stamps),
        BoundStatement::Insert(ins) => plan_insert(ins, stamps),
        BoundStatement::Update(upd) => plan_update(upd, stamps),
        BoundStatement::Delete(del) => plan_delete(del, stamps),
        BoundStatement::CreateTable {
            name,
            columns,
            if_not_exists,
        } => Ok(PhysicalPlan::CreateTable {
            name,
            columns,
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
        BoundStatement::CreateMaterializedView {
            name,
            query,
            if_not_exists,
        } => {
            for relation in query.from.iter().flat_map(BoundFrom::relations) {
                if let BoundSource::Table(id) = relation.source
                    && let Some(version) = relation.schema_version
                {
                    push_stamp(stamps, id, version);
                }
            }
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
        BoundStatement::Explain(inner) => {
            let p = plan_stmt_inner(*inner, stamps)?;
            Ok(PhysicalPlan::Explain(Box::new(p)))
        }
    }
}

fn plan_insert(ins: BoundInsert, stamps: &mut Vec<(TableId, u32)>) -> Result<PhysicalPlan> {
    push_stamp(stamps, ins.table_id, ins.schema.version);
    match ins.source {
        BoundInsertSource::Values(rows) => Ok(PhysicalPlan::ValuesInsert {
            table_id: ins.table_id,
            table_name: ins.table_name,
            schema: ins.schema,
            col_mapping: ins.col_mapping,
            rows,
            returning: ins.returning,
        }),
        BoundInsertSource::Query(q) => {
            let input = plan_query_node(*q, stamps)?;
            Ok(PhysicalPlan::InsertSelect {
                table_id: ins.table_id,
                table_name: ins.table_name,
                schema: ins.schema,
                col_mapping: ins.col_mapping,
                input: Box::new(input),
                returning: ins.returning,
            })
        }
    }
}

fn plan_update(upd: BoundUpdate, stamps: &mut Vec<(TableId, u32)>) -> Result<PhysicalPlan> {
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

    // Build full-width scan (all user cols + _row_id + _weight) with pushed predicates
    let (scan, _) = build_full_table_scan_for_dml(&upd.relation, upd.table_id, upd.filter.as_ref());
    Ok(PhysicalPlan::ScanUpdate {
        table_id: upd.table_id,
        table_name: upd.table_name,
        schema: upd.schema,
        scan: Box::new(scan),
        assignments: upd.assignments,
        returning: upd.returning,
    })
}

fn plan_delete(del: BoundDelete, stamps: &mut Vec<(TableId, u32)>) -> Result<PhysicalPlan> {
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

    let (scan, _) = build_full_table_scan_for_dml(&del.relation, del.table_id, del.filter.as_ref());
    Ok(PhysicalPlan::ScanDelete {
        table_id: del.table_id,
        table_name: del.table_name,
        schema: del.schema,
        scan: Box::new(scan),
        returning: del.returning,
    })
}

/// Build a `PaxScan` + remap to canonical relation order `[user_cols..., _row_id, _weight]`
/// for DML (`UPDATE` / `DELETE`), pushing down `WHERE` predicates and `_row_id` bounds.
fn build_full_table_scan_for_dml(
    rel: &BoundRelation,
    table_id: TableId,
    filter: Option<&BoundExpr>,
) -> (QueryNode, Vec<Option<usize>>) {
    let n_user = rel.user_col_count;
    let projection: Vec<usize> = (0..n_user).collect();
    // In `scan_arrow_batches`, columns appear as: `[_row_id (0), _weight (1), user_cols (2..2+n_user)]`
    let mut remap = vec![None; rel.width];
    for (u, slot) in remap.iter_mut().enumerate().take(n_user) {
        *slot = Some(2 + u);
    }
    remap[n_user] = Some(0); // _row_id
    remap[n_user + 1] = Some(1); // _weight

    let mut batch_col_types = Vec::with_capacity(n_user + 2);
    batch_col_types.push(DataType::UInt64);
    batch_col_types.push(DataType::Int64);
    for c in &rel.columns[..n_user] {
        batch_col_types.push(c.data_type);
    }

    let mut bounds = RowIdBounds::default();
    let mut filters = Vec::new();
    if let Some(f) = filter {
        for conj in split_conjuncts(f) {
            extract_row_id_bound(&conj, n_user, &mut bounds);
            if let Some(remapped) = conj.remap_columns(&remap) {
                filters.push(remapped);
            }
        }
    }

    let scan = QueryNode::PaxScan {
        table_id,
        table_name: rel.name.clone(),
        projection,
        include_row_id: true,
        include_weight: true,
        batch_col_types,
        row_id_bounds: bounds,
        filters,
        limit_hint: None,
    };

    // Reorder batch columns back into relation layout `[user_0..user_k, _row_id, _weight]`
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

fn plan_query_top(q: BoundQuery, stamps: &mut Vec<(TableId, u32)>) -> Result<PhysicalPlan> {
    // Check OLTP PointGet fast path:
    // Single base table, no joins, no GROUP BY / aggregates, no OFFSET, WHERE has `_row_id = <expr>`
    if let Some(ref from) = q.from
        && from.joins.is_empty()
        && !q.has_aggregates
        && q.group_by.is_empty()
        && q.order_by.is_empty()
        && q.limit.is_none()
        && q.offset.is_none()
        && let BoundSource::Table(table_id) = from.base.source
        && let Some(ref filter) = q.filter
        && let Some((row_id_expr, residual)) =
            extract_row_id_point_lookup(filter, from.base.user_col_count)
    {
        if let Some(ver) = from.base.schema_version {
            push_stamp(stamps, table_id, ver);
        }
        let n_user = from.base.user_col_count;
        let mut needed = BTreeSet::new();
        if let Some(ref r) = residual {
            r.collect_col_refs(&mut needed);
        }
        let mut raw_select_exprs = Vec::with_capacity(q.select_items.len());
        for item in &q.select_items {
            match &item.expr {
                BoundSelectExpr::Expr(e) => {
                    e.collect_col_refs(&mut needed);
                    raw_select_exprs.push(e.clone());
                }
                _ => unreachable!(),
            }
        }
        let mut projection = Vec::new();
        let mut remap = vec![None; from.base.width];
        for &col in &needed {
            if col < n_user {
                remap[col] = Some(projection.len());
                projection.push(col);
            }
        }
        let include_row_id = needed.contains(&n_user);
        let include_weight = needed.contains(&(n_user + 1));
        let mut next_slot = projection.len();
        if include_row_id {
            remap[n_user] = Some(next_slot);
            next_slot += 1;
        }
        if include_weight {
            remap[n_user + 1] = Some(next_slot);
        }

        let residual_remapped = residual.and_then(|r| r.remap_columns(&remap));
        let output_exprs: Vec<BoundExpr> = raw_select_exprs
            .into_iter()
            .map(|e| e.remap_columns(&remap).unwrap())
            .collect();

        return Ok(PhysicalPlan::PointGet {
            table_id,
            table_name: from.base.name.clone(),
            row_id_expr,
            projection,
            include_row_id,
            include_weight,
            residual_filter: residual_remapped,
            output_exprs,
            output_columns: q.output_columns,
        });
    }

    let output_columns = q.output_columns.clone();
    let root = plan_query_node(q, stamps)?;
    Ok(PhysicalPlan::Query {
        root: Box::new(root),
        output_columns,
    })
}

fn plan_query_node(q: BoundQuery, stamps: &mut Vec<(TableId, u32)>) -> Result<QueryNode> {
    let is_grouped = q.has_aggregates || !q.group_by.is_empty();
    let has_limit_only = q.limit.is_some()
        && q.offset.is_none()
        && q.order_by.is_empty()
        && !q.distinct
        && !is_grouped;

    let needed_cols = collect_query_needed_cols(&q);
    let mut node = match q.from {
        None => {
            let mut n = QueryNode::SingleEmptyRow;
            if let Some(pred) = q.filter {
                n = QueryNode::Filter {
                    input: Box::new(n),
                    predicate: pred,
                };
            }
            n
        }
        Some(ref from) => plan_from(
            from,
            q.filter.as_ref(),
            &needed_cols,
            if has_limit_only && from.joins.is_empty() {
                q.limit.clone()
            } else {
                None
            },
            stamps,
        )?,
    };

    if is_grouped {
        let has_hidden_sort_keys = q.post_agg_select.len() > q.output_columns.len();
        node = QueryNode::HashAggregate {
            input: Box::new(node),
            group_by: q.group_by,
            aggregates: q.aggregates,
            having: q.having,
            post_select: q.post_agg_select,
        };
        if q.distinct {
            node = QueryNode::Distinct {
                input: Box::new(node),
            };
        }
        if !q.order_by.is_empty() {
            node = QueryNode::Sort {
                input: Box::new(node),
                order_by: q.order_by,
            };
        }
        if has_hidden_sort_keys {
            node = QueryNode::Project {
                input: Box::new(node),
                exprs: q
                    .output_columns
                    .into_iter()
                    .enumerate()
                    .map(|(index, column)| BoundExpr::ColumnRef {
                        index,
                        name: column.name,
                        data_type: column.data_type,
                    })
                    .collect(),
            };
        }
    } else {
        let select_exprs: Vec<BoundExpr> = q
            .select_items
            .into_iter()
            .map(|item| match item.expr {
                BoundSelectExpr::Expr(e) => e,
                _ => unreachable!(),
            })
            .collect();

        if !q.order_by.is_empty() && !q.order_by_uses_output {
            node = QueryNode::Sort {
                input: Box::new(node),
                order_by: q.order_by,
            };
            node = QueryNode::Project {
                input: Box::new(node),
                exprs: select_exprs,
            };
        } else {
            node = QueryNode::Project {
                input: Box::new(node),
                exprs: select_exprs,
            };
            if q.distinct {
                node = QueryNode::Distinct {
                    input: Box::new(node),
                };
            }
            if !q.order_by.is_empty() {
                node = QueryNode::Sort {
                    input: Box::new(node),
                    order_by: q.order_by,
                };
            }
        }
    }

    if q.limit.is_some() || q.offset.is_some() {
        node = QueryNode::LimitOffset {
            input: Box::new(node),
            limit: q.limit,
            offset: q.offset,
        };
    }

    Ok(node)
}

fn collect_query_needed_cols(q: &BoundQuery) -> BTreeSet<usize> {
    let mut needed = BTreeSet::new();
    if let Some(ref f) = q.filter {
        f.collect_col_refs(&mut needed);
    }
    if let Some(ref from) = q.from {
        for j in &from.joins {
            if let Some(ref on) = j.on {
                on.collect_col_refs(&mut needed);
            }
        }
    }
    for g in &q.group_by {
        g.collect_col_refs(&mut needed);
    }
    for agg in &q.aggregates {
        if let Some(ref a) = agg.arg {
            a.collect_col_refs(&mut needed);
        }
    }
    for item in &q.select_items {
        if let BoundSelectExpr::Expr(e) = &item.expr {
            e.collect_col_refs(&mut needed);
        }
    }
    if !q.order_by_uses_output {
        for ob in &q.order_by {
            ob.expr.collect_col_refs(&mut needed);
        }
    }
    needed
}

fn plan_from(
    from: &BoundFrom,
    where_filter: Option<&BoundExpr>,
    needed_cols: &BTreeSet<usize>,
    single_table_limit: Option<BoundExpr>,
    stamps: &mut Vec<(TableId, u32)>,
) -> Result<QueryNode> {
    let total_width = from.total_width();
    let mut remaining_where = Vec::new();
    let mut per_rel_filters: Vec<Vec<BoundExpr>> = vec![Vec::new(); 1 + from.joins.len()];

    // Partition WHERE conjuncts: push down single-relation predicates where semantically safe
    // (safe on base relation always, and on join right-side only if not a LEFT JOIN).
    if let Some(wf) = where_filter {
        let rels: Vec<&BoundRelation> = from.relations().collect();
        for conj in split_conjuncts(wf) {
            let mut refs = BTreeSet::new();
            conj.collect_col_refs(&mut refs);
            if refs.is_empty() {
                remaining_where.push(conj);
                continue;
            }
            let owner = rels.iter().position(|r| {
                refs.iter()
                    .all(|&c| c >= r.offset && c < r.offset + r.width)
            });
            if let Some(rel_idx) = owner {
                let is_nullable_side = rel_idx > 0
                    && from.joins[..rel_idx]
                        .iter()
                        .any(|j| j.kind == JoinKind::Left);
                if !is_nullable_side {
                    // Shift column indices to relation-local 0..width
                    let rel = rels[rel_idx];
                    let mut shift = vec![None; total_width];
                    for local in 0..rel.width {
                        shift[rel.offset + local] = Some(local);
                    }
                    if let Some(local_conj) = conj.remap_columns(&shift) {
                        per_rel_filters[rel_idx].push(local_conj);
                        continue;
                    }
                }
            }
            remaining_where.push(conj);
        }
    }

    let mut current = plan_single_relation(
        &from.base,
        &per_rel_filters[0],
        needed_cols,
        single_table_limit,
        stamps,
    );
    let mut current_width = from.base.width;

    for (j_idx, join) in from.joins.iter().enumerate() {
        let right_node = plan_single_relation(
            &join.right,
            &per_rel_filters[j_idx + 1],
            needed_cols,
            None,
            stamps,
        );
        let right_width = join.right.width;
        let right_offset = join.right.offset;

        if join.kind == JoinKind::Cross {
            current = QueryNode::NestedLoopJoin {
                left: Box::new(current),
                right: Box::new(right_node),
                kind: join.kind,
                left_width: current_width,
                right_width,
                on: join.on.clone(),
            };
        } else if let Some(on_expr) = join.on.as_ref() {
            // Split ON into equi-join key pairs (left_expr = right_expr) + residual
            let mut left_keys = Vec::new();
            let mut right_keys = Vec::new();
            let mut residual = Vec::new();

            let mut right_shift = vec![None; right_offset + right_width];
            for local in 0..right_width {
                right_shift[right_offset + local] = Some(local);
            }

            for conj in split_conjuncts(on_expr) {
                if let BoundExpr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = &conj
                {
                    let mut lrefs = BTreeSet::new();
                    let mut rrefs = BTreeSet::new();
                    left.collect_col_refs(&mut lrefs);
                    right.collect_col_refs(&mut rrefs);

                    let l_in_left = !lrefs.is_empty() && lrefs.iter().all(|&c| c < current_width);
                    let r_in_right = !rrefs.is_empty()
                        && rrefs
                            .iter()
                            .all(|&c| c >= right_offset && c < right_offset + right_width);

                    let l_in_right = !lrefs.is_empty()
                        && lrefs
                            .iter()
                            .all(|&c| c >= right_offset && c < right_offset + right_width);
                    let r_in_left = !rrefs.is_empty() && rrefs.iter().all(|&c| c < current_width);

                    if l_in_left && r_in_right {
                        left_keys.push((**left).clone());
                        right_keys.push(right.remap_columns(&right_shift).unwrap());
                        continue;
                    } else if l_in_right && r_in_left {
                        left_keys.push((**right).clone());
                        right_keys.push(left.remap_columns(&right_shift).unwrap());
                        continue;
                    }
                }
                residual.push(conj);
            }

            if !left_keys.is_empty() {
                current = QueryNode::HashJoin {
                    left: Box::new(current),
                    right: Box::new(right_node),
                    kind: join.kind,
                    left_width: current_width,
                    right_width,
                    left_keys,
                    right_keys,
                    residual_on: combine_conjuncts(residual),
                };
            } else {
                current = QueryNode::NestedLoopJoin {
                    left: Box::new(current),
                    right: Box::new(right_node),
                    kind: join.kind,
                    left_width: current_width,
                    right_width,
                    on: join.on.clone(),
                };
            }
        } else {
            current = QueryNode::NestedLoopJoin {
                left: Box::new(current),
                right: Box::new(right_node),
                kind: join.kind,
                left_width: current_width,
                right_width,
                on: None,
            };
        }
        current_width += right_width;
    }

    if let Some(pred) = combine_conjuncts(remaining_where) {
        current = QueryNode::Filter {
            input: Box::new(current),
            predicate: pred,
        };
    }

    Ok(current)
}

/// Plan a scan of one relation, keeping output rows at full relation width `rel.width`
/// (padding unprojected columns with `Value::Null` via `Project` only when needed) so
/// downstream column offsets remain exact while skipping unreferenced PAX columns on disk.
fn plan_single_relation(
    rel: &BoundRelation,
    local_filters: &[BoundExpr],
    global_needed: &BTreeSet<usize>,
    limit_hint: Option<BoundExpr>,
    stamps: &mut Vec<(TableId, u32)>,
) -> QueryNode {
    match &rel.source {
        BoundSource::View { registration_id } => QueryNode::ViewScan {
            view_name: rel.name.clone(),
            registration_id: *registration_id,
            width: rel.width,
            filter: combine_conjuncts(local_filters.to_vec()),
        },
        BoundSource::Table(table_id) => {
            if let Some(ver) = rel.schema_version {
                push_stamp(stamps, *table_id, ver);
            }
            let n_user = rel.user_col_count;
            let mut local_needed = BTreeSet::new();
            for &g in global_needed {
                if g >= rel.offset && g < rel.offset + rel.width {
                    local_needed.insert(g - rel.offset);
                }
            }
            for f in local_filters {
                f.collect_col_refs(&mut local_needed);
            }

            let mut projection = Vec::new();
            for &c in &local_needed {
                if c < n_user {
                    projection.push(c);
                }
            }
            let include_row_id = local_needed.contains(&n_user);
            let include_weight = local_needed.contains(&(n_user + 1));

            // Map relation-local column index -> Arrow batch column index
            // Arrow batch order: [_row_id?][_weight?][projection...]
            let mut remap = vec![None; rel.width];
            let mut batch_col_types = Vec::new();
            let mut cursor = 0usize;
            if include_row_id {
                remap[n_user] = Some(cursor);
                batch_col_types.push(DataType::UInt64);
                cursor += 1;
            }
            if include_weight {
                remap[n_user + 1] = Some(cursor);
                batch_col_types.push(DataType::Int64);
                cursor += 1;
            }
            for &u in &projection {
                remap[u] = Some(cursor);
                batch_col_types.push(rel.columns[u].data_type);
                cursor += 1;
            }

            let mut row_id_bounds = RowIdBounds::default();
            let mut filters = Vec::new();
            for conj in local_filters {
                extract_row_id_bound(conj, n_user, &mut row_id_bounds);
                if let Some(remapped) = conj.remap_columns(&remap) {
                    filters.push(remapped);
                }
            }

            let scan = QueryNode::PaxScan {
                table_id: *table_id,
                table_name: rel.name.clone(),
                projection,
                include_row_id,
                include_weight,
                batch_col_types,
                row_id_bounds,
                filters,
                limit_hint,
            };

            // Project scanned columns into relation-local slots `0..rel.width`
            let mut widen_exprs = Vec::with_capacity(rel.width);
            for (local_idx, col) in rel.columns.iter().enumerate() {
                if let Some(batch_idx) = remap[local_idx] {
                    widen_exprs.push(BoundExpr::ColumnRef {
                        index: batch_idx,
                        name: col.name.clone(),
                        data_type: col.data_type,
                    });
                } else {
                    widen_exprs.push(BoundExpr::Literal(crate::types::Value::Null));
                }
            }

            QueryNode::Project {
                input: Box::new(scan),
                exprs: widen_exprs,
            }
        }
    }
}

/// If `filter` contains a top-level `_row_id = <no-col-expr>` conjunct, extract it and
/// return `(row_id_expr, remaining_filter)`.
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
            PhysicalPlan::Query { root, .. } => root.fmt_explain(out, indent),
            PhysicalPlan::ValuesInsert {
                table_name, rows, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}ValuesInsert [table={table_name}, rows={}]",
                    rows.len()
                );
            }
            PhysicalPlan::InsertSelect {
                table_name, input, ..
            } => {
                let _ = writeln!(out, "{pad}InsertSelect [table={table_name}]");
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
        }
    }
}

impl QueryNode {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            QueryNode::SingleEmptyRow => {
                let _ = write!(out, "{pad}SingleEmptyRow");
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
