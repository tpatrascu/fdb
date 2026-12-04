//! Synchronous SQL physical plan executor operating directly on `Database` and `OwnedTransaction`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use crate::db::{Database, OwnedTransaction};
use crate::dbsp::view::RegisteredView;
use crate::error::{Error, Result};
use crate::exec::ColumnPredicate;
use crate::index::key::encode_scan_bounds;
use crate::sql::SqlResult;
use crate::sql::binder::{
    AggKind, BoundAggregate, BoundConflictAction, BoundConflictTarget, BoundOnConflict,
    BoundOrderBy, BoundReturning, WindowFrameBoundSpec, WindowFrameUnits, WindowFuncKind,
};
use crate::sql::expr::{
    BoundExpr, eval_expr, eval_predicate, sql_compare, try_to_column_predicate,
};
use crate::sql::join::{
    coerce_index_eq_value, coerce_index_range_bound, execute_hash_join,
    execute_index_nested_loop_join, execute_nested_loop_join,
};
use crate::sql::planner::{BoundWindowFunc, PhysicalPlan, QueryNode, RowIdBounds};
use crate::sql::types::{
    ColumnMeta, append_record_batch_rows, coerce_value, format_value, numeric_comparison_pivot,
};
use crate::sql::views::{create_dbsp_materialized_view, materialize_view_rows, view_columns};
use crate::types::{DataType, OrdValue, RowId, RowTuple, TableSchema, Value};

pub fn execute_plan(
    db: &Arc<Database>,
    active_txn: &mut Option<OwnedTransaction>,
    plan: &PhysicalPlan,
    params: &[Value],
) -> Result<SqlResult> {
    if !matches!(plan, PhysicalPlan::RollbackTxn)
        && let Some(txn) = active_txn.as_ref()
    {
        txn.ensure_active()?;
    }
    match plan {
        // --- Transaction control ---
        PhysicalPlan::BeginTxn => {
            if active_txn.is_some() {
                return Err(Error::SqlExec(
                    "transaction is already active (nested transactions are not supported)".into(),
                ));
            }
            *active_txn = Some(db.begin_owned_txn());
            Ok(SqlResult::CommandOk {
                tag: "BEGIN".into(),
            })
        }
        PhysicalPlan::CommitTxn => {
            let Some(txn) = active_txn.take() else {
                return Err(Error::SqlExec("no active transaction to COMMIT".into()));
            };
            let ts = txn.commit()?;
            Ok(SqlResult::CommandOk {
                tag: format!("COMMIT (ts={ts})"),
            })
        }
        PhysicalPlan::RollbackTxn => {
            let Some(txn) = active_txn.take() else {
                return Err(Error::SqlExec("no active transaction to ROLLBACK".into()));
            };
            txn.abort()?;
            Ok(SqlResult::CommandOk {
                tag: "ROLLBACK".into(),
            })
        }

        // --- Metadata / Explain ---
        PhysicalPlan::Explain(inner) => {
            let text = inner.explain();
            let rows = text
                .lines()
                .map(|line| vec![Value::VarChar(line.to_string())])
                .collect();
            Ok(SqlResult::Query {
                columns: vec![ColumnMeta::new("QUERY PLAN", DataType::VarChar, false)],
                rows,
            })
        }
        PhysicalPlan::ExplainText(text) => {
            let rows = text
                .lines()
                .map(|line| vec![Value::VarChar(line.to_string())])
                .collect();
            Ok(SqlResult::Query {
                columns: vec![ColumnMeta::new("QUERY PLAN", DataType::VarChar, false)],
                rows,
            })
        }
        PhysicalPlan::ShowTables => {
            let mut rows = Vec::new();
            for t in db.list_tables() {
                rows.push(vec![Value::VarChar(t), Value::VarChar("TABLE".into())]);
            }
            for v in db.list_views() {
                rows.push(vec![
                    Value::VarChar(v),
                    Value::VarChar("MATERIALIZED VIEW".into()),
                ]);
            }
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("name", DataType::VarChar, false),
                    ColumnMeta::new("type", DataType::VarChar, false),
                ],
                rows,
            })
        }
        PhysicalPlan::DescribeTable { name } => {
            if let Ok(tid) = db.table_id(name) {
                let schema = db.table_schema(tid)?;
                let mut rows = Vec::with_capacity(schema.columns.len());
                for c in &schema.columns {
                    rows.push(vec![
                        Value::VarChar(c.name.clone()),
                        Value::VarChar(c.data_type.name().to_string()),
                        Value::Bool(c.nullable),
                        c.default
                            .as_ref()
                            .map_or(Value::Null, |v| Value::VarChar(format_value(v))),
                    ]);
                }
                return Ok(SqlResult::Query {
                    columns: vec![
                        ColumnMeta::new("column_name", DataType::VarChar, false),
                        ColumnMeta::new("data_type", DataType::VarChar, false),
                        ColumnMeta::new("nullable", DataType::Bool, false),
                        ColumnMeta::new("default", DataType::VarChar, true),
                    ],
                    rows,
                });
            }
            if let Some(view) = db.get_view(name) {
                let cols = view_columns(db, &view)?;
                let rows = cols
                    .into_iter()
                    .map(|c| {
                        vec![
                            Value::VarChar(c.name),
                            Value::VarChar(c.data_type.name().to_string()),
                            Value::Bool(c.nullable),
                            Value::Null,
                        ]
                    })
                    .collect();
                return Ok(SqlResult::Query {
                    columns: vec![
                        ColumnMeta::new("column_name", DataType::VarChar, false),
                        ColumnMeta::new("data_type", DataType::VarChar, false),
                        ColumnMeta::new("nullable", DataType::Bool, false),
                        ColumnMeta::new("default", DataType::VarChar, true),
                    ],
                    rows,
                });
            }
            Err(Error::TableNotFound(name.clone()))
        }

        // --- DDL & Maintenance (must run outside open transaction) ---
        PhysicalPlan::CreateTable {
            name,
            columns,
            indexes,
            if_not_exists,
        } => {
            ensure_no_open_txn(active_txn, "CREATE TABLE")?;
            if db.table_exists(name) {
                if *if_not_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "CREATE TABLE".into(),
                    });
                }
                return Err(Error::TableAlreadyExists(name.clone()));
            }
            if db.get_view(name).is_some() {
                return Err(Error::SqlPlan(format!(
                    "a materialized view named '{name}' already exists"
                )));
            }
            if indexes.is_empty() {
                db.create_table(name.clone(), columns.clone())?;
            } else {
                let specs = indexes
                    .iter()
                    .map(|idx| {
                        (
                            idx.name.clone(),
                            idx.column_indices.clone(),
                            idx.unique,
                            idx.is_primary,
                        )
                    })
                    .collect();
                db.create_table_with_indexes(name.clone(), columns.clone(), specs)?;
            }
            Ok(SqlResult::CommandOk {
                tag: "CREATE TABLE".into(),
            })
        }
        PhysicalPlan::CreateIndex {
            name,
            table_id,
            column_indices,
            unique,
            if_not_exists,
            ..
        } => {
            ensure_no_open_txn(active_txn, "CREATE INDEX")?;
            if db.index_exists(name) {
                if *if_not_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "CREATE INDEX".into(),
                    });
                }
                return Err(Error::IndexAlreadyExists(name.clone()));
            }
            db.create_index(name.clone(), *table_id, column_indices.clone(), *unique)?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE INDEX".into(),
            })
        }
        PhysicalPlan::DropIndex { name, if_exists } => {
            ensure_no_open_txn(active_txn, "DROP INDEX")?;
            if !db.index_exists(name) {
                if *if_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "DROP INDEX".into(),
                    });
                }
                return Err(Error::IndexNotFound(name.clone()));
            }
            db.drop_index(name)?;
            Ok(SqlResult::CommandOk {
                tag: "DROP INDEX".into(),
            })
        }
        PhysicalPlan::ShowIndexes { table_name } => {
            let defs = match table_name {
                Some(tname) => {
                    let tid = db.table_id(tname)?;
                    db.list_indexes(tid)?
                }
                None => db.all_indexes(),
            };
            let mut rows = Vec::with_capacity(defs.len());
            for def in defs {
                let schema = db.table_schema(def.table_id)?;
                let col_names: Vec<&str> = def
                    .column_indices
                    .iter()
                    .filter_map(|&idx| schema.columns.get(idx).map(|c| c.name.as_str()))
                    .collect();
                rows.push(vec![
                    Value::VarChar(def.name),
                    Value::VarChar(schema.name),
                    Value::VarChar(col_names.join(", ")),
                    Value::Bool(def.unique),
                    Value::Bool(def.is_primary),
                ]);
            }
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("index_name", DataType::VarChar, false),
                    ColumnMeta::new("table_name", DataType::VarChar, false),
                    ColumnMeta::new("columns", DataType::VarChar, false),
                    ColumnMeta::new("unique", DataType::Bool, false),
                    ColumnMeta::new("primary", DataType::Bool, false),
                ],
                rows,
            })
        }
        PhysicalPlan::AlterTableAddColumn {
            table_id, column, ..
        } => {
            ensure_no_open_txn(active_txn, "ALTER TABLE")?;
            db.alter_table_add_column(*table_id, column.clone())?;
            Ok(SqlResult::CommandOk {
                tag: "ALTER TABLE".into(),
            })
        }
        PhysicalPlan::DropTable { name, if_exists } => {
            ensure_no_open_txn(active_txn, "DROP TABLE")?;
            if !db.table_exists(name) {
                if *if_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "DROP TABLE".into(),
                    });
                }
                return Err(Error::TableNotFound(name.clone()));
            }
            db.drop_table(name)?;
            Ok(SqlResult::CommandOk {
                tag: "DROP TABLE".into(),
            })
        }
        PhysicalPlan::CreateMaterializedView {
            name,
            query,
            if_not_exists,
        } => {
            ensure_no_open_txn(active_txn, "CREATE MATERIALIZED VIEW")?;
            create_dbsp_materialized_view(db, name, query, *if_not_exists)?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE MATERIALIZED VIEW".into(),
            })
        }
        PhysicalPlan::DropMaterializedView { name, if_exists } => {
            ensure_no_open_txn(active_txn, "DROP MATERIALIZED VIEW")?;
            let dropped = db.drop_view(name);
            if !dropped && !*if_exists {
                return Err(Error::SqlPlan(format!(
                    "materialized view '{name}' not found"
                )));
            }
            Ok(SqlResult::CommandOk {
                tag: "DROP MATERIALIZED VIEW".into(),
            })
        }
        PhysicalPlan::Vacuum { table_name } => {
            ensure_no_open_txn(active_txn, "VACUUM")?;
            match table_name {
                Some(name) => {
                    let tid = db.table_id(name)?;
                    let stats = db.vacuum(tid)?;
                    Ok(SqlResult::CommandOk {
                        tag: format!(
                            "VACUUM (pages={}, reclaimed={}, compacted={})",
                            stats.pages_scanned, stats.slots_reclaimed, stats.pages_compacted
                        ),
                    })
                }
                None => {
                    let mut total_reclaimed = 0usize;
                    for name in db.list_tables() {
                        if let Ok(tid) = db.table_id(&name) {
                            total_reclaimed += db.vacuum(tid)?.slots_reclaimed;
                        }
                    }
                    Ok(SqlResult::CommandOk {
                        tag: format!("VACUUM (reclaimed={total_reclaimed})"),
                    })
                }
            }
        }
        PhysicalPlan::Checkpoint => {
            ensure_no_open_txn(active_txn, "CHECKPOINT")?;
            let lsn = db.checkpoint()?;
            Ok(SqlResult::CommandOk {
                tag: format!("CHECKPOINT (lsn={})", lsn.0),
            })
        }

        // --- Read Queries (Autocommit uses zero-WAL finish_readonly) ---
        PhysicalPlan::PointGet { .. } | PhysicalPlan::Query { .. } => {
            if let Some(txn) = active_txn.as_ref() {
                execute_read_plan(db, txn, plan, params)
            } else {
                let txn = db.begin_owned_txn();
                let res = execute_read_plan(db, &txn, plan, params);
                txn.finish_readonly()?;
                res
            }
        }

        // --- Write DML (Autocommit commits on Ok, aborts on Err) ---
        PhysicalPlan::ValuesInsert { .. }
        | PhysicalPlan::InsertSelect { .. }
        | PhysicalPlan::PointUpdate { .. }
        | PhysicalPlan::ScanUpdate { .. }
        | PhysicalPlan::PointDelete { .. }
        | PhysicalPlan::ScanDelete { .. } => {
            if let Some(txn) = active_txn.as_mut() {
                txn.write_statement(|txn| execute_write_plan(db, txn, plan, params))
            } else {
                let mut txn = db.begin_owned_txn();
                let res = execute_write_plan(db, &mut txn, plan, params);
                match res {
                    Ok(result) => {
                        txn.commit()?;
                        Ok(result)
                    }
                    Err(err) => {
                        txn.abort()?;
                        Err(err)
                    }
                }
            }
        }
    }
}

fn ensure_no_open_txn(active_txn: &Option<OwnedTransaction>, op: &str) -> Result<()> {
    if active_txn.is_some() {
        return Err(Error::SqlExec(format!(
            "{op} cannot be executed inside an explicit transaction block"
        )));
    }
    Ok(())
}

pub(crate) fn prepared_view(
    db: &Database,
    name: &str,
    registration_id: u64,
) -> Result<RegisteredView> {
    db.get_view(name)
        .filter(|view| view.registration_id() == registration_id)
        .ok_or_else(|| {
            Error::SqlExec(format!(
                "prepared statement invalidated: materialized view '{name}' was dropped or replaced"
            ))
        })
}

fn execute_read_plan(
    db: &Database,
    txn: &OwnedTransaction,
    plan: &PhysicalPlan,
    params: &[Value],
) -> Result<SqlResult> {
    match plan {
        PhysicalPlan::PointGet {
            table_id,
            row_id_expr,
            projection,
            include_row_id,
            include_weight,
            residual_filter,
            output_exprs,
            output_columns,
            ..
        } => {
            let Some(row_id) = eval_row_id(row_id_expr, params)? else {
                return Ok(SqlResult::Query {
                    columns: output_columns.clone(),
                    rows: Vec::new(),
                });
            };
            let Some(row) = txn.get_projected(*table_id, row_id, Some(projection))? else {
                return Ok(SqlResult::Query {
                    columns: output_columns.clone(),
                    rows: Vec::new(),
                });
            };
            let mut compact = row.values;
            if *include_row_id {
                compact.push(Value::UInt64(row.row_id.0));
            }
            if *include_weight {
                compact.push(Value::Int64(row.weight));
            }
            if let Some(pred) = residual_filter
                && !eval_predicate(pred, &compact, params)?
            {
                return Ok(SqlResult::Query {
                    columns: output_columns.clone(),
                    rows: Vec::new(),
                });
            }
            let mut out_row = Vec::with_capacity(output_exprs.len());
            for e in output_exprs {
                out_row.push(eval_expr(e, &compact, params)?);
            }
            Ok(SqlResult::Query {
                columns: output_columns.clone(),
                rows: vec![out_row],
            })
        }
        PhysicalPlan::Query {
            cte_spools,
            root,
            output_columns,
        } => {
            let spools = eval_spools(db, txn, cte_spools, params)?;
            let rows = eval_query_node(db, txn, root, &spools, params)?;
            Ok(SqlResult::Query {
                columns: output_columns.clone(),
                rows,
            })
        }
        _ => unreachable!(),
    }
}

fn execute_write_plan(
    db: &Database,
    txn: &mut OwnedTransaction,
    plan: &PhysicalPlan,
    params: &[Value],
) -> Result<SqlResult> {
    match plan {
        PhysicalPlan::ValuesInsert {
            table_id,
            schema,
            col_mapping,
            rows,
            on_conflict,
            returning,
            ..
        } => {
            let mut affected = 0u64;
            let mut ret_rows = Vec::new();
            let mut updated_in_stmt = HashSet::new();
            for expr_row in rows {
                let mut evaled = Vec::with_capacity(expr_row.len());
                for e in expr_row {
                    evaled.push(eval_expr(e, &[], params)?);
                }
                let values = build_insert_row(schema, col_mapping, &evaled)?;
                execute_insert_or_upsert_row(
                    db,
                    txn,
                    *table_id,
                    schema,
                    values,
                    on_conflict.as_ref(),
                    returning.as_ref(),
                    params,
                    &mut updated_in_stmt,
                    &mut affected,
                    &mut ret_rows,
                )?;
            }
            finish_dml_result(affected, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::InsertSelect {
            table_id,
            schema,
            col_mapping,
            cte_spools,
            input,
            on_conflict,
            returning,
            ..
        } => {
            // Materialize SELECT first so `INSERT INTO t SELECT * FROM t` never loops forever.
            let spools = eval_spools(db, txn, cte_spools, params)?;
            let src_rows = eval_query_node(db, txn, input, &spools, params)?;
            let mut affected = 0u64;
            let mut ret_rows = Vec::new();
            let mut updated_in_stmt = HashSet::new();
            for src in src_rows {
                let values = build_insert_row(schema, col_mapping, &src)?;
                execute_insert_or_upsert_row(
                    db,
                    txn,
                    *table_id,
                    schema,
                    values,
                    on_conflict.as_ref(),
                    returning.as_ref(),
                    params,
                    &mut updated_in_stmt,
                    &mut affected,
                    &mut ret_rows,
                )?;
            }
            finish_dml_result(affected, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::PointUpdate {
            table_id,
            schema,
            row_id_expr,
            assignments,
            residual_filter,
            returning,
            ..
        } => {
            let Some(row_id) = eval_row_id(row_id_expr, params)? else {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            };
            let Some(row) = txn.get(*table_id, row_id)? else {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            };
            let mut full_row = row.values;
            let weight = row.weight;
            full_row.push(Value::UInt64(row_id.0));
            full_row.push(Value::Int64(weight));

            if let Some(pred) = residual_filter
                && !eval_predicate(pred, &full_row, params)?
            {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            }

            let updates = eval_assignments(schema, assignments, &full_row, params)?;
            let updated = txn.update(*table_id, row_id, &updates)?;
            if !updated {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            }

            let mut ret_rows = Vec::new();
            if let Some(ret) = returning {
                let mut new_vals = full_row[..schema.columns.len()].to_vec();
                for (cidx, val) in updates {
                    new_vals[cidx] = val;
                }
                ret_rows.push(eval_returning_row(ret, new_vals, row_id, weight, params)?);
            }
            finish_dml_result(1, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::ScanUpdate {
            table_id,
            schema,
            scan,
            assignments,
            returning,
            ..
        } => {
            // Collect all matched rows first (Halloween-problem protection & releases smo_lock before writing).
            let matched = eval_query_node(db, txn, scan, &[], params)?;
            let n_user = schema.columns.len();
            let mut planned_updates = Vec::with_capacity(matched.len());
            for full_row in matched {
                let row_id = match full_row[n_user] {
                    Value::UInt64(id) => RowId(id),
                    _ => unreachable!(),
                };
                let weight = match full_row[n_user + 1] {
                    Value::Int64(w) => w,
                    _ => 1,
                };
                let updates = eval_assignments(schema, assignments, &full_row, params)?;
                let mut new_vals = full_row[..n_user].to_vec();
                for (cidx, val) in &updates {
                    new_vals[*cidx] = val.clone();
                }
                planned_updates.push((row_id, weight, updates, new_vals));
            }

            let mut updated_count = 0u64;
            let mut ret_rows = Vec::new();
            for (row_id, weight, updates, new_vals) in planned_updates {
                if txn.update(*table_id, row_id, &updates)? {
                    updated_count += 1;
                    if let Some(ret) = returning {
                        ret_rows.push(eval_returning_row(ret, new_vals, row_id, weight, params)?);
                    }
                }
            }
            finish_dml_result(updated_count, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::PointDelete {
            table_id,
            schema,
            row_id_expr,
            residual_filter,
            returning,
            ..
        } => {
            let Some(row_id) = eval_row_id(row_id_expr, params)? else {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            };
            let need_fetch = residual_filter.is_some() || returning.is_some();
            let fetched = if need_fetch {
                let Some(row) = txn.get(*table_id, row_id)? else {
                    return finish_dml_result(0, returning.as_ref(), Vec::new());
                };
                let mut full_row = row.values;
                let weight = row.weight;
                full_row.push(Value::UInt64(row_id.0));
                full_row.push(Value::Int64(weight));
                if let Some(pred) = residual_filter
                    && !eval_predicate(pred, &full_row, params)?
                {
                    return finish_dml_result(0, returning.as_ref(), Vec::new());
                }
                Some((full_row[..schema.columns.len()].to_vec(), weight))
            } else {
                None
            };

            let deleted = txn.delete(*table_id, row_id)?;
            if !deleted {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            }
            let mut ret_rows = Vec::new();
            if let (Some(ret), Some((vals, weight))) = (returning, fetched) {
                ret_rows.push(eval_returning_row(ret, vals, row_id, weight, params)?);
            }
            finish_dml_result(1, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::ScanDelete {
            table_id,
            schema,
            scan,
            returning,
            ..
        } => {
            let matched = eval_query_node(db, txn, scan, &[], params)?;
            let n_user = schema.columns.len();
            let mut deleted_count = 0u64;
            let mut ret_rows = Vec::new();
            for full_row in matched {
                let row_id = match full_row[n_user] {
                    Value::UInt64(id) => RowId(id),
                    _ => unreachable!(),
                };
                let weight = match full_row[n_user + 1] {
                    Value::Int64(w) => w,
                    _ => 1,
                };
                if txn.delete(*table_id, row_id)? {
                    deleted_count += 1;
                    if let Some(ret) = returning {
                        ret_rows.push(eval_returning_row(
                            ret,
                            full_row[..n_user].to_vec(),
                            row_id,
                            weight,
                            params,
                        )?);
                    }
                }
            }
            finish_dml_result(deleted_count, returning.as_ref(), ret_rows)
        }
        _ => unreachable!(),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_insert_or_upsert_row(
    db: &Database,
    txn: &mut OwnedTransaction,
    table_id: crate::types::TableId,
    schema: &TableSchema,
    values: Vec<Value>,
    on_conflict: Option<&BoundOnConflict>,
    returning: Option<&BoundReturning>,
    params: &[Value],
    updated_in_stmt: &mut HashSet<RowId>,
    affected: &mut u64,
    ret_rows: &mut Vec<Vec<Value>>,
) -> Result<()> {
    let Some(oc) = on_conflict else {
        let row_id = txn.insert(table_id, values.clone())?;
        *affected += 1;
        if let Some(ret) = returning {
            ret_rows.push(eval_returning_row(ret, values, row_id, 1, params)?);
        }
        return Ok(());
    };

    let conflict_row_id = match &oc.target {
        BoundConflictTarget::Index {
            index_id,
            column_indices,
        } => {
            let key_vals: Vec<Value> = column_indices.iter().map(|&i| values[i].clone()).collect();
            txn.find_unique_conflict(*index_id, &key_vals)?
        }
        BoundConflictTarget::AnyUnique => {
            let mut found = None;
            for idx in db.list_indexes(table_id)? {
                if !idx.unique {
                    continue;
                }
                let key_vals: Vec<Value> = idx
                    .column_indices
                    .iter()
                    .map(|&i| values[i].clone())
                    .collect();
                if let Some(rid) = txn.find_unique_conflict(idx.index_id, &key_vals)? {
                    found = Some(rid);
                    break;
                }
            }
            found
        }
    };

    let Some(conflict_rid) = conflict_row_id else {
        let row_id = txn.insert(table_id, values.clone())?;
        updated_in_stmt.insert(row_id);
        *affected += 1;
        if let Some(ret) = returning {
            ret_rows.push(eval_returning_row(ret, values, row_id, 1, params)?);
        }
        return Ok(());
    };

    match &oc.action {
        BoundConflictAction::DoNothing => Ok(()),
        BoundConflictAction::DoUpdate {
            assignments,
            selection,
        } => {
            if updated_in_stmt.contains(&conflict_rid) {
                return Err(Error::SqlExec(
                    "ON CONFLICT DO UPDATE command cannot affect row a second time".into(),
                ));
            }
            let Some(existing) = txn.get(table_id, conflict_rid)? else {
                return Err(Error::SqlExec(
                    "conflicting row is no longer visible during ON CONFLICT DO UPDATE".into(),
                ));
            };
            let weight = existing.weight;
            let mut combined = Vec::with_capacity(schema.columns.len() * 2 + 2);
            combined.extend_from_slice(&existing.values);
            combined.push(Value::UInt64(conflict_rid.0));
            combined.push(Value::Int64(weight));
            combined.extend_from_slice(&values);

            if let Some(pred) = selection
                && !eval_predicate(pred, &combined, params)?
            {
                return Ok(());
            }

            let updates = eval_assignments(schema, assignments, &combined, params)?;
            let updated = txn.update(table_id, conflict_rid, &updates)?;
            if !updated {
                return Ok(());
            }
            updated_in_stmt.insert(conflict_rid);
            *affected += 1;
            if let Some(ret) = returning {
                let mut new_vals = existing.values;
                for (cidx, val) in updates {
                    new_vals[cidx] = val;
                }
                ret_rows.push(eval_returning_row(ret, new_vals, conflict_rid, weight, params)?);
            }
            Ok(())
        }
    }
}

fn finish_dml_result(
    rows_affected: u64,
    returning: Option<&BoundReturning>,
    ret_rows: Vec<Vec<Value>>,
) -> Result<SqlResult> {
    if let Some(ret) = returning {
        Ok(SqlResult::Query {
            columns: ret.columns.clone(),
            rows: ret_rows,
        })
    } else {
        Ok(SqlResult::Mutation { rows_affected })
    }
}

fn build_insert_row(
    schema: &TableSchema,
    col_mapping: &[Option<usize>],
    src_values: &[Value],
) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(schema.columns.len());
    for (col, map) in schema.columns.iter().zip(col_mapping.iter()) {
        let val = match map {
            Some(src_pos) => coerce_value(src_values[*src_pos].clone(), col.data_type)?,
            None => col.default.clone().unwrap_or(Value::Null),
        };
        val.validate_for_column(col)?;
        out.push(val);
    }
    Ok(out)
}

fn eval_assignments(
    schema: &TableSchema,
    assignments: &[(usize, BoundExpr)],
    full_row: &[Value],
    params: &[Value],
) -> Result<Vec<(usize, Value)>> {
    let mut updates = Vec::with_capacity(assignments.len());
    for (col_idx, rhs) in assignments {
        let col = &schema.columns[*col_idx];
        let raw = eval_expr(rhs, full_row, params)?;
        let coerced = coerce_value(raw, col.data_type)?;
        coerced.validate_for_column(col)?;
        updates.push((*col_idx, coerced));
    }
    Ok(updates)
}

fn eval_returning_row(
    ret: &BoundReturning,
    mut user_values: Vec<Value>,
    row_id: RowId,
    weight: i64,
    params: &[Value],
) -> Result<Vec<Value>> {
    user_values.push(Value::UInt64(row_id.0));
    user_values.push(Value::Int64(weight));
    let mut out = Vec::with_capacity(ret.exprs.len());
    for e in &ret.exprs {
        out.push(eval_expr(e, &user_values, params)?);
    }
    Ok(out)
}

fn eval_row_id(expr: &BoundExpr, params: &[Value]) -> Result<Option<RowId>> {
    let v = eval_expr(expr, &[], params)?;
    if matches!(v, Value::Null) {
        return Ok(None);
    }
    let (id, order) = row_id_comparison_pivot(&v)
        .ok_or_else(|| Error::SqlExec(format!("cannot compare UINT64 and {}", v.type_name())))?;
    Ok((order == Ordering::Equal).then_some(RowId(id)))
}

fn row_id_comparison_pivot(value: &Value) -> Option<(u64, Ordering)> {
    let signed = match value {
        Value::UInt64(id) => return Some((*id, Ordering::Equal)),
        Value::Int32(id) => i64::from(*id),
        Value::Int64(id) => *id,
        other => {
            let (Value::UInt64(id), order) = numeric_comparison_pivot(other, DataType::UInt64)?
            else {
                unreachable!("UInt64 comparison pivot has UInt64 type");
            };
            return Some((id, order));
        }
    };
    Some(match u64::try_from(signed) {
        Ok(id) => (id, Ordering::Equal),
        Err(_) => (0, Ordering::Greater),
    })
}

fn eval_row_id_range(bounds: &RowIdBounds, params: &[Value]) -> Result<Option<Range<RowId>>> {
    let mut start = 0u64;
    let mut end = u64::MAX;

    if let Some((ref expr, inclusive)) = bounds.lower {
        let v = eval_expr(expr, &[], params)?;
        if matches!(v, Value::Null) {
            return Ok(None);
        }
        if let Some((pivot, order)) = row_id_comparison_pivot(&v) {
            let after_pivot = order == Ordering::Less || (order == Ordering::Equal && !inclusive);
            let Some(lo) = pivot.checked_add(u64::from(after_pivot)) else {
                return Ok(None);
            };
            start = start.max(lo);
        }
    }

    if let Some((ref expr, inclusive)) = bounds.upper {
        let v = eval_expr(expr, &[], params)?;
        if matches!(v, Value::Null) {
            return Ok(None);
        }
        if let Some((pivot, order)) = row_id_comparison_pivot(&v) {
            let include_pivot = order == Ordering::Less || (order == Ordering::Equal && inclusive);
            end = end.min(pivot.saturating_add(u64::from(include_pivot)));
        }
    }

    if start >= end {
        Ok(None)
    } else {
        Ok(Some(RowId(start)..RowId(end)))
    }
}

fn eval_usize_limit(expr: &BoundExpr, params: &[Value], label: &str) -> Result<usize> {
    let v = eval_expr(expr, &[], params)?;
    let n = match coerce_value(v, DataType::Int64)? {
        Value::Int64(n) if n >= 0 => n as usize,
        Value::Int64(n) => {
            return Err(Error::SqlExec(format!(
                "{label} must be non-negative, got {n}"
            )));
        }
        Value::Null => return Err(Error::SqlExec(format!("{label} cannot be NULL"))),
        _ => unreachable!(),
    };
    Ok(n)
}

fn eval_spools(
    db: &Database,
    txn: &OwnedTransaction,
    cte_spools: &[QueryNode],
    params: &[Value],
) -> Result<Vec<Vec<Vec<Value>>>> {
    let mut spools = Vec::with_capacity(cte_spools.len());
    for sp in cte_spools {
        let rows = eval_query_node(db, txn, sp, &spools, params)?;
        spools.push(rows);
    }
    Ok(spools)
}

fn eval_query_node(
    db: &Database,
    txn: &OwnedTransaction,
    node: &QueryNode,
    spools: &[Vec<Vec<Value>>],
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    match node {
        QueryNode::Empty => Ok(Vec::new()),

        QueryNode::Values { rows } => {
            let mut out = Vec::with_capacity(rows.len());
            for expr_row in rows {
                let mut r = Vec::with_capacity(expr_row.len());
                for e in expr_row {
                    r.push(eval_expr(e, &[], params)?);
                }
                out.push(r);
            }
            Ok(out)
        }

        QueryNode::SpoolRef { spool_id } => spools
            .get(*spool_id)
            .cloned()
            .ok_or_else(|| Error::SqlExec(format!("invalid spool id {spool_id}"))),

        QueryNode::PaxScan {
            table_id,
            projection,
            include_row_id,
            include_weight,
            batch_col_types,
            row_id_bounds,
            filters,
            limit_hint,
            ..
        } => {
            let Some(range) = eval_row_id_range(row_id_bounds, params)? else {
                return Ok(Vec::new());
            };
            let max_rows = limit_hint
                .as_ref()
                .map(|e| eval_usize_limit(e, params, "LIMIT"))
                .transpose()?;
            if max_rows == Some(0) {
                return Ok(Vec::new());
            }

            // Split filters into Arrow vectorized ColumnPredicate + residual BoundExprs
            let mut pushed: Option<ColumnPredicate> = None;
            let mut residuals: Vec<&BoundExpr> = Vec::new();
            for f in filters {
                if let Some(cp) = try_to_column_predicate(f, batch_col_types, params) {
                    pushed = Some(match pushed {
                        Some(prev) => ColumnPredicate::And(Box::new(prev), Box::new(cp)),
                        None => cp,
                    });
                } else {
                    residuals.push(f);
                }
            }

            let mut out = Vec::new();
            let mut batch_rows = Vec::new();

            txn.scan_arrow_streaming_with_limit(
                *table_id,
                range,
                Some(projection.as_slice()),
                *include_row_id,
                *include_weight,
                max_rows,
                |pax_batch| {
                    let rb = match &pushed {
                        Some(pred) => pax_batch.filter_with_predicate(pred)?,
                        None => pax_batch.filter_visible()?,
                    };
                    if rb.num_rows() == 0 {
                        return Ok(true);
                    }
                    if residuals.is_empty() {
                        append_record_batch_rows(&rb, &mut out)?;
                    } else {
                        batch_rows.clear();
                        append_record_batch_rows(&rb, &mut batch_rows)?;
                        for row in batch_rows.drain(..) {
                            let mut keep = true;
                            for r in &residuals {
                                if !eval_predicate(r, &row, params)? {
                                    keep = false;
                                    break;
                                }
                            }
                            if keep {
                                out.push(row);
                                if let Some(lim) = max_rows
                                    && out.len() >= lim
                                {
                                    return Ok(false);
                                }
                            }
                        }
                    }
                    if let Some(lim) = max_rows
                        && out.len() >= lim
                    {
                        out.truncate(lim);
                        return Ok(false);
                    }
                    Ok(true)
                },
            )?;

            Ok(out)
        }

        QueryNode::IndexScan {
            table_id,
            index_id,
            key_col_types,
            eq_prefix,
            range_lower,
            range_upper,
            projection,
            include_row_id,
            include_weight,
            filters,
            limit_hint,
            ..
        } => {
            let max_rows = limit_hint
                .as_ref()
                .map(|e| eval_usize_limit(e, params, "LIMIT"))
                .transpose()?;
            if max_rows == Some(0) {
                return Ok(Vec::new());
            }

            let mut eq_vals = Vec::with_capacity(eq_prefix.len());
            for (expr, &col_type) in eq_prefix.iter().zip(key_col_types.iter()) {
                let raw = eval_expr(expr, &[], params)?;
                let Some(val) = coerce_index_eq_value(raw, col_type)? else {
                    return Ok(Vec::new());
                };
                eq_vals.push(val);
            }

            let range_col_type = key_col_types.get(eq_prefix.len()).copied();
            let lo_bound = match (range_lower, range_col_type) {
                (Some((expr, incl)), Some(col_type)) => {
                    let raw = eval_expr(expr, &[], params)?;
                    let Some(bound) = coerce_index_range_bound(raw, *incl, true, col_type)? else {
                        return Ok(Vec::new());
                    };
                    Some(bound)
                }
                _ => None,
            };
            let hi_bound = match (range_upper, range_col_type) {
                (Some((expr, incl)), Some(col_type)) => {
                    let raw = eval_expr(expr, &[], params)?;
                    let Some(bound) = coerce_index_range_bound(raw, *incl, false, col_type)? else {
                        return Ok(Vec::new());
                    };
                    Some(bound)
                }
                _ => None,
            };

            let Some((lower, upper)) = encode_scan_bounds(
                &eq_vals,
                lo_bound.as_ref().map(|(v, i)| (v, *i)),
                hi_bound.as_ref().map(|(v, i)| (v, *i)),
            ) else {
                return Ok(Vec::new());
            };

            let mut out = Vec::new();
            let mut seen_rids: HashSet<RowId> = HashSet::new();
            txn.index_scan_range(*index_id, &lower, upper.as_deref(), |rid| {
                if !seen_rids.insert(rid) {
                    return Ok(true);
                }
                let Some(row) = txn.get_projected(*table_id, rid, Some(projection.as_slice()))?
                else {
                    return Ok(true);
                };
                let mut compact = Vec::with_capacity(
                    usize::from(*include_row_id)
                        + usize::from(*include_weight)
                        + row.values.len(),
                );
                if *include_row_id {
                    compact.push(Value::UInt64(row.row_id.0));
                }
                if *include_weight {
                    compact.push(Value::Int64(row.weight));
                }
                compact.extend(row.values);

                // Always evaluate filters (includes MVCC recheck of indexed columns!).
                for f in filters {
                    if !eval_predicate(f, &compact, params)? {
                        return Ok(true);
                    }
                }
                out.push(compact);
                if let Some(lim) = max_rows
                    && out.len() >= lim
                {
                    return Ok(false);
                }
                Ok(true)
            })?;

            Ok(out)
        }

        QueryNode::ViewScan {
            view_name,
            registration_id,
            filter,
            width,
        } => {
            let view = prepared_view(db, view_name, *registration_id)?;
            let rows = materialize_view_rows(&view);
            if rows.iter().any(|row| row.len() != *width) {
                return Err(Error::SqlExec(format!(
                    "materialized view '{view_name}' returned a different row width than the bound schema"
                )));
            }
            match filter {
                None => Ok(rows),
                Some(pred) => {
                    let mut out = Vec::new();
                    for row in rows {
                        if eval_predicate(pred, &row, params)? {
                            out.push(row);
                        }
                    }
                    Ok(out)
                }
            }
        }

        QueryNode::Filter { input, predicate } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                if eval_predicate(predicate, &row, params)? {
                    out.push(row);
                }
            }
            Ok(out)
        }

        QueryNode::Project { input, exprs } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut proj = Vec::with_capacity(exprs.len());
                for e in exprs {
                    proj.push(eval_expr(e, &row, params)?);
                }
                out.push(proj);
            }
            Ok(out)
        }

        QueryNode::UnionAll { inputs } => {
            let mut out = Vec::new();
            for ch in inputs {
                out.extend(eval_query_node(db, txn, ch, spools, params)?);
            }
            Ok(out)
        }

        QueryNode::ZSetDistinct { positive, negative } => {
            let mut weights: HashMap<RowTuple, (i64, Vec<Value>)> = HashMap::new();
            let mut order: Vec<RowTuple> = Vec::new();
            for ch in positive {
                for row in eval_query_node(db, txn, ch, spools, params)? {
                    let key: RowTuple = row.iter().map(|v| OrdValue(v.clone())).collect();
                    weights
                        .entry(key.clone())
                        .and_modify(|(w, _)| *w += 1)
                        .or_insert_with(|| {
                            order.push(key);
                            (1, row)
                        });
                }
            }
            for ch in negative {
                for row in eval_query_node(db, txn, ch, spools, params)? {
                    let key: RowTuple = row.iter().map(|v| OrdValue(v.clone())).collect();
                    if let Some((w, _)) = weights.get_mut(&key) {
                        *w -= 1;
                    }
                }
            }
            let mut out = Vec::new();
            for key in order {
                if let Some((w, row)) = weights.remove(&key)
                    && w > 0
                {
                    out.push(row);
                }
            }
            Ok(out)
        }

        QueryNode::HashJoin {
            left,
            right,
            kind,
            left_width,
            right_width,
            left_keys,
            right_keys,
            null_safe,
            residual_on,
        } => {
            let l_rows = eval_query_node(db, txn, left, spools, params)?;
            let r_rows = eval_query_node(db, txn, right, spools, params)?;
            execute_hash_join(
                l_rows,
                r_rows,
                *kind,
                *left_width,
                *right_width,
                left_keys,
                right_keys,
                null_safe,
                residual_on.as_ref(),
                params,
            )
        }

        QueryNode::IndexNestedLoopJoin {
            left,
            kind,
            right_width,
            right_table_id,
            right_index_id,
            key_col_types,
            probe_exprs,
            right_projection,
            right_include_row_id,
            right_include_weight,
            right_widen_exprs,
            right_filters,
            residual_on,
            ..
        } => {
            let l_rows = eval_query_node(db, txn, left, spools, params)?;
            execute_index_nested_loop_join(
                txn,
                l_rows,
                *kind,
                *right_width,
                *right_table_id,
                *right_index_id,
                key_col_types,
                probe_exprs,
                right_projection,
                *right_include_row_id,
                *right_include_weight,
                right_widen_exprs,
                right_filters,
                residual_on.as_ref(),
                params,
            )
        }

        QueryNode::NestedLoopJoin {
            left,
            right,
            kind,
            left_width,
            right_width,
            on,
        } => {
            let l_rows = eval_query_node(db, txn, left, spools, params)?;
            let r_rows = eval_query_node(db, txn, right, spools, params)?;
            execute_nested_loop_join(
                l_rows,
                r_rows,
                *kind,
                *left_width,
                *right_width,
                on.as_ref(),
                params,
            )
        }

        QueryNode::HashAggregate {
            input,
            group_by,
            aggregates,
            having,
            post_select,
        } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            execute_hash_aggregate(
                rows,
                group_by,
                aggregates,
                having.as_ref(),
                post_select,
                params,
            )
        }

        QueryNode::Distinct { input } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            let mut seen: HashSet<RowTuple> = HashSet::with_capacity(rows.len());
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let key: RowTuple = row.iter().map(|v| OrdValue(v.clone())).collect();
                if seen.insert(key) {
                    out.push(row);
                }
            }
            Ok(out)
        }

        QueryNode::Window {
            input,
            partition_by,
            order_by,
            funcs,
        } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            execute_window(rows, partition_by, order_by, funcs, params)
        }

        QueryNode::Sort { input, order_by } => {
            let rows = eval_query_node(db, txn, input, spools, params)?;
            execute_sort(rows, order_by, params)
        }

        QueryNode::LimitOffset {
            input,
            limit,
            offset,
        } => {
            let mut rows = eval_query_node(db, txn, input, spools, params)?;
            let off = offset
                .as_ref()
                .map(|e| eval_usize_limit(e, params, "OFFSET"))
                .transpose()?
                .unwrap_or(0);
            if off >= rows.len() {
                return Ok(Vec::new());
            }
            if off > 0 {
                rows.drain(..off);
            }
            if let Some(lim_expr) = limit {
                let lim = eval_usize_limit(lim_expr, params, "LIMIT")?;
                rows.truncate(lim);
            }
            Ok(rows)
        }
    }
}

enum AggAcc {
    Count(i64),
    CountDistinct(HashSet<OrdValue>),
    SumI64 {
        sum: i64,
        saw_any: bool,
    },
    SumU64 {
        sum: u64,
        saw_any: bool,
    },
    SumF64 {
        sum: f64,
        saw_any: bool,
    },
    Avg {
        int_sum: i128,
        float_sum: f64,
        count: u64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl AggAcc {
    fn new(spec: &BoundAggregate) -> Self {
        match spec.kind {
            AggKind::CountStar => Self::Count(0),
            AggKind::Count => {
                if spec.distinct {
                    Self::CountDistinct(HashSet::new())
                } else {
                    Self::Count(0)
                }
            }
            AggKind::Sum => match spec.output_type {
                DataType::Float64 | DataType::Float32 => Self::SumF64 {
                    sum: 0.0,
                    saw_any: false,
                },
                DataType::UInt64 => Self::SumU64 {
                    sum: 0,
                    saw_any: false,
                },
                _ => Self::SumI64 {
                    sum: 0,
                    saw_any: false,
                },
            },
            AggKind::Avg => Self::Avg {
                int_sum: 0,
                float_sum: 0.0,
                count: 0,
            },
            AggKind::Min => Self::Min(None),
            AggKind::Max => Self::Max(None),
        }
    }

    fn update(&mut self, val: Value) -> Result<()> {
        match self {
            Self::Count(n) => {
                if !matches!(val, Value::Null) {
                    *n += 1;
                }
            }
            Self::CountDistinct(set) => {
                if !matches!(val, Value::Null) {
                    set.insert(OrdValue(val));
                }
            }
            Self::SumI64 { sum, saw_any } => {
                if !matches!(val, Value::Null) {
                    let Value::Int64(x) = coerce_value(val, DataType::Int64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(x)
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    *saw_any = true;
                }
            }
            Self::SumU64 { sum, saw_any } => {
                if !matches!(val, Value::Null) {
                    let Value::UInt64(x) = coerce_value(val, DataType::UInt64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(x)
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    *saw_any = true;
                }
            }
            Self::SumF64 { sum, saw_any } => {
                if !matches!(val, Value::Null) {
                    let Value::Float64(x) = coerce_value(val, DataType::Float64)? else {
                        unreachable!()
                    };
                    *sum += x;
                    *saw_any = true;
                }
            }
            Self::Avg {
                int_sum,
                float_sum,
                count,
            } => {
                // The input row vector has fewer than i64::MAX rows, so even summing u64::MAX
                // for every row fits in i128.
                match val {
                    Value::Null => return Ok(()),
                    Value::Int32(x) => *int_sum += i128::from(x),
                    Value::Int64(x) => *int_sum += i128::from(x),
                    Value::UInt64(x) => *int_sum += i128::from(x),
                    other => {
                        let Value::Float64(x) = coerce_value(other, DataType::Float64)? else {
                            unreachable!()
                        };
                        *float_sum += x;
                    }
                }
                *count += 1;
            }
            Self::Min(cur) => {
                if !matches!(val, Value::Null) {
                    let replace = match cur {
                        None => true,
                        Some(existing) => {
                            matches!(sql_compare(&val, existing)?, Some(Ordering::Less))
                        }
                    };
                    if replace {
                        *cur = Some(val);
                    }
                }
            }
            Self::Max(cur) => {
                if !matches!(val, Value::Null) {
                    let replace = match cur {
                        None => true,
                        Some(existing) => {
                            matches!(sql_compare(&val, existing)?, Some(Ordering::Greater))
                        }
                    };
                    if replace {
                        *cur = Some(val);
                    }
                }
            }
        }
        Ok(())
    }

    fn finalize(self) -> Value {
        match self {
            Self::Count(n) => Value::Int64(n),
            Self::CountDistinct(set) => Value::Int64(set.len() as i64),
            Self::SumI64 { sum, saw_any } => {
                if saw_any {
                    Value::Int64(sum)
                } else {
                    Value::Null
                }
            }
            Self::SumU64 { sum, saw_any } => {
                if saw_any {
                    Value::UInt64(sum)
                } else {
                    Value::Null
                }
            }
            Self::SumF64 { sum, saw_any } => {
                if saw_any {
                    Value::Float64(sum)
                } else {
                    Value::Null
                }
            }
            Self::Avg {
                int_sum,
                float_sum,
                count,
            } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float64((int_sum as f64 + float_sum) / count as f64)
                }
            }
            Self::Min(v) | Self::Max(v) => v.unwrap_or(Value::Null),
        }
    }
}

fn execute_hash_aggregate(
    rows: Vec<Vec<Value>>,
    group_by: &[BoundExpr],
    aggregates: &[BoundAggregate],
    having: Option<&BoundExpr>,
    post_select: &[BoundExpr],
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut group_order: Vec<RowTuple> = Vec::new();
    let mut groups: HashMap<RowTuple, (Vec<Value>, Vec<AggAcc>)> = HashMap::new();

    // Ungrouped aggregate on empty input must still produce 1 row (e.g., COUNT(*) = 0).
    if rows.is_empty() && group_by.is_empty() {
        let accs: Vec<AggAcc> = aggregates.iter().map(AggAcc::new).collect();
        group_order.push(Vec::new());
        groups.insert(Vec::new(), (Vec::new(), accs));
    } else {
        for row in &rows {
            let mut key_vals = Vec::with_capacity(group_by.len());
            let mut key_ord = Vec::with_capacity(group_by.len());
            for g in group_by {
                let v = eval_expr(g, row, params)?;
                key_ord.push(OrdValue(v.clone()));
                key_vals.push(v);
            }

            let entry = groups.entry(key_ord.clone()).or_insert_with(|| {
                group_order.push(key_ord);
                let accs = aggregates.iter().map(AggAcc::new).collect();
                (key_vals, accs)
            });

            for (agg_spec, acc) in aggregates.iter().zip(entry.1.iter_mut()) {
                match agg_spec.kind {
                    AggKind::CountStar => {
                        if let AggAcc::Count(n) = acc {
                            *n += 1;
                        }
                    }
                    _ => {
                        let v = eval_expr(agg_spec.arg.as_ref().unwrap(), row, params)?;
                        acc.update(v)?;
                    }
                }
            }
        }
    }

    let mut out = Vec::with_capacity(group_order.len());
    for key in group_order {
        let (group_vals, accs) = groups.remove(&key).unwrap();
        let mut combined = Vec::with_capacity(group_vals.len() + accs.len());
        combined.extend(group_vals);
        for acc in accs {
            combined.push(acc.finalize());
        }
        if let Some(h) = having
            && !eval_predicate(h, &combined, params)?
        {
            continue;
        }
        let mut proj = Vec::with_capacity(post_select.len());
        for e in post_select {
            proj.push(eval_expr(e, &combined, params)?);
        }
        out.push(proj);
    }

    Ok(out)
}

fn execute_sort(
    rows: Vec<Vec<Value>>,
    order_by: &[BoundOrderBy],
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(rows.len());
    for row in rows {
        let mut keys = Vec::with_capacity(order_by.len());
        for ob in order_by {
            keys.push(eval_expr(&ob.expr, &row, params)?);
        }
        keyed.push((keys, row));
    }

    let mut sort_err: Option<Error> = None;
    keyed.sort_by(|(ka, _), (kb, _)| {
        if sort_err.is_some() {
            return Ordering::Equal;
        }
        for ((va, vb), ob) in ka.iter().zip(kb.iter()).zip(order_by.iter()) {
            let ord = match (va, vb) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) => {
                    if ob.nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (_, Value::Null) => {
                    if ob.nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                _ => match sql_compare(va, vb) {
                    Ok(Some(o)) => {
                        if ob.asc {
                            o
                        } else {
                            o.reverse()
                        }
                    }
                    Ok(None) => Ordering::Equal,
                    Err(e) => {
                        sort_err = Some(e);
                        return Ordering::Equal;
                    }
                },
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });

    if let Some(e) = sort_err {
        return Err(e);
    }
    Ok(keyed.into_iter().map(|(_, r)| r).collect())
}

fn execute_window(
    rows: Vec<Vec<Value>>,
    partition_by: &[BoundExpr],
    order_by: &[BoundOrderBy],
    funcs: &[BoundWindowFunc],
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    // Group row indices by partition key, preserving first-seen partition order.
    let mut part_order: Vec<RowTuple> = Vec::new();
    let mut part_map: HashMap<RowTuple, Vec<usize>> = HashMap::new();
    for (idx, row) in rows.iter().enumerate() {
        let mut pkey = Vec::with_capacity(partition_by.len());
        for pe in partition_by {
            pkey.push(OrdValue(eval_expr(pe, row, params)?));
        }
        part_map
            .entry(pkey.clone())
            .or_insert_with(|| {
                part_order.push(pkey);
                Vec::new()
            })
            .push(idx);
    }

    let mut out_rows: Vec<Option<Vec<Value>>> = vec![None; rows.len()];

    for pkey in part_order {
        let indices = part_map.remove(&pkey).unwrap();
        let part_len = indices.len();

        // Evaluate order-by keys and sort partition rows.
        let mut keyed: Vec<(Vec<Value>, usize)> = Vec::with_capacity(part_len);
        for orig_idx in indices {
            let mut okeys = Vec::with_capacity(order_by.len());
            for ob in order_by {
                okeys.push(eval_expr(&ob.expr, &rows[orig_idx], params)?);
            }
            keyed.push((okeys, orig_idx));
        }

        if !order_by.is_empty() {
            let mut sort_err: Option<Error> = None;
            keyed.sort_by(|(ka, _), (kb, _)| {
                if sort_err.is_some() {
                    return Ordering::Equal;
                }
                for ((va, vb), ob) in ka.iter().zip(kb.iter()).zip(order_by.iter()) {
                    let ord = match (va, vb) {
                        (Value::Null, Value::Null) => Ordering::Equal,
                        (Value::Null, _) => {
                            if ob.nulls_first {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                        (_, Value::Null) => {
                            if ob.nulls_first {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            }
                        }
                        _ => match sql_compare(va, vb) {
                            Ok(Some(o)) => {
                                if ob.asc {
                                    o
                                } else {
                                    o.reverse()
                                }
                            }
                            Ok(None) => Ordering::Equal,
                            Err(e) => {
                                sort_err = Some(e);
                                return Ordering::Equal;
                            }
                        },
                    };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                Ordering::Equal
            });
            if let Some(e) = sort_err {
                return Err(e);
            }
        }

        // Precompute peer groups (rows with equal ORDER BY keys).
        let mut peer_start = vec![0usize; part_len];
        let mut peer_end = vec![part_len - 1; part_len];
        let mut dense_ranks = vec![1i64; part_len];
        if !order_by.is_empty() {
            let mut group_start = 0usize;
            let mut d_rank = 1i64;
            for i in 0..part_len {
                if i > 0 && !order_keys_equal(&keyed[i - 1].0, &keyed[i].0)? {
                    for slot in &mut peer_end[group_start..i] {
                        *slot = i - 1;
                    }
                    group_start = i;
                    d_rank += 1;
                }
                peer_start[i] = group_start;
                dense_ranks[i] = d_rank;
            }
            for slot in &mut peer_end[group_start..part_len] {
                *slot = part_len - 1;
            }
        }

        // Evaluate each window function for every row in the sorted partition.
        let mut computed: Vec<Vec<Value>> = vec![Vec::with_capacity(funcs.len()); part_len];
        for wf in funcs {
            for (i, slot) in computed.iter_mut().enumerate().take(part_len) {
                let val = eval_window_cell(
                    wf,
                    i,
                    &keyed,
                    &rows,
                    &peer_start,
                    &peer_end,
                    &dense_ranks,
                    params,
                )?;
                slot.push(val);
            }
        }

        for (pos, (_, orig_idx)) in keyed.into_iter().enumerate() {
            let mut full = rows[orig_idx].clone();
            full.append(&mut computed[pos]);
            out_rows[orig_idx] = Some(full);
        }
    }

    Ok(out_rows.into_iter().map(Option::unwrap).collect())
}

fn order_keys_equal(a: &[Value], b: &[Value]) -> Result<bool> {
    for (va, vb) in a.iter().zip(b.iter()) {
        let eq = match (va, vb) {
            (Value::Null, Value::Null) => true,
            (Value::Null, _) | (_, Value::Null) => false,
            _ => matches!(sql_compare(va, vb)?, Some(Ordering::Equal)),
        };
        if !eq {
            return Ok(false);
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn eval_window_cell(
    wf: &BoundWindowFunc,
    i: usize,
    keyed: &[(Vec<Value>, usize)],
    rows: &[Vec<Value>],
    peer_start: &[usize],
    peer_end: &[usize],
    dense_ranks: &[i64],
    params: &[Value],
) -> Result<Value> {
    let part_len = keyed.len();
    match wf.func {
        WindowFuncKind::RowNumber => Ok(Value::Int64((i + 1) as i64)),
        WindowFuncKind::Rank => Ok(Value::Int64((peer_start[i] + 1) as i64)),
        WindowFuncKind::DenseRank => Ok(Value::Int64(dense_ranks[i])),
        WindowFuncKind::Lag | WindowFuncKind::Lead => {
            let offset: usize = if wf.args.len() >= 2 {
                let v = eval_expr(&wf.args[1], &rows[keyed[i].1], params)?;
                match v {
                    Value::Null => return Ok(Value::Null),
                    other => match coerce_value(other, DataType::Int64)? {
                        Value::Int64(n) if n >= 0 => n as usize,
                        Value::Int64(n) => {
                            return Err(Error::SqlExec(format!(
                                "LAG/LEAD offset must be non-negative, got {n}"
                            )));
                        }
                        _ => unreachable!(),
                    },
                }
            } else {
                1
            };
            let target_pos = if wf.func == WindowFuncKind::Lag {
                i.checked_sub(offset)
            } else {
                let p = i + offset;
                (p < part_len).then_some(p)
            };
            if let Some(tp) = target_pos {
                eval_expr(&wf.args[0], &rows[keyed[tp].1], params)
            } else if wf.args.len() == 3 {
                eval_expr(&wf.args[2], &rows[keyed[i].1], params)
            } else {
                Ok(Value::Null)
            }
        }
        WindowFuncKind::FirstValue
        | WindowFuncKind::LastValue
        | WindowFuncKind::CountStar
        | WindowFuncKind::Count
        | WindowFuncKind::Sum
        | WindowFuncKind::Avg
        | WindowFuncKind::Min
        | WindowFuncKind::Max => {
            let (lo, hi) = resolve_frame_bounds(wf.frame, i, part_len, peer_start, peer_end);
            let is_empty = lo > hi || lo >= part_len as isize || hi < 0;
            if is_empty {
                return Ok(match wf.func {
                    WindowFuncKind::CountStar | WindowFuncKind::Count => Value::Int64(0),
                    _ => Value::Null,
                });
            }
            let lo_u = lo.max(0) as usize;
            let hi_u = (hi as usize).min(part_len - 1);
            match wf.func {
                WindowFuncKind::FirstValue => eval_expr(&wf.args[0], &rows[keyed[lo_u].1], params),
                WindowFuncKind::LastValue => eval_expr(&wf.args[0], &rows[keyed[hi_u].1], params),
                WindowFuncKind::CountStar => Ok(Value::Int64((hi_u - lo_u + 1) as i64)),
                _ => {
                    let agg_kind = match wf.func {
                        WindowFuncKind::Count => AggKind::Count,
                        WindowFuncKind::Sum => AggKind::Sum,
                        WindowFuncKind::Avg => AggKind::Avg,
                        WindowFuncKind::Min => AggKind::Min,
                        WindowFuncKind::Max => AggKind::Max,
                        _ => unreachable!(),
                    };
                    let spec = BoundAggregate {
                        kind: agg_kind,
                        arg: None,
                        distinct: false,
                        output_type: wf.output_type,
                    };
                    let mut acc = AggAcc::new(&spec);
                    for pos in lo_u..=hi_u {
                        let v = eval_expr(&wf.args[0], &rows[keyed[pos].1], params)?;
                        acc.update(v)?;
                    }
                    Ok(acc.finalize())
                }
            }
        }
    }
}

fn resolve_frame_bounds(
    frame: crate::sql::binder::WindowFrameSpec,
    i: usize,
    part_len: usize,
    peer_start: &[usize],
    peer_end: &[usize],
) -> (isize, isize) {
    let i_s = i as isize;
    let last = (part_len as isize) - 1;
    match frame.units {
        WindowFrameUnits::Rows => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i_s - (n as isize),
                WindowFrameBoundSpec::CurrentRow => i_s,
                WindowFrameBoundSpec::Following(n) => i_s + (n as isize),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i_s - (n as isize),
                WindowFrameBoundSpec::CurrentRow => i_s,
                WindowFrameBoundSpec::Following(n) => i_s + (n as isize),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            (lo, hi)
        }
        WindowFrameUnits::Range => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => peer_start[i] as isize,
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => 0,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => peer_end[i] as isize,
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => last,
            };
            (lo, hi)
        }
    }
}
