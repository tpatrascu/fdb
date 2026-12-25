//! Execution of `INSERT`, `UPDATE` and `DELETE` on an ordinary view.
//!
//! Every row the statement will handle is collected before the first write, so neither a check
//! nor a trigger condition can depend on what the statement itself has written, and a statement
//! that reads its own target ends.
use std::sync::Arc;

use super::executor::{
    build_insert_row, eval_returning_row, execute_write_plan, finish_dml_result,
    run_pipeline_to_rows,
};
use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::spill::MemoryReservation;
use crate::exec::{ExecutionStats, stop};
use crate::page::meta::TriggerEvent;
use crate::sql::SqlResult;
use crate::sql::binder::{BoundReturning, ViewCheck};
use crate::sql::expr::{eval_expr, eval_predicate};
use crate::sql::settings::SessionSettings;
use crate::sql::statement_plan::{TriggerInputPlan, TriggerPlan, ViewRoutePlan, ViewWritePlan};
use crate::sql::types::coerce_value;
use crate::types::{TableId, TableSchema, Value, row_bytes};

/// What a table write does differently on behalf of a view.
pub(super) struct ViewGuard<'a> {
    checks: &'a [ViewCheck],
    event: TriggerEvent,
    /// Holds the rows the statement keeps in memory. Its manager is the whole statement's.
    pub(super) memory: MemoryReservation,
}

impl ViewGuard<'_> {
    /// `row` has the columns the checks are bound to.
    pub(super) fn check(&self, row: &[Value]) -> Result<()> {
        for check in self.checks {
            if !eval_predicate(&check.predicate, row, &[])? {
                return Err(Error::SqlExec(format!(
                    "{} violates WITH CHECK OPTION: the new row does not satisfy the filter of \
                     view '{}'",
                    self.event.name(),
                    check.view
                )));
            }
        }
        Ok(())
    }

    pub(super) fn charge<'v>(&mut self, values: impl IntoIterator<Item = &'v Value>) -> Result<()> {
        charge(&mut self.memory, values)
    }
}

fn charge<'v>(
    memory: &mut MemoryReservation,
    values: impl IntoIterator<Item = &'v Value>,
) -> Result<()> {
    memory.try_grow(row_bytes(values)).map(|_| ())
}

pub(super) fn execute_view_write(
    db: &Database,
    txn: &mut OwnedTransaction,
    settings: &SessionSettings,
    write: &ViewWritePlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
) -> Result<SqlResult> {
    let manager = settings.effective_memory_manager(db.memory_manager(), &db.config().exec);
    let memory = manager.reserve("view_write", None);
    match &write.route {
        ViewRoutePlan::Table(plan) => {
            // Without policies, the user must not write anything.
            let policies = write.policies.clone().unwrap_or_default();
            txn.with_policies(Some(policies), |txn| {
                execute_write_plan(db, txn, settings, plan, params, last_stats, None)
            })
        }
        ViewRoutePlan::Automatic { checks, plan, .. } => {
            let mut guard = ViewGuard {
                checks,
                event: write.event,
                memory,
            };
            let mut run = |txn: &mut OwnedTransaction| {
                let guard = Some(&mut guard);
                execute_write_plan(db, txn, settings, plan, params, last_stats, guard)
            };
            match &write.policies {
                Some(policies) => txn.with_policies(Some(Arc::clone(policies)), run),
                None => run(txn),
            }
        }
        ViewRoutePlan::Trigger(trigger) => {
            fire_trigger(db, txn, settings, trigger, params, last_stats, memory)
        }
    }
}

/// Insert `sources` once all of them have passed the checks.
#[allow(clippy::too_many_arguments)]
pub(super) fn insert_checked_rows(
    txn: &mut OwnedTransaction,
    table_id: TableId,
    schema: &TableSchema,
    col_mapping: &[Option<usize>],
    sources: impl Iterator<Item = Result<Vec<Value>>>,
    returning: Option<&BoundReturning>,
    params: &[Value],
    guard: &mut ViewGuard<'_>,
) -> Result<SqlResult> {
    let mut rows = Vec::new();
    for source in sources {
        stop::check()?;
        let row = build_insert_row(schema, col_mapping, &source?)?;
        guard.check(&row)?;
        guard.charge(&row)?;
        rows.push(row);
    }
    let mut affected = 0;
    let mut returned = Vec::new();
    for row in rows {
        let image = returning.map(|r| (r, row.clone()));
        let row_id = txn.insert(table_id, row)?;
        affected += 1;
        if let Some((returning, image)) = image {
            let out = eval_returning_row(returning, image, row_id, params)?;
            guard.charge(&out)?;
            returned.push(out);
        }
    }
    finish_dml_result(affected, returning, returned)
}

fn fire_trigger(
    db: &Database,
    txn: &mut OwnedTransaction,
    settings: &SessionSettings,
    trigger: &TriggerPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
    mut memory: MemoryReservation,
) -> Result<SqlResult> {
    let mut source_memory = memory.sibling("view_write_source");
    let mut read = |plan| -> Result<Vec<Vec<Value>>> {
        let (rows, stats) =
            run_pipeline_to_rows(db, txn, settings, plan, params, Some(&mut source_memory))?;
        *last_stats = stats;
        Ok(rows)
    };
    let columns = &trigger.columns;
    let old_image = |row: Vec<Value>| -> Result<Vec<Value>> {
        row.into_iter()
            .zip(columns)
            .map(|(value, col)| coerce_value(value, col.data_type))
            .collect()
    };
    let new_image = |source: Vec<Value>, mapping: &[Option<usize>]| -> Result<Vec<Value>> {
        mapping
            .iter()
            .zip(columns)
            .map(|(position, col)| match position {
                Some(position) => coerce_value(source[*position].clone(), col.data_type),
                None => Ok(Value::Null),
            })
            .collect()
    };

    let mut images = Vec::new();
    let mut keep = |image: Vec<Value>| -> Result<()> {
        stop::check()?;
        charge(&mut memory, &image)?;
        images.push(image);
        Ok(())
    };
    match &trigger.input {
        TriggerInputPlan::Values { rows, mapping } => {
            for row in rows {
                let source = row
                    .iter()
                    .map(|e| eval_expr(e, &[], params))
                    .collect::<Result<_>>()?;
                keep(new_image(source, mapping)?)?;
            }
        }
        TriggerInputPlan::Query { plan, mapping } => {
            for source in read(plan)? {
                keep(new_image(source, mapping)?)?;
            }
        }
        TriggerInputPlan::Update { plan, assignments } => {
            for row in read(plan)? {
                let mut image = old_image(row)?;
                let assigned = assignments
                    .iter()
                    .map(|(col, value)| {
                        let value = eval_expr(value, &image, params)?;
                        Ok((*col, coerce_value(value, columns[*col].data_type)?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                image.extend_from_within(..);
                for (col, value) in assigned {
                    image[columns.len() + col] = value;
                }
                keep(image)?;
            }
        }
        TriggerInputPlan::Delete { plan } => {
            for row in read(plan)? {
                keep(old_image(row)?)?;
            }
        }
    }
    drop(source_memory);
    // All of them before the first action, so that a refused row changes nothing.
    if let Some(policy) = &trigger.policy {
        for image in &images {
            stop::check()?;
            match &trigger.input {
                TriggerInputPlan::Values { .. } | TriggerInputPlan::Query { .. } => {
                    policy.check_insert_image(image)?;
                }
                TriggerInputPlan::Update { .. } => {
                    let (old, new) = image.split_at(columns.len());
                    policy.check_update(old, new)?;
                }
                TriggerInputPlan::Delete { .. } => policy.check_delete(image)?,
            }
        }
    }

    let mut fired = 0;
    let mut returned = Vec::new();
    for image in images {
        stop::check()?;
        if let Some(condition) = &trigger.condition
            && !eval_predicate(condition, &[], &image)?
        {
            continue;
        }
        for action in &trigger.actions {
            let mut guard = ViewGuard {
                checks: &[],
                event: TriggerEvent::Insert,
                memory: memory.sibling("view_trigger_action"),
            };
            let mut stats = ExecutionStats::default();
            // The image takes the place of the statement parameters, see `BoundExpr::Transition`.
            // A trigger belongs to the host, whoever fires it.
            txn.with_policies(None, |txn| {
                let guard = Some(&mut guard);
                execute_write_plan(db, txn, settings, action, &image, &mut stats, guard)
            })?;
            last_stats.absorb(&stats);
        }
        fired += 1;
        if let Some(returning) = &trigger.returning {
            // The result row is the new one unless the event has none.
            let row = &image[image.len() - columns.len()..];
            let out = returning
                .exprs
                .iter()
                .map(|e| eval_expr(e, row, params))
                .collect::<Result<Vec<_>>>()?;
            charge(&mut memory, &out)?;
            returned.push(out);
        }
    }
    finish_dml_result(fired, trigger.returning.as_ref(), returned)
}
