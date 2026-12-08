//! Synchronous SQL physical plan executor operating directly on `Database` and `OwnedTransaction`,
//! delegating analytical and general queries to the vectorized push-pipeline engine.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};

use crate::db::{Database, OwnedTransaction};
use crate::dbsp::view::RegisteredView;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch, zero_col_record_batch};
use crate::exec::pipeline::plan::{PipelinePlan, execute_pipeline_plan, open_pipeline_plan_stream};
use crate::exec::pipeline::{ExecContext, PipelineBatchIter};
use crate::exec::{AtomicExecutionStats, ExecutionStats};
use crate::sql::SqlResult;
use crate::sql::binder::{
    BoundConflictAction, BoundConflictTarget, BoundOnConflict, BoundReturning,
};
use crate::sql::expr::{BoundExpr, eval_expr, eval_predicate};
use crate::sql::planner::PhysicalPlan;
use crate::sql::types::{
    ColumnMeta, append_record_batch_rows, coerce_value, format_value, row_id_comparison_pivot,
};
use crate::sql::views::{create_dbsp_materialized_view, view_columns};
use crate::types::{DataType, IndexId, RowId, TableId, TableSchema, Value};

/// Cloneable cancellation handle for a running query.
///
/// A token owns one shared flag; cloning hands out another handle to the *same* flag, so a
/// clone can be moved to another thread (the type is `Send + Sync`) and used to stop a query
/// that a different thread is driving. Cancellation is cooperative: it takes effect at the next
/// operator / batch boundary, so the batch or breaker stage already in flight is abandoned
/// rather than interrupted mid-step.
///
/// Obtain one from [`SqlBatchStream::cancel_token`], or create it up front and pass it to
/// [`crate::sql::SqlSession::execute_stream_params_with_token`] to also cover the eager
/// upstream-breaker phase that runs before the stream value exists.
#[derive(Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    /// Create a fresh token that has not been cancelled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation. Idempotent, and callable from any thread.
    pub fn cancel(&self) {
        self.0.store(true, AtomicOrdering::Relaxed);
    }

    /// Whether cancellation was requested through this token or any clone of it.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(AtomicOrdering::Relaxed)
    }

    /// Borrow the shared flag so it can be handed to [`ExecContext::new`].
    pub fn flag(&self) -> &AtomicBool {
        &self.0
    }
}

/// RAII guard for autocommit read-only transactions.
///
/// Ensures `OwnedTransaction::finish_readonly()` is always invoked on error, early stream drop,
/// or normal completion so `oldest_active_read_ts()` never leaks.
pub struct ReadOnlyGuard(Option<OwnedTransaction>);

impl ReadOnlyGuard {
    pub fn new(txn: OwnedTransaction) -> Self {
        Self(Some(txn))
    }

    /// The guarded transaction, or `None` once it has been finished or released.
    pub fn txn(&self) -> Option<&OwnedTransaction> {
        self.0.as_ref()
    }

    /// The guarded transaction, or an error if it has already been finished or released.
    pub(crate) fn require_txn(&self) -> Result<&OwnedTransaction> {
        self.txn().ok_or_else(|| {
            Error::SqlExec("read-only guard was accessed after its transaction ended".into())
        })
    }

    /// Explicitly finalize the read-only transaction and propagate any error.
    pub fn finish(mut self) -> Result<()> {
        if let Some(txn) = self.0.take() {
            txn.finish_readonly()?;
        }
        Ok(())
    }

    /// Release the read-only transaction in place, propagating any error (idempotent).
    ///
    /// Crate-internal: releasing leaves the guard empty, which only the stream lifecycle in
    /// this module is positioned to sequence correctly.
    pub(crate) fn release(&mut self) -> Result<()> {
        match self.0.take() {
            Some(txn) => txn.finish_readonly(),
            None => Ok(()),
        }
    }
}

impl Drop for ReadOnlyGuard {
    fn drop(&mut self) {
        // A failure here cannot be reported from `Drop`; every explicit exit path calls
        // `release` (via `StreamTxn::release_if_owned`) first so the error is surfaced there.
        let _ = self.release();
    }
}

enum StreamTxn<'a> {
    /// Snapshot of the session's explicit transaction, released by the session, not the stream.
    Borrowed(&'a OwnedTransaction),
    /// Autocommit read snapshot owned by the stream.
    Owned(Box<ReadOnlyGuard>),
    /// Metadata-only stream (`EXPLAIN` / `SHOW` / `DESCRIBE`): no MVCC snapshot is held, so
    /// there is nothing to pin and nothing to release.
    None,
}

impl<'a> StreamTxn<'a> {
    fn as_txn(&self) -> Option<&OwnedTransaction> {
        match self {
            StreamTxn::Borrowed(t) => Some(t),
            StreamTxn::Owned(g) => g.txn(),
            StreamTxn::None => None,
        }
    }

    /// The snapshot this stream reads under, or an error if it has already been released.
    fn require_txn(&self) -> Result<&OwnedTransaction> {
        self.as_txn().ok_or_else(|| {
            Error::SqlExec("streaming query lost its MVCC snapshot before completing".into())
        })
    }

    /// Release an owned autocommit snapshot, propagating `finish_readonly`'s error. Idempotent.
    fn release_if_owned(&mut self) -> Result<()> {
        match self {
            StreamTxn::Owned(g) => g.release(),
            StreamTxn::Borrowed(_) | StreamTxn::None => Ok(()),
        }
    }
}

enum StreamInner {
    Pipeline(Box<PipelineBatchIter>),
    Static(std::vec::IntoIter<ExecBatch>),
    Done,
}

/// Lazy vectorized batch iterator returned by [`crate::sql::SqlSession::execute_stream`].
///
/// Holds either a borrowed reference to an explicit session transaction or an owned
/// [`ReadOnlyGuard`] for autocommit reads, guaranteeing MVCC snapshot cleanup on drop,
/// cancellation, error, or exhaustion.
pub struct SqlBatchStream<'a> {
    /// Declared first so it is dropped first: the iterator owns PAX cursors and buffered leaf
    /// `Buffer`s read under the snapshot, and they must be released before `txn` removes the
    /// transaction from the active set.
    inner: StreamInner,
    txn: StreamTxn<'a>,
    db: Arc<Database>,
    /// Re-checked before every pipeline batch, because the stream can outlive the DDL that
    /// invalidates it. See [`PreparedStamps`].
    stamps: PreparedStamps,
    params: Vec<Value>,
    columns: Vec<ColumnMeta>,
    schema: SchemaRef,
    stats: AtomicExecutionStats,
    cancelled: CancelToken,
}

impl<'a> SqlBatchStream<'a> {
    /// Pull the next non-empty [`ExecBatch`], returning `None` when exhausted or cancelled.
    pub fn next_batch(&mut self) -> Option<Result<ExecBatch>> {
        if self.cancelled.is_cancelled() {
            return self.finish(None);
        }
        // Re-check the catalog stamps before producing another pipeline batch: this stream can
        // outlive an `ALTER TABLE ADD COLUMN` or a `DROP MATERIALIZED VIEW`, neither of which is
        // blocked by its read snapshot. Terminating through `finish` keeps the MVCC snapshot
        // release on this path identical to every other failure exit.
        //
        // `StreamInner::Static` is exempt by construction: `PointGet`, `EXPLAIN`, `SHOW` and
        // `DESCRIBE` are fully materialized at open, so their batches already exist and nothing
        // downstream still consults the catalog.
        if matches!(self.inner, StreamInner::Pipeline(_))
            && let Err(e) = self.stamps.validate(&self.db)
        {
            return self.finish(Some(e));
        }
        match &mut self.inner {
            StreamInner::Done => None,
            StreamInner::Static(iter) => match iter.next() {
                Some(b) => Some(Ok(b)),
                None => self.finish(None),
            },
            StreamInner::Pipeline(iter) => {
                let txn = match self.txn.require_txn() {
                    Ok(txn) => txn,
                    Err(e) => return self.finish(Some(e)),
                };
                let ctx = ExecContext::new(
                    &self.db,
                    txn,
                    &self.params,
                    &self.db.config().exec,
                    &self.stats,
                    self.cancelled.flag(),
                );
                match iter.next_batch(&ctx) {
                    Ok(Some(batch)) => match align_batch_schema(batch, &self.schema) {
                        Ok(aligned) => Some(Ok(aligned)),
                        Err(e) => self.finish(Some(e)),
                    },
                    Ok(None) => self.finish(None),
                    Err(e) => self.finish(Some(e)),
                }
            }
        }
    }

    /// Terminate the stream, releasing any owned MVCC snapshot.
    ///
    /// Returns `err` if the stream is ending because of one; otherwise the release error, if
    /// any, is reported rather than silently discarded (the previous behavior), so a failed
    /// `finish_readonly` cannot pass for clean exhaustion.
    fn finish(&mut self, err: Option<Error>) -> Option<Result<ExecBatch>> {
        self.inner = StreamInner::Done;
        let released = self.txn.release_if_owned();
        match (err, released) {
            (Some(e), _) => Some(Err(e)),
            (None, Err(e)) => Some(Err(e)),
            (None, Ok(())) => None,
        }
    }

    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    pub fn stats(&self) -> ExecutionStats {
        self.stats.snapshot()
    }

    /// Detached cancellation handle for this stream.
    ///
    /// The returned [`CancelToken`] is a clone of the stream's own token: it is `Send + Sync`,
    /// may be moved to another thread, and cancelling it stops this stream at the next batch
    /// boundary even while the owning thread is blocked inside [`Self::next_batch`].
    pub fn cancel_token(&self) -> CancelToken {
        self.cancelled.clone()
    }

    /// Cancel this stream, so the next [`Self::next_batch`] call releases the MVCC snapshot and
    /// returns `None`. Equivalent to `self.cancel_token().cancel()`.
    pub fn cancel(&self) {
        self.cancelled.cancel();
    }
}

impl Iterator for SqlBatchStream<'_> {
    type Item = Result<ExecBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch()
    }
}

/// Zero-copy schema alignment so every batch yielded by `SqlBatchStream` carries the exact
/// `SchemaRef` returned by `SqlBatchStream::schema()` (matching field names & nullability across
/// `UNION ALL` branches and `NOT NULL` scans).
fn align_batch_schema(batch: ExecBatch, target_schema: &SchemaRef) -> Result<ExecBatch> {
    if batch.batch.schema() == *target_schema {
        return Ok(batch);
    }
    let aligned = if target_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(target_schema), batch.num_rows())?
    } else {
        RecordBatch::try_new(Arc::clone(target_schema), batch.batch.columns().to_vec())?
    };
    Ok(ExecBatch {
        batch: aligned,
        weights: batch.weights,
    })
}

pub fn execute_plan(
    db: &Arc<Database>,
    active_txn: &mut Option<OwnedTransaction>,
    plan: &PhysicalPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
) -> Result<SqlResult> {
    *last_stats = ExecutionStats::default();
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

        // --- Read Queries (Autocommit uses zero-WAL ReadOnlyGuard) ---
        PhysicalPlan::PointGet { .. } | PhysicalPlan::Query { .. } => {
            if let Some(txn) = active_txn.as_ref() {
                execute_read_plan(db, txn, plan, params, last_stats)
            } else {
                let guard = ReadOnlyGuard::new(db.begin_owned_txn());
                let res = execute_read_plan(db, guard.require_txn()?, plan, params, last_stats);
                if res.is_ok() {
                    guard.finish()?;
                }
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
                txn.write_statement(|txn| execute_write_plan(db, txn, plan, params, last_stats))
            } else {
                let mut txn = db.begin_owned_txn();
                let res = execute_write_plan(db, &mut txn, plan, params, last_stats);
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

/// Open a lazy vectorized [`SqlBatchStream`] over a read-only `PhysicalPlan`.
///
/// `cancel` governs both the eager upstream-breaker phase run here (sorts, hash builds, spooled
/// CTEs) and the lazy final stage pulled through the returned stream, so a token cancelled
/// before or during this call aborts the query instead of running the breakers to completion.
pub fn execute_plan_stream<'a>(
    db: &Arc<Database>,
    active_txn: &'a Option<OwnedTransaction>,
    plan: &PhysicalPlan,
    stamps: PreparedStamps,
    params: &[Value],
    cancel: CancelToken,
) -> Result<SqlBatchStream<'a>> {
    if let Some(txn) = active_txn.as_ref() {
        txn.ensure_active()?;
    }

    match plan {
        PhysicalPlan::Query {
            plan: pipe_plan,
            output_columns,
        } => {
            let txn = match active_txn.as_ref() {
                Some(t) => StreamTxn::Borrowed(t),
                None => StreamTxn::Owned(Box::new(ReadOnlyGuard::new(db.begin_owned_txn()))),
            };
            let stats = AtomicExecutionStats::default();
            let iter = {
                let ctx = ExecContext::new(
                    db,
                    txn.require_txn()?,
                    params,
                    &db.config().exec,
                    &stats,
                    cancel.flag(),
                );
                open_pipeline_plan_stream(pipe_plan, &ctx)?
            };
            Ok(SqlBatchStream {
                db: Arc::clone(db),
                txn,
                stamps,
                params: params.to_vec(),
                columns: output_columns.clone(),
                schema: Arc::clone(&pipe_plan.output_schema),
                stats,
                cancelled: cancel,
                inner: StreamInner::Pipeline(Box::new(iter)),
            })
        }
        PhysicalPlan::PointGet { .. } => {
            let mut txn = match active_txn.as_ref() {
                Some(t) => StreamTxn::Borrowed(t),
                None => StreamTxn::Owned(Box::new(ReadOnlyGuard::new(db.begin_owned_txn()))),
            };
            let mut stats_val = ExecutionStats::default();
            let SqlResult::Query { columns, rows } =
                execute_read_plan(db, txn.require_txn()?, plan, params, &mut stats_val)?
            else {
                unreachable!();
            };
            // The row is already materialized, so the snapshot is released eagerly rather than
            // being pinned for the lifetime of the stream. Not a `Drop` context, so a failed
            // `finish_readonly` is reported instead of discarded.
            txn.release_if_owned()?;
            let schema = nullable_schema_from_metas(&columns);
            let batches = if rows.is_empty() {
                Vec::new()
            } else {
                vec![ExecBatch::new(rows_to_record_batch(&schema, &rows)?)]
            };
            Ok(SqlBatchStream {
                db: Arc::clone(db),
                txn,
                stamps,
                params: Vec::new(),
                columns,
                schema,
                stats: AtomicExecutionStats::from_stats(stats_val),
                cancelled: cancel,
                inner: StreamInner::Static(batches.into_iter()),
            })
        }
        PhysicalPlan::Explain(_)
        | PhysicalPlan::ExplainText(_)
        | PhysicalPlan::ShowTables
        | PhysicalPlan::DescribeTable { .. }
        | PhysicalPlan::ShowIndexes { .. } => {
            let mut no_txn = None;
            let mut ignored_stats = ExecutionStats::default();
            let SqlResult::Query { columns, rows } =
                execute_plan(db, &mut no_txn, plan, params, &mut ignored_stats)?
            else {
                unreachable!();
            };
            let schema = nullable_schema_from_metas(&columns);
            let batches = if rows.is_empty() {
                Vec::new()
            } else {
                vec![ExecBatch::new(rows_to_record_batch(&schema, &rows)?)]
            };
            Ok(SqlBatchStream {
                db: Arc::clone(db),
                txn: StreamTxn::None,
                stamps,
                params: Vec::new(),
                columns,
                schema,
                stats: AtomicExecutionStats::default(),
                cancelled: cancel,
                inner: StreamInner::Static(batches.into_iter()),
            })
        }
        _ => Err(Error::SqlExec(
            "execute_stream only supports read queries (SELECT / EXPLAIN / SHOW / DESCRIBE)".into(),
        )),
    }
}

fn nullable_schema_from_metas(columns: &[ColumnMeta]) -> SchemaRef {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new(&c.name, c.data_type.to_arrow_type(), true))
        .collect();
    Arc::new(Schema::new(fields))
}

fn run_pipeline_to_rows(
    db: &Database,
    txn: &OwnedTransaction,
    plan: &PipelinePlan,
    params: &[Value],
) -> Result<(Vec<Vec<Value>>, ExecutionStats)> {
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::new(db, txn, params, &db.config().exec, &stats, &cancelled);
    let mut batches = execute_pipeline_plan(plan, &ctx)?;
    let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
    let mut rows = Vec::with_capacity(total_rows);
    // Drained, not borrowed: each batch's Arrow buffers are released as soon as its rows are
    // converted, instead of keeping the whole result set alive alongside the `Value` rows.
    for eb in batches.drain(..) {
        append_record_batch_rows(&eb.batch, &mut rows)?;
    }
    Ok((rows, stats.snapshot()))
}

fn ensure_no_open_txn(active_txn: &Option<OwnedTransaction>, op: &str) -> Result<()> {
    if active_txn.is_some() {
        return Err(Error::SqlExec(format!(
            "{op} cannot be executed inside an explicit transaction block"
        )));
    }
    Ok(())
}

/// The catalog stamps a prepared statement was planned against.
///
/// [`crate::sql::SqlSession::execute_prepared`] checks these once, immediately before running
/// the plan, which is sufficient for a materialized execution. A [`SqlBatchStream`] is not
/// materialized: it can outlive the DDL that invalidates it, so it keeps a copy of the stamps
/// and re-checks them before every batch.
///
/// Re-checking is necessary rather than belt-and-braces, because the two DDL operations that
/// can invalidate a stamp are not blocked by a live read snapshot. `Database::drop_table` and
/// `drop_index` refuse while any transaction is active, but `alter_table_add_column` only takes
/// `commit_ddl_gate.write()` and bumps `schema.version` in place, and `drop_view` is ungated.
/// Without this re-check a stream keeps emitting batches shaped by its captured projection
/// after the schema it was planned against is gone.
#[derive(Debug, Clone, Default)]
pub struct PreparedStamps {
    schema: Vec<(TableId, u32)>,
    views: Vec<(String, u64)>,
    indexes: Vec<(IndexId, TableId)>,
}

impl PreparedStamps {
    /// Build the stamp set to validate. `PreparedStamps::default()` is the empty set, which
    /// validates trivially — correct only for a plan that references no catalog object.
    pub fn new(
        schema: Vec<(TableId, u32)>,
        views: Vec<(String, u64)>,
        indexes: Vec<(IndexId, TableId)>,
    ) -> Self {
        Self {
            schema,
            views,
            indexes,
        }
    }

    /// Re-check every stamp against the live catalog.
    pub fn validate(&self, db: &Database) -> Result<()> {
        validate_stamps(db, &self.schema, &self.views, &self.indexes)
    }
}

/// Re-check a prepared statement's catalog stamps against the live catalog.
///
/// This is the single implementation shared by the pre-execution check in
/// [`crate::sql::SqlSession::execute_prepared`] and the per-batch check in
/// [`SqlBatchStream::next_batch`], so the two can never drift apart or report different errors.
///
/// It takes borrowed slices rather than a [`PreparedStamps`] so the pre-execution check can
/// validate a `PreparedStatement` in place: that path runs on every OLTP execution and must not
/// allocate just to read three stamp lists.
pub(crate) fn validate_stamps(
    db: &Database,
    schema: &[(TableId, u32)],
    views: &[(String, u64)],
    indexes: &[(IndexId, TableId)],
) -> Result<()> {
    let vanished = |tid: TableId| {
        Error::SqlExec(format!(
            "prepared statement invalidated: table id {} no longer exists",
            tid.0
        ))
    };
    for &(tid, expected_ver) in schema {
        let version = db.table_schema_version(tid).map_err(|_| vanished(tid))?;
        if version != expected_ver {
            // Only the mismatch path pays for cloning the schema to name the table. If the
            // table also vanishes in that window, report that instead of naming it by id
            // inside a "schema changed" message.
            let name = db.table_schema(tid).map_err(|_| vanished(tid))?.name;
            return Err(Error::SqlExec(format!(
                "prepared statement invalidated: schema of table '{name}' changed (v{expected_ver} -> v{version})"
            )));
        }
    }
    for (name, registration_id) in views {
        prepared_view(db, name, *registration_id)?;
    }
    for &(iid, expected_tid) in indexes {
        let def = db.index_def(iid).map_err(|_| {
            Error::SqlExec(format!(
                "prepared statement invalidated: index id {} no longer exists",
                iid.0
            ))
        })?;
        if def.table_id != expected_tid {
            return Err(Error::SqlExec(format!(
                "prepared statement invalidated: index '{}' no longer belongs to table {}",
                def.name, expected_tid.0
            )));
        }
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
    last_stats: &mut ExecutionStats,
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
            last_stats.rows_scanned = 1;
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
            // Coerce to the declared output types, exactly as every vectorized path does
            // (`ProjectOp` emits `output_types`-typed arrays, and the streaming `PointGet`
            // arm coerces through `rows_to_record_batch`). Without this the OLTP fast path
            // would return values of a different type than the `ColumnMeta` it advertises,
            // and `execute()` would answer the same SQL differently from `execute_stream()`.
            if output_exprs.len() != output_columns.len() {
                return Err(Error::SqlExec(format!(
                    "PointGet plan declares {} output columns but {} output expressions",
                    output_columns.len(),
                    output_exprs.len()
                )));
            }
            let mut out_row = Vec::with_capacity(output_exprs.len());
            for (e, col) in output_exprs.iter().zip(output_columns) {
                out_row.push(coerce_value(
                    eval_expr(e, &compact, params)?,
                    col.data_type,
                )?);
            }
            Ok(SqlResult::Query {
                columns: output_columns.clone(),
                rows: vec![out_row],
            })
        }
        PhysicalPlan::Query {
            plan,
            output_columns,
        } => {
            let (rows, stats) = run_pipeline_to_rows(db, txn, plan, params)?;
            *last_stats = stats;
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
    last_stats: &mut ExecutionStats,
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
            plan,
            on_conflict,
            returning,
            ..
        } => {
            // Materialize SELECT first so `INSERT INTO t SELECT * FROM t` never loops forever.
            let (src_rows, stats) = run_pipeline_to_rows(db, txn, plan, params)?;
            *last_stats = stats;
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
            last_stats.rows_scanned = 1;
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
            let (matched, stats) = run_pipeline_to_rows(db, txn, scan, params)?;
            *last_stats = stats;
            let n_user = schema.columns.len();
            let mut planned_updates = Vec::with_capacity(matched.len());
            for full_row in matched {
                let (row_id, weight) = dml_scan_row_id_and_weight(&full_row, n_user)?;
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
                last_stats.rows_scanned = 1;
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
            if !need_fetch {
                last_stats.rows_scanned = 1;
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
            let (matched, stats) = run_pipeline_to_rows(db, txn, scan, params)?;
            *last_stats = stats;
            let n_user = schema.columns.len();
            let mut deleted_count = 0u64;
            let mut ret_rows = Vec::new();
            for full_row in matched {
                let (row_id, weight) = dml_scan_row_id_and_weight(&full_row, n_user)?;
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
                ret_rows.push(eval_returning_row(
                    ret,
                    new_vals,
                    conflict_rid,
                    weight,
                    params,
                )?);
            }
            Ok(())
        }
    }
}

/// Split the `_row_id` and Z-set weight out of a DML scan row.
///
/// `build_full_table_scan_for_dml` always emits `[user columns.., _row_id, _weight]` with both
/// `include_row_id` and `include_weight` set. Validating that contract here means a planner
/// drift surfaces as an error on the statement instead of an out-of-bounds index, an
/// `unreachable!()` panic, or a silently defaulted weight.
fn dml_scan_row_id_and_weight(full_row: &[Value], n_user: usize) -> Result<(RowId, i64)> {
    let expected = n_user + 2;
    if full_row.len() < expected {
        return Err(Error::SqlExec(format!(
            "DML scan row has {} columns but {expected} were expected \
             ({n_user} user columns plus _row_id and _weight)",
            full_row.len()
        )));
    }
    let row_id = match &full_row[n_user] {
        Value::UInt64(id) => RowId(*id),
        other => {
            return Err(Error::SqlExec(format!(
                "DML scan row _row_id column is {}, expected UINT64",
                other.type_name()
            )));
        }
    };
    let weight = match &full_row[n_user + 1] {
        Value::Int64(w) => *w,
        other => {
            return Err(Error::SqlExec(format!(
                "DML scan row _weight column is {}, expected BIGINT",
                other.type_name()
            )));
        }
    };
    Ok((row_id, weight))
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

#[cfg(test)]
mod tests {
    use super::*;

    /// `ReadOnlyGuard::txn` used to `expect` its transaction, so releasing a guard and then
    /// reading it panicked from safe code (`review` finding `F-014`). It now reports the
    /// released state instead, and `release` is crate-internal.
    #[test]
    fn released_read_only_guard_reports_instead_of_panicking() {
        let dir = std::env::temp_dir().join(format!("fdb_guard_api_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, crate::db::DbConfig::default()).expect("open db"));

        let mut guard = ReadOnlyGuard::new(db.begin_owned_txn());
        assert!(guard.txn().is_some());
        assert!(guard.require_txn().is_ok());

        guard.release().expect("release");
        assert!(guard.txn().is_none());
        assert!(guard.require_txn().is_err());
        // Releasing twice is a no-op rather than an error or a panic.
        guard.release().expect("idempotent release");
        assert!(guard.txn().is_none());

        drop(guard);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The DML scan row layout (`[user columns.., _row_id, _weight]`) used to be read with
    /// unchecked indexing, an `unreachable!()` on a non-`UInt64` row id, and a silent `_ => 1`
    /// default for the weight (`review` finding `F-015`). Every violation is now an error.
    #[test]
    fn dml_scan_row_layout_violations_are_errors() {
        let ok = [Value::Int64(7), Value::UInt64(42), Value::Int64(-1)];
        assert_eq!(
            dml_scan_row_id_and_weight(&ok, 1).expect("well-formed row"),
            (RowId(42), -1)
        );

        // Zero user columns is still a valid layout.
        let zero_user = [Value::UInt64(9), Value::Int64(3)];
        assert_eq!(
            dml_scan_row_id_and_weight(&zero_user, 0).expect("zero-column row"),
            (RowId(9), 3)
        );

        for (label, row, n_user) in [
            ("truncated before _weight", &ok[..2], 1usize),
            ("truncated before _row_id", &ok[..1], 1),
            ("empty row", &ok[..0], 1),
        ] {
            let err = dml_scan_row_id_and_weight(row, n_user)
                .expect_err(&format!("{label} must be rejected"));
            assert!(
                matches!(err, Error::SqlExec(ref m) if m.contains("DML scan row")),
                "{label}: unexpected error {err:?}"
            );
        }

        let bad_row_id = [Value::Int64(7), Value::Int64(42), Value::Int64(1)];
        let err = dml_scan_row_id_and_weight(&bad_row_id, 1).expect_err("non-UINT64 _row_id");
        assert!(
            matches!(err, Error::SqlExec(ref m) if m.contains("_row_id")),
            "unexpected error {err:?}"
        );

        let bad_weight = [Value::Int64(7), Value::UInt64(42), Value::UInt64(1)];
        let err = dml_scan_row_id_and_weight(&bad_weight, 1).expect_err("non-BIGINT _weight");
        assert!(
            matches!(err, Error::SqlExec(ref m) if m.contains("_weight")),
            "unexpected error {err:?}"
        );
    }
}
