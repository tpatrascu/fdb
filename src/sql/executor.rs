//! Synchronous SQL physical plan executor operating directly on `Database` and `OwnedTransaction`,
//! delegating analytical and general queries to the vectorized push-pipeline engine.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};

use super::temp_store::{SessionCatalog, SessionTempStore, TempTxnJournal};
use super::view_write::{ViewGuard, execute_view_write, insert_checked_rows};
use crate::cdc::{CdcCaptureMode, CdcConfig, CdcRecordingScope, CdcRetentionOverride};
use crate::db::{Database, DdlCaller, OwnedTransaction};
use crate::dbsp::usage::ViewUses;
use crate::dbsp::view::MaterializedView;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch, zero_col_record_batch};
use crate::exec::pipeline::plan::{
    PipelinePlan, execute_pipeline_plan_to_rows, open_pipeline_plan_stream,
};
use crate::exec::pipeline::{ExecContext, PipelineBatchIter};
use crate::exec::spill::{MemoryManager, MemoryReservation};
use crate::exec::stop::{self, Cancellation};
use crate::exec::telemetry::{ExecutionProgress, RecursionProgress};
use crate::exec::{AtomicExecutionStats, ExecutionConfig, ExecutionStats};
use crate::ingest::RelationId;
use crate::rights::{Caller, RightsStamp, UserErrors};
use crate::sql::SqlResult;
use crate::sql::binder::{AllowedKinds, RelationCatalog};
use crate::sql::binder::{
    BoundAlterDatabaseCdc, BoundCdcDbOption, BoundConflictAction, BoundConflictTarget, BoundMerge,
    BoundMergeAction, BoundOnConflict, BoundRetentionAction, BoundRetentionFieldUpdate,
    BoundReturning, BoundSetValue, MergeWhen,
};
use crate::sql::expr::{BoundExpr, eval_expr, eval_predicate};
use crate::sql::prepared::{TableRead, has_lost_index};
use crate::sql::settings::{SessionExecSettings, SessionSettings, SettingKey};
use crate::sql::statement_plan::PhysicalPlan;
use crate::sql::types::{ColumnMeta, coerce_value, format_value, row_id_comparison_pivot};
use crate::sql::views::{create_dbsp_materialized_view, view_columns};
use crate::types::{ColumnDef, DataType, IndexId, RowId, TableId, TableSchema, Value, ViewId};

#[derive(Default)]
struct CancelState {
    cancellation: Arc<Cancellation>,
    /// Recursion progress of the stream this token was last handed to.
    progress: Arc<ExecutionProgress>,
}

/// Cloneable cancellation handle for the statements of a session or for one query.
///
/// A token owns one shared flag; cloning hands out another handle to the *same* flag, so a
/// clone can be moved to another thread (the type is `Send + Sync`) and used to stop a statement
/// that a different thread is driving. Cancellation is cooperative: the statement looks at the flag
/// between batches, rows and pages, and drops what it has begun. A token stays cancelled.
///
/// Give it to a session with [`crate::sql::SqlSession::set_cancel_token`]. For a single stream,
/// obtain one from [`SqlBatchStream::cancel_token`], or create it up front and pass it to
/// [`crate::sql::SqlSession::execute_stream_params_with_token`] to also cover the eager
/// upstream-breaker phase that runs before the stream value exists.
#[derive(Clone, Default)]
pub struct CancelToken(Arc<CancelState>);

impl CancelToken {
    /// Create a fresh token that has not been cancelled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation. Idempotent, and callable from any thread.
    pub fn cancel(&self) {
        self.0.cancellation.cancel();
    }

    pub(crate) fn cancellation(&self) -> &Arc<Cancellation> {
        &self.0.cancellation
    }

    /// Whether cancellation was requested through this token or any clone of it.
    pub fn is_cancelled(&self) -> bool {
        self.0.cancellation.is_cancelled()
    }

    /// Borrow the shared flag so it can be handed to [`ExecContext::new`].
    pub fn flag(&self) -> &AtomicBool {
        self.0.cancellation.flag()
    }

    /// Recursion progress of the stream this token was last handed to: rounds completed and
    /// frontier sizes so far. `None` until that stream starts a recursive CTE.
    ///
    /// A stream evaluates its recursive CTEs before the stream value is returned, so a token
    /// passed to [`crate::sql::SqlSession::execute_stream_params_with_token`] is the way to
    /// watch a long recursion from another thread while it runs.
    pub fn progress(&self) -> Option<RecursionProgress> {
        self.0.progress.recursion()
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

/// What stops a stream.
struct StreamCancel {
    /// The one of the stream itself.
    own: CancelToken,
    /// The one of the session, if it has one.
    session: Option<Arc<Cancellation>>,
    /// What the work polls: cancelled with each of them.
    either: Arc<Cancellation>,
    _links: Option<[stop::Link; 2]>,
}

impl StreamCancel {
    /// Uses the token of the session that this thread works for.
    fn new(own: CancelToken) -> Self {
        let Some(session) = stop::statement() else {
            return Self {
                either: Arc::clone(own.cancellation()),
                own,
                session: None,
                _links: None,
            };
        };
        let either = Arc::<Cancellation>::default();
        let links = [&session, own.cancellation()].map(|cancellation| {
            let either = Arc::clone(&either);
            cancellation.link(move || either.cancel())
        });
        Self {
            own,
            session: Some(session),
            either,
            _links: Some(links),
        }
    }

    fn is_cancelled_by_session(&self) -> bool {
        self.session.as_ref().is_some_and(|s| s.is_cancelled())
    }
}

enum StreamInner {
    Pipeline {
        iter: Box<PipelineBatchIter>,
        /// Shared by the eager breakers and every poll of the final stage.
        query_id: u64,
    },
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
    /// The next batch, if [`SqlBatchStream::look_ahead`] has already read it.
    kept: Option<ExecBatch>,
    txn: StreamTxn<'a>,
    db: Arc<Database>,
    /// Effective per-statement execution config (reflects session `worker_threads` / memory cap).
    exec_config: ExecutionConfig,
    /// Effective per-statement memory manager (DB manager or parent-backed child manager).
    memory: Arc<MemoryManager>,
    /// Execution-time session settings snapshot captured at stream open.
    session_settings: SessionExecSettings,
    /// Per-statement PRNG state shared across pulled batches and worker threads.
    stmt_state: Arc<crate::exec::xxh3::StatementExecState>,
    /// Re-checked before every pipeline batch, because the stream can outlive the DDL that
    /// invalidates it. See [`PreparedStamps`].
    stamps: PreparedStamps,
    params: Vec<Value>,
    columns: Vec<ColumnMeta>,
    schema: SchemaRef,
    stats: AtomicExecutionStats,
    cancelled: StreamCancel,
    /// Keeps the views of the statement from expiring until the stream is dropped.
    pub(crate) view_uses: ViewUses,
    /// Set if the stream belongs to a session with a user.
    pub(crate) user: Option<UserErrors>,
}

impl<'a> SqlBatchStream<'a> {
    /// Pull the next non-empty [`ExecBatch`], returning `None` when exhausted or cancelled.
    ///
    /// Cancelling the token of the [session](crate::sql::SqlSession::set_cancel_token) that opened
    /// the stream is an error instead, [`Error::Cancelled`].
    ///
    /// If the session has a user, the buffers of the batch contain nothing that the user cannot
    /// read. Without a user, they can also hold values of rows that are not in the batch.
    pub fn next_batch(&mut self) -> Option<Result<ExecBatch>> {
        if let Some(user) = &self.user {
            user.clear();
        }
        let either = Arc::clone(&self.cancelled.either);
        let batch = stop::cancellable(Some(&either), || self.next_batch_inner())?;
        Some(match &self.user {
            Some(user) => user.convert(&self.db, batch.and_then(|batch| batch.detached())),
            None => batch,
        })
    }

    /// Whether another batch follows.
    ///
    /// Computes that batch if necessary, and keeps it for the next call of [`Self::next_batch`] or
    /// [`Self::next_batch_with_eof`]. Unlike [`Self::is_exhausted`], this is never a guess. As soon as
    /// it is known that no more batches have to be computed, the stream releases its snapshot.
    ///
    /// An error is the one that `next_batch` would return, and it ends the stream. The rights of a
    /// user and cancellation are checked again when the kept batch is handed out.
    pub fn look_ahead(&mut self) -> Result<bool> {
        if self.kept.is_some() {
            return Ok(true);
        }
        if let Some(user) = &self.user {
            user.clear();
        }
        let either = Arc::clone(&self.cancelled.either);
        let next = stop::cancellable(Some(&either), || self.next_batch_inner());
        let result = next.transpose().and_then(|batch| {
            if batch.is_some()
                && self.is_exhausted()
                && let Some(Err(e)) = self.finish(None)
            {
                return Err(e);
            }
            self.kept = batch;
            Ok(self.kept.is_some())
        });
        match &self.user {
            Some(user) => user.convert(&self.db, result),
            None => result,
        }
    }

    /// Returns `true` when this stream is known to have no more batches to produce.
    ///
    /// Conservative: returns `false` while more batches may remain or exhaustion cannot be
    /// proven without another pull. Always `true` once the stream has reached end-of-stream,
    /// and also immediately after pulling the final batch of materialized (`PointGet`,
    /// `SHOW`, `EXPLAIN`, `DESCRIBE`, `VALUES`, `Sort`, `HashAggregate`, `TopK`, `Distinct`)
    /// or single-batch scan queries.
    pub fn is_exhausted(&self) -> bool {
        if self.kept.is_some() {
            return false;
        }
        match &self.inner {
            StreamInner::Done => true,
            StreamInner::Static(iter) => iter.len() == 0,
            StreamInner::Pipeline { iter, .. } => iter.is_exhausted(),
        }
    }

    /// Pull the next non-empty [`ExecBatch`] together with an end-of-stream indicator.
    ///
    /// When the returned `bool` is `true`, no further batches remain and any autocommit MVCC
    /// read snapshot owned by this stream has already been released immediately—callers do
    /// not need a follow-up poll to learn of exhaustion or release the snapshot. When `false`,
    /// more batches may still follow (call again until `None` or `eof == true`).
    ///
    /// Cancellation, rights re-validation, and user-session buffer detachment match
    /// [`Self::next_batch`].
    pub fn next_batch_with_eof(&mut self) -> Option<Result<(ExecBatch, bool)>> {
        if let Some(user) = &self.user {
            user.clear();
        }
        let either = Arc::clone(&self.cancelled.either);
        let batch = stop::cancellable(Some(&either), || self.next_batch_inner())?;
        let result = batch.and_then(|batch| {
            let batch = if self.user.is_some() {
                batch.detached()?
            } else {
                batch
            };
            let eof = self.is_exhausted();
            if eof && let Some(Err(e)) = self.finish(None) {
                return Err(e);
            }
            Ok((batch, eof))
        });
        if result.is_err() && !matches!(self.inner, StreamInner::Done) {
            let _ = self.finish(None);
        }
        Some(match &self.user {
            Some(user) => user.convert(&self.db, result),
            None => result,
        })
    }

    fn next_batch_inner(&mut self) -> Option<Result<ExecBatch>> {
        // A stream with a kept batch can be `Done`, but its caller does not know yet.
        let kept = self.kept.take();
        let ended = matches!(self.inner, StreamInner::Done) && kept.is_none();
        if self.cancelled.is_cancelled_by_session() && !ended {
            return self.finish(Some(Error::Cancelled));
        }
        if self.cancelled.own.is_cancelled() {
            return self.finish(None);
        }
        // Also for batches that already exist: no row reaches a user after its right is gone.
        if !ended && let Err(e) = self.stamps.validate_rights(&self.db) {
            return self.finish(Some(e));
        }
        // Like the batches of `StreamInner::Static` below, it needs nothing from the catalog.
        if let Some(batch) = kept {
            return Some(Ok(batch));
        }
        // Re-check the catalog stamps before producing another pipeline batch: this stream can
        // outlive an `ALTER TABLE ADD COLUMN` or a view drop, neither of which is
        // blocked by its read snapshot. Terminating through `finish` keeps the MVCC snapshot
        // release on this path identical to every other failure exit.
        //
        // Static results are materialized at open, but even a point result
        // must not outlive a bound native function's permanent identity.
        if (matches!(self.inner, StreamInner::Pipeline { .. })
            || (!self.stamps.functions.is_empty() && matches!(self.inner, StreamInner::Static(_))))
            && let Err(e) = self.stamps.validate(&self.db)
        {
            return self.finish(Some(e));
        }
        let _calls = self.stamps.single_native_call.then(|| {
            crate::udf::with_call_context(
                crate::udf::CallOptions {
                    last_use: true,
                    deadline: None,
                    retry_on_worker_fault: false,
                },
                None,
            )
        });
        match &mut self.inner {
            StreamInner::Done => None,
            StreamInner::Static(iter) => match iter.next() {
                Some(b) => {
                    if self.cancelled.is_cancelled_by_session() {
                        return self.finish(Some(Error::Cancelled));
                    }
                    if self.cancelled.own.is_cancelled() {
                        return self.finish(None);
                    }
                    Some(Ok(b))
                }
                None => {
                    if self.cancelled.is_cancelled_by_session() {
                        return self.finish(Some(Error::Cancelled));
                    }
                    self.finish(None)
                }
            },
            StreamInner::Pipeline { iter, query_id } => {
                let _stmt_guard = crate::exec::xxh3::StatementExecGuard::enter(&self.stmt_state);
                let txn = match self.txn.require_txn() {
                    Ok(txn) => txn,
                    Err(e) => return self.finish(Some(e)),
                };
                let ctx = ExecContext::new_with_session(
                    &self.db,
                    txn,
                    &self.params,
                    &self.exec_config,
                    &self.stats,
                    self.cancelled.either.flag(),
                    *query_id,
                    Arc::clone(&self.memory),
                    self.session_settings,
                );
                let account = Some(Arc::clone(&self.memory));
                match crate::stack::charging(account, || iter.next_batch(&ctx)) {
                    Ok(Some(batch)) => {
                        if self.cancelled.is_cancelled_by_session() {
                            return self.finish(Some(Error::Cancelled));
                        }
                        if self.cancelled.own.is_cancelled() {
                            return self.finish(None);
                        }
                        match align_batch_schema(batch, &self.schema) {
                            Ok(aligned) => Some(Ok(aligned)),
                            Err(e) => self.finish(Some(e)),
                        }
                    }
                    Ok(None) => {
                        if self.cancelled.is_cancelled_by_session() {
                            return self.finish(Some(Error::Cancelled));
                        }
                        self.finish(None)
                    }
                    // Only its own token ends a stream without an error.
                    Err(Error::Cancelled)
                        if self.cancelled.own.is_cancelled()
                            && !self.cancelled.is_cancelled_by_session() =>
                    {
                        self.finish(None)
                    }
                    // The index was dropped after the check above.
                    Err(e @ Error::IndexIdNotFound(_)) => {
                        let reason = self.stamps.validate(&self.db).err();
                        self.finish(Some(reason.unwrap_or(e)))
                    }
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

    /// Progress of the recursive CTE this stream evaluated most recently, or `None` when it
    /// has none. See [`CancelToken::progress`] to watch it from another thread.
    pub fn progress(&self) -> Option<RecursionProgress> {
        self.stats.progress().recursion()
    }

    /// Detached cancellation handle for this stream.
    ///
    /// The returned [`CancelToken`] is a clone of the stream's own token: it is `Send + Sync`,
    /// may be moved to another thread, and cancelling it stops this stream at the next batch
    /// boundary even while the owning thread is blocked inside [`Self::next_batch`].
    pub fn cancel_token(&self) -> CancelToken {
        self.cancelled.own.clone()
    }

    /// Cancel this stream, so the next [`Self::next_batch`] call releases the MVCC snapshot and
    /// returns `None`. Equivalent to `self.cancel_token().cancel()`.
    pub fn cancel(&self) {
        self.cancelled.own.cancel();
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
    Ok(ExecBatch::from_parts(
        aligned,
        batch.weights,
        batch.ownership,
    ))
}

/// What an execution of a plan needs from its statement, and tells it.
#[derive(Clone, Copy)]
pub(crate) struct Execution<'a> {
    /// The tables that the plan was made for.
    pub reads: &'a [TableRead],
    /// Set before a transaction is committed.
    pub committing: &'a Cell<bool>,
    /// Set if the plan is out of date, and nothing has been executed. Then it runs again from the start.
    pub outdated: &'a Cell<bool>,
}

impl Execution<'_> {
    /// Execute a plan that nobody keeps.
    fn once<T>(run: impl FnOnce(Execution<'_>) -> T) -> T {
        run(Execution {
            reads: &[],
            committing: &Cell::new(false),
            outdated: &Cell::new(false),
        })
    }
}

/// Begin a transaction for one statement, or for `BEGIN`.
///
/// An index can be dropped between the choice of the plan and the snapshot. If it was unique, the
/// snapshot may contain duplicates that the plan does not expect. So this looks at the indexes once
/// more. An index that is dropped after that does no harm, because a drop and a snapshot exclude each
/// other.
fn begin_session_txn(
    db: &Arc<Database>,
    temp: Option<&Arc<SessionTempStore>>,
    execution: Execution<'_>,
) -> Result<OwnedTransaction> {
    #[cfg(test)]
    db.before_snapshot();
    let mut txn = db.begin_owned_txn();
    if has_lost_index(db, temp.map(Arc::as_ref), execution.reads) {
        execution.outdated.set(true);
        txn.finish_readonly()?;
        return Err(Error::StatementInvalidated("an index was dropped".into()));
    }
    txn.attach_temp(temp);
    Ok(txn)
}

fn temp_statement(
    db: &Arc<Database>,
    store: &Arc<SessionTempStore>,
    active: &mut Option<OwnedTransaction>,
    tag: &str,
    execution: Execution<'_>,
    run: impl FnOnce(&mut OwnedTransaction) -> Result<()>,
) -> Result<SqlResult> {
    if let Some(txn) = active {
        txn.write_statement(run)?;
    } else {
        let mut txn = begin_session_txn(db, Some(store), execution)?;
        run(&mut txn)?;
        txn.commit()?;
    }
    Ok(SqlResult::CommandOk { tag: tag.into() })
}

pub fn execute_plan(
    db: &Arc<Database>,
    active_txn: &mut Option<OwnedTransaction>,
    settings: &mut SessionSettings,
    plan: &PhysicalPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
) -> Result<SqlResult> {
    Execution::once(|execution| {
        execute_session_plan(
            db, None, None, active_txn, settings, plan, params, last_stats, execution,
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_session_plan(
    db: &Arc<Database>,
    temp: Option<&Arc<SessionTempStore>>,
    caller: Option<Caller<'_>>,
    active_txn: &mut Option<OwnedTransaction>,
    settings: &mut SessionSettings,
    plan: &PhysicalPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
    execution: Execution<'_>,
) -> Result<SqlResult> {
    let stmt_state = Arc::new(crate::exec::xxh3::StatementExecState::new(
        settings.random_seed(),
    ));
    let res = {
        let _stmt_guard = crate::exec::xxh3::StatementExecGuard::enter(&stmt_state);
        execute_plan_inner(
            db, temp, caller, active_txn, settings, plan, params, last_stats, execution,
        )
    };
    // A user cannot change settings, so its `setseed` ends with the statement.
    if res.is_ok()
        && caller.is_none()
        && let Some(seed) = stmt_state.take_pending_seed()
    {
        settings.set(SettingKey::RandomSeed, &Value::Float64(seed), false)?;
    }
    res
}

#[allow(clippy::too_many_arguments)]
fn execute_plan_inner(
    db: &Arc<Database>,
    temp: Option<&Arc<SessionTempStore>>,
    caller: Option<Caller<'_>>,
    active_txn: &mut Option<OwnedTransaction>,
    settings: &mut SessionSettings,
    plan: &PhysicalPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
    execution: Execution<'_>,
) -> Result<SqlResult> {
    // Users cannot name the temporary tables of the host. Its transactions still serve them.
    let visible_temp = temp.filter(|_| caller.is_none());
    let catalog = SessionCatalog {
        db,
        temp: visible_temp.map(Arc::as_ref),
        multiway_join: settings.multiway_join(),
        view_boundaries: false,
        caller,
        allowed: AllowedKinds::ALL,
        read_ts: active_txn.as_ref().map(|txn| txn.read_ts()),
        answers: None,
    };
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
            *active_txn = Some(begin_session_txn(db, temp, execution)?);
            settings.enter_txn();
            Ok(SqlResult::CommandOk {
                tag: "BEGIN".into(),
            })
        }
        PhysicalPlan::CommitTxn => {
            let Some(txn) = active_txn.take() else {
                return Err(Error::SqlExec("no active transaction to COMMIT".into()));
            };
            settings.leave_txn();
            let commit_stats = AtomicExecutionStats::default();
            execution.committing.set(true);
            let ts = txn.commit_with_stats(&commit_stats)?;
            *last_stats = commit_stats.snapshot();
            // The timestamp counts the commits of everybody.
            let tag = match caller {
                Some(_) => "COMMIT".into(),
                None => format!("COMMIT (ts={ts})"),
            };
            Ok(SqlResult::CommandOk { tag })
        }
        PhysicalPlan::RollbackTxn => {
            let Some(txn) = active_txn.take() else {
                return Err(Error::SqlExec("no active transaction to ROLLBACK".into()));
            };
            settings.leave_txn();
            txn.abort()?;
            Ok(SqlResult::CommandOk {
                tag: "ROLLBACK".into(),
            })
        }

        // --- Session settings (allowed inside explicit transactions) ---
        PhysicalPlan::SetSetting { key, local, value } => {
            match value {
                BoundSetValue::Default => settings.set_default(*key, *local),
                BoundSetValue::Expr(expr) => {
                    let val = eval_expr(expr, &[], params)?;
                    settings.set(*key, &val, *local)?;
                }
            }
            Ok(SqlResult::CommandOk { tag: "SET".into() })
        }
        PhysicalPlan::ResetSetting { key } => {
            match key {
                Some(k) => settings.reset(*k),
                None => settings.reset_all(),
            }
            Ok(SqlResult::CommandOk {
                tag: "RESET".into(),
            })
        }
        PhysicalPlan::ShowSetting { key } => Ok(show_settings_result(settings, *key)),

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
        PhysicalPlan::ExplainAnalyze(inner) => {
            let PhysicalPlan::Query { plan: pipe, .. } = inner.as_ref() else {
                return Err(Error::SqlExec(
                    "internal error: EXPLAIN ANALYZE of a non-query plan".into(),
                ));
            };
            let text = match active_txn.as_ref() {
                Some(txn) => explain_analyze(db, txn, settings, pipe, params, last_stats)?,
                None => {
                    let guard = ReadOnlyGuard::new(begin_session_txn(db, temp, execution)?);
                    let text = explain_analyze(
                        db,
                        guard.require_txn()?,
                        settings,
                        pipe,
                        params,
                        last_stats,
                    )?;
                    guard.finish()?;
                    text
                }
            };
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
            let shown = |name: &String| caller.is_none_or(|caller| caller.can_read(db, name));
            let mut rows = Vec::new();
            if let Some(store) = visible_temp {
                for name in store.names() {
                    rows.push(vec![
                        Value::VarChar(name),
                        Value::VarChar("TEMPORARY TABLE".into()),
                    ]);
                }
            }
            for t in db.list_tables().into_iter().filter(shown) {
                rows.push(vec![Value::VarChar(t), Value::VarChar("TABLE".into())]);
            }
            for name in db.ordinary_view_names().into_iter().filter(shown) {
                rows.push(vec![Value::VarChar(name), Value::VarChar("VIEW".into())]);
            }
            let views = db.list_views_and_storage().into_iter();
            for (name, in_memory) in views.filter(|(name, _)| shown(name)) {
                let kind = if in_memory {
                    "IN MEMORY MATERIALIZED VIEW"
                } else {
                    "MATERIALIZED VIEW"
                };
                rows.push(vec![Value::VarChar(name), Value::VarChar(kind.into())]);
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
            let access = catalog.read_access(name)?;
            let shown = |i: usize| access.as_ref().is_none_or(|access| access.shows_column(i));
            // The name could mean something else by now, so a user sees what was checked.
            let table = match access.as_ref().map(|access| access.relation) {
                Some(RelationId::Table(id)) => Some(id),
                Some(RelationId::View(_)) => None,
                None => catalog.table_id(name).ok(),
            };
            if let Some(tid) = table {
                let schema = catalog.table_schema(tid)?;
                let mut rows = Vec::with_capacity(schema.columns.len());
                for (_, c) in schema.columns.iter().enumerate().filter(|(i, _)| shown(*i)) {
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
            let cols = match &access {
                Some(access) => db.relation_columns(access.relation),
                None => (db.ordinary_view(name).map(|v| v.columns))
                    .or_else(|| db.get_view(name).map(|view| view_columns(&view))),
            };
            if let Some(cols) = cols {
                let rows = (cols.into_iter().enumerate())
                    .filter(|(i, _)| shown(*i))
                    .map(|(_, c)| {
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

        // Session DDL shares the local transaction and may run inside BEGIN.
        PhysicalPlan::CreateTable {
            temporary: Some(action),
            name,
            columns,
            if_not_exists,
            ..
        }
        | PhysicalPlan::CreateTableAs {
            temporary: Some(action),
            name,
            columns,
            if_not_exists,
            ..
        } => {
            let store = temp
                .ok_or_else(|| Error::SqlExec("temporary tables require a SQL session".into()))?;
            if store.id(name).is_some() {
                if *if_not_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "CREATE TABLE".into(),
                    });
                }
                return Err(Error::TableAlreadyExists(name.clone()));
            }
            temp_statement(db, store, active_txn, "CREATE TABLE", execution, |txn| {
                let indexes = match plan {
                    PhysicalPlan::CreateTable { indexes, .. } => indexes.as_slice(),
                    _ => &[],
                };
                let id = txn
                    .temp_ddl()
                    .0
                    .create(store, name, columns, indexes, *action)?;
                if let PhysicalPlan::CreateTableAs {
                    plan,
                    with_data: true,
                    ..
                } = plan
                {
                    // The source is already bound to distinct IDs. Pull one batch at a time
                    // so materializing a temporary relation need not keep its rows in RAM.
                    let stats = AtomicExecutionStats::default();
                    let cancelled = stop::flag();
                    let config = settings.effective_exec_config(&db.config().exec);
                    let memory =
                        settings.effective_memory_manager(db.memory_manager(), &db.config().exec);
                    let query_id = db.spill_manager().alloc_query_id();
                    let mut stream = None;
                    loop {
                        let ctx = ExecContext::new_with_session(
                            db,
                            txn,
                            params,
                            &config,
                            &stats,
                            &cancelled,
                            query_id,
                            memory.clone(),
                            settings.exec_settings(),
                        );
                        if stream.is_none() {
                            stream = Some(open_pipeline_plan_stream(plan, &ctx)?);
                        }
                        let Some(batch) = stream.as_mut().unwrap().next_batch(&ctx)? else {
                            break;
                        };
                        let mut rows = Vec::new();
                        batch.append_rows(&mut rows)?;
                        drop(batch);
                        for row in rows {
                            let values = row
                                .into_iter()
                                .zip(columns)
                                .map(|(v, c)| coerce_value(v, c.data_type))
                                .collect::<Result<Vec<_>>>()?;
                            txn.insert(id, values)?;
                        }
                    }
                    *last_stats = stats.snapshot();
                }
                Ok(())
            })
        }
        PhysicalPlan::RenameTable { table_id, new_name } => {
            if table_id.is_temp() {
                let store = temp.ok_or(Error::TableIdNotFound(*table_id))?;
                return temp_statement(db, store, active_txn, "ALTER TABLE", execution, |txn| {
                    txn.temp_ddl().0.rename(store, *table_id, new_name)
                });
            }
            ensure_no_open_txn(active_txn, "ALTER TABLE")?;
            let renamed = db.rename_table(*table_id, new_name.clone());
            renamed.map_err(|err| match caller {
                Some(caller) => {
                    let err = taken_name_error(db, new_name, err);
                    used_table_error(db, caller, *table_id, "renamed", err)
                }
                None => err,
            })?;
            Ok(SqlResult::CommandOk {
                tag: "ALTER TABLE".into(),
            })
        }
        // Permanent DDL runs outside an explicit transaction.
        PhysicalPlan::CreateTable {
            temporary: None,
            name,
            columns,
            indexes,
            if_not_exists,
        } => {
            ensure_no_open_txn(active_txn, "CREATE TABLE")?;
            // A user does not learn what kind of relation has the name.
            if db.table_exists(name) || caller.is_some() && db.check_name_free(name).is_err() {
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
            create_permanent_table(db, caller, name, columns, specs)?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE TABLE".into(),
            })
        }
        PhysicalPlan::CreateTableAs {
            temporary: None,
            name,
            columns,
            plan,
            if_not_exists,
            with_data,
        } => {
            ensure_no_open_txn(active_txn, "CREATE TABLE")?;
            // A user does not learn what kind of relation has the name.
            if db.table_exists(name) || caller.is_some() && db.check_name_free(name).is_err() {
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
            if !*with_data {
                create_permanent_table(db, caller, name, columns, Vec::new())?;
                return Ok(SqlResult::CommandOk {
                    tag: "CREATE TABLE".into(),
                });
            }

            // Materialize the query first under a read-only snapshot so query errors leave no
            // partial table and no read transaction overlaps with table creation DDL.
            let (raw_rows, stats) = {
                let guard = ReadOnlyGuard::new(begin_session_txn(db, temp, execution)?);
                let res =
                    run_pipeline_to_rows(db, guard.require_txn()?, settings, plan, params, None);
                let pair = res?;
                guard.finish()?;
                pair
            };
            *last_stats = stats;

            // Validate & coerce all rows before creating the table.
            let mut coerced_rows = Vec::with_capacity(raw_rows.len());
            for row in raw_rows {
                stop::check()?;
                if row.len() != columns.len() {
                    return Err(Error::SqlExec(format!(
                        "CREATE TABLE ... AS query returned {} columns, expected {}",
                        row.len(),
                        columns.len()
                    )));
                }
                let mut out = Vec::with_capacity(columns.len());
                for (val, col) in row.into_iter().zip(columns.iter()) {
                    let coerced = coerce_value(val, col.data_type)?;
                    coerced.validate_for_column(col)?;
                    out.push(coerced);
                }
                coerced_rows.push(out);
            }

            let tid = create_permanent_table(db, caller, name, columns, Vec::new())?;
            if !coerced_rows.is_empty() {
                // The rows are there already, so an index that is gone by now does not matter. It must
                // not start the statement again either, because that would find the table.
                let execution = Execution {
                    reads: &[],
                    ..execution
                };
                let mut txn = begin_session_txn(db, temp, execution)?;
                let own = txn.txn_id();
                // The table exists by now, and it can only be dropped again while no other
                // transaction is active. As long as one is, the statement is not cancelled.
                let check = || match stop::check() {
                    Err(err) if !db.has_txns_besides(own) => Err(err),
                    _ => Ok(()),
                };
                let insert_res: Result<()> = (|| {
                    for row in coerced_rows {
                        check()?;
                        let _shield = stop::shield();
                        txn.insert(tid, row)?;
                    }
                    check()
                })();
                match insert_res {
                    Ok(()) => {
                        let commit_stats = AtomicExecutionStats::default();
                        let committed = {
                            let _shield = stop::shield();
                            txn.commit_with_stats(&commit_stats)
                        };
                        if let Err(err) = committed {
                            drop_unfinished_table(db, name, tid);
                            return Err(err);
                        }
                        last_stats.spine_compactions = last_stats
                            .spine_compactions
                            .saturating_add(commit_stats.snapshot().spine_compactions);
                    }
                    Err(err) => {
                        let _ = txn.abort();
                        drop_unfinished_table(db, name, tid);
                        return Err(err);
                    }
                }
            }
            Ok(SqlResult::CommandOk {
                tag: "CREATE TABLE".into(),
            })
        }
        PhysicalPlan::Truncate { tables } => {
            if let Some(store) = temp {
                let (local, permanent): (Vec<_>, Vec<_>) =
                    tables.iter().cloned().partition(|n| store.id(n).is_some());
                if !local.is_empty() {
                    let stage = |journal: &mut TempTxnJournal| -> Result<()> {
                        for name in local {
                            journal.truncate(store, store.id(&name).unwrap())?;
                        }
                        Ok(())
                    };
                    if permanent.is_empty() {
                        return temp_statement(
                            db,
                            store,
                            active_txn,
                            "TRUNCATE TABLE",
                            execution,
                            |txn| stage(txn.temp_ddl().0),
                        );
                    }
                    // Permanent truncate requires quiescence. Stage reversible local changes
                    // without opening a permanent snapshot that would block our own DDL.
                    ensure_no_open_txn(active_txn, "TRUNCATE")?;
                    let mut journal = TempTxnJournal::default();
                    let result = stage(&mut journal).and_then(|_| db.truncate_tables(&permanent));
                    // Once the permanent truncate is durable, a failure to free the old temp
                    // trees must not be reported as a failed TRUNCATE. Such trees are retried
                    // when a later transaction ends.
                    let _ = journal.finish_and_free(store, result.is_ok(), || Ok(()));
                    result?;
                    return Ok(SqlResult::CommandOk {
                        tag: "TRUNCATE TABLE".into(),
                    });
                }
            }
            ensure_no_open_txn(active_txn, "TRUNCATE")?;
            if let Some(caller) = caller {
                let own = |name: &String| {
                    let id = caller.own_table(db, name, "TRUNCATE")?;
                    Ok((name.clone(), id))
                };
                let own = tables.iter().map(own).collect::<Result<_>>()?;
                // This can commit the deletion of all rows, which somebody's view can refuse.
                execution.committing.set(true);
                db.truncate_found(own)?;
            } else {
                db.truncate_tables(tables)?;
            }
            Ok(SqlResult::CommandOk {
                tag: "TRUNCATE TABLE".into(),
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
            if table_id.is_temp() {
                let store = temp.ok_or(Error::TableIdNotFound(*table_id))?;
                if store.named_index(name).is_some() {
                    if *if_not_exists {
                        return Ok(SqlResult::CommandOk {
                            tag: "CREATE INDEX".into(),
                        });
                    }
                    return Err(Error::IndexAlreadyExists(name.clone()));
                }
                return temp_statement(db, store, active_txn, "CREATE INDEX", execution, |txn| {
                    let (ddl, snap) = txn.temp_ddl();
                    ddl.create_index(store, snap, *table_id, name, column_indices, *unique)
                });
            }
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
            if let Some(store) = temp
                && let Some(idx) = store.named_index(name)
            {
                return temp_statement(db, store, active_txn, "DROP INDEX", execution, |txn| {
                    txn.temp_ddl().0.drop_index(store, idx)
                });
            }
            ensure_no_open_txn(active_txn, "DROP INDEX")?;
            let expected = match caller.map(|caller| caller.own_index(db, name, "DROP INDEX")) {
                Some(Err(Error::IndexNotFound(_))) if *if_exists => {
                    return Ok(SqlResult::CommandOk {
                        tag: "DROP INDEX".into(),
                    });
                }
                own => own.transpose()?,
            };
            if !db.index_exists(name) {
                if *if_exists {
                    return Ok(SqlResult::CommandOk {
                        tag: "DROP INDEX".into(),
                    });
                }
                return Err(Error::IndexNotFound(name.clone()));
            }
            db.drop_index_if(name, expected)?;
            Ok(SqlResult::CommandOk {
                tag: "DROP INDEX".into(),
            })
        }
        PhysicalPlan::ShowIndexes { table_name } => {
            let defs = match table_name {
                Some(tname) => {
                    catalog.read_access(tname)?;
                    let tid = catalog.table_id(tname)?;
                    catalog.list_indexes(tid)?
                }
                None => catalog.all_indexes(),
            };
            let mut rows = Vec::with_capacity(defs.len());
            for def in defs {
                let schema = catalog.table_schema(def.table_id)?;
                if let Some(caller) = caller
                    && !caller.can_read_index(db, &schema.name, &def)
                {
                    continue;
                }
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
        PhysicalPlan::AlterDatabaseSetCdc { action } => {
            ensure_no_open_txn(active_txn, "ALTER DATABASE")?;
            match action {
                BoundAlterDatabaseCdc::Reset => {
                    db.set_cdc_config(CdcConfig::default())?;
                }
                BoundAlterDatabaseCdc::SetCaptureAuto => {
                    db.update_cdc_config(|cfg| cfg.capture = CdcCaptureMode::Auto)?;
                }
                BoundAlterDatabaseCdc::SetCaptureAllTables => {
                    db.update_cdc_config(|cfg| cfg.capture = CdcCaptureMode::AllTables)?;
                }
                BoundAlterDatabaseCdc::SetCaptureTables { table_ids, .. } => {
                    let ids = table_ids.clone();
                    db.update_cdc_config(|cfg| cfg.capture = CdcCaptureMode::Tables(ids))?;
                }
                BoundAlterDatabaseCdc::SetOptions(opts) => {
                    db.update_cdc_config(|cfg| {
                        for opt in opts {
                            match *opt {
                                BoundCdcDbOption::SegmentSizeBytes(v) => cfg.segment_size_bytes = v,
                                BoundCdcDbOption::MinRetentionSecs(v) => cfg.min_retention_secs = v,
                                BoundCdcDbOption::MaxRetentionSecs(v) => cfg.max_retention_secs = v,
                                BoundCdcDbOption::MaxRetentionBytes(v) => {
                                    cfg.max_retention_bytes = v
                                }
                                BoundCdcDbOption::ViewMinRetentionSecs(v) => {
                                    cfg.view_min_retention_secs = v
                                }
                                BoundCdcDbOption::ViewMaxRetentionSecs(v) => {
                                    cfg.view_max_retention_secs = v
                                }
                                BoundCdcDbOption::ViewMaxRetentionBytes(v) => {
                                    cfg.view_max_retention_bytes = v
                                }
                                BoundCdcDbOption::WalChunkRows(v) => cfg.wal_chunk_rows = v,
                                BoundCdcDbOption::WalChunkBytes(v) => cfg.wal_chunk_bytes = v,
                                BoundCdcDbOption::MaxTxnFrameBytes(v) => {
                                    cfg.max_txn_frame_bytes = v
                                }
                                BoundCdcDbOption::MaxTxnDeltaRows(v) => cfg.max_txn_delta_rows = v,
                                BoundCdcDbOption::MaxTxnDeltaBytes(v) => {
                                    cfg.max_txn_delta_bytes = v
                                }
                                BoundCdcDbOption::SyncOnAppend(v) => cfg.sync_on_append = v,
                            }
                        }
                    })?;
                }
            }
            Ok(SqlResult::CommandOk {
                tag: "ALTER DATABASE".into(),
            })
        }
        PhysicalPlan::AlterTableSetCdc {
            table_name,
            table_id,
            enable,
        } => {
            ensure_no_open_txn(active_txn, "ALTER TABLE")?;
            let tid = *table_id;
            if *enable {
                db.update_table_cdc_config(tid, |cfg| {
                    match &mut cfg.capture {
                        CdcCaptureMode::Auto => {
                            cfg.capture = CdcCaptureMode::Tables(vec![tid]);
                        }
                        CdcCaptureMode::AllTables => {}
                        CdcCaptureMode::Tables(ids) => {
                            if !ids.contains(&tid) {
                                ids.push(tid);
                                ids.sort_unstable();
                            }
                        }
                    }
                    Ok(())
                })?;
            } else {
                db.update_table_cdc_config(tid, |cfg| match &mut cfg.capture {
                    CdcCaptureMode::AllTables => Err(Error::SqlPlan(format!(
                        "cannot DISABLE CDC on table '{table_name}' while database CDC capture \
                         mode is ALL TABLES; change capture mode with ALTER DATABASE SET CDC \
                         CAPTURE first"
                    ))),
                    CdcCaptureMode::Auto => Ok(()),
                    CdcCaptureMode::Tables(ids) => {
                        ids.retain(|&id| id != tid);
                        if ids.is_empty() {
                            cfg.capture = CdcCaptureMode::Auto;
                        }
                        Ok(())
                    }
                })?;
            }
            Ok(SqlResult::CommandOk {
                tag: "ALTER TABLE".into(),
            })
        }
        PhysicalPlan::AlterTableSetCdcRetention {
            table_id, action, ..
        } => {
            ensure_no_open_txn(active_txn, "ALTER TABLE")?;
            let tid = *table_id;
            match action {
                BoundRetentionAction::Reset => {
                    db.set_table_cdc_retention(tid, None)?;
                }
                BoundRetentionAction::Set(updates) => {
                    db.update_table_cdc_config(tid, |cfg| {
                        let mut ov = cfg.table_retention.get(&tid).copied().unwrap_or_default();
                        apply_retention_updates(&mut ov, updates);
                        if ov.is_empty() {
                            cfg.table_retention.remove(&tid);
                        } else {
                            cfg.table_retention.insert(tid, ov);
                        }
                        Ok(())
                    })?;
                }
            }
            Ok(SqlResult::CommandOk {
                tag: "ALTER TABLE".into(),
            })
        }
        PhysicalPlan::AlterViewSetTtl {
            view_name,
            ttl_secs,
        } => {
            ensure_no_open_txn(active_txn, "ALTER MATERIALIZED VIEW")?;
            db.set_view_ttl(
                view_name,
                ttl_secs.map(|s| std::time::Duration::from_secs(s.into())),
            )?;
            Ok(SqlResult::CommandOk {
                tag: "ALTER MATERIALIZED VIEW".into(),
            })
        }
        PhysicalPlan::AlterViewSetCdcRetention {
            view_id,
            view_name,
            action,
        } => {
            ensure_no_open_txn(active_txn, "ALTER MATERIALIZED VIEW")?;
            let vid = *view_id;
            let (_, one) = db.use_view(view_name)?;
            let altered = match action {
                BoundRetentionAction::Reset => db.set_view_cdc_retention(vid, None).map(drop),
                BoundRetentionAction::Set(updates) => db
                    .update_view_cdc_config(vid, |cfg| {
                        let mut ov = cfg.view_retention.get(&vid).copied().unwrap_or_default();
                        apply_retention_updates(&mut ov, updates);
                        if ov.is_empty() {
                            cfg.view_retention.remove(&vid);
                        } else {
                            cfg.view_retention.insert(vid, ov);
                        }
                        Ok(())
                    })
                    .map(drop),
            };
            one.finish(altered)?;
            Ok(SqlResult::CommandOk {
                tag: "ALTER MATERIALIZED VIEW".into(),
            })
        }
        PhysicalPlan::ShowCdcConfig => {
            let cfg = db.cdc_config();
            let scope = db.cdc_recording_scope();
            let fmt_table_list = |ids: &[TableId]| -> String {
                let names: Vec<String> = ids
                    .iter()
                    .map(|&tid| {
                        db.table_schema(tid)
                            .map(|s| s.name)
                            .unwrap_or_else(|_| format!("table#{}", tid.0))
                    })
                    .collect();
                format!("TABLES ({})", names.join(", "))
            };
            let capture_str = match &cfg.capture {
                CdcCaptureMode::Auto => "AUTO".to_string(),
                CdcCaptureMode::AllTables => "ALL TABLES".to_string(),
                CdcCaptureMode::Tables(ids) => fmt_table_list(ids),
            };
            let scope_str = match &scope {
                CdcRecordingScope::None => "NONE".to_string(),
                CdcRecordingScope::AllTables => "ALL TABLES".to_string(),
                CdcRecordingScope::Tables(ids) => fmt_table_list(ids),
            };
            let rows = vec![
                vec![
                    Value::VarChar("capture".into()),
                    Value::VarChar(capture_str),
                ],
                vec![
                    Value::VarChar("effective_scope".into()),
                    Value::VarChar(scope_str),
                ],
                vec![
                    Value::VarChar("segment_size_bytes".into()),
                    Value::VarChar(cfg.segment_size_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("min_retention_secs".into()),
                    Value::VarChar(cfg.min_retention_secs.to_string()),
                ],
                vec![
                    Value::VarChar("max_retention_secs".into()),
                    Value::VarChar(cfg.max_retention_secs.to_string()),
                ],
                vec![
                    Value::VarChar("max_retention_bytes".into()),
                    Value::VarChar(cfg.max_retention_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("view_min_retention_secs".into()),
                    Value::VarChar(cfg.view_min_retention_secs.to_string()),
                ],
                vec![
                    Value::VarChar("view_max_retention_secs".into()),
                    Value::VarChar(cfg.view_max_retention_secs.to_string()),
                ],
                vec![
                    Value::VarChar("view_max_retention_bytes".into()),
                    Value::VarChar(cfg.view_max_retention_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("wal_chunk_rows".into()),
                    Value::VarChar(cfg.wal_chunk_rows.to_string()),
                ],
                vec![
                    Value::VarChar("wal_chunk_bytes".into()),
                    Value::VarChar(cfg.wal_chunk_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("max_txn_frame_bytes".into()),
                    Value::VarChar(cfg.max_txn_frame_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("max_txn_delta_rows".into()),
                    Value::VarChar(cfg.max_txn_delta_rows.to_string()),
                ],
                vec![
                    Value::VarChar("max_txn_delta_bytes".into()),
                    Value::VarChar(cfg.max_txn_delta_bytes.to_string()),
                ],
                vec![
                    Value::VarChar("sync_on_append".into()),
                    Value::VarChar(cfg.sync_on_append.to_string()),
                ],
            ];
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("setting", DataType::VarChar, false),
                    ColumnMeta::new("value", DataType::VarChar, false),
                ],
                rows,
            })
        }
        PhysicalPlan::ShowCdcObjects => {
            let cfg = db.cdc_config();
            let slots = db.list_cdc_slots();
            let tables = db.list_table_ids_and_names();
            let views = db.list_view_ids_and_names();
            let mut rows = Vec::with_capacity(tables.len() + views.len());
            for (tid, name) in tables {
                let st = db.cdc_table_status(tid);
                let ret = cfg.effective_table_retention(tid);
                rows.push(vec![
                    Value::VarChar("TABLE".into()),
                    Value::Int64(tid.0 as i64),
                    Value::VarChar(name),
                    Value::Bool(st.explicit),
                    Value::Int64(st.views as i64),
                    Value::Int64(st.slots as i64),
                    Value::Bool(st.enabled),
                    st.complete_from
                        .map_or(Value::Null, |v| Value::Int64(v as i64)),
                    st.min_available
                        .map_or(Value::Null, |v| Value::Int64(v as i64)),
                    Value::Int64(ret.min_retention_secs as i64),
                    Value::Int64(ret.max_retention_secs as i64),
                    Value::Int64(ret.max_retention_bytes as i64),
                ]);
            }
            for (vid, name) in views {
                let ret = cfg.effective_view_retention(vid);
                let active_slots = slots
                    .iter()
                    .filter(|s| s.view_id() == Some(vid) && s.expired_at.is_none())
                    .count();
                let vstats = db.view_cdc_stats(&name).ok().flatten();
                let enabled = vstats.is_some();
                let min_avail = vstats
                    .as_ref()
                    .map(|s| Value::Int64(s.min_available_commit_ts as i64))
                    .unwrap_or(Value::Null);
                rows.push(vec![
                    Value::VarChar("MATERIALIZED VIEW".into()),
                    Value::Int64(vid.0 as i64),
                    Value::VarChar(name),
                    Value::Bool(false),
                    Value::Int64(0),
                    Value::Int64(active_slots as i64),
                    Value::Bool(enabled),
                    Value::Null,
                    min_avail,
                    Value::Int64(ret.min_retention_secs as i64),
                    Value::Int64(ret.max_retention_secs as i64),
                    Value::Int64(ret.max_retention_bytes as i64),
                ]);
            }
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("object_type", DataType::VarChar, false),
                    ColumnMeta::new("object_id", DataType::Int64, false),
                    ColumnMeta::new("object_name", DataType::VarChar, false),
                    ColumnMeta::new("explicit", DataType::Bool, false),
                    ColumnMeta::new("views", DataType::Int64, false),
                    ColumnMeta::new("slots", DataType::Int64, false),
                    ColumnMeta::new("enabled", DataType::Bool, false),
                    ColumnMeta::new("complete_from", DataType::Int64, true),
                    ColumnMeta::new("min_available", DataType::Int64, true),
                    ColumnMeta::new("min_retention_secs", DataType::Int64, false),
                    ColumnMeta::new("max_retention_secs", DataType::Int64, false),
                    ColumnMeta::new("max_retention_bytes", DataType::Int64, false),
                ],
                rows,
            })
        }
        PhysicalPlan::ShowIngestStreams => {
            let streams = db.list_ingest_streams()?;
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("stream_name", DataType::VarChar, false),
                    ColumnMeta::new("epoch", DataType::Int64, false),
                    ColumnMeta::new("last_seq", DataType::Int64, false),
                    ColumnMeta::new("as_of_commit_ts", DataType::Int64, false),
                ],
                rows: streams
                    .into_iter()
                    .map(|stream| {
                        vec![
                            Value::VarChar(stream.name),
                            Value::Int64(stream.epoch as i64),
                            Value::Int64(stream.position.last_seq as i64),
                            Value::Int64(stream.position.as_of_commit_ts as i64),
                        ]
                    })
                    .collect(),
            })
        }
        PhysicalPlan::ShowSubscriptions => {
            let optional = |value: Option<Value>| value.unwrap_or(Value::Null);
            let rows = db
                .list_subscriptions()?
                .into_iter()
                .map(|status| {
                    let last_applied = status.last_applied.and_then(|at| {
                        let since = at.duration_since(std::time::UNIX_EPOCH).ok()?;
                        i64::try_from(since.as_micros()).ok()
                    });
                    vec![
                        Value::VarChar(status.name),
                        Value::VarChar(format!("{:?}", status.activity)),
                        Value::Int64(status.position as i64),
                        Value::Int64(status.source_commit_ts as i64),
                        Value::Int64(status.applied_commits as i64),
                        Value::Int64(status.applied_rows as i64),
                        optional(last_applied.map(Value::Timestamp)),
                        optional(status.failed_commit_ts.map(|ts| Value::Int64(ts as i64))),
                        optional(status.last_error.map(Value::VarChar)),
                    ]
                })
                .collect();
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("subscription_name", DataType::VarChar, false),
                    ColumnMeta::new("activity", DataType::VarChar, false),
                    ColumnMeta::new("position", DataType::Int64, false),
                    ColumnMeta::new("source_commit_ts", DataType::Int64, false),
                    ColumnMeta::new("applied_commits", DataType::Int64, false),
                    ColumnMeta::new("applied_rows", DataType::Int64, false),
                    ColumnMeta::new("last_applied", DataType::Timestamp, true),
                    ColumnMeta::new("failed_commit_ts", DataType::Int64, true),
                    ColumnMeta::new("last_error", DataType::VarChar, true),
                ],
                rows,
            })
        }
        PhysicalPlan::ChangeRights(statement) => {
            let tag = statement.tag();
            ensure_no_open_txn(active_txn, tag)?;
            // Several steps, of which none takes long.
            let _shield = stop::shield();
            db.apply_rights_statements(std::slice::from_ref(statement))?;
            Ok(SqlResult::CommandOk { tag: tag.into() })
        }
        PhysicalPlan::ShowUsers => Ok(SqlResult::Query {
            columns: vec![ColumnMeta::new("user_name", DataType::VarChar, false)],
            rows: (db.list_users()?.into_iter())
                .map(|name| vec![Value::VarChar(name)])
                .collect(),
        }),
        PhysicalPlan::ShowGrants {
            relation,
            function,
            user,
        } => {
            let optional = |value: Option<String>| value.map_or(Value::Null, Value::VarChar);
            let rows = db
                .list_grants(relation.as_deref(), function.as_deref(), user.as_deref())?
                .into_iter()
                .map(|grant| {
                    vec![
                        Value::VarChar(grant.user),
                        Value::VarChar(grant.action.name().into()),
                        optional(grant.relation),
                        optional(grant.columns.map(|names| names.join(", "))),
                        optional(grant.condition),
                        optional(grant.problem),
                    ]
                })
                .collect();
            Ok(SqlResult::Query {
                columns: [
                    ("user_name", false),
                    ("action", false),
                    ("relation_name", true),
                    ("columns", true),
                    ("condition", true),
                    ("problem", true),
                ]
                .map(|(name, nullable)| ColumnMeta::new(name, DataType::VarChar, nullable))
                .to_vec(),
                rows,
            })
        }
        PhysicalPlan::CreateFunction { spec, file } => {
            if caller.is_some() {
                return Err(Error::AccessDenied {
                    action: "CREATE FUNCTION".into(),
                    relation: None,
                });
            }
            ensure_no_open_txn(active_txn, "CREATE FUNCTION")?;
            db.create_function(spec, &file.0)?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE FUNCTION".into(),
            })
        }
        PhysicalPlan::DropFunction { name, if_exists } => {
            if caller.is_some() {
                return Err(Error::AccessDenied {
                    action: "DROP FUNCTION".into(),
                    relation: None,
                });
            }
            ensure_no_open_txn(active_txn, "DROP FUNCTION")?;
            db.drop_function_if_exists(name, *if_exists)?;
            Ok(SqlResult::CommandOk {
                tag: "DROP FUNCTION".into(),
            })
        }
        PhysicalPlan::ShowFunctions => {
            let rows = db
                .list_functions()
                .into_iter()
                .filter(|info| caller.is_none_or(|c| c.can_execute(info.id)))
                .map(|info| {
                    let params: Vec<&str> = info.parameters.iter().map(|t| t.name()).collect();
                    vec![
                        Value::VarChar(info.name),
                        Value::VarChar(params.join(", ")),
                        Value::VarChar(info.return_type.name().to_owned()),
                        Value::VarChar(info.export),
                        Value::Bool(info.immutable),
                        info.memory.map_or(Value::Null, |m| Value::Int64(m as i64)),
                        info.timeout
                            .map_or(Value::Null, |d| Value::Int64(d.as_millis() as i64)),
                        Value::Int64(info.code_bytes as i64),
                    ]
                })
                .collect();
            Ok(SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("function_name", DataType::VarChar, false),
                    ColumnMeta::new("parameters", DataType::VarChar, false),
                    ColumnMeta::new("return_type", DataType::VarChar, false),
                    ColumnMeta::new("export", DataType::VarChar, false),
                    ColumnMeta::new("immutable", DataType::Bool, false),
                    ColumnMeta::new("memory_bytes", DataType::Int64, true),
                    ColumnMeta::new("timeout_ms", DataType::Int64, true),
                    ColumnMeta::new("code_bytes", DataType::Int64, false),
                ],
                rows,
            })
        }
        PhysicalPlan::DropTable { name, if_exists } => {
            if let Some(store) = temp
                && let Some(id) = store.id(name)
            {
                return temp_statement(db, store, active_txn, "DROP TABLE", execution, |txn| {
                    txn.temp_ddl().0.drop_table(store, id);
                    Ok(())
                });
            }
            ensure_no_open_txn(active_txn, "DROP TABLE")?;
            let found = match caller {
                Some(caller) => caller.own_table(db, name, "DROP TABLE"),
                None => catalog.table_id(name),
            };
            let id = match found {
                Ok(id) => id,
                Err(Error::TableNotFound(_)) if *if_exists => {
                    return Ok(SqlResult::CommandOk {
                        tag: "DROP TABLE".into(),
                    });
                }
                Err(e) => return Err(e),
            };
            match caller {
                Some(caller) => db
                    .drop_table_as(name, DdlCaller::Local, Some(id))
                    .map_err(|err| used_table_error(db, caller, id, "dropped", err))?,
                None => db.drop_table(name)?,
            }
            Ok(SqlResult::CommandOk {
                tag: "DROP TABLE".into(),
            })
        }
        PhysicalPlan::CreateView {
            entry,
            if_not_exists,
        } => {
            ensure_no_open_txn(active_txn, "CREATE VIEW")?;
            db.create_ordinary_view((**entry).clone(), *if_not_exists)?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE VIEW".into(),
            })
        }
        PhysicalPlan::DropView { name, if_exists } => {
            ensure_no_open_txn(active_txn, "DROP VIEW")?;
            // First, because the errors below tell what kind of relation it is.
            let expected = match &caller {
                Some(caller) => caller.droppable(db, name, "DROP VIEW")?,
                None => None,
            };
            if caller.is_some() && expected.is_none() {
                return missing_view("DROP VIEW", *if_exists, || {
                    format!("view '{name}' not found")
                });
            }
            if catalog.table_exists(name) {
                return Err(Error::SqlPlan(format!("'{name}' is not an ordinary view")));
            }
            db.drop_ordinary_view(name, expected, *if_exists)
                .map_err(|err| used_view_error(db, caller, expected, err))?;
            Ok(SqlResult::CommandOk {
                tag: "DROP VIEW".into(),
            })
        }
        PhysicalPlan::CreateTrigger {
            view_id,
            view,
            trigger,
        } => {
            ensure_no_open_txn(active_txn, "CREATE TRIGGER")?;
            db.create_view_trigger(*view_id, view, (**trigger).clone())?;
            Ok(SqlResult::CommandOk {
                tag: "CREATE TRIGGER".into(),
            })
        }
        PhysicalPlan::DropTrigger {
            view,
            name,
            if_exists,
        } => {
            ensure_no_open_txn(active_txn, "DROP TRIGGER")?;
            require_ordinary_view(&catalog, view, *if_exists)?;
            if !db.drop_view_trigger(view, name)? && !*if_exists {
                return Err(Error::SqlPlan(format!(
                    "trigger '{name}' on view '{view}' not found"
                )));
            }
            Ok(SqlResult::CommandOk {
                tag: "DROP TRIGGER".into(),
            })
        }
        PhysicalPlan::ShowTriggers { view } => {
            if let Some(view) = view {
                require_ordinary_view(&catalog, view, false)?;
            }
            let rows = db
                .view_triggers(view.as_deref())
                .into_iter()
                .map(|(view, name, event)| {
                    [view, name, event.name().into(), "INSTEAD OF".into()]
                        .map(Value::VarChar)
                        .to_vec()
                })
                .collect();
            Ok(SqlResult::Query {
                columns: ["view_name", "trigger_name", "event", "timing"]
                    .map(|name| ColumnMeta::new(name, DataType::VarChar, false))
                    .to_vec(),
                rows,
            })
        }
        PhysicalPlan::CreateMaterializedView {
            name,
            sql_definition,
            query,
            options,
            if_not_exists,
        } => {
            ensure_no_open_txn(active_txn, "CREATE MATERIALIZED VIEW")?;
            let view_stats = AtomicExecutionStats::default();
            create_dbsp_materialized_view(
                db,
                caller,
                name,
                sql_definition.clone(),
                query,
                *options,
                *if_not_exists,
                Some(&view_stats),
            )?;
            *last_stats = view_stats.snapshot();
            Ok(SqlResult::CommandOk {
                tag: "CREATE MATERIALIZED VIEW".into(),
            })
        }
        PhysicalPlan::DropMaterializedView { name, if_exists } => {
            ensure_no_open_txn(active_txn, "DROP MATERIALIZED VIEW")?;
            let expected = match &caller {
                Some(caller) => caller.droppable(db, name, "DROP MATERIALIZED VIEW")?,
                None => None,
            };
            if caller.is_some() && expected.is_none() {
                return missing_view("DROP MATERIALIZED VIEW", *if_exists, || {
                    format!("materialized view '{name}' not found")
                });
            }
            if catalog.table_exists(name) || db.ordinary_view_id(name).is_some() {
                return Err(Error::SqlPlan(format!(
                    "'{name}' is not a materialized view"
                )));
            }
            let dropped = db
                .drop_view_if(name, expected)
                .map_err(|err| used_view_error(db, caller, expected, err))?;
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
                    let tid = catalog.table_id(name)?;
                    let stats = if tid.is_temp() {
                        let store = temp.ok_or(Error::TableIdNotFound(tid))?;
                        crate::btree::vacuum_table(
                            &store.bp,
                            &store.txn_mgr,
                            store.table(tid)?.as_ref(),
                        )?
                    } else {
                        db.vacuum(tid)?
                    };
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
                execute_read_plan(db, txn, settings, plan, params, last_stats)
            } else {
                let guard = ReadOnlyGuard::new(begin_session_txn(db, temp, execution)?);
                let res =
                    execute_read_plan(db, guard.require_txn()?, settings, plan, params, last_stats);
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
        | PhysicalPlan::JoinUpdate { .. }
        | PhysicalPlan::PointDelete { .. }
        | PhysicalPlan::ScanDelete { .. }
        | PhysicalPlan::JoinDelete { .. }
        | PhysicalPlan::Merge { .. }
        | PhysicalPlan::ViewWrite(_) => {
            let mut write = |txn: &mut OwnedTransaction| match caller {
                // Whatever the plan does not explicitly allow is refused.
                Some(_) => txn.with_policies(Some(Arc::default()), |txn| {
                    execute_write_plan(db, txn, settings, plan, params, last_stats, None)
                }),
                None => execute_write_plan(db, txn, settings, plan, params, last_stats, None),
            };
            if let Some(txn) = active_txn.as_mut() {
                txn.write_statement(write)
            } else {
                let mut txn = begin_session_txn(db, temp, execution)?;
                let res = write(&mut txn);
                match res {
                    Ok(result) => {
                        let commit_stats = AtomicExecutionStats::default();
                        execution.committing.set(true);
                        txn.commit_with_stats(&commit_stats)?;
                        last_stats.spine_compactions = last_stats
                            .spine_compactions
                            .saturating_add(commit_stats.snapshot().spine_compactions);
                        Ok(result)
                    }
                    Err(err) => {
                        let abort_err = txn.abort().err();
                        // Preserve an existing `RecoveryRequired` (e.g. `SyncFailed`) rather than
                        // masking it with a secondary `PriorSyncFailure` or `Table` failure from
                        // rolling back the aborted rows.
                        match (&err, abort_err) {
                            (Error::RecoveryRequired(_), _) => Err(err),
                            (_, Some(abort_err)) => Err(abort_err),
                            (_, None) => Err(err),
                        }
                    }
                }
            }
        }
    }
}

fn show_settings_result(settings: &SessionSettings, key: Option<SettingKey>) -> SqlResult {
    match key {
        Some(k) => SqlResult::Query {
            columns: vec![
                ColumnMeta::new("name", DataType::VarChar, false),
                ColumnMeta::new("value", DataType::VarChar, true),
            ],
            rows: vec![vec![
                Value::VarChar(k.name().to_string()),
                settings.get(k).to_show_value(),
            ]],
        },
        None => {
            let rows = SettingKey::ALL
                .iter()
                .map(|&k| {
                    vec![
                        Value::VarChar(k.name().to_string()),
                        settings.get(k).to_show_value(),
                        Value::VarChar(k.description().to_string()),
                    ]
                })
                .collect();
            SqlResult::Query {
                columns: vec![
                    ColumnMeta::new("name", DataType::VarChar, false),
                    ColumnMeta::new("value", DataType::VarChar, true),
                    ColumnMeta::new("description", DataType::VarChar, false),
                ],
                rows,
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
    settings: &SessionSettings,
    plan: &PhysicalPlan,
    stamps: PreparedStamps,
    params: &[Value],
    cancel: CancelToken,
) -> Result<SqlBatchStream<'a>> {
    Execution::once(|execution| {
        execute_session_stream(
            db, None, None, active_txn, settings, plan, stamps, params, cancel, execution,
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_session_stream<'a>(
    db: &Arc<Database>,
    temp: Option<&Arc<SessionTempStore>>,
    caller: Option<Caller<'_>>,
    active_txn: &'a Option<OwnedTransaction>,
    settings: &SessionSettings,
    plan: &PhysicalPlan,
    stamps: PreparedStamps,
    params: &[Value],
    cancel: CancelToken,
    execution: Execution<'_>,
) -> Result<SqlBatchStream<'a>> {
    if let Some(txn) = active_txn.as_ref() {
        txn.ensure_active()?;
    }
    let exec_config = settings.effective_exec_config(&db.config().exec);
    let memory = settings.effective_memory_manager(db.memory_manager(), &db.config().exec);
    let session_settings = settings.exec_settings();
    let stmt_state = Arc::new(crate::exec::xxh3::StatementExecState::new(
        session_settings.random_seed,
    ));
    let _stmt_guard = crate::exec::xxh3::StatementExecGuard::enter(&stmt_state);
    let cancel = StreamCancel::new(cancel);
    let either = Arc::clone(&cancel.either);
    let open = || match plan {
        PhysicalPlan::Query {
            plan: pipe_plan,
            output_columns,
        } => {
            let txn = match active_txn.as_ref() {
                Some(t) => StreamTxn::Borrowed(t),
                None => StreamTxn::Owned(Box::new(ReadOnlyGuard::new(begin_session_txn(
                    db, temp, execution,
                )?))),
            };
            let stats =
                AtomicExecutionStats::default().with_progress(Arc::clone(&cancel.own.0.progress));
            let inner = {
                let query_id = db.spill_manager().alloc_query_id();
                let ctx = ExecContext::new_with_session(
                    db,
                    txn.require_txn()?,
                    params,
                    &exec_config,
                    &stats,
                    cancel.either.flag(),
                    query_id,
                    Arc::clone(&memory),
                    session_settings,
                );
                StreamInner::Pipeline {
                    iter: Box::new(open_pipeline_plan_stream(pipe_plan, &ctx)?),
                    query_id,
                }
            };
            Ok(SqlBatchStream {
                db: Arc::clone(db),
                exec_config,
                memory,
                session_settings,
                stmt_state,
                txn,
                stamps,
                params: params.to_vec(),
                columns: output_columns.clone(),
                schema: Arc::clone(&pipe_plan.output_schema),
                stats,
                cancelled: cancel,
                view_uses: ViewUses::default(),
                user: None,
                kept: None,
                inner,
            })
        }
        PhysicalPlan::PointGet { .. } => {
            let mut txn = match active_txn.as_ref() {
                Some(t) => StreamTxn::Borrowed(t),
                None => StreamTxn::Owned(Box::new(ReadOnlyGuard::new(begin_session_txn(
                    db, temp, execution,
                )?))),
            };
            let mut stats_val = ExecutionStats::default();
            let SqlResult::Query { columns, rows } = execute_read_plan(
                db,
                txn.require_txn()?,
                settings,
                plan,
                params,
                &mut stats_val,
            )?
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
                exec_config,
                memory,
                session_settings,
                stmt_state,
                txn,
                stamps,
                params: Vec::new(),
                columns,
                schema,
                stats: AtomicExecutionStats::from_stats(stats_val),
                cancelled: cancel,
                view_uses: ViewUses::default(),
                user: None,
                kept: None,
                inner: StreamInner::Static(batches.into_iter()),
            })
        }
        PhysicalPlan::ShowSetting { key } => {
            let SqlResult::Query { columns, rows } = show_settings_result(settings, *key) else {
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
                exec_config,
                memory,
                session_settings,
                stmt_state,
                txn: StreamTxn::None,
                stamps,
                params: Vec::new(),
                columns,
                schema,
                stats: AtomicExecutionStats::default(),
                cancelled: cancel,
                view_uses: ViewUses::default(),
                user: None,
                kept: None,
                inner: StreamInner::Static(batches.into_iter()),
            })
        }
        PhysicalPlan::Explain(_)
        | PhysicalPlan::ExplainAnalyze(_)
        | PhysicalPlan::ExplainText(_)
        | PhysicalPlan::ShowTables
        | PhysicalPlan::DescribeTable { .. }
        | PhysicalPlan::ShowIndexes { .. }
        | PhysicalPlan::ShowCdcConfig
        | PhysicalPlan::ShowCdcObjects
        | PhysicalPlan::ShowIngestStreams
        | PhysicalPlan::ShowSubscriptions
        | PhysicalPlan::ShowUsers
        | PhysicalPlan::ShowGrants { .. }
        | PhysicalPlan::ShowFunctions => {
            let mut no_txn = None;
            let mut cloned_settings = settings.clone();
            let mut ignored_stats = ExecutionStats::default();
            let SqlResult::Query { columns, rows } = execute_session_plan(
                db,
                temp,
                caller,
                &mut no_txn,
                &mut cloned_settings,
                plan,
                params,
                &mut ignored_stats,
                execution,
            )?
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
                exec_config,
                memory,
                session_settings,
                stmt_state,
                txn: StreamTxn::None,
                stamps,
                params: Vec::new(),
                columns,
                schema,
                stats: AtomicExecutionStats::default(),
                cancelled: cancel,
                view_uses: ViewUses::default(),
                user: None,
                kept: None,
                inner: StreamInner::Static(batches.into_iter()),
            })
        }
        _ => Err(Error::SqlExec(
            "execute_stream only supports read queries (SELECT / EXPLAIN / SHOW / DESCRIBE)".into(),
        )),
    };
    stop::cancellable(Some(&either), open)
}

fn nullable_schema_from_metas(columns: &[ColumnMeta]) -> SchemaRef {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new(&c.name, c.data_type.to_arrow_type(), true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Run `plan` to completion, discarding its rows, and render it with the measurements.
fn explain_analyze(
    db: &Database,
    txn: &OwnedTransaction,
    settings: &SessionSettings,
    plan: &PipelinePlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
) -> Result<String> {
    let telemetry = Arc::new(crate::exec::telemetry::AnalyzeTelemetry::default());
    let stats = AtomicExecutionStats::default().with_analyze(Arc::clone(&telemetry));
    let cancelled = stop::flag();
    let exec_config = settings.effective_exec_config(&db.config().exec);
    let memory = settings.effective_memory_manager(db.memory_manager(), &db.config().exec);
    let query_id = db.spill_manager().alloc_query_id();
    let ctx = ExecContext::new_with_session(
        db,
        txn,
        params,
        &exec_config,
        &stats,
        &cancelled,
        query_id,
        memory,
        settings.exec_settings(),
    );
    let started = std::time::Instant::now();
    crate::exec::pipeline::plan::execute_pipeline_plan_analyzed(plan, &ctx)?;
    let elapsed = started.elapsed();
    drop(ctx);
    let snap = stats.snapshot();
    *last_stats = snap;
    let mut text = String::new();
    plan.fmt_explain_with_telemetry(&mut text, 0, Some(&telemetry));
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(&format!(
        "Execution: time={:.3} ms, rows_scanned={}, peak_mem={} B, spill={} B, spill_files={}",
        elapsed.as_secs_f64() * 1e3,
        snap.rows_scanned,
        snap.peak_memory_bytes,
        snap.bytes_spilled,
        snap.spill_files_created,
    ));
    if snap.recursive_rounds > 0 || snap.recursive_frontier_rows > 0 {
        text.push_str(&format!(
            "\nRecursion totals: rounds={}, frontier_rows={}, max_frontier={}, invariant_builds={}, index_rounds={}, hash_rounds={}",
            snap.recursive_rounds,
            snap.recursive_frontier_rows,
            snap.recursive_max_frontier_rows,
            snap.recursive_invariant_builds,
            snap.recursive_inlj_rounds,
            snap.recursive_hash_rounds,
        ));
    }
    if snap.multiway_joins > 0 {
        text.push_str(&format!(
            "\nMultiway joins: joins={}, partitions={}, peak_intermediate_rows={}",
            snap.multiway_joins, snap.multiway_partitions, snap.multiway_peak_rows,
        ));
    }
    Ok(text)
}

pub(super) fn run_pipeline_to_rows(
    db: &Database,
    txn: &OwnedTransaction,
    settings: &SessionSettings,
    plan: &PipelinePlan,
    params: &[Value],
    rows_memory: Option<&mut MemoryReservation>,
) -> Result<(Vec<Vec<Value>>, ExecutionStats)> {
    let stats = AtomicExecutionStats::default();
    let cancelled = stop::flag();
    let exec_config = settings.effective_exec_config(&db.config().exec);
    let memory = rows_memory.as_ref().map_or_else(
        || settings.effective_memory_manager(db.memory_manager(), &db.config().exec),
        |m| Arc::clone(m.manager()),
    );
    let query_id = db.spill_manager().alloc_query_id();
    let ctx = ExecContext::new_with_session(
        db,
        txn,
        params,
        &exec_config,
        &stats,
        &cancelled,
        query_id,
        memory,
        settings.exec_settings(),
    );
    let rows = execute_pipeline_plan_to_rows(plan, &ctx, rows_memory)?;
    Ok((rows, stats.snapshot()))
}

fn apply_retention_updates(ov: &mut CdcRetentionOverride, updates: &[BoundRetentionFieldUpdate]) {
    for upd in updates {
        match *upd {
            BoundRetentionFieldUpdate::MinRetentionSecs(v) => ov.min_retention_secs = v,
            BoundRetentionFieldUpdate::MaxRetentionSecs(v) => ov.max_retention_secs = v,
            BoundRetentionFieldUpdate::MaxRetentionBytes(v) => ov.max_retention_bytes = v,
        }
    }
}

/// Fail if `name` is another kind of relation, or nothing at all unless that is `missing_ok`.
fn require_ordinary_view(catalog: &SessionCatalog<'_>, name: &str, missing_ok: bool) -> Result<()> {
    if catalog.table_exists(name) || catalog.get_view(name).is_some() {
        return Err(Error::SqlPlan(format!("'{name}' is not an ordinary view")));
    }
    if !missing_ok && catalog.ordinary_view_id(name).is_none() {
        return Err(Error::SqlPlan(format!("view '{name}' not found")));
    }
    Ok(())
}

fn ensure_no_open_txn(active_txn: &Option<OwnedTransaction>, op: &str) -> Result<()> {
    if active_txn.is_some() {
        return Err(Error::SqlExec(format!(
            "{op} cannot be executed inside an explicit transaction block"
        )));
    }
    Ok(())
}

/// The result of dropping a view that does not exist for the user.
fn missing_view(tag: &str, if_exists: bool, message: impl FnOnce() -> String) -> Result<SqlResult> {
    if if_exists {
        return Ok(SqlResult::CommandOk { tag: tag.into() });
    }
    Err(Error::SqlPlan(message()))
}

/// The end of an error that lists `relations`, with only those that the user can read.
fn readable_names(db: &Database, caller: Caller<'_>, relations: Vec<RelationId>) -> String {
    let names = relations.into_iter().filter_map(|id| db.relation_name(id));
    let mut names: Vec<_> = names.filter(|name| caller.can_read(db, name)).collect();
    names.sort_unstable();
    match names.is_empty() {
        true => String::new(),
        false => format!(": {}", names.join(", ")),
    }
}

/// If a user cannot drop a view because others use it, name only those that the user can read.
fn used_view_error(
    db: &Database,
    caller: Option<Caller<'_>>,
    view: Option<ViewId>,
    err: Error,
) -> Error {
    let (Some(caller), Some(id), Error::SqlExec(_)) = (caller, view, &err) else {
        return err;
    };
    let above = db.views_over(id);
    if above.is_empty() {
        return err;
    }
    let names = readable_names(db, caller, above);
    Error::SqlExec(format!(
        "the view cannot be dropped because other views read it{names}"
    ))
}

/// If a user cannot change a table because views need it, name only those that the user can read.
fn used_table_error(
    db: &Database,
    caller: Caller<'_>,
    table: TableId,
    change: &str,
    err: Error,
) -> Error {
    // Only views cause this error, and its text names them.
    if !matches!(err, Error::SqlExec(_)) {
        return err;
    }
    let names = readable_names(db, caller, db.views_over_table(table));
    Error::SqlExec(format!(
        "the table cannot be {change} because views depend on it{names}"
    ))
}

/// The same error for a taken name, whatever kind of relation has it.
fn taken_name_error(db: &Database, name: &str, err: Error) -> Error {
    match err {
        Error::SqlPlan(_) if db.check_name_free(name).is_err() => {
            Error::TableAlreadyExists(name.into())
        }
        err => err,
    }
}

/// Drop the table of a `CREATE TABLE AS` that failed. That needs a moment without transactions, so
/// short ones get the time to end.
fn drop_unfinished_table(db: &Database, name: &str, table: TableId) {
    let _shield = stop::shield();
    for _ in 0..50 {
        match db.drop_table_as(name, DdlCaller::Local, Some(table)) {
            Err(Error::TransactionsActive(_) | Error::IndexBeingBuilt { .. }) => {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            _ => return,
        }
    }
}

/// Create a table that belongs to the user, or to the host without one.
fn create_permanent_table(
    db: &Database,
    caller: Option<Caller<'_>>,
    name: &str,
    columns: &[ColumnDef],
    indexes: Vec<(String, Vec<usize>, bool, bool)>,
) -> Result<TableId> {
    let Some(caller) = caller else {
        return match indexes.is_empty() {
            true => db.create_table(name, columns.to_vec()),
            false => (db.create_table_with_indexes(name, columns.to_vec(), indexes))
                .map(|(table, _)| table),
        };
    };
    let user = DdlCaller::User(caller.user);
    let created = db.create_table_as(name.into(), columns.to_vec(), indexes, user);
    let (table, _) = created.map_err(|err| taken_name_error(db, name, err))?;
    Ok(table)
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
/// `drop_index` refuse while any transaction is active, but `alter_table_add_column` only waits
/// for the row that is being written and bumps `schema.version` in place, and `drop_view` is ungated.
/// Without this re-check a stream keeps emitting batches shaped by its captured projection
/// after the schema it was planned against is gone.
#[derive(Debug, Clone, Default)]
pub struct PreparedStamps {
    pub(crate) functions: Vec<crate::exec::udf::FunctionId>,
    pub(crate) single_native_call: bool,
    /// The user that the statement was prepared for.
    pub(crate) rights: Option<RightsStamp>,
    /// See [`PlannedStatement::creators`](crate::sql::statement_plan::PlannedStatement).
    pub(crate) creators: Vec<RightsStamp>,
    schema: Vec<(TableId, u32)>,
    views: Vec<(String, u64)>,
    ordinary: Vec<(String, ViewId)>,
    indexes: Vec<(IndexId, TableId)>,
}

impl PreparedStamps {
    /// Build the stamp set to validate. `PreparedStamps::default()` is the empty set, which
    /// validates trivially — correct only for a plan that references no catalog object.
    pub fn new(
        schema: Vec<(TableId, u32)>,
        views: Vec<(String, u64)>,
        ordinary: Vec<(String, ViewId)>,
        indexes: Vec<(IndexId, TableId)>,
    ) -> Self {
        Self {
            rights: None,
            creators: Vec::new(),
            functions: Vec::new(),
            single_native_call: false,
            schema,
            views,
            ordinary,
            indexes,
        }
    }

    /// Re-check every stamp against the live catalog.
    pub fn validate(&self, db: &Database) -> Result<()> {
        self.validate_rights(db)?;
        validate_stamps(
            db,
            &self.schema,
            &self.views,
            &self.ordinary,
            &self.indexes,
            &self.functions,
        )
    }
}

impl PreparedStamps {
    fn validate_rights(&self, db: &Database) -> Result<()> {
        let stamps = self.rights.iter().chain(&self.creators);
        if !db.rights().are_unchanged(stamps) {
            return Err(Error::RightsChanged("the stream".into()));
        }
        Ok(())
    }
}

/// Re-check a prepared statement's catalog stamps against the live catalog.
///
/// This is the single implementation shared by the pre-execution check in
/// [`crate::sql::SqlSession::execute_prepared`] and the per-batch check in
/// [`SqlBatchStream::next_batch`], so the two can never drift apart or report different errors.
///
/// It takes borrowed slices rather than a [`PreparedStamps`] so the pre-execution check can
/// validate a `PlannedStatement` in place: that path runs on every OLTP execution and must not
/// allocate just to read the stamp lists.
pub(crate) fn validate_stamps(
    db: &Database,
    schema: &[(TableId, u32)],
    views: &[(String, u64)],
    ordinary: &[(String, ViewId)],
    indexes: &[(IndexId, TableId)],
    functions: &[crate::exec::udf::FunctionId],
) -> Result<()> {
    if !functions.is_empty() {
        let catalog = db.function_snapshot();
        if functions.iter().any(|&id| catalog.get_by_id(id).is_none()) {
            return Err(Error::StatementInvalidated(
                "native function dropped".into(),
            ));
        }
        if !db.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: crate::error::UdfUnavailableReason::Disabled,
            });
        }
    }
    let vanished =
        |tid: TableId| Error::StatementInvalidated(format!("table id {} no longer exists", tid.0));
    for &(tid, expected_ver) in schema {
        let version = db.table_schema_version(tid).map_err(|_| vanished(tid))?;
        if version != expected_ver {
            // Only the mismatch path pays for cloning the schema to name the table. If the
            // table also vanishes in that window, report that instead of naming it by id
            // inside a "schema changed" message.
            let name = db.table_schema(tid).map_err(|_| vanished(tid))?.name;
            return Err(Error::StatementInvalidated(format!(
                "schema of table '{name}' changed (v{expected_ver} -> v{version})"
            )));
        }
    }
    for (name, registration_id) in views {
        prepared_view(db, name, *registration_id)?;
    }
    for (name, id) in ordinary {
        if db.ordinary_view_id(name) != Some(*id) {
            return Err(Error::StatementInvalidated(format!(
                "view '{name}' was dropped or replaced"
            )));
        }
    }
    for &(iid, expected_tid) in indexes {
        let def = db.index_def(iid).map_err(|_| {
            Error::StatementInvalidated(format!("index id {} no longer exists", iid.0))
        })?;
        if def.table_id != expected_tid {
            return Err(Error::StatementInvalidated(format!(
                "index '{}' no longer belongs to table {}",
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
) -> Result<Arc<MaterializedView>> {
    let view = db
        .get_view(name)
        .filter(|view| view.registration_id() == registration_id);
    // Also if the view is still there: it is unreadable before it is dropped.
    db.check_view_not_revoked(name, registration_id)?;
    view.ok_or_else(|| stale_view(name))
}

pub(crate) fn stale_view(name: &str) -> Error {
    Error::StatementInvalidated(format!(
        "materialized view '{name}' was dropped or replaced"
    ))
}

fn execute_read_plan(
    db: &Database,
    txn: &OwnedTransaction,
    settings: &SessionSettings,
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
            let (rows, stats) = run_pipeline_to_rows(db, txn, settings, plan, params, None)?;
            *last_stats = stats;
            Ok(SqlResult::Query {
                columns: output_columns.clone(),
                rows,
            })
        }
        _ => unreachable!(),
    }
}

pub(super) fn execute_write_plan(
    db: &Database,
    txn: &mut OwnedTransaction,
    settings: &SessionSettings,
    plan: &PhysicalPlan,
    params: &[Value],
    last_stats: &mut ExecutionStats,
    mut view: Option<&mut ViewGuard<'_>>,
) -> Result<SqlResult> {
    match plan {
        PhysicalPlan::ViewWrite(write) => {
            execute_view_write(db, txn, settings, write, params, last_stats)
        }
        PhysicalPlan::ValuesInsert {
            table_id,
            schema,
            col_mapping,
            rows,
            on_conflict,
            returning,
            ..
        } => {
            if let Some(view) = view {
                let sources = rows
                    .iter()
                    .map(|row| row.iter().map(|e| eval_expr(e, &[], params)).collect());
                return insert_checked_rows(
                    txn,
                    *table_id,
                    schema,
                    col_mapping,
                    sources,
                    returning.as_ref(),
                    params,
                    view,
                );
            }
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
            let memory = view.as_deref_mut().map(|v| &mut v.memory);
            let (src_rows, stats) = run_pipeline_to_rows(db, txn, settings, plan, params, memory)?;
            *last_stats = stats;
            if let Some(view) = view {
                return insert_checked_rows(
                    txn,
                    *table_id,
                    schema,
                    col_mapping,
                    src_rows.into_iter().map(Ok),
                    returning.as_ref(),
                    params,
                    view,
                );
            }
            let mut affected = 0u64;
            let mut ret_rows = Vec::new();
            let mut updated_in_stmt = HashSet::new();
            for src in src_rows {
                let values = build_insert_row(schema, col_mapping, &src)?;
                execute_insert_or_upsert_row(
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
            let Some(mut full_row) = get_planned_row(txn, *table_id, schema, row_id)? else {
                return finish_dml_result(0, returning.as_ref(), Vec::new());
            };
            last_stats.rows_scanned = 1;
            full_row.push(Value::UInt64(row_id.0));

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
                ret_rows.push(eval_returning_row(ret, new_vals, row_id, params)?);
            }
            finish_dml_result(1, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::ScanUpdate {
            table_id,
            schema,
            scan,
            assignments,
            returning,
            cols,
            ..
        } => {
            // Collect all matched rows first (Halloween-problem protection & releases smo_lock before writing).
            let memory = view.as_deref_mut().map(|v| &mut v.memory);
            let (mut matched, stats) =
                run_pipeline_to_rows(db, txn, settings, scan, params, memory)?;
            *last_stats = stats;
            fix_write_order(txn, &mut matched, cols.len());
            let mut planned_updates = Vec::with_capacity(matched.len());
            for mut row in matched {
                stop::check()?;
                let row_id = dml_scan_row_id(&row, cols.len())?;
                let updates = eval_assignments(schema, assignments, &row, params)?;
                // RETURNING reads the new image of every column it names.
                row.truncate(cols.len());
                for (col, val) in &updates {
                    if let Ok(slot) = cols.binary_search(col) {
                        row[slot] = val.clone();
                    }
                }
                if let Some(view) = &mut view {
                    view.check(&row)?;
                    view.charge(updates.iter().map(|(_, value)| value))?;
                }
                planned_updates.push((row_id, updates, row));
            }

            let mut updated_count = 0u64;
            let mut ret_rows = Vec::new();
            for (row_id, updates, new_vals) in planned_updates {
                if txn.update(*table_id, row_id, &updates)? {
                    updated_count += 1;
                    if let Some(ret) = returning {
                        let out = eval_returning_row(ret, new_vals, row_id, params)?;
                        if let Some(view) = &mut view {
                            view.charge(&out)?;
                        }
                        ret_rows.push(out);
                    }
                }
            }
            finish_dml_result(updated_count, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::JoinUpdate {
            table_id,
            schema,
            target_offset,
            assign_cols,
            ret_ref_cols,
            returning,
            plan,
            ..
        } => {
            let (mut matched, stats) = run_pipeline_to_rows(db, txn, settings, plan, params, None)?;
            *last_stats = stats;
            fix_write_order(txn, &mut matched, 0);
            let expected_width = 1 + assign_cols.len() + ret_ref_cols.len();
            let mut seen_rids = HashSet::with_capacity(matched.len());
            let mut planned = Vec::with_capacity(matched.len());
            for row in matched {
                stop::check()?;
                if row.len() != expected_width {
                    return Err(Error::SqlExec(format!(
                        "UPDATE ... FROM row has {} columns, expected {expected_width}",
                        row.len()
                    )));
                }
                let row_id = match &row[0] {
                    Value::UInt64(id) => RowId(*id),
                    other => {
                        return Err(Error::SqlExec(format!(
                            "UPDATE ... FROM _row_id column is {}, expected UINT64",
                            other.type_name()
                        )));
                    }
                };
                if !seen_rids.insert(row_id) {
                    return Err(Error::SqlExec(
                        "UPDATE ... FROM matched a target row more than once".into(),
                    ));
                }
                let mut updates = Vec::with_capacity(assign_cols.len());
                for (j, &col_idx) in assign_cols.iter().enumerate() {
                    let col = &schema.columns[col_idx];
                    let coerced = coerce_value(row[1 + j].clone(), col.data_type)?;
                    coerced.validate_for_column(col)?;
                    updates.push((col_idx, coerced));
                }
                let ret_vals = if returning.is_some() {
                    let mut rv = row[1 + assign_cols.len()..].to_vec();
                    for (col_idx, new_val) in &updates {
                        let target_scope_col = target_offset + *col_idx;
                        if let Ok(slot) = ret_ref_cols.binary_search(&target_scope_col) {
                            rv[slot] = new_val.clone();
                        }
                    }
                    rv
                } else {
                    Vec::new()
                };
                planned.push((row_id, updates, ret_vals));
            }

            let mut updated_count = 0u64;
            let mut ret_rows = Vec::new();
            for (row_id, updates, ret_vals) in planned {
                if txn.update(*table_id, row_id, &updates)? {
                    updated_count += 1;
                    if let Some(ret) = returning {
                        let mut out_row = Vec::with_capacity(ret.exprs.len());
                        for e in &ret.exprs {
                            out_row.push(eval_expr(e, &ret_vals, params)?);
                        }
                        ret_rows.push(out_row);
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
                let Some(mut full_row) = get_planned_row(txn, *table_id, schema, row_id)? else {
                    return finish_dml_result(0, returning.as_ref(), Vec::new());
                };
                last_stats.rows_scanned = 1;
                full_row.push(Value::UInt64(row_id.0));
                if let Some(pred) = residual_filter
                    && !eval_predicate(pred, &full_row, params)?
                {
                    return finish_dml_result(0, returning.as_ref(), Vec::new());
                }
                Some(full_row[..schema.columns.len()].to_vec())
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
            if let (Some(ret), Some(vals)) = (returning, fetched) {
                ret_rows.push(eval_returning_row(ret, vals, row_id, params)?);
            }
            finish_dml_result(1, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::ScanDelete {
            table_id,
            scan,
            returning,
            cols,
            ..
        } => {
            let memory = view.as_deref_mut().map(|v| &mut v.memory);
            let (mut matched, stats) =
                run_pipeline_to_rows(db, txn, settings, scan, params, memory)?;
            *last_stats = stats;
            fix_write_order(txn, &mut matched, cols.len());
            let mut deleted_count = 0u64;
            let mut ret_rows = Vec::new();
            for mut row in matched {
                let row_id = dml_scan_row_id(&row, cols.len())?;
                if txn.delete(*table_id, row_id)? {
                    deleted_count += 1;
                    if let Some(ret) = returning {
                        row.truncate(cols.len());
                        let out = eval_returning_row(ret, row, row_id, params)?;
                        if let Some(view) = &mut view {
                            view.charge(&out)?;
                        }
                        ret_rows.push(out);
                    }
                }
            }
            finish_dml_result(deleted_count, returning.as_ref(), ret_rows)
        }
        PhysicalPlan::JoinDelete {
            table_id,
            returning_columns,
            plan,
            ..
        } => {
            let (mut matched, stats) = run_pipeline_to_rows(db, txn, settings, plan, params, None)?;
            *last_stats = stats;
            fix_write_order(txn, &mut matched, 0);
            let mut seen_rids = HashSet::with_capacity(matched.len());
            let mut deleted_count = 0u64;
            let mut ret_rows = Vec::new();
            for row in matched {
                let row_id = match row.first() {
                    Some(Value::UInt64(id)) => RowId(*id),
                    Some(other) => {
                        return Err(Error::SqlExec(format!(
                            "DELETE ... USING _row_id column is {}, expected UINT64",
                            other.type_name()
                        )));
                    }
                    None => {
                        return Err(Error::SqlExec(
                            "DELETE ... USING row missing _row_id".into(),
                        ));
                    }
                };
                if !seen_rids.insert(row_id) {
                    continue;
                }
                if txn.delete(*table_id, row_id)? {
                    deleted_count += 1;
                    if returning_columns.is_some() {
                        ret_rows.push(row[1..].to_vec());
                    }
                }
            }
            if let Some(columns) = returning_columns {
                Ok(SqlResult::Query {
                    columns: columns.clone(),
                    rows: ret_rows,
                })
            } else {
                Ok(SqlResult::Mutation {
                    rows_affected: deleted_count,
                })
            }
        }
        PhysicalPlan::Merge { merge, plan } => {
            let (mut rows, stats) = run_pipeline_to_rows(db, txn, settings, plan, params, None)?;
            *last_stats = stats;
            fix_write_order(txn, &mut rows, 0);
            execute_merge(txn, merge, rows, params)
        }
        _ => unreachable!(),
    }
}

/// Pick the action for every joined row, then apply the actions in row order. `rows` is the
/// complete join, so no action can see the effect of another.
fn execute_merge(
    txn: &mut OwnedTransaction,
    merge: &BoundMerge,
    rows: Vec<Vec<Value>>,
    params: &[Value],
) -> Result<SqlResult> {
    enum Write {
        Insert(Vec<Value>),
        Update(RowId, Vec<(usize, Value)>),
        Delete(RowId),
    }
    let schema = &merge.schema;
    let row_id_slot = merge.target_offset + schema.columns.len();
    let mut changed = HashSet::new();
    let mut writes = Vec::with_capacity(rows.len());
    for row in rows {
        stop::check()?;
        if row.len() != 1 + merge.ref_cols.len() {
            return Err(Error::SqlExec(format!(
                "MERGE row has {} columns, expected {}",
                row.len(),
                1 + merge.ref_cols.len()
            )));
        }
        let mut full = vec![Value::Null; merge.scope_width];
        let mut values = row.into_iter();
        full[row_id_slot] = values.next().unwrap_or(Value::Null);
        for (&col, value) in merge.ref_cols.iter().zip(values) {
            full[col] = value;
        }
        let row_id = match &full[row_id_slot] {
            Value::Null => None,
            Value::UInt64(id) => Some(RowId(*id)),
            other => {
                return Err(Error::SqlExec(format!(
                    "MERGE _row_id column is {}, expected UINT64",
                    other.type_name()
                )));
            }
        };
        let has_source = merge
            .source_marker
            .is_none_or(|marker| !matches!(full[marker], Value::Null));
        let when = match (row_id, has_source) {
            (None, _) => MergeWhen::NotMatchedByTarget,
            (Some(_), true) => MergeWhen::Matched,
            (Some(_), false) => MergeWhen::NotMatchedBySource,
        };
        let mut chosen = None;
        for clause in merge.clauses.iter().filter(|c| c.when == when) {
            let applies = match &clause.predicate {
                Some(p) => eval_predicate(p, &full, params)?,
                None => true,
            };
            if applies {
                chosen = Some(&clause.action);
                break;
            }
        }
        let write = match (chosen, row_id) {
            (None | Some(BoundMergeAction::DoNothing), _) => continue,
            (Some(BoundMergeAction::Insert(exprs)), _) => {
                let mut values = Vec::with_capacity(exprs.len());
                for (expr, col) in exprs.iter().zip(&schema.columns) {
                    let value = match expr {
                        Some(e) => coerce_value(eval_expr(e, &full, params)?, col.data_type)?,
                        None => col.default.clone().unwrap_or(Value::Null),
                    };
                    value.validate_for_column(col)?;
                    values.push(value);
                }
                Write::Insert(values)
            }
            (Some(BoundMergeAction::Update(sets)), Some(id)) => {
                Write::Update(id, eval_assignments(schema, sets, &full, params)?)
            }
            (Some(BoundMergeAction::Delete), Some(id)) => Write::Delete(id),
            (Some(_), None) => {
                return Err(Error::SqlExec(
                    "MERGE action needs a target row that does not exist".into(),
                ));
            }
        };
        if let Write::Update(id, _) | Write::Delete(id) = &write
            && !changed.insert(*id)
        {
            return Err(Error::SqlExec(
                "MERGE command cannot affect row a second time: more than one source row matches it"
                    .into(),
            ));
        }
        writes.push((write, full));
    }

    let mut affected = 0u64;
    let mut ret_rows = Vec::new();
    for (write, mut full) in writes {
        let done = match write {
            Write::Insert(values) => {
                if merge.returning.is_some() {
                    full[merge.target_offset..row_id_slot].clone_from_slice(&values);
                }
                full[row_id_slot] = Value::UInt64(txn.insert(merge.table_id, values)?.0);
                true
            }
            Write::Update(id, updates) => {
                let done = txn.update(merge.table_id, id, &updates)?;
                for (col, value) in updates {
                    full[merge.target_offset + col] = value;
                }
                done
            }
            Write::Delete(id) => txn.delete(merge.table_id, id)?,
        };
        if !done {
            continue;
        }
        affected += 1;
        if let Some(ret) = &merge.returning {
            let out = ret.exprs.iter().map(|e| eval_expr(e, &full, params));
            ret_rows.push(out.collect::<Result<Vec<_>>>()?);
        }
    }
    finish_dml_result(affected, merge.returning.as_ref(), ret_rows)
}

/// A row with the columns that the plan knows. `ALTER TABLE` does not wait for running statements,
/// and adds columns at the end. The expressions of the plan expect something else in their place.
fn get_planned_row(
    txn: &OwnedTransaction,
    table_id: crate::types::TableId,
    schema: &TableSchema,
    row_id: RowId,
) -> Result<Option<Vec<Value>>> {
    let row = txn.get(table_id, row_id)?;
    Ok(row.map(|mut row| {
        row.values.truncate(schema.columns.len());
        row.values
    }))
}

#[allow(clippy::too_many_arguments)]
fn execute_insert_or_upsert_row(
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
            ret_rows.push(eval_returning_row(ret, values, row_id, params)?);
        }
        return Ok(());
    };

    txn.check_insert(table_id, &values)?;
    let conflict = match &oc.target {
        BoundConflictTarget::Index {
            index_id,
            column_indices,
        } => {
            let key_vals: Vec<Value> = column_indices.iter().map(|&i| values[i].clone()).collect();
            let found = txn.find_unique_conflict(*index_id, &key_vals)?;
            found.map(|row_id| (row_id, *index_id))
        }
        BoundConflictTarget::AnyUnique => {
            let mut found = None;
            for idx in txn.enforced_unique_indexes(table_id) {
                let key_vals: Vec<Value> = idx
                    .column_indices
                    .iter()
                    .map(|&i| values[i].clone())
                    .collect();
                if let Some(rid) = txn.find_unique_conflict(idx.index_id, &key_vals)? {
                    found = Some((rid, idx.index_id));
                    break;
                }
            }
            found
        }
    };

    let Some((conflict_rid, conflict_index)) = conflict else {
        let row_id = txn.insert(table_id, values.clone())?;
        updated_in_stmt.insert(row_id);
        *affected += 1;
        if let Some(ret) = returning {
            ret_rows.push(eval_returning_row(ret, values, row_id, params)?);
        }
        return Ok(());
    };
    if let Some(visible) = &oc.visible {
        let row = txn.get(table_id, conflict_rid)?;
        let visible =
            row.is_some_and(|row| eval_predicate(visible, &row.values, &[]).unwrap_or(false));
        if !visible {
            return Err(Error::UniqueViolation {
                index: txn.index_name(conflict_index)?,
                table: schema.name.clone(),
            });
        }
    }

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
            let Some(mut existing) = get_planned_row(txn, table_id, schema, conflict_rid)? else {
                return Err(Error::SqlExec(
                    "conflicting row is no longer visible during ON CONFLICT DO UPDATE".into(),
                ));
            };
            let mut combined = Vec::with_capacity(schema.columns.len() * 2 + 1);
            combined.extend_from_slice(&existing);
            combined.push(Value::UInt64(conflict_rid.0));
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
                for (cidx, val) in updates {
                    existing[cidx] = val;
                }
                ret_rows.push(eval_returning_row(ret, existing, conflict_rid, params)?);
            }
            Ok(())
        }
    }
}

/// Write the rows of a user in the order of the row IDs at `slot`. If a statement fails, its first
/// refused row decides about the error and whether something was changed before. The order of the
/// plan could depend on indexes and rows that the user cannot read.
fn fix_write_order(txn: &OwnedTransaction, rows: &mut [Vec<Value>], slot: usize) {
    if txn.has_policies() {
        rows.sort_by_key(|row| match row.get(slot) {
            Some(Value::UInt64(id)) => Some(*id),
            _ => None,
        });
    }
}

/// Extract `_row_id` from a DML scan row.
///
/// `build_mapped_scan_for_dml` emits the `n_user` mapped columns, then `_row_id`.
fn dml_scan_row_id(full_row: &[Value], n_user: usize) -> Result<RowId> {
    let expected = n_user + 1;
    if full_row.len() < expected {
        return Err(Error::SqlExec(format!(
            "DML scan row has {} columns but {expected} were expected \
             ({n_user} user columns plus _row_id)",
            full_row.len()
        )));
    }
    match &full_row[n_user] {
        Value::UInt64(id) => Ok(RowId(*id)),
        other => Err(Error::SqlExec(format!(
            "DML scan row _row_id column is {}, expected UINT64",
            other.type_name()
        ))),
    }
}

pub(super) fn finish_dml_result(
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

pub(super) fn build_insert_row(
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

pub(super) fn eval_returning_row(
    ret: &BoundReturning,
    mut user_values: Vec<Value>,
    row_id: RowId,
    params: &[Value],
) -> Result<Vec<Value>> {
    user_values.push(Value::UInt64(row_id.0));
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

    /// The DML scan row layout (`[user columns.., _row_id]`) is validated explicitly so a
    /// planner drift surfaces as a SQL error instead of an out-of-bounds panic.
    #[test]
    fn dml_scan_row_layout_violations_are_errors() {
        let ok = [Value::Int64(7), Value::UInt64(42)];
        assert_eq!(dml_scan_row_id(&ok, 1).expect("well-formed row"), RowId(42));

        // Zero user columns is still a valid layout.
        let zero_user = [Value::UInt64(9)];
        assert_eq!(
            dml_scan_row_id(&zero_user, 0).expect("zero-column row"),
            RowId(9)
        );

        for (label, row, n_user) in [
            ("truncated before _row_id", &ok[..1], 1usize),
            ("empty row", &ok[..0], 1),
        ] {
            let err = dml_scan_row_id(row, n_user).expect_err(&format!("{label} must be rejected"));
            assert!(
                matches!(err, Error::SqlExec(ref m) if m.contains("DML scan row")),
                "{label}: unexpected error {err:?}"
            );
        }

        let bad_row_id = [Value::Int64(7), Value::Int64(42)];
        let err = dml_scan_row_id(&bad_row_id, 1).expect_err("non-UINT64 _row_id");
        assert!(
            matches!(err, Error::SqlExec(ref m) if m.contains("_row_id")),
            "unexpected error {err:?}"
        );
    }
}
