//! Synchronous OLTP-first SQL engine for `fdb` built on `sqlparser`.
//!
//! Pipeline: `sqlparser` AST -> [`binder`] -> [`statement_plan`] (OLTP fast paths) and [`planner`]
//! (vectorized push pipelines)
//! -> [`executor`] (direct `OwnedTransaction` & parallel vectorized Arrow PAX pipelines).

pub mod executor;
mod kept_plans;
pub mod prepared;
mod statement;
pub mod statement_plan;
pub(crate) mod stats;
pub(crate) mod temp_store;
mod view_reader;
mod view_write;
pub mod views;

// Queries are in `fdb-query`. Three modules have contents in both crates.
pub use fdb_query::sql::{expr, index_keys, ir, settings, types};
pub mod binder {
    pub use super::statement::*;
    pub use fdb_query::sql::binder::*;
}
pub mod opt {
    pub use fdb_query::sql::opt::*;
    pub mod stats {
        pub use crate::sql::stats::CatalogStats;
        pub use fdb_query::sql::opt::stats::*;
    }
}
pub mod planner {
    pub use super::statement_plan::*;
    pub use fdb_query::sql::planner::*;
}

use std::cell::Cell;
use std::sync::Arc;

use crate::db::{Database, OwnedTransaction};
use crate::dbsp::usage::ViewUses;
use crate::error::{Error, Result};
use crate::exec::storage::coerce_index_eq_value;
use crate::exec::{ExecutionStats, stop};
use crate::index::key::{encode_key_prefix, encode_row_key_prefix, prefix_successor};
use crate::ingest::{
    ApplyContext, IngestCounts, IngestDelta, IngestRowsDelta, IngestTarget, RelationId,
};
use crate::page::meta::{InMemoryViewOptions, ViewOptions};
use crate::rights::{
    Action, Call, Caller, LastOriginalError, NamedUser, Rights, UserErrors, recording_creators,
    row_condition,
};
pub use crate::sql::binder::StatementKind;
use crate::sql::binder::{AllowedKinds, BoundStatement};
pub use crate::sql::executor::{CancelToken, ReadOnlyGuard, SqlBatchStream};
use crate::sql::executor::{
    Execution, PreparedStamps, execute_session_plan, execute_session_stream, validate_stamps,
};
use crate::sql::expr::eval_predicate;
use crate::sql::kept_plans::KeptPlans;
use crate::sql::prepared::PreparedStatement;
pub use crate::sql::settings::{SessionSettings, SettingKey};
use crate::sql::statement_plan::{NameStamp, PhysicalPlan, PlannedStatement, plan_statement};
use crate::sql::stats::KnownValues;
use crate::sql::types::{ColumnMeta, format_value};
pub use crate::sql::view_reader::{ViewChange, ViewReader, ViewRows};
use crate::types::{UserId, Value};

/// Result of executing a single SQL statement through [`SqlSession`].
#[derive(Debug, Clone, PartialEq)]
pub enum SqlResult {
    /// Tabular result set (`SELECT`, `SHOW TABLES`, `DESCRIBE`, `EXPLAIN`, or DML `RETURNING`).
    Query {
        columns: Vec<ColumnMeta>,
        rows: Vec<Vec<Value>>,
    },
    /// Row count from `INSERT` / `UPDATE` / `DELETE` without `RETURNING`.
    Mutation { rows_affected: u64 },
    /// Command status from DDL, transaction control, `VACUUM`, or `CHECKPOINT`.
    CommandOk { tag: String },
}

impl SqlResult {
    /// Format any `SqlResult` as a human-readable ASCII table or status line (used by `fdb-sql`).
    pub fn format_pretty(&self) -> String {
        match self {
            SqlResult::CommandOk { tag } => tag.clone(),
            SqlResult::Mutation { rows_affected } => format!("{rows_affected} row(s) affected"),
            SqlResult::Query { columns, rows } => format_ascii_table(columns, rows),
        }
    }
}

/// Stateful SQL session managing an optional explicit MVCC transaction (`BEGIN`..`COMMIT`/`ROLLBACK`)
/// and autocommit execution for standalone statements.
pub struct SqlSession {
    db: Arc<Database>,
    active_txn: Option<OwnedTransaction>,
    session_id: u64,
    temp: Option<Arc<temp_store::SessionTempStore>>,
    temp_ids: Arc<temp_store::TempIds>,
    settings: SessionSettings,
    last_exec_stats: ExecutionStats,
    view_boundaries: bool,
    user: Option<NamedUser>,
    last_original_error: Arc<LastOriginalError>,
    cancel: Option<CancelToken>,
    allowed: AllowedKinds,
    kept_plans: KeptPlans,
}

impl SqlSession {
    pub fn new(db: Arc<Database>) -> Self {
        static NEXT_SESSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let settings = SessionSettings::new(&db.config().exec);
        Self {
            db,
            active_txn: None,
            session_id: NEXT_SESSION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            temp: None,
            temp_ids: Arc::default(),
            settings,
            last_exec_stats: ExecutionStats::default(),
            view_boundaries: false,
            user: None,
            last_original_error: Arc::default(),
            cancel: None,
            allowed: AllowedKinds::ALL,
            kept_plans: KeptPlans::default(),
        }
    }

    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn in_transaction(&self) -> bool {
        self.active_txn.is_some()
    }

    /// The latest commit that the open transaction sees, besides its own changes. `None` outside
    /// of a transaction, where every statement reads at a commit of its own.
    ///
    /// A query in the transaction and all changes of a [view reader](Self::open_view_cdc_reader)
    /// with a later `commit_ts` together are the current state.
    pub fn read_ts(&self) -> Option<u64> {
        self.active_txn.as_ref().map(|txn| txn.read_ts())
    }

    #[cfg(test)]
    pub(crate) fn active_txn_mut(&mut self) -> Option<&mut OwnedTransaction> {
        self.active_txn.as_mut()
    }

    /// Run all following calls with the rights of this [user](Database::change_rights). `None` lifts
    /// every restriction.
    ///
    /// The user belongs to each call and not to the transaction, so this may be called while one is
    /// open. If the user does not exist, this fails with [`Error::UserNotFound`] and the session
    /// keeps its user. If the user is dropped later, every further call fails with that error.
    ///
    /// **Only SQL is restricted.** Methods such as [`Self::db`], [`Self::set_setting`] and
    /// [`Self::last_exec_stats`] are for the host and stay as they are.
    pub fn set_user(&mut self, user: Option<&str>) -> Result<()> {
        let find = |name| NamedUser::find(&self.db, name);
        self.user = user.map(find).transpose()?;
        Ok(())
    }

    /// Allow only these kinds of statements from now on, for example those that an app may use
    /// itself. A new session allows [all of them](StatementKind::ALL).
    ///
    /// Another statement fails with [`Error::StatementNotAllowed`] before it does anything, and an
    /// open transaction goes on. This applies to [`Self::prepare`], to every statement of
    /// [`Self::execute_batch`] when its turn comes, and again when a prepared statement or a stream
    /// starts. [`Self::apply_zset`] and [`Self::check_zset`] need [`StatementKind::Write`], and
    /// [`Self::open_view_cdc_reader_with_snapshot`] needs [`StatementKind::Query`]. A stream or a
    /// reader that is already open goes on.
    ///
    /// Within the allowed kinds, a [user](Self::set_user) still needs the rights.
    pub fn set_allowed(&mut self, kinds: &[StatementKind]) {
        self.allowed = AllowedKinds::new(kinds);
    }

    /// The user that calls run as, if they are restricted.
    pub fn user(&self) -> Option<&str> {
        self.user.as_ref().map(|user| user.name.as_str())
    }

    /// The error behind the last one that this session or one of its streams returned while it had
    /// a user. Cleared at the start of every subsequent user-scoped call or stream pull, so it
    /// is `Some` only when the immediately preceding user-scoped operation failed. It can name
    /// what the user must not know, so it is only for the log of the host.
    pub fn last_original_error(&self) -> Option<Arc<Error>> {
        self.last_original_error.get()
    }

    fn clear_last_original_error(&self) {
        if self.user.is_some() {
            self.last_original_error.clear();
        }
    }

    /// The rights at the start of a call, or `None` without a user.
    fn rights(&self) -> Result<Option<(UserId, Arc<Rights>)>> {
        let Some(user) = &self.user else {
            return Ok(None);
        };
        Ok(Some((user.id, user.rights(&self.db)?)))
    }

    fn errors(&self, call: Call) -> Option<UserErrors> {
        self.user.as_ref().map(|user| UserErrors {
            user: user.id,
            last: Arc::clone(&self.last_original_error),
            call,
            written: None,
        })
    }

    /// What a public method returns: an error that a user may see. Every method that runs or
    /// prepares SQL or applies a delta ends here.
    fn returned<T>(&self, result: Result<T>, call: Call) -> Result<T> {
        match self.errors(call) {
            Some(errors) if result.is_err() => errors.convert(&self.db, result),
            _ => result,
        }
    }

    /// Make all following calls of this session end soon after [`CancelToken::cancel`], also
    /// [`Self::prepare`], [`Self::apply_zset`] and the streams that they open. `None` takes the
    /// token away.
    ///
    /// A call that ends for this reason fails with [`Error::Cancelled`] and has changed nothing. A
    /// token stays cancelled, so every later call fails as well until the session gets a new one.
    ///
    /// An open transaction goes on as after any other error: if the statement had already changed
    /// rows, only `ROLLBACK` is left, otherwise the transaction can be used further. Two statements
    /// are different:
    /// - `ROLLBACK` ignores the token.
    /// - `COMMIT` ends the transaction in any case. If it is cancelled, everything is rolled back.
    ///   Once the commit is being written to the log it can no longer be cancelled, and succeeds.
    ///
    /// Waiting for a lock or for the disk is not cut short, nor is undoing the rows that a statement
    /// has already written. See `docs/RUST_API.md` for what bounds them.
    pub fn set_cancel_token(&mut self, token: Option<CancelToken>) {
        self.cancel = token;
    }

    /// Run a call of this session, or a part of one, so that its token can cancel it.
    fn cancellable<T>(token: Option<&CancelToken>, work: impl FnOnce() -> Result<T>) -> Result<T> {
        stop::cancellable(token.map(CancelToken::cancellation), work)
    }

    /// Set a session-level runtime configuration setting by name.
    pub fn set_setting(&mut self, name: &str, value: Value) -> Result<()> {
        self.settings.set_by_name(name, value)
    }

    /// Read the effective value of a session runtime configuration setting by name.
    pub fn setting(&self, name: &str) -> Result<Value> {
        self.settings.get_by_name(name)
    }

    /// Borrow the session's runtime settings table.
    pub fn settings(&self) -> &SessionSettings {
        &self.settings
    }

    /// Execution telemetry collected from the most recent materialized statement executed via
    /// [`Self::execute`], [`Self::execute_params`], [`Self::execute_prepared`], or
    /// [`Self::execute_batch`]. Streaming queries report telemetry via [`SqlBatchStream::stats`].
    pub fn last_exec_stats(&self) -> ExecutionStats {
        self.last_exec_stats
    }

    /// Parse, bind, plan, and execute a single SQL statement.
    ///
    /// The session keeps the plans of the last 64 queries and changes of rows. The same text only runs
    /// with a kept one if planning it again would lead to the same objects.
    pub fn execute(&mut self, sql: &str) -> Result<SqlResult> {
        self.execute_params(sql, &[])
    }

    /// Parse, bind, plan, and execute a single SQL statement with positional parameters (`$1`, `$2`, ...).
    pub fn execute_params(&mut self, sql: &str, params: &[Value]) -> Result<SqlResult> {
        let prepared = self.statement_for(sql, params)?;
        self.execute_prepared(&prepared, params)
    }

    /// Execute a read-only SQL query and return a lazy vectorized [`SqlBatchStream`].
    ///
    /// The stream holds an MVCC read snapshot for its whole lifetime: on autocommit it owns a
    /// [`ReadOnlyGuard`] that keeps a transaction in the active set, so `oldest_active_read_ts()`
    /// stays pinned and GC cannot advance past it. Consequently a concurrent `DROP TABLE` /
    /// `DROP INDEX` from any session fails with `"cannot drop table ... while transactions are
    /// active"`, and `vacuum()` reclaims nothing, until the stream is fully consumed, cancelled
    /// via [`SqlBatchStream::cancel`] / [`CancelToken::cancel`], or dropped. Streams are meant to
    /// be drained promptly; do not park a half-consumed one across unrelated work.
    pub fn execute_stream(&self, sql: &str) -> Result<SqlBatchStream<'_>> {
        self.execute_stream_params(sql, &[])
    }

    /// Execute a parameterized read-only SQL query and return a lazy vectorized [`SqlBatchStream`].
    ///
    /// Pins the MVCC GC horizon exactly like [`Self::execute_stream`].
    pub fn execute_stream_params(&self, sql: &str, params: &[Value]) -> Result<SqlBatchStream<'_>> {
        self.execute_stream_params_with_token(sql, params, CancelToken::new())
    }

    /// Like [`Self::execute_stream_params`], but driven by a caller-supplied [`CancelToken`].
    ///
    /// Because the token is supplied before planning, it also covers the eager upstream-breaker
    /// phase (sorts, hash builds, spooled CTEs) that runs to completion inside this call: a token
    /// cancelled beforehand, or concurrently from another thread, makes the call fail with
    /// [`Error::Cancelled`] instead of running the breakers out. Pins the MVCC GC horizon exactly
    /// like [`Self::execute_stream`].
    pub fn execute_stream_params_with_token(
        &self,
        sql: &str,
        params: &[Value],
        cancel: CancelToken,
    ) -> Result<SqlBatchStream<'_>> {
        let prepared = self.statement_for(sql, params)?;
        self.execute_prepared_stream_with_token(&prepared, params, cancel)
    }

    /// Execute one or more semicolon-separated SQL statements sequentially, returning all results.
    pub fn execute_batch(&mut self, sql: &str) -> Result<Vec<SqlResult>> {
        self.clear_last_original_error();
        let stmts = Self::cancellable(self.cancel.as_ref(), || {
            self.rights()?;
            crate::sql::binder::parse_sql_statements(sql)
        });
        let stmts = self.returned(stmts, Call::Statement)?;
        let mut results = Vec::with_capacity(stmts.len());
        for s in stmts {
            results.push(self.execute(&s)?);
        }
        Ok(results)
    }

    /// Parse, bind, optimize, and plan a SQL statement once for repeated zero-replan execution.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement> {
        self.prepare_mode(sql, true, None)
    }

    /// Internal testing hook: parse, bind, and plan a SQL statement using only decorrelation
    /// (no rewrite/join-order optimizations), for equivalence testing against [`Self::prepare`].
    #[doc(hidden)]
    pub fn prepare_unoptimized(&self, sql: &str) -> Result<PreparedStatement> {
        self.prepare_mode(sql, false, None)
    }

    /// Internal testing hook: a statement with the plan that [`Self::execute_params`] would use for
    /// these parameters. It can be executed with others too.
    #[doc(hidden)]
    pub fn prepare_for_values(&self, sql: &str, params: &[Value]) -> Result<PreparedStatement> {
        self.prepare_mode(sql, true, Some(params))
    }

    /// Internal testing hook: prepare later statements as if every ordinary view hid rows from
    /// them, so that a condition outside the view never fails because of a row that the view
    /// removes.
    #[doc(hidden)]
    pub fn set_view_boundaries(&mut self, on: bool) {
        self.view_boundaries = on;
    }

    /// With `params`, the plan is made for these values, but is right for all others.
    fn prepare_mode(
        &self,
        sql: &str,
        optimize: bool,
        params: Option<&[Value]>,
    ) -> Result<PreparedStatement> {
        let known = params.map_or(KnownValues::None, KnownValues::All);
        self.clear_last_original_error();
        let reads_views = Cell::new(false);
        let statement = Self::cancellable(self.cancel.as_ref(), || {
            self.prepare_inner(sql, optimize, known, &reads_views)
        });
        // Planning only starts once `reads_views` is set.
        let call = match reads_views.get() {
            true => Call::StatementWithViews,
            false => Call::Binding,
        };
        let statement = statement.map(|planned| PreparedStatement::new(sql, optimize, planned));
        self.returned(statement, call)
    }

    /// The temporary tables that a statement can name. Users have none.
    fn visible_temp(&self) -> Option<&Arc<temp_store::SessionTempStore>> {
        self.temp.as_ref().filter(|_| self.user.is_none())
    }

    /// Sets `reads_views` once the statement is bound and contains the definition of a view, about
    /// which planning can fail.
    fn prepare_inner(
        &self,
        sql: &str,
        optimize: bool,
        known: KnownValues<'_>,
        reads_views: &Cell<bool>,
    ) -> Result<PlannedStatement> {
        let rights = self.rights()?;
        let caller = rights.as_ref().map(caller);
        let answers = stats::PlanAnswers::new(known);
        let catalog = temp_store::SessionCatalog {
            db: &self.db,
            temp: self.visible_temp().map(Arc::as_ref),
            multiway_join: self.settings.multiway_join(),
            view_boundaries: self.view_boundaries || caller.is_some(),
            caller,
            allowed: self.allowed,
            read_ts: self.active_txn.as_ref().map(|txn| txn.read_ts()),
            answers: Some(&answers),
        };
        let prepare = || {
            let bound = binder::parse_session(&catalog, sql);
            if !matches!(
                bound,
                Ok(BoundStatement::CommitTxn | BoundStatement::RollbackTxn)
            ) {
                stop::check()?;
            }
            let bound = bound?;
            // The binder has already looked at the syntax.
            self.allowed.check(bound.kind())?;
            reads_views.set(bound.query_bindings().is_some_and(|b| !b.views.is_empty()));
            plan_statement(&catalog, bound, optimize)
        };
        let (statement, creators) =
            recording_creators(|| crate::stack::preparing(self.db.memory_manager(), prepare));
        let mut statement = statement?;
        // Streams borrow the session, so only permanent stamps can change mid-stream.
        statement.temp_schema_stamps = statement
            .schema_stamps
            .extract_if(.., |(id, _)| id.is_temp())
            .collect();
        statement.index_stamps.retain(|(id, _)| !id.is_temp());
        if statement.plan.depends_on_indexes() {
            statement.reads = answers.reads();
            statement.view_reads = answers.view_reads(&statement.view_stamps);
            // An index that is newer than the snapshot was not unique for this plan.
            let indexes = statement.reads.iter().flat_map(|read| &read.indexes);
            let read_ts = catalog.read_ts.unwrap_or(u64::MAX);
            statement.unique_from = self.db.unique_from(indexes).min(read_ts);
        }
        statement.name_stamps = statement
            .plan
            .resolved_names()
            .into_iter()
            .map(|(name, index)| NameStamp {
                name: name.into(),
                index,
                temp: self.resolves_to_temp(name, index),
            })
            .collect();
        if !statement.temp_schema_stamps.is_empty() || statement.name_stamps.iter().any(|n| n.temp)
        {
            statement.session_id = Some(self.session_id);
        }
        statement.database = Some(Arc::downgrade(&self.db));
        statement.rights = caller.map(|caller| caller.stamp());
        statement.creators = creators;
        statement.plan_settings_stamp = self.settings.plan_settings_stamp();
        Ok(statement)
    }

    fn resolves_to_temp(&self, name: &str, index: bool) -> bool {
        self.visible_temp().is_some_and(|t| {
            if index {
                t.named_index(name).is_some()
            } else {
                t.id(name).is_some()
            }
        })
    }

    /// The catalog stamps `stmt` was planned against, in the form the stream keeps for its
    /// per-batch re-check.
    fn stamps_of(stmt: &PlannedStatement) -> PreparedStamps {
        let mut stamps = PreparedStamps::new(
            stmt.schema_stamps.clone(),
            stmt.view_stamps.clone(),
            stmt.ordinary_stamps.clone(),
            stmt.index_stamps.clone(),
        );
        stamps.functions.clone_from(&stmt.function_stamps);
        stamps.single_native_call = stmt.single_native_call();
        stamps.rights = stmt.rights;
        stamps.creators.clone_from(&stmt.creators);
        stamps
    }

    /// Everything except the indexes, which [`Self::current_plan`] looks at.
    fn validate_prepared(&self, stmt: &PlannedStatement, caller: Option<Caller<'_>>) -> Result<()> {
        // First, because the plan may contain what somebody else must not see.
        if stmt.rights != caller.map(|caller| caller.stamp()) {
            return Err(Error::RightsChanged("the prepared statement".into()));
        }
        if !self.db.rights().are_unchanged(&stmt.creators) {
            return Err(Error::RightsChanged(
                "a view in the prepared statement".into(),
            ));
        }
        if stmt
            .database
            .as_ref()
            .is_some_and(|db| db.as_ptr() != Arc::as_ptr(&self.db))
        {
            return Err(Error::SqlExec(
                "prepared statement belongs to a different database handle".into(),
            ));
        }
        if stmt.plan_settings_stamp != self.settings.plan_settings_stamp() {
            return Err(Error::StatementInvalidated(
                "planner-affecting session settings changed".into(),
            ));
        }
        if let Some(owner) = stmt.session_id {
            if owner != self.session_id {
                return Err(Error::SqlExec(
                    "prepared statement belongs to a different session".into(),
                ));
            }
            let invalid = || Error::StatementInvalidated("temporary schema changed".into());
            let t = self.temp.as_ref().ok_or_else(invalid)?;
            for &(id, version) in &stmt.temp_schema_stamps {
                if t.table(id)
                    .map_err(|_| invalid())?
                    .schema
                    .read()
                    .unwrap()
                    .version
                    != version
                {
                    return Err(invalid());
                }
            }
        }
        for stamp in &stmt.name_stamps {
            if self.resolves_to_temp(&stamp.name, stamp.index) != stamp.temp {
                let now = if stamp.temp { "permanent" } else { "temporary" };
                return Err(Error::StatementInvalidated(format!(
                    "'{}' now names a {now} object",
                    stamp.name
                )));
            }
        }
        if let Some(t) = self.visible_temp() {
            for &(id, _) in &stmt.schema_stamps {
                if !stmt.ordinary_stamps.is_empty() && !stmt.direct_tables.contains(&id) {
                    continue;
                }
                if self
                    .db
                    .get_table_handle(id)
                    .is_ok_and(|table| t.id(&table.schema.read().unwrap().name).is_some())
                {
                    return Err(Error::StatementInvalidated(
                        "temporary table shadows a relation".into(),
                    ));
                }
            }
            if stmt
                .view_stamps
                .iter()
                .any(|(name, _)| t.id(name).is_some())
                || stmt
                    .ordinary_stamps
                    .iter()
                    .any(|(name, _)| t.id(name).is_some())
            {
                return Err(Error::StatementInvalidated(
                    "temporary table shadows a view".into(),
                ));
            }
        }
        self.db.validate_trigger_stamps(&stmt.trigger_stamps)?;
        // Validated in place: this runs on every execution, so it must not clone the stamps.
        validate_stamps(
            &self.db,
            &stmt.schema_stamps,
            &stmt.view_stamps,
            &stmt.ordinary_stamps,
            &[],
            &stmt.function_stamps,
        )
    }

    /// Execute a previously prepared statement with positional parameters (`$1`, `$2`, ...).
    /// Fails if a referenced table's schema changed, or a referenced table or view was dropped.
    pub fn execute_prepared(
        &mut self,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Result<SqlResult> {
        self.clear_last_original_error();
        let planned = stmt.planned();
        let committing = Cell::new(false);
        let token = self.cancel.clone();
        let result = Self::cancellable(token.as_ref(), || {
            if !matches!(
                *planned.plan,
                PhysicalPlan::CommitTxn | PhysicalPlan::RollbackTxn
            ) {
                stop::check()?;
            }
            self.execute_prepared_inner(stmt, params, &committing)
        });
        // A commit updates the views of everybody, so its errors can come from any of them.
        let call = Call::statement(planned.reads_ordinary_views() || committing.get());
        match self.errors(call) {
            Some(errors) if result.is_err() => {
                let written = planned.plan.written().cloned();
                UserErrors { written, ..errors }.convert(&self.db, result)
            }
            _ => result,
        }
    }

    fn execute_prepared_inner(
        &mut self,
        stmt: &PreparedStatement,
        params: &[Value],
        committing: &Cell<bool>,
    ) -> Result<SqlResult> {
        loop {
            let outdated = Cell::new(false);
            let result = self.execute_current_plan(stmt, params, committing, &outdated);
            if !outdated.get() {
                return result;
            }
        }
    }

    /// Sets `outdated` if an index was created or dropped after the plan was chosen, and nothing has
    /// been executed because of that.
    fn execute_current_plan(
        &mut self,
        stmt: &PreparedStatement,
        params: &[Value],
        committing: &Cell<bool>,
        outdated: &Cell<bool>,
    ) -> Result<SqlResult> {
        self.allowed.check(stmt.kind())?;
        let rights = self.rights()?;
        let caller = rights.as_ref().map(caller);
        let stmt = &*self.plan_for(stmt, params, caller)?;
        let _calls = stmt.start_functions(&self.db);
        let memory = self
            .settings
            .effective_memory_manager(self.db.memory_manager(), &self.db.config().exec);
        if self.temp.is_none()
            && matches!(
                *stmt.plan,
                PhysicalPlan::CreateTable {
                    temporary: Some(_),
                    ..
                } | PhysicalPlan::CreateTableAs {
                    temporary: Some(_),
                    ..
                }
            )
        {
            self.temp = Some(temp_store::SessionTempStore::new(
                &self.db,
                self.session_id,
                Arc::clone(&self.temp_ids),
            )?);
        }
        if let Some(txn) = &mut self.active_txn {
            txn.attach_temp(self.temp.as_ref());
        }
        let uses = self.use_views(stmt)?;
        let result = crate::stack::charging(Some(memory), || {
            execute_session_plan(
                &self.db,
                self.temp.as_ref(),
                caller,
                &mut self.active_txn,
                &mut self.settings,
                &stmt.plan,
                params,
                &mut self.last_exec_stats,
                Execution {
                    reads: &stmt.reads,
                    committing,
                    outdated,
                },
            )
        });
        if let Err(err) = &result {
            uses.discard();
            self.note_dropped_index(err, stmt, outdated);
        }
        if self.active_txn.is_none() && self.temp.as_ref().is_some_and(|s| s.is_empty()) {
            self.temp = None;
        }
        // Rows that were read before a right was revoked are not returned after that. A write that
        // is running finishes.
        if result.is_ok() && stmt.plan.is_query() {
            self.check_still_readable(stmt)?;
        }
        result
    }

    /// An index can also be dropped after the snapshot was taken. A statement that has not opened the
    /// index by then cannot do so, and has to be planned again. An autocommit write that failed was
    /// undone, but one in a transaction may have changed rows.
    fn note_dropped_index(&self, err: &Error, stmt: &PlannedStatement, outdated: &Cell<bool>) {
        let can_repeat =
            stmt.plan.is_query() || stmt.kind == StatementKind::Write && self.active_txn.is_none();
        if matches!(err, Error::IndexIdNotFound(_))
            && can_repeat
            && prepared::has_lost_index(&self.db, self.temp.as_deref(), &stmt.reads)
        {
            outdated.set(true);
        }
    }

    fn check_still_readable(&self, stmt: &PlannedStatement) -> Result<()> {
        let stamps = stmt.rights.iter().chain(&stmt.creators);
        if !self.db.rights().are_unchanged(stamps) {
            return Err(Error::RightsChanged("the statement".into()));
        }
        let mut views = stmt.view_stamps.iter();
        views.try_for_each(|(name, id)| self.db.check_view_not_revoked(name, *id))
    }

    /// Execute a previously prepared read-only statement as a lazy vectorized [`SqlBatchStream`].
    ///
    /// Pins the MVCC GC horizon exactly like [`Self::execute_stream`].
    pub fn execute_prepared_stream(
        &self,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Result<SqlBatchStream<'_>> {
        self.execute_prepared_stream_with_token(stmt, params, CancelToken::new())
    }

    /// Like [`Self::execute_prepared_stream`], but driven by a caller-supplied [`CancelToken`],
    /// which also covers the eager upstream-breaker phase run inside this call (see
    /// [`Self::execute_stream_params_with_token`]). Pins the MVCC GC horizon exactly like
    /// [`Self::execute_stream`].
    pub fn execute_prepared_stream_with_token(
        &self,
        stmt: &PreparedStatement,
        params: &[Value],
        cancel: CancelToken,
    ) -> Result<SqlBatchStream<'_>> {
        self.clear_last_original_error();
        let stream = Self::cancellable(self.cancel.as_ref(), || {
            stop::check()?;
            loop {
                let outdated = Cell::new(false);
                let stream = self.open_stream(stmt, params, cancel.clone(), &outdated);
                if !outdated.get() {
                    return stream;
                }
            }
        });
        let reads_views = stmt.planned().reads_ordinary_views();
        self.returned(stream, Call::statement(reads_views))
    }

    /// Sets `outdated` like [`Self::execute_current_plan`].
    fn open_stream(
        &self,
        stmt: &PreparedStatement,
        params: &[Value],
        cancel: CancelToken,
        outdated: &Cell<bool>,
    ) -> Result<SqlBatchStream<'_>> {
        self.allowed.check(stmt.kind())?;
        let rights = self.rights()?;
        let caller = rights.as_ref().map(caller);
        let stmt = &*self.plan_for(stmt, params, caller)?;
        let _calls = stmt.start_functions(&self.db);
        let memory = self
            .settings
            .effective_memory_manager(self.db.memory_manager(), &self.db.config().exec);
        let uses = self.use_views(stmt)?;
        let stream = crate::stack::charging(Some(memory), || {
            execute_session_stream(
                &self.db,
                self.temp.as_ref(),
                caller,
                &self.active_txn,
                &self.settings,
                &stmt.plan,
                Self::stamps_of(stmt),
                params,
                cancel,
                Execution {
                    reads: &stmt.reads,
                    committing: &Cell::new(false),
                    outdated,
                },
            )
        });
        match stream {
            Ok(mut stream) => {
                stream.view_uses = uses;
                stream.user = self.errors(Call::statement(stmt.reads_ordinary_views()));
                Ok(stream)
            }
            Err(err) => {
                uses.discard();
                self.note_dropped_index(&err, stmt, outdated);
                Err(err)
            }
        }
    }

    /// Create an in-memory materialized view whose `sql_query` uses positional parameters
    /// (`$1`, `$2`, ...) bound directly from `params` without formatting values into SQL text.
    ///
    /// Enforces [`StatementKind::Schema`], the session's [`CancelToken`], and the active user's
    /// `CREATE VIEW` and table/column/row `SELECT` rights just like SQL
    /// `CREATE MATERIALIZED VIEW ... IN MEMORY`. `sql_query` must be a single query (`SELECT` /
    /// `WITH` / `VALUES`), and cannot run inside an open transaction.
    pub fn create_in_memory_view_params(
        &self,
        name: &str,
        sql_query: &str,
        params: &[Value],
        options: InMemoryViewOptions,
    ) -> Result<()> {
        self.clear_last_original_error();
        let call = Cell::new(Call::Binding);
        let result = Self::cancellable(self.cancel.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Schema)?;
            if self.active_txn.is_some() {
                return Err(Error::SqlExec(
                    "CREATE MATERIALIZED VIEW cannot run inside a transaction".into(),
                ));
            }
            let rights = self.rights()?;
            let caller = rights.as_ref().map(caller);
            if let Some(caller) = &caller {
                caller.check_create_view()?;
            }
            let catalog = temp_store::SessionCatalog {
                db: &self.db,
                temp: self.visible_temp().map(Arc::as_ref),
                multiway_join: self.settings.multiway_join(),
                view_boundaries: self.view_boundaries || caller.is_some(),
                caller,
                allowed: self.allowed,
                read_ts: None,
                answers: None,
            };
            let query = crate::stack::preparing(self.db.memory_manager(), || {
                binder::bind_parameterized_values(&catalog, sql_query, params)
            })?;
            stop::check()?;
            call.set(Call::Statement);
            let view_options = ViewOptions::from(options);
            let sql_definition = sql_query.trim().trim_end_matches(';').trim().to_string();
            views::create_dbsp_materialized_view_with_params(
                &self.db,
                caller,
                name,
                sql_definition,
                &query,
                Some(params),
                view_options,
                false,
                None,
            )
        });
        self.returned(result, call.get())
    }

    /// Follow the materialized view `view`: its rows at one commit, and a reader for the changes of
    /// all commits after it.
    ///
    /// Without a user, this is like [`Database::open_view_cdc_reader_with_snapshot`]. A user may
    /// follow every view that another user created if it would have the same contents had it created
    /// the view itself. For this, it needs a `SELECT` right to each table and view that the view
    /// names, with **the same columns and the same text of the condition** as the creator. A right to
    /// the view itself is neither needed nor enough, and a view of the host is always refused.
    ///
    /// Once a change of rights has returned after which this is no longer true, the reader and all
    /// rows that were not read yet fail with [`Error::RightsChanged`]. The readers of others go on.
    /// If the rights of the creator change, the view is dropped and all of its readers fail.
    pub fn open_view_cdc_reader_with_snapshot(&self, view: &str) -> Result<(ViewReader, ViewRows)> {
        self.open_view_reader(|caller, errors| {
            view_reader::open_with_rows(&self.db, view, caller, errors)
        })
    }

    /// Follow the changes of the materialized view `view` by all commits after the
    /// [position](ViewReader::position) of the reader. The rights are those of
    /// [`Self::open_view_cdc_reader_with_snapshot`].
    ///
    /// This is the way to follow a view that was created with `contents = none`. Its rows come from
    /// an ordinary query:
    /// 1. Open the reader.
    /// 2. Begin a transaction and run the query of the view, or a part of it. The transaction never
    ///    reads at a commit before the position. It reads at the one that
    ///    [`Database::latest_commit_ts`] returns, if this is the same before and after `BEGIN`.
    ///    Otherwise, begin again.
    /// 3. Ignore all changes with a `commit_ts` up to that. The later ones belong on top of the rows.
    ///
    /// Once `latest_commit_ts` has returned a commit, [`ViewReader::next_batch`] finds all changes
    /// up to it. This needs a `REFRESH SYNC` view.
    pub fn open_view_cdc_reader(&self, view: &str) -> Result<ViewReader> {
        self.open_view_reader(|caller, errors| view_reader::open(&self.db, view, caller, errors))
    }

    fn open_view_reader<T>(
        &self,
        open: impl FnOnce(Option<Caller<'_>>, Option<UserErrors>) -> Result<T>,
    ) -> Result<T> {
        self.clear_last_original_error();
        let opened = Self::cancellable(self.cancel.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Query)?;
            let rights = self.rights()?;
            open(rights.as_ref().map(caller), self.errors(Call::ViewReader))
        });
        self.returned(opened, Call::ViewReader)
    }

    /// Look up a single row of permanent table `table` by its primary key, enforcing the
    /// session user's `SELECT` column and row rights without SQL parsing or pipeline setup.
    ///
    /// Returns `Ok(Some(row))` with the readable columns of `table` in ascending table column
    /// order when a matching visible row exists, or `Ok(None)` when no matching row exists or
    /// the row is hidden by the user's `SELECT` condition. All primary key columns must be
    /// readable by the session user; otherwise this fails with [`Error::AccessDenied`].
    pub fn get_by_key(&self, table: &str, key: &[Value]) -> Result<Option<Vec<Value>>> {
        let mut rows = self.get_many_by_key(table, &[key])?;
        Ok(rows.pop().flatten())
    }

    /// Look up multiple rows of permanent table `table` by primary key under a single MVCC
    /// snapshot (the open transaction if any, or one autocommit read snapshot), returning
    /// results in the same positional order as `keys`.
    ///
    /// Enforces [`StatementKind::Query`], the session's [`CancelToken`], and the active user's
    /// `SELECT` table, column, and row rights identically to parameterized
    /// `SELECT <readable columns> FROM <table> WHERE <pk> = $1`, and re-checks the user's
    /// rights before returning so revoked rows are never exposed.
    pub fn get_many_by_key(
        &self,
        table: &str,
        keys: &[&[Value]],
    ) -> Result<Vec<Option<Vec<Value>>>> {
        self.clear_last_original_error();
        let result = Self::cancellable(self.cancel.as_ref(), || {
            self.get_many_by_key_inner(table, keys)
        });
        self.returned(result, Call::Statement)
    }

    fn get_many_by_key_inner(
        &self,
        table: &str,
        keys: &[&[Value]],
    ) -> Result<Vec<Option<Vec<Value>>>> {
        stop::check()?;
        self.allowed.check(StatementKind::Query)?;
        let rights = self.rights()?;
        let caller_ref = rights.as_ref().map(caller);
        let caller_stamp = caller_ref.map(|c| c.stamp());

        let (table_id, read_right) = match caller_ref {
            Some(c) => {
                let rr = c.read_right(&self.db, table)?;
                let RelationId::Table(table_id) = rr.relation else {
                    return Err(Error::SqlPlan(format!(
                        "'{table}' is not a permanent table"
                    )));
                };
                (table_id, Some(rr))
            }
            None => (self.db.table_id(table)?, None),
        };

        let mut owned_guard = None;
        let txn: &OwnedTransaction = match &self.active_txn {
            Some(txn) => {
                txn.ensure_active()?;
                txn
            }
            None => owned_guard
                .insert(ReadOnlyGuard::new(self.db.begin_owned_txn()))
                .txn()
                .expect("fresh ReadOnlyGuard holds transaction"),
        };

        let schema = self.db.table_schema(table_id)?;
        let indexes = self.db.list_indexes_at(table_id, txn.read_ts())?;
        let pk = indexes
            .iter()
            .find(|idx| idx.is_primary)
            .ok_or_else(|| Error::SqlPlan(format!("table '{table}' has no primary key")))?;

        if let Some(rr) = &read_right
            && !pk.column_indices.iter().all(|&col| rr.shows_column(col))
        {
            return Err(Error::AccessDenied {
                action: Action::Select.name().into(),
                relation: Some(table.into()),
            });
        }

        let (cond, readable_cols) = match &read_right {
            Some(rr) => {
                let col_metas: Vec<ColumnMeta> = schema
                    .columns
                    .iter()
                    .map(|c| ColumnMeta {
                        name: c.name.clone(),
                        data_type: c.data_type,
                        nullable: c.nullable,
                    })
                    .collect();
                let cond = row_condition(rr.right(), &col_metas)?;
                let readable: Vec<usize> = (0..schema.columns.len())
                    .filter(|&c| rr.shows_column(c))
                    .collect();
                (cond, readable)
            }
            None => (None, (0..schema.columns.len()).collect()),
        };

        let all_readable = readable_cols.len() == schema.columns.len();
        let (fetch_cols, pk_slots_in_fetch, needs_project) = if cond.is_some() || all_readable {
            let all: Vec<usize> = (0..schema.columns.len()).collect();
            (all, pk.column_indices.clone(), !all_readable)
        } else {
            let pk_slots = pk
                .column_indices
                .iter()
                .map(|col| {
                    readable_cols
                        .binary_search(col)
                        .expect("primary key column was checked readable")
                })
                .collect();
            (readable_cols.clone(), pk_slots, false)
        };

        let mut out = Vec::with_capacity(keys.len());
        let mut coerced = Vec::with_capacity(pk.column_indices.len());
        for key in keys {
            stop::check()?;
            if key.len() != pk.column_indices.len() {
                return Err(Error::SqlPlan(format!(
                    "table '{table}' primary key expects {} column(s), got {}",
                    pk.column_indices.len(),
                    key.len()
                )));
            }
            coerced.clear();
            let mut matchable = true;
            for (val, &col_idx) in key.iter().zip(&pk.column_indices) {
                match coerce_index_eq_value(val.clone(), schema.columns[col_idx].data_type)? {
                    Some(v) => {
                        if matchable {
                            coerced.push(v);
                        }
                    }
                    None => {
                        matchable = false;
                    }
                }
            }
            if !matchable {
                out.push(None);
                continue;
            }
            let encoded_key = encode_key_prefix(&coerced);
            let upper = prefix_successor(&encoded_key);
            let mut found = None;
            txn.index_scan_range(pk.index_id, &encoded_key, upper.as_deref(), |row_id| {
                stop::check()?;
                let row = txn.get_projected(table_id, row_id, Some(&fetch_cols))?;
                found = row.filter(|row| {
                    encode_row_key_prefix(&row.values, &pk_slots_in_fetch) == encoded_key
                });
                Ok(found.is_none())
            })?;
            let Some(row) = found else {
                out.push(None);
                continue;
            };
            if let Some(cond) = &cond
                && !eval_predicate(cond, &row.values, &[])?
            {
                out.push(None);
                continue;
            }
            let values = if needs_project {
                readable_cols
                    .iter()
                    .map(|&col| row.values[col].clone())
                    .collect()
            } else {
                row.values
            };
            out.push(Some(values));
        }

        if let Some(guard) = owned_guard {
            guard.finish()?;
        }
        if let Some(stamp) = caller_stamp
            && !self.db.rights().are_unchanged([&stamp])
        {
            return Err(Error::RightsChanged("the statement".into()));
        }
        Ok(out)
    }

    /// Resolve a permanent table or a view as a target for [`Self::apply_zset`] or
    /// [`Self::apply_zset_rows`].
    ///
    /// Without a user, this is [`Database::ingest_target`]. A user needs the `SELECT` right, and
    /// the target has only the columns and rows that it reads. They must include the primary key, or
    /// all columns of a unique index over `NOT NULL` columns, or else every column.
    ///
    /// The target belongs to the user. After a change of its rights, resolve it again.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget> {
        self.clear_last_original_error();
        // Until the rights are checked, an error can only be about the relation itself.
        let call = Cell::new(Call::Statement);
        let resolve = || {
            stop::check()?;
            let Some(rights) = self.rights()? else {
                return self.db.ingest_target(relation);
            };
            let access = caller(&rights).write(&self.db, relation)?;
            call.set(Call::Zset);
            let target = self.db.ingest_target_for(relation, &access);
            // About the relation that the user has named, so there is nothing to hide.
            if matches!(&target, Err(Error::ViewWithoutContents(view)) if view == relation) {
                call.set(Call::Statement);
            }
            target
        };
        let target = Self::cancellable(self.cancel.as_ref(), resolve);
        self.returned(target, call.get())
    }

    /// Returns `true` if `target` is still valid for this session's current database, active
    /// user (or host), open transaction snapshot (if any), schema, indexes, views, and rights.
    ///
    /// Callers caching [`IngestTarget`] across batches can check this cheaply and re-resolve via
    /// [`Self::ingest_target`] only when it returns `false`.
    pub fn is_ingest_target_valid(&self, target: &IngestTarget) -> bool {
        let Ok(rights) = self.rights() else {
            return false;
        };
        let caller_stamp = rights.as_ref().map(|r| caller(r).stamp());
        if target.stamp() != caller_stamp {
            return false;
        }
        let read_ts = self
            .active_txn
            .as_ref()
            .map_or(u64::MAX, |txn| txn.read_ts());
        target.is_valid_at(&self.db, read_ts)
    }

    /// [`OwnedTransaction::apply_zset`] in the open transaction of the session, or in one of its
    /// own.
    ///
    /// With a user, all targets must come from [`Self::ingest_target`] with the same user and
    /// rights, otherwise the call fails with [`Error::IngestTargetInvalid`]. Every row is checked:
    /// - A new row needs `INSERT`. Columns without this right must hold their defaults.
    /// - A retraction and an insertion with the same key need `UPDATE` for the columns that differ.
    ///   With another key, or if the target has none, they need `DELETE` and `INSERT`.
    /// - Old and new rows must meet the conditions of the action and of `SELECT`.
    ///
    /// If one row is not allowed, nothing is written and the call fails with
    /// [`Error::AccessDenied`].
    pub fn apply_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        self.clear_last_original_error();
        let token = self.cancel.clone();
        let result = Self::cancellable(token.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Write)?;
            self.apply_zset_inner(delta)
        });
        self.returned(result, Call::Zset)
    }

    fn apply_zset_inner(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        let context = self.apply_context()?;
        if let Some(txn) = &mut self.active_txn {
            return txn.apply_zset_with(delta, context);
        }
        let mut txn = self.db.begin_owned_txn();
        let counts = txn.apply_zset_with(delta, context)?;
        txn.commit()?;
        Ok(counts)
    }

    /// Everything that [`Self::apply_zset`] checks, with the same counts or errors, but without
    /// writing. Also accepts tables that a [subscription](crate::Subscription) owns, for a host that
    /// then makes the change at their source.
    ///
    /// It does not notice what only fails while writing or committing, such as a conflict with a
    /// transaction that is still open.
    pub fn check_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        self.clear_last_original_error();
        let result = Self::cancellable(self.cancel.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Write)?;
            self.check_zset_inner(delta)
        });
        self.returned(result, Call::Zset)
    }

    fn check_zset_inner(&self, delta: &[IngestDelta]) -> Result<IngestCounts> {
        let context = self.apply_context()?;
        if let Some(txn) = &self.active_txn {
            return txn.check_zset(delta, context);
        }
        let txn = self.db.begin_owned_txn();
        let counts = txn.check_zset(delta, context);
        txn.finish_readonly()?;
        counts
    }

    /// Like [`Self::apply_zset`], taking direct `(row, weight)` slices without constructing
    /// Arrow `RecordBatch`es.
    ///
    /// Enforces the exact same rights, conflict detection, `IngestConfig::max_rows_per_txn`,
    /// target freshness, and transaction semantics as [`Self::apply_zset`].
    pub fn apply_zset_rows(&mut self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        self.clear_last_original_error();
        let token = self.cancel.clone();
        let result = Self::cancellable(token.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Write)?;
            self.apply_zset_rows_inner(delta)
        });
        self.returned(result, Call::Zset)
    }

    fn apply_zset_rows_inner(&mut self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        let context = self.apply_context()?;
        if let Some(txn) = &mut self.active_txn {
            return txn.apply_zset_rows_with(delta, context);
        }
        let mut txn = self.db.begin_owned_txn();
        let counts = txn.apply_zset_rows_with(delta, context)?;
        txn.commit()?;
        Ok(counts)
    }

    /// Like [`Self::check_zset`], taking direct `(row, weight)` slices without constructing
    /// Arrow `RecordBatch`es.
    pub fn check_zset_rows(&self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        self.clear_last_original_error();
        let result = Self::cancellable(self.cancel.as_ref(), || {
            stop::check()?;
            self.allowed.check(StatementKind::Write)?;
            self.check_zset_rows_inner(delta)
        });
        self.returned(result, Call::Zset)
    }

    fn check_zset_rows_inner(&self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts> {
        let context = self.apply_context()?;
        if let Some(txn) = &self.active_txn {
            return txn.check_zset_rows_with(delta, context);
        }
        let txn = self.db.begin_owned_txn();
        let counts = txn.check_zset_rows_with(delta, context);
        txn.finish_readonly()?;
        counts
    }

    fn apply_context(&self) -> Result<ApplyContext> {
        let rights = self.rights()?;
        let base = &self.db.config().exec;
        Ok(ApplyContext {
            caller: rights.as_ref().map(|rights| caller(rights).stamp()),
            memory: (self.settings).effective_memory_manager(self.db.memory_manager(), base),
        })
    }

    fn use_views(&self, stmt: &PlannedStatement) -> Result<ViewUses> {
        if stmt.plan.uses_views() {
            self.db.use_views(&stmt.view_stamps)
        } else {
            Ok(ViewUses::default())
        }
    }
}

fn caller((user, rights): &(UserId, Arc<Rights>)) -> Caller<'_> {
    Caller {
        user: *user,
        rights,
    }
}

/// Format query columns and rows as a clean box-bordered ASCII table.
pub fn format_ascii_table(columns: &[ColumnMeta], rows: &[Vec<Value>]) -> String {
    if columns.is_empty() {
        return "(0 columns)".to_string();
    }
    let formatted_rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(format_value).collect())
        .collect();

    let mut widths: Vec<usize> = columns.iter().map(|c| c.name.len()).collect();
    for row in &formatted_rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.len());
            }
        }
    }

    let make_border = |widths: &[usize]| -> String {
        let mut line = String::from("+");
        for &w in widths {
            line.push_str(&"-".repeat(w + 2));
            line.push('+');
        }
        line
    };

    let border = make_border(&widths);
    let mut out = String::new();
    out.push_str(&border);
    out.push('\n');

    out.push('|');
    for (col, &w) in columns.iter().zip(&widths) {
        out.push(' ');
        out.push_str(&col.name);
        out.push_str(&" ".repeat(w - col.name.len() + 1));
        out.push('|');
    }
    out.push('\n');
    out.push_str(&border);
    out.push('\n');

    for row in &formatted_rows {
        out.push('|');
        for (cell, &w) in row.iter().zip(&widths) {
            out.push(' ');
            out.push_str(cell);
            out.push_str(&" ".repeat(w - cell.len() + 1));
            out.push('|');
        }
        out.push('\n');
    }

    out.push_str(&border);
    out.push_str(&format!("\n({} row(s))", rows.len()));
    out
}
