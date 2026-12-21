//! Synchronous OLTP-first SQL engine for `fdb` built on `sqlparser`.
//!
//! Pipeline: `sqlparser` AST -> [`binder`] -> [`planner`] (OLTP fast paths & vectorized push pipelines)
//! -> [`executor`] (direct `OwnedTransaction` & parallel vectorized Arrow PAX pipelines).

pub mod binder;
pub mod executor;
pub mod expr;
pub mod ir;
pub mod opt;
pub mod planner;
pub mod settings;
pub mod types;
pub mod views;

use std::sync::Arc;

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::ExecutionStats;
pub use crate::sql::executor::{CancelToken, ReadOnlyGuard, SqlBatchStream};
use crate::sql::executor::{PreparedStamps, execute_plan, execute_plan_stream, validate_stamps};
use crate::sql::planner::{PreparedStatement, plan_statement, plan_statement_unoptimized};
pub use crate::sql::settings::{SessionSettings, SettingKey};
use crate::sql::types::{ColumnMeta, format_value};
use crate::types::Value;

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
    settings: SessionSettings,
    last_exec_stats: ExecutionStats,
}

impl SqlSession {
    pub fn new(db: Arc<Database>) -> Self {
        let settings = SessionSettings::new(&db.config().exec);
        Self {
            db,
            active_txn: None,
            settings,
            last_exec_stats: ExecutionStats::default(),
        }
    }

    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn in_transaction(&self) -> bool {
        self.active_txn.is_some()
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
    pub fn execute(&mut self, sql: &str) -> Result<SqlResult> {
        self.execute_params(sql, &[])
    }

    /// Parse, bind, plan, and execute a single SQL statement with positional parameters (`$1`, `$2`, ...).
    pub fn execute_params(&mut self, sql: &str, params: &[Value]) -> Result<SqlResult> {
        let prepared = self.prepare(sql)?;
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
        let prepared = self.prepare(sql)?;
        self.execute_prepared_stream_with_token(&prepared, params, cancel)
    }

    /// Execute one or more semicolon-separated SQL statements sequentially, returning all results.
    pub fn execute_batch(&mut self, sql: &str) -> Result<Vec<SqlResult>> {
        let stmts = crate::sql::binder::parse_sql_statements(sql)?;
        let mut results = Vec::with_capacity(stmts.len());
        for s in stmts {
            results.push(self.execute(&s)?);
        }
        Ok(results)
    }

    /// Parse, bind, optimize, and plan a SQL statement once for repeated zero-replan execution.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement> {
        let mut statement = crate::stack::preparing(self.db.memory_manager(), || {
            let bound = crate::sql::binder::parse_and_bind(&self.db, sql)?;
            plan_statement(&self.db, bound)
        })?;
        statement.database = Some(Arc::downgrade(&self.db));
        statement.plan_settings_stamp = self.settings.plan_settings_stamp();
        Ok(statement)
    }

    /// Internal testing hook: parse, bind, and plan a SQL statement using only decorrelation
    /// (no rewrite/join-order optimizations), for equivalence testing against [`Self::prepare`].
    #[doc(hidden)]
    pub fn prepare_unoptimized(&self, sql: &str) -> Result<PreparedStatement> {
        let mut statement = crate::stack::preparing(self.db.memory_manager(), || {
            let bound = crate::sql::binder::parse_and_bind(&self.db, sql)?;
            plan_statement_unoptimized(&self.db, bound)
        })?;
        statement.database = Some(Arc::downgrade(&self.db));
        statement.plan_settings_stamp = self.settings.plan_settings_stamp();
        Ok(statement)
    }

    /// The catalog stamps `stmt` was planned against, in the form the stream keeps for its
    /// per-batch re-check.
    fn stamps_of(stmt: &PreparedStatement) -> PreparedStamps {
        PreparedStamps::new(
            stmt.schema_stamps.clone(),
            stmt.view_stamps.clone(),
            stmt.index_stamps.clone(),
        )
    }

    fn validate_prepared(&self, stmt: &PreparedStatement) -> Result<()> {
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
            return Err(Error::SqlExec(
                "prepared statement invalidated: planner-affecting session settings changed".into(),
            ));
        }
        // Validated in place: this runs on every execution, so it must not clone the stamps.
        validate_stamps(
            &self.db,
            &stmt.schema_stamps,
            &stmt.view_stamps,
            &stmt.index_stamps,
        )
    }

    /// Execute a previously prepared statement with positional parameters (`$1`, `$2`, ...).
    /// Fails if a referenced table's schema changed, or a referenced table or view was dropped.
    pub fn execute_prepared(
        &mut self,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Result<SqlResult> {
        self.validate_prepared(stmt)?;
        let memory = self
            .settings
            .effective_memory_manager(self.db.memory_manager(), &self.db.config().exec);
        crate::stack::charging(Some(memory), || {
            execute_plan(
                &self.db,
                &mut self.active_txn,
                &mut self.settings,
                &stmt.plan,
                params,
                &mut self.last_exec_stats,
            )
        })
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
        self.validate_prepared(stmt)?;
        let memory = self
            .settings
            .effective_memory_manager(self.db.memory_manager(), &self.db.config().exec);
        crate::stack::charging(Some(memory), || {
            execute_plan_stream(
                &self.db,
                &self.active_txn,
                &self.settings,
                &stmt.plan,
                Self::stamps_of(stmt),
                params,
                cancel,
            )
        })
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
