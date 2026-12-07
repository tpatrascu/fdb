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
pub mod types;
pub mod views;

use std::sync::Arc;

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::ExecutionStats;
pub use crate::sql::executor::{CancelToken, ReadOnlyGuard, SqlBatchStream};
use crate::sql::executor::{execute_plan, execute_plan_stream, prepared_view};
use crate::sql::planner::{PreparedStatement, plan_statement, plan_statement_unoptimized};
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
    last_exec_stats: ExecutionStats,
}

impl SqlSession {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            active_txn: None,
            last_exec_stats: ExecutionStats::default(),
        }
    }

    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn in_transaction(&self) -> bool {
        self.active_txn.is_some()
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
        let bound = crate::sql::binder::parse_and_bind(&self.db, sql)?;
        let mut statement = plan_statement(&self.db, bound)?;
        statement.database = Some(Arc::downgrade(&self.db));
        Ok(statement)
    }

    /// Internal testing hook: parse, bind, and plan a SQL statement using only decorrelation
    /// (no rewrite/join-order optimizations), for equivalence testing against [`Self::prepare`].
    #[doc(hidden)]
    pub fn prepare_unoptimized(&self, sql: &str) -> Result<PreparedStatement> {
        let bound = crate::sql::binder::parse_and_bind(&self.db, sql)?;
        let mut statement = plan_statement_unoptimized(&self.db, bound)?;
        statement.database = Some(Arc::downgrade(&self.db));
        Ok(statement)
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
        for &(tid, expected_ver) in &stmt.schema_stamps {
            let schema = self.db.table_schema(tid).map_err(|_| {
                Error::SqlExec(format!(
                    "prepared statement invalidated: table id {} no longer exists",
                    tid.0
                ))
            })?;
            if schema.version != expected_ver {
                return Err(Error::SqlExec(format!(
                    "prepared statement invalidated: schema of table '{}' changed (v{} -> v{})",
                    schema.name, expected_ver, schema.version
                )));
            }
        }
        for (name, registration_id) in &stmt.view_stamps {
            prepared_view(&self.db, name, *registration_id)?;
        }
        for &(iid, expected_tid) in &stmt.index_stamps {
            let def = self.db.index_def(iid).map_err(|_| {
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

    /// Execute a previously prepared statement with positional parameters (`$1`, `$2`, ...).
    /// Fails if a referenced table's schema changed, or a referenced table or view was dropped.
    pub fn execute_prepared(
        &mut self,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Result<SqlResult> {
        self.validate_prepared(stmt)?;
        execute_plan(
            &self.db,
            &mut self.active_txn,
            &stmt.plan,
            params,
            &mut self.last_exec_stats,
        )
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
        execute_plan_stream(&self.db, &self.active_txn, &stmt.plan, params, cancel)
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
