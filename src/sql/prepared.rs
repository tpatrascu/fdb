//! [`PreparedStatement`]: a statement with a plan that is made again when an index comes or goes.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, TryLockError};

use super::SqlSession;
use super::statement_plan::{PhysicalPlan, PlannedStatement};
use super::temp_store::SessionTempStore;
use crate::db::Database;
use crate::error::{Error, Result};
use crate::rights::Caller;
use crate::sql::binder::StatementKind;
use crate::types::{IndexId, TableId};

/// A statement that was planned by [`SqlSession::prepare`].
///
/// If an index of its tables is created or dropped, the next execution plans the statement again.
/// Clones share their plan, also between threads.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    sql: Arc<str>,
    optimize: bool,
    current: Arc<CurrentPlan>,
}

#[derive(Debug)]
struct CurrentPlan {
    plan: RwLock<Arc<PlannedStatement>>,
    /// Held while the statement is planned again.
    planning: Mutex<()>,
}

impl PreparedStatement {
    pub(super) fn new(sql: &str, optimize: bool, planned: PlannedStatement) -> Self {
        Self {
            sql: sql.into(),
            optimize,
            current: Arc::new(CurrentPlan {
                plan: RwLock::new(Arc::new(planned)),
                planning: Mutex::new(()),
            }),
        }
    }

    pub(crate) fn planned(&self) -> Arc<PlannedStatement> {
        let plan = self.current.plan.read();
        Arc::clone(&plan.unwrap_or_else(PoisonError::into_inner))
    }

    /// The current plan. The next execution may replace it.
    pub fn plan(&self) -> Arc<PhysicalPlan> {
        Arc::clone(&self.planned().plan)
    }

    /// What the statement does. `EXPLAIN` has the kind of the statement that it explains.
    pub fn kind(&self) -> StatementKind {
        self.planned().kind
    }

    /// The permanent indexes that the current plan reads.
    #[doc(hidden)]
    pub fn index_stamps(&self) -> Vec<(IndexId, TableId)> {
        self.planned().index_stamps.clone()
    }
}

/// A table that a plan was made for, with the indexes that it had then.
#[derive(Debug)]
pub(crate) struct TableRead {
    pub table_id: TableId,
    pub indexes: Vec<IndexId>,
    /// Goes up if the statement could not be planned again, and the plan can still be used.
    index_epoch: AtomicU64,
}

/// What became of the indexes that a plan was made with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexesNow {
    Same,
    /// There are others too. Contains the `index_epoch` of the table.
    More(u64),
    /// One was dropped. The plan may read it, or rely on it being unique.
    Missing,
}

impl TableRead {
    pub(crate) fn new(table_id: TableId, index_epoch: u64, indexes: Vec<IndexId>) -> Self {
        Self {
            table_id,
            indexes,
            index_epoch: AtomicU64::new(index_epoch),
        }
    }

    pub(crate) fn compare(&self, index_epoch: u64, exists: impl Fn(IndexId) -> bool) -> IndexesNow {
        if self.index_epoch.load(Ordering::Acquire) == index_epoch {
            IndexesNow::Same
        } else if self.indexes.iter().all(|&id| exists(id)) {
            IndexesNow::More(index_epoch)
        } else {
            IndexesNow::Missing
        }
    }

    fn now(&self, db: &Database, temp: Option<&SessionTempStore>) -> IndexesNow {
        match temp {
            Some(temp) if self.table_id.is_temp() => temp.indexes_since(self),
            _ => db.indexes_since(self),
        }
    }
}

/// Whether an index is gone that a plan for `reads` may read or rely on. Then its result could be
/// wrong. An index that is new does no harm.
pub(crate) fn has_lost_index(
    db: &Database,
    temp: Option<&SessionTempStore>,
    reads: &[TableRead],
) -> bool {
    (reads.iter()).any(|read| read.now(db, temp) == IndexesNow::Missing)
}

impl SqlSession {
    /// The plan to execute. If an index was created or dropped, the statement is planned again, and
    /// everybody who shares it gets the new plan.
    ///
    /// Only one thread plans. Others go on with the old plan, unless one of its indexes is gone.
    /// Changes of anything but indexes are errors, as the columns of the result could be different.
    pub(super) fn current_plan(
        &self,
        stmt: &PreparedStatement,
        caller: Option<Caller<'_>>,
    ) -> Result<Arc<PlannedStatement>> {
        let temp = self.temp.as_deref();
        loop {
            let planned = stmt.planned();
            self.validate_prepared(&planned, caller)?;
            if self.is_in_snapshot_before(planned.unique_from) {
                // The others still need the plan that relies on the index.
                return Ok(Arc::new(self.plan_again(stmt, &planned)?));
            }
            let is_current = |planned: &PlannedStatement| {
                let mut reads = planned.reads.iter();
                reads.all(|read| read.now(&self.db, temp) == IndexesNow::Same)
            };
            if is_current(&planned) {
                return Ok(planned);
            }
            let _planning = match stmt.current.planning.try_lock() {
                Ok(guard) => guard,
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(TryLockError::WouldBlock)
                    if !has_lost_index(&self.db, temp, &planned.reads) =>
                {
                    return Ok(planned);
                }
                Err(TryLockError::WouldBlock) => {
                    let planning = stmt.current.planning.lock();
                    planning.unwrap_or_else(PoisonError::into_inner)
                }
            };
            if !Arc::ptr_eq(&planned, &stmt.planned()) || is_current(&planned) {
                continue;
            }
            // Before planning, so that nothing that changes meanwhile is missed.
            let now: Vec<_> = (planned.reads.iter())
                .map(|read| read.now(&self.db, temp))
                .collect();
            let new = match self.plan_again(stmt, &planned) {
                Ok(new) => Arc::new(new),
                Err(Error::StatementInvalidated(_)) if !now.contains(&IndexesNow::Missing) => {
                    self.validate_now(&planned)?;
                    // Do not try it again before something else changes.
                    for (read, now) in planned.reads.iter().zip(now) {
                        if let IndexesNow::More(index_epoch) = now {
                            read.index_epoch.store(index_epoch, Ordering::Release);
                        }
                    }
                    return Ok(planned);
                }
                Err(err) => return Err(err),
            };
            // The plan of an older transaction is right for everybody, but may be a slow one.
            if !self.is_in_snapshot_before(self.db.unique_from()) {
                let plan = stmt.current.plan.write();
                *plan.unwrap_or_else(PoisonError::into_inner) = Arc::clone(&new);
            }
            return Ok(new);
        }
    }

    /// Whether the transaction of the session, if there is one, reads the state before a commit.
    fn is_in_snapshot_before(&self, commit_ts: u64) -> bool {
        (self.active_txn.as_ref()).is_some_and(|txn| txn.read_ts() < commit_ts)
    }

    /// Plan the statement in the current state of the database.
    ///
    /// If that is not possible, or if something else than an index has changed, the error is the one
    /// that executing the old plan would give. If there is none, it is `StatementInvalidated`.
    fn plan_again(
        &self,
        stmt: &PreparedStatement,
        old: &PlannedStatement,
    ) -> Result<PlannedStatement> {
        let reason = match self.prepare_inner(&stmt.sql, stmt.optimize, &Cell::new(false)) {
            Ok(new) if new.depends_on_same(old) => return Ok(new),
            Ok(_) => "something that it depends on was changed",
            Err(Error::Cancelled) => return Err(Error::Cancelled),
            Err(_) => "indexes changed, and it cannot be planned again",
        };
        self.validate_now(old)?;
        Err(Error::StatementInvalidated(reason.into()))
    }

    /// Validate the statement with the rights that the user has now.
    fn validate_now(&self, planned: &PlannedStatement) -> Result<()> {
        let rights = self.rights()?;
        self.validate_prepared(planned, rights.as_ref().map(super::caller))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbConfig;
    use crate::sql::CancelToken;
    use crate::types::Value;

    fn open(name: &str) -> (std::path::PathBuf, Arc<Database>) {
        let name = format!("fdb_replan_{name}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        (dir, db)
    }

    #[test]
    fn a_cancelled_planning_leaves_a_usable_statement() {
        let (dir, db) = open("cancelled");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT, v BIGINT);
             CREATE UNIQUE INDEX t_id ON t (id);
             INSERT INTO t SELECT g, g FROM generate_series(1, 1000) AS g",
        )
        .unwrap();
        let by_v = s.prepare("SELECT id FROM t WHERE v = $1").unwrap();
        let by_id = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
        s.execute_batch("CREATE INDEX t_v ON t (v); DROP INDEX t_id")
            .unwrap();
        let cancelled = CancelToken::new();
        cancelled.cancel();
        for stmt in [&by_v, &by_id] {
            let plan = stmt.plan();
            let result =
                SqlSession::cancellable(Some(&cancelled), || s.current_plan(stmt, None).map(drop));
            assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            assert!(Arc::ptr_eq(&plan, &stmt.plan()));
            s.execute_prepared(stmt, &[Value::Int64(5)]).unwrap();
            assert!(!Arc::ptr_eq(&plan, &stmt.plan()));
        }
        assert!(by_v.plan().explain().contains("t_v"));
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Others wait for a new plan only if they cannot use the old one.
    #[test]
    fn a_thread_uses_the_old_plan_while_another_one_plans() {
        let (dir, db) = open("busy");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch("CREATE TABLE t (id BIGINT, v BIGINT); INSERT INTO t VALUES (1, 5)")
            .unwrap();
        let stmt = s.prepare("SELECT id FROM t WHERE v = $1").unwrap();
        let old = stmt.plan();
        s.execute("CREATE INDEX t_v ON t (v)").unwrap();
        let planning = stmt.current.planning.lock().unwrap();
        s.execute_prepared(&stmt, &[Value::Int64(5)]).unwrap();
        assert!(Arc::ptr_eq(&old, &stmt.plan()));
        drop(planning);
        s.execute_prepared(&stmt, &[Value::Int64(5)]).unwrap();
        assert!(!Arc::ptr_eq(&old, &stmt.plan()));

        s.execute("DROP INDEX t_v").unwrap();
        let planning = stmt.current.planning.lock().unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                let mut other = SqlSession::new(Arc::clone(&db));
                other.execute_prepared(&stmt, &[Value::Int64(5)]).unwrap();
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!waiting.is_finished());
            drop(planning);
            waiting.join().unwrap();
        });
        assert!(!stmt.plan().explain().contains("t_v"));
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
