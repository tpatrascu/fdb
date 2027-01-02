//! [`PreparedStatement`]: a statement with a plan that is made again when an index comes or goes, or
//! when a table has become another one.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, TryLockError, Weak};
use std::time::Instant;

use super::SqlSession;
use super::statement_plan::{PhysicalPlan, PlannedStatement};
use super::stats::KnownValues;
use super::temp_store::{SessionCatalog, SessionTempStore};
use crate::db::{Database, EDITION_DELAY, FEW_ROWS, KeptSample};
use crate::error::{Error, Result};
use crate::exec::pipeline::table_func::known_rows;
use crate::rights::Caller;
use crate::sql::binder::{StatementKind, TableFuncKind};
use crate::sql::expr::BoundExpr;
use crate::sql::index_keys::IndexKeys;
use crate::sql::opt::sample::{SampledFilters, ScanFilters};
use crate::sql::opt::stats::IndexProbe;
use crate::types::{IndexId, TableId, Value};

/// A statement that was planned by [`SqlSession::prepare`].
///
/// If an index of its tables is created or dropped, the next execution plans the statement again. So
/// does one after a table has become much larger or smaller, or has other values.
///
/// A statement with a join can have up to four more plans, for parameters that match far more or fewer
/// rows than usual, and one for parameters that cannot be compared with the columns of its tables.
///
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

    /// The plans for parameters that match far more or fewer rows than the current one expects.
    #[doc(hidden)]
    pub fn plans_for_other_values(&self) -> Vec<Arc<PhysicalPlan>> {
        let planned = self.planned();
        let variants = planned.variants.for_values.read();
        let variants = variants.unwrap_or_else(PoisonError::into_inner);
        let plans = variants.iter().filter_map(|(_, planned)| planned.as_ref());
        plans.map(|planned| Arc::clone(&planned.plan)).collect()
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
///
/// The numbers of the [statistics](crate::db::TableStatistics) go up here too if the statement could
/// not be planned again, and the plan can still be used.
#[derive(Debug)]
pub(crate) struct TableRead {
    pub table_id: TableId,
    pub indexes: Vec<IndexId>,
    index_epoch: AtomicU64,
    /// `None` if other data would not change the plan.
    edition: Option<AtomicU64>,
}

/// What became of a table since a plan was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TableNow {
    Same,
    /// It has more indexes or other data, so another plan may be better. Contains the numbers of
    /// its statistics.
    Other {
        index_epoch: u64,
        edition: Option<u64>,
    },
    /// An index was dropped. The plan may read it, or rely on it being unique.
    IndexMissing,
}

impl TableRead {
    pub(crate) fn new(
        table_id: TableId,
        index_epoch: u64,
        edition: Option<u64>,
        indexes: Vec<IndexId>,
    ) -> Self {
        Self {
            table_id,
            indexes,
            index_epoch: AtomicU64::new(index_epoch),
            edition: edition.map(AtomicU64::new),
        }
    }

    pub(crate) fn compare(
        &self,
        index_epoch: u64,
        edition: impl FnOnce() -> u64,
        exists: impl Fn(IndexId) -> bool,
    ) -> TableNow {
        let has_same_indexes = self.index_epoch.load(Ordering::Acquire) == index_epoch;
        if !has_same_indexes && !self.indexes.iter().all(|&id| exists(id)) {
            return TableNow::IndexMissing;
        }
        let known = self.edition.as_ref().map(|e| e.load(Ordering::Acquire));
        let edition = known.map(|_| edition());
        if has_same_indexes && known == edition {
            return TableNow::Same;
        }
        TableNow::Other {
            index_epoch,
            edition,
        }
    }

    fn now(&self, db: &Database, temp: Option<&SessionTempStore>) -> TableNow {
        match temp {
            Some(temp) if self.table_id.is_temp() => temp.table_since(self),
            _ => db.table_since(self),
        }
    }

    /// Whether only the data has changed.
    fn has_same_indexes(&self, now: TableNow) -> bool {
        match now {
            TableNow::Same => true,
            TableNow::Other { index_epoch, .. } => {
                self.index_epoch.load(Ordering::Acquire) == index_epoch
            }
            TableNow::IndexMissing => false,
        }
    }

    /// Go on with the plan until something else changes.
    fn accept(&self, now: TableNow) {
        if let TableNow::Other {
            index_epoch,
            edition,
        } = now
        {
            self.index_epoch.store(index_epoch, Ordering::Release);
            if let (Some(known), Some(edition)) = (&self.edition, edition) {
                known.store(edition, Ordering::Release);
            }
        }
    }
}

/// A materialized view that a plan was made for, with the rows that it had then. A view has no
/// edition, because its rows are always known.
#[derive(Debug)]
pub(crate) struct ViewRead {
    name: String,
    registration_id: u64,
    /// The bits of an `f64`. Another number if the statement could not be planned again.
    rows: AtomicU64,
    /// When these rows were counted.
    since: Mutex<Instant>,
}

impl ViewRead {
    pub(crate) fn new(name: String, registration_id: u64, rows: f64) -> Self {
        Self {
            name,
            registration_id,
            rows: AtomicU64::new(rows.to_bits()),
            since: Mutex::new(Instant::now()),
        }
    }

    /// The rows that it has now, if another plan may be better. The same rule as for the edition of a
    /// table: twice as many at once, and half as many not too soon after the last plan.
    fn other_rows(&self, db: &Database) -> Option<f64> {
        let few = FEW_ROWS as f64;
        let now = db.rows_of_view(&self.name, self.registration_id)?;
        let then = f64::from_bits(self.rows.load(Ordering::Relaxed)).max(few);
        let has_grown = now >= then * 2.0;
        let has_shrunk = || now.max(few) * 2.0 <= then && self.since().elapsed() >= EDITION_DELAY;
        (has_grown || has_shrunk()).then_some(now)
    }

    /// Go on with the plan until the view has other rows than these.
    fn accept(&self, rows: f64) {
        self.rows.store(rows.to_bits(), Ordering::Relaxed);
        *self.since() = Instant::now();
    }

    fn since(&self) -> MutexGuard<'_, Instant> {
        self.since.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Something with parameters that decides how many rows a plan reads, and how many it expects.
#[derive(Debug)]
pub(crate) struct Probe {
    of: ProbeOf,
    matches: f64,
}

#[derive(Debug)]
enum ProbeOf {
    /// The entries of an index with this key.
    Key {
        index: IndexId,
        keys: IndexKeys<BoundExpr>,
    },
    /// The rows of a table that pass these filters, as far as its sample knows. No index has an answer.
    Filters {
        /// Gone when the table has a new one. Then the statement is planned again anyway.
        sample: Weak<KeptSample>,
        filters: SampledFilters,
        table: TableId,
        table_rows: f64,
        params: BTreeSet<usize>,
    },
    /// The rows of a table function, for each row of its input.
    TableFunc {
        kind: TableFuncKind,
        args: Vec<BoundExpr>,
    },
}

impl Probe {
    pub(crate) fn new(index: IndexId, key: &IndexProbe<'_>, matches: f64) -> Self {
        let keys = key.keys.clone();
        Self {
            of: ProbeOf::Key { index, keys },
            matches,
        }
    }

    /// For those of these filters that can be tried. `None` if there are none.
    pub(crate) fn of_filters(
        sample: &Arc<KeptSample>,
        scan: &ScanFilters<'_>,
        (table, table_rows): (TableId, f64),
        matches: f64,
    ) -> Option<Self> {
        let params = RefCell::new(BTreeSet::new());
        for filter in scan.filters {
            filter.with_params(&|index| {
                params.borrow_mut().insert(index);
                None
            });
        }
        let of = ProbeOf::Filters {
            filters: sample.compile_filters(scan)?,
            sample: Arc::downgrade(sample),
            table,
            table_rows,
            params: params.into_inner(),
        };
        Some(Self { of, matches })
    }

    /// For the rows of a table function, if its arguments need only parameters.
    pub(crate) fn of_table_func(kind: TableFuncKind, args: Vec<BoundExpr>, rows: f64) -> Self {
        Self {
            of: ProbeOf::TableFunc { kind, args },
            matches: rows,
        }
    }

    /// The positions of the parameters that the matches depend on.
    fn collect_params(&self, found: &mut BTreeSet<usize>) {
        match &self.of {
            ProbeOf::Key { keys, .. } => {
                keys.values().for_each(|value| value.collect_params(found));
            }
            ProbeOf::Filters { params, .. } => found.extend(params),
            ProbeOf::TableFunc { args, .. } => {
                args.iter().for_each(|arg| arg.collect_params(found));
            }
        }
    }

    /// How far the matches of these parameters are from the expected ones, in steps of 8 times as
    /// many. 0 if they are within a factor of 8, or if they are unknown.
    pub(super) fn steps(&self, catalog: &SessionCatalog<'_>, params: &[Value]) -> i8 {
        let few = FEW_ROWS as f64;
        let matches = match &self.of {
            ProbeOf::Key { index, keys } => catalog.matches_of_keys(*index, keys, params),
            ProbeOf::Filters {
                sample,
                filters,
                table,
                table_rows,
                ..
            } => sample.upgrade().and_then(|sample| {
                let next_row_id = catalog.next_row_id(*table)?;
                Some(sample.share_of(filters, params, next_row_id)? * table_rows)
            }),
            ProbeOf::TableFunc { kind, args } => known_rows(*kind, args, params),
        };
        match matches {
            Some(matches) => (matches.max(few) / self.matches.max(few)).log(8.0) as i8,
            None => 0,
        }
    }
}

/// The plans of a statement for parameters that match far more or fewer rows than usual, by the
/// [steps](Probe::steps) of its probes. `None` if the usual plan has to do.
///
/// They are part of that plan, so they are gone once another one replaces it.
#[derive(Debug, Default)]
pub(crate) struct Variants {
    for_values: RwLock<Vec<Variant>>,
    /// For parameters that the usual plan does not [fit](PlannedStatement::fits). Right for all.
    without_types: RwLock<Option<Arc<PlannedStatement>>>,
}

type Variant = (Vec<i8>, Option<Arc<PlannedStatement>>);

/// More would hardly be used, and each needs memory and time to plan.
const MAX_VARIANTS: usize = 4;

/// Whether an index is gone that a plan for `reads` may read or rely on. Then its result could be
/// wrong. An index that is new does no harm.
pub(crate) fn has_lost_index(
    db: &Database,
    temp: Option<&SessionTempStore>,
    reads: &[TableRead],
) -> bool {
    (reads.iter()).any(|read| read.now(db, temp) == TableNow::IndexMissing)
}

/// Moments at which a test can let something else happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Moment {
    /// The session may use the plans for other values.
    PlansForValues,
    /// The statement is about to be planned again.
    Planning,
}

#[cfg(test)]
type Action = (Moment, Box<dyn FnOnce() -> Result<()>>);

#[cfg(test)]
thread_local! {
    static NEXT: std::cell::RefCell<Option<Action>> = const { std::cell::RefCell::new(None) };
}

/// Runs what a test wants to happen at this moment in this thread, once. Only a test makes it fail.
#[inline]
fn reached(_moment: Moment) -> Result<()> {
    #[cfg(test)]
    {
        let action = NEXT.with_borrow_mut(|next| next.take_if(|(moment, _)| *moment == _moment));
        if let Some((_, action)) = action {
            return action();
        }
    }
    Ok(())
}

impl SqlSession {
    /// The plan to execute. If an index was created or dropped, or if a table has a new edition, the
    /// statement is planned again, and everybody who shares it gets the new plan.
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
                return Ok(Arc::new(self.plan_again(
                    stmt,
                    &planned,
                    KnownValues::None,
                )?));
            }
            if self.is_current(&planned) {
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
            if !Arc::ptr_eq(&planned, &stmt.planned()) || self.is_current(&planned) {
                continue;
            }
            // Before planning, so that nothing that changes meanwhile is missed.
            let now: Vec<_> = (planned.reads.iter())
                .map(|read| read.now(&self.db, temp))
                .collect();
            let views_now: Vec<_> = (planned.view_reads.iter())
                .map(|view| view.other_rows(&self.db))
                .collect();
            let only_data =
                (planned.reads.iter().zip(&now)).all(|(r, now)| r.has_same_indexes(*now));
            // The plan of an older transaction is right for everybody, but may be a slow one.
            let is_old = self.is_older_than_an_index(&planned.reads);
            if is_old && !now.contains(&TableNow::IndexMissing) {
                // Others will plan again. This one would do it for each execution.
                return Ok(planned);
            }
            let new = match self.plan_again(stmt, &planned, KnownValues::None) {
                Ok(new) => Arc::new(new),
                Err(Error::StatementInvalidated(_)) if !now.contains(&TableNow::IndexMissing) => {
                    self.validate_now(&planned)?;
                    // Do not try it again before something else changes.
                    for (read, now) in planned.reads.iter().zip(now) {
                        read.accept(now);
                    }
                    for (view, now) in planned.view_reads.iter().zip(views_now) {
                        if let Some(rows) = now {
                            view.accept(rows);
                        }
                    }
                    return Ok(planned);
                }
                Err(err) => return Err(err),
            };
            // Look again: an index that came while planning is not unique in this plan, so the others
            // should not get it.
            if !is_old && !self.is_older_than_an_index(&new.reads) {
                self.db.plan_renewed(only_data);
                let plan = stmt.current.plan.write();
                *plan.unwrap_or_else(PoisonError::into_inner) = Arc::clone(&new);
            }
            return Ok(new);
        }
    }

    /// Whether no table of a plan has changed so much that another one may be better.
    pub(super) fn is_current(&self, planned: &PlannedStatement) -> bool {
        let temp = self.temp.as_deref();
        let (mut tables, mut views) = (planned.reads.iter(), planned.view_reads.iter());
        tables.all(|read| read.now(&self.db, temp) == TableNow::Same)
            && views.all(|v| v.other_rows(&self.db).is_none())
    }

    /// The plan to execute for these parameters. If they match far more or fewer rows than the
    /// [current one](Self::current_plan) was made for, the statement gets another plan (ST-13).
    pub(super) fn plan_for(
        &self,
        stmt: &PreparedStatement,
        params: &[Value],
        caller: Option<Caller<'_>>,
    ) -> Result<Arc<PlannedStatement>> {
        let usual = self.current_plan(stmt, caller)?;
        if !usual.fits(params) {
            return self.plan_without_types(stmt, &usual);
        }
        if usual.probes.is_empty() {
            return Ok(usual);
        }
        let catalog = SessionCatalog {
            temp: self.temp.as_deref(),
            ..SessionCatalog::permanent(&self.db)
        };
        let probes = usual.probes.iter();
        let steps: Vec<i8> = probes.map(|probe| probe.steps(&catalog, params)).collect();
        // A transaction that is older than a unique index cannot use all plans.
        if steps.iter().all(|&steps| steps == 0) || self.is_older_than_an_index(&usual.reads) {
            return Ok(usual);
        }
        reached(Moment::PlansForValues)?;
        let known = |usual: &PlannedStatement| {
            let variants = usual.variants.for_values.read();
            let variants = variants.unwrap_or_else(PoisonError::into_inner);
            let known = variants.iter().find(|(known, _)| *known == steps);
            match known {
                Some((_, None)) => Some(None),
                // The index can have come after the look at the tables above.
                Some((_, Some(plan))) if self.is_in_snapshot_before(plan.unique_from) => Some(None),
                // It was made for values of other types.
                Some((_, Some(plan))) if !plan.fits(params) => Some(None),
                Some((_, Some(plan))) if self.is_current(plan) => Some(Some(Arc::clone(plan))),
                None if variants.len() >= MAX_VARIANTS => Some(None),
                // An index that the plan reads can be gone, although the usual one does not need it.
                _ => None,
            }
        };
        if let Some(plan) = known(&usual) {
            return Ok(plan.unwrap_or(usual));
        }
        let _planning = match stmt.current.planning.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return Ok(usual),
        };
        if let Some(plan) = known(&usual) {
            return Ok(plan.unwrap_or(usual));
        }
        let mut in_probes = BTreeSet::new();
        (usual.probes.iter()).for_each(|probe| probe.collect_params(&mut in_probes));
        let new = match self.plan_again(stmt, &usual, KnownValues::OfProbes(params, &in_probes)) {
            Ok(new) => Some(Arc::new(new)),
            // The usual plan still works. Do not try again.
            Err(Error::StatementInvalidated(_)) => {
                self.validate_now(&usual)?;
                None
            }
            // Also if a right was revoked. A write with the usual plan would not notice it.
            Err(err) => return Err(err),
        };
        let variants = usual.variants.for_values.write();
        let mut variants = variants.unwrap_or_else(PoisonError::into_inner);
        variants.retain(|(known, _)| *known != steps);
        variants.push((steps, new.clone()));
        drop(variants);
        Ok(new.unwrap_or(usual))
    }

    /// The plan for parameters that `usual` does not fit. It compares them only where the statement
    /// does, so it fails only if the statement has to. That is rare, so one plan has to do.
    fn plan_without_types(
        &self,
        stmt: &PreparedStatement,
        usual: &PlannedStatement,
    ) -> Result<Arc<PlannedStatement>> {
        reached(Moment::PlansForValues)?;
        let kept = &usual.variants.without_types;
        let known = (kept.read().unwrap_or_else(PoisonError::into_inner)).clone();
        // An index of the plan can have gone after the look at the tables.
        if let Some(plan) = known
            && self.is_current(&plan)
            && !self.is_in_snapshot_before(plan.unique_from)
        {
            return Ok(plan);
        }
        let new = Arc::new(self.plan_again(stmt, usual, KnownValues::NoTypes)?);
        *kept.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&new));
        Ok(new)
    }

    /// Whether the transaction of the session, if there is one, reads the state before a commit.
    pub(super) fn is_in_snapshot_before(&self, commit_ts: u64) -> bool {
        (self.active_txn.as_ref()).is_some_and(|txn| txn.read_ts() < commit_ts)
    }

    /// Whether one of these tables has an index that is not unique yet for the transaction of the
    /// session. Then its plans are not like those of the others.
    fn is_older_than_an_index(&self, reads: &[TableRead]) -> bool {
        self.active_txn.is_some()
            && self.is_in_snapshot_before(
                (self.db).tables_unique_from(reads.iter().map(|read| read.table_id)),
            )
    }

    /// Plan the statement in the current state of the database.
    ///
    /// If that is not possible, or if something else than indexes and data has changed, the error is the one
    /// that executing the old plan would give. If there is none, it is `StatementInvalidated`.
    fn plan_again(
        &self,
        stmt: &PreparedStatement,
        old: &PlannedStatement,
        known: KnownValues<'_>,
    ) -> Result<PlannedStatement> {
        let new = reached(Moment::Planning)
            .and_then(|()| self.prepare_inner(&stmt.sql, stmt.optimize, known, &Cell::new(false)));
        let reason = match new {
            Ok(new) if new.depends_on_same(old) => return Ok(new),
            Ok(_) => "something that it depends on was changed",
            Err(Error::Cancelled) => return Err(Error::Cancelled),
            Err(_) => "a table changed, and it cannot be planned again",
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
    use std::sync::mpsc;

    use super::*;
    use crate::db::DbConfig;
    use crate::sql::CancelToken;
    use crate::types::{DataType, Value};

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

    /// The change comes after the statement was checked and before it is planned again.
    #[test]
    fn a_change_just_before_planning_again_is_an_error() {
        let (dir, db) = open("just_before");
        let mut host = SqlSession::new(Arc::clone(&db));
        host.execute_batch(
            "CREATE TABLE t (id BIGINT, v BIGINT); INSERT INTO t VALUES (1, 1);
             CREATE VIEW w AS SELECT id, v FROM t;
             CREATE USER app; GRANT SELECT ON t TO app; GRANT SELECT, UPDATE ON w TO app",
        )
        .unwrap();
        let by_user: fn(&Error) -> bool = |e| matches!(e, Error::RightsChanged(_));
        let by_others: fn(&Error) -> bool = |e| matches!(e, Error::StatementInvalidated(_));
        for (at_number, (sql, change, is_right)) in [
            (
                "SELECT * FROM t WHERE v = 1",
                "ALTER TABLE t ADD COLUMN more BIGINT",
                by_others,
            ),
            (
                "SELECT * FROM w WHERE v = 1",
                "DROP VIEW w; CREATE VIEW w AS SELECT id, v + 1 AS v FROM t",
                by_others,
            ),
            (
                "SELECT id FROM t WHERE v = 1",
                "REVOKE SELECT ON t FROM app",
                by_user,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut app = SqlSession::new(Arc::clone(&db));
            app.set_user(Some("app")).unwrap();
            let stmt = app.prepare(sql).unwrap();
            let plan = stmt.plan();
            host.execute(&format!("CREATE INDEX t_{at_number} ON t (v, id)"))
                .unwrap();
            let other = Arc::clone(&db);
            at(Moment::Planning, move || {
                SqlSession::new(other).execute_batch(change).unwrap();
            });
            let result = app.execute_prepared(&stmt, &[]);
            assert!(has_happened(), "{sql}");
            assert!(
                matches!(&result, Err(e) if is_right(e)),
                "{sql}: {result:?}"
            );
            assert!(Arc::ptr_eq(&plan, &stmt.plan()), "{sql}");
        }
        drop((host, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Its own plan would be thrown away each time, because it does not suit the others.
    #[test]
    fn an_older_transaction_does_not_plan_again_for_a_new_index() {
        let (dir, db) = open("old_new_index");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT NOT NULL, v BIGINT); CREATE INDEX t_id ON t (id);
             INSERT INTO t SELECT i, i FROM generate_series(1, 1000) AS g(i)",
        )
        .unwrap();
        let stmt = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
        let by_v = s.prepare("SELECT id FROM t WHERE v = $1").unwrap();
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute("BEGIN").unwrap();
        s.execute_batch(
            "INSERT INTO t VALUES (1001, 1001); CREATE UNIQUE INDEX t_key ON t (id);
             CREATE INDEX t_v ON t (v)",
        )
        .unwrap();
        for stmt in [&stmt, &by_v] {
            let plan = stmt.planned();
            for _ in 0..3 {
                let used = old.plan_for(stmt, &[Value::Int64(1)], None).unwrap();
                assert!(Arc::ptr_eq(&used, &plan));
            }
        }
        // Without its index, the old plan is of no use.
        s.execute("DROP INDEX t_id").unwrap();
        let used = old.plan_for(&stmt, &[Value::Int64(1)], None).unwrap();
        assert!(!used.plan.explain().contains("t_id"));
        old.execute("COMMIT").unwrap();
        old.execute_prepared(&by_v, &[Value::Int64(1)]).unwrap();
        assert!(by_v.plan().explain().contains("t_v"));
        drop((s, old, stmt, by_v, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A transaction that is older than a unique index of another table still shares new plans. So does
    /// one with a temporary table.
    #[test]
    fn a_unique_index_of_another_table_does_not_matter() {
        let (dir, db) = open("other_index");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch("CREATE TABLE a (id BIGINT, v BIGINT); CREATE TABLE b (id BIGINT)")
            .unwrap();
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute_batch("CREATE TEMP TABLE c (id BIGINT, v BIGINT); BEGIN")
            .unwrap();
        let text = "SELECT id FROM a WHERE v = $1";
        let stmt = s.prepare(text).unwrap();
        let temp = old.prepare("SELECT id FROM c WHERE v = $1").unwrap();
        old.execute_prepared(&stmt, &[Value::Int64(1)]).unwrap();
        s.execute_batch(
            "CREATE UNIQUE INDEX b_id ON b (id);
             INSERT INTO a SELECT i, i FROM generate_series(1, 1000) AS g(i);",
        )
        .unwrap();
        db.refresh_statistics(db.table_id("a").unwrap()).unwrap();
        // The other session plans for the new edition.
        let first = stmt.plan();
        s.execute_prepared(&stmt, &[Value::Int64(1)]).unwrap();
        let plan = stmt.planned();
        assert!(!Arc::ptr_eq(&first, &plan.plan));
        for _ in 0..3 {
            let used = old.plan_for(&stmt, &[Value::Int64(1)], None).unwrap();
            assert!(Arc::ptr_eq(&used, &plan));
        }

        let first = temp.plan();
        old.execute("INSERT INTO c SELECT i, i FROM generate_series(1, 1000) AS g(i)")
            .unwrap();
        old.execute_prepared(&temp, &[Value::Int64(1)]).unwrap();
        assert!(!Arc::ptr_eq(&first, &temp.plan()));
        drop((s, old, stmt, temp, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn at(moment: Moment, action: impl FnOnce() + 'static) {
        let action = || {
            action();
            Ok(())
        };
        NEXT.set(Some((moment, Box::new(action))));
    }

    /// Let the next planning fail with `error` after `action`.
    fn fail_planning(error: Error, action: impl FnOnce() + 'static) {
        let action = || {
            action();
            Err(error)
        };
        NEXT.set(Some((Moment::Planning, Box::new(action))));
    }

    fn some_reason() -> Error {
        Error::SqlPlan("the test wants it".into())
    }

    fn has_happened() -> bool {
        NEXT.with_borrow(Option::is_none)
    }

    /// A table in which key 1 has nearly all rows, and one to join it with.
    const FREQUENT: &str = "CREATE TABLE a (id BIGINT, k BIGINT); CREATE INDEX a_k ON a (k);
         CREATE TABLE b (id BIGINT NOT NULL, n BIGINT); CREATE INDEX b_id ON b (id);
         INSERT INTO a SELECT i, CASE WHEN i <= 5000 THEN 1 ELSE i END FROM generate_series(1, 9000) AS g(i);
         INSERT INTO b SELECT i, 0 FROM generate_series(1, 9000) AS g(i);";

    /// The plan for parameters that do not fit is kept as well, until an index of it is gone.
    #[test]
    fn a_plan_for_other_types_is_used_again() {
        let (dir, db) = open("other_types");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(FREQUENT).unwrap();
        let stmt = (s.prepare("SELECT a.id FROM b JOIN a ON a.k = b.id WHERE b.id = $1")).unwrap();
        let usual = stmt.planned();
        assert_eq!(usual.param_types, [(0, DataType::Int64)]);
        let text = [Value::VarChar("x".into())];
        let plan = |s: &SqlSession, params: &[Value]| s.plan_for(&stmt, params, None).unwrap();
        assert!(Arc::ptr_eq(&usual, &plan(&s, &[Value::Int64(7000)])));
        let other = plan(&s, &text);
        assert!(other.param_types.is_empty());
        for params in [&text[..], &[Value::Bool(true)], &[]] {
            assert!(Arc::ptr_eq(&other, &plan(&s, params)), "{params:?}");
        }
        // It does not take the place of a plan for many rows, nor of the usual one.
        let frequent = plan(&s, &[Value::Int64(1)]);
        assert!(!Arc::ptr_eq(&frequent, &usual) && !Arc::ptr_eq(&frequent, &other));
        assert!(Arc::ptr_eq(&other, &plan(&s, &text)));
        assert!(Arc::ptr_eq(&usual, &stmt.planned()));
        let planned_for = |params| (s.prepare_for_values(&stmt.sql, params).unwrap()).planned();
        assert!(planned_for(&text).param_types.is_empty());
        assert!(!planned_for(&[Value::Int32(1)]).param_types.is_empty());
        s.execute("DROP INDEX a_k").unwrap();
        assert!(!Arc::ptr_eq(&other, &plan(&s, &text)));
        assert!(s.execute_prepared(&stmt, &text).is_err());
        let result = s.execute_prepared(&stmt, &[Value::Int64(7000)]).unwrap();
        let crate::sql::SqlResult::Query { rows, .. } = result else {
            panic!("rows");
        };
        assert_eq!(rows, [[Value::Int64(7000)]]);
        drop((s, stmt, usual, other, frequent, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The index goes after the usual plan was found to be current.
    #[test]
    fn a_plan_for_other_types_notices_that_its_index_is_gone() {
        let (dir, db) = open("other_types_index");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(FREQUENT).unwrap();
        let sql = "SELECT a.id FROM b JOIN a ON a.k = b.id WHERE b.id = $1";
        let stmt = s.prepare(sql).unwrap();
        let text = [Value::VarChar("x".into())];
        let kept = s.plan_for(&stmt, &text, None).unwrap();
        assert!(kept.plan.explain().contains("index=a_k"));
        let other = Arc::clone(&db);
        at(Moment::PlansForValues, move || {
            let mut other = SqlSession::new(other);
            other.execute("DROP INDEX a_k").unwrap();
        });
        let next = s.plan_for(&stmt, &text, None).unwrap();
        assert!(has_happened());
        assert!(!next.plan.explain().contains("index=a_k"));
        let error = s.execute_prepared(&stmt, &text).unwrap_err().to_string();
        assert!(error.contains("cannot compare"), "{error}");
        drop((kept, next));
        drop((s, stmt, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An older transaction does not know that an index is unique. Its plan is only for itself.
    #[test]
    fn a_plan_for_other_types_of_an_older_transaction_is_not_shared() {
        let (dir, db) = open("other_types_old");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(FREQUENT).unwrap();
        let sql = "SELECT a.id FROM b JOIN a ON a.k = b.id WHERE b.id = $1";
        let stmt = s.prepare(sql).unwrap();
        let text = [Value::VarChar("x".into())];
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute("BEGIN").unwrap();
        old.execute("SELECT COUNT(*) FROM a").unwrap();
        s.execute("INSERT INTO b VALUES (10000, 0)").unwrap();
        s.execute("CREATE UNIQUE INDEX b_unique ON b (id)").unwrap();
        let kept = s.plan_for(&stmt, &text, None).unwrap();
        let for_old = old.plan_for(&stmt, &text, None).unwrap();
        assert!(!Arc::ptr_eq(&kept, &for_old));
        assert!(Arc::ptr_eq(&kept, &s.plan_for(&stmt, &text, None).unwrap()));
        drop((s, old, stmt, kept, for_old, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The plan of a transaction that is older than a unique index would be worse for all others.
    #[test]
    fn a_plan_of_an_older_transaction_is_not_shared() {
        let (dir, db) = open("old_plan");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT NOT NULL);
             INSERT INTO t SELECT i FROM generate_series(1, 100) AS g(i)",
        )
        .unwrap();
        let stmt = s.prepare("SELECT DISTINCT id FROM t").unwrap();
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute("BEGIN").unwrap();
        s.execute("INSERT INTO t SELECT i FROM generate_series(101, 1000) AS g(i)")
            .unwrap();
        db.refresh_statistics(db.table_id("t").unwrap()).unwrap();
        let plan = stmt.plan();
        let other = Arc::clone(&db);
        at(Moment::Planning, move || {
            let mut other = SqlSession::new(other);
            other.execute("CREATE UNIQUE INDEX t_id ON t (id)").unwrap();
        });
        let renewed = || {
            let stats = db.stats().statistics;
            stats.plans_renewed_for_data + stats.plans_renewed_for_indexes
        };
        let before = renewed();
        old.execute_prepared(&stmt, &[]).unwrap();
        assert!(has_happened());
        assert!(Arc::ptr_eq(&plan, &stmt.plan()));
        assert_eq!(renewed(), before);
        // The next one gets the plan that relies on the index.
        s.execute_prepared(&stmt, &[]).unwrap();
        let text = stmt.plan().explain();
        assert!(!text.contains("Distinct"), "{text}");
        assert_eq!(renewed(), before + 1);
        drop((s, old, stmt, plan, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_older_transaction_does_not_use_a_plan_for_values_with_a_newer_index() {
        let (dir, db) = open("old_values");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(FREQUENT).unwrap();
        s.execute("INSERT INTO b VALUES (7, 0)").unwrap();
        for table in ["a", "b"] {
            db.refresh_statistics(db.table_id(table).unwrap()).unwrap();
        }
        let text = "SELECT DISTINCT b.id FROM b JOIN (SELECT DISTINCT id FROM a WHERE k = $1) x ON x.id = b.id";
        let stmt = s.prepare(text).unwrap();
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute("BEGIN").unwrap();
        s.execute("DELETE FROM b WHERE n = 0 AND id = 7").unwrap();
        let params = [Value::Int64(1)];
        let (other, shared) = (Arc::clone(&db), stmt.clone());
        at(Moment::PlansForValues, move || {
            let mut other = SqlSession::new(other);
            other
                .execute("CREATE UNIQUE INDEX b_new ON b (id)")
                .unwrap();
            // While somebody plans for the new index, this session keeps the usual plan, and then
            // plans for the value.
            let planning = shared.current.planning.lock().unwrap();
            let (has_usual, usual) = mpsc::channel();
            let (may_go_on, go_on) = mpsc::channel();
            std::thread::scope(|scope| {
                let shared = &shared;
                scope.spawn(move || {
                    at(Moment::PlansForValues, move || {
                        has_usual.send(()).unwrap();
                        go_on.recv().unwrap();
                    });
                    other.execute_prepared(shared, &[Value::Int64(1)]).unwrap();
                });
                usual.recv().unwrap();
                drop(planning);
                may_go_on.send(()).unwrap();
            });
            assert_eq!(shared.plans_for_other_values().len(), 1);
        });
        let rows = |result: crate::sql::SqlResult| match result {
            crate::sql::SqlResult::Query { rows, .. } => rows.len(),
            other => panic!("{other:?}"),
        };
        assert_eq!(rows(old.execute_prepared(&stmt, &params).unwrap()), 5000);
        assert!(has_happened());
        assert_eq!(rows(old.execute_prepared(&stmt, &params).unwrap()), 5000);
        assert_eq!(rows(s.execute_prepared(&stmt, &params).unwrap()), 4999);
        drop((s, old, stmt, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_right_that_is_revoked_while_planning_for_values_stops_the_write() {
        let (dir, db) = open("revoked");
        let mut host = SqlSession::new(Arc::clone(&db));
        host.execute_batch(FREQUENT).unwrap();
        host.execute_batch(
            "CREATE USER app; GRANT SELECT, UPDATE ON a TO app; GRANT SELECT, UPDATE ON b TO app",
        )
        .unwrap();
        for table in ["a", "b"] {
            db.refresh_statistics(db.table_id(table).unwrap()).unwrap();
        }
        let text = "UPDATE b SET n = n + 1 FROM a WHERE a.id = b.id AND a.k = $1";
        let count = |host: &mut SqlSession| {
            let result = host.execute("SELECT COUNT(*) FROM b WHERE n > 0").unwrap();
            let crate::sql::SqlResult::Query { rows, .. } = result else {
                panic!("{result:?}");
            };
            rows[0][0].clone()
        };
        for revoked in [false, true] {
            host.execute("UPDATE b SET n = 0").unwrap();
            let mut app = SqlSession::new(Arc::clone(&db));
            app.set_user(Some("app")).unwrap();
            let stmt = app.prepare(text).unwrap();
            app.execute_prepared(&stmt, &[Value::Int64(6000)]).unwrap();
            assert_eq!(count(&mut host), Value::Int64(1));
            let other = Arc::clone(&db);
            at(Moment::Planning, move || {
                if revoked {
                    let mut other = SqlSession::new(other);
                    other.execute("REVOKE UPDATE ON b FROM app").unwrap();
                }
            });
            let result = app.execute_prepared(&stmt, &[Value::Int64(1)]);
            assert!(has_happened());
            if revoked {
                assert!(matches!(result, Err(Error::RightsChanged(_))), "{result:?}");
                assert_eq!(count(&mut host), Value::Int64(1));
            } else {
                result.unwrap();
                assert_eq!(count(&mut host), Value::Int64(5001));
            }
        }
        drop((host, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_failed_planning_for_values_leaves_the_usual_plan() {
        let (dir, db) = open("failed_values");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(FREQUENT).unwrap();
        for table in ["a", "b"] {
            db.refresh_statistics(db.table_id(table).unwrap()).unwrap();
        }
        let text = "SELECT b.id FROM a JOIN b ON a.id = b.id WHERE a.k = $1";
        let params = [Value::Int64(1)];
        for cancelled in [true, false] {
            let stmt = s.prepare(text).unwrap();
            let usual = stmt.plan();
            let plans = || stmt.plans_for_other_values().len();
            if cancelled {
                fail_planning(Error::Cancelled, || ());
                let result = s.execute_prepared(&stmt, &params);
                assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
                assert_eq!(plans(), 0);
            } else {
                fail_planning(some_reason(), || ());
                let result = s.execute_prepared(&stmt, &params).unwrap();
                assert!(
                    matches!(result, crate::sql::SqlResult::Query { rows, .. } if rows.len() == 5000)
                );
            }
            assert!(has_happened());
            // Only a failed planning would fail again.
            for _ in 0..2 {
                s.execute_prepared(&stmt, &params).unwrap();
                assert_eq!(plans(), usize::from(cancelled));
            }
            assert!(Arc::ptr_eq(&usual, &stmt.plan()));
        }
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A new edition alone is no reason to fail, or to plan for each execution.
    #[test]
    fn only_a_new_edition_does_not_stop_a_statement() {
        let (dir, db) = open("only_edition");
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (id BIGINT NOT NULL, v BIGINT)")
            .unwrap();
        let mut rows = 0;
        let mut double = |s: &mut SqlSession| {
            let more = rows.max(1000);
            s.execute(&format!(
                "INSERT INTO t SELECT i, i FROM generate_series({}, {}) AS g(i)",
                rows + 1,
                rows + more
            ))
            .unwrap();
            rows += more;
            db.refresh_statistics(db.table_id("t").unwrap()).unwrap();
        };
        double(&mut s);
        let stmt = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
        let execute = |s: &mut SqlSession| s.execute_prepared(&stmt, &[Value::Int64(5)]);
        let plan = stmt.plan();

        // The statement keeps its plan from before the index, and the transaction could only make one
        // that is as if the index was not unique.
        let mut old = SqlSession::new(Arc::clone(&db));
        old.execute("BEGIN").unwrap();
        double(&mut s);
        s.execute("CREATE UNIQUE INDEX t_id ON t (id)").unwrap();
        fail_planning(some_reason(), || ());
        execute(&mut s).unwrap();
        assert!(has_happened());
        double(&mut s);
        at(Moment::Planning, || ());
        execute(&mut old).unwrap();
        assert!(!has_happened());
        assert!(Arc::ptr_eq(&plan, &stmt.plan()));
        execute(&mut s).unwrap();
        assert!(has_happened());
        assert!(!Arc::ptr_eq(&plan, &stmt.plan()));

        let plan = stmt.plan();
        double(&mut s);
        fail_planning(Error::Cancelled, || ());
        assert!(matches!(execute(&mut s), Err(Error::Cancelled)));
        assert!(Arc::ptr_eq(&plan, &stmt.plan()));
        // It was only put off.
        fail_planning(some_reason(), || ());
        execute(&mut s).unwrap();
        assert!(has_happened());
        assert!(Arc::ptr_eq(&plan, &stmt.plan()));
        // It is not tried again before the next edition.
        at(Moment::Planning, || ());
        execute(&mut s).unwrap();
        assert!(!has_happened());
        double(&mut s);
        execute(&mut s).unwrap();
        assert!(has_happened());
        assert!(!Arc::ptr_eq(&plan, &stmt.plan()));
        drop((s, old, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The join of a table with 20,000 rows and the view `v`, which has the rows of `s`.
    fn open_with_view(name: &str) -> (std::path::PathBuf, Arc<Database>, SqlSession) {
        let (dir, db) = open(name);
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 20000) AS g(i);
             CREATE TABLE s (id BIGINT PRIMARY KEY);
             CREATE MATERIALIZED VIEW v AS SELECT id FROM s;",
        )
        .unwrap();
        db.refresh_statistics(db.table_id("t").unwrap()).unwrap();
        (dir, db, s)
    }

    const JOIN_WITH_VIEW: &str = "SELECT t.v FROM v JOIN t ON t.id = v.id";

    fn add(s: &mut SqlSession, from: i64, to: i64) {
        let rows = format!("INSERT INTO s SELECT i FROM generate_series({from}, {to}) AS g(i)");
        s.execute(&rows).unwrap();
    }

    #[test]
    fn a_plan_follows_a_smaller_view_after_ten_seconds() {
        let (dir, db, mut s) = open_with_view("smaller_view");
        add(&mut s, 1, 20_000);
        let stmt = s.prepare(JOIN_WITH_VIEW).unwrap();
        let wait = |by| {
            for view in &stmt.planned().view_reads {
                let earlier = *view.since() - by;
                *view.since() = earlier;
            }
        };
        let is_replaced = |s: &mut SqlSession| {
            let plan = stmt.plan();
            s.execute_prepared(&stmt, &[]).unwrap();
            !Arc::ptr_eq(&plan, &stmt.plan())
        };
        assert!(!stmt.plan().explain().contains("IndexNestedLoopJoin"));
        s.execute("DELETE FROM s WHERE id > 100").unwrap();
        assert!(!is_replaced(&mut s));
        wait(EDITION_DELAY - std::time::Duration::from_secs(5));
        assert!(!is_replaced(&mut s));
        wait(std::time::Duration::from_secs(5));
        assert!(is_replaced(&mut s));
        assert!(stmt.plan().explain().contains("IndexNestedLoopJoin"));
        // Fewer than 64 rows count as 64.
        s.execute("DELETE FROM s WHERE id > 40").unwrap();
        wait(EDITION_DELAY);
        assert!(!is_replaced(&mut s));
        // Growth does not wait.
        add(&mut s, 41, 300);
        assert!(is_replaced(&mut s));
        drop((s, stmt, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_view_that_grows_while_planning_fails_is_looked_at_again() {
        let (dir, db, mut s) = open_with_view("failed_view");
        add(&mut s, 1, 100);
        let stmt = s.prepare(JOIN_WITH_VIEW).unwrap();
        let plan = stmt.plan();
        add(&mut s, 101, 200);
        let other = Arc::clone(&db);
        fail_planning(some_reason(), move || {
            add(&mut SqlSession::new(other), 201, 5000)
        });
        s.execute_prepared(&stmt, &[]).unwrap();
        assert!(has_happened());
        assert!(Arc::ptr_eq(&plan, &stmt.plan()));
        // The statement knows 200 rows, and not the 5,000 that came after that.
        s.execute_prepared(&stmt, &[]).unwrap();
        assert!(!Arc::ptr_eq(&plan, &stmt.plan()));
        drop((s, stmt, plan, db));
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
