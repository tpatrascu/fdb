//! The plans that a session keeps for SQL text (PL-22).
//!
//! [`SqlSession::execute_params`] and its relatives get only text. Without this, they would plan the
//! same statement again each time, which takes longer than running a small one.
//!
//! **A kept plan is only used if planning now would find the same objects.** For that, it has to
//! pass all checks of a prepared statement. If one fails, the text is planned as if it were new, so
//! nobody gets an error because of a plan that was kept.

use std::mem::{Discriminant, discriminant};
use std::sync::{Mutex, PoisonError};

use super::SqlSession;
use super::prepared::{PreparedStatement, Probe, has_lost_index};
use super::statement_plan::{PhysicalPlan, PlannedStatement};
use super::temp_store::SessionCatalog;
use crate::error::Result;
use crate::exec::stop;
use crate::types::{UserId, Value};

/// Plans that a session keeps.
const MOST: usize = 64;

/// Longer texts are mostly rows to insert, which hardly come twice.
const LONGEST: usize = 8 << 10;

/// The last plans of a session.
#[derive(Debug, Default)]
pub(super) struct KeptPlans(Mutex<Plans>);

#[derive(Debug, Default)]
struct Plans {
    plans: Vec<Kept>,
    /// Goes up with each use.
    clock: u64,
    /// How often one of them was used again.
    reused: u64,
}

#[derive(Debug)]
struct Kept {
    key: Key,
    statement: PreparedStatement,
    used_at: u64,
}

/// A statement with the same key has the same plan, as long as the plan is valid.
#[derive(Debug, PartialEq, Eq)]
struct Key {
    sql: Box<str>,
    params: Box<[Discriminant<Value>]>,
    user: Option<UserId>,
    view_boundaries: bool,
    /// See [`crate::db::Database::planner_switches`].
    switches: u64,
}

/// The parameters that a plan is good for. It returns the right rows for all others too.
#[derive(Debug, Default)]
pub(crate) enum Values {
    /// No estimate has looked at them.
    #[default]
    All,
    /// Those that match about as many entries of these indexes.
    AboutAsMany(Vec<Probe>),
    /// Something else depends on them, such as the rows of a sample that pass a filter.
    Only(Vec<Value>),
}

impl Values {
    fn include(&self, params: &[Value], catalog: &SessionCatalog<'_>) -> bool {
        match self {
            Self::All => true,
            Self::AboutAsMany(probes) => probes.iter().all(|p| p.steps(catalog, params) == 0),
            Self::Only(values) => values == params,
        }
    }
}

impl SqlSession {
    /// The statement to execute for this text and these parameters.
    pub(super) fn statement_for(&self, sql: &str, params: &[Value]) -> Result<PreparedStatement> {
        if sql.len() > LONGEST {
            return self.prepare_mode(sql, true, Some(params));
        }
        let key = Key {
            sql: sql.into(),
            params: params.iter().map(discriminant).collect(),
            user: self.user.as_ref().map(|user| user.id),
            view_boundaries: self.view_boundaries,
            switches: self.db.planner_switches(),
        };
        if let Some(statement) = self.kept_statement(&key, params) {
            self.clear_last_original_error();
            return Ok(statement);
        }
        let statement = self.prepare_mode(sql, true, Some(params))?;
        if is_worth_keeping(&statement.planned()) {
            self.kept_plans.keep(key, statement.clone());
        }
        Ok(statement)
    }

    /// Internal testing hook: how often SQL text was executed with a plan that was kept.
    #[doc(hidden)]
    pub fn reused_plans(&self) -> u64 {
        self.kept_plans.lock().reused
    }

    fn kept_statement(&self, key: &Key, params: &[Value]) -> Option<PreparedStatement> {
        let mut plans = self.kept_plans.lock();
        let at = plans.plans.iter().position(|kept| kept.key == *key)?;
        let planned = plans.plans[at].statement.planned();
        if !self.is_still_right(&planned) {
            plans.plans.swap_remove(at);
            return None;
        }
        let catalog = SessionCatalog {
            temp: self.temp.as_deref(),
            ..SessionCatalog::permanent(&self.db)
        };
        // Otherwise it is planned for these values, and that plan replaces this one.
        if !planned.values.include(params, &catalog) {
            return None;
        }
        plans.reused += 1;
        plans.clock += 1;
        let clock = plans.clock;
        let kept = &mut plans.plans[at];
        kept.used_at = clock;
        Some(kept.statement.clone())
    }

    /// Whether planning the statement now would lead to the same objects, and probably to the same
    /// plan. Anything that is in doubt counts as no.
    fn is_still_right(&self, planned: &PlannedStatement) -> bool {
        // If the user is gone or the call is cancelled, planning gives the error.
        let Ok(rights) = self.rights() else {
            return false;
        };
        let is_valid = || {
            let caller = rights.as_ref().map(super::caller);
            self.validate_prepared(planned, caller).is_ok()
        };
        Self::cancellable(self.cancel.as_ref(), stop::check).is_ok()
            && self.allowed.check(planned.kind).is_ok()
            && is_valid()
            && !has_lost_index(&self.db, self.temp.as_deref(), &planned.reads)
            && !self.is_in_snapshot_before(planned.unique_from)
            && self.is_current(planned)
    }
}

/// Queries and changes of rows. Everything else comes rarely, and `EXPLAIN` has to show what is true
/// now.
///
/// A plan with a native function holds its code, which has to go when the function is dropped.
fn is_worth_keeping(planned: &PlannedStatement) -> bool {
    let is_kept = matches!(
        &*planned.plan,
        PhysicalPlan::PointGet { .. }
            | PhysicalPlan::Query { .. }
            | PhysicalPlan::ValuesInsert { .. }
            | PhysicalPlan::InsertSelect { .. }
            | PhysicalPlan::PointUpdate { .. }
            | PhysicalPlan::ScanUpdate { .. }
            | PhysicalPlan::JoinUpdate { .. }
            | PhysicalPlan::PointDelete { .. }
            | PhysicalPlan::ScanDelete { .. }
            | PhysicalPlan::JoinDelete { .. }
            | PhysicalPlan::Merge { .. }
            | PhysicalPlan::ViewWrite(_)
    );
    is_kept && planned.function_stamps.is_empty()
}

impl KeptPlans {
    fn lock(&self) -> std::sync::MutexGuard<'_, Plans> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn keep(&self, key: Key, statement: PreparedStatement) {
        let mut plans = self.lock();
        plans.clock += 1;
        let new = Kept {
            key,
            statement,
            used_at: plans.clock,
        };
        let plans = &mut plans.plans;
        let same = plans.iter().position(|kept| kept.key == new.key);
        let oldest = || (0..plans.len()).min_by_key(|&at| plans[at].used_at);
        match same.or_else(|| oldest().filter(|_| plans.len() >= MOST)) {
            Some(at) => plans[at] = new,
            None => plans.push(new),
        }
    }
}
