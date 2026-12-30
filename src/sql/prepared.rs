//! [`PreparedStatement`]: a statement with a plan that can be replaced.

use std::sync::{Arc, RwLock};

use super::statement_plan::{PhysicalPlan, PlannedStatement};
use crate::sql::binder::StatementKind;
use crate::types::{IndexId, TableId};

/// A statement that was planned by [`SqlSession::prepare`](crate::sql::SqlSession::prepare).
///
/// Clones share their plan, also between threads.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    current: Arc<CurrentPlan>,
}

#[derive(Debug)]
struct CurrentPlan {
    plan: RwLock<Arc<PlannedStatement>>,
}

impl PreparedStatement {
    pub(crate) fn new(planned: PlannedStatement) -> Self {
        Self {
            current: Arc::new(CurrentPlan {
                plan: RwLock::new(Arc::new(planned)),
            }),
        }
    }

    /// The plan of the last execution, or the one that the next would begin with. An execution takes
    /// it once and uses it to the end.
    pub(crate) fn planned(&self) -> Arc<PlannedStatement> {
        let plan = self.current.plan.read();
        Arc::clone(&plan.unwrap_or_else(|poisoned| poisoned.into_inner()))
    }

    /// The current plan.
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
