//! How a running query gets the rows of its tables and views, and what it runs with.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_schema::SchemaRef;

use super::scan::RowIdBounds;
use super::{BoxedOp, BoxedSource, ExecContext, ExecThreadPool};
use crate::error::{Error, Result};
use crate::exec::spill::{MemoryManager, SpillManager, SpineSnapshot};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::JoinKind;
use crate::sql::expr::BoundExpr;
use crate::sql::index_keys::{IndexKeys, IndexOrder, IndexPart};
use crate::sql::opt::access_path::AccessCost;
use crate::sql::opt::stats::TableStatsProvider;
use crate::types::{DataType, IndexId, TableId};

/// The tables and views of one statement at one snapshot. In `fdb`, its transaction.
///
/// A source or operator that this returns cannot borrow from it, because a stream lives longer than
/// one [`ExecContext`]. It gets the same tables again from the context of each call, and `Any` lets
/// it find its own type there.
pub trait TableAccess: TableStatsProvider + Any + Send + Sync {
    /// Rows of a table to which all of `scan.filters` have been applied. The second value is `true` if
    /// the source also returns the columns of `scan.output`.
    fn scan(&self, scan: &TableScan<'_>, ctx: &ExecContext<'_>) -> Result<(BoxedSource, bool)>;

    /// The contents of a materialized view. An error if another view has its name by now, or if the
    /// statement may not read it anymore.
    fn view(&self, name: &str, registration_id: u64) -> Result<SpineSnapshot>;

    /// Rows of a table that a key or a range of an index selects. Their order does not matter, so a
    /// scan of the table may return them instead. Only called for indexes that the
    /// [`PlanCatalog`](crate::sql::planner::PlanCatalog) has listed.
    fn index_scan(&self, scan: &IndexScan<'_>, _ctx: &ExecContext<'_>) -> Result<BoxedSource> {
        Err(no_index(scan.index_id))
    }

    /// Joins each row of the input with the rows that an index finds for it.
    fn index_join(&self, join: &IndexJoin<'_>, _ctx: &ExecContext<'_>) -> Result<BoxedOp> {
        Err(no_index(join.right_index_id))
    }
}

fn no_index(id: IndexId) -> Error {
    Error::Unsupported(format!("these tables have no index {}", id.0))
}

/// Which rows and columns [`TableAccess::scan`] returns.
#[derive(Debug, Clone, Copy)]
pub struct TableScan<'a> {
    pub table_id: TableId,
    /// Positions of the columns in the table.
    pub projection: &'a [usize],
    /// Whether the `RowId` comes before the columns.
    pub include_row_id: bool,
    /// The types of the columns, including the `RowId`.
    pub batch_col_types: &'a [DataType],
    pub row_id_bounds: &'a RowIdBounds,
    /// Over the columns of the batch. Only rows for which each of them is `TRUE` are returned.
    pub filters: &'a [BoundExpr],
    /// More rows than this are not needed. The source may return more.
    pub limit_hint: Option<&'a BoundExpr>,
    /// The columns of the batch that the query uses after the filters, in this order, and their
    /// schema. A source that applies it does not have to copy the others.
    pub output: Option<(&'a [usize], &'a SchemaRef)>,
}

/// Which rows and columns [`TableAccess::index_scan`] returns.
#[derive(Debug, Clone, Copy)]
pub struct IndexScan<'a> {
    pub table_id: TableId,
    pub index_id: IndexId,
    pub keys: &'a IndexKeys<BoundExpr>,
    /// The scan also returns the rows that are found with one of these.
    pub also: &'a [IndexPart<BoundExpr>],
    /// Not for several indexes, whose rows come in the order of the table.
    pub order: IndexOrder,
    pub projection: &'a [usize],
    pub include_row_id: bool,
    pub output_schema: &'a SchemaRef,
    /// All conditions, also those that the key already checks.
    pub filters: &'a [BoundExpr],
    pub limit_hint: Option<&'a BoundExpr>,
    /// Types and `RowId` range of a table scan that returns the same rows. Only there if the index
    /// was chosen without knowing the parameters.
    pub range_scan: Option<(&'a [DataType], &'a RowIdBounds)>,
    /// The estimate that chose the index.
    pub cost: Option<AccessCost>,
    /// If there is one, the scan must read the index in `order`. It fails once it has read all of the
    /// entries, or if the index cannot be used.
    pub entries: Option<&'a Arc<EntryBudget>>,
}

/// The entries of an index that a scan may read before another plan takes over (PL-6).
#[derive(Debug)]
pub struct EntryBudget {
    /// As many are expected to be enough. More are read in larger and larger steps.
    pub expected: usize,
    left: AtomicUsize,
    used_up: AtomicBool,
}

impl EntryBudget {
    pub fn new(expected: usize, most: usize) -> Self {
        Self {
            expected,
            left: AtomicUsize::new(most),
            used_up: AtomicBool::new(false),
        }
    }

    /// Entries that may still be read. At least one, so that a scan notices when there are more.
    pub fn left(&self) -> usize {
        self.left.load(Ordering::Relaxed).max(1)
    }

    /// Count entries that were read. Fails if there were too many.
    pub fn take(&self, entries: usize) -> Result<()> {
        let left = self.left.load(Ordering::Relaxed);
        self.left
            .store(left.saturating_sub(entries), Ordering::Relaxed);
        match entries > left {
            true => Err(self.give_up()),
            false => Ok(()),
        }
    }

    /// The error tells the stage that it has to run the other plan. Nobody else sees it.
    pub fn give_up(&self) -> Error {
        self.used_up.store(true, Ordering::Relaxed);
        Error::SqlExec("internal error: a scan has read too many entries of an index".into())
    }

    pub fn is_used_up(&self) -> bool {
        self.used_up.load(Ordering::Relaxed)
    }
}

/// The join that [`TableAccess::index_join`] runs. The table with the index is on the right.
#[derive(Debug, Clone, Copy)]
pub struct IndexJoin<'a> {
    pub kind: JoinKind,
    pub right_table_id: TableId,
    pub right_index_id: IndexId,
    pub key_col_types: &'a [DataType],
    /// The values of the key, computed from the left row.
    pub probe_exprs: &'a [VecExpr],
    pub right_projection: &'a [usize],
    pub right_include_row_id: bool,
    /// The columns that are read, and the expressions that turn them into those of `right_schema`.
    pub right_compact_schema: &'a SchemaRef,
    pub right_widen_exprs: &'a [VecExpr],
    pub right_output_types: &'a [DataType],
    pub right_schema: &'a SchemaRef,
    pub right_filters: &'a [VecExpr],
    pub residual_on: Option<&'a VecExpr>,
    pub combined_schema: &'a SchemaRef,
    pub output_schema: &'a SchemaRef,
    /// A `LIMIT` above the join needs so many rows, or more if something between them removes some.
    pub first_rows: Option<usize>,
}

/// Memory, space for spilling and helper threads that queries share. In `fdb`, those of the database.
pub trait ExecResources {
    fn memory_manager(&self) -> &Arc<MemoryManager>;
    fn spill_manager(&self) -> &Arc<SpillManager>;
    fn exec_pool(&self) -> &Arc<ExecThreadPool>;
}

impl<T: ExecResources + ?Sized> ExecResources for Arc<T> {
    fn memory_manager(&self) -> &Arc<MemoryManager> {
        (**self).memory_manager()
    }

    fn spill_manager(&self) -> &Arc<SpillManager> {
        (**self).spill_manager()
    }

    fn exec_pool(&self) -> &Arc<ExecThreadPool> {
        (**self).exec_pool()
    }
}
