//! Clustered B+ tree keyed directly by monotonic `u64` `RowId` over Arrow-native PAX leaf pages.
//!
//! Concurrency protocol:
//! - Optimistic latch coupling: reads and non-splitting writes acquire `smo_lock.read()` +
//!   page-level `RwLock` latches, allowing concurrent readers/writers across distinct leaves.
//! - Structural modifications (compaction, leaf split, internal node split, unlinking empty leaves)
//!   acquire `smo_lock.write()`, completely eliminating B+ tree latch deadlocks.
//! - A page ID is only valid while `smo_lock` is held, or until `smo_epoch` changes. Afterwards the
//!   page may be free or belong to another object. Remember a `RowId` instead and descend again.
//!
//! Lock order, outermost first (never acquire these in any other order):
//! `TableHandle::vacuum_position` -> `Database::checkpoint_gate` ->
//! [`TableHandle::index_maintenance_lock`] ->
//! [`TableHandle::unique_lock`] -> `TableHandle::smo_lock` -> `IndexHandle::smo_lock` ->
//! page latches.
//!
//! The locks in `TableStatistics` come before all of these: `basis` and `first_sample` are held while
//! pages are read, which takes `checkpoint_gate`. So never ask for an edition or a sample while holding
//! the gate. `TableStatistics::sample` and `index_keys` are only held for a moment, `sample` while
//! `Database::catalog` is taken for reading.
//!
//! The statistics thread takes `checkpoint_gate` and `smo_lock` for one page at a time. A writer wakes
//! it while it holds any of these locks. So nobody takes one of them while holding the lock of the
//! thread's queue.
//!
//! DDL uses a second chain, `Database::checkpoint_gate` -> `commit_ddl_gate` ->
//! `catalog_persist_lock` -> `Database::catalog` -> [`TableHandle::schema`], and the two chains
//! overlap: a writer holding `index_maintenance_lock` descends into `catalog_persist_lock` when
//! a root change makes it persist the catalog, while DDL holds `catalog_persist_lock` and
//! descends into the SMO locks. That is not a cycle because every `catalog_persist_lock` holder
//! that touches an SMO lock also holds `checkpoint_gate.write()`, which excludes all writers
//! and vacuum outright. Preserve this when adding a DDL path.
//!
//! The columns of [`TableHandle::schema`] only change under `checkpoint_gate.write()`. So whoever
//! holds the gate can read the schema several times, and before it has the latch of a leaf.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::db::{TableStatistics, VacuumPosition};
use crate::error::{Error, Result};
use crate::exec::stop;
use crate::index::key::{encode_index_entry, encode_key_prefix};
use crate::mvcc::hint_sweeper::{HintSweepResult, HintSweeper};
use crate::mvcc::txn::{KeyClaim, Snapshot, TxnManager, UniqueSlotState};
use crate::page::btree_internal::{BTreeInternalMut, BTreeInternalRef};
use crate::page::pax_leaf::{
    IncomingRow, NoOverflowReader, NoOverflowWriter, OverflowWriter, PaxLayout, PaxLeafMut,
    PaxLeafRef, bitmap_get, longest_in_leaf, varlen_bytes,
};
use crate::page::varlen::{VarKind, read_overflow_page};
use crate::page::{Descent, PageBuf, PageHeader, PageType, stamp_page_checksum};
use crate::sql::opt::stats::TableSample;
use crate::storage::buffer_pool::{BufferPool, LastLeaf, PageReadGuard, PageWriteGuard};
use crate::storage::usage::Room;
use crate::types::{
    Lsn, PageId, Row, RowId, SubscriptionId, TableId, TableSchema, TxnId, UserId, Value,
};
use crate::wal::old_bytes::OldBytes;
use crate::wal::record::WalRecord;

/// Live in-memory handle for a table's clustered B+ tree.
pub struct TableHandle {
    pub table_id: TableId,
    pub schema: RwLock<TableSchema>,
    pub root_page_id: AtomicU32,
    pub next_row_id: AtomicU64,
    pub avg_varlen_budget: u32,
    /// The subscription that fills this table, `0` for any other table.
    owner: AtomicU32,
    /// The user who created the table, `None` for the host.
    creator: Option<UserId>,
    /// Snapshots before this commit see a copy that is not complete. `u64::MAX` while it loads.
    complete_from: AtomicU64,
    /// Spans a base-row mutation and the secondary index maintenance that belongs to it.
    ///
    /// Indexed writers hold it **shared** for that whole span; `VACUUM` holds it
    /// **exclusively** across its liveness decision and the prune that acts on it. Without
    /// that exclusion a writer can revive a `(key, RowId)` pair between the two: its
    /// `index_insert` finds the still-present stale entry and reports an idempotent no-op,
    /// and the prune then deletes an entry that has become live again. The resulting missing
    /// candidate is unrecoverable — MVCC recheck can discard a surplus candidate but cannot
    /// reconstruct an absent one — and it also lets a second row pass `UNIQUE` validation.
    ///
    /// Acquired before any `smo_lock` or page latch (see the module's lock order). Writers
    /// take it shared so they still run concurrently with each other; `unique_lock` remains
    /// responsible for serializing uniqueness validation.
    pub index_maintenance_lock: RwLock<()>,
    pub unique_lock: Mutex<()>,
    pub smo_lock: RwLock<()>,
    /// Monotonically incremented whenever structural modifications (splits/compactions)
    /// change the tree under `smo_lock.write()`, allowing chunked cursors to validate
    /// cached sibling pointers in O(1).
    smo_epoch: AtomicU64,
    /// Fixed-point average live rows per leaf plus one. Zero indicates no observation.
    est_rows_per_leaf: AtomicU64,
    structure_failed: AtomicBool,
    /// The last vacuum that has cleaned every leaf since the database was opened. No version is left
    /// of transactions that were rolled back before it began.
    vacuumed: AtomicU64,
    /// Where `Database::vacuum_step` goes on. Taken before `Database::checkpoint_gate`.
    pub(crate) vacuum_position: Mutex<VacuumPosition>,
    pub(crate) statistics: Arc<TableStatistics>,
    #[cfg(test)]
    pub(crate) test_split_snapshot_hook: Mutex<Option<SplitSnapshotHook>>,
}

#[cfg(test)]
type SplitSnapshotHook = Box<dyn FnOnce(PageId) + Send>;

// Keep fractional rows so repeated small observations converge without rounding bias.
const OCCUPANCY_SCALE: u64 = 256;

impl TableHandle {
    pub fn new(
        schema: TableSchema,
        root_page_id: PageId,
        next_row_id: RowId,
        avg_varlen_budget: u32,
        owner: Option<SubscriptionId>,
        creator: Option<UserId>,
    ) -> Self {
        let table_id = schema.table_id;
        Self {
            table_id,
            schema: RwLock::new(schema),
            root_page_id: AtomicU32::new(root_page_id.0),
            next_row_id: AtomicU64::new(next_row_id.0.max(1)),
            avg_varlen_budget,
            owner: AtomicU32::new(owner.map_or(0, |id| id.0)),
            creator,
            complete_from: AtomicU64::new(0),
            index_maintenance_lock: RwLock::new(()),
            unique_lock: Mutex::new(()),
            smo_lock: RwLock::new(()),
            smo_epoch: AtomicU64::new(0),
            est_rows_per_leaf: AtomicU64::new(0),
            structure_failed: AtomicBool::new(false),
            vacuumed: AtomicU64::new(0),
            vacuum_position: Mutex::default(),
            statistics: Arc::new(TableStatistics::new(table_id)),
            #[cfg(test)]
            test_split_snapshot_hook: Mutex::new(None),
        }
    }

    /// For the empty table that replaces `old` in `TRUNCATE`.
    pub(crate) fn with_statistics_of(mut self, old: &TableHandle) -> Self {
        self.statistics = Arc::clone(&old.statistics);
        self
    }

    /// Rows that were inserted into this tree, however many are left.
    pub(crate) fn written_rows(&self) -> u64 {
        self.next_row_id.load(Ordering::Relaxed) - 1
    }

    /// The subscription that fills this table, `None` for any other table.
    #[inline]
    pub fn owner(&self) -> Option<SubscriptionId> {
        match self.owner.load(Ordering::Acquire) {
            0 => None,
            id => Some(SubscriptionId(id)),
        }
    }

    /// The last vacuum that has cleaned the whole table, see [`TxnManager::begin_vacuum`].
    pub(crate) fn vacuumed(&self) -> u64 {
        self.vacuumed.load(Ordering::Acquire)
    }

    pub(crate) fn set_vacuumed(&self, vacuum: u64) {
        self.vacuumed.fetch_max(vacuum, Ordering::AcqRel);
    }

    /// The user who created the table, `None` for the host.
    pub fn creator(&self) -> Option<UserId> {
        self.creator
    }

    /// Make the copy an ordinary table.
    pub(crate) fn clear_owner(&self) {
        self.owner.store(0, Ordering::Release);
    }

    /// The first commit whose snapshot shows the complete table. Everyone but the owner has to
    /// treat it as unreadable before that.
    #[inline]
    pub(crate) fn complete_from(&self) -> u64 {
        self.complete_from.load(Ordering::Acquire)
    }

    pub(crate) fn set_complete_from(&self, commit_ts: u64) {
        self.complete_from.store(commit_ts, Ordering::Release);
    }

    #[inline]
    pub fn root_page(&self) -> PageId {
        PageId(self.root_page_id.load(Ordering::Acquire))
    }

    #[inline]
    pub fn smo_epoch(&self) -> u64 {
        self.smo_epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn bump_smo_epoch(&self) {
        self.smo_epoch.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn record_leaf_occupancy(&self, rows: u64, leaves: u64) {
        let average = rows.saturating_mul(OCCUPANCY_SCALE) / leaves;
        self.est_rows_per_leaf.store(average + 1, Ordering::Relaxed);
    }

    /// Whether the rows per leaf were measured. Otherwise the rows of the table are a guess from the
    /// layout of its pages, as after opening the database.
    pub(crate) fn knows_leaf_occupancy(&self) -> bool {
        self.est_rows_per_leaf.load(Ordering::Relaxed) > 0
    }

    /// The same as [`Self::record_leaf_occupancy`] from only a few leaves. So it does not replace what
    /// is known. Returns whether nothing was.
    pub(crate) fn learn_leaf_occupancy(&self, rows: u64, leaves: u64) -> bool {
        let average = rows.saturating_mul(OCCUPANCY_SCALE) / leaves;
        self.est_rows_per_leaf
            .compare_exchange(0, average + 1, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    fn observe_full_leaf(&self, live_rows: usize) {
        // A split measures a full page. Use typical post-insert B+ tree occupancy
        // rather than the occupancy of either newly split half.
        let sample = live_rows as u64 * (OCCUPANCY_SCALE * 3 / 4) + 1;
        let _ = self
            .est_rows_per_leaf
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |prev| {
                Some(if prev == 0 {
                    sample
                } else {
                    (prev * 31 + sample + 16) / 32
                })
            });
    }

    fn estimate_rows(&self, leaves: usize, page_size: usize, range: &Range<RowId>) -> usize {
        let observed = self.est_rows_per_leaf.load(Ordering::Relaxed);
        let width = range.end.0.saturating_sub(range.start.0.max(1));
        let estimate = if observed > 0 {
            (leaves as u64)
                .saturating_mul(observed - 1)
                .saturating_add(OCCUPANCY_SCALE / 2)
                / OCCUPANCY_SCALE
        } else {
            // After reopen the allocator bounds a dense estimate, even when the
            // configured layout differs from the pages' adaptive varlen budgets.
            let schema = self.schema_snapshot();
            let layout_average = PaxLayout::compute(page_size, &schema, self.avg_varlen_budget)
                .map(|layout| (layout.slot_capacity * 3 / 4).max(1))
                .unwrap_or(1);
            let dense_estimate = self
                .next_row_id
                .load(Ordering::Relaxed)
                .saturating_sub(range.start.0.max(1));
            (leaves.saturating_mul(layout_average) as u64).min(dense_estimate)
        };
        usize::try_from(estimate.min(width)).unwrap_or(usize::MAX)
    }

    #[inline]
    pub fn allocate_row_id(&self) -> RowId {
        RowId(self.next_row_id.fetch_add(1, Ordering::AcqRel))
    }

    pub(crate) fn ensure_structure_ready(&self) -> Result<()> {
        if self.structure_failed.load(Ordering::Acquire) {
            return Err(Error::RecoveryRequired(crate::error::RecoveryCause::Table(
                self.table_id,
            )));
        }
        Ok(())
    }

    pub fn schema_snapshot(&self) -> TableSchema {
        self.schema.read().unwrap().clone()
    }
}

#[derive(Debug, Clone)]
pub struct InsertOutcome {
    pub page_id: PageId,
    pub slot: u16,
    pub root_changed: bool,
}

#[derive(Debug, Clone)]
pub struct UpdateOutcome {
    pub page_id: PageId,
    pub old_values: Vec<Value>,
    pub new_values: Vec<Value>,
    pub in_place: bool,
    pub root_changed: bool,
}

#[derive(Debug, Clone)]
pub struct DeleteOutcome {
    pub old_values: Vec<Value>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumStats {
    pub pages_scanned: usize,
    pub slots_reclaimed: usize,
    pub pages_compacted: usize,
    pub overflow_chains_freed: usize,
    /// Pages of the table and its indexes that were empty and can be used again, for any table or
    /// index.
    pub pages_freed: usize,
    pub index_entries_reclaimed: usize,
    pub pages_hinted: usize,
    pub hints_stamped: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UniqueCheckOutcome {
    NoConflict,
    VisibleConflict(RowId),
    ConcurrentConflict { row_id: RowId, holder: TxnId },
}

/// Create and persist an initial empty `PaxLeaf` root page for a new table.
pub fn init_empty_table_root(
    bp: &BufferPool,
    schema: &TableSchema,
    avg_varlen_budget: u32,
) -> Result<PageId> {
    let layout = PaxLayout::compute(bp.page_size(), schema, avg_varlen_budget)?;
    let mut allocations = bp.disk().split_pages();
    let root_id = allocations.allocate()?;
    let mut buf = PageBuf::new(bp.page_size());
    buf.with_mut(|b| {
        PaxLeafMut::init(
            b,
            root_id,
            schema,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        );
        stamp_page_checksum(b);
    });
    let lsn = bp.append_wal(TxnId::NONE, || WalRecord::PageImage {
        page_id: root_id,
        image: buf.as_slice().to_vec(),
    })?;
    buf.with_mut(|b| {
        PageHeader::write_lsn(b, lsn);
        stamp_page_checksum(b);
    });
    bp.replace_page(root_id, buf, lsn)?;
    allocations.publish();
    Ok(root_id)
}

/// Disjoint `RowId` range partitions and lightweight size estimates for parallel scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMorselPlan {
    /// Disjoint, contiguous half-open `Range<RowId>` partitions covering the requested `range`.
    pub morsels: Vec<Range<RowId>>,
    /// Estimated number of PAX leaves overlapping `range` (exact for trees of height <= 2).
    pub est_leaf_count: usize,
    /// Estimated number of live rows overlapping `range` (zero leaf I/O for height >= 2).
    pub est_row_count: usize,
    /// B+ tree height. A root leaf has height 1. An empty input range reports
    /// height 0 because planning returns before reading the tree.
    pub tree_height: usize,
}

/// Descend from `root` to the leaf `PageId` responsible for `row_id`, recording the internal path.
pub(crate) fn descend_to_leaf(
    bp: &BufferPool,
    table: &TableHandle,
    row_id: RowId,
) -> Result<(PageId, Vec<PageId>)> {
    let mut path = Vec::new();
    let (leaf_id, _) = fetch_leaf(bp, table, row_id, |page_id| path.push(page_id))?;
    Ok((leaf_id, path))
}

/// Like [`descend_to_leaf`], but keeps the latch of the leaf. Calls `passed` for each internal page.
fn fetch_leaf<'a>(
    bp: &'a BufferPool,
    table: &TableHandle,
    row_id: RowId,
    mut passed: impl FnMut(PageId),
) -> Result<(PageId, PageReadGuard<'a>)> {
    table.ensure_structure_ready()?;
    let mut cur = table.root_page();
    let mut descent = Descent::default();
    loop {
        let guard = bp.fetch_read(cur)?;
        let hdr = PageHeader::read_from(&guard, Some(cur))?;
        match hdr.page_type {
            PageType::PaxLeaf => return Ok((cur, guard)),
            PageType::BTreeInternal => {
                let internal = BTreeInternalRef::new(&guard)?;
                descent.enter(cur, internal.level())?;
                let next = internal.find_child(row_id);
                passed(cur);
                drop(guard);
                cur = next;
            }
            other => {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: format!("unexpected page type {:?} in B+ tree descent", other),
                });
            }
        }
    }
}

/// Collect all leaf `PageId`s overlapping `range` (`start..end`), following `next_leaf` pointers.
pub fn collect_leaves_in_range(
    bp: &BufferPool,
    table: &TableHandle,
    range: Range<RowId>,
) -> Result<Vec<PageId>> {
    let _smo = table.smo_lock.read().unwrap();
    collect_leaves_locked(bp, table, range)
}

/// Caller holds the table's structure lock for reading or writing.
pub(crate) fn collect_leaves_locked(
    bp: &BufferPool,
    table: &TableHandle,
    range: Range<RowId>,
) -> Result<Vec<PageId>> {
    if range.start >= range.end {
        return Ok(Vec::new());
    }
    collect_leaf_chain_locked(bp, table, range.start, Some(range.end))
}

fn collect_leaf_chain_locked(
    bp: &BufferPool,
    table: &TableHandle,
    start: RowId,
    end: Option<RowId>,
) -> Result<Vec<PageId>> {
    let (start_leaf, _) = descend_to_leaf(bp, table, start)?;
    let mut leaves = Vec::new();
    let mut cur = start_leaf;
    let mut boundary = start;
    while !cur.is_none() && end.is_none_or(|end| boundary < end) {
        stop::check()?;
        let guard = bp.fetch_read(cur)?;
        let leaf = PaxLeafRef::new(&guard)?;
        if end.is_some_and(|end| leaf.min_key() >= end) {
            break;
        }
        // An unbounded structural walk includes the terminal sentinel leaf.
        if !leaf.is_terminal_sentinel() {
            leaf.validate_scan_fence(boundary, leaves.is_empty())?;
        }
        leaves.push(cur);
        boundary = leaf.max_key();
        cur = leaf.next_leaf();
    }
    Ok(leaves)
}

/// A page, and the part of a range that lies below it.
type PageRange = (PageId, Range<RowId>);

fn collect_internal_overlapping_children(
    internal: &BTreeInternalRef<'_>,
    range: &Range<RowId>,
    out: &mut Vec<PageRange>,
) {
    let entries = internal.entries();
    let node_min = internal.min_key();
    let node_max = internal.max_key();
    let mut push_if_overlapping = |child: PageId, c_min: RowId, c_max: RowId| {
        let start = c_min.max(range.start);
        let end = c_max.min(range.end);
        if start < end {
            out.push((child, start..end));
        }
    };
    if entries.is_empty() {
        push_if_overlapping(internal.leftmost_child(), node_min, node_max);
        return;
    }
    push_if_overlapping(internal.leftmost_child(), node_min, RowId(entries[0].key));
    for i in 0..entries.len() {
        let c_min = RowId(entries[i].key);
        let c_max = if i + 1 < entries.len() {
            RowId(entries[i + 1].key)
        } else {
            node_max
        };
        push_if_overlapping(PageId(entries[i].child), c_min, c_max);
    }
}

/// The leaves below `pages`, if `levels` levels of inner pages are left. Reads two of `pages`, and two below
/// each of these: the one in the middle stands for the others, but the last one counts for itself. New
/// rows come at its end and a split leaves half of a page behind, so it can have twice as many children.
fn estimate_leaves(
    pages: &[PageRange],
    levels: usize,
    children: &mut dyn FnMut(&PageRange) -> Result<Vec<PageRange>>,
) -> Result<usize> {
    let Some((last, others)) = pages.split_last().filter(|_| levels > 0) else {
        return Ok(pages.len());
    };
    let mut leaves = estimate_leaves(&children(last)?, levels - 1, children)?;
    if !others.is_empty() {
        let middle = children(&others[others.len() / 2])?;
        let below = estimate_leaves(&middle, levels - 1, children)?;
        leaves = leaves.saturating_add(below.saturating_mul(others.len()));
    }
    Ok(leaves)
}

/// Partition `range` into up to `target_morsels` disjoint half-open `Range<RowId>` morsels
/// by walking strictly internal B+ tree nodes (zero leaf page I/O for trees of height >= 2).
pub fn split_table_morsels(
    bp: &BufferPool,
    table: &TableHandle,
    range: Range<RowId>,
    target_morsels: usize,
) -> Result<TableMorselPlan> {
    if range.start >= range.end {
        return Ok(TableMorselPlan {
            morsels: Vec::new(),
            est_leaf_count: 0,
            est_row_count: 0,
            tree_height: 0,
        });
    }
    let target = target_morsels.max(1);
    let _smo = table.smo_lock.read().unwrap();
    table.ensure_structure_ready()?;

    let root_id = table.root_page();
    let root_guard = bp.fetch_read(root_id)?;
    let hdr = PageHeader::read_from(&root_guard, Some(root_id))?;
    match hdr.page_type {
        PageType::PaxLeaf => {
            let leaf = PaxLeafRef::new(&root_guard)?;
            let live = leaf.estimated_live_rows();
            Ok(TableMorselPlan {
                morsels: vec![range],
                est_leaf_count: 1,
                est_row_count: live,
                tree_height: 1,
            })
        }
        PageType::BTreeInternal => {
            let internal = BTreeInternalRef::new(&root_guard)?;
            let mut cur_level = internal.level();
            let tree_height = cur_level as usize + 1;
            let mut frontier: Vec<PageRange> = Vec::new();
            collect_internal_overlapping_children(&internal, &range, &mut frontier);
            drop(root_guard);

            // Walk only internal nodes while `frontier` has fewer pointers than `target`.
            // When `cur_level == 1`, `frontier` holds leaf child pointers (zero leaf I/O).
            while cur_level > 1 && frontier.len() < target && !frontier.is_empty() {
                let mut next_frontier = Vec::with_capacity(frontier.len() * 4);
                for (pid, sub_range) in &frontier {
                    let guard = bp.fetch_read(*pid)?;
                    let node = BTreeInternalRef::new(&guard)?;
                    collect_internal_overlapping_children(&node, sub_range, &mut next_frontier);
                }
                frontier = next_frontier;
                cur_level -= 1;
            }

            if frontier.is_empty() {
                return Ok(TableMorselPlan {
                    morsels: Vec::new(),
                    est_leaf_count: 0,
                    est_row_count: 0,
                    tree_height,
                });
            }

            // Estimate overlapping leaf count using only internal nodes (zero leaf I/O).
            let below = usize::from(cur_level).saturating_sub(1);
            let est_leaf_count = estimate_leaves(&frontier, below, &mut |(page, range)| {
                let guard = bp.fetch_read(*page)?;
                let mut children = Vec::new();
                let node = BTreeInternalRef::new(&guard)?;
                collect_internal_overlapping_children(&node, range, &mut children);
                Ok(children)
            })?;

            let est_row_count = table.estimate_rows(est_leaf_count, bp.page_size(), &range);

            let m = target.min(frontier.len());
            let mut morsels = Vec::with_capacity(m);
            for bucket in 0..m {
                let start_idx = bucket * frontier.len() / m;
                let end_idx = (bucket + 1) * frontier.len() / m;
                if start_idx < end_idx {
                    let lo = frontier[start_idx].1.start;
                    let hi = frontier[end_idx - 1].1.end;
                    if lo < hi {
                        morsels.push(lo..hi);
                    }
                }
            }

            Ok(TableMorselPlan {
                morsels,
                est_leaf_count,
                est_row_count,
                tree_height,
            })
        }
        other => Err(Error::CorruptPage {
            page_id: root_id,
            reason: format!(
                "unexpected root page type {:?} in split_table_morsels",
                other
            ),
        }),
    }
}

/// Rows on the leaf that holds `at`, without those that were deleted or replaced.
pub(crate) fn live_rows_of_leaf(bp: &BufferPool, table: &TableHandle, at: RowId) -> Result<usize> {
    let _smo = table.smo_lock.read().unwrap();
    let (leaf, _) = descend_to_leaf(bp, table, at)?;
    let guard = bp.fetch_read(leaf)?;
    Ok(PaxLeafRef::new(&guard)?.estimated_live_rows())
}

/// Count the values on the PAX leaf that holds `at`, for optimizer statistics (ENG-6), unless `leaves`
/// has it already. Slots whose version was deleted or superseded are skipped. The rows are not checked
/// against any snapshot, so they may include uncommitted inserts: statistics are estimates, never
/// results.
///
/// Reads no overflow pages, however long the values are. See [`PaxLeafRef::sample_value`].
pub(crate) fn sample_leaf(
    bp: &BufferPool,
    table: &TableHandle,
    at: RowId,
    leaves: &mut HashSet<PageId>,
    sample: &mut TableSample,
) -> Result<()> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, at)?;
    if !leaves.insert(leaf_id) {
        return Ok(());
    }
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;
    let xmaxs = leaf.xmaxs();
    let live =
        |slot: &usize| leaf.is_occupied(*slot) && xmaxs.get(*slot).is_some_and(|&xmax| xmax == 0);
    let mut slots: Vec<_> = (0..leaf.slot_capacity()).filter(live).collect();
    // An update puts the new version of a row in any free slot.
    slots.sort_by_key(|&slot| leaf.row_ids()[slot]);
    sample.begin_leaf();
    for slot in slots {
        sample.add_row_at(leaf.row_ids()[slot]);
        // A column can be added between two leaves.
        for column in 0..sample.columns().min(schema.columns.len()) {
            sample.add_value(column, &*leaf.sample_value(&schema, column, slot)?);
        }
    }
    Ok(())
}

/// Point read by `RowId` with optional column projection.
pub fn point_get(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    projection: Option<&[usize]>,
    snap: &Snapshot,
) -> Result<Option<Row>> {
    point_get_with_sweeper(bp, txn_mgr, table, row_id, projection, snap, None)
}

pub(crate) fn point_get_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    projection: Option<&[usize]>,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
) -> Result<Option<Row>> {
    let read = point_get_within(
        bp,
        txn_mgr,
        table,
        row_id,
        projection,
        snap,
        hint_sweeper,
        None,
        &mut LastLeaf::default(),
    )?;
    Ok(read.row())
}

/// Reads rows one after the other, and finds neighbours in the same copy of their leaf. See
/// [`LastLeaf`] for when this may be used.
pub(crate) struct NearbyRows {
    schema: TableSchema,
    last: LastLeaf,
}

impl NearbyRows {
    pub(crate) fn new(table: &TableHandle) -> Self {
        Self {
            schema: table.schema_snapshot(),
            last: LastLeaf::default(),
        }
    }

    /// Like [`point_get_with_sweeper`], always for the same `table` and `snap`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn get(
        &mut self,
        bp: &BufferPool,
        txn_mgr: &TxnManager,
        table: &TableHandle,
        row_id: RowId,
        projection: Option<&[usize]>,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
    ) -> Result<Option<Row>> {
        if let Some(page) = self.last.kept() {
            let leaf = PaxLeafRef::new(page)?;
            if leaf.min_key() <= row_id && row_id < leaf.max_key() {
                let Some(slot) = visible_slot(&leaf, txn_mgr, row_id, snap) else {
                    return Ok(None);
                };
                let values = leaf.read_row(&self.schema, slot, projection, &bp.overflow_store())?;
                return Ok(Some(Row { row_id, values }));
            }
        }
        let read = point_get_within(
            bp,
            txn_mgr,
            table,
            row_id,
            projection,
            snap,
            hint_sweeper,
            None,
            &mut self.last,
        )?;
        Ok(read.row())
    }
}

/// The slot with the version of a row that `snap` sees.
fn visible_slot(
    leaf: &PaxLeafRef<'_>,
    txn_mgr: &TxnManager,
    row_id: RowId,
    snap: &Snapshot,
) -> Option<usize> {
    let mut slots = Vec::new();
    leaf.find_slots_for_row_id(row_id, &mut slots);
    slots.into_iter().map(usize::from).find(|&slot| {
        let (xmin, xmax) = (TxnId(leaf.xmins()[slot]), TxnId(leaf.xmaxs()[slot]));
        txn_mgr.is_visible(xmin, xmax, snap)
    })
}

/// Result of [`point_get_within`].
pub(crate) enum PointRead {
    Row(Row),
    /// The snapshot sees no such row.
    Missing,
    /// The long values of the row need more bytes than allowed. They were not read.
    TooLong,
}

impl PointRead {
    fn row(self) -> Option<Row> {
        match self {
            Self::Row(row) => Some(row),
            Self::Missing | Self::TooLong => None,
        }
    }
}

/// [`point_get_with_sweeper`], but leaves a row alone if its projected values outside the leaf need
/// more than `max_bytes_elsewhere`. See [`PaxLeafRef::bytes_elsewhere`]. Tells `last` which leaf it was.
#[allow(clippy::too_many_arguments)]
pub(crate) fn point_get_within(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    projection: Option<&[usize]>,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    max_bytes_elsewhere: Option<usize>,
    last: &mut LastLeaf,
) -> Result<PointRead> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, guard) = fetch_leaf(bp, table, row_id, |_| {})?;
    let (found_row, enqueue_for_hints) = {
        let leaf = PaxLeafRef::new(&guard)?;
        last.visit(leaf_id, &guard);
        match visible_slot(&leaf, txn_mgr, row_id, snap) {
            None => (PointRead::Missing, false),
            Some(s) => {
                let unhinted_committed = hint_sweeper.is_some()
                    && leaf.active_delete_count() == 0
                    && TxnId(leaf.xmins()[s]) != snap.own_txn_id
                    && (leaf.max_commit_ts() == 0 || !bitmap_get(leaf.xmin_hint_bitmap(), s));
                let too_long = match max_bytes_elsewhere {
                    Some(max) => leaf.bytes_elsewhere(&schema, s, projection)? > max,
                    None => false,
                };
                let found = if too_long {
                    PointRead::TooLong
                } else {
                    let values = leaf.read_row(&schema, s, projection, &bp.overflow_store())?;
                    PointRead::Row(Row { row_id, values })
                };
                (found, unhinted_committed)
            }
        }
    };
    drop(guard);
    if enqueue_for_hints && let Some(sweeper) = hint_sweeper {
        sweeper.on_point_read_unhinted_leaf(leaf_id);
    }
    Ok(found_row)
}

/// Inspect all occupied PAX slots of `candidate_row_id` to determine whether any live or
/// concurrently-written version holds the exact encoded key prefix `target_prefix` on `column_indices`.
pub(crate) fn check_row_unique_conflict(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    candidate_row_id: RowId,
    column_indices: &[usize],
    target_prefix: &[u8],
    snap: &Snapshot,
) -> Result<UniqueCheckOutcome> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, candidate_row_id)?;
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;

    let mut matches = Vec::new();
    leaf.find_slots_for_row_id(candidate_row_id, &mut matches);
    if matches.is_empty() {
        return Ok(UniqueCheckOutcome::NoConflict);
    }

    let ovf_reader = bp.overflow_store();
    let mut concurrent: Option<TxnId> = None;
    for slot in matches {
        let s = slot as usize;
        let xmin = TxnId(leaf.xmins()[s]);
        let xmax = TxnId(leaf.xmaxs()[s]);
        let state = txn_mgr.classify_unique_slot(xmin, xmax, snap);
        if state == UniqueSlotState::Ignored {
            continue;
        }
        let vals = leaf.read_row(&schema, s, Some(column_indices), &ovf_reader)?;
        if encode_key_prefix(&vals) != target_prefix {
            continue;
        }
        match state {
            UniqueSlotState::Visible => {
                return Ok(UniqueCheckOutcome::VisibleConflict(candidate_row_id));
            }
            UniqueSlotState::Concurrent(holder) => {
                concurrent = Some(holder);
            }
            UniqueSlotState::Ignored => {}
        }
    }
    if let Some(holder) = concurrent {
        Ok(UniqueCheckOutcome::ConcurrentConflict {
            row_id: candidate_row_id,
            holder,
        })
    } else {
        Ok(UniqueCheckOutcome::NoConflict)
    }
}

/// Whether a row has the key `prefix` in `column_indices`, see [`TxnManager::key_claim`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn row_key_claim(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    column_indices: &[usize],
    prefix: &[u8],
    read_ts: u64,
    first_checked: TxnId,
) -> Result<KeyClaim> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, row_id)?;
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;
    let mut slots = Vec::new();
    leaf.find_slots_for_row_id(row_id, &mut slots);
    let mut result = KeyClaim::None;
    for slot in slots.into_iter().map(usize::from) {
        let (xmin, xmax) = (TxnId(leaf.xmins()[slot]), TxnId(leaf.xmaxs()[slot]));
        let claim = txn_mgr.key_claim(xmin, xmax, read_ts, first_checked);
        if claim == KeyClaim::None {
            continue;
        }
        let key = leaf.read_row(&schema, slot, Some(column_indices), &bp.overflow_store())?;
        if encode_key_prefix(&key) == prefix {
            result = claim;
            if claim == KeyClaim::Held {
                break;
            }
        }
    }
    Ok(result)
}

/// Pass the index entries of the leaf that is responsible for `from` to `add`, in no order, and
/// return the first row ID after the leaf. Only of rows from `from` until `end`. Versions that no
/// snapshot can see are left out: vacuum would remove their entries, and their keys can be too large
/// for the index. If `add` returns `false`, this stops and returns `None`.
pub(crate) fn leaf_index_entries(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    column_indices: &[usize],
    from: RowId,
    end: RowId,
    mut add: impl FnMut(&[u8]) -> bool,
) -> Result<Option<RowId>> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, from)?;
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;
    // The caller goes on behind this leaf, so that has to be after `from`.
    leaf.validate_scan_fence(from, true)?;
    let dead = txn_mgr.classify_vacuum_slots(&leaf).dead_slots;
    for slot in 0..leaf.slot_capacity() {
        let row_id = RowId(leaf.row_ids()[slot]);
        if !leaf.is_occupied(slot)
            || !(from..end).contains(&row_id)
            || dead.binary_search(&(slot as u16)).is_ok()
        {
            continue;
        }
        stop::check()?;
        let key = leaf.read_row(&schema, slot, Some(column_indices), &bp.overflow_store())?;
        if !add(&encode_index_entry(&key, row_id, bp.page_size())?) {
            return Ok(None);
        }
    }
    Ok(Some(leaf.max_key()))
}

/// Return `true` iff `row_id` currently has at least one occupied slot on its PAX leaf
/// whose projected `column_indices` encode to `target_prefix`. Used by secondary index `VACUUM`.
///
/// Deliberately ignores `xmin`/`xmax` visibility: any occupied slot carrying the prefix keeps
/// the entry alive, which is what lets a concurrent or uncommitted writer be safe.
///
/// **Invariant this rests on:** a base-row mutation that runs *outside*
/// [`TableHandle::index_maintenance_lock`] may only ever remove prefixes from a `RowId`, never
/// add one. The three paths that mutate leaf slots without that exclusion all satisfy it,
/// because none of them writes a *value* into a slot:
///
/// * `delete` ([`delete_row`]) only calls `PaxLeafMut::mark_deleted`, which stamps `xmax`. The
///   slot stays occupied carrying exactly the values it already had, so the prefix set is
///   unchanged (and, since this function ignores visibility, so is its answer).
/// * transaction undo ([`undo_rows`]) calls `clear_slot` for slots this txn created — which
///   *removes* prefixes — or `clear_xmax` for slots it merely deleted, which rewrites only the
///   visibility word and leaves the values in place.
/// * base-table `VACUUM` ([`vacuum_table`], and the in-line reclamation on `insert`'s
///   compaction path) uses the same two primitives: `clear_slot` on dead slots and
///   `clear_xmax` on aborted-`xmax` slots. Both only remove prefixes or leave them alone.
///
/// Only `insert` and `update` can introduce a prefix, and both hold the lock shared. A new or
/// changed mutation path that can make this function's answer flip `false -> true` must take
/// the lock too, or `VACUUM` can prune an entry that became live again.
pub(crate) fn row_has_live_key(
    bp: &BufferPool,
    table: &TableHandle,
    row_id: RowId,
    column_indices: &[usize],
    target_prefix: &[u8],
) -> Result<bool> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, row_id)?;
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;

    let mut matches = Vec::new();
    leaf.find_slots_for_row_id(row_id, &mut matches);
    if matches.is_empty() {
        return Ok(false);
    }
    let ovf_reader = bp.overflow_store();
    for slot in matches {
        let vals = leaf.read_row(&schema, slot as usize, Some(column_indices), &ovf_reader)?;
        if encode_key_prefix(&vals) == target_prefix {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Publish a compacted PAX leaf image and retire the overflow chains it abandons.
///
/// The image and the retirement of `freed_chain_heads` ride in one record, because neither
/// half is safe alone: an image that installs without naming the chains it drops leaves them
/// allocated with nothing referencing them and nothing able to reclaim them, and a retirement
/// that installs without the image leaves the live leaf pointing at free pages.
///
/// Once the record is in the log, the leaf gets the image whatever happens next. The image gives
/// the rows new slots, and later records name slots, so a leaf that stayed as it was would no
/// longer match the log. Only then is the record made durable, which the reclamation needs.
///
/// A failure of that is an error, although the leaf is compacted. The pages are retired in the
/// log, so recovery returns them to the free list (a checkpoint before that happens is the one
/// case that leaks them).
///
/// The caller holds `smo_lock` for writing.
fn publish_compacted_leaf(
    bp: &BufferPool,
    guard: &mut PageWriteGuard<'_>,
    table: &TableHandle,
    page_id: PageId,
    compacted: PageBuf,
    freed_chain_heads: &[PageId],
    new_chains: &mut DefaultChains<'_>,
) -> Result<Lsn> {
    let mut retired_overflow = Vec::new();
    for &head in freed_chain_heads {
        bp.collect_overflow_chain(head, &mut retired_overflow)?;
    }
    publish_leaf_image(
        bp,
        guard,
        table,
        page_id,
        compacted,
        retired_overflow,
        new_chains,
    )
}

/// The overflow chains of long defaults in a leaf that is rebuilt. They are given back unless the
/// log gets the leaf.
struct DefaultChains<'a> {
    bp: &'a BufferPool,
    table_id: TableId,
    heads: Vec<PageId>,
}

impl<'a> DefaultChains<'a> {
    fn new(bp: &'a BufferPool, table_id: TableId) -> Self {
        let heads = Vec::new();
        Self {
            bp,
            table_id,
            heads,
        }
    }

    /// The log has a leaf that refers to them now.
    fn publish(&mut self) {
        self.heads.clear();
    }
}

impl OverflowWriter for DefaultChains<'_> {
    fn write_overflow(&mut self, table_id: TableId, data: &[u8]) -> Result<PageId> {
        let head = self.bp.write_overflow_chain(table_id, data)?;
        self.heads.push(head);
        Ok(head)
    }
}

impl Drop for DefaultChains<'_> {
    fn drop(&mut self) {
        let mut pages = Vec::new();
        for &head in &self.heads {
            // A chain that cannot be read any more stays. `pax-inspect verify` reports its pages.
            let known = pages.len();
            if self.bp.collect_overflow_chain(head, &mut pages).is_err() {
                pages.truncate(known);
            }
        }
        self.bp.abandon_pages(self.table_id, &pages);
    }
}

/// The part of [`publish_compacted_leaf`] after the abandoned pages are known.
fn publish_leaf_image(
    bp: &BufferPool,
    guard: &mut PageWriteGuard<'_>,
    table: &TableHandle,
    page_id: PageId,
    mut compacted: PageBuf,
    mut retired: Vec<PageId>,
    new_chains: &mut DefaultChains<'_>,
) -> Result<Lsn> {
    // Ascending and unique is the record encoding's contract.
    retired.sort_unstable();
    retired.dedup();
    let _room = bp.admit(0, 1, page_list_bytes(&retired))?;
    let lsn = bp.append_wal(TxnId::NONE, || WalRecord::LeafCompaction {
        table_id: table.table_id,
        page_id,
        image: compacted.as_slice().to_vec(),
        retired_overflow: retired.clone(),
    })?;
    new_chains.publish();
    compacted.with_mut(|b| {
        PageHeader::write_lsn(b, lsn);
        stamp_page_checksum(b);
    });
    guard.replace_buf(compacted, lsn);
    table.bump_smo_epoch();
    if !retired.is_empty() {
        // Syncs the log first. A compaction that retires nothing stays out of that.
        bp.retire_pages(&retired, lsn)?;
    }
    Ok(lsn)
}

/// At most what a list of pages needs in the log.
pub(crate) fn page_list_bytes(pages: &[PageId]) -> u64 {
    4 * pages.len() as u64
}

fn row_has_overflow(page_size: usize, schema: &TableSchema, values: &[Value]) -> bool {
    let longest = longest_in_leaf(page_size, schema, values);
    values.iter().any(|value| varlen_bytes(value) > longest)
}

/// Insert a new row version `(row_id, values)` under `txn_id`.
/// Automatically performs vacuum/compaction or B+ tree leaf splitting when the target page is full.
pub fn insert_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    values: &[Value],
    txn_id: TxnId,
) -> Result<InsertOutcome> {
    let schema = table.schema_snapshot();
    schema.validate_row(values)?;
    // The row is written before its record.
    bp.make_log_room()?;

    // Fast path: optimistic shared SMO lock + exclusive leaf latch.
    {
        let _smo = table.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, table, row_id)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let can_fit = {
            let leaf = PaxLeafRef::new(&guard)?;
            let free_slot = leaf.occupied_count() < leaf.slot_capacity();
            let schema_ok = leaf.num_columns() >= schema.columns.len();
            free_slot && schema_ok
        };
        if can_fit {
            let mut ovf = bp.overflow_store();
            let res = guard.change(|b| {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.insert_row(&schema, row_id, txn_id, values, &mut ovf)
            });
            match res {
                Ok((slot, old)) => {
                    log_inserted_slot(
                        bp,
                        &mut guard,
                        table.table_id,
                        leaf_id,
                        slot,
                        row_id,
                        &schema,
                        values,
                        txn_id,
                        old,
                    )?;
                    return Ok(InsertOutcome {
                        page_id: leaf_id,
                        slot,
                        root_changed: false,
                    });
                }
                Err(Error::PageFull { .. }) => {
                    // Fall through to SMO write-locked vacuum / compaction / split path.
                }
                Err(e) => return Err(e),
            }
        }
    }

    // Slow path: exclusive SMO lock for compaction and/or B+ tree leaf split.
    let _smo = table.smo_lock.write().unwrap();
    insert_row_under_smo_write(bp, txn_mgr, table, &schema, row_id, values, txn_id)
}

/// Log a row that is in the page already. The caller has made room in the log before.
#[allow(clippy::too_many_arguments)]
fn log_inserted_slot(
    bp: &BufferPool,
    guard: &mut crate::storage::buffer_pool::PageWriteGuard<'_>,
    table_id: TableId,
    page_id: PageId,
    slot: u16,
    row_id: RowId,
    schema: &TableSchema,
    values: &[Value],
    txn_id: TxnId,
    old: OldBytes,
) -> Result<()> {
    if row_has_overflow(bp.page_size(), schema, values) {
        // Log undo anchor with txn_id first, then full page image with exact overflow VarSlot pointers.
        let _undo_lsn = bp.append_wal_buffered(txn_id, || WalRecord::InsertSlot {
            table_id,
            page_id,
            slot,
            row_id,
            values: Vec::new(),
            // The image comes before the leaf can be written.
            old: OldBytes::default(),
        })?;
        let img_lsn = bp.append_wal_buffered(TxnId::NONE, || WalRecord::PageImage {
            page_id,
            image: guard.to_vec(),
        })?;
        guard.set_lsn(img_lsn);
        guard.image_logged(img_lsn);
    } else {
        let record = WalRecord::InsertSlot {
            table_id,
            page_id,
            slot,
            row_id,
            values: values.to_vec(),
            old,
        };
        guard.log_change(txn_id, record)?;
    }
    Ok(())
}

/// Whether `leaf` lacks columns of `schema` and has room to add them for all its rows. Otherwise
/// it stays as it is until an insert or update splits it.
fn can_widen(leaf: &PaxLeafRef<'_>, table: &TableHandle, schema: &TableSchema) -> Result<bool> {
    Ok(leaf.num_columns() < schema.columns.len()
        && leaf.fits_schema(schema, table.avg_varlen_budget)?)
}

// Only a full leaf warrants a retry. In particular a rejected overflow allocation
// must return to the transaction without attempting a compaction or split.
fn slot_if_fits(result: Result<(u16, OldBytes)>) -> Result<Option<(u16, OldBytes)>> {
    match result {
        Ok(slot) => Ok(Some(slot)),
        Err(Error::PageFull { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn insert_row_under_smo_write(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    schema: &TableSchema,
    row_id: RowId,
    values: &[Value],
    txn_id: TxnId,
) -> Result<InsertOutcome> {
    let mut root_changed = false;
    let incoming = IncomingRow::new(bp.page_size(), schema, row_id, values);

    // Each round splits the leaf. Usually one is enough, but a leaf of narrow rows needs several
    // if many columns were added since.
    for _attempt in 0..16 {
        let (leaf_id, path) = descend_to_leaf(bp, table, row_id)?;

        // Try direct insert first (another thread may have just split before we got SMO lock).
        {
            let mut guard = bp.fetch_write(leaf_id)?;
            let mut ovf = bp.overflow_store();
            let direct = guard.change(|b| {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.insert_row(schema, row_id, txn_id, values, &mut ovf)
            });
            if let Some((slot, old)) = slot_if_fits(direct)? {
                log_inserted_slot(
                    bp,
                    &mut guard,
                    table.table_id,
                    leaf_id,
                    slot,
                    row_id,
                    schema,
                    values,
                    txn_id,
                    old,
                )?;
                return Ok(InsertOutcome {
                    page_id: leaf_id,
                    slot,
                    root_changed,
                });
            }

            // Step 1: Vacuum dead MVCC versions + compact heap & upgrade schema if needed.
            let vplan = txn_mgr.classify_vacuum_slots(&PaxLeafRef::new(&guard)?);
            let mut freed_ovfs = Vec::new();
            let reclaimed = vplan.dead_slots.len();
            let aborted_xmax_cleared = vplan.aborted_xmax_slots.len();
            let needs_compact = reclaimed > 0
                || aborted_xmax_cleared > 0
                || PaxLeafRef::new(&guard)?.heap_dead_bytes() > 0
                || can_widen(&PaxLeafRef::new(&guard)?, table, schema)?
                || PaxLeafRef::new(&guard)?.needs_layout_for(
                    schema,
                    table.avg_varlen_budget,
                    incoming,
                )?;

            if needs_compact {
                // Keep the live frame unchanged until the compacted image is WAL-logged.
                let mut staged = PageBuf::from_bytes(&guard);
                staged.with_mut(|b| -> Result<()> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    for slot in vplan.dead_slots {
                        leaf.clear_slot(schema, slot, &mut freed_ovfs)?;
                    }
                    for slot in vplan.aborted_xmax_slots {
                        leaf.clear_xmax(slot);
                    }
                    Ok(())
                })?;
                let hint_plan = txn_mgr.plan_hint_stamps_exact(&PaxLeafRef::new(&staged)?);
                if hint_plan.needs_update {
                    staged.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        if hint_plan.slots_hinted > 0 {
                            leaf.apply_xmin_hints(&hint_plan.hint_words, hint_plan.max_commit_ts);
                        } else {
                            leaf.bump_max_commit_ts(hint_plan.max_commit_ts);
                        }
                        Ok(())
                    })?;
                }
                let mut chains = DefaultChains::new(bp, table.table_id);
                let mut compacted = PaxLeafRef::new(&staged)?.build_compacted_for(
                    schema,
                    table.avg_varlen_budget,
                    true,
                    Some(incoming),
                    &mut chains,
                    Lsn::ZERO,
                )?;
                if let Some(exact_max_commit_ts) = hint_plan.exact_max_commit_ts {
                    compacted.with_mut(|b| -> Result<()> {
                        PaxLeafMut::open(b)?.set_max_commit_ts(exact_max_commit_ts);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                }
                publish_compacted_leaf(
                    bp,
                    &mut guard,
                    table,
                    leaf_id,
                    compacted,
                    &freed_ovfs,
                    &mut chains,
                )?;

                // Retry insert after compaction!
                let mut ovf = bp.overflow_store();
                let after_compact = guard.change(|b| {
                    let mut leaf = PaxLeafMut::open(b)?;
                    leaf.insert_row(schema, row_id, txn_id, values, &mut ovf)
                });
                if let Some((slot, old)) = slot_if_fits(after_compact)? {
                    log_inserted_slot(
                        bp,
                        &mut guard,
                        table.table_id,
                        leaf_id,
                        slot,
                        row_id,
                        schema,
                        values,
                        txn_id,
                        old,
                    )?;
                    return Ok(InsertOutcome {
                        page_id: leaf_id,
                        slot,
                        root_changed,
                    });
                }
            }
        }

        // Step 2: Leaf is still full after vacuum/compaction -> split the PAX leaf page!
        let _room = admit_split(bp, path.len())?;
        let mut allocations = bp.disk().split_pages();
        let right_page_id = allocations.allocate()?;
        let mut chains = DefaultChains::new(bp, table.table_id);
        // The hint sweeper does not take the SMO lock. Keep these leaf latches from snapshot
        // through installation so a late hint stamp cannot be overwritten by a stale image.
        let mut left_guard = bp.fetch_write(leaf_id)?;
        let (split_key, left_buf, right_buf, old_next_leaf, full_leaf_rows) = {
            let leaf = PaxLeafRef::new(&left_guard)?;
            let old_next = leaf.next_leaf();
            let (sk, lb, rb) = leaf.split(
                schema,
                right_page_id,
                table.avg_varlen_budget,
                incoming,
                &mut chains,
                Lsn::ZERO,
            )?;
            (sk, lb, rb, old_next, leaf.estimated_live_rows())
        };

        let mut pages = vec![(leaf_id, left_buf), (right_page_id, right_buf)];
        let mut next_guard = if old_next_leaf.is_none() {
            None
        } else {
            Some(bp.fetch_write(old_next_leaf)?)
        };
        if let Some(guard) = &next_guard {
            let mut next = PageBuf::from_bytes(guard);
            next.with_mut(|buf| -> Result<()> {
                PaxLeafMut::open(buf)?.set_prev_leaf(right_page_id);
                Ok(())
            })?;
            pages.push((old_next_leaf, next));
        }
        #[cfg(test)]
        if let Some(hook) = table.test_split_snapshot_hook.lock().unwrap().take() {
            hook(leaf_id);
        }

        let new_root = plan_parent_insert(
            bp,
            table,
            &path,
            leaf_id,
            split_key,
            right_page_id,
            &mut pages,
            &mut allocations,
        )?;
        let split_lsn = bp.append_wal(TxnId::NONE, || WalRecord::TreeSplit {
            table_id: table.table_id,
            new_root,
            pages: pages.iter().map(|(id, buf)| (*id, buf.to_vec())).collect(),
        })?;
        allocations.publish();
        chains.publish();
        for (page_id, mut buf) in pages {
            buf.with_mut(|bytes| {
                PageHeader::write_lsn(bytes, split_lsn);
                stamp_page_checksum(bytes);
            });
            if page_id == leaf_id {
                left_guard.replace_buf(buf, split_lsn);
            } else if page_id == old_next_leaf {
                next_guard.as_mut().unwrap().replace_buf(buf, split_lsn);
            } else if let Err(err) = bp.replace_page(page_id, buf, split_lsn) {
                table.structure_failed.store(true, Ordering::Release);
                return Err(err);
            }
        }
        if !new_root.is_none() {
            table.root_page_id.store(new_root.0, Ordering::Release);
            root_changed = true;
        }
        table.bump_smo_epoch();
        table.observe_full_leaf(full_leaf_rows);
    }

    Err(Error::PageFull {
        page_id: table.root_page(),
    })
}

/// Room for splitting a leaf with `levels` internal pages above it: a new page on each level and a
/// new root, and in the log all of them, those that they split from, and the next leaf.
pub(crate) fn admit_split(bp: &BufferPool, levels: usize) -> Result<Option<Room>> {
    bp.admit(levels + 2, 2 * levels + 4, 0)
}

/// Stage the routing changes for the split before writing any of them to the WAL.
#[allow(clippy::too_many_arguments)]
fn plan_parent_insert(
    bp: &BufferPool,
    table: &TableHandle,
    path: &[PageId],
    mut left_child: PageId,
    mut key: RowId,
    mut right_child: PageId,
    pages: &mut Vec<(PageId, PageBuf)>,
    allocations: &mut crate::storage::disk::SplitPages<'_>,
) -> Result<PageId> {
    let mut level = 1u16;
    for &parent_id in path.iter().rev() {
        let guard = bp.fetch_read(parent_id)?;
        let internal = BTreeInternalRef::new(&guard)?;
        if !internal.is_full() {
            let mut parent = PageBuf::from_bytes(&guard);
            parent
                .with_mut(|buf| BTreeInternalMut::open(buf)?.insert_separator(key, right_child))?;
            pages.push((parent_id, parent));
            return Ok(PageId::NONE);
        }

        let new_right_id = allocations.allocate()?;
        let (promoted, left, right) =
            internal.split_with_insert(new_right_id, key, right_child, Lsn::ZERO)?;
        pages.extend([(parent_id, left), (new_right_id, right)]);
        left_child = parent_id;
        key = promoted;
        right_child = new_right_id;
        level += 1;
    }

    let new_root_id = allocations.allocate()?;
    let mut root = PageBuf::new(bp.page_size());
    root.with_mut(|buf| {
        BTreeInternalMut::init(
            buf,
            new_root_id,
            table.table_id,
            level,
            left_child,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        )
        .insert_separator(key, right_child)
    })?;
    pages.push((new_root_id, root));
    Ok(new_root_id)
}

/// Point update of one or more columns on `row_id`.
/// - Same-transaction row (`xmin == own_txn_id && xmax == 0`): updates in place if space fits.
/// - Cross-transaction row: enforces First-Updater-Wins conflict check, sets `xmax` on old version,
///   and appends a new MVCC version slot.
pub fn update_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    updates: &[(usize, Value)],
    snap: &Snapshot,
) -> Result<Option<UpdateOutcome>> {
    let schema = table.schema_snapshot();
    for &(col_idx, ref val) in updates {
        if col_idx >= schema.columns.len() {
            return Err(Error::InvalidSchema(format!(
                "column index {col_idx} out of bounds"
            )));
        }
        val.validate_for_column(&schema.columns[col_idx])?;
    }
    // The row is written before its record.
    bp.make_log_room()?;

    let (old_values, new_values) = {
        let _smo = table.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, table, row_id)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let ovf_reader = bp.overflow_store();

        let (found_slot, old_vals, same_txn) = {
            let leaf = PaxLeafRef::new(&guard)?;
            let mut matches = Vec::new();
            leaf.find_slots_for_row_id(row_id, &mut matches);
            let mut target = None;
            for slot in matches {
                let s = slot as usize;
                let xmin = TxnId(leaf.xmins()[s]);
                let xmax = TxnId(leaf.xmaxs()[s]);
                if txn_mgr.check_modifiable(row_id.0, xmin, xmax, snap)? {
                    let vals = leaf.read_row(&schema, s, None, &ovf_reader)?;
                    target = Some((slot, vals, xmin == snap.own_txn_id && xmax.is_none()));
                    break;
                }
            }
            match target {
                Some(t) => t,
                None => return Ok(None),
            }
        };

        let mut new_vals = old_vals.clone();
        for &(col_idx, ref val) in updates {
            new_vals[col_idx] = val.clone();
        }

        // Fast path A: Same-transaction in-place update!
        if same_txn && !row_has_overflow(bp.page_size(), &schema, &new_vals) {
            let mut ovf_writer = bp.overflow_store();
            let inplace_res = guard.change(|b| {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.update_in_place(&schema, found_slot, updates, &mut ovf_writer)
            });
            if let Ok(((), old)) = inplace_res {
                let record = WalRecord::UpdateColumns {
                    table_id: table.table_id,
                    page_id: leaf_id,
                    slot: found_slot,
                    updates: updates
                        .iter()
                        .map(|(col, value)| (*col as u16, value.clone()))
                        .collect(),
                    old,
                };
                guard.log_change(snap.own_txn_id, record)?;
                return Ok(Some(UpdateOutcome {
                    page_id: leaf_id,
                    old_values: old_vals.clone(),
                    new_values: new_vals,
                    in_place: true,
                    root_changed: false,
                }));
            }
        }

        // Cross-transaction MVCC path (or same-txn that needs compaction/split):
        // Mark old version deleted under exclusive leaf latch first so no concurrent writer races.
        let ((), old) = guard.change(|b| {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.mark_deleted(found_slot, snap.own_txn_id);
            Ok(())
        })?;
        let record = WalRecord::MarkDeleted {
            table_id: table.table_id,
            page_id: leaf_id,
            slot: found_slot,
            xmax: snap.own_txn_id,
            old,
        };
        guard.log_change(snap.own_txn_id, record)?;

        // Fast path B: Try inserting the new MVCC version into the SAME leaf while still latched!
        let mut ovf_writer = bp.overflow_store();
        let same_page_ins = guard.change(|b| {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.insert_row(&schema, row_id, snap.own_txn_id, &new_vals, &mut ovf_writer)
        });
        if let Some((new_slot, old)) = slot_if_fits(same_page_ins)? {
            log_inserted_slot(
                bp,
                &mut guard,
                table.table_id,
                leaf_id,
                new_slot,
                row_id,
                &schema,
                &new_vals,
                snap.own_txn_id,
                old,
            )?;
            return Ok(Some(UpdateOutcome {
                page_id: leaf_id,
                old_values: old_vals,
                new_values: new_vals,
                in_place: false,
                root_changed: false,
            }));
        }

        (old_vals, new_vals)
    };

    // Slow path: leaf was full -> insert new MVCC version via compaction/split.
    let ins = insert_row(bp, txn_mgr, table, row_id, &new_values, snap.own_txn_id)?;
    Ok(Some(UpdateOutcome {
        page_id: ins.page_id,
        old_values,
        new_values,
        in_place: false,
        root_changed: ins.root_changed,
    }))
}

/// Logical MVCC delete of `row_id` without moving data.
///
/// When `capture_old_values` is `false` (unwatched base table), skips reading the row payload and
/// any overflow chains and returns an empty `old_values`.
pub fn delete_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    snap: &Snapshot,
    capture_old_values: bool,
) -> Result<Option<DeleteOutcome>> {
    // The row is marked before its record is written.
    bp.make_log_room()?;
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table, row_id)?;
    let mut guard = bp.fetch_write(leaf_id)?;
    let ovf_reader = bp.overflow_store();

    let (found_slot, old_vals) = {
        let leaf = PaxLeafRef::new(&guard)?;
        let mut matches = Vec::new();
        leaf.find_slots_for_row_id(row_id, &mut matches);
        let mut target = None;
        for slot in matches {
            let s = slot as usize;
            let xmin = TxnId(leaf.xmins()[s]);
            let xmax = TxnId(leaf.xmaxs()[s]);
            if txn_mgr.check_modifiable(row_id.0, xmin, xmax, snap)? {
                let vals = if capture_old_values {
                    leaf.read_row(&schema, s, None, &ovf_reader)?
                } else {
                    Vec::new()
                };
                target = Some((slot, vals));
                break;
            }
        }
        match target {
            Some(t) => t,
            None => return Ok(None),
        }
    };

    let ((), old) = guard.change(|b| {
        let mut leaf = PaxLeafMut::open(b)?;
        leaf.mark_deleted(found_slot, snap.own_txn_id);
        Ok(())
    })?;
    let record = WalRecord::MarkDeleted {
        table_id: table.table_id,
        page_id: leaf_id,
        slot: found_slot,
        xmax: snap.own_txn_id,
        old,
    };
    guard.log_change(snap.own_txn_id, record)?;

    Ok(Some(DeleteOutcome {
        old_values: old_vals,
    }))
}

/// Immediately undo an aborted transaction's in-page modifications of `rows`. Each leaf is written
/// once, however many of the rows it has. Returns the pages that had some.
pub(crate) fn undo_rows(
    bp: &BufferPool,
    table: &TableHandle,
    mut rows: Vec<RowId>,
    txn_id: TxnId,
) -> Result<Vec<PageId>> {
    rows.sort_unstable();
    rows.dedup();
    let mut undone = Vec::new();
    let mut rest = rows.as_slice();
    while let Some(&first) = rest.first() {
        // Taken for each leaf, so that others get their turn.
        let _smo = table.smo_lock.write().unwrap();
        let schema = table.schema_snapshot();
        let (page_id, _) = descend_to_leaf(bp, table, first)?;
        let mut guard = bp.fetch_write(page_id)?;
        let page = PaxLeafRef::new(&guard)?;
        let occupied = || (0..page.slot_capacity()).filter(|&slot| page.is_occupied(slot));
        // A leaf has a contiguous range of row IDs, so all rows up to its last one are here or
        // nowhere. Later ones may be here too, but then they have no slot.
        let last = occupied().map(|slot| page.row_ids()[slot]).max();
        let here = rest.partition_point(|row| Some(row.0) <= last).max(1);
        let (batch, later) = rest.split_at(here);
        rest = later;
        let slots: Vec<usize> = occupied()
            .filter(|&slot| page.xmins()[slot] == txn_id.0 || page.xmaxs()[slot] == txn_id.0)
            .filter(|&slot| batch.binary_search(&RowId(page.row_ids()[slot])).is_ok())
            .collect();
        if slots.is_empty() {
            continue;
        }

        let mut image = PageBuf::from_bytes(&guard);
        let mut freed_overflows = Vec::new();
        image.with_mut(|buf| -> Result<()> {
            let mut leaf = PaxLeafMut::open(buf)?;
            for slot in slots {
                if leaf.as_ref().xmins()[slot] == txn_id.0 {
                    leaf.clear_slot(&schema, slot as u16, &mut freed_overflows)?;
                } else {
                    leaf.clear_xmax(slot as u16);
                }
            }
            Ok(())
        })?;
        let mut chains = DefaultChains::new(bp, table.table_id);
        publish_compacted_leaf(
            bp,
            &mut guard,
            table,
            page_id,
            image,
            &freed_overflows,
            &mut chains,
        )?;
        undone.push(page_id);
    }
    Ok(undone)
}

/// The most leaves that [`vacuum_leaves`] cleans at a time.
pub(crate) const VACUUM_BATCH_LEAVES: usize = 16;
/// It also stops at the first leaf after this time, because writers wait for it.
const VACUUM_BATCH_TIME: Duration = Duration::from_millis(1);

/// How far a vacuum has got in the leaves of a table. It remembers a key and no page, because the
/// tree changes between two batches.
#[derive(Debug, Clone)]
pub(crate) struct LeafVacuum {
    /// Where to go on, `None` after the last leaf.
    next: Option<RowId>,
    /// The number of this vacuum, once it has begun.
    vacuum: Option<u64>,
    leaves: u64,
    live_rows: u64,
}

impl Default for LeafVacuum {
    fn default() -> Self {
        Self {
            next: Some(RowId(0)),
            vacuum: None,
            leaves: 0,
            live_rows: 0,
        }
    }
}

impl LeafVacuum {
    pub(crate) fn is_done(&self) -> bool {
        self.next.is_none()
    }
}

/// Give threads that wait for a lock the chance to take it before this one takes it again. Waking
/// up takes them longer than a `yield_now` here, so they would lose the race for many batches.
pub(crate) fn let_others_in() {
    std::thread::sleep(Duration::from_micros(50));
}

/// Vacuum all dead MVCC versions, reclaim overflow chains, compact fragmented or
/// older-schema-version PAX leaf pages, free empty ones, and stamp committed `xmin` hint bits.
pub fn vacuum_table(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
) -> Result<VacuumStats> {
    vacuum_table_with_sweeper(bp, txn_mgr, table, None)
}

pub(crate) fn vacuum_table_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    hint_sweeper: Option<&HintSweeper>,
) -> Result<VacuumStats> {
    let mut stats = VacuumStats::default();
    let mut progress = LeafVacuum::default();
    loop {
        vacuum_leaves(
            bp,
            txn_mgr,
            table,
            hint_sweeper,
            VACUUM_BATCH_LEAVES,
            &mut progress,
            &mut stats,
        )?;
        if progress.is_done() {
            return Ok(stats);
        }
        let_others_in();
    }
}

/// An empty leaf and the keys that it is responsible for, `min..max`.
#[derive(Clone, Copy)]
struct EmptyLeaf {
    page: PageId,
    min: RowId,
    max: RowId,
}

/// Vacuum the next few leaves, at most `max_leaves`, and free the empty ones. The caller keeps
/// checkpoints out: one between unlinking a leaf and freeing it would lose the page.
pub(crate) fn vacuum_leaves(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    hint_sweeper: Option<&HintSweeper>,
    max_leaves: usize,
    progress: &mut LeafVacuum,
    stats: &mut VacuumStats,
) -> Result<()> {
    let Some(from) = progress.next else {
        return Ok(());
    };
    let vacuum = *progress
        .vacuum
        .get_or_insert_with(|| txn_mgr.begin_vacuum());
    let before = *stats;
    let progress_before = progress.clone();
    let mut unlinked = Unlinked::default();
    let result = {
        let _smo = table.smo_lock.write().unwrap();
        let started = Instant::now();
        let schema = table.schema_snapshot();
        let (mut cur, _) = descend_to_leaf(bp, table, from)?;
        let mut empty = Vec::new();
        let mut boundary = from;
        for cleaned in 1.. {
            stop::check()?;
            let guard = match vacuum_leaf(bp, txn_mgr, table, &schema, cur, stats) {
                // Unlink those before it. The next batch begins with this one.
                Err(Error::DatabaseFull { .. }) if cleaned > 1 => break,
                result => result?,
            };
            let leaf = PaxLeafRef::new(&guard)?;
            if !leaf.is_terminal_sentinel() {
                leaf.validate_scan_fence(boundary, cleaned == 1)?;
            }
            boundary = leaf.max_key();
            progress.leaves += 1;
            progress.live_rows += leaf.estimated_live_rows() as u64;
            if leaf.occupied_count() == 0 {
                empty.push(EmptyLeaf {
                    page: cur,
                    min: leaf.min_key(),
                    max: leaf.max_key(),
                });
            }
            cur = leaf.next_leaf();
            progress.next = (!cur.is_none()).then(|| leaf.max_key());
            if cur.is_none()
                || cleaned >= max_leaves.min(VACUUM_BATCH_LEAVES)
                || started.elapsed() >= VACUUM_BATCH_TIME
            {
                break;
            }
        }
        let _shield = stop::shield();
        unlink_empty_leaves(bp, table, &empty, &mut unlinked)
    };
    // Nobody can reach these pages anymore: every reader finds a leaf from the root, or from a
    // neighbour that it knows only as long as `smo_epoch` stays the same. So others need not wait
    // for the log and the disk.
    let _shield = stop::shield();
    if !unlinked.pages.is_empty() {
        unlinked.pages.sort_unstable();
        bp.retire_pages(&unlinked.pages, unlinked.lsn)?;
        stats.pages_freed += unlinked.pages.len();
        progress.leaves -= unlinked.leaves;
    }
    if matches!(result, Err(Error::DatabaseFull { .. })) {
        // Come back for the empty leaves that are still linked. The others are clean now.
        *progress = progress_before;
    }
    result?;

    if progress.is_done() {
        table.record_leaf_occupancy(progress.live_rows, progress.leaves);
        table.set_vacuumed(vacuum);
    }
    if let Some(sweeper) = hint_sweeper {
        sweeper.record_vacuum_stamps(
            (stats.pages_scanned - before.pages_scanned) as u64,
            (stats.pages_hinted - before.pages_hinted) as u64,
            (stats.hints_stamped - before.hints_stamped) as u64,
        );
    }
    Ok(())
}

/// Clean one leaf and return it. The caller holds `smo_lock` for writing.
fn vacuum_leaf<'a>(
    bp: &'a BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    schema: &TableSchema,
    page_id: PageId,
    stats: &mut VacuumStats,
) -> Result<PageWriteGuard<'a>> {
    stats.pages_scanned += 1;
    let mut guard = bp.fetch_write(page_id)?;
    let vplan = txn_mgr.classify_vacuum_slots(&PaxLeafRef::new(&guard)?);
    let reclaimed = vplan.dead_slots.len();
    let aborted_xmax_cleared = vplan.aborted_xmax_slots.len();
    let mut freed_ovfs = Vec::new();
    let (dead_bytes, widen) = {
        let r = PaxLeafRef::new(&guard)?;
        (
            r.heap_dead_bytes(),
            // Each row would get its own copy of a long default.
            !r.lacks_long_default(schema) && can_widen(&r, table, schema)?,
        )
    };

    if reclaimed > 0 || aborted_xmax_cleared > 0 || dead_bytes >= bp.page_size() / 8 || widen {
        // Stage reclamation and hints; errors must leave the live frame untouched.
        let mut staged = PageBuf::from_bytes(&guard);
        staged.with_mut(|b| -> Result<()> {
            let mut leaf = PaxLeafMut::open(b)?;
            for slot in vplan.dead_slots {
                leaf.clear_slot(schema, slot, &mut freed_ovfs)?;
            }
            for slot in vplan.aborted_xmax_slots {
                leaf.clear_xmax(slot);
            }
            Ok(())
        })?;
        let hint_plan = txn_mgr.plan_hint_stamps_exact(&PaxLeafRef::new(&staged)?);
        if hint_plan.needs_update {
            staged.with_mut(|b| -> Result<()> {
                let mut leaf = PaxLeafMut::open(b)?;
                if hint_plan.slots_hinted > 0 {
                    leaf.apply_xmin_hints(&hint_plan.hint_words, hint_plan.max_commit_ts);
                } else {
                    leaf.bump_max_commit_ts(hint_plan.max_commit_ts);
                }
                Ok(())
            })?;
        }
        let mut compacted = PaxLeafRef::new(&staged)?.build_compacted(
            schema,
            table.avg_varlen_budget,
            true,
            Lsn::ZERO,
        )?;
        if let Some(exact_max_commit_ts) = hint_plan.exact_max_commit_ts {
            compacted.with_mut(|b| -> Result<()> {
                PaxLeafMut::open(b)?.set_max_commit_ts(exact_max_commit_ts);
                stamp_page_checksum(b);
                Ok(())
            })?;
        }
        if hint_plan.needs_update {
            stats.pages_hinted += 1;
            stats.hints_stamped += hint_plan.slots_hinted;
        }
        let mut chains = DefaultChains::new(bp, table.table_id);
        publish_compacted_leaf(
            bp,
            &mut guard,
            table,
            page_id,
            compacted,
            &freed_ovfs,
            &mut chains,
        )?;
        stats.slots_reclaimed += reclaimed;
        stats.overflow_chains_freed += freed_ovfs.len();
        stats.pages_compacted += 1;
    } else {
        let hint_plan = txn_mgr.plan_hint_stamps(&PaxLeafRef::new(&guard)?);
        if hint_plan.needs_update {
            guard.with_mut(|b| -> Result<()> {
                PaxLeafMut::open(b)?
                    .apply_xmin_hints(&hint_plan.hint_words, hint_plan.max_commit_ts);
                Ok(())
            })?;
            guard.bump_wal_lsn(hint_plan.max_commit_lsn);
            stats.pages_hinted += 1;
            stats.hints_stamped += hint_plan.slots_hinted;
        }
    }
    Ok(guard)
}

/// Pages that no longer belong to a tree and are not free yet.
#[derive(Default)]
struct Unlinked {
    pages: Vec<PageId>,
    /// How many of them are leaves.
    leaves: u64,
    /// The last record that names some of them.
    lsn: Lsn,
}

/// Take `empty` leaves out of the tree, except those that have to stay. They are in key order.
/// The caller holds `smo_lock` for writing, so they are still empty.
fn unlink_empty_leaves(
    bp: &BufferPool,
    table: &TableHandle,
    mut empty: &[EmptyLeaf],
    unlinked: &mut Unlinked,
) -> Result<()> {
    // The leaf for new rows would only be needed again. It is also the last one, whose lower
    // fence keeps `find_max_row_id_in_tree` from handing out the IDs of deleted rows once more.
    let new_rows = table.next_row_id.load(Ordering::Acquire);
    while let Some(first) = empty.first()
        && first.max.0 <= new_rows
    {
        let run = 1 + empty
            .windows(2)
            .take_while(|pair| pair[1].min == pair[0].max && pair[1].max.0 <= new_rows)
            .count();
        let done = unlink_run(bp, table, &empty[..run], unlinked)?;
        // The first child of a node has to stay, but not those after it.
        empty = &empty[done.max(1)..];
    }
    Ok(())
}

/// Unlink as many of the adjacent leaves `run` as one parent has, and return their number. The leaf
/// before them takes over their keys. So the first child of a node stays, unless it is the only
/// one. Then the node goes too, and so on upwards.
fn unlink_run(
    bp: &BufferPool,
    table: &TableHandle,
    run: &[EmptyLeaf],
    unlinked: &mut Unlinked,
) -> Result<usize> {
    let corrupt = |page_id, reason: &str| Error::CorruptPage {
        page_id,
        reason: reason.into(),
    };
    let first = run[0];
    let (leaf, mut path) = descend_to_leaf(bp, table, first.min)?;
    if leaf != first.page {
        return Err(corrupt(leaf, "an empty leaf is not where its keys are"));
    }
    let mut retired = vec![leaf];
    let (node_id, entry, count, before) = loop {
        let Some(node_id) = path.pop() else {
            return Ok(0);
        };
        let guard = bp.fetch_read(node_id)?;
        let node = BTreeInternalRef::new(&guard)?;
        let entries = node.entries();
        if entries.is_empty() {
            retired.push(node_id);
            continue;
        }
        let Some(entry) = entries
            .partition_point(|e| e.key <= first.min.0)
            .checked_sub(1)
        else {
            return Ok(0);
        };
        if entries[entry].key != first.min.0 || entries[entry].child != retired.last().unwrap().0 {
            return Err(corrupt(node_id, "a separator does not match its child"));
        }
        let count = if retired.len() > 1 {
            1
        } else {
            let children = entries[entry..].iter().map(|e| PageId(e.child));
            let count = (children.zip(run))
                .take_while(|(child, leaf)| *child == leaf.page)
                .count();
            retired.extend(run[1..count].iter().map(|leaf| leaf.page));
            count
        };
        let before = match entry {
            0 => node.leftmost_child(),
            _ => PageId(entries[entry - 1].child),
        };
        break (node_id, entry, count, before);
    };
    let last = run[count - 1];

    let mut pages = Vec::new();
    let mut parent = PageBuf::from_bytes(&bp.fetch_read(node_id)?);
    parent.with_mut(|buf| -> Result<()> {
        BTreeInternalMut::open(buf)?.remove_entries(entry, count);
        Ok(())
    })?;
    pages.push((node_id, parent));

    // Everything on the right edge below `before` now reaches up to the end of the gap.
    let mut left_id = before;
    let mut descent = Descent::default();
    loop {
        let guard = bp.fetch_read(left_id)?;
        if PageHeader::read_from(&guard, Some(left_id))?.page_type == PageType::PaxLeaf {
            break;
        }
        let node = BTreeInternalRef::new(&guard)?;
        descent.enter(left_id, node.level())?;
        let next = node.find_child(RowId(u64::MAX));
        let mut node = PageBuf::from_bytes(&guard);
        node.with_mut(|buf| -> Result<()> {
            BTreeInternalMut::open(buf)?.set_max_key(last.max);
            Ok(())
        })?;
        pages.push((left_id, node));
        left_id = next;
    }

    let right_id = PaxLeafRef::new(&bp.fetch_read(last.page)?)?.next_leaf();
    if right_id.is_none() {
        return Err(corrupt(last.page, "the last leaf must stay"));
    }
    // As in a split, the hint sweeper must not stamp these between the copy and its installation.
    let mut left_guard = bp.fetch_write(left_id)?;
    let mut right_guard = bp.fetch_write(right_id)?;
    if PaxLeafRef::new(&left_guard)?.next_leaf() != first.page
        || PaxLeafRef::new(&right_guard)?.prev_leaf() != last.page
    {
        return Err(corrupt(first.page, "an empty leaf is not linked"));
    }
    let mut left = PageBuf::from_bytes(&left_guard);
    left.with_mut(|buf| -> Result<()> {
        let mut leaf = PaxLeafMut::open(buf)?;
        leaf.set_max_key(last.max);
        leaf.set_next_leaf(right_id);
        Ok(())
    })?;
    let mut right = PageBuf::from_bytes(&right_guard);
    right.with_mut(|buf| -> Result<()> {
        PaxLeafMut::open(buf)?.set_prev_leaf(left_id);
        Ok(())
    })?;
    pages.extend([(left_id, left), (right_id, right)]);

    retired.sort_unstable();
    let _room = bp.admit(0, pages.len(), page_list_bytes(&retired))?;
    let lsn = bp.append_wal(TxnId::NONE, || WalRecord::TreeUnlink {
        table_id: table.table_id,
        pages: pages.iter().map(|(id, buf)| (*id, buf.to_vec())).collect(),
        retired: retired.clone(),
    })?;
    // Scans may remember the leaf after one that they have read.
    table.bump_smo_epoch();
    for (page_id, mut buf) in pages {
        buf.with_mut(|bytes| {
            PageHeader::write_lsn(bytes, lsn);
            stamp_page_checksum(bytes);
        });
        if page_id == left_id {
            left_guard.replace_buf(buf, lsn);
        } else if page_id == right_id {
            right_guard.replace_buf(buf, lsn);
        } else if let Err(err) = bp.replace_page(page_id, buf, lsn) {
            table.structure_failed.store(true, Ordering::Release);
            return Err(err);
        }
    }
    unlinked.pages.append(&mut retired);
    unlinked.leaves += count as u64;
    unlinked.lsn = lsn;
    Ok(count)
}

/// Turn a tree whose remaining row versions fit in one page into a single leaf and free all other
/// pages. Returns `false` if they do not fit, or if there is nothing to free.
///
/// A vacuum frees empty leaves, but does not merge those with a few rows left. The new leaf takes
/// the place of the root page, and one `LeafCompaction` record holds both its image and the retired
/// pages, so the catalog does not change.
///
/// Only for tables without overflow values. System tables have none.
pub(crate) fn collapse_tree(bp: &BufferPool, table: &TableHandle) -> Result<bool> {
    let _smo = table.smo_lock.write().unwrap();
    table.ensure_structure_ready()?;
    let root = table.root_page();
    let schema = table.schema_snapshot();
    let layout = PaxLayout::compute(bp.page_size(), &schema, table.avg_varlen_budget)?;

    let leaves = collect_leaf_chain_locked(bp, table, RowId(0), None)?;
    if leaves == [root] {
        return Ok(false);
    }
    let mut image = PageBuf::new(bp.page_size());
    image.with_mut(|buf| {
        let (none, start, end) = (PageId::NONE, RowId(0), RowId(u64::MAX));
        PaxLeafMut::init(
            buf,
            root,
            &schema,
            &layout,
            none,
            none,
            start,
            end,
            Lsn::ZERO,
        );
    });
    let mut slot = 0usize;
    for leaf_id in leaves {
        let guard = bp.fetch_read(leaf_id)?;
        let leaf = PaxLeafRef::new(&guard)?;
        if leaf.overflow_ref_count() > 0 {
            return Ok(false);
        }
        for source in (0..leaf.slot_capacity()).filter(|&s| leaf.is_occupied(s)) {
            if slot == layout.slot_capacity {
                return Ok(false);
            }
            let values = leaf.read_row(&schema, source, None, &NoOverflowReader)?;
            let written = image.with_mut(|buf| {
                PaxLeafMut::open(buf)?.insert_row_at_slot(
                    &schema,
                    slot as u16,
                    RowId(leaf.row_ids()[source]),
                    TxnId(leaf.xmins()[source]),
                    TxnId(leaf.xmaxs()[source]),
                    &values,
                    &mut NoOverflowWriter,
                )
            });
            match written {
                Ok(()) => slot += 1,
                Err(Error::PageFull { .. }) => return Ok(false),
                Err(err) => return Err(err),
            }
        }
    }

    let mut retired = collect_table_pages_locked(bp, table)?;
    retired.retain(|&page| page != root);
    let mut guard = bp.fetch_write(root)?;
    let mut chains = DefaultChains::new(bp, table.table_id);
    publish_leaf_image(bp, &mut guard, table, root, image, retired, &mut chains).map(|_| true)
}

/// Synchronously sweep all PAX leaf pages of `table`, stamping committed `xmin_committed_hint`
/// bits and `max_commit_ts` in-place without writing WAL records.
pub fn sweep_table_hints(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    hint_sweeper: Option<&HintSweeper>,
) -> Result<HintSweepResult> {
    let _smo = table.smo_lock.read().unwrap();
    table.ensure_structure_ready()?;
    let leaf_ids = collect_leaf_chain_locked(bp, table, RowId(0), None)?;
    let mut res = HintSweepResult::default();

    for leaf_id in leaf_ids {
        res.pages_scanned += 1;
        let mut guard = bp.fetch_write(leaf_id)?;
        let plan = txn_mgr.plan_hint_stamps(&PaxLeafRef::new(&guard)?);
        if plan.needs_update {
            guard.with_mut(|b| -> Result<()> {
                PaxLeafMut::open(b)?.apply_xmin_hints(&plan.hint_words, plan.max_commit_ts);
                Ok(())
            })?;
            guard.bump_wal_lsn(plan.max_commit_lsn);
            res.pages_hinted += 1;
            res.slots_hinted += plan.slots_hinted;
        }
    }

    if let Some(sweeper) = hint_sweeper {
        sweeper.record_explicit_sweep(
            res.pages_scanned as u64,
            res.pages_hinted as u64,
            res.slots_hinted as u64,
        );
    }

    Ok(res)
}

/// Reclaim all B+ tree internal pages, PAX leaf pages, and overflow chains belonging to `table`.
/// Caller must ensure the table is already removed from the catalog and no readers/writers remain.
pub fn free_table_pages(bp: &BufferPool, table: &TableHandle, lsn: Lsn) -> Result<()> {
    let _shield = stop::shield();
    bp.free_pages(&collect_table_pages(bp, table)?, lsn)
}

/// Caller keeps the table quiescent through catalog publication and reclamation.
pub(crate) fn collect_table_pages(bp: &BufferPool, table: &TableHandle) -> Result<Vec<PageId>> {
    let _smo = table.smo_lock.write().unwrap();
    collect_table_pages_locked(bp, table)
}

/// Caller holds `smo_lock` for writing.
fn collect_table_pages_locked(bp: &BufferPool, table: &TableHandle) -> Result<Vec<PageId>> {
    table.ensure_structure_ready()?;
    let schema = table.schema_snapshot();
    let varlen_columns: Vec<u16> = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.data_type.is_varlen())
        .map(|(i, _)| i as u16)
        .collect();
    collect_table_pages_from_root(bp, table.table_id, table.root_page(), &varlen_columns)
}

/// The same for a table in a file that no database has open.
#[doc(hidden)]
pub fn table_pages_on_disk(
    disk: &Arc<crate::storage::disk::DiskManager>,
    table_id: TableId,
    root_page_id: PageId,
    varlen_columns: &[u16],
) -> Result<Vec<PageId>> {
    let bp = BufferPool::without_log(64, Arc::clone(disk));
    collect_table_pages_from_root(&bp, table_id, root_page_id, varlen_columns)
}

/// Collect every B+ tree internal, PAX leaf, and overflow chain page reachable from `root_page_id`
/// for `table_id`, using `varlen_columns` to inspect overflow pointers on leaves.
pub(crate) fn collect_table_pages_from_root(
    bp: &BufferPool,
    table_id: TableId,
    root_page_id: PageId,
    varlen_columns: &[u16],
) -> Result<Vec<PageId>> {
    let mut stack = vec![root_page_id];
    let mut pages = HashSet::new();
    let mut overflow_heads = Vec::new();

    while let Some(pid) = stack.pop() {
        stop::check()?;
        if pid.0 < 2 || !pages.insert(pid) {
            return Err(Error::CorruptPage {
                page_id: pid,
                reason: "invalid or repeated page in table tree".into(),
            });
        }
        let guard = bp.fetch_read(pid)?;
        let hdr = PageHeader::read_from(&guard, Some(pid))?;
        if hdr.table_id != table_id {
            return Err(Error::CorruptPage {
                page_id: pid,
                reason: "tree page belongs to a different table".into(),
            });
        }
        match hdr.page_type {
            PageType::BTreeInternal => {
                let internal = BTreeInternalRef::new(&guard)?;
                stack.push(internal.leftmost_child());
                stack.extend(internal.entries().iter().map(|entry| PageId(entry.child)));
            }
            PageType::PaxLeaf => {
                let leaf = PaxLeafRef::new(&guard)?;
                if leaf.overflow_ref_count() > 0 {
                    let n_cols = leaf.num_columns();
                    let cap = leaf.slot_capacity();
                    for &col_u16 in varlen_columns {
                        let col_idx = usize::from(col_u16);
                        if col_idx >= n_cols {
                            continue;
                        }
                        let slots = leaf.var_slots(col_idx);
                        for (slot, vs) in slots.iter().enumerate().take(cap) {
                            if leaf.is_occupied(slot)
                                && !leaf.is_null(col_idx, slot)
                                && vs.kind() == VarKind::Overflow
                            {
                                overflow_heads.push(vs.overflow_page());
                            }
                        }
                    }
                }
            }
            _ => {
                return Err(Error::CorruptPage {
                    page_id: pid,
                    reason: "unexpected page type in table tree".into(),
                });
            }
        }
    }

    for head in overflow_heads {
        let mut pid = head;
        if pid.is_none() {
            return Err(Error::CorruptPage {
                page_id: root_page_id,
                reason: "overflow reference has no first page".into(),
            });
        }
        while !pid.is_none() {
            stop::check()?;
            if pid.0 < 2 || !pages.insert(pid) {
                return Err(Error::CorruptPage {
                    page_id: pid,
                    reason: "invalid or repeated overflow page in table".into(),
                });
            }
            let guard = bp.fetch_read(pid)?;
            if PageHeader::read_from(&guard, Some(pid))?.table_id != table_id {
                return Err(Error::CorruptPage {
                    page_id: pid,
                    reason: "overflow page belongs to a different table".into(),
                });
            }
            pid = read_overflow_page(&guard, pid)?.0;
        }
    }
    let mut pages: Vec<_> = pages.into_iter().collect();
    pages.sort_unstable();
    Ok(pages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::disk::DiskManager;
    use crate::types::{ColumnDef, DataType};
    use crate::wal::manager::WalManager;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn explicit_hint_sweep_walks_the_terminal_fence() {
        let dir =
            std::env::temp_dir().join(format!("fdb_terminal_hint_leaf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(16, Arc::new(disk), Arc::clone(&wal));
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let root = init_empty_table_root(&bp, &schema, 32).unwrap();
        let table = TableHandle::new(schema.clone(), root, RowId(1), 32, None, None);
        let bound = RowId(u64::MAX);
        // Build an on-page leaf at the sentinel to distinguish a complete
        // structural traversal from one limited by a row scan's upper bound.
        let snapshot = manager.begin();
        bp.fetch_write(root).unwrap().with_mut(|bytes| {
            let mut leaf = PaxLeafMut::open(bytes).unwrap();
            leaf.set_min_key(bound);
            leaf.insert_row(
                &schema,
                bound,
                snapshot.own_txn_id,
                &[Value::Int64(7)],
                &mut NoOverflowWriter,
            )
            .unwrap();
        });
        manager.commit(snapshot.own_txn_id, &wal).unwrap();

        assert!(
            collect_leaves_in_range(&bp, &table, RowId(0)..bound)
                .unwrap()
                .is_empty()
        );
        let result = sweep_table_hints(&bp, &manager, &table, None).unwrap();
        assert_eq!((result.pages_scanned, result.slots_hinted), (1, 1));
        drop(bp);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn explicit_hint_sweep_rejects_failed_structure_without_touching_pages() {
        let dir =
            std::env::temp_dir().join(format!("fdb_failed_structure_hints_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        };
        let root = init_empty_table_root(&bp, &schema, 32).unwrap();
        let table = TableHandle::new(schema.clone(), root, RowId(2), 32, None, None);
        let snapshot = manager.begin();
        bp.fetch_write(root).unwrap().with_mut(|bytes| {
            PaxLeafMut::open(bytes)
                .unwrap()
                .insert_row(
                    &schema,
                    RowId(1),
                    snapshot.own_txn_id,
                    &[Value::Int64(7)],
                    &mut NoOverflowWriter,
                )
                .unwrap();
        });
        manager.commit(snapshot.own_txn_id, &wal).unwrap();
        let before = bp.fetch_read(root).unwrap().to_vec();
        let before_lsn = wal.current_lsn();
        let before_hits = bp.stats().hits;
        table.structure_failed.store(true, Ordering::Release);
        assert!(matches!(
            sweep_table_hints(&bp, &manager, &table, None),
            Err(Error::RecoveryRequired(
                crate::error::RecoveryCause::Table(id)
            )) if id == table.table_id
        ));
        assert_eq!(
            bp.stats().hits,
            before_hits,
            "failed structure must prevent traversal"
        );
        assert_eq!(wal.current_lsn(), before_lsn);
        assert_eq!(&*bp.fetch_read(root).unwrap(), before.as_slice());
        // The same committed page is otherwise eligible for stamping.
        table.structure_failed.store(false, Ordering::Release);
        assert_eq!(
            sweep_table_hints(&bp, &manager, &table, None)
                .unwrap()
                .slots_hinted,
            1
        );
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The leaves that are estimated for a tree, and the inner pages that are read for it. `tree` has the
    /// leaves below each page of the lowest inner level, and `fan_out` of these have a common parent.
    fn estimated_leaves(tree: &[usize], fan_out: Option<usize>) -> (usize, usize) {
        let pages = |first: usize, count: usize| -> Vec<_> {
            let ids = first..first + count;
            ids.map(|id| (PageId(id as u32), RowId(0)..RowId(1)))
                .collect()
        };
        let mut read = 0;
        // Parents have the numbers from 1,000 on.
        let mut children = |page: &PageRange| {
            read += 1;
            let id = page.0.0 as usize;
            Ok(match (id.checked_sub(1000), fan_out) {
                (Some(parent), Some(fan_out)) => {
                    let first = parent * fan_out;
                    pages(first, fan_out.min(tree.len() - first))
                }
                _ => pages(0, tree[id]),
            })
        };
        let (top, levels) = match fan_out {
            Some(fan_out) => (pages(1000, tree.len().div_ceil(fan_out)), 2),
            None => (pages(0, tree.len()), 1),
        };
        let leaves = estimate_leaves(&top, levels, &mut children).unwrap();
        (leaves, read)
    }

    /// ST-19: where rows are only added at the end, all inner pages but the last one are half full.
    #[test]
    fn leaves_are_estimated_with_a_last_inner_page_that_is_fuller() {
        // The events of the review, of which 3,069 leaves were expected.
        assert_eq!(estimated_leaves(&[1023, 1023, 1861], None), (3907, 2));
        // The last one was the one in the middle, and stood for the other as well.
        assert_eq!(estimated_leaves(&[1023, 2045], None), (3068, 2));
        assert_eq!(estimated_leaves(&[1023, 1023], None), (2046, 2));
        assert_eq!(estimated_leaves(&[700], None), (700, 1));
        let mut many = vec![1023; 50];
        many[49] = 1500;
        assert_eq!(estimated_leaves(&many, None), (49 * 1023 + 1500, 2));
        // One level more, with a last page on each level.
        assert_eq!(estimated_leaves(&many, Some(20)), (49 * 1023 + 1500, 6));
        assert_eq!(estimated_leaves(&many, Some(50)), (49 * 1023 + 1500, 3));
        // No inner page is left to read.
        let leaves = vec![(PageId(7), RowId(0)..RowId(9)); 5];
        let found = estimate_leaves(&leaves, 0, &mut |_| unreachable!());
        assert_eq!(found.unwrap(), 5);
        assert_eq!(estimate_leaves(&[], 1, &mut |_| unreachable!()).unwrap(), 0);
    }

    /// The same with the pages of a table that grows at its end, and with parts of it.
    #[test]
    fn a_growing_table_has_as_many_leaves_as_estimated() {
        let dir = std::env::temp_dir().join(format!("fdb_leaf_estimate_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(128, Arc::clone(&disk), Arc::clone(&wal));
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "growing".into(),
            version: 1,
            columns: vec![ColumnDef::new("payload", DataType::VarChar, false)],
        };
        let root = init_empty_table_root(&bp, &schema, 64).unwrap();
        let table = TableHandle::new(schema, root, RowId(1), 64, None, None);
        let wide = "z".repeat(crate::page::varlen::overflow_threshold(8192));
        let all = RowId(0)..RowId(u64::MAX);
        let inner_pages = || {
            let guard = bp.fetch_read(table.root_page()).unwrap();
            match PageHeader::read_from(&guard, None).unwrap().page_type {
                PageType::BTreeInternal => {
                    let node = BTreeInternalRef::new(&guard).unwrap();
                    if node.level() == 2 {
                        node.key_count() + 1
                    } else {
                        1
                    }
                }
                _ => 0,
            }
        };
        let txn = manager.begin();
        let (mut checked, mut largest_error) = ([0; 4], 1.0_f64);
        let mut rows = 0;
        while inner_pages() < 4 {
            let row_id = table.allocate_row_id();
            let values = [Value::VarChar(wide.clone())];
            insert_row(&bp, &manager, &table, row_id, &values, txn.own_txn_id).unwrap();
            rows += 1;
            assert!(rows < 8000, "{} inner pages", inner_pages());
            if rows % 150 > 0 {
                continue;
            }
            let pages = inner_pages();
            let half = RowId(rows / 2);
            for range in [all.clone(), half..RowId(u64::MAX), RowId(0)..half] {
                let real = collect_leaves_in_range(&bp, &table, range.clone()).unwrap();
                let found = split_table_morsels(&bp, &table, range.clone(), 1).unwrap();
                // Only the first page of three can be a part, and then it counts as a whole one.
                if range == all || pages < 3 {
                    let found = found.est_leaf_count as f64;
                    let error = found / real.len() as f64;
                    largest_error = largest_error.max(error).max(1.0 / error);
                    checked[pages] += 1;
                }
            }
        }
        assert!(checked[1..].iter().all(|&times| times > 2), "{checked:?}");
        assert!(largest_error < 1.02, "{largest_error}");
        manager.commit(txn.own_txn_id, &wal).unwrap();
        drop((bp, wal, disk));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn split_table_morsels_partitions_height_1_2_and_3_trees_with_zero_leaf_io() {
        let dir = std::env::temp_dir().join(format!("fdb_morsel_split_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(128, Arc::clone(&disk), Arc::clone(&wal));
        let manager = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "morsels".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        };
        let root = init_empty_table_root(&bp, &schema, 64).unwrap();
        let table = TableHandle::new(schema.clone(), root, RowId(1), 64, None, None);

        let before = bp.stats();
        let empty = split_table_morsels(&bp, &table, RowId(1)..RowId(1), 4).unwrap();
        assert_eq!(
            empty,
            TableMorselPlan {
                morsels: Vec::new(),
                est_leaf_count: 0,
                est_row_count: 0,
                tree_height: 0,
            }
        );
        assert_eq!(bp.stats().hits, before.hits);
        assert_eq!(bp.stats().misses, before.misses);

        // Height 1 (single root leaf): single morsel, exact row count.
        let snap1 = manager.begin();
        for i in 0..5i64 {
            let rid = table.allocate_row_id();
            insert_row(
                &bp,
                &manager,
                &table,
                rid,
                &[Value::Int64(i), Value::VarChar(format!("small-{i}"))],
                snap1.own_txn_id,
            )
            .unwrap();
        }
        manager.commit(snap1.own_txn_id, &wal).unwrap();

        let h1 = split_table_morsels(&bp, &table, RowId(0)..RowId(u64::MAX), 4).unwrap();
        assert_eq!(h1.tree_height, 1);
        assert_eq!(h1.est_leaf_count, 1);
        assert_eq!(h1.est_row_count, 5);
        assert_eq!(h1.morsels, vec![RowId(0)..RowId(u64::MAX)]);

        // Height 2 (root internal + ~25 leaves): verify disjoint contiguous morsels and ZERO leaf I/O.
        let snap2 = manager.begin();
        let big_val = "x".repeat(900);
        let rids: Vec<_> = (0..160).map(|_| table.allocate_row_id()).collect();
        // Insert each key once in non-sequential order to exercise mid-leaf splits.
        for i in 0..160 {
            let rid = rids[(i * 73) % rids.len()];
            insert_row(
                &bp,
                &manager,
                &table,
                rid,
                &[Value::Int64(10 + i as i64), Value::VarChar(big_val.clone())],
                snap2.own_txn_id,
            )
            .unwrap();
        }
        manager.commit(snap2.own_txn_id, &wal).unwrap();
        bp.flush_all().unwrap();

        let actual_leaves = collect_leaves_in_range(&bp, &table, RowId(0)..RowId(u64::MAX))
            .unwrap()
            .len();
        assert!(actual_leaves >= 16);

        // Use a fresh cold buffer pool to verify zero leaf pages are touched.
        let cold_bp = BufferPool::new(64, Arc::clone(&disk), Arc::clone(&wal));
        let h2 = split_table_morsels(&cold_bp, &table, RowId(0)..RowId(u64::MAX), 4).unwrap();
        assert_eq!(h2.tree_height, 2);
        assert_eq!(h2.est_leaf_count, actual_leaves);
        assert!((124..=222).contains(&h2.est_row_count), "{h2:?}");
        assert_eq!(h2.morsels.len(), 4);
        assert_eq!(h2.morsels.first().unwrap().start, RowId(0));
        assert_eq!(h2.morsels.last().unwrap().end, RowId(u64::MAX));
        for pair in h2.morsels.windows(2) {
            assert!(pair[0].start < pair[0].end);
            assert_eq!(pair[0].end, pair[1].start);
        }
        assert_eq!(
            cold_bp.stats().misses,
            1,
            "height-2 split_table_morsels must read only the 1 internal root page, zero leaves"
        );

        // Bounded sub-range clipping: morsels stay strictly within [lo, hi).
        let sub_range = rids[30]..rids[120];
        let sub = split_table_morsels(&cold_bp, &table, sub_range.clone(), 3).unwrap();
        assert_eq!(sub.morsels.first().unwrap().start, sub_range.start);
        assert_eq!(sub.morsels.last().unwrap().end, sub_range.end);
        assert!(sub.est_leaf_count < actual_leaves);
        for pair in sub.morsels.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }

        // Height 3: push beyond 508 leaves in an 8 KiB internal node (each row fills ~1/4 of
        // the leaf heap without spilling to overflow pages, reaching height 3 in ~1,600 rows).
        let snap3 = manager.begin();
        let wide_val = "z".repeat(crate::page::varlen::overflow_threshold(8192));
        let mut inserted = 0usize;
        while PageHeader::read_from(&bp.fetch_read(table.root_page()).unwrap(), None)
            .unwrap()
            .page_type
            != PageType::BTreeInternal
            || BTreeInternalRef::new(&bp.fetch_read(table.root_page()).unwrap())
                .unwrap()
                .level()
                < 2
        {
            let rid = table.allocate_row_id();
            insert_row(
                &bp,
                &manager,
                &table,
                rid,
                &[
                    Value::Int64(1000 + inserted as i64),
                    Value::VarChar(wide_val.clone()),
                ],
                snap3.own_txn_id,
            )
            .unwrap();
            inserted += 1;
            assert!(
                inserted < 4000,
                "expected height-3 tree before 4000 wide rows"
            );
        }
        manager.commit(snap3.own_txn_id, &wal).unwrap();
        bp.flush_all().unwrap();

        let cold_bp3 = BufferPool::new(64, Arc::clone(&disk), Arc::clone(&wal));
        let h3 = split_table_morsels(&cold_bp3, &table, RowId(0)..RowId(u64::MAX), 4).unwrap();
        assert_eq!(h3.tree_height, 3);
        assert_eq!(h3.morsels.len(), 4);
        assert_eq!(h3.morsels.first().unwrap().start, RowId(0));
        assert_eq!(h3.morsels.last().unwrap().end, RowId(u64::MAX));
        for pair in h3.morsels.windows(2) {
            assert!(pair[0].start < pair[0].end);
            assert_eq!(pair[0].end, pair[1].start);
        }
        assert!(h3.est_leaf_count >= 500);
        assert!(
            cold_bp3.stats().misses <= 8,
            "height-3 morsel split must read only internal pages (got {} misses)",
            cold_bp3.stats().misses
        );

        drop(cold_bp3);
        drop(cold_bp);
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
