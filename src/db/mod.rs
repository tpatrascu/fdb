//! Top-level `Database` and `Transaction` orchestration uniting the Arrow CoW BufferPool,
//! clustered PAX B+ trees, MVCC, WAL + Checkpointing, and DBSP Materialized Views.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::Read;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;

use crate::btree::{
    LeafVacuum, TableHandle, TableMorselPlan, UniqueCheckOutcome, VacuumStats,
    check_row_unique_conflict, collapse_tree, collect_table_pages, collect_table_pages_from_root,
    delete_row, init_empty_table_root, insert_row, let_others_in, page_list_bytes, point_get,
    point_get_with_sweeper, row_has_live_key, split_table_morsels, sweep_table_hints, undo_rows,
    update_row, vacuum_leaves, vacuum_table_with_sweeper,
};
use crate::cdc::codec::{encode_cdc_entry, frame_table_bytes, pack_frame_entries};
use crate::cdc::log::CdcAppendTicket;
use crate::cdc::reader::{AdmittedCdcBatch, AdmittedReadOutcome};
use crate::cdc::{
    CdcConfig, CdcDdlEvent, CdcDegradation, CdcEntry, CdcLog, CdcReader, CdcSlot, CdcStats,
    MAX_FRAME_PAYLOAD_LEN, consolidate_pending_deltas,
};
use crate::dbsp::circuit::{
    CircuitCatalog, DbspCircuit, ViewLookupInfo, lower_plan_graph_to_circuit,
};
use crate::dbsp::ops::SpineFactory;
use crate::dbsp::step::{StepWatcher, check_time_limits_supported};
use crate::dbsp::view::{
    MaterializedView, RetiredViewResources, ViewCdcSubscription, ViewMemoryStats, ViewRegistry,
    build_burst_table_deltas, cdc_burst_byte_cap, count_cdc_batch_rows,
    estimate_burst_concat_bytes, park_async_view_worker,
};
use crate::dbsp::view_plan::{check_view_graph, view_circuit};
use crate::error::{Error, RecoveryCause, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::cursor::{
    OwnedPaxCursor, PaxCursorTable, scan_arrow_batches_streaming_with_sweeper,
    scan_arrow_batches_with_sweeper,
};
use crate::exec::pipeline::ExecThreadPool;
use crate::exec::spill::{ReservationKind, RunFdPool, SpineSnapshot, ViewMemoryBudget};
use crate::exec::{
    ArrowPaxBatch, AtomicExecutionStats, ExecutionConfig, MemoryManager, PaxRangeCursor,
    PaxScanConfig, SpillManager, stop,
};
use crate::index::key::{
    decode_entry_row_id, encode_key_prefix, encode_row_index_entry, encode_row_key_prefix,
    row_key_has_null, strip_row_id,
};
use crate::index::{
    IndexHandle, IndexRangeCursor, begin_index_build, collect_index_pages,
    collect_index_pages_from_root, estimate_prefix_ndv, estimate_range_entries,
    free_empty_index_leaves, index_delete, index_delete_all, index_insert, index_lookup_prefix,
    index_scan_range, init_empty_index_root, prune_index_entries,
};
use crate::ingest::IngestConfig;
use crate::ingest::follow::Attachments;
use crate::ingest::positions::Positions;
use crate::ingest::subscription::SubscriptionEntry;
use crate::mvcc::hint_sweeper::{
    HintSweepResult, HintSweeper, HintSweeperConfig, HintSweeperStats,
};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::btree_internal::BTreeInternalRef;
use crate::page::meta::{
    CatalogData, EventTimeFloor, IndexCatalogEntry, MetaPageData, OrdinaryViewEntry,
    PendingDropEntry, PendingDropKind, TableCatalogEntry, ViewCatalogEntry, ViewCreator,
    ViewOptions, ViewRefreshMode,
};
use crate::page::pax_leaf::{DEFAULT_AVG_VARLEN_BUDGET, PaxLeafRef};
use crate::page::{
    DEFAULT_PAGE_SIZE, Descent, PageBuf, PageHeader, PageType, stamp_page_checksum,
    validate_page_size,
};
use crate::private_fs;
use crate::rights::RightsStore;
use crate::sql::ir::{MirExpr, NodeId, PlanGraph, RelNode};
use crate::sql::opt::stats::{CatalogStats, ForcedJoin, compute_meta};
use crate::sql::views::BoundViewPlan;
use crate::storage::buffer_pool::{BufferPool, BufferPoolStats, image_log_bytes};
use crate::storage::disk::DiskManager;
use crate::storage::syncs::Syncs;
use crate::storage::usage::{
    DatabaseSize, DiskUsage, Need, RECORD_BYTES, Reserve, Room, may_use_reserve,
};
use crate::types::{
    ColumnDef, DataType, DatabaseId, IndexDef, IndexId, Lsn, PageId, Row, RowId, SubscriptionId,
    TableId, TableSchema, TxnId, Value, ViewId, Weight,
};
use crate::udf::{FunctionStore, UdfConfig, UdfRuntime, UdfStats};
use crate::wal::manager::{GroupCommitConfig, WalManager, WalStats};
use crate::wal::record::WalRecord;
use crate::wal::recovery::{
    MAX_COUNTER, RecoveredCdcFrame, RecoveryResult, checkpoint_meta, recover,
};

/// Database open settings.
///
/// ```
/// use fdb::DbConfig;
///
/// let config = DbConfig {
///     buffer_pool_pages: 256,
///     ..DbConfig::default()
/// };
/// assert_eq!(config.exec.cursor_chunk_leaves, 64);
/// assert_eq!(config.exec.target_batch_size, 4096);
/// ```
#[derive(Debug, Clone)]
pub struct DbConfig {
    /// Page size in bytes (power of 2 in `8192..=65536`; default 32 KB).
    pub page_size: usize,
    /// Number of 64-byte aligned Arrow buffer frames in the buffer pool.
    pub buffer_pool_pages: usize,
    /// Default estimated local heap bytes reserved per varlen column per slot.
    pub avg_varlen_budget: u32,
    /// Whether WAL flushes call `fdatasync` on commit. The commits of a [`crate::Subscription`] do
    /// not wait for it either way, since its source sends lost ones again.
    pub sync_on_commit: bool,
    /// Configuration for lazy quiet-read and background MVCC hint-bit sweeping.
    pub hint_sweeper: HintSweeperConfig,
    /// Configuration for epoch-based WAL group commit batching when `sync_on_commit` is enabled.
    pub group_commit: GroupCommitConfig,
    /// Unified execution configuration (vectorized batch sizing, scan chunking, parallel workers, memory & spill budgets).
    pub exec: ExecutionConfig,
    /// Limits of [`OwnedTransaction::apply_zset`].
    pub ingest: IngestConfig,
    /// The most that all files of the database may take on disk, `None` for no limit. At least 512
    /// pages.
    ///
    /// A tenth of it, but at least 128 pages, is a reserve. In the first half of the reserve, only
    /// writes go on that find room in free pages. In the rest, only deleting, dropping, `VACUUM`,
    /// checkpoints and rolling back. Everything else fails with [`Error::DatabaseFull`]. See "A full
    /// database" in `docs/OPERATIONS.md` for how to make room.
    ///
    /// Files of temporary tables and spilled queries count, also those in
    /// [`ExecutionConfig::spill_dir`]. Opening a database never fails because of the limit, also if
    /// it is larger already.
    pub max_database_bytes: Option<u64>,
    /// Keep in-memory logical Z-set delta buffering armed on all user tables even when no CDC
    /// slot or materialized view is currently attached.
    ///
    /// When `true`, attaching the first materialized view or CDC slot on an actively written table
    /// never aborts in-flight write transactions with [`Error::CdcConsumerRaced`], while adding
    /// zero WAL `LogicalDeltaChunk` records and zero `.clog` bytes when no consumer needs them.
    /// Defaults to `false`.
    pub always_buffer_logical_deltas: bool,
    /// Per-open native scalar function configuration (disabled by default; never persisted).
    pub udf: UdfConfig,
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
            buffer_pool_pages: 512,
            avg_varlen_budget: DEFAULT_AVG_VARLEN_BUDGET,
            sync_on_commit: true,
            hint_sweeper: HintSweeperConfig::default(),
            group_commit: GroupCommitConfig::default(),
            exec: ExecutionConfig::default(),
            ingest: IngestConfig::default(),
            max_database_bytes: None,
            always_buffer_logical_deltas: false,
            udf: UdfConfig::default(),
        }
    }
}

/// Cumulative view creation work on this database handle. Times are summed
/// across attempts, so concurrent scans may overlap. Replay bytes count the
/// admitted frames and metadata consumed, including work on discarded seeds.
#[derive(Debug, Default, Clone, Copy)]
pub struct ViewSeedStats {
    pub commit_refills: u64,
    pub post_commit_refills: u64,
    pub replay_refills: u64,
    pub gate_time: Duration,
    /// Longest single hold of the write gate, and so the longest stall a writer can see.
    pub max_gate_time: Duration,
    pub off_gate_time: Duration,
    pub max_commit_lag: u64,
    /// Most CDC frame bytes appended but not yet replayed when a catch-up round began.
    pub max_lag_bytes: u64,
    pub replay_bytes: usize,
    pub replay_frames: usize,
    pub pressure_retries: u64,
    pub fresh_snapshots: u64,
    /// Tails replayed under the gate: short ones, and ones that writers kept from shrinking.
    pub gated_tail_replays: u64,
    pub gated_enrollment_failures: u64,
    pub gated_history_gaps: u64,
    pub gated_long_tails: u64,
    /// Work under the gate that ended early because of the time limit of its view.
    pub gated_timeouts: u64,
    /// Base-table scans during view seeding that were satisfied via a selective secondary/primary index.
    pub index_seeded_scans: u64,
    /// Base-table scans during view seeding that fell back to a full PAX table scan.
    pub full_seeded_scans: u64,
}

struct SeedTimer<'a> {
    stats: &'a Mutex<ViewSeedStats>,
    start: Instant,
    gated: bool,
}

impl Drop for SeedTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let mut stats = self.stats.lock().unwrap();
        if self.gated {
            stats.gate_time += elapsed;
            stats.max_gate_time = stats.max_gate_time.max(elapsed);
        } else {
            stats.off_gate_time += elapsed;
        }
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseStats {
    pub page_size: usize,
    pub total_pages_allocated: u32,
    /// What this open has written to `data.pax`, including its recovery. A page counts each time
    /// it is written, so this can be far more than the size of the file.
    pub data_bytes_written: u64,
    pub table_count: usize,
    pub latest_commit_ts: u64,
    pub current_lsn: Lsn,
    pub buffer_pool: BufferPoolStats,
    pub visibility_fast_path_hits: u64,
    pub visibility_slow_path_scans: u64,
    pub hint_sweeper: HintSweeperStats,
    pub wal: WalStats,
    pub cdc: CdcStats,
    pub spine_compactions: u64,
    pub view_seeds: ViewSeedStats,
    pub view_recovery: ViewRecoveryStats,
    pub view_checkpoints: ViewCheckpointStats,
    pub view_ttl: ViewTtlStats,
    pub in_memory_views: InMemoryViewStats,
    pub udf: UdfStats,
    /// How large the files are, and the limit.
    pub size: DatabaseSize,
}

/// All in-memory views of a database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InMemoryViewStats {
    pub views: usize,
    /// `exec.in_memory_view_budget_bytes`.
    pub budget_bytes: usize,
    /// Live memory currently reserved across all in-memory views, including dropped ones that a
    /// reader still holds.
    pub claimed_bytes: usize,
    /// `exec.in_memory_view_user_budget_bytes`: what the views of one user share, or zero.
    pub user_budget_bytes: usize,
    /// Users that have such a pool, what these use together, and the fullest of them.
    /// [`ViewMemoryStats::user_pool`](crate::ViewMemoryStats::user_pool) tells which one it is.
    pub user_pools: usize,
    pub user_pools_used_bytes: usize,
    pub fullest_user_pool_bytes: usize,
    /// Views evicted since the database was opened: the sum of the fields below. A view that was
    /// given up because of one that it reads counts under the reason of that one.
    pub evictions: u64,
    pub evicted_out_of_memory: u64,
    /// The query of the view failed, for example with a division by zero.
    pub evicted_failed: u64,
    /// The view needed more than its `limit_step_ms`.
    pub evicted_too_slow: u64,
}

struct CommitPublishState {
    next_publish_ts: u64,
}

/// In-memory record of a dropped table or index awaiting deferred physical page reclamation.
pub(crate) struct PendingDrop {
    /// Physical pages can be freed once `txn_mgr.oldest_active_txn_id() >= until_txn_id` (and no
    /// standalone `retained_history` scan is active).
    pub(crate) until_txn_id: TxnId,
    pub(crate) entry: PendingDropEntry,
}

#[derive(Debug, Clone)]
pub(crate) struct BlockedViewInfo {
    pub(crate) view_id: ViewId,
    pub(crate) name: String,
    pub(crate) reason: String,
    pub(crate) durable: bool,
}

#[derive(Default, Debug, Clone)]
pub(crate) struct BlockedViews {
    pub(crate) by_id: HashMap<ViewId, BlockedViewInfo>,
    pub(crate) by_name: HashMap<String, ViewId>,
    pub(crate) by_table: BTreeMap<TableId, (String, String)>,
}

impl BlockedViews {
    pub(crate) fn rebuild(
        entries: &[ViewCatalogEntry],
        root_reasons: &BTreeMap<ViewId, (String, bool)>,
    ) -> Self {
        if root_reasons.is_empty() || entries.is_empty() {
            return Self::default();
        }
        let mut sorted: Vec<&ViewCatalogEntry> = entries.iter().collect();
        sorted.sort_by_key(|e| e.view_id);

        let mut by_id: HashMap<ViewId, BlockedViewInfo> = HashMap::new();
        let mut by_name: HashMap<String, ViewId> = HashMap::new();
        let mut transitive_tables: HashMap<ViewId, BTreeSet<TableId>> = HashMap::new();

        for entry in &sorted {
            let mut tables: BTreeSet<TableId> = entry
                .source_table_ids
                .iter()
                .copied()
                .chain(entry.table_bindings.iter().map(|b| b.table_id))
                .collect();
            for dep in &entry.source_view_ids {
                if let Some(dep_tables) = transitive_tables.get(dep) {
                    tables.extend(dep_tables.iter().copied());
                }
            }
            transitive_tables.insert(entry.view_id, tables);

            let info = if let Some((reason, durable)) = root_reasons.get(&entry.view_id) {
                Some(BlockedViewInfo {
                    view_id: entry.view_id,
                    name: entry.name.clone(),
                    reason: reason.clone(),
                    durable: *durable,
                })
            } else {
                entry
                    .source_view_ids
                    .iter()
                    .find_map(|dep| by_id.get(dep))
                    .map(|parent| BlockedViewInfo {
                        view_id: entry.view_id,
                        name: entry.name.clone(),
                        reason: format!(
                            "depends on blocked view '{}': {}",
                            parent.name, parent.reason
                        ),
                        durable: parent.durable,
                    })
            };

            if let Some(info) = info {
                by_name.insert(info.name.clone(), info.view_id);
                by_id.insert(info.view_id, info);
            }
        }

        let mut by_table: BTreeMap<TableId, (String, String)> = BTreeMap::new();
        for entry in &sorted {
            let Some(info) = by_id.get(&entry.view_id) else {
                continue;
            };
            if let Some(tables) = transitive_tables.get(&entry.view_id) {
                for &tid in tables {
                    by_table
                        .entry(tid)
                        .or_insert_with(|| (info.name.clone(), info.reason.clone()));
                }
            }
        }

        Self {
            by_id,
            by_name,
            by_table,
        }
    }
}

struct CatalogState {
    next_table_id: u32,
    next_index_id: u32,
    next_view_id: u32,
    incomplete_drop: Option<TableId>,
    /// Indexes that `CREATE INDEX` has not finished. Writers maintain them, but nobody else knows
    /// them. Changes only while `checkpoint_gate` is held for writing. See [`index_build`].
    building: BTreeMap<IndexId, Arc<IndexHandle>>,
    /// Stays visible to catalog writers even while a cleaner owns the work item.
    abandoned: BTreeMap<IndexId, Arc<IndexHandle>>,
    tables_by_id: HashMap<TableId, Arc<TableHandle>>,
    table_ids_by_name: HashMap<String, TableId>,
    indexes_by_id: HashMap<IndexId, Arc<IndexHandle>>,
    index_ids_by_name: HashMap<String, IndexId>,
    table_indexes: HashMap<TableId, Vec<IndexId>>,
    /// The durable definition of every registered view. An entry joins or leaves together with
    /// its registration, right after the catalog image that says so was queued in the WAL.
    views_catalog: Vec<ViewCatalogEntry>,
    ordinary_views: Vec<OrdinaryViewEntry>,
    /// Missing for a view whose triggers have not changed since the database opened.
    trigger_generations: HashMap<ViewId, TriggerGenerations>,
    event_time: BTreeMap<ViewId, EventTimeFloor>,
    /// Seconds after which each durable view that has a TTL expires unused.
    view_ttl: BTreeMap<ViewId, u32>,
    view_creators: BTreeMap<ViewId, ViewCreator>,
    subscriptions: Vec<SubscriptionEntry>,
    next_subscription_id: u32,
    /// Dropped tables and indexes awaiting deferred physical page reclamation.
    pending_drops: Vec<PendingDrop>,
    /// Persisted internal CDC configuration stored inside `CatalogData` (Page 1).
    cdc_config: CdcConfig,
    /// Durable blocked-view flags persisted in `CatalogData::blocked_views` (NU-27).
    blocked_views: BTreeSet<ViewId>,
    /// Active blocked root views for this open (`view_id -> (reason, durable)`).
    blocked_reasons: BTreeMap<ViewId, (String, bool)>,
    /// Derived runtime view/table block index covering roots, dependents, and affected tables.
    blocked_runtime: BlockedViews,
}

impl CatalogState {
    /// Whether a table exists that users can refer to.
    fn has_table(&self, table_id: TableId) -> bool {
        !table_id.is_system() && self.tables_by_id.contains_key(&table_id)
    }

    /// Fail if an index has this name, or will have it.
    fn check_index_name(&self, name: &str) -> Result<()> {
        if self.index_ids_by_name.contains_key(name) {
            return Err(Error::IndexAlreadyExists(name.into()));
        }
        if self.building.values().any(|index| index.def.name == name) {
            return Err(Error::IndexBeingBuilt {
                index: name.into(),
                action: "create another index with this name".into(),
            });
        }
        Ok(())
    }
}

/// Tables whose sampled column statistics [`Database`] keeps at once.
const COLUMN_STATS_CACHE_TABLES: usize = 1024;

type ColumnStatsCache = Mutex<
    std::collections::HashMap<
        TableId,
        (
            (u32, u64, u64),
            Arc<Vec<crate::sql::opt::stats::ColumnStats>>,
        ),
    >,
>;

pub struct Database {
    // Dropped first so the background sweeper thread exits before storage handles close.
    hint_sweeper: HintSweeper,
    /// Persisted database identifier (copied if the directory is copied).
    database_id: DatabaseId,
    /// Process-unique identifier for this opened `Database` instance.
    instance_id: u64,
    dir: PathBuf,
    config: DbConfig,
    disk: Arc<DiskManager>,
    wal: Arc<WalManager>,
    cdc: Arc<CdcLog>,
    bp: Arc<BufferPool>,
    memory_mgr: Arc<MemoryManager>,
    spill_mgr: Arc<SpillManager>,
    /// How large the files are, and whether they may grow.
    usage: Arc<DiskUsage>,
    /// Helper threads shared by every query's parallel stages. Joined by `Drop`.
    exec_pool: Arc<ExecThreadPool>,
    /// Lazy native scalar function runtime (zero resources when disabled or empty, NU-28).
    udf: Arc<UdfRuntime>,
    txn_mgr: Arc<TxnManager>,
    catalog: Arc<RwLock<CatalogState>>,
    catalog_persist_lock: Arc<Mutex<()>>,
    checkpoint_gate: Arc<RwLock<()>>,
    /// Shared read lock held by concurrent commits; exclusive write lock held by DDL and view
    /// registration/drop to drain in-flight commits cleanly.
    commit_ddl_gate: Arc<RwLock<()>>,
    seed_admission: Mutex<SeedAdmission>,
    seed_changed: Condvar,
    topk_spare: std::sync::atomic::AtomicUsize,
    view_seeds: Mutex<ViewSeedStats>,
    /// Stage 1 lock: assigns monotonic `commit_ts` and appends `WalRecord::TxnCommit` in order.
    commit_assign_lock: Mutex<()>,
    /// Stage 3 sequencer: publishes `TxnStatus::Committed` and applies DBSP views in strict `commit_ts` order.
    commit_publish_state: Mutex<CommitPublishState>,
    commit_publish_cv: Condvar,
    /// Highest `commit_ts` whose Stage 3 publication (MVCC, CDC and every synchronous view swap)
    /// has completed. Updated under `commit_publish_state` (lock order: `commit_publish_state`
    /// then `published_frontier`) and read by view barriers without the sequencer lock, so a
    /// barrier never waits behind an in-progress Stage 3.
    published_frontier: Arc<Mutex<u64>>,
    published_frontier_cv: Arc<Condvar>,
    views: Arc<ViewRegistry>,
    view_checkpoints: Arc<ViewCheckpointer>,
    view_dropper: Arc<ViewDropper>,
    view_ttl: Arc<ViewTtlSweeper>,
    view_memory: Arc<ViewMemoryBudget>,
    /// Stops views that take too long in a commit.
    view_steps: StepWatcher,
    next_in_memory_view_id: AtomicU32,
    /// Evictions whose views no longer get the changes of transactions.
    handled_evictions: AtomicU64,
    view_recovery: Mutex<ViewRecoveryStats>,
    positions: Positions,
    rights: RightsStore,
    functions: FunctionStore,
    attachments: Attachments,
    spine_compactions: Arc<AtomicU64>,
    /// Sampled column statistics per table (ENG-6), keyed by schema version, structure
    /// epoch and estimated rows. Temporary tables share it: their IDs are never reused.
    column_stats_cache: ColumnStatsCache,
    /// The latest commit from which on an index is unique that was built since the database was
    /// opened. A plan that relies on it must not run in an older snapshot.
    unique_from: AtomicU64,
    last_recovery: Option<RecoveryResult>,
    /// One-shot test hook fired inside `vacuum`'s index maintenance exclusion, between the
    /// liveness decision for an index and the prune that acts on it. Mirrors
    /// `WalManager::test_write_hook`: private, so the deterministic regression test for that
    /// window lives in this module's `tests` submodule, and compiled out of release builds.
    #[cfg(test)]
    test_vacuum_prune_hook: Mutex<Option<VacuumPruneHook>>,
    /// See [`Self::set_join_method_for_tests`].
    forced_join: Mutex<ForcedJoin>,
    /// Runs once before a statement takes a snapshot, after its plan was validated.
    #[cfg(test)]
    test_before_snapshot_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Indexes whose pages have to be given back, see [`index_build`].
    abandoned_index_builds: Mutex<Vec<index_build::AbandonedBuild>>,
    /// Runs at every step of `CREATE INDEX`.
    #[cfg(test)]
    test_index_build_hook: Mutex<Option<index_build::BuildHook>>,
    /// The memory for the entries of a build, if it is not the usual one.
    #[cfg(test)]
    test_index_build_memory: Mutex<Option<usize>>,
    #[cfg(test)]
    test_apply_views_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// One-shot test hook handed to the next async materialized view created, which its worker
    /// runs once before its first CDC read (see `MaterializedView::set_test_async_start_hook`).
    #[cfg(test)]
    test_async_worker_start_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once in the next view creation, after Phase A released `commit_ddl_gate` and before
    /// the snapshot scan.
    #[cfg(test)]
    test_view_seed_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Called by each seed just before it takes the gates to register, with the zero-based
    /// call number.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    test_seed_register_hook: Mutex<Option<Box<dyn FnMut(usize) + Send>>>,
    #[cfg(test)]
    test_seed_register_calls: std::sync::atomic::AtomicUsize,
    /// Runs once after a new view has read one of the commits that it has to catch up with, and
    /// before it applies any of them. Gets the cancellation flag of its circuit.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    test_seed_read_hook: Mutex<Option<Box<dyn FnOnce(&std::sync::atomic::AtomicBool) + Send>>>,
    /// Cancellation flag of the last circuit lowered for a view.
    #[cfg(test)]
    test_seed_cancel: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
    /// Runs once before the next DDL CDC append with `(published_frontier, ddl_ts)`.
    #[cfg(test)]
    test_before_ddl_cdc_append_hook: Mutex<Option<BeforeDdlCdcAppendHook>>,
    /// Operator step hooks attached to every view circuit lowered from now on.
    #[cfg(test)]
    test_op_hooks: Mutex<Option<Arc<crate::dbsp::ops::TestOpHooks>>>,
    /// Runs at every step of a change of rights, with its name.
    #[cfg(test)]
    test_rights_hook: Mutex<Option<RightsHook>>,
    /// Runs at named points in `create_function` (`"staged"`, `"validated"`, `"before_sync"`, `"after_sync"`).
    #[cfg(test)]
    test_function_ddl_hook: Mutex<Option<FunctionDdlHook>>,
    /// One-shot test hook fired in Stage 3 right before `cdc.append_committed`.
    ///
    /// * `Ok(false)` skips the CDC append without degrading the log (simulating a crash between
    ///   the durable WAL `TxnCommit` and the Stage 3 CDC write).
    /// * `Err(_)` takes the real append-failure path, degrading the log exactly as a failing
    ///   `CdcLog::append_committed` would.
    #[cfg(test)]
    test_before_cdc_append_hook: Mutex<Option<BeforeCdcAppendHook>>,
    /// One-shot test hook fired with the reserved `commit_ts` once Stage 2's durable WAL sync has
    /// succeeded and before Stage 3 publishes anything. Parking a committing thread here
    /// reproduces the exact window in which a `commit_ts` is reserved, durable and still
    /// unpublished, which is what slot creation has to drain (F-004).
    #[cfg(test)]
    test_before_publish_hook: Mutex<Option<BeforePublishHook>>,
    /// One-shot test hook fired on the committing thread after its views are prepared (Tier-1
    /// reservations admitted / Tier-2 steps prepared) and before Stage 1 or WAL sync starts.
    #[cfg(test)]
    test_after_view_prepare_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Allocations observed on committing threads inside Stage-3 `apply_views` (F-005), and
    /// the number of such applies.
    #[cfg(test)]
    test_stage3_view_allocs: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    test_stage3_view_applies: std::sync::atomic::AtomicU64,
    /// Shared with the readers of restored view state, see `ViewStore::open_runs`.
    directory_lock: Arc<File>,
}

impl Drop for Database {
    fn drop(&mut self) {
        // First, because an expiry in progress needs everything below.
        self.view_ttl.stop();
        self.cdc.close();
        for v in self.views.views_in_order() {
            if let Some(e) = v.epoch() {
                e.shutdown();
                v.set_epoch(None);
            }
        }
        // Cancels every view, which also ends a checkpoint being written.
        self.views.stop_all_async_workers(&self.cdc);
        self.view_checkpoints.stop();
        self.view_dropper.wake_view_barriers();
        self.exec_pool.shutdown();
        self.udf.close();
    }
}

#[cfg(test)]
type VacuumPruneHook = Box<dyn Fn() + Send + Sync>;

/// A commit's encoded CDC frame with the segment space `CdcLog::prepare_append` promised it.
#[derive(Clone, Copy)]
struct CdcFrameRef<'a> {
    payload: &'a [u8],
    ticket: &'a CdcAppendTicket<'a>,
}

#[cfg(test)]
type BeforeCdcAppendHook = Box<dyn FnOnce(u64) -> Result<bool> + Send>;

#[cfg(test)]
type BeforePublishHook = Box<dyn FnOnce(u64) + Send>;

/// Receives `(published_frontier, ddl_ts)`.
#[cfg(test)]
type BeforeDdlCdcAppendHook = Box<dyn FnOnce(u64, u64) + Send>;

#[cfg(test)]
type RightsHook = Box<dyn FnMut(&'static str) + Send>;

#[cfg(test)]
type FunctionDdlHook = Box<dyn FnMut(&'static str) -> Result<()> + Send>;

/// A DDL event whose `commit_ts` is reserved and visible in MVCC but whose CDC frame is not yet
/// appended. `published_frontier` moves past `ddl_ts` only when this drops: after the WAL write
/// and the CDC append, or on any error path. A view barrier or catch-up reader that observes
/// the frontier therefore never runs ahead of the frame.
struct PendingDdlFrame<'a> {
    db: &'a Database,
    ddl_ts: u64,
    payload: Vec<u8>,
}

impl Drop for PendingDdlFrame<'_> {
    fn drop(&mut self) {
        self.db
            .advance_published_frontier(self.ddl_ts.saturating_add(1));
    }
}

/// Limit unlocked retries under memory pressure per snapshot.
const VIEW_SEED_PRESSURE_ROUNDS: usize = 8;
/// Unlocked catch-up rounds that may fail to shrink the lag by a quarter before the rest of
/// the tail is replayed under the gate. Rounds that do shrink it are free for writers.
const VIEW_SEED_STALLED_ROUNDS: usize = 2;
/// Every unlocked catch-up round of one snapshot, shrinking or not.
const VIEW_SEED_CATCH_UP_ROUNDS: usize = 64;
/// How often a view with a time limit may use it up under the gate, before it is too slow to be
/// created. In between, it catches up without the gate.
const VIEW_SEED_TIMED_OUT_ROUNDS: usize = 3;
/// Frames coalesced into one seeding replay step.
const VIEW_SEED_STEP_FRAMES: usize = 256;

#[derive(Default)]
struct SeedAdmission {
    pins: HashSet<TxnId>,
    waiting_ddl: usize,
}

/// History a view under construction pins while it seeds without `commit_ddl_gate`: the
/// read-only MVCC transaction its snapshot belongs to, and the CDC seed pin that keeps
/// the tail after `seed_ts` recorded and readable. Releases whatever is still held on drop, so
/// every failure path unpins.
struct ViewSeedPin<'a> {
    db: &'a Database,
    txn: Option<TxnId>,
    view_id: ViewId,
}

impl ViewSeedPin<'_> {
    fn finish_txn(&mut self) {
        if let Some(txn) = self.txn.take() {
            let mut admission = self.db.seed_admission.lock().unwrap();
            self.db.txn_mgr.finish_readonly(txn);
            admission.pins.remove(&txn);
            self.db.seed_changed.notify_all();
        }
    }
}

impl Drop for ViewSeedPin<'_> {
    fn drop(&mut self) {
        self.finish_txn();
        self.db.cdc.release_view_seed(self.view_id);
    }
}

struct PreparedCommitDeltas {
    view_deltas: HashMap<TableId, ExecBatch>,
    wal_chunks: Vec<WalRecord>,
    cdc_frame: Option<Vec<u8>>,
}

impl Database {
    /// Open an existing database directory (running crash recovery) or create a new one.
    pub fn open(dir: impl AsRef<Path>, mut config: DbConfig) -> Result<Self> {
        validate_page_size(config.page_size)?;
        config.exec.validate()?;
        config.udf.validate()?;
        if config.exec.in_memory_view_default_limit_step_ms > 0
            || config.exec.in_memory_view_user_limit_step_ms > 0
        {
            check_time_limits_supported()?;
        }
        let dir = dir.as_ref().to_path_buf();
        private_fs::create_dir_all(&dir)?;
        let directory_lock = private_fs::open_or_create(dir.join("fdb.lock"))?;
        acquire_directory_lock(&directory_lock)?;

        let memory_mgr = Arc::new(MemoryManager::from_config(&config.exec));
        let view_memory = Arc::new(ViewMemoryBudget::new(
            config.exec.in_memory_view_budget_bytes,
            config.exec.in_memory_view_user_budget_bytes,
        ));
        let spill_mgr = Arc::new(SpillManager::open_for_database(
            &dir,
            config.exec.spill_dir.as_deref(),
            config.exec.max_spill_bytes,
        )?);

        let data_path = dir.join("data.pax");
        let wal_path = dir.join("wal.log");

        if data_path.exists() && std::fs::metadata(&data_path)?.len() > 0 {
            config.page_size = stored_page_size(&data_path, &wal_path)?;
        }
        // Counts from the start, but refuses nothing before the database is open.
        let usage = DiskUsage::new(&dir, config.page_size, config.max_database_bytes)?;
        spill_mgr.count_in(Arc::clone(&usage) as _);

        let syncs = Arc::new(Syncs::default());

        // Phase 1: open and sanitize `<db_dir>/cdc/` without catalog config so any torn `.clog`
        // tail is truncated cleanly before WAL recovery and before GC or coverage reconciliation.
        let cdc = Arc::new(CdcLog::open_sanitized(dir.join("cdc"), Arc::clone(&syncs))?);
        if config.always_buffer_logical_deltas {
            cdc.set_always_buffer(crate::cdc::CdcRecordingScope::AllTables);
        }
        cdc.count_in(&usage);
        let cdc_last_ts = cdc.last_commit_ts();
        if cdc_last_ts > MAX_COUNTER {
            return Err(Error::CdcCorrupt {
                path: dir.join("cdc"),
                offset: 0,
                reason: format!("commit timestamp {cdc_last_ts}, which nothing reaches"),
            });
        }

        let (disk_raw, created) = DiskManager::open_or_create(&data_path, config.page_size)?;
        let disk = Arc::new(disk_raw.with_syncs(Arc::clone(&syncs)));
        let wal = WalManager::open_or_create_with_config(
            &wal_path,
            config.sync_on_commit,
            config.group_commit,
        )?;
        let wal = Arc::new(wal.with_syncs(syncs));
        disk.count_in(&usage);
        wal.count_in(&usage)?;

        let (recovery_opt, meta, catalog_data) = if created {
            let meta = MetaPageData::new(config.page_size, DatabaseId::random()?);
            let mut meta_buf = PageBuf::new(config.page_size);
            meta_buf.with_mut(|b| meta.write_to(b));
            disk.write_page_prechecksummed(PageId::META, &meta_buf)?;

            let cat = CatalogData::default();
            let mut cat_buf = PageBuf::new(config.page_size);
            cat_buf.with_mut(|b| cat.write_to(b))?;
            disk.write_page_prechecksummed(PageId::CATALOG, &cat_buf)?;
            disk.sync()?;
            File::open(&dir)?.sync_all()?;
            wal.set_log_start(Lsn(wal.current_lsn().0 + 1));
            cdc.apply_config(cat.cdc_config.clone());
            (None, meta, cat)
        } else {
            let rec = recover(&disk, &wal, cdc_last_ts)?;
            let meta = MetaPageData::read_from(&disk.read_page(PageId::META)?)?;
            let cat = CatalogData::read_from(&disk.read_page(PageId::CATALOG)?)?;
            // Phase 2: install the durable catalog CDC config, schemas, and transitive view pins
            // BEFORE coverage reconciliation, discard, or WAL projection.
            cdc.apply_config(cat.cdc_config.clone());
            for entry in &cat.tables {
                if !entry.schema.table_id.is_system() {
                    cdc.register_table_schema(&entry.schema);
                }
            }
            for view in &cat.views {
                let tables = transitive_catalog_source_tables(&cat.views, view.view_id);
                if !tables.is_empty() {
                    cdc.pin_view_checkpoint(view.view_id, 0, &tables);
                }
            }
            cdc.discard_after(rec.committed_head)?;
            cdc.resolve_history(rec.committed_head, rec.cdc_flushed_commit_ts)?;
            // Project the WAL logical tail `(cdc_last_ts, wal_latest_ts]` into `CdcLog`.
            //
            // Bound projected frames by hard `MAX_FRAME_PAYLOAD_LEN` rather than the soft
            // `cat.cdc_config.max_txn_frame_bytes` so lowering the soft cap after committing a
            // large WAL frame never breaks crash projection.
            let mut projected = false;
            for frame in &rec.recovered_cdc_frames {
                let (commit_ts, outcome) = match frame {
                    RecoveredCdcFrame::Txn {
                        commit_ts,
                        txn_id,
                        chunks,
                    } => {
                        if *commit_ts <= cdc_last_ts {
                            continue;
                        }
                        let outcome = pack_frame_entries(chunks).and_then(|payload| {
                            if payload.len() > MAX_FRAME_PAYLOAD_LEN {
                                return Err(Error::Unsupported(format!(
                                    "recovered CDC frame is {} bytes, exceeding hard segment \
                                     limit {MAX_FRAME_PAYLOAD_LEN}",
                                    payload.len()
                                )));
                            }
                            frame_table_bytes(&payload)?;
                            cdc.append_recovered(*commit_ts, *txn_id, &payload)
                        });
                        (*commit_ts, outcome)
                    }
                    RecoveredCdcFrame::Ddl { commit_ts, payload } => {
                        if *commit_ts <= cdc_last_ts {
                            continue;
                        }
                        let outcome = pack_frame_entries(std::slice::from_ref(payload)).and_then(
                            |frame_payload| {
                                if frame_payload.len() > MAX_FRAME_PAYLOAD_LEN {
                                    return Err(Error::Unsupported(format!(
                                        "recovered DDL CDC frame is {} bytes, exceeding hard \
                                         segment limit {MAX_FRAME_PAYLOAD_LEN}",
                                        frame_payload.len()
                                    )));
                                }
                                frame_table_bytes(&frame_payload)?;
                                cdc.append_recovered(*commit_ts, TxnId::NONE, &frame_payload)
                            },
                        );
                        (*commit_ts, outcome)
                    }
                };
                match outcome {
                    Ok(()) => projected = true,
                    Err(err) => {
                        let retryable = matches!(err, Error::Io(_))
                            || matches!(&err, Error::RecoveryRequired(c) if c.is_sync_failure());
                        if !retryable {
                            cdc.record_permanent_gap(commit_ts)?;
                        }
                        cdc.mark_degraded_with_blocking(
                            CdcDegradation {
                                reason: format!(
                                    "WAL logical tail projection failed at commit_ts \
                                     {commit_ts}: {err}"
                                ),
                                at_commit_ts: commit_ts,
                                retryable,
                            },
                            retryable,
                        );
                        if retryable {
                            break;
                        }
                    }
                }
            }
            if projected {
                cdc.flush_and_sync()?;
            }
            (Some(rec), meta, cat)
        };

        let bp = Arc::new(BufferPool::new(
            config.buffer_pool_pages,
            Arc::clone(&disk),
            Arc::clone(&wal),
        ));

        let txn_mgr = match &recovery_opt {
            Some(rec) => Arc::new(TxnManager::new_for_database(
                rec.committed_head,
                rec.next_txn_id,
                rec.next_commit_ts,
                rec.settled_before,
                rec.txn_statuses.clone(),
            )),
            None => Arc::new(TxnManager::new_for_database(
                meta.committed_head,
                meta.next_txn_id,
                meta.next_commit_ts,
                TxnId(1),
                HashMap::new(),
            )),
        };

        let mut tables_by_id = HashMap::new();
        let mut table_ids_by_name = HashMap::new();
        let mut indexes_by_id = HashMap::new();
        let mut index_ids_by_name = HashMap::new();
        let mut table_indexes: HashMap<TableId, Vec<IndexId>> = HashMap::new();
        let mut max_tid = recovery_opt
            .as_ref()
            .map_or(meta.next_table_id, |recovery| recovery.next_table_id);
        let mut max_iid = recovery_opt
            .as_ref()
            .map_or(meta.next_index_id, |recovery| recovery.next_index_id);
        // Decoding the catalog checked that every view ID is below its high-water mark.
        let max_vid = recovery_opt
            .as_ref()
            .map_or(meta.next_view_id, |recovery| recovery.next_view_id)
            .max(catalog_data.next_view_id);

        for entry in catalog_data.tables {
            let tid = entry.schema.table_id;
            if !tid.is_system() {
                max_tid = max_tid.max(tid.0.saturating_add(1));
            }
            // Recover exact max RowId from the rightmost leaf so RowIds never collide after crash.
            let max_existing = find_max_row_id_in_tree(&bp, entry.root_page_id).unwrap_or(0);
            let last_row_id = max_existing.max(entry.next_row_id.0.saturating_sub(1));
            if last_row_id > MAX_COUNTER {
                return Err(Error::CorruptPage {
                    page_id: entry.root_page_id,
                    reason: format!("the table has row {last_row_id}, which nothing reaches"),
                });
            }
            let next_row_id = RowId(last_row_id + 1);
            let name = entry.schema.name.clone();
            let handle = Arc::new(TableHandle::new(
                entry.schema,
                entry.root_page_id,
                next_row_id,
                entry.avg_varlen_budget,
                entry.owner,
                entry.creator,
            ));
            let mut subscriptions = catalog_data.subscriptions.iter();
            if subscriptions.any(|s| Some(s.id) == entry.owner && s.is_loading()) {
                handle.set_complete_from(u64::MAX);
            }
            tables_by_id.insert(tid, handle);
            if !tid.is_system() {
                table_ids_by_name.insert(name, tid);
            }
        }

        for entry in catalog_data.indexes {
            let iid = entry.def.index_id;
            let tid = entry.def.table_id;
            max_iid = max_iid.max(iid.0.saturating_add(1));
            let name = entry.def.name.clone();
            let handle = Arc::new(IndexHandle::new(entry.def, entry.root_page_id));
            indexes_by_id.insert(iid, handle);
            index_ids_by_name.insert(name, iid);
            table_indexes.entry(tid).or_default().push(iid);
        }
        for ids in table_indexes.values_mut() {
            ids.sort_unstable();
        }
        let pending_drops: Vec<PendingDrop> = catalog_data
            .pending_drops
            .into_iter()
            .map(|entry| {
                match &entry.kind {
                    PendingDropKind::Index { table_id, index_id } => {
                        if !table_id.is_system() {
                            max_tid = max_tid.max(table_id.0.saturating_add(1));
                        }
                        max_iid = max_iid.max(index_id.0.saturating_add(1));
                    }
                    PendingDropKind::Table {
                        table_id, indexes, ..
                    } => {
                        if !table_id.is_system() {
                            max_tid = max_tid.max(table_id.0.saturating_add(1));
                        }
                        for &(iid, _) in indexes {
                            max_iid = max_iid.max(iid.0.saturating_add(1));
                        }
                    }
                }
                PendingDrop {
                    until_txn_id: TxnId(0),
                    entry,
                }
            })
            .collect();

        let checkpoint_gate = Arc::new(RwLock::new(()));
        let hint_sweeper = HintSweeper::start(
            config.hint_sweeper,
            Arc::clone(&bp),
            Arc::clone(&txn_mgr),
            Arc::clone(&checkpoint_gate),
        )?;

        let next_publish_ts = txn_mgr.watermarks().1;

        // Every commit of this session records frames for enabled objects at open (the
        // persisted catalog config, durable base slots, or cataloged views). Reconcile floors so
        // a frameless commit right after open is not misclassified as missing history (F-003).
        let committed_head = txn_mgr.latest_commit_ts();
        cdc.note_empty_commit(committed_head);
        if cdc.should_record() {
            cdc.note_recording_armed_at(committed_head)?;
        }

        let views = Arc::new(ViewRegistry::new());
        let commit_ddl_gate = Arc::new(RwLock::new(()));
        let view_checkpoints = Arc::new(ViewCheckpointer::new(
            Arc::clone(&views),
            Arc::clone(&cdc),
            Arc::clone(&wal),
            Arc::clone(&spill_mgr),
            Arc::clone(&txn_mgr),
            Arc::clone(&checkpoint_gate),
            Arc::clone(&commit_ddl_gate),
            config.exec.view_checkpoint_delta_bytes,
        ));
        let exec_pool =
            Arc::new(ExecThreadPool::new(config.exec.worker_threads).passing_on(Reserve::pass_on));
        let udf = Arc::new(UdfRuntime::new(config.udf.clone(), Arc::clone(&memory_mgr)));

        let has_age_retention = catalog_data.cdc_config.has_age_retention();
        let has_view_ttl = !catalog_data.view_ttl.is_empty();
        let catalog = Arc::new(RwLock::new(CatalogState {
            next_table_id: max_tid.max(1),
            next_index_id: max_iid.max(1),
            next_view_id: max_vid.max(1),
            incomplete_drop: None,
            building: BTreeMap::new(),
            abandoned: BTreeMap::new(),
            tables_by_id,
            table_ids_by_name,
            indexes_by_id,
            index_ids_by_name,
            table_indexes,
            views_catalog: catalog_data.views,
            ordinary_views: catalog_data.ordinary_views,
            trigger_generations: HashMap::new(),
            event_time: catalog_data.event_time,
            view_ttl: catalog_data.view_ttl,
            view_creators: catalog_data.view_creators,
            subscriptions: catalog_data.subscriptions,
            next_subscription_id: catalog_data.next_subscription_id.max(1),
            pending_drops,
            cdc_config: catalog_data.cdc_config,
            blocked_views: catalog_data.blocked_views,
            blocked_reasons: BTreeMap::new(),
            blocked_runtime: BlockedViews::default(),
        }));
        let catalog_persist_lock = Arc::new(Mutex::new(()));
        let published_frontier = Arc::new(Mutex::new(committed_head));
        let published_frontier_cv = Arc::new(Condvar::new());
        let view_dropper = Arc::new(ViewDropper {
            writer: CatalogWriter {
                catalog: Arc::clone(&catalog),
                persist_lock: Arc::clone(&catalog_persist_lock),
                wal: Arc::clone(&wal),
                bp: Arc::clone(&bp),
                page_size: config.page_size,
            },
            views: Arc::clone(&views),
            cdc: Arc::clone(&cdc),
            checkpoint_gate: Arc::clone(&checkpoint_gate),
            commit_ddl_gate: Arc::clone(&commit_ddl_gate),
            view_checkpoints: Arc::clone(&view_checkpoints),
            published_frontier: Arc::clone(&published_frontier),
            published_frontier_cv: Arc::clone(&published_frontier_cv),
        });
        let view_ttl = Arc::new(ViewTtlSweeper::new(Arc::clone(&view_dropper)));
        static NEXT_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);
        let db = Self {
            hint_sweeper,
            database_id: meta.database_id,
            instance_id: NEXT_INSTANCE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dir,
            config,
            disk,
            wal,
            cdc,
            bp,
            memory_mgr,
            spill_mgr,
            usage,
            exec_pool,
            udf,
            txn_mgr,
            catalog,
            catalog_persist_lock,
            checkpoint_gate,
            commit_ddl_gate,
            seed_admission: Mutex::new(SeedAdmission::default()),
            seed_changed: Condvar::new(),
            topk_spare: std::sync::atomic::AtomicUsize::new(1000),
            view_seeds: Mutex::default(),
            commit_assign_lock: Mutex::new(()),
            commit_publish_state: Mutex::new(CommitPublishState { next_publish_ts }),
            commit_publish_cv: Condvar::new(),
            published_frontier,
            published_frontier_cv,
            views,
            view_checkpoints,
            view_dropper,
            view_ttl,
            view_memory,
            view_steps: StepWatcher::default(),
            next_in_memory_view_id: AtomicU32::new(crate::types::TEMP_ID_BIT),
            handled_evictions: AtomicU64::new(0),
            view_recovery: Mutex::default(),
            positions: Positions::default(),
            rights: RightsStore::default(),
            functions: FunctionStore::default(),
            attachments: Attachments::default(),
            spine_compactions: Arc::new(AtomicU64::new(0)),
            column_stats_cache: Mutex::default(),
            unique_from: AtomicU64::new(0),
            last_recovery: recovery_opt,
            #[cfg(test)]
            test_vacuum_prune_hook: Mutex::new(None),
            forced_join: Mutex::default(),
            #[cfg(test)]
            test_before_snapshot_hook: Mutex::new(None),
            abandoned_index_builds: Mutex::default(),
            #[cfg(test)]
            test_index_build_hook: Mutex::new(None),
            #[cfg(test)]
            test_index_build_memory: Mutex::new(None),
            #[cfg(test)]
            test_apply_views_hook: Mutex::new(None),
            #[cfg(test)]
            test_async_worker_start_hook: Mutex::new(None),
            #[cfg(test)]
            test_view_seed_hook: Mutex::new(None),
            #[cfg(test)]
            test_seed_register_hook: Mutex::new(None),
            #[cfg(test)]
            test_seed_register_calls: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            test_seed_read_hook: Mutex::new(None),
            #[cfg(test)]
            test_seed_cancel: Mutex::new(None),
            #[cfg(test)]
            test_before_ddl_cdc_append_hook: Mutex::new(None),
            #[cfg(test)]
            test_op_hooks: Mutex::new(None),
            #[cfg(test)]
            test_rights_hook: Mutex::new(None),
            #[cfg(test)]
            test_function_ddl_hook: Mutex::new(None),
            #[cfg(test)]
            test_before_cdc_append_hook: Mutex::new(None),
            #[cfg(test)]
            test_before_publish_hook: Mutex::new(None),
            #[cfg(test)]
            test_after_view_prepare_hook: Mutex::new(None),
            #[cfg(test)]
            test_stage3_view_allocs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            test_stage3_view_applies: std::sync::atomic::AtomicU64::new(0),
            directory_lock: Arc::new(directory_lock),
        };
        // Zero transactions are active at open, so reclaim any deferred drops left behind before
        // shutdown or crash.
        db.reclaim_pending_drops()?;
        // Build immutable function catalog snapshot before rights, ordinary views, or views load
        // (N4.3). Reading metadata starts no UDF workers or discovery (NU-28).
        db.load_functions()?;
        db.load_rights()?;
        if db.knows_all_users() {
            // Left behind by a crash after `DROP USER`.
            db.drop_ordinary_views_without_creator()?;
        }
        db.validate_ordinary_views()?;
        db.recover_views()?;
        db.finish_loading_rights();
        if has_age_retention {
            db.view_checkpoints.ensure_running()?;
        }
        if has_view_ttl {
            // Recovery is not idle time.
            for view in db.views.views_in_order() {
                view.usage().touch();
            }
            db.view_ttl.ensure_running()?;
        }
        // Now that view recovery has replaced provisional `0` pins with real checkpoint cuts,
        // enforce configured age/byte retention and disabled-table reclamation eagerly on open
        // without discarding fresh unpinned history of enabled tables. Skip eager GC when CDC
        // opened degraded (e.g. manifest rebuild or `.tmp` adoption cleared durable slots) so
        // salvaged sealed segments remain readable until slots are recreated.
        if !db.cdc.is_degraded() {
            let _ = db.cdc.collect_retention_and_disabled();
        }
        db.usage.set_transactions(db.txn_mgr.listed_txns() as u64);
        db.usage.enforce()?;
        Ok(db)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn config(&self) -> &DbConfig {
        &self.config
    }

    /// The random ID that this database got when it was created. A copy of its files has the same.
    pub fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.memory_mgr
    }

    pub fn spill_manager(&self) -> &Arc<SpillManager> {
        &self.spill_mgr
    }

    /// Helper threads shared by every query's parallel stages.
    pub fn exec_pool(&self) -> &Arc<ExecThreadPool> {
        &self.exec_pool
    }

    #[doc(hidden)]
    pub fn udf_runtime(&self) -> &Arc<UdfRuntime> {
        &self.udf
    }

    pub(crate) fn functions(&self) -> &FunctionStore {
        &self.functions
    }

    pub(crate) fn with_ddl_write_gate<T>(&self, f: impl FnOnce() -> T) -> T {
        let _ddl = self.commit_ddl_gate.write().unwrap();
        f()
    }

    #[cfg(test)]
    pub(crate) fn set_test_function_ddl_hook(
        &self,
        hook: Option<Box<dyn FnMut(&'static str) -> Result<()> + Send>>,
    ) {
        *self.test_function_ddl_hook.lock().unwrap() = hook;
    }

    #[cfg(test)]
    pub(crate) fn run_test_function_ddl_hook(&self, step: &'static str) -> Result<()> {
        let mut guard = self.test_function_ddl_hook.lock().unwrap();
        if let Some(hook) = guard.as_mut() {
            hook(step)?;
        }
        Ok(())
    }

    pub fn run_fd_pool(&self) -> &Arc<RunFdPool> {
        self.spill_mgr.fd_pool()
    }

    pub fn last_recovery(&self) -> Option<&RecoveryResult> {
        self.last_recovery.as_ref()
    }

    /// Whether this open database handle can no longer accept writes and must be reopened for
    /// recovery (for example after a failed file sync, an incomplete table drop, or a failed
    /// structural tree split).
    pub fn needs_recovery(&self) -> bool {
        if self.wal.syncs().have_failed() {
            return true;
        }
        let cat = self.catalog.read().unwrap();
        if cat.incomplete_drop.is_some() {
            return true;
        }
        cat.tables_by_id
            .values()
            .any(|t| t.ensure_structure_ready().is_err())
            || cat
                .indexes_by_id
                .values()
                .any(|i| i.ensure_structure_ready().is_err())
    }

    /// The latest commit. A transaction that begins now reads at it or at a later one, and every
    /// reader of a `REFRESH SYNC` view already has its changes.
    ///
    /// If a commit is just handing its changes to the views, this waits until it is done. If two
    /// calls return the same, a transaction that began in between reads at exactly this commit.
    pub fn latest_commit_ts(&self) -> u64 {
        let committed = self.committed_ts();
        let mut frontier = self
            .published_frontier
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Whoever publishes a commit always moves the frontier past it, also after a panic.
        while *frontier < committed {
            frontier = self
                .published_frontier_cv
                .wait(frontier)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        committed
    }

    /// [`Self::latest_commit_ts`] without waiting, for callers that are part of what it waits for.
    /// Synchronous views may still be behind, unless the caller holds `commit_ddl_gate.write()`.
    fn committed_ts(&self) -> u64 {
        self.txn_mgr.latest_commit_ts()
    }

    /// Highest `commit_ts` whose Stage 3 publication, including every synchronous view swap, has
    /// completed. Every lower commit has also completed because Stage 3 runs in `commit_ts`
    /// order.
    fn published_view_frontier(&self) -> u64 {
        *self
            .published_frontier
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Record a sequencer advance. Called with `commit_publish_state` held, after the slot's
    /// views have been applied.
    fn advance_published_frontier(&self, next_publish_ts: u64) {
        let mut frontier = self
            .published_frontier
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let published = next_publish_ts.saturating_sub(1);
        if published > *frontier {
            *frontier = published;
            self.published_frontier_cv.notify_all();
            drop(frontier);
            self.cdc.view_writers.note_published();
            self.view_checkpoints.note_commit();
        }
    }

    pub fn hint_sweeper_stats(&self) -> HintSweeperStats {
        self.hint_sweeper.stats()
    }

    /// Switch early writeback on or off. Syncs the pages first, because the next request would
    /// otherwise also have to write those that were left without one.
    #[doc(hidden)]
    pub fn bench_early_writeback(&self, enabled: bool) -> Result<()> {
        self.disk.sync()?;
        self.bp
            .early_writeback
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Start or stop counting encoded frames, including those in logs replaced during the build.
    #[doc(hidden)]
    pub fn bench_record_sizes(
        &self,
        enable: bool,
    ) -> std::collections::BTreeMap<&'static str, (u64, u64)> {
        self.wal.measure_records(enable)
    }

    pub fn wal_stats(&self) -> WalStats {
        self.wal.stats()
    }
}

impl Database {
    /// Partition `range` on `table_id` into disjoint `RowId` morsels by walking strictly internal
    /// B+ tree nodes (zero leaf I/O for trees of height >= 2), along with size estimates.
    pub fn split_table_morsels(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        target_morsels: usize,
    ) -> Result<TableMorselPlan> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        split_table_morsels(&self.bp, &handle, range, target_morsels)
    }

    /// Estimate the index entries in `[lower, upper)`. See [`estimate_range_entries`].
    pub(crate) fn estimate_index_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
    ) -> Result<f64> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let index = self.get_index_handle(index_id)?;
        estimate_range_entries(&self.bp, &index, lower, upper)
    }

    /// Sample a table for column statistics. See [`crate::btree::sample_table`].
    pub(crate) fn sample_table(
        &self,
        table_id: TableId,
        max_leaves: usize,
    ) -> Result<crate::sql::opt::stats::TableSample> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        crate::btree::sample_table(&self.bp, &handle, max_leaves)
    }

    /// `(schema version, structure epoch)` of a table: column statistics sampled under an
    /// equal pair (and an equal row estimate) are reused.
    pub(crate) fn table_stats_epoch(&self, table_id: TableId) -> Result<(u32, u64)> {
        let handle = self.get_table_handle(table_id)?;
        Ok((handle.schema_snapshot().version, handle.smo_epoch()))
    }

    /// Cached column statistics of `table_id`, if they were computed under `key`.
    pub(crate) fn cached_column_stats(
        &self,
        table_id: TableId,
        key: (u32, u64, u64),
    ) -> Option<Arc<Vec<crate::sql::opt::stats::ColumnStats>>> {
        let cache = self.column_stats_cache.lock().unwrap();
        cache
            .get(&table_id)
            .filter(|(k, _)| *k == key)
            .map(|(_, v)| Arc::clone(v))
    }

    pub(crate) fn cache_column_stats(
        &self,
        table_id: TableId,
        key: (u32, u64, u64),
        stats: Arc<Vec<crate::sql::opt::stats::ColumnStats>>,
    ) {
        let mut cache = self.column_stats_cache.lock().unwrap();
        // Entries of dropped tables are never looked up again: bound the map instead.
        if cache.len() >= COLUMN_STATS_CACHE_TABLES && !cache.contains_key(&table_id) {
            cache.clear();
        }
        cache.insert(table_id, (key, stats));
    }

    /// Estimate an index's entries and the distinct values of its leading key columns, whose
    /// types are `types`. See [`estimate_prefix_ndv`].
    pub(crate) fn estimate_index_ndv(
        &self,
        index_id: IndexId,
        types: &[DataType],
    ) -> Result<(f64, f64)> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let index = self.get_index_handle(index_id)?;
        estimate_prefix_ndv(&self.bp, &index, types)
    }

    pub(crate) fn attachments(&self) -> &Attachments {
        &self.attachments
    }

    pub(crate) fn positions(&self) -> &Positions {
        &self.positions
    }

    /// Number of frames in the buffer pool. The planner asks for it for every statement.
    pub(crate) fn buffer_pool_pages(&self) -> usize {
        self.bp.capacity_pages()
    }

    /// Use the same method for all joins of statements that are prepared from now on, for tests and
    /// `plan-bench`. Joins inside of recursive steps still decide in each round.
    #[doc(hidden)]
    pub fn set_join_method_for_tests(&self, method: ForcedJoin) {
        *self.forced_join.lock().unwrap() = method;
    }

    pub(crate) fn forced_join(&self) -> ForcedJoin {
        *self.forced_join.lock().unwrap()
    }

    /// Statistics of all parts of the database. This looks at its files, so it can take much longer
    /// than a small statement. Do not call it for every one.
    pub fn stats(&self) -> DatabaseStats {
        let (next_page_id, ..) = self.disk.alloc_state();
        let table_count = self.catalog.read().unwrap().table_ids_by_name.len();
        let (visibility_fast_path_hits, visibility_slow_path_scans) =
            self.txn_mgr.visibility_stats();
        DatabaseStats {
            page_size: self.config.page_size,
            total_pages_allocated: next_page_id,
            data_bytes_written: self.disk.bytes_written(),
            table_count,
            latest_commit_ts: self.txn_mgr.latest_commit_ts(),
            current_lsn: self.wal.current_lsn(),
            buffer_pool: self.bp.stats(),
            visibility_fast_path_hits,
            visibility_slow_path_scans,
            hint_sweeper: self.hint_sweeper.stats(),
            wal: self.wal.stats(),
            cdc: self.cdc.stats(),
            spine_compactions: self.spine_compactions.load(AtomicOrdering::Relaxed),
            view_seeds: *self.view_seeds.lock().unwrap(),
            view_recovery: *self.view_recovery.lock().unwrap(),
            view_checkpoints: self.view_checkpoints.stats(),
            view_ttl: self.view_ttl.stats(),
            in_memory_views: self.in_memory_view_stats(),
            udf: self.udf.stats(),
            size: self.usage.size(),
        }
    }

    fn in_memory_view_stats(&self) -> InMemoryViewStats {
        let evicted_out_of_memory = self.view_memory.evicted_out_of_memory();
        let evicted_failed = self.view_memory.evicted_failed();
        let evicted_too_slow = self.view_memory.evicted_too_slow();
        let used: Vec<usize> = (self.view_memory.user_pools().iter())
            .map(|pool| pool.used_bytes)
            .collect();
        InMemoryViewStats {
            views: self
                .views
                .views_in_order()
                .iter()
                .filter(|v| v.is_in_memory())
                .count(),
            budget_bytes: self.view_memory.total(),
            claimed_bytes: self.view_memory.used_bytes(),
            user_budget_bytes: self.view_memory.user_pool_bytes(),
            user_pools: used.len(),
            user_pools_used_bytes: used.iter().sum(),
            fullest_user_pool_bytes: used.iter().copied().max().unwrap_or(0),
            evictions: evicted_out_of_memory + evicted_failed + evicted_too_slow,
            evicted_out_of_memory,
            evicted_failed,
            evicted_too_slow,
        }
    }

    /// Transactions need not keep their changes for a view that was evicted. Called after a
    /// commit has released its locks, which costs one comparison if nothing was evicted.
    fn stop_feeding_evicted_views(&self) {
        let evictions = self.view_memory.evictions();
        if self.handled_evictions.load(AtomicOrdering::Acquire) < evictions
            && self
                .handled_evictions
                .fetch_max(evictions, AtomicOrdering::AcqRel)
                < evictions
        {
            for id in self.views.gone_sync_views() {
                self.cdc.stop_feeding_view(id);
            }
        }
    }
}

/// Take the exclusive advisory lock that makes one database directory single-writer.
///
/// A bare `try_lock` is not enough: the lock belongs to the open file *description*, and `fork`
/// duplicates that description into the child. If the host process spawns a subprocess while a
/// `Database` is open, the child holds a copy of the lock until it reaches `exec` and
/// `O_CLOEXEC` closes it. A `Database::open` landing in that window sees the previous handle's
/// lock still held and fails with `WouldBlock` even though no other database handle exists.
///
/// Retry briefly so an unrelated `fork`/`exec` elsewhere in the process cannot turn a valid open
/// into a spurious error, while a genuinely concurrent handle still fails fast and with the same
/// error it always did.
fn acquire_directory_lock(lock_file: &File) -> Result<()> {
    const ATTEMPTS: u32 = 50;
    const BACKOFF: Duration = Duration::from_millis(10);

    let mut last = None;
    for attempt in 0..ATTEMPTS {
        match lock_file.try_lock() {
            Ok(()) => return Ok(()),
            Err(err) => {
                let err = std::io::Error::from(err);
                let contended = err.kind() == std::io::ErrorKind::WouldBlock;
                last = Some(err);
                if !contended {
                    break;
                }
                if attempt + 1 < ATTEMPTS {
                    std::thread::sleep(BACKOFF);
                }
            }
        }
    }
    Err(Error::Io(last.unwrap_or_else(|| {
        std::io::Error::from(std::io::ErrorKind::WouldBlock)
    })))
}

fn stored_page_size(data: &Path, wal: &Path) -> Result<usize> {
    let read_disk_meta = || -> Result<usize> {
        let mut file = File::open(data)?;
        let mut prefix = [0; 88];
        file.read_exact(&mut prefix)?;
        let page_size = u32::from_le_bytes(prefix[44..48].try_into().unwrap()) as usize;
        validate_page_size(page_size)?;
        let mut page = vec![0; page_size];
        page[..prefix.len()].copy_from_slice(&prefix);
        file.read_exact(&mut page[prefix.len()..])?;
        MetaPageData::read_from(&page)?;
        Ok(page_size)
    };
    match read_disk_meta() {
        Ok(size) => Ok(size),
        Err(disk_error) => {
            // A checkpointed WAL carries a page-0 image that can stand in for an unreadable
            // meta page. When it cannot, report why the meta page itself was rejected: an
            // invented "no checkpoint backup" reason would hide a real diagnosis such as
            // `UnsupportedFormatVersion`.
            let Ok((frames, _)) = WalManager::inspect_file(wal) else {
                return Err(disk_error);
            };
            checkpoint_meta(&frames)?
                .map(|(_, meta)| meta.page_size as usize)
                .ok_or(disk_error)
        }
    }
}

/// Compute the sorted, deduplicated transitive base `TableId` set referenced by `view_id` in
/// `CatalogData::views`.
fn transitive_catalog_source_tables(entries: &[ViewCatalogEntry], view_id: ViewId) -> Vec<TableId> {
    let by_id: HashMap<ViewId, &ViewCatalogEntry> =
        entries.iter().map(|e| (e.view_id, e)).collect();
    let mut tables = Vec::new();
    let mut visited = HashSet::new();
    let mut stack = vec![view_id];
    while let Some(vid) = stack.pop() {
        if !visited.insert(vid) {
            continue;
        }
        if let Some(entry) = by_id.get(&vid) {
            tables.extend_from_slice(&entry.source_table_ids);
            stack.extend_from_slice(&entry.source_view_ids);
        }
    }
    tables.sort_unstable();
    tables.dedup();
    tables
}

/// Descend to the rightmost leaf of a B+ tree to recover the highest existing `RowId`.
fn find_max_row_id_in_tree(bp: &BufferPool, root: PageId) -> Result<u64> {
    let mut cur = root;
    let mut descent = Descent::default();
    loop {
        let guard = bp.fetch_read(cur)?;
        let hdr = PageHeader::read_from(&guard, Some(cur))?;
        match hdr.page_type {
            PageType::PaxLeaf => {
                let leaf = PaxLeafRef::new(&guard)?;
                let occ = leaf.occupancy_bitmap();
                let rids = leaf.row_ids();
                let cap = leaf.slot_capacity();
                // Rows of the leaves to the left are below the fence, which matters if this
                // leaf is empty.
                let mut mx = leaf.min_key().0;
                for (wi, &w) in occ.iter().enumerate() {
                    let mut word = w;
                    let base = wi * 64;
                    while word != 0 {
                        let s = base + word.trailing_zeros() as usize;
                        if s < cap && rids[s] > mx {
                            mx = rids[s];
                        }
                        word &= word - 1;
                    }
                }
                return Ok(mx);
            }
            PageType::BTreeInternal => {
                let internal = BTreeInternalRef::new(&guard)?;
                descent.enter(cur, internal.level())?;
                let next = internal.find_child(RowId(u64::MAX));
                drop(guard);
                cur = next;
            }
            _ => return Ok(0),
        }
    }
}

mod cdc;
use cdc::*;
mod catalog;
mod ordinary_views;
mod rights;
pub(crate) use catalog::DdlCaller;
pub(crate) use ordinary_views::TriggerGenerations;
mod commit;
mod view_checkpoint;
mod view_replication;
pub use view_checkpoint::ViewCheckpointStats;
use view_checkpoint::ViewCheckpointer;
pub use view_replication::CdcViewSnapshot;
mod view_recovery;
pub use view_recovery::ViewRecoveryStats;
mod event_time;
mod revocation;
mod view_drop;
mod view_ttl;
mod views;
use commit::*;
pub use event_time::ViewEventTime;
use view_drop::{CatalogChange, CatalogWriter, ViewDropper};
use view_ttl::ViewTtlSweeper;
pub use view_ttl::{ViewTtl, ViewTtlStats};
pub(crate) use views::{PrefixSnapshot, ViewRows};
mod txn;
pub(crate) use txn::TxnOps;
use txn::TxnState;
pub(crate) use txn::{IndexBatchBudget, OwnedIndexScan};
pub use txn::{OwnedTransaction, Transaction};
mod checkpoint;
mod index_build;
mod index_entries;
pub(crate) use checkpoint::VacuumPosition;
pub use checkpoint::{CheckpointOutcome, VacuumStep};
mod statistics;
pub(crate) use statistics::TableStatistics;
mod subscriptions;
use crate::sql::ir::inline::inline_single_view_scan;
#[cfg(test)]
mod tests;
