//! Top-level `Database` and `Transaction` orchestration uniting the Arrow CoW BufferPool,
//! clustered PAX B+ trees, MVCC, WAL + Checkpointing, and DBSP Materialized Views.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;

use crate::btree::{
    TableHandle, TableMorselPlan, UniqueCheckOutcome, VacuumStats, check_row_unique_conflict,
    collect_leaves_in_range, collect_table_pages, delete_row, init_empty_table_root, insert_row,
    point_get, point_get_with_sweeper, row_has_live_key, split_table_morsels, sweep_table_hints,
    undo_row, update_row, vacuum_table_with_sweeper,
};
use crate::cdc::codec::{encode_cdc_entry, pack_frame_entries};
use crate::cdc::log::CdcAppendTicket;
use crate::cdc::reader::{AdmittedCdcBatch, AdmittedReadOutcome};
use crate::cdc::{
    CdcConfig, CdcDdlEvent, CdcDegradation, CdcEntry, CdcLog, CdcReader, CdcSlot, CdcStats,
    MAX_FRAME_PAYLOAD_LEN, consolidate_pending_deltas,
};
use crate::dbsp::circuit::{
    CircuitCatalog, DbspCircuit, ViewLookupInfo, lower_plan_graph_to_circuit, validate_dbsp_plan,
};
use crate::dbsp::ops::SpineFactory;
use crate::dbsp::view::{
    MaterializedView, RetiredViewResources, ViewCdcSubscription, ViewRegistry,
    build_burst_table_deltas, cdc_burst_byte_cap, count_cdc_batch_rows,
    estimate_burst_concat_bytes, spawn_async_view_worker,
};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::ExecThreadPool;
use crate::exec::spill::{ReservationKind, RunFdPool, SpineSnapshot};
use crate::exec::{
    ArrowPaxBatch, AtomicExecutionStats, ExecutionConfig, MemoryManager, OwnedPaxCursor,
    PaxCursorTable, PaxRangeCursor, PaxScanConfig, SpillManager,
    scan_arrow_batches_streaming_with_sweeper, scan_arrow_batches_with_sweeper,
};
use crate::index::key::{
    decode_entry_row_id, encode_index_entry, encode_key_prefix, encode_row_index_entry,
    encode_row_key_prefix, row_key_has_null, strip_row_id,
};
use crate::index::{
    IndexHandle, IndexRangeCursor, begin_index_build, collect_index_leaf_pages,
    collect_index_pages, estimate_prefix_ndv, estimate_range_entries, index_delete, index_insert,
    index_lookup_prefix, index_scan_range, prune_index_entries, snapshot_index_leaf_entries,
};
use crate::mvcc::hint_sweeper::{
    HintSweepResult, HintSweeper, HintSweeperConfig, HintSweeperStats,
};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::btree_internal::BTreeInternalRef;
use crate::page::meta::{
    CatalogData, IndexCatalogEntry, MetaPageData, TableCatalogEntry, ViewCatalogEntry,
    ViewRefreshMode,
};
use crate::page::pax_leaf::{DEFAULT_AVG_VARLEN_BUDGET, PaxLeafRef};
use crate::page::{
    DEFAULT_PAGE_SIZE, PageBuf, PageHeader, PageType, stamp_page_checksum, validate_page_size,
};
use crate::sql::ir::{
    ApplyKind, ColId, IndexAccessPath, JoinEqKey, MirExpr, MirRowIdBounds, NodeId, PlanGraph,
    RelNode,
};
use crate::sql::views::BoundViewPlan;
use crate::storage::buffer_pool::{BufferPool, BufferPoolStats};
use crate::storage::disk::DiskManager;
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, Lsn, PageId, Row, RowId, TableId, TableSchema, TxnId,
    Value, ViewId, Weight,
};
use crate::wal::manager::{GroupCommitConfig, WalManager, WalStats};
use crate::wal::record::WalRecord;
use crate::wal::recovery::{RecoveredCdcFrame, RecoveryResult, checkpoint_meta, recover};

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
    /// Whether WAL flushes call `fdatasync` on commit.
    pub sync_on_commit: bool,
    /// Configuration for lazy quiet-read and background MVCC hint-bit sweeping.
    pub hint_sweeper: HintSweeperConfig,
    /// Configuration for epoch-based WAL group commit batching when `sync_on_commit` is enabled.
    pub group_commit: GroupCommitConfig,
    /// Unified execution configuration (vectorized batch sizing, scan chunking, parallel workers, memory & spill budgets).
    pub exec: ExecutionConfig,
    /// Logical Z-set CDC log configuration (`<db_dir>/cdc/`). Disabled by default.
    pub cdc: CdcConfig,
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
            cdc: CdcConfig::default(),
        }
    }
}

/// Cumulative view creation work on this database handle. Times are summed
/// across attempts, so concurrent scans may overlap. Replay bytes count the
/// admitted frames and metadata consumed, including work on discarded seeds.
#[derive(Debug, Default, Clone, Copy)]
pub struct ViewSeedStats {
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
}

struct CommitPublishState {
    next_publish_ts: u64,
}

struct CatalogState {
    next_table_id: u32,
    next_index_id: u32,
    next_view_id: u32,
    incomplete_drop: Option<TableId>,
    tables_by_id: HashMap<TableId, Arc<TableHandle>>,
    table_ids_by_name: HashMap<String, TableId>,
    indexes_by_id: HashMap<IndexId, Arc<IndexHandle>>,
    index_ids_by_name: HashMap<String, IndexId>,
    table_indexes: HashMap<TableId, Vec<IndexId>>,
    views_catalog: Vec<ViewCatalogEntry>,
}

pub struct Database {
    // Dropped first so the background sweeper thread exits before storage handles close.
    hint_sweeper: HintSweeper,
    dir: PathBuf,
    config: DbConfig,
    disk: Arc<DiskManager>,
    wal: Arc<WalManager>,
    cdc: Arc<CdcLog>,
    bp: Arc<BufferPool>,
    memory_mgr: Arc<MemoryManager>,
    spill_mgr: Arc<SpillManager>,
    /// Helper threads shared by every query's parallel stages. Joined by `Drop`.
    exec_pool: Arc<ExecThreadPool>,
    txn_mgr: Arc<TxnManager>,
    catalog: RwLock<CatalogState>,
    catalog_persist_lock: Mutex<()>,
    checkpoint_gate: Arc<RwLock<()>>,
    /// Shared read lock held by concurrent commits; exclusive write lock held by DDL and view
    /// registration/drop to drain in-flight commits cleanly.
    commit_ddl_gate: RwLock<()>,
    seed_admission: Mutex<SeedAdmission>,
    seed_changed: Condvar,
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
    published_frontier: Mutex<u64>,
    published_frontier_cv: Condvar,
    views: ViewRegistry,
    spine_compactions: Arc<AtomicU64>,
    /// Monotonic latch: `true` once anything in this process could ever consume logical Z-set
    /// deltas (`cdc.enabled`, a durable slot, a CDC view watermark or a registered materialized
    /// view). Transactions that begin while it is `false` skip buffering `pending_deltas`
    /// entirely, which is what keeps a bulk load from holding a second copy of every mutated
    /// row for a consumer that does not exist.
    ///
    /// **Never cleared.** Dropping the last slot or view only reverts to the unconditional
    /// always-record behaviour, which is always safe; clearing it would reintroduce the skip for
    /// transactions that may still race a *new* consumer.
    ///
    /// Armed strictly *before* the new consumer becomes visible, and read once per transaction
    /// at `begin`. `SeqCst` on both sides: the orderings that matter here are against the
    /// mutex-protected consumer registries (`CdcLog::inner`, `ViewRegistry::inner`), not against
    /// this flag alone, and a commit-path flag whose cost is one uncontended atomic load per
    /// transaction has no reason to trade reasoning clarity for a weaker ordering.
    ///
    /// Arming before publishing the consumer is necessary but not sufficient: a transaction that
    /// began earlier has already latched `false`. `TxnState::commit` closes that window by
    /// failing such a transaction closed with [`Error::CdcConsumerRaced`] -- see
    /// [`Database::create_cdc_slot_with_snapshot`].
    delta_recording_armed: AtomicBool,
    last_recovery: Option<RecoveryResult>,
    /// One-shot test hook fired inside `vacuum`'s index maintenance exclusion, between the
    /// liveness decision for an index and the prune that acts on it. Mirrors
    /// `WalManager::test_write_hook`: private, so the deterministic regression test for that
    /// window lives in this module's `tests` submodule, and compiled out of release builds.
    #[cfg(test)]
    test_vacuum_prune_hook: Mutex<Option<VacuumPruneHook>>,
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
    /// Cancellation flag of the last circuit lowered for a view.
    #[cfg(test)]
    test_seed_cancel: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
    /// Runs once before the next DDL CDC append with `(published_frontier, ddl_ts)`.
    #[cfg(test)]
    test_before_ddl_cdc_append_hook: Mutex<Option<BeforeDdlCdcAppendHook>>,
    /// Operator step hooks attached to every view circuit lowered from now on.
    #[cfg(test)]
    test_op_hooks: Mutex<Option<Arc<crate::dbsp::ops::TestOpHooks>>>,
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
    _directory_lock: File,
}

impl Drop for Database {
    fn drop(&mut self) {
        self.cdc.close();
        self.views.stop_all_async_workers(&self.cdc);
        self.wake_view_barriers();
        self.exec_pool.shutdown();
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
/// Frames coalesced into one seeding replay step.
const VIEW_SEED_STEP_FRAMES: usize = 256;

#[derive(Default)]
struct SeedAdmission {
    pins: HashSet<TxnId>,
    waiting_ddl: usize,
}

/// History a view under construction pins while it seeds without `commit_ddl_gate`: the
/// read-only MVCC transaction its snapshot belongs to, and the CDC view watermark that keeps
/// the tail after `seed_ts` recorded and readable. Releases whatever is still held on drop, so
/// every failure path unpins.
struct ViewSeedPin<'a> {
    db: &'a Database,
    txn: Option<TxnId>,
    watermark: Option<ViewId>,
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
        if let Some(view_id) = self.watermark.take() {
            self.db.cdc.remove_view_watermark(view_id);
        }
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
        config.cdc.validate()?;
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let directory_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("fdb.lock"))?;
        acquire_directory_lock(&directory_lock)?;

        let memory_mgr = Arc::new(MemoryManager::from_config(&config.exec));
        let spill_mgr = Arc::new(SpillManager::open_for_database(
            &dir,
            config.exec.spill_dir.as_deref(),
        )?);

        let data_path = dir.join("data.pax");
        let wal_path = dir.join("wal.log");

        if data_path.exists() && std::fs::metadata(&data_path)?.len() > 0 {
            config.page_size = stored_page_size(&data_path, &wal_path)?;
        }

        // Open and sanitize `<db_dir>/cdc/` before WAL recovery so any torn `.clog` tail
        // is truncated cleanly prior to projecting the WAL logical tail.
        let cdc = Arc::new(CdcLog::open(dir.join("cdc"), config.cdc.clone())?);
        let cdc_last_ts = cdc.last_commit_ts();

        let (disk_raw, created) = DiskManager::open_or_create(&data_path, config.page_size)?;
        let disk = Arc::new(disk_raw);
        let wal = Arc::new(WalManager::open_or_create_with_config(
            &wal_path,
            config.sync_on_commit,
            config.group_commit,
        )?);

        let (recovery_opt, meta, catalog_data) = if created {
            let meta = MetaPageData::new(config.page_size);
            let mut meta_buf = PageBuf::new(config.page_size);
            meta_buf.with_mut(|b| meta.write_to(b));
            disk.write_page_prechecksummed(PageId::META, &meta_buf)?;

            let cat = CatalogData::default();
            let mut cat_buf = PageBuf::new(config.page_size);
            cat_buf.with_mut(|b| cat.write_to(b))?;
            disk.write_page_prechecksummed(PageId::CATALOG, &cat_buf)?;
            disk.sync()?;
            File::open(&dir)?.sync_all()?;
            (None, meta, cat)
        } else {
            let rec = recover(&disk, &wal, cdc_last_ts)?;
            let meta = MetaPageData::read_from(&disk.read_page(PageId::META)?)?;
            let cat = CatalogData::read_from(&disk.read_page(PageId::CATALOG)?)?;
            for entry in &cat.tables {
                cdc.register_table_schema(&entry.schema);
            }
            // Project the WAL logical tail `(cdc_last_ts, wal_latest_ts]` into `CdcLog`.
            //
            // A projection failure must never escape `open()`: the transactions involved are
            // already durably committed, so propagating the error would make the database
            // permanently unopenable (no checkpoint can run to truncate the offending WAL
            // records, and disabling CDC would not help). Instead the CDC log is marked
            // degraded and the failure is classified:
            //   * `Error::Io` is retryable (e.g. ENOSPC): stop projecting so the remaining
            //     frames stay in `wal.log` for a later reopen to pick up.
            //   * anything else is a permanent per-frame defect: skip that one frame and keep
            //     projecting the later ones (their `commit_ts` are strictly larger, so
            //     `append_recovered`'s monotonicity requirement still holds). The loop therefore
            //     uses `append_recovered`, which -- unlike the live commit path's
            //     `append_committed` -- does not refuse once the log is degraded.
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
                            check_cdc_frame_fits(&config.cdc, payload.len())?;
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
                                check_cdc_frame_fits(&config.cdc, frame_payload.len())?;
                                cdc.append_recovered(*commit_ts, TxnId::NONE, &frame_payload)
                            },
                        );
                        (*commit_ts, outcome)
                    }
                };
                match outcome {
                    Ok(()) => projected = true,
                    Err(err) => {
                        let retryable = matches!(err, Error::Io(_));
                        // Block later live appends only while frames are still waiting in
                        // `wal.log` for a reopen to re-project -- i.e. for the retryable case
                        // that stops the loop below. A permanently skipped frame is an
                        // acknowledged gap that later frames have already been appended past,
                        // so refusing every subsequent commit would wedge writes for the rest
                        // of the session without protecting anything.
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
                rec.next_txn_id,
                rec.next_commit_ts,
                rec.txn_statuses.clone(),
            )),
            None => Arc::new(TxnManager::new_for_database(
                meta.next_txn_id,
                meta.next_commit_ts,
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
        let mut max_vid = recovery_opt
            .as_ref()
            .map_or(meta.next_view_id, |recovery| recovery.next_view_id);
        for v in &catalog_data.views {
            max_vid = max_vid.max(v.view_id.0 + 1);
        }

        for entry in catalog_data.tables {
            let tid = entry.schema.table_id;
            max_tid = max_tid.max(tid.0 + 1);
            // Recover exact max RowId from the rightmost leaf so RowIds never collide after crash.
            let max_existing = find_max_row_id_in_tree(&bp, entry.root_page_id).unwrap_or(0);
            let next_row_id = RowId(entry.next_row_id.0.max(max_existing + 1).max(1));
            let name = entry.schema.name.clone();
            let handle = Arc::new(TableHandle::new(
                entry.schema,
                entry.root_page_id,
                next_row_id,
                entry.avg_varlen_budget,
            ));
            tables_by_id.insert(tid, handle);
            table_ids_by_name.insert(name, tid);
        }

        for entry in catalog_data.indexes {
            let iid = entry.def.index_id;
            let tid = entry.def.table_id;
            max_iid = max_iid.max(iid.0 + 1);
            let name = entry.def.name.clone();
            let handle = Arc::new(IndexHandle::new(entry.def, entry.root_page_id));
            indexes_by_id.insert(iid, handle);
            index_ids_by_name.insert(name, iid);
            table_indexes.entry(tid).or_default().push(iid);
        }
        for ids in table_indexes.values_mut() {
            ids.sort_unstable();
        }

        let checkpoint_gate = Arc::new(RwLock::new(()));
        let hint_sweeper = HintSweeper::start(
            config.hint_sweeper,
            Arc::clone(&bp),
            Arc::clone(&txn_mgr),
            Arc::clone(&checkpoint_gate),
        )?;

        let next_publish_ts = txn_mgr.watermarks().1;

        // Every commit of this session records a frame when recording is on at open (the
        // configuration or a durable slot). If the log has never recorded one, history is
        // therefore complete from the next commit, which a slot created later relies on (F-003).
        if cdc.should_record() {
            cdc.note_recording_armed_at(txn_mgr.latest_commit_ts())?;
        }

        // `CdcLog::should_record()` already covers `cdc.enabled`, the persisted manifest slots
        // and the in-memory view watermarks; the registry is freshly built here, but check it
        // anyway so the initialisation stays correct if views are ever re-registered during
        // `open`.
        let views = ViewRegistry::new();
        let delta_recording_armed = AtomicBool::new(cdc.should_record() || views.has_any_views());
        let exec_pool = Arc::new(ExecThreadPool::new(config.exec.worker_threads));

        Ok(Self {
            hint_sweeper,
            dir,
            config,
            disk,
            wal,
            cdc,
            bp,
            memory_mgr,
            spill_mgr,
            exec_pool,
            txn_mgr,
            catalog: RwLock::new(CatalogState {
                next_table_id: max_tid.max(1),
                next_index_id: max_iid.max(1),
                next_view_id: max_vid.max(1),
                incomplete_drop: None,
                tables_by_id,
                table_ids_by_name,
                indexes_by_id,
                index_ids_by_name,
                table_indexes,
                views_catalog: catalog_data.views,
            }),
            catalog_persist_lock: Mutex::new(()),
            checkpoint_gate,
            commit_ddl_gate: RwLock::new(()),
            seed_admission: Mutex::new(SeedAdmission::default()),
            seed_changed: Condvar::new(),
            view_seeds: Mutex::default(),
            commit_assign_lock: Mutex::new(()),
            commit_publish_state: Mutex::new(CommitPublishState { next_publish_ts }),
            commit_publish_cv: Condvar::new(),
            published_frontier: Mutex::new(next_publish_ts.saturating_sub(1)),
            published_frontier_cv: Condvar::new(),
            views,
            spine_compactions: Arc::new(AtomicU64::new(0)),
            delta_recording_armed,
            last_recovery: recovery_opt,
            #[cfg(test)]
            test_vacuum_prune_hook: Mutex::new(None),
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
            test_seed_cancel: Mutex::new(None),
            #[cfg(test)]
            test_before_ddl_cdc_append_hook: Mutex::new(None),
            #[cfg(test)]
            test_op_hooks: Mutex::new(None),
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
            _directory_lock: directory_lock,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn config(&self) -> &DbConfig {
        &self.config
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

    pub fn run_fd_pool(&self) -> &Arc<RunFdPool> {
        self.spill_mgr.fd_pool()
    }

    pub fn last_recovery(&self) -> Option<&RecoveryResult> {
        self.last_recovery.as_ref()
    }

    pub fn latest_commit_ts(&self) -> u64 {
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
        }
    }

    /// Wake synchronous view barriers so they observe a dropped view.
    fn wake_view_barriers(&self) {
        let _frontier = self
            .published_frontier
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.published_frontier_cv.notify_all();
    }

    pub fn hint_sweeper_stats(&self) -> HintSweeperStats {
        self.hint_sweeper.stats()
    }

    pub fn wal_stats(&self) -> WalStats {
        self.wal.stats()
    }

    pub fn cdc_stats(&self) -> CdcStats {
        self.cdc.stats()
    }

    /// Why the logical CDC stream is no longer known to be complete, if it is degraded.
    ///
    /// Degradation is recorded (first cause wins) when `Database::open` cannot project part of
    /// the WAL logical tail into `<db_dir>/cdc/`. A retryable degradation may heal on the next
    /// reopen; a permanent one is an acknowledged gap in the stream.
    pub fn cdc_degradation(&self) -> Option<CdcDegradation> {
        self.cdc.degradation()
    }

    /// Arm the monotonic logical-delta recording latch (see `Database::delta_recording_armed`).
    ///
    /// Every caller must arm **before** the consumer it is creating becomes visible, so that no
    /// transaction can begin between "consumer exists" and "latch set" and then skip the deltas
    /// that consumer needs. Arming speculatively (e.g. before a slot creation that then fails)
    /// is harmless: the latch only ever turns recording *on*.
    fn arm_delta_recording(&self) {
        self.delta_recording_armed
            .store(true, AtomicOrdering::SeqCst);
    }

    /// Whether a transaction beginning now must buffer its logical Z-set deltas.
    fn records_deltas(&self) -> bool {
        self.delta_recording_armed.load(AtomicOrdering::SeqCst)
    }

    /// Create a durable CDC consumer slot starting at `from_commit_ts` (inclusive).
    ///
    /// Takes `commit_ddl_gate.write()` for the same reason as
    /// [`Database::create_cdc_slot_with_snapshot`]: a commit decides whether to record a CDC
    /// frame *before* Stage 1 and publishes in Stage 3, so without draining the in-flight
    /// commits a transaction that decided "no CDC" while `cdc.enabled = false` could publish a
    /// `commit_ts` after the slot exists and emit no frame — an undetectable hole in the middle
    /// of the new slot's stream. After this returns, every commit that has not yet decided sees
    /// the slot and records.
    pub fn create_cdc_slot(
        &self,
        name: &str,
        from_commit_ts: u64,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<CdcSlot> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        // Requested history must be in the log. Without a recorded frame or an arming floor,
        // commits up to `latest` may have carried deltas that nothing recorded, so a slot
        // starting there would silently miss them.
        let latest = self.latest_commit_ts();
        let available_from = self.cdc.history_available_from(latest);
        if from_commit_ts.max(1) <= latest && from_commit_ts.max(1) < available_from {
            return Err(Error::CdcSlotExpired {
                slot: name.to_string(),
                requested_ts: from_commit_ts.max(1),
                min_available_ts: available_from,
            });
        }
        self.arm_delta_recording();
        // No commit is in flight under the exclusive gate, so every commit after the latest
        // published one now records its deltas (F-003).
        self.cdc.create_slot_acked(
            name,
            from_commit_ts.saturating_sub(1),
            table_filter,
            Some(latest),
        )
    }

    /// Atomically create a durable CDC slot aligned with a consistent MVCC snapshot transaction.
    ///
    /// Guarantees `snap.read_ts() == slot.acked_commit_ts` with zero gaps and zero duplicates
    /// between scanning `snap` and tailing `open_cdc_slot(name)`.
    ///
    /// The `commit_ddl_gate` is taken for **write** (not read) so that in-flight commits drain
    /// first — the same reason DDL and view registration take it exclusively. `record_cdc` is
    /// decided in `TxnState::commit` before Stage 1 and acted on in Stage 3, both under
    /// `commit_ddl_gate.read()`. A shared lock here excludes nothing, so with
    /// `cdc.enabled = false` a transaction that had already reserved `commit_ts` and decided
    /// "no CDC frame" could publish *after* the slot was pinned at the lower
    /// `published_commit_ts`: absent from the snapshot and absent from the tail, i.e. lost
    /// (F-004). Holding it exclusively makes the two cases exhaustive — a commit either
    /// publishes before the snapshot is taken (so the snapshot contains it) or decides after the
    /// slot exists (so `should_record()` is true and it emits a frame).
    ///
    /// The second case relies on the committing transaction still *having* its logical deltas to
    /// emit. Because a transaction that begins while nothing can consume deltas skips buffering
    /// them (`Database::delta_recording_armed`), there is a second window the exclusive gate
    /// does not cover: a transaction may have begun before this slot existed, dropped its
    /// deltas, and only then reach `commit` and observe `should_record() == true`. It would
    /// decide "record a frame" with nothing to put in it — absent from the snapshot (it
    /// publishes later) and absent from the tail (it has no deltas), i.e. the same lost commit.
    /// `TxnState::commit` therefore fails those transactions closed with
    /// [`Error::CdcConsumerRaced`] instead of committing a hole: the latch is armed here before
    /// the slot is published, so the caller's retry records its deltas and lands in the tail.
    pub fn create_cdc_slot_with_snapshot(
        self: &Arc<Self>,
        name: &str,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<(CdcSlot, OwnedTransaction)> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _ddl_gate = self.commit_ddl_gate.write().unwrap();
        // The commit sequencer is taken only long enough to read a snapshot that coincides with
        // a quiescent publish cursor, then released *before* `create_slot_acked` -- which calls
        // `write_manifest_atomic` and therefore fsyncs twice. Holding `commit_publish_state`
        // across that I/O stalled the publish step of every concurrent commit for the whole
        // duration (F-017).
        //
        // Releasing it early does not widen the F-004 window: `commit_ddl_gate.write()` is still
        // held exclusively for this entire function, and both the point where a commit decides
        // `record_cdc` (Stage 1) and the point where it publishes (Stage 3) run under
        // `commit_ddl_gate.read()`. So no commit can publish, or decide, between taking the
        // snapshot below and the slot becoming durable: the two cases stay exhaustive -- a
        // commit either published before the gate was acquired (and is in the snapshot) or
        // decides after this returns (and sees the slot, so it records a frame).
        let snapshot = {
            let _pub_st = self.lock_commit_publish_state();
            self.arm_delta_recording();
            self.txn_mgr.begin()
        };
        match self.cdc.create_slot_acked(
            name,
            snapshot.read_ts,
            table_filter,
            Some(snapshot.read_ts),
        ) {
            Ok(slot) => Ok((
                slot,
                OwnedTransaction {
                    db: Arc::clone(self),
                    inner: TxnState::new(snapshot, self.records_deltas()),
                },
            )),
            Err(err) => {
                self.txn_mgr.finish_readonly(snapshot.own_txn_id);
                Err(err)
            }
        }
    }

    /// Open an ad-hoc logical Z-set CDC reader starting at `from_commit_ts` (inclusive).
    pub fn open_cdc_reader(
        &self,
        from_commit_ts: u64,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<CdcReader> {
        CdcReader::new(Arc::clone(&self.cdc), from_commit_ts, None, table_filter)
    }

    /// Open a logical Z-set CDC reader resuming from a durable slot's `acked_commit_ts + 1`.
    pub fn open_cdc_slot(&self, name: &str) -> Result<CdcReader> {
        let slot = self.cdc.get_slot(name)?;
        CdcReader::new(
            Arc::clone(&self.cdc),
            slot.acked_commit_ts.saturating_add(1),
            Some(slot.name),
            slot.table_filter,
        )
    }

    /// Advance a durable CDC slot's acknowledged `commit_ts` watermark and trigger segment GC.
    pub fn ack_cdc_slot(&self, name: &str, commit_ts: u64) -> Result<()> {
        self.cdc.ack_slot(name, commit_ts)
    }

    /// Drop a durable CDC slot and trigger segment GC.
    pub fn drop_cdc_slot(&self, name: &str) -> Result<()> {
        self.cdc.drop_slot(name)
    }

    /// List all durable CDC slots.
    pub fn list_cdc_slots(&self) -> Vec<CdcSlot> {
        self.cdc.list_slots()
    }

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

    pub fn stats(&self) -> DatabaseStats {
        let (next_page_id, _) = self.disk.alloc_state();
        let table_count = self.catalog.read().unwrap().tables_by_id.len();
        let (visibility_fast_path_hits, visibility_slow_path_scans) =
            self.txn_mgr.visibility_stats();
        DatabaseStats {
            page_size: self.config.page_size,
            total_pages_allocated: next_page_id,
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
        }
    }

    /// Create a new table.
    pub fn create_table(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
    ) -> Result<TableId> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let name = name.into();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
        }

        let table_id = {
            let mut cat = self.catalog.write().unwrap();
            let tid = TableId(cat.next_table_id);
            cat.next_table_id = cat
                .next_table_id
                .checked_add(1)
                .ok_or_else(|| Error::InvalidSchema("table IDs have been exhausted".into()))?;
            tid
        };

        let schema = TableSchema {
            table_id,
            name: name.clone(),
            version: 1,
            columns,
        };
        schema.validate()?;

        // Reject a catalog that cannot hold the new entry before allocating anything. An
        // entry's encoded size does not depend on its root page, so a provisional handle
        // validates exactly the image the successful publication will write.
        self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                schema.clone(),
                PageId::NONE,
                RowId(1),
                self.config.avg_varlen_budget,
            ))],
            &[],
        )?;

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        // Determinate stage: log the prospective catalog before any live map can observe the
        // table. Serialization failures reclaim the staged root before anything is queued.
        let staged = [root_page_id];
        let image = self.staged_catalog_image(&[Arc::clone(&handle)], &[], &staged)?;
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(
            &image,
            Some(CdcDdlEvent::CreateTable {
                table_id,
                schema: schema.clone(),
            }),
        )?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
        }
        self.cdc.register_table_schema(&schema);

        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(table_id)
    }

    /// Create a new table along with initial secondary / primary-key / unique indexes atomically.
    /// Each index spec is `(name, column_indices, unique, is_primary)`.
    pub fn create_table_with_indexes(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
        index_specs: Vec<(String, Vec<usize>, bool, bool)>,
    ) -> Result<(TableId, Vec<IndexId>)> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let name = name.into();
        let _persist = self.catalog_persist_lock.lock().unwrap();

        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
            let mut seen_names = HashSet::new();
            for (idx_name, _, _, _) in &index_specs {
                if cat.index_ids_by_name.contains_key(idx_name) || !seen_names.insert(idx_name) {
                    return Err(Error::IndexAlreadyExists(idx_name.clone()));
                }
            }
        }

        // Reserve the table and index identities before any page of the build is allocated or
        // logged, and keep the reservations even if creation fails (see `create_index_with_kind`).
        let (table_id, index_ids) = {
            let mut cat = self.catalog.write().unwrap();
            let tid = TableId(cat.next_table_id);
            let mut next_iid = cat.next_index_id;
            let mut iids = Vec::with_capacity(index_specs.len());
            for _ in &index_specs {
                iids.push(IndexId(next_iid));
                next_iid = next_iid
                    .checked_add(1)
                    .ok_or_else(|| Error::InvalidSchema("index IDs have been exhausted".into()))?;
            }
            cat.next_table_id = cat
                .next_table_id
                .checked_add(1)
                .ok_or_else(|| Error::InvalidSchema("table IDs have been exhausted".into()))?;
            cat.next_index_id = next_iid;
            (tid, iids)
        };

        let schema = TableSchema {
            table_id,
            name: name.clone(),
            version: 1,
            columns,
        };
        schema.validate()?;

        let mut index_defs = Vec::with_capacity(index_specs.len());
        let mut saw_primary = false;
        for ((idx_name, col_indices, unique, is_primary), &index_id) in
            index_specs.into_iter().zip(&index_ids)
        {
            if is_primary {
                if saw_primary {
                    return Err(Error::InvalidSchema(format!(
                        "table '{name}' cannot have multiple primary keys"
                    )));
                }
                saw_primary = true;
            }
            let def = IndexDef {
                index_id,
                table_id,
                name: idx_name,
                column_indices: col_indices,
                unique: unique || is_primary,
                is_primary,
            };
            def.validate(&schema)?;
            index_defs.push(def);
        }

        // Reject a catalog that cannot hold the table and all of its indexes before allocating
        // anything, so a failed atomic creation stages no pages at all.
        self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                schema.clone(),
                PageId::NONE,
                RowId(1),
                self.config.avg_varlen_budget,
            ))],
            &index_defs
                .iter()
                .map(|def| Arc::new(IndexHandle::new(def.clone(), PageId::NONE)))
                .collect::<Vec<_>>(),
        )?;

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        let mut staged = vec![root_page_id];
        let mut index_handles = Vec::with_capacity(index_defs.len());
        for def in index_defs {
            match begin_index_build(&self.bp, table_id, def.index_id) {
                Ok(idx_root) => {
                    staged.push(idx_root);
                    index_handles.push(Arc::new(IndexHandle::new(def, idx_root)));
                }
                Err(err) => return Err(self.abandon_staged_pages(&staged, err)),
            }
        }

        // Determinate stage: validate and log the prospective catalog before the table or any
        // of its indexes becomes visible, so a failed creation publishes nothing at all.
        let image =
            self.staged_catalog_image(std::slice::from_ref(&handle), &index_handles, &staged)?;
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(
            &image,
            Some(CdcDdlEvent::CreateTable {
                table_id,
                schema: schema.clone(),
            }),
        )?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
            for ih in index_handles {
                let iid = ih.index_id();
                cat.index_ids_by_name.insert(ih.def.name.clone(), iid);
                cat.indexes_by_id.insert(iid, ih);
                cat.table_indexes.entry(table_id).or_default().push(iid);
            }
            if let Some(list) = cat.table_indexes.get_mut(&table_id) {
                list.sort_unstable();
            }
        }
        self.cdc.register_table_schema(&schema);

        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok((table_id, index_ids))
    }

    /// Create a secondary B+ tree index on an existing table and backfill all visible rows.
    /// Rejects while any transaction is active.
    pub fn create_index(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
    ) -> Result<IndexId> {
        self.create_index_with_kind(name, table_id, column_indices, unique, false)
    }

    pub(crate) fn create_index_with_kind(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
        is_primary: bool,
    ) -> Result<IndexId> {
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let name = name.into();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot create index '{name}' while transactions are active"
            )));
        }
        if let Some(tid) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(tid));
        }

        let table_handle = self.get_table_handle(table_id)?;
        let schema = table_handle.schema_snapshot();
        {
            let cat = self.catalog.read().unwrap();
            if cat.index_ids_by_name.contains_key(&name) {
                return Err(Error::IndexAlreadyExists(name));
            }
            if is_primary
                && cat.table_indexes.get(&table_id).is_some_and(|ids| {
                    ids.iter()
                        .filter_map(|id| cat.indexes_by_id.get(id))
                        .any(|ih| ih.def.is_primary)
                })
            {
                return Err(Error::InvalidSchema(format!(
                    "table '{}' already has a primary key",
                    schema.name
                )));
            }
        }

        // Reserve the identity before any page of the build is allocated or logged, and keep
        // the reservation even if this build fails: a later index must never inherit this
        // incarnation's `IndexTreeSplit` records. `begin_index_build` makes the same
        // reservation durable so recovery raises its watermark identically.
        let index_id = {
            let mut cat = self.catalog.write().unwrap();
            let iid = IndexId(cat.next_index_id);
            cat.next_index_id = cat
                .next_index_id
                .checked_add(1)
                .ok_or_else(|| Error::InvalidSchema("index IDs have been exhausted".into()))?;
            iid
        };

        let def = IndexDef {
            index_id,
            table_id,
            name: name.clone(),
            column_indices: column_indices.clone(),
            unique: unique || is_primary,
            is_primary,
        };
        def.validate(&schema)?;

        // Reject a catalog that cannot hold the new entry before allocating or backfilling
        // anything. An entry's encoded size does not depend on its root page, so a provisional
        // handle validates exactly the image the successful publication will write.
        let provisional = Arc::new(IndexHandle::new(def.clone(), PageId::NONE));
        self.prospective_catalog_page(&[], std::slice::from_ref(&provisional))?;
        drop(provisional);

        let root_page_id = begin_index_build(&self.bp, table_id, index_id)?;
        let index_handle = Arc::new(IndexHandle::new(def, root_page_id));

        // Backfill all visible rows at latest committed timestamp.
        let backfill_res: Result<()> = (|| {
            let snap = self.txn_mgr.snapshot_at(self.txn_mgr.latest_commit_ts());
            let leaves =
                collect_leaves_in_range(&self.bp, &table_handle, RowId(0)..RowId(u64::MAX))?;
            let ovf_reader = self.bp.overflow_store();
            let page_size = self.config.page_size;

            for leaf_pid in leaves {
                let guard = self.bp.fetch_read(leaf_pid)?;
                let leaf = PaxLeafRef::new(&guard)?;
                let vis = self.txn_mgr.build_visibility(&leaf, &snap);
                let rids = leaf.row_ids();
                let mut batch_entries = Vec::with_capacity(vis.selection.len());
                for &slot in &vis.selection {
                    let s = slot as usize;
                    let rid = RowId(rids[s]);
                    let vals = leaf.read_row(&schema, s, Some(&column_indices), &ovf_reader)?;
                    let has_null = vals.iter().any(|v| matches!(v, Value::Null));
                    let entry = encode_index_entry(&vals, rid, page_size)?;
                    batch_entries.push((entry, has_null));
                }
                drop(guard);

                for (entry, has_null) in batch_entries {
                    if index_handle.def.unique && !has_null {
                        let prefix = strip_row_id(&entry);
                        let existing = index_lookup_prefix(&self.bp, &index_handle, prefix)?;
                        if !existing.is_empty() {
                            return Err(Error::UniqueViolation {
                                index: name.clone(),
                                table: schema.name.clone(),
                            });
                        }
                    }
                    index_insert(&self.bp, &index_handle, &entry)?;
                }
            }
            Ok(())
        })();

        if let Err(err) = backfill_res {
            // Reclaim any pages allocated during the failed index build so nothing leaks.
            self.abandon_index_build(&index_handle);
            return Err(err);
        }

        // Determinate stage: validate and log the prospective catalog before the index becomes
        // visible to planning or constraint enforcement. A catalog that cannot hold the new
        // entry leaves the index published nowhere and
        // returns its whole backfilled tree to the free list.
        let logged = self
            .prospective_catalog_page(&[], std::slice::from_ref(&index_handle))
            .and_then(|image| {
                let lsn = self.log_catalog_image(&image)?;
                Ok((image, lsn))
            });
        let (image, lsn) = match logged {
            Ok(pair) => pair,
            Err(err) => {
                self.abandon_index_build(&index_handle);
                return Err(err);
            }
        };

        {
            let mut cat = self.catalog.write().unwrap();
            cat.index_ids_by_name.insert(name, index_id);
            cat.indexes_by_id.insert(index_id, index_handle);
            let list = cat.table_indexes.entry(table_id).or_default();
            list.push(index_id);
            list.sort_unstable();
        }

        self.install_logged_catalog_image(image, lsn)?;
        Ok(index_id)
    }

    /// Drop a secondary index, persist the updated catalog, and reclaim all its B+ tree pages.
    /// Rejects dropping while any transaction is active or if the index backs a PRIMARY KEY.
    pub fn drop_index(&self, name: &str) -> Result<()> {
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot drop index '{name}' while transactions are active"
            )));
        }
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(table_id));
        }

        let (index_id, handle) = {
            let cat = self.catalog.read().unwrap();
            let iid = *cat
                .index_ids_by_name
                .get(name)
                .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;
            let h = Arc::clone(cat.indexes_by_id.get(&iid).unwrap());
            (iid, h)
        };
        if handle.def.is_primary {
            return Err(Error::SqlExec(format!(
                "cannot drop index '{name}' because primary key constraint requires it"
            )));
        }

        let table_id = handle.table_id();
        let pages = collect_index_pages(&self.bp, &handle)?;
        let catalog_page = self.catalog_page(None, Some(index_id))?;
        let lsn = self.bp.free_pages_with_wal(&pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                cat.incomplete_drop = Some(table_id);
                cat.index_ids_by_name.remove(name);
                cat.indexes_by_id.remove(&index_id);
                if let Some(list) = cat.table_indexes.get_mut(&table_id) {
                    list.retain(|&id| id != index_id);
                }
            }
            self.wal.append(
                TxnId::NONE,
                WalRecord::DropIndex {
                    table_id,
                    index_id,
                    pages: pages.clone(),
                    catalog_image: catalog_page.to_vec(),
                },
            )
        })?;
        self.install_catalog_page(catalog_page, lsn)?;
        self.catalog.write().unwrap().incomplete_drop = None;
        Ok(())
    }

    pub fn index_exists(&self, name: &str) -> bool {
        self.catalog
            .read()
            .unwrap()
            .index_ids_by_name
            .contains_key(name)
    }

    pub fn index_by_name(&self, name: &str) -> Result<IndexDef> {
        let cat = self.catalog.read().unwrap();
        let iid = *cat
            .index_ids_by_name
            .get(name)
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;
        Ok(cat.indexes_by_id.get(&iid).unwrap().def.clone())
    }

    pub fn index_def(&self, index_id: IndexId) -> Result<IndexDef> {
        Ok(self.get_index_handle(index_id)?.def.clone())
    }

    pub fn list_indexes(&self, table_id: TableId) -> Result<Vec<IndexDef>> {
        let cat = self.catalog.read().unwrap();
        if !cat.tables_by_id.contains_key(&table_id) {
            return Err(Error::TableIdNotFound(table_id));
        }
        let mut out = Vec::new();
        if let Some(ids) = cat.table_indexes.get(&table_id) {
            for id in ids {
                if let Some(h) = cat.indexes_by_id.get(id) {
                    out.push(h.def.clone());
                }
            }
        }
        Ok(out)
    }

    pub fn all_indexes(&self) -> Vec<IndexDef> {
        let cat = self.catalog.read().unwrap();
        let mut out: Vec<IndexDef> = cat.indexes_by_id.values().map(|h| h.def.clone()).collect();
        out.sort_by_key(|d| d.index_id.0);
        out
    }

    /// Schema evolution: append a new column (with optional default value) and increment `schema_version`.
    /// Existing PAX leaf pages remain readable without eager rewrite and upgrade lazily on write/vacuum.
    pub fn alter_table_add_column(&self, table_id: TableId, col: ColumnDef) -> Result<u32> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        // `log_catalog_image_with_ddl` below reserves the DDL `commit_ts` only *after* the live
        // in-memory schema has been replaced with `candidate`, so its drained-slot precondition
        // (F-021) is verified here, while an early return still leaves the catalog untouched.
        // `commit_ddl_gate.write()` is held for the whole function, so no commit slot can
        // appear in between.
        self.txn_mgr.ensure_commit_slots_drained()?;
        let handle = self.get_table_handle(table_id)?;
        let (new_version, updated_schema, added_col) = {
            let mut schema = handle.schema.write().unwrap();
            if !col.nullable && col.default.is_none() {
                return Err(Error::InvalidSchema(format!(
                    "added NOT NULL column '{}' must specify a default value",
                    col.name
                )));
            }
            let added_col = col.clone();
            let mut candidate = schema.clone();
            candidate.columns.push(col);
            candidate.version += 1;
            candidate.validate()?;
            // Reject a catalog that cannot hold the longer schema *before* the live handle
            // adopts it. An undurable schema version fails every later checkpoint, and once a
            // write has lazily upgraded a PAX leaf to it, recovery rejects that leaf for having
            // more columns than the recovered catalog knows about -- the database stops opening.
            // The candidate replaces this table's live entry, so the prospective image is built
            // without reading the schema lock held here.
            self.prospective_catalog_page(
                &[Arc::new(TableHandle::new(
                    candidate.clone(),
                    handle.root_page(),
                    RowId(
                        handle
                            .next_row_id
                            .load(std::sync::atomic::Ordering::Acquire),
                    ),
                    handle.avg_varlen_budget,
                ))],
                &[],
            )?;
            *schema = candidate;
            (schema.version, schema.clone(), added_col)
        };
        self.cdc.register_table_schema(&updated_schema);
        let image = self.catalog_page(None, None)?;
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(
            &image,
            Some(CdcDdlEvent::AddColumn {
                table_id,
                schema_version: new_version,
                column: added_col,
            }),
        )?;
        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(new_version)
    }

    pub fn table_id(&self, name: &str) -> Result<TableId> {
        self.catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .get(name)
            .copied()
            .ok_or_else(|| Error::TableNotFound(name.to_string()))
    }

    pub fn table_schema(&self, table_id: TableId) -> Result<TableSchema> {
        Ok(self.get_table_handle(table_id)?.schema_snapshot())
    }

    /// Current schema version of `table_id`, without cloning the schema.
    ///
    /// [`Self::table_schema`] clones the whole `TableSchema`, which is wasted work for a stamp
    /// check that only compares a version number -- and that check runs once per batch on a live
    /// [`crate::sql::SqlBatchStream`]. Callers that need the table name for an error message
    /// can fall back to `table_schema` on the (rare) mismatch path.
    pub fn table_schema_version(&self, table_id: TableId) -> Result<u32> {
        Ok(self
            .get_table_handle(table_id)?
            .schema
            .read()
            .unwrap()
            .version)
    }

    pub fn list_tables(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    pub fn table_exists(&self, name: &str) -> bool {
        self.catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .contains_key(name)
    }

    /// Queue before taking either gate. Leave user transaction refusal to the
    /// caller. If only seeds remain, release both gates before parking so their
    /// scans and unrelated commits can finish. Recheck under both gates.
    fn ddl_after_seeds(
        &self,
    ) -> (
        std::sync::RwLockWriteGuard<'_, ()>,
        std::sync::RwLockWriteGuard<'_, ()>,
    ) {
        self.seed_admission.lock().unwrap().waiting_ddl += 1;
        loop {
            let checkpoint = self.checkpoint_gate.write().unwrap();
            let order = self.commit_ddl_gate.write().unwrap();
            let mut admission = self.seed_admission.lock().unwrap();
            if admission.pins.is_empty() || self.txn_mgr.has_active_except(&admission.pins) {
                admission.waiting_ddl -= 1;
                self.seed_changed.notify_all();
                return (checkpoint, order);
            }
            drop(order);
            drop(checkpoint);
            #[cfg(test)]
            self.seed_changed.notify_all();
            drop(
                self.seed_changed
                    .wait_while(admission, |a| !a.pins.is_empty())
                    .unwrap(),
            );
        }
    }

    fn begin_seed(
        &self,
    ) -> (
        std::sync::RwLockReadGuard<'_, ()>,
        std::sync::RwLockWriteGuard<'_, ()>,
    ) {
        loop {
            let checkpoint = self.checkpoint_gate.read().unwrap();
            let order = self.commit_ddl_gate.write().unwrap();
            let admission = self.seed_admission.lock().unwrap();
            if admission.waiting_ddl == 0 {
                return (checkpoint, order);
            }
            drop(order);
            drop(checkpoint);
            drop(
                self.seed_changed
                    .wait_while(admission, |a| a.waiting_ddl != 0)
                    .unwrap(),
            );
        }
    }

    /// Drop a table, persist the updated catalog, and reclaim its B+ tree and overflow pages.
    /// Rejects dropping while any transaction is active or while DBSP materialized views depend on it.
    pub fn drop_table(&self, name: &str) -> Result<()> {
        // Exclude transaction admission, commits and abort cleanup, as well as
        // standalone scans and maintenance, through physical reclamation.
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot drop table '{name}' while transactions are active"
            )));
        }
        // `reserve_ddl_commit_ts_locked` below is only reached *inside*
        // `free_pages_with_wal`'s closure, after the in-memory catalog entry has already been
        // removed and `incomplete_drop` set -- an early return from there would leave the table
        // inaccessible until a reopen. Its drained-slot precondition (F-021) is therefore
        // verified here, before anything is mutated; `commit_ddl_gate.write()` is held for the
        // whole function, so no commit slot can appear in between.
        self.txn_mgr.ensure_commit_slots_drained()?;
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(table_id));
        }
        let table_id = self.table_id(name)?;
        if self.views.has_views_for_table(table_id) {
            return Err(Error::SqlExec(format!(
                "cannot drop table '{name}' because materialized views depend on it"
            )));
        }
        let handle = self.get_table_handle(table_id)?;
        let index_handles = self.table_index_handles(table_id);
        let mut pages = collect_table_pages(&self.bp, &handle)?;
        for ih in &index_handles {
            pages.extend(collect_index_pages(&self.bp, ih)?);
        }
        pages.sort_unstable();
        pages.dedup();
        let catalog_page = self.catalog_page(Some(table_id), None)?;
        let mut pending_ddl: Option<PendingDdlFrame<'_>> = None;
        let lsn = self.bp.free_pages_with_wal(&pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                // A failed append or fsync can leave an intact DROP in the WAL.
                // Keep the table inaccessible and preserve the log until reopen
                // if publication or reclamation does not complete.
                cat.incomplete_drop = Some(table_id);
                cat.table_ids_by_name.remove(name);
                cat.tables_by_id.remove(&table_id);
                if let Some(iids) = cat.table_indexes.remove(&table_id) {
                    for iid in iids {
                        if let Some(ih) = cat.indexes_by_id.remove(&iid) {
                            cat.index_ids_by_name.remove(&ih.def.name);
                        }
                    }
                }
            }
            let drop_rec = WalRecord::DropTable {
                table_id,
                pages: pages.clone(),
                catalog_image: catalog_page.to_vec(),
            };
            if self.cdc.should_record() {
                let mut entry_bytes = Vec::new();
                encode_cdc_entry(
                    &CdcEntry::Ddl(CdcDdlEvent::DropTable { table_id }),
                    &mut entry_bytes,
                )?;
                let frame_payload = pack_frame_entries(std::slice::from_ref(&entry_bytes))?;
                let ddl_ts = self.reserve_ddl_commit_ts_locked()?;
                pending_ddl = Some(PendingDdlFrame {
                    db: self,
                    ddl_ts,
                    payload: frame_payload,
                });
                self.wal.append_batch(
                    TxnId::NONE,
                    &[
                        WalRecord::LogicalDdl {
                            commit_ts: ddl_ts,
                            payload: entry_bytes,
                        },
                        drop_rec,
                    ],
                )
            } else {
                self.wal.append(TxnId::NONE, drop_rec)
            }
        })?;
        if let Err(err) = self.install_catalog_page(catalog_page, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.catalog.write().unwrap().incomplete_drop = None;
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>> {
        self.views.get_view(name)
    }

    pub fn list_views(&self) -> Vec<String> {
        self.views.list_views()
    }

    /// Drop a registered materialized view by name.
    ///
    /// Returns `Ok(true)` if dropped, `Ok(false)` if not found, or `Err(Error::SqlExec)` if
    /// another materialized view depends on it. Stops and joins any background `Async` worker
    /// outside DDL and registry locks.
    pub fn drop_view(&self, name: &str) -> Result<bool> {
        // A `Sync` view steps inside commits that hold `commit_ddl_gate.read()`, and an `Async`
        // worker may be deep in a step. Commit to the drop and cancel the view first, so the
        // exclusive gate below does not wait for a long step: in-flight commits skip the view
        // and the worker abandons its step unpublished.
        let Some(target) = self.views.begin_drop(name)? else {
            return Ok(false);
        };
        let removed = {
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            self.views.finish_drop(&target)?
        };
        if let Some(view) = removed {
            view.mark_dropped_and_close_cdc();
            self.wake_view_barriers();
            view.stop_and_join_async_worker(&self.cdc);
            if view.refresh_mode() == ViewRefreshMode::Async {
                self.cdc.remove_view_watermark(view.view_id());
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Create, seed, and register a live spine-backed DBSP materialized view from a SQL query.
    pub fn create_materialized_view(
        &self,
        name: &str,
        sql_query: &str,
        refresh_mode: ViewRefreshMode,
    ) -> Result<Arc<MaterializedView>> {
        let stmt = crate::sql::binder::parse_and_bind(self, sql_query)
            .map_err(crate::sql::binder::view_bind_error)?;
        let query = match stmt {
            crate::sql::binder::BoundStatement::Query(q) => q,
            _ => {
                return Err(Error::SqlPlan(
                    "create_materialized_view requires a SQL SELECT/query".into(),
                ));
            }
        };
        let graph = BoundViewPlan::bind(self, &query, refresh_mode)?;
        self.create_materialized_view_from_graph(
            name,
            sql_query.trim().trim_end_matches(';').trim().to_string(),
            graph,
            refresh_mode,
            false,
            None,
        )
    }

    /// Return the highest `commit_ts` applied to materialized view `name`.
    pub fn view_applied_commit_ts(&self, name: &str) -> Result<u64> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        if view.refresh_mode() == ViewRefreshMode::Sync {
            Ok(view.applied_commit_ts().max(self.published_view_frontier()))
        } else {
            Ok(view.applied_commit_ts())
        }
    }

    /// Block until materialized view `name` has applied `target_ts`, `timeout` expires, or the
    /// view fails / is dropped.
    pub fn wait_for_view_commit_ts(
        &self,
        name: &str,
        target_ts: u64,
        timeout: Option<Duration>,
    ) -> Result<bool> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        if view.refresh_mode() == ViewRefreshMode::Sync {
            // Sync views publish inside Stage 3, after the MVCC watermark advances. Wait on the
            // published frontier, which only moves past a commit once every synchronous view has
            // applied it (even when the view was unchanged).
            let deadline = timeout.map(|d| Instant::now() + d);
            let mut frontier = self
                .published_frontier
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                if *frontier >= target_ts {
                    return Ok(true);
                }
                if view.is_dropped() {
                    return Ok(false);
                }
                match deadline {
                    None => {
                        frontier = self
                            .published_frontier_cv
                            .wait(frontier)
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    Some(dl) => {
                        let now = Instant::now();
                        if now >= dl {
                            return Ok(false);
                        }
                        frontier = self
                            .published_frontier_cv
                            .wait_timeout(frontier, dl - now)
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .0;
                    }
                }
            }
        } else {
            view.wait_for_commit_ts(target_ts, timeout)
        }
    }

    /// Open a live [`CdcReader`] streaming future [`CdcEntry::ViewZSetDelta`] changes emitted by
    /// materialized view `name`.
    pub fn open_view_cdc_reader(&self, name: &str) -> Result<CdcReader> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        Ok(CdcReader::from_view_subscription(
            view.open_cdc_subscription()?,
        ))
    }

    /// Atomically capture materialized view `name`'s current [`SpineSnapshot`] and subscribe a
    /// [`CdcReader`] at the exact same published commit boundary (zero gap, zero duplicate).
    pub fn open_view_cdc_reader_with_snapshot(
        &self,
        name: &str,
    ) -> Result<(CdcReader, SpineSnapshot)> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        let (sub, snap) = view.open_cdc_subscription_with_snapshot()?;
        Ok((CdcReader::from_view_subscription(sub), snap))
    }

    /// Clone each upstream DAG once. Each reference has a separate projection
    /// onto its own column ids. The stack holds the actual dependency path.
    pub(crate) fn inline_async_view_scans(&self, mut graph: PlanGraph) -> Result<PlanGraph> {
        let mut work = graph
            .topological_order()?
            .into_iter()
            .map(|id| (id, 0usize))
            .collect::<Vec<_>>();
        let mut roots = HashMap::new();
        let mut aliases = HashSet::new();
        while let Some((id, depth)) = work.pop() {
            let RelNode::ViewScan {
                view_name,
                cols,
                registration_id,
            } = graph.node(id)
            else {
                continue;
            };
            let cols = cols.clone();
            let upstream = self
                .views
                .get_view(view_name)
                .filter(|v| v.registration_id() == *registration_id)
                .ok_or_else(|| Error::SqlPlan(format!("stale view reference '{view_name}'")))?;
            let (root, outputs) = match roots.entry(upstream.view_id()) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    if depth >= 128 {
                        return Err(Error::SqlPlan(
                            "materialized view dependency chain exceeds maximum inline depth"
                                .into(),
                        ));
                    }
                    let first = graph.nodes.len();
                    let expanded = inline_single_view_scan(&mut graph, upstream.optimized_graph())?;
                    work.extend((first..graph.nodes.len()).map(|i| (NodeId(i as u32), depth + 1)));
                    e.insert(expanded)
                }
            };
            let exprs = cols
                .into_iter()
                .map(|(i, c)| {
                    let col = outputs
                        .get(i)
                        .ok_or_else(|| Error::SqlPlan(format!("invalid upstream column {i}")))?;
                    Ok((c, MirExpr::Col(*col)))
                })
                .collect::<Result<_>>()?;
            aliases.insert(id);
            *graph.node_mut(id) = RelNode::Project {
                input: *root,
                exprs,
            };
        }
        // A memoized subtree may also be reached by a longer path. Count
        // reference projections on the longest path through the final DAG.
        let mut depths = vec![0usize; graph.nodes.len()];
        for id in graph.topological_order()? {
            let depth = graph
                .node(id)
                .children()
                .into_iter()
                .map(|c| depths[c.0 as usize])
                .max()
                .unwrap_or(0)
                + usize::from(aliases.contains(&id));
            if depth > 128 {
                return Err(Error::SqlPlan(
                    "materialized view dependency chain exceeds maximum inline depth".into(),
                ));
            }
            depths[id.0 as usize] = depth;
        }
        Ok(graph)
    }

    /// Create, seed and register a materialized view without holding `commit_ddl_gate` across the
    /// snapshot scan (A4: OLTP commits are not stalled by view creation).
    ///
    /// * **Phase A** (`commit_ddl_gate.write()`, brief): validate the name and plan stamps, lower
    ///   the circuit, arm delta recording, open a read-only MVCC transaction at the latest
    ///   published commit `seed_ts` (it pins MVCC history until the scan ends), and pin the CDC log at `seed_ts` with a view watermark, so
    ///   every later commit over a source table records a frame that GC cannot reclaim.
    /// * **Phase B** (no gate): bootstrap once per snapshot, replaying complete
    ///   commits through a sampled publication frontier for Sync views.
    /// * **Phase C** (`commit_ddl_gate.write()`): recheck the name, stamps and
    ///   continuity. A new tail sends us back to B. On lost history, retry
    ///   one fresh snapshot if healthy, then reseed under the gate. Async
    ///   views start their worker from `seed_ts + 1` before registration.
    ///
    /// Chained Sync inputs enroll snapshot-plus-delta readers at the same cut.
    pub(crate) fn create_materialized_view_from_graph(
        &self,
        name: &str,
        sql_definition: String,
        plan: BoundViewPlan,
        refresh_mode: ViewRefreshMode,
        if_not_exists: bool,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<Arc<MaterializedView>> {
        let BoundViewPlan {
            graph,
            tables: table_stamps,
            views: view_stamps,
        } = plan;
        let direct_source_view_ids = view_stamps.keys().copied().collect::<Vec<_>>();

        // ---- Phase A ----
        let timer = |gated| SeedTimer {
            stats: &self.view_seeds,
            start: Instant::now(),
            gated,
        };
        let (checkpoint, commit_lock) = self.begin_seed();
        let mut setup = timer(true);
        if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
            return Ok(existing);
        }
        self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;
        let effective_graph = if refresh_mode == ViewRefreshMode::Async {
            self.inline_async_view_scans(graph)?
        } else {
            graph
        };
        let meta = crate::sql::opt::stats::compute_meta(&effective_graph, self)?;
        validate_dbsp_plan(&effective_graph, &meta, self, refresh_mode)?;
        let mut circuit =
            self.lower_view_circuit(&effective_graph, &meta, refresh_mode, &table_stamps)?;
        let view_id = self.allocate_view_id()?;

        let mut retries = 0;
        let mut gates = (checkpoint, commit_lock);
        'snapshot: loop {
            let (checkpoint, commit_lock) = gates;
            let mut upstream = HashMap::new();
            let mut subscriptions = HashMap::new();
            for id in circuit.source_view_ids() {
                let view = self
                    .views
                    .get_view_by_id(*id)
                    .ok_or_else(|| Error::SqlPlan("stale upstream materialized view".into()))?;
                let (sub, snap) = match view.open_cdc_subscription_with_snapshot() {
                    Ok(pair) => pair,
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        drop((upstream, subscriptions));
                        self.view_seeds.lock().unwrap().gated_enrollment_failures += 1;
                        let seed_ts = self.seed_view_circuit_locked(&mut circuit)?;
                        let view = self.new_materialized_view(
                            view_id,
                            name,
                            sql_definition,
                            refresh_mode,
                            direct_source_view_ids,
                            effective_graph,
                            circuit,
                            seed_ts,
                            stats,
                        );
                        self.arm_delta_recording();
                        self.views.register(Arc::clone(&view))?;
                        return Ok(view);
                    }
                    Err(err) => return Err(err),
                };
                upstream.insert(*id, snap);
                subscriptions.insert(*id, sub);
            }
            self.arm_delta_recording();
            let snapshot = {
                let _pub_st = self.lock_commit_publish_state();
                self.txn_mgr.begin()
            };
            let seed_ts = snapshot.read_ts;
            self.seed_admission
                .lock()
                .unwrap()
                .pins
                .insert(snapshot.own_txn_id);
            let mut pin = ViewSeedPin {
                db: self,
                txn: Some(snapshot.own_txn_id),
                watermark: Some(view_id),
            };
            self.cdc.update_view_watermark(view_id, seed_ts);
            let mut applied_bytes = self.cdc.bytes_appended();
            // `commit_ddl_gate.write()` is held and `seed_ts` is the latest published commit, so a
            // frameless commit right after the seed is not lost history (F-003).
            self.cdc.note_recording_armed_at(seed_ts)?;
            let source_tables = circuit.source_table_ids().to_vec();
            let mut reader = CdcReader::new(
                Arc::clone(&self.cdc),
                seed_ts.saturating_add(1),
                Some(format!("view:{name}")),
                Some(source_tables),
            )?;
            drop(commit_lock);
            drop(checkpoint);

            drop(setup);
            let mut work = timer(false);
            // ---- Phase B ----
            #[cfg(test)]
            {
                // Bound first: the guard must not be held while the hook re-enters `self`.
                let hook = self.test_view_seed_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            self.bootstrap_view_circuit(&mut circuit, &snapshot, &upstream)?;
            drop(upstream);
            pin.finish_txn();
            let mut complete = true;
            let (mut rounds, mut stalled, mut pressure_rounds) = (0, 0, 0);
            let mut last_lag = u64::MAX;
            let mut applied_ts = seed_ts;
            let mut previous_pressure = None;
            loop {
                // Publication includes all Sync queues, even those with no matching event.
                // Read only to this cut. The cursor may skip unrelated commits.
                if refresh_mode == ViewRefreshMode::Sync {
                    // Sampled before the cut, so a frame that lands in between still counts
                    // as lag in the next round.
                    let logged_bytes = self.cdc.bytes_appended();
                    let cut = self.published_view_frontier();
                    {
                        let mut stats = self.view_seeds.lock().unwrap();
                        stats.max_lag_bytes = stats
                            .max_lag_bytes
                            .max(logged_bytes.saturating_sub(applied_bytes));
                        stats.max_commit_lag =
                            stats.max_commit_lag.max(cut.saturating_sub(applied_ts));
                    }
                    let (_, gap) = self.cdc.observed_frontier().resolve(applied_ts);
                    complete = gap.is_none() && !self.cdc.is_degraded();
                    if complete {
                        match self.replay_view_seed_tail(
                            &mut circuit,
                            &mut reader,
                            &table_stamps,
                            cut,
                            &mut subscriptions,
                        ) {
                            Ok(_) => {
                                applied_ts = cut;
                                applied_bytes = logged_bytes;
                                previous_pressure = None;
                            }
                            Err(Error::CdcSlotExpired { .. }) => complete = false,
                            Err(err @ Error::MemoryLimitExceeded { .. })
                                if pressure_rounds < VIEW_SEED_PRESSURE_ROUNDS =>
                            {
                                let used = self.memory_mgr.used_bytes();
                                // Retry the untouched boundary once before parking. The
                                // blocker may have released between denial and this sample.
                                if previous_pressure.replace(reader.position())
                                    == Some(reader.position())
                                    && (used == 0
                                        || !self.memory_mgr.wait_for_view_memory(
                                            used,
                                            Duration::from_millis(100),
                                            circuit.cancellation(),
                                        ))
                                {
                                    return Err(err);
                                }
                                self.view_seeds.lock().unwrap().pressure_retries += 1;
                                pressure_rounds += 1;
                                continue;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                }

                drop(work);
                #[cfg(test)]
                {
                    // Taken out while it runs, so commits it makes can re-enter `self`.
                    let hook = self.test_seed_register_hook.lock().unwrap().take();
                    if let Some(mut hook) = hook {
                        hook(
                            self.test_seed_register_calls
                                .fetch_add(1, AtomicOrdering::Relaxed),
                        );
                        *self.test_seed_register_hook.lock().unwrap() = Some(hook);
                    }
                }
                // ---- Phase C ----
                let _checkpoint = self.checkpoint_gate.read().unwrap();
                let _commit_lock = self.commit_ddl_gate.write().unwrap();
                let registration = timer(true);
                if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
                    return Ok(existing);
                }
                self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;

                if refresh_mode == ViewRefreshMode::Async {
                    let view = self.new_materialized_view(
                        view_id,
                        name,
                        sql_definition,
                        refresh_mode,
                        direct_source_view_ids,
                        effective_graph,
                        circuit,
                        seed_ts,
                        stats,
                    );
                    // The watermark pinned at `seed_ts` now belongs to the worker.
                    pin.watermark = None;
                    #[cfg(test)]
                    if let Some(hook) = self.test_async_worker_start_hook.lock().unwrap().take() {
                        view.set_test_async_start_hook(hook);
                    }
                    if let Err(e) = spawn_async_view_worker(
                        Arc::clone(&view),
                        Arc::clone(&self.cdc),
                        reader,
                        Arc::clone(self.views.async_gate()),
                    ) {
                        self.cdc.remove_view_watermark(view_id);
                        return Err(e);
                    }
                    if let Err(e) = self.views.register(Arc::clone(&view)) {
                        view.mark_dropped_and_close_cdc();
                        view.stop_and_join_async_worker(&self.cdc);
                        self.cdc.remove_view_watermark(view_id);
                        return Err(e);
                    }
                    return Ok(view);
                }

                let latest = self.latest_commit_ts();
                if complete && latest > applied_ts {
                    let lag = latest - applied_ts;
                    let lag_bytes = self.cdc.bytes_appended().saturating_sub(applied_bytes);
                    let short = lag <= VIEW_SEED_STEP_FRAMES as u64
                        && lag_bytes <= cdc_burst_byte_cap(&self.memory_mgr) as u64;
                    {
                        let mut stats = self.view_seeds.lock().unwrap();
                        stats.max_commit_lag = stats.max_commit_lag.max(lag);
                        stats.max_lag_bytes = stats.max_lag_bytes.max(lag_bytes);
                    }
                    rounds += 1;
                    if lag.saturating_mul(4) > last_lag.saturating_mul(3) {
                        stalled += 1;
                    }
                    last_lag = lag;
                    if !short
                        && stalled < VIEW_SEED_STALLED_ROUNDS
                        && rounds < VIEW_SEED_CATCH_UP_ROUNDS
                    {
                        drop(_commit_lock);
                        drop(_checkpoint);
                        drop(registration);
                        work = timer(false);
                        continue;
                    }
                    // The tail is one burst, or writers keep pace with the replay. Finish it
                    // under the gate in bounded bursts: it holds only the commits of the last
                    // round, while the fallback rescans whole tables. Nothing waits for memory
                    // here, and a refusal leaves the private circuit to the paths below.
                    match self.replay_view_seed_tail(
                        &mut circuit,
                        &mut reader,
                        &table_stamps,
                        latest,
                        &mut subscriptions,
                    ) {
                        Ok(_) => {
                            applied_ts = latest;
                            self.view_seeds.lock().unwrap().gated_tail_replays += 1;
                        }
                        Err(Error::CdcSlotExpired { .. }) => complete = false,
                        Err(Error::MemoryLimitExceeded { .. }) => {}
                        Err(err) => return Err(err),
                    }
                }
                let long_tail = complete && latest > applied_ts;
                let (caught_up, gap) = self.cdc.observed_frontier().resolve(reader.position());
                complete &= latest == applied_ts
                    && gap.is_none()
                    && caught_up >= latest
                    && !self.cdc.is_degraded();
                drop((reader, subscriptions));
                let seeded_at = if complete {
                    latest
                } else {
                    drop(circuit);
                    drop(pin);
                    if retries == 0 && !self.cdc.is_degraded() {
                        retries += 1;
                        drop(_commit_lock);
                        drop(_checkpoint);
                        drop(registration);
                        self.view_seeds.lock().unwrap().fresh_snapshots += 1;
                        gates = self.begin_seed();
                        setup = timer(true);
                        if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
                            return Ok(existing);
                        }
                        self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;
                        circuit = self.lower_view_circuit(
                            &effective_graph,
                            &meta,
                            refresh_mode,
                            &table_stamps,
                        )?;
                        continue 'snapshot;
                    }
                    if long_tail {
                        self.view_seeds.lock().unwrap().gated_long_tails += 1;
                    } else {
                        self.view_seeds.lock().unwrap().gated_history_gaps += 1;
                    }
                    circuit = self.lower_view_circuit(
                        &effective_graph,
                        &meta,
                        refresh_mode,
                        &table_stamps,
                    )?;
                    self.seed_view_circuit_locked(&mut circuit)?
                };
                let view = self.new_materialized_view(
                    view_id,
                    name,
                    sql_definition,
                    refresh_mode,
                    direct_source_view_ids,
                    effective_graph,
                    circuit,
                    seeded_at,
                    stats,
                );
                self.views.register(Arc::clone(&view))?;
                return Ok(view);
            }
        }
    }

    /// `Some(existing)` when `if_not_exists` and a view named `name` already exists; an error
    /// when the name is taken otherwise.
    fn check_new_view_name(
        &self,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Option<Arc<MaterializedView>>> {
        if self.table_exists(name) {
            return Err(Error::SqlPlan(format!(
                "cannot create materialized view '{name}': a table with that name already exists"
            )));
        }
        if let Some(existing) = self.views.get_view(name) {
            if if_not_exists {
                return Ok(Some(existing));
            }
            return Err(Error::SqlPlan(format!(
                "materialized view '{name}' already exists"
            )));
        }
        Ok(None)
    }

    fn validate_view_plan_stamps(
        &self,
        tables: &BTreeMap<TableId, u32>,
        views: &BTreeMap<ViewId, u64>,
    ) -> Result<()> {
        for (&id, &version) in tables {
            if self.table_schema_version(id)? != version {
                return Err(Error::SqlPlan(
                    "stale materialized view table schema".into(),
                ));
            }
        }
        for (&id, &registration) in views {
            if self
                .views
                .get_view_by_id(id)
                .is_none_or(|v| v.registration_id() != registration)
            {
                return Err(Error::SqlPlan("stale upstream materialized view".into()));
            }
        }
        Ok(())
    }

    fn lower_view_circuit(
        &self,
        graph: &PlanGraph,
        meta: &crate::sql::ir::PlanMeta,
        refresh_mode: ViewRefreshMode,
        tables: &BTreeMap<TableId, u32>,
    ) -> Result<DbspCircuit> {
        let factory = SpineFactory::ephemeral(
            Arc::clone(&self.memory_mgr),
            Arc::clone(&self.spill_mgr),
            self.config.exec.spine_mem_budget_bytes,
            self.config.exec.target_batch_size,
            Some(Arc::clone(&self.spine_compactions)),
        )
        .with_target_batch_bytes(self.config.exec.target_batch_bytes);
        #[cfg(test)]
        let factory = {
            let mut factory = factory;
            factory.test_op_hooks = self.test_op_hooks.lock().unwrap().clone();
            factory
        };
        let mut circuit = lower_plan_graph_to_circuit(graph, meta, self, refresh_mode, factory)?;
        circuit.retain_dependencies(tables.keys().copied());
        #[cfg(test)]
        {
            *self.test_seed_cancel.lock().unwrap() = Some(Arc::clone(circuit.cancellation()));
        }
        Ok(circuit)
    }

    fn allocate_view_id(&self) -> Result<ViewId> {
        let mut cat = self.catalog.write().unwrap();
        let id = ViewId(cat.next_view_id);
        cat.next_view_id = cat
            .next_view_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidSchema("materialized view ID space exhausted".into()))?;
        Ok(id)
    }

    /// Seed `circuit` at the latest commit with `commit_ddl_gate.write()` held by the caller,
    /// reading upstream `Sync` views' published outputs. Returns the seed `commit_ts`.
    fn seed_view_circuit_locked(&self, circuit: &mut DbspCircuit) -> Result<u64> {
        let seed_ts = self.latest_commit_ts();
        let mut upstream = HashMap::new();
        for id in circuit.source_view_ids() {
            let v = self
                .views
                .get_view_by_id(*id)
                .ok_or_else(|| Error::SqlPlan("missing upstream materialized view".into()))?;
            upstream.insert(*id, v.snapshot_output());
        }
        let snap = self.txn_mgr.snapshot_at(seed_ts);
        self.bootstrap_view_circuit(circuit, &snap, &upstream)?;
        Ok(seed_ts)
    }

    fn bootstrap_view_circuit(
        &self,
        circuit: &mut DbspCircuit,
        snap: &Snapshot,
        upstream: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<()> {
        circuit.bootstrap_from_snapshot(
            |id, projection, emit| {
                let handle = self.get_table_handle(id)?;
                scan_arrow_batches_streaming_with_sweeper(
                    &self.bp,
                    &self.txn_mgr,
                    &handle,
                    RowId(0)..RowId(u64::MAX),
                    Some(projection),
                    false,
                    snap,
                    None,
                    self.config.exec.pax_scan_config(),
                    None,
                    |pax| {
                        emit(pax.filter_visible()?)?;
                        Ok(true)
                    },
                )
            },
            upstream,
        )
    }

    /// One sampled frontier per round. Between bursts the cursor is always the last
    /// applied boundary. No lookahead or private output survives a failed preparation.
    fn replay_view_seed_tail(
        &self,
        circuit: &mut DbspCircuit,
        reader: &mut CdcReader,
        tables: &BTreeMap<TableId, u32>,
        through: u64,
        subscriptions: &mut HashMap<ViewId, ViewCdcSubscription>,
    ) -> Result<usize> {
        let memory = &self.memory_mgr;
        let byte_cap = cdc_burst_byte_cap(memory);
        let row_cap = self.config.exec.target_batch_size.max(1).saturating_mul(16);
        let mut applied = 0;
        let mut frame_cap = VIEW_SEED_STEP_FRAMES;
        while reader.position() < through {
            let start = reader.position().saturating_add(1);
            let mut metadata =
                memory.reserve_with_kind("seed_metadata", ReservationKind::ViewCdc, None);
            metadata.try_grow(
                subscriptions
                    .len()
                    .saturating_mul(4 * size_of::<(ViewId, SpineSnapshot)>()),
            )?;
            let mut deltas_by_view = HashMap::new();
            let mut boundary = through;
            for (&id, sub) in subscriptions.iter() {
                if let Some((ts, delta)) = sub.seed_head(boundary)? {
                    if ts < boundary {
                        deltas_by_view.clear();
                        boundary = ts;
                    }
                    deltas_by_view.insert(id, delta);
                }
            }
            // Do not coalesce a base-only prefix with an upstream commit.
            let prefix = !deltas_by_view.is_empty() && start < boundary;
            if prefix {
                boundary -= 1;
                deltas_by_view.clear();
            }
            let mut burst = Vec::new();
            let mut rows = 0usize;
            let mut bytes = 0usize;
            while reader.position() < boundary
                && burst.len() < frame_cap
                && rows < row_cap
                && bytes < byte_cap
            {
                if circuit.cancellation().load(AtomicOrdering::Acquire) {
                    return Err(Error::Cancelled);
                }
                let next = reader.position().saturating_add(1);
                let frame = match reader.next_batch_through(memory, boundary)? {
                    AdmittedReadOutcome::Batch(frame) => frame,
                    AdmittedReadOutcome::Empty => break,
                    AdmittedReadOutcome::TemporaryPressure { .. } if !burst.is_empty() => break,
                    AdmittedReadOutcome::TemporaryPressure {
                        needed,
                        observed_used,
                    } => {
                        return Err(Error::MemoryLimitExceeded {
                            requested: observed_used.saturating_add(needed),
                            limit: memory.limit_bytes(),
                        });
                    }
                    AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                        return Err(Error::MemoryLimitExceeded {
                            requested: needed,
                            limit,
                        });
                    }
                };
                for entry in &frame.batch.entries {
                    if let CdcEntry::ZSetDelta {
                        table_id,
                        schema_version,
                        ..
                    } = entry
                        && tables.get(table_id) != Some(schema_version)
                    {
                        return Err(Error::SqlPlan(
                            "stale materialized view table schema".into(),
                        ));
                    }
                }
                let retained = frame.reservation.reserved();
                // Allow for Vec growth, entry storage, per-table input lists, the
                // estimator and output maps, and temporary RecordBatch descriptors.
                let overhead = (4 * size_of::<AdmittedCdcBatch>()).saturating_add(
                    frame
                        .batch
                        .entries
                        .capacity()
                        .saturating_mul(8 * size_of::<ExecBatch>() + 256),
                );
                if !burst.is_empty() && bytes.saturating_add(retained) > byte_cap {
                    reader.rewind_to(next);
                    break;
                }
                if let Err(err) = metadata.try_grow(overhead) {
                    reader.rewind_to(next);
                    if burst.is_empty() || !matches!(err, Error::MemoryLimitExceeded { .. }) {
                        return Err(err);
                    }
                    break;
                }
                bytes = bytes.saturating_add(retained).saturating_add(overhead);
                rows = rows.saturating_add(count_cdc_batch_rows(&frame.batch));
                burst.push(frame);
            }
            if burst.is_empty() && deltas_by_view.is_empty() {
                if prefix {
                    reader.advance_past_empty(boundary);
                    continue;
                }
                break;
            }
            let count = burst.len();
            let result = (|| {
                let mut concat =
                    memory.reserve_with_kind("seed_concat", ReservationKind::ViewCdc, None);
                concat.try_grow(estimate_burst_concat_bytes(&burst))?;
                let (deltas, charge) = build_burst_table_deltas(burst, Some(concat), memory)?;
                if !deltas.is_empty() || !deltas_by_view.is_empty() {
                    let step = circuit.prepare_step(&deltas, &deltas_by_view)?;
                    drop(deltas);
                    drop(charge);
                    drop(circuit.apply_prepared(step));
                }
                Ok(())
            })();
            if let Err(err) = result {
                reader.rewind_to(start);
                if count > 1 && matches!(err, Error::MemoryLimitExceeded { .. }) {
                    frame_cap = count / 2;
                    continue;
                }
                return Err(err);
            }
            if !deltas_by_view.is_empty() {
                for id in deltas_by_view.keys() {
                    let sub = subscriptions.get_mut(id).unwrap();
                    let event = sub.next_batch()?;
                    if event.is_none_or(|b| b.commit_ts != boundary) {
                        return Err(Error::SqlPlan("upstream seed discontinuity".into()));
                    }
                }
                reader.advance_past_empty(boundary);
            }
            let mut stats = self.view_seeds.lock().unwrap();
            stats.replay_frames = stats.replay_frames.saturating_add(count);
            stats.replay_bytes = stats.replay_bytes.saturating_add(bytes);
            applied += count;
        }
        Ok(applied)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_materialized_view(
        &self,
        view_id: ViewId,
        name: &str,
        sql_definition: String,
        refresh_mode: ViewRefreshMode,
        direct_source_view_ids: Vec<ViewId>,
        graph: PlanGraph,
        circuit: DbspCircuit,
        seed_ts: u64,
        stats: Option<&AtomicExecutionStats>,
    ) -> Arc<MaterializedView> {
        let view = Arc::new(MaterializedView::new(
            view_id,
            name.to_string(),
            sql_definition,
            refresh_mode,
            direct_source_view_ids,
            Arc::new(graph),
            circuit,
            Arc::clone(&self.memory_mgr),
            self.config.exec.target_batch_size,
        ));
        view.finish_seeding(seed_ts);
        if let Some(st) = stats {
            st.add_spine_compactions(view.spine_stats().compactions);
        }
        view
    }

    fn get_table_handle(&self, table_id: TableId) -> Result<Arc<TableHandle>> {
        self.catalog
            .read()
            .unwrap()
            .tables_by_id
            .get(&table_id)
            .cloned()
            .ok_or(Error::TableIdNotFound(table_id))
    }

    fn get_index_handle(&self, index_id: IndexId) -> Result<Arc<IndexHandle>> {
        self.catalog
            .read()
            .unwrap()
            .indexes_by_id
            .get(&index_id)
            .cloned()
            .ok_or(Error::IndexIdNotFound(index_id))
    }

    fn table_index_handles(&self, table_id: TableId) -> Vec<Arc<IndexHandle>> {
        let cat = self.catalog.read().unwrap();
        let Some(ids) = cat.table_indexes.get(&table_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| cat.indexes_by_id.get(id).cloned())
            .collect()
    }

    fn persist_catalog(&self) -> Result<()> {
        let _guard = self.catalog_persist_lock.lock().unwrap();
        self.persist_catalog_locked()?;
        Ok(())
    }

    fn catalog_page(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
    ) -> Result<PageBuf> {
        self.catalog_page_with(excluding_table, excluding_index, &[], &[])
    }

    /// Serialize the catalog page that *would* result from adding `extra_tables` and
    /// `extra_indexes` to the live catalog, without publishing any of them.
    ///
    /// A determinate capacity failure (`PageFull`) is reported here, before any live map,
    /// query plan or constraint can observe the new object. See `persist_catalog_image_locked`
    /// for the publication half of the protocol.
    fn prospective_catalog_page(
        &self,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
    ) -> Result<PageBuf> {
        self.catalog_page_with(None, None, extra_tables, extra_indexes)
    }

    /// Serialize a catalog page.
    ///
    /// `excluding_table` / `excluding_index` drop a live object (and, for a table, its
    /// indexes). An entry in `extra_tables` / `extra_indexes` **replaces** the live entry with
    /// the same id and is always included, which is how a schema change validates its own
    /// prospective image. Replacing rather than filtering also keeps this function from
    /// touching the live handle's schema lock, which its caller may already hold.
    fn catalog_page_with(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
    ) -> Result<PageBuf> {
        let (entries, index_entries, view_entries) = {
            let cat = self.catalog.read().unwrap();
            let mut v = Vec::with_capacity(cat.tables_by_id.len() + extra_tables.len());
            for handle in cat
                .tables_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id) != excluding_table
                        && !extra_tables.iter().any(|e| e.table_id == h.table_id)
                })
                .chain(extra_tables)
            {
                v.push(TableCatalogEntry {
                    schema: handle.schema_snapshot(),
                    root_page_id: handle.root_page(),
                    next_row_id: RowId(
                        handle
                            .next_row_id
                            .load(std::sync::atomic::Ordering::Acquire),
                    ),
                    avg_varlen_budget: handle.avg_varlen_budget,
                });
            }
            v.sort_by_key(|e| e.schema.table_id.0);

            let mut idx = Vec::with_capacity(cat.indexes_by_id.len() + extra_indexes.len());
            for handle in cat
                .indexes_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id()) != excluding_table
                        && Some(h.index_id()) != excluding_index
                        && !extra_indexes.iter().any(|e| e.index_id() == h.index_id())
                })
                .chain(extra_indexes)
            {
                idx.push(IndexCatalogEntry {
                    def: handle.def.clone(),
                    root_page_id: handle.root_page(),
                });
            }
            idx.sort_by_key(|e| e.def.index_id.0);
            let mut views = cat.views_catalog.clone();
            views.sort_by_key(|e| e.view_id.0);
            (v, idx, views)
        };

        let cat_data = CatalogData {
            tables: entries,
            indexes: index_entries,
            views: view_entries,
            lsn: Lsn::ZERO,
        };
        let mut buf = PageBuf::new(self.config.page_size);
        buf.with_mut(|b| cat_data.write_to(b))?;
        Ok(buf)
    }

    fn persist_catalog_locked(&self) -> Result<Lsn> {
        self.persist_catalog_image_locked(self.catalog_page(None, None)?)
    }

    /// Durably publish an already-serialized catalog image.
    ///
    /// Callers that create a table or an index serialize their prospective catalog with
    /// `prospective_catalog_page` first, so the determinate capacity failure happens before
    /// publication. The catalog append is buffered without I/O, so it cannot return an error
    /// while leaving a record queued for a later flush. Once appended the change is in the log and
    /// recovery will install it, so a later `install_catalog_page` / `flush_up_to` error leaves
    /// the outcome uncertain: the publication must be kept and the error surfaced.
    fn persist_catalog_image_locked(&self, buf: PageBuf) -> Result<Lsn> {
        let lsn = self.log_catalog_image(&buf)?;
        self.install_logged_catalog_image(buf, lsn)?;
        Ok(lsn)
    }

    /// Serialize the prospective catalog for a creation path, returning the staged pages to
    /// the free list if the image cannot even be built (a determinate failure that must leave
    /// the live catalog, query plans and constraints untouched).
    fn staged_catalog_image(
        &self,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
        staged_pages: &[PageId],
    ) -> Result<PageBuf> {
        self.prospective_catalog_page(extra_tables, extra_indexes)
            .map_err(|err| self.abandon_staged_pages(staged_pages, err))
    }

    /// Return the pages of an abandoned creation to the free list, preserving the original
    /// error: that is the failure worth reporting, and recovery reclaims anything left behind.
    fn abandon_staged_pages(&self, staged_pages: &[PageId], err: Error) -> Error {
        let _ = self.bp.free_pages(staged_pages, self.wal.current_lsn());
        err
    }

    /// Return every page of an abandoned index build to the free list.
    fn abandon_index_build(&self, index: &IndexHandle) {
        if let Ok(pages) = collect_index_pages(&self.bp, index) {
            let _ = self.bp.free_pages(&pages, self.wal.current_lsn());
        }
    }

    /// Acquire the Stage 3 commit sequencer, recovering from mutex poisoning instead of
    /// propagating it.
    ///
    /// A panic raised under this mutex used to make *every* later `commit()` panic at
    /// `.lock().unwrap()`, wedging the `Database` permanently (F-021). Recovering the guard is
    /// sound because [`CommitPublishState`] is a single `next_publish_ts: u64` whose repair is
    /// exactly what [`CommitSlotGuard::finish_ok`] and [`CommitSlotGuard::finish_err`]
    /// guarantee: both resolve their slot and advance `next_publish_ts` even when the work
    /// under the lock unwinds, so a recovered guard holds the value a panic-free run would have
    /// left. The advance is also clamped monotonically, so a recovered sequencer can never run
    /// backwards.
    fn lock_commit_publish_state(&self) -> MutexGuard<'_, CommitPublishState> {
        self.commit_publish_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait on the Stage 3 sequencer condvar, recovering from poisoning for the same reason as
    /// [`Database::lock_commit_publish_state`]. Panicking here would be strictly worse than
    /// anywhere else: the waiter would abandon its *own* unresolved slot, so every later
    /// committer would block on `commit_publish_cv` forever.
    fn wait_commit_publish<'a>(
        &'a self,
        guard: MutexGuard<'a, CommitPublishState>,
    ) -> MutexGuard<'a, CommitPublishState> {
        self.commit_publish_cv
            .wait(guard)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Reserve and publish a monotonic system `commit_ts` for a DDL event while holding
    /// `commit_ddl_gate.write()` (so all in-flight user commits have already drained).
    ///
    /// Fallible because that drained-slot precondition is now checked rather than
    /// `debug_assert`ed (F-021); see
    /// [`crate::mvcc::txn::TxnManager::reserve_and_publish_system_commit_ts`].
    fn reserve_ddl_commit_ts_locked(&self) -> Result<u64> {
        // The sequencer is taken *before* reserving. That is the lock order the commit path
        // already uses (`commit_publish_state`, then `TxnManager::state`, see
        // `CommitSlotGuard::finish_ok`), and it is what makes the drained-slot check race-free:
        // `TxnManager::committing` is emptied by `resolve_commit_slot` *under* this mutex, so
        // holding it excludes the window in which a slot is already resolved but
        // `next_publish_ts` has not yet advanced past it.
        let mut pub_st = self.lock_commit_publish_state();
        let ddl_ts = self.txn_mgr.reserve_and_publish_system_commit_ts()?;
        // With every user slot drained (now checked, above) `next_publish_ts == ddl_ts` holds,
        // so the `debug_assert_eq!` stays as the invariant's statement. Release builds get a
        // monotonic advance rather than a bare assignment: a lower `next_publish_ts` would
        // re-open a slot another committer has already resolved, which either double-publishes
        // a `commit_ts` or parks every waiter on the condvar. `max` cannot do that, and -- unlike
        // a checked error here -- it adds no way for a correct commit to fail, which matters
        // because `ddl_ts` is already reserved and published at this point.
        debug_assert_eq!(pub_st.next_publish_ts, ddl_ts);
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(ddl_ts + 1);
        // `published_frontier` deliberately stays below `ddl_ts` here: the caller's
        // `PendingDdlFrame` advances it once the WAL write and the CDC append are done.
        self.commit_publish_cv.notify_all();
        Ok(ddl_ts)
    }

    /// Append a published DDL event's CDC frame, reporting a *committed* outcome if it fails.
    ///
    /// The catalog image is already installed and durable by this point and `ddl_ts` has already
    /// been published, so a bare append error would be indistinguishable from "the DDL did not
    /// happen" and invite a pointless retry. Mirror the user-commit path (F-002) and report
    /// `CommittedWithDegradedCdc`, which says plainly that the schema change stands and only the
    /// CDC stream is degraded. `CdcLog::append_committed` has already marked the log degraded, so
    /// a reopen re-projects this frame from `wal.log`.
    fn append_ddl_cdc_frame(&self, pending_ddl: Option<PendingDdlFrame<'_>>) -> Result<()> {
        let Some(pending) = pending_ddl else {
            return Ok(());
        };
        let ddl_ts = pending.ddl_ts;
        #[cfg(test)]
        {
            let hook = self.test_before_ddl_cdc_append_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self.published_view_frontier(), ddl_ts);
            }
        }
        // `pending` drops at the end of this function, after the append, and only then advances
        // `published_frontier` past `ddl_ts`.
        self.cdc
            .append_committed(ddl_ts, TxnId::NONE, &pending.payload)
            .map_err(|err| Error::CommittedWithDegradedCdc {
                txn_id: TxnId::NONE,
                commit_ts: ddl_ts,
                source: Box::new(err),
            })
    }

    /// Queue a serialized catalog image (and optional `LogicalDdl` record) without auto-spilling
    /// the WAL.
    fn log_catalog_image_with_ddl(
        &self,
        buf: &PageBuf,
        ddl: Option<CdcDdlEvent>,
    ) -> Result<(Lsn, Option<PendingDdlFrame<'_>>)> {
        let page_rec = WalRecord::PageImage {
            page_id: PageId::CATALOG,
            image: buf.as_slice().to_vec(),
        };
        if let Some(event) = ddl
            && self.cdc.should_record()
        {
            let mut entry_bytes = Vec::new();
            encode_cdc_entry(&CdcEntry::Ddl(event), &mut entry_bytes)?;
            let frame_payload = pack_frame_entries(std::slice::from_ref(&entry_bytes))?;
            let ddl_ts = self.reserve_ddl_commit_ts_locked()?;
            // Constructed before the WAL append so an append error still advances the frontier.
            let pending = PendingDdlFrame {
                db: self,
                ddl_ts,
                payload: frame_payload,
            };
            let lsn = self.wal.append_batch_buffered(
                TxnId::NONE,
                &[
                    WalRecord::LogicalDdl {
                        commit_ts: ddl_ts,
                        payload: entry_bytes,
                    },
                    page_rec,
                ],
            )?;
            Ok((lsn, Some(pending)))
        } else {
            Ok((self.wal.append_buffered(TxnId::NONE, page_rec)?, None))
        }
    }

    /// Queue a serialized catalog image without auto-spilling the WAL. An ordinary append may
    /// fail after queuing its record, so reclaiming staged pages on that error would leave a
    /// future flush able to publish a catalog referencing those freed pages. Publish first and
    /// report any I/O failure from `install_logged_catalog_image` as an uncertain outcome.
    fn log_catalog_image(&self, buf: &PageBuf) -> Result<Lsn> {
        self.wal.append_buffered(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: PageId::CATALOG,
                image: buf.as_slice().to_vec(),
            },
        )
    }

    /// Report a DDL catalog-install failure that left a reserved-and-published CDC `commit_ts`
    /// with no frame in the live stream.
    ///
    /// `install_logged_catalog_image` is an *uncertain* outcome: the WAL record is already
    /// queued, so recovery may or may not install the DDL. Speculatively appending the frame
    /// would therefore publish a DDL event that may never have happened. Instead the logical
    /// stream is marked degraded naming the DDL `commit_ts`, which (because a degraded log
    /// refuses later appends and `checkpoint()` will not truncate `wal.log` while the
    /// degradation is retryable) turns the former silent drop into a fail-safe gap that a reopen
    /// re-projects from the `LogicalDdl` record. The install error is returned unchanged.
    fn degrade_cdc_for_failed_ddl_install(
        &self,
        pending_ddl: Option<&PendingDdlFrame<'_>>,
        err: Error,
    ) -> Error {
        if let Some(PendingDdlFrame { ddl_ts, .. }) = pending_ddl {
            self.cdc.mark_degraded(CdcDegradation {
                reason: format!(
                    "DDL catalog install failed after publishing CDC commit_ts {ddl_ts}: {err}"
                ),
                at_commit_ts: *ddl_ts,
                retryable: matches!(err, Error::Io(_)),
            });
        }
        err
    }

    /// Install a logged catalog image into the buffer pool and make its frame durable. Any
    /// error here is an *uncertain* outcome: the image is already in the log, so recovery may
    /// still install it and the caller must keep its publication.
    fn install_logged_catalog_image(&self, buf: PageBuf, lsn: Lsn) -> Result<()> {
        self.install_catalog_page(buf, lsn)?;
        self.wal.flush_up_to(lsn)
    }

    fn install_catalog_page(&self, mut buf: PageBuf, lsn: Lsn) -> Result<()> {
        buf.with_mut(|b| {
            PageHeader::write_lsn(b, lsn);
            stamp_page_checksum(b);
        });
        self.bp.replace_page(PageId::CATALOG, buf, lsn)
    }

    /// Begin a Snapshot Isolation read/write transaction borrowed from `&self`.
    pub fn begin_txn(&self) -> Transaction<'_> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        Transaction {
            db: self,
            inner: TxnState::new(snapshot, self.records_deltas()),
        }
    }

    /// Begin an owned Snapshot Isolation read/write transaction holding `Arc<Database>`.
    pub fn begin_owned_txn(self: &Arc<Self>) -> OwnedTransaction {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        OwnedTransaction {
            db: Arc::clone(self),
            inner: TxnState::new(snapshot, self.records_deltas()),
        }
    }

    /// Vacuum dead MVCC versions, compact fragmented PAX leaf pages, stamp committed hint bits,
    /// and prune dead secondary index entries for a table.
    pub fn vacuum(&self, table_id: TableId) -> Result<VacuumStats> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        let mut stats =
            vacuum_table_with_sweeper(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;

        for index in self.table_index_handles(table_id) {
            // Survey the whole index without excluding writers: one clustered point lookup per
            // physical entry is far too much work to hold an exclusive lock for (measured at
            // ~880 ms over 300k entries, which stalled an indexed INSERT for 601 ms when the
            // exclusion covered the survey).
            let leaves = collect_index_leaf_pages(&self.bp, &index)?;
            let mut candidates = Vec::new();
            for leaf_id in leaves {
                let entries = snapshot_index_leaf_entries(&self.bp, &index, leaf_id)?;
                for entry in entries {
                    let rid = decode_entry_row_id(&entry)?;
                    let prefix = strip_row_id(&entry);
                    if !row_has_live_key(&self.bp, &handle, rid, &index.def.column_indices, prefix)?
                    {
                        candidates.push(entry);
                    }
                }
            }

            // The survey's answers are only hints: a writer may have revived any of these keys
            // while it ran. Re-decide and prune inside the exclusion, in bounded batches so a
            // large vacuum cannot stall indexed writers for the whole prune either. Each batch
            // re-checks and prunes under one acquisition, which is what makes the decision and
            // the deletion atomic with respect to indexed base mutation.
            const PRUNE_BATCH: usize = 256;
            for batch in candidates.chunks(PRUNE_BATCH) {
                let mut dead_keys = Vec::with_capacity(batch.len());
                let maintenance = handle.index_maintenance_lock.write().unwrap();
                for entry in batch {
                    let rid = decode_entry_row_id(entry)?;
                    let prefix = strip_row_id(entry);
                    if !row_has_live_key(&self.bp, &handle, rid, &index.def.column_indices, prefix)?
                    {
                        dead_keys.push(entry.clone());
                    }
                }
                #[cfg(test)]
                {
                    let hook = self.test_vacuum_prune_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                stats.index_entries_reclaimed += prune_index_entries(&self.bp, &index, &dead_keys)?;
                drop(maintenance);
                // `RwLock` favours queued writers, so without an explicit hand-off a long run
                // of batches can keep an indexed writer waiting across many of them.
                std::thread::yield_now();
            }
        }

        Ok(stats)
    }

    /// Synchronously stamp `xmin_committed_hint` and `max_commit_ts` across all PAX leaf pages
    /// of `table_id` without writing WAL records.
    pub fn sweep_hints(&self, table_id: TableId) -> Result<HintSweepResult> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        sweep_table_hints(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))
    }

    /// Synchronously stamp `xmin_committed_hint` and `max_commit_ts` across all tables.
    pub fn sweep_all_hints(&self) -> Result<HintSweepResult> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handles: Vec<Arc<TableHandle>> = self
            .catalog
            .read()
            .unwrap()
            .tables_by_id
            .values()
            .cloned()
            .collect();
        let mut total = HintSweepResult::default();
        for handle in handles {
            let res =
                sweep_table_hints(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;
            total.pages_scanned += res.pages_scanned;
            total.pages_hinted += res.pages_hinted;
            total.slots_hinted += res.slots_hinted;
        }
        Ok(total)
    }

    /// Flush dirty pages to `data.pax`, record a durable WAL `Checkpoint`, update `MetaPage`,
    /// and truncate old WAL frames when no active transactions are in-flight.
    pub fn checkpoint(&self) -> Result<Lsn> {
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        {
            let catalog = self.catalog.read().unwrap();
            if let Some(table_id) = catalog.incomplete_drop {
                return Err(Error::RecoveryRequired(table_id));
            }
            for table in catalog.tables_by_id.values() {
                table.ensure_structure_ready()?;
            }
            for index in catalog.indexes_by_id.values() {
                index.ensure_structure_ready()?;
            }
        }
        // Flush & fsync logical CDC segments + manifest BEFORE truncating `wal.log` so
        // crash recovery never loses logical frames covered by a truncated WAL prefix.
        let cdc_flushed_commit_ts = self.cdc.flush_and_sync()?;
        self.persist_catalog()?;
        self.wal.flush_sync()?;
        self.bp.flush_all()?;

        let (next_txn_id, next_commit_ts, committed_txns, aborted_txns) =
            self.txn_mgr.checkpoint_snapshot();
        let oldest_active = self.txn_mgr.oldest_active_read_ts();
        let no_active_txns = oldest_active >= next_commit_ts;

        let approx_lsn = Lsn(self.wal.current_lsn().0 + 1);
        let ck_record = WalRecord::Checkpoint {
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            cdc_flushed_commit_ts,
            committed_txns,
            aborted_txns,
        };

        let (next_page_id, free_list_head) = self.disk.alloc_state();
        let (next_table_id, next_index_id, next_view_id) = {
            let cat = self.catalog.read().unwrap();
            (cat.next_table_id, cat.next_index_id, cat.next_view_id)
        };
        let meta = MetaPageData {
            page_size: self.config.page_size as u32,
            next_page_id,
            free_list_head,
            catalog_page_id: PageId::CATALOG,
            next_table_id,
            next_index_id,
            next_view_id,
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            cdc_flushed_commit_ts,
            lsn: Lsn(approx_lsn.0 + 1),
        };
        let mut meta_buf = PageBuf::new(self.config.page_size);
        meta_buf.with_mut(|b| meta.write_to(b));
        let image = meta_buf.to_vec();

        // A *retryable* CDC degradation means part of the WAL logical tail was not projected
        // into `<db_dir>/cdc/` and is still recoverable only from `wal.log`. Truncating the WAL
        // here would turn that transient failure into a permanent CDC gap, so take the
        // non-truncating checkpoint branch until a reopen heals it. The trade-off is that
        // `wal.log` keeps growing while retryably degraded; the condition is observable through
        // `CdcStats::degraded` / `CdcStats::degraded_retryable`. A permanent (non-retryable)
        // degradation is an already-acknowledged gap, so it must not block truncation.
        let cdc_retryably_degraded = self.cdc.degradation().is_some_and(|d| d.retryable);
        let ck_lsn = if no_active_txns && !cdc_retryably_degraded {
            self.wal.reset_with_checkpoint(ck_record, image)?
        } else {
            let lsn = self.wal.append(TxnId::NONE, ck_record)?;
            self.wal.append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: PageId::META,
                    image,
                },
            )?;
            self.wal.flush_sync()?;
            lsn
        };

        self.disk
            .write_page_prechecksummed(PageId::META, &meta_buf)?;
        self.disk.sync()?;

        Ok(ck_lsn)
    }

    /// Execute the 3-stage group commit pipeline (Option A WAL-to-CDC atomicity):
    /// 1. Stage 1 (`commit_assign_lock`): reserve monotonic `commit_ts` and atomically *buffer*
    ///    `LogicalDeltaChunk`(s) + `TxnCommit` via `wal.buffer_batch_with_tail`. No I/O and no
    ///    payload copying happen under the lock.
    /// 2. Stage 2 (unlocked when group commit is enabled): single durable WAL `fdatasync` epoch.
    /// 3. Stage 3 (`commit_publish_state`): publish `Committed`, append committed frame to
    ///    `CdcLog`, and apply synchronous DBSP views in strict `commit_ts` order.
    fn execute_commit_stages(
        &self,
        txn_id: TxnId,
        serialize_sync: bool,
        wal_delta_chunks: &[WalRecord],
        cdc_frame_payload: Option<CdcFrameRef<'_>>,
        finished: &mut bool,
        apply_views: impl FnOnce(u64, TxnId) -> RetiredViewResources,
    ) -> Result<CommitStagesOk> {
        let mut assign_guard = Some(self.commit_assign_lock.lock().unwrap());
        let commit_ts = self.txn_mgr.reserve_commit_ts(txn_id)?;
        let mut slot_guard = CommitSlotGuard {
            db: self,
            txn_id,
            commit_ts,
            resolved: false,
        };
        let durability = catch_unwind(AssertUnwindSafe(|| {
            let commit_rec = WalRecord::TxnCommit { txn_id, commit_ts };
            // Buffer-only, by reference: encoding borrows the pre-encoded
            // `LogicalDeltaChunk` payloads instead of deep-cloning them into a temporary
            // `Vec<WalRecord>`, and performs no I/O. An empty `wal_delta_chunks` degenerates to
            // "buffer the `TxnCommit` alone" with no allocation at all, so the former fast path
            // is preserved rather than regressed (F-018).
            let (lsn, spill_target) =
                self.wal
                    .buffer_batch_with_tail(txn_id, wal_delta_chunks, commit_rec)?;
            if !serialize_sync {
                drop(assign_guard.take());
            }
            // Both the auto-spill `write(2)` and the durability flush happen *after*
            // `commit_assign_lock` is released, so Stage 1's hold time is a few `memcpy`s and
            // stays in the nanosecond range no matter how large the transaction is. When
            // `serialize_sync` is set the guard is deliberately held through Stage 2, exactly as
            // before.
            if let Some(target) = spill_target {
                self.wal.flush_write_only(target)?;
            }
            self.wal.flush_up_to(lsn)?;
            Ok(lsn)
        }));
        let (error, panic) = match durability {
            Ok(Ok(lsn)) => {
                // Both outcomes travel back to `TxnState::commit` instead of short-circuiting
                // here: a Stage 3 CDC failure must not bypass the caller's `finished`
                // bookkeeping (clearing `pending_deltas` and enqueuing the hint sweeper) for a
                // transaction that is already committed, durable and published.
                #[cfg(test)]
                {
                    let hook = self.test_before_publish_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook(commit_ts);
                    }
                }
                let (view_outcome, cdc_outcome) =
                    slot_guard.finish_ok(lsn, cdc_frame_payload, finished, apply_views);
                return Ok(CommitStagesOk {
                    commit_ts,
                    view_outcome,
                    cdc_outcome,
                });
            }
            Ok(Err(err)) => (err, None),
            Err(payload) => (
                std::io::Error::other("WAL commit I/O unwound").into(),
                Some(payload),
            ),
        };
        drop(assign_guard);
        drop(apply_views);
        let error = slot_guard.finish_failed_commit(error, finished);
        if !*finished && let Some(payload) = panic {
            // Cancellation is durable. Resume the panic after the caller has
            // released the outer guards, so transaction Drop can safely undo.
            return Ok(CommitStagesOk {
                commit_ts,
                view_outcome: Err(payload),
                cdc_outcome: Ok(()),
            });
        }
        Err(error)
    }
}

impl CircuitCatalog for Database {
    fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema> {
        self.table_schema(table_id)
    }

    fn lookup_view_info(&self, view_name: &str) -> Option<ViewLookupInfo> {
        let view = self.views.get_view(view_name)?;
        Some(ViewLookupInfo {
            view_id: view.view_id(),
            registration_id: view.registration_id(),
            refresh_mode: view.refresh_mode(),
            output_schema: Arc::clone(view.output_schema()),
        })
    }
}

/// Return the remapped upstream root and the columns for reference-specific projections.
fn inline_single_view_scan(
    dst: &mut PlanGraph,
    up_graph: &PlanGraph,
) -> Result<(NodeId, Vec<ColId>)> {
    let mut col_map: BTreeMap<ColId, ColId> = BTreeMap::new();
    for (idx, ci) in up_graph.cols.iter().enumerate() {
        let mapped = dst.mint_col(ci.name.clone(), ci.data_type, ci.nullable);
        col_map.insert(ColId(idx as u32), mapped);
    }
    let map_col = |c: ColId| -> ColId { col_map.get(&c).copied().unwrap_or(c) };

    let mut node_map: BTreeMap<NodeId, NodeId> = BTreeMap::new();
    let up_topo = up_graph.topological_order()?;
    for up_nid in up_topo {
        let cloned = match up_graph.node(up_nid) {
            RelNode::Scan {
                table_id,
                table_name,
                schema_version,
                cols,
                row_id_range,
                pushed_filters,
                index_hint,
            } => RelNode::Scan {
                table_id: *table_id,
                table_name: table_name.clone(),
                schema_version: *schema_version,
                cols: cols.iter().map(|&(r, c)| (r, map_col(c))).collect(),
                row_id_range: row_id_range.as_ref().map(|b| {
                    Box::new(MirRowIdBounds {
                        lower: b
                            .lower
                            .as_ref()
                            .map(|(e, inc)| (e.remap_cols(&col_map), *inc)),
                        upper: b
                            .upper
                            .as_ref()
                            .map(|(e, inc)| (e.remap_cols(&col_map), *inc)),
                    })
                }),
                pushed_filters: pushed_filters
                    .iter()
                    .map(|f| f.remap_cols(&col_map))
                    .collect(),
                index_hint: index_hint.as_ref().map(|h| {
                    Box::new(IndexAccessPath {
                        index_id: h.index_id,
                        index_name: h.index_name.clone(),
                        is_unique: h.is_unique,
                        key_col_types: h.key_col_types.clone(),
                        eq_prefix: h.eq_prefix.iter().map(|e| e.remap_cols(&col_map)).collect(),
                        range_lower: h
                            .range_lower
                            .as_ref()
                            .map(|(e, inc)| (e.remap_cols(&col_map), *inc)),
                        range_upper: h
                            .range_upper
                            .as_ref()
                            .map(|(e, inc)| (e.remap_cols(&col_map), *inc)),
                        cost: h.cost,
                    })
                }),
            },
            RelNode::ViewScan {
                view_name,
                registration_id,
                cols,
            } => RelNode::ViewScan {
                view_name: view_name.clone(),
                registration_id: *registration_id,
                cols: cols.iter().map(|&(pos, c)| (pos, map_col(c))).collect(),
            },
            RelNode::Values { cols, rows } => RelNode::Values {
                cols: cols.iter().map(|&c| map_col(c)).collect(),
                rows: rows
                    .iter()
                    .map(|row| row.iter().map(|e| e.remap_cols(&col_map)).collect())
                    .collect(),
            },
            RelNode::Empty { cols } => RelNode::Empty {
                cols: cols.iter().map(|&c| map_col(c)).collect(),
            },
            RelNode::Filter { input, predicates } => RelNode::Filter {
                input: node_map[input],
                predicates: predicates.iter().map(|p| p.remap_cols(&col_map)).collect(),
            },
            RelNode::Project { input, exprs } => RelNode::Project {
                input: node_map[input],
                exprs: exprs
                    .iter()
                    .map(|(c, e)| (map_col(*c), e.remap_cols(&col_map)))
                    .collect(),
            },
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => RelNode::UnionAll {
                inputs: inputs.iter().map(|n| node_map[n]).collect(),
                output_cols: output_cols.iter().map(|&c| map_col(c)).collect(),
            },
            RelNode::Negate { input } => RelNode::Negate {
                input: node_map[input],
            },
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
            } => RelNode::Join {
                left: node_map[left],
                right: node_map[right],
                kind: *kind,
                mark_col: mark_col.map(&map_col),
                eq_keys: eq_keys
                    .iter()
                    .map(|k| JoinEqKey {
                        left: k.left.remap_cols(&col_map),
                        right: k.right.remap_cols(&col_map),
                        null_safe: k.null_safe,
                    })
                    .collect(),
                residual: residual.iter().map(|r| r.remap_cols(&col_map)).collect(),
            },
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => RelNode::Aggregate {
                input: node_map[input],
                group_by: group_by.iter().map(|&c| map_col(c)).collect(),
                aggs: aggs
                    .iter()
                    .map(|(c, a)| (map_col(*c), a.remap_cols(&col_map)))
                    .collect(),
            },
            RelNode::Distinct { input } => RelNode::Distinct {
                input: node_map[input],
            },
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => RelNode::Window {
                input: node_map[input],
                partition_by: partition_by
                    .iter()
                    .map(|e| e.remap_cols(&col_map))
                    .collect(),
                order_by: order_by.iter().map(|o| o.remap_cols(&col_map)).collect(),
                funcs: funcs
                    .iter()
                    .map(|(c, w)| (map_col(*c), w.remap_cols(&col_map)))
                    .collect(),
            },
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => RelNode::TopK {
                input: node_map[input],
                order_by: order_by.iter().map(|o| o.remap_cols(&col_map)).collect(),
                limit: limit.as_ref().map(|e| e.remap_cols(&col_map)),
                offset: offset.as_ref().map(|e| e.remap_cols(&col_map)),
            },
            RelNode::Apply {
                outer,
                inner,
                kind,
                correlated_cols,
            } => RelNode::Apply {
                outer: node_map[outer],
                inner: node_map[inner],
                kind: match kind {
                    ApplyKind::Semi => ApplyKind::Semi,
                    ApplyKind::Anti => ApplyKind::Anti,
                    ApplyKind::Left => ApplyKind::Left,
                    ApplyKind::Single { out_col } => ApplyKind::Single {
                        out_col: map_col(*out_col),
                    },
                    ApplyKind::Mark {
                        out_col,
                        is_in,
                        predicate,
                    } => ApplyKind::Mark {
                        out_col: map_col(*out_col),
                        is_in: *is_in,
                        predicate: predicate.as_ref().map(|p| p.remap_cols(&col_map)),
                    },
                },
                correlated_cols: correlated_cols.iter().map(|&c| map_col(c)).collect(),
            },
        };
        let new_nid = dst.add_node(cloned);
        node_map.insert(up_nid, new_nid);
    }

    Ok((
        node_map[&up_graph.root],
        up_graph.output_cols.iter().copied().map(map_col).collect(),
    ))
}

/// What the 3-stage commit pipeline reports once the WAL commit itself did not fail outright.
///
/// Both failure channels are data rather than `?`-propagated errors so `TxnState::commit` can
/// finish its bookkeeping first and keep the existing panic-resume ordering.
struct CommitStagesOk {
    commit_ts: u64,
    /// `Err` carries a panic payload (from applying prepared DBSP views, or from a durable
    /// cancellation) that the caller resumes after releasing its outer guards.
    view_outcome: std::thread::Result<()>,
    /// `Err` when Stage 3 could not append the logical CDC frame. The transaction *is*
    /// committed; the caller reports `Error::CommittedWithDegradedCdc` after its bookkeeping.
    cdc_outcome: Result<()>,
}

struct CommitSlotGuard<'a> {
    db: &'a Database,
    txn_id: TxnId,
    commit_ts: u64,
    resolved: bool,
}

impl CommitSlotGuard<'_> {
    fn finish_failed_commit(&mut self, commit_error: Error, finished: &mut bool) -> Error {
        // A failed append can leave a buffered commit marker, and a failed sync
        // can leave a replayable one on disk. Persist its cancellation before
        // reporting a definite failure or allowing Drop to undo row versions.
        let cancellation = catch_unwind(AssertUnwindSafe(|| {
            let abort_lsn = self.db.wal.append_buffered(
                self.txn_id,
                WalRecord::TxnAbort {
                    txn_id: self.txn_id,
                },
            )?;
            self.db.wal.sync_up_to(abort_lsn)
        }))
        .unwrap_or_else(|_| Err(std::io::Error::other("WAL cancellation I/O unwound").into()));
        self.finish_err();
        match cancellation {
            Ok(()) => {
                self.db.txn_mgr.mark_aborted(self.txn_id);
                commit_error
            }
            Err(abort_error) => {
                // Keep the unresolved transaction out of live snapshots and leave its
                // row versions intact for recovery. Drop must not physically undo them.
                *finished = true;
                Error::CommitOutcomeUnknown {
                    txn_id: self.txn_id,
                    commit_error: Box::new(commit_error),
                    abort_error: Box::new(abort_error),
                }
            }
        }
    }

    /// Stage 3's logical CDC append.
    ///
    /// Factored out of [`CommitSlotGuard::finish_ok`] purely so it can run inside that
    /// function's `catch_unwind` (F-021) without nesting the `#[cfg(test)]` hook inside a
    /// closure inside a `match`. The behaviour is unchanged.
    fn append_stage3_cdc_frame(&self, cdc_frame_payload: Option<CdcFrameRef<'_>>) -> Result<()> {
        let Some(CdcFrameRef {
            payload: frame_payload,
            ticket,
        }) = cdc_frame_payload
        else {
            self.db.cdc.note_empty_commit(self.commit_ts);
            return Ok(());
        };
        #[cfg(test)]
        let should_append = {
            let hook = self.db.test_before_cdc_append_hook.lock().unwrap().take();
            match hook {
                Some(f) => f(self.commit_ts),
                None => Ok(true),
            }
        };
        #[cfg(not(test))]
        let should_append: Result<bool> = Ok(true);

        match should_append {
            Ok(true) => self.db.cdc.append_committed_ticketed(
                self.commit_ts,
                self.txn_id,
                frame_payload,
                ticket,
            ),
            // A skipped append models a crash *before* Stage 3 wrote anything, so the log
            // stays healthy and the reopen's WAL-tail projection restores the frame.
            Ok(false) => Ok(()),
            #[cfg(test)]
            Err(err) => {
                self.db.cdc.record_append_failure(self.commit_ts, &err);
                Err(err)
            }
            #[cfg(not(test))]
            Err(err) => Err(err),
        }
    }

    fn finish_ok(
        &mut self,
        lsn: Lsn,
        cdc_frame_payload: Option<CdcFrameRef<'_>>,
        finished: &mut bool,
        apply_views: impl FnOnce(u64, TxnId) -> RetiredViewResources,
    ) -> (std::thread::Result<()>, Result<()>) {
        let mut pub_st = self.db.lock_commit_publish_state();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.wait_commit_publish(pub_st);
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);

        // Publication and the Stage 3 CDC append run under `catch_unwind` for exactly the
        // reason the view apply below always has (F-021). A panic escaping from here while
        // `commit_publish_state` was held poisoned the sequencer -- so every later `commit()`
        // panicked at `.lock().unwrap()` -- and left this slot unresolved, so every other
        // committer waited on `commit_publish_cv` forever. The payload is carried out instead
        // and resumed by `TxnState::commit` once it has released its outer guards, which is the
        // contract that was already in place for a view-apply panic.
        let mut cdc_outcome: Result<()> = Ok(());
        let publish_outcome = catch_unwind(AssertUnwindSafe(|| {
            self.db
                .txn_mgr
                .publish_commit(self.txn_id, self.commit_ts, lsn);
            // The WAL and MVCC outcome are committed. Transaction Drop must never undo
            // the base rows if applying an already prepared view panics or CDC append errors.
            // This stays at exactly this point -- immediately after publication, before the CDC
            // append -- so a Stage 3 CDC failure can never undo rows that are already committed
            // and published.
            *finished = true;
            cdc_outcome = self.append_stage3_cdc_frame(cdc_frame_payload);
        }));

        // A panic between publication and a *confirmed* CDC append leaves this `commit_ts`'s
        // frame unconfirmed, so the log has to be degraded here for the same reason
        // `CdcLog::append_committed` degrades on an error (F-002): otherwise the next commit
        // appends `commit_ts + 1` cleanly, `last_commit_ts` advances past the hole, and the
        // reopen's WAL-tail projection -- which only projects `commit_ts > cdc_last_ts` -- can
        // never refill it. `retryable: false`, because a panic is a permanent defect rather
        // than a transient `Error::Io`. This must run *before* `next_publish_ts` advances
        // below, or a waiting committer could append past the gap first.
        if publish_outcome.is_err() && *finished && cdc_frame_payload.is_some() {
            self.db.cdc.mark_degraded(CdcDegradation {
                reason: format!(
                    "Stage 3 CDC append panicked at commit_ts {}; the frame was never confirmed",
                    self.commit_ts
                ),
                at_commit_ts: self.commit_ts,
                retryable: false,
            });
        }

        // Keep publication ordered until apply returns or unwinds, then move the
        // sequencer forward before the caller resumes the panic outside its locks.
        //
        // The apply is skipped only when *publication itself* unwound (`*finished` is still
        // false): the commit is not visible, so pushing its deltas into the DBSP views would
        // publish rows no snapshot can see. After a CDC panic the transaction *is* published,
        // so the views must still be applied or they would silently lag the base tables.
        let (view_outcome, retired_views) = if *finished {
            match catch_unwind(AssertUnwindSafe(|| {
                #[cfg(test)]
                {
                    let hook = self.db.test_apply_views_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                #[cfg(test)]
                let _probe = {
                    self.db
                        .test_stage3_view_applies
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    crate::test_alloc::Probe::start(&self.db.test_stage3_view_allocs)
                };
                apply_views(self.commit_ts, self.txn_id)
            })) {
                Ok(retired) => (Ok(()), Some(retired)),
                Err(payload) => (Err(payload), None),
            }
        } else {
            drop(apply_views);
            (Ok(()), None)
        };
        // Monotonic rather than a bare `= self.commit_ts + 1`. The wait loop above already
        // establishes `next_publish_ts >= self.commit_ts`, so the `debug_assert_eq!` is really
        // checking `==`; keep it as the invariant's statement, but never let a release build
        // move the sequencer *backwards* if it is ever violated. A backwards move re-opens a
        // slot another committer has already resolved, which double-publishes a `commit_ts` or
        // parks every waiter on the condvar -- a silent corruption strictly worse than the
        // stale-but-monotonic cursor `max` leaves. A checked error here is not an option: the
        // transaction is already committed, durable and published by this point, so failing
        // would invent a new way for a correct commit to be reported as broken.
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(self.commit_ts + 1);
        self.db.advance_published_frontier(pub_st.next_publish_ts);
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
        // Release `commit_publish_state` BEFORE dropping retired spine runs/files so unlink I/O
        // and deallocation never execute under the publication lock (HTAP Stage-3 safety).
        drop(pub_st);
        drop(retired_views);

        // One panic payload travels back, through the channel the caller already resumes. The
        // publish/CDC payload wins over a view-apply payload: it is the earlier panic and hence
        // the likelier root cause.
        let view_outcome = match publish_outcome {
            Err(payload) => Err(payload),
            Ok(()) => view_outcome,
        };
        (view_outcome, cdc_outcome)
    }

    fn finish_err(&mut self) {
        if self.resolved {
            return;
        }
        let mut pub_st = self.db.lock_commit_publish_state();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.wait_commit_publish(pub_st);
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);
        self.db
            .txn_mgr
            .abort_committing(self.txn_id, self.commit_ts);
        // Monotonic for the same reason as in `finish_ok`; see the comment there.
        pub_st.next_publish_ts = pub_st.next_publish_ts.max(self.commit_ts + 1);
        self.db.advance_published_frontier(pub_st.next_publish_ts);
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
    }
}

impl Drop for CommitSlotGuard<'_> {
    fn drop(&mut self) {
        if !self.resolved {
            self.finish_err();
        }
    }
}

/// The effective per-transaction `.clog` frame payload ceiling: the configured
/// `cdc.max_txn_frame_bytes`, never above the hard segment-level `MAX_FRAME_PAYLOAD_LEN`.
fn effective_cdc_frame_limit(cdc: &CdcConfig) -> usize {
    cdc.max_txn_frame_bytes.clamp(1, MAX_FRAME_PAYLOAD_LEN)
}

/// Approximate in-memory footprint of one buffered logical delta row.
///
/// Only used to bound `TxnState::pending_deltas` (see `CdcConfig::max_txn_delta_bytes`), so an
/// estimate is enough: the inline `Value` enum storage for the whole row plus the heap payload
/// of the variable-length variants, which is what actually makes a row large. The `Vec<Value>`'s
/// own header and any spare capacity are ignored -- they are a constant per row that the row
/// cap already bounds.
fn estimate_delta_row_bytes(values: &[Value]) -> usize {
    let mut total = std::mem::size_of_val(values);
    for value in values {
        total += match value {
            Value::VarChar(s) => s.len(),
            Value::VarBytes(b) => b.len(),
            _ => 0,
        };
    }
    total
}

/// Reject a packed CDC frame that could never be appended to a `.clog` segment.
///
/// Both the commit path and `Database::open`'s WAL-tail projection apply this identical ceiling,
/// so a transaction that is rejected pre-commit can never later be rebuilt from the WAL.
fn check_cdc_frame_fits(cdc: &CdcConfig, frame_len: usize) -> Result<()> {
    let limit = effective_cdc_frame_limit(cdc);
    if frame_len > limit {
        return Err(Error::Unsupported(format!(
            "transaction CDC frame is {frame_len} bytes, which exceeds the \
             {limit} byte per-transaction limit (cdc.max_txn_frame_bytes); \
             split the transaction into smaller commits"
        )));
    }
    Ok(())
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

/// Descend to the rightmost leaf of a B+ tree to recover the highest existing `RowId`.
fn find_max_row_id_in_tree(bp: &BufferPool, root: PageId) -> Result<u64> {
    let mut cur = root;
    loop {
        let guard = bp.fetch_read(cur)?;
        let hdr = PageHeader::read_from(&guard, Some(cur))?;
        match hdr.page_type {
            PageType::PaxLeaf => {
                let leaf = PaxLeafRef::new(&guard)?;
                let occ = leaf.occupancy_bitmap();
                let rids = leaf.row_ids();
                let cap = leaf.slot_capacity();
                let mut mx = 0u64;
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
                let next = internal.find_child(RowId(u64::MAX));
                drop(guard);
                cur = next;
            }
            _ => return Ok(0),
        }
    }
}

struct TxnState {
    snapshot: Snapshot,
    finished: bool,
    written_rows: HashSet<(TableId, RowId)>,
    // Advisory commit candidates: a concurrent split may migrate our rows to a
    // sibling. Periodic resident sweeps recover those leaves after we commit.
    written_leaf_pages: HashSet<PageId>,
    inserted_rows: HashSet<(TableId, RowId)>,
    written_index_entries: Vec<(IndexId, TableId, RowId, Vec<u8>)>,
    pending_deltas: HashMap<TableId, Vec<(Vec<Value>, Weight)>>,
    /// Latched once from `Database::delta_recording_armed` when this transaction began: whether
    /// `pending_deltas` is populated at all. Deliberately *not* re-read per mutation -- a
    /// partially recorded buffer would be a silently wrong Z-set, which is worse than either
    /// recording everything or recording nothing.
    record_deltas: bool,
    /// Set when a mutation actually skipped buffering its delta because `record_deltas` is
    /// `false`. `commit` fails closed on it if a consumer appeared in the meantime.
    dropped_deltas: bool,
    /// Logical delta rows produced by this transaction, counted whether or not they were
    /// buffered. Bounded by `cdc.max_txn_delta_rows` while recording, and used by
    /// `OwnedTransaction::write_statement` to detect a partially applied statement.
    delta_rows: usize,
    /// Approximate in-memory footprint of `pending_deltas`, bounded by
    /// `cdc.max_txn_delta_bytes`. Only accumulated while recording.
    delta_bytes: usize,
    abort_only: bool,
}

impl TxnState {
    fn new(snapshot: Snapshot, record_deltas: bool) -> Self {
        Self {
            snapshot,
            finished: false,
            written_rows: HashSet::new(),
            written_leaf_pages: HashSet::new(),
            inserted_rows: HashSet::new(),
            written_index_entries: Vec::new(),
            pending_deltas: HashMap::new(),
            record_deltas,
            dropped_deltas: false,
            delta_rows: 0,
            delta_bytes: 0,
            abort_only: false,
        }
    }

    /// Buffer one logical Z-set delta row for `table_id`, or record that it was deliberately
    /// dropped because nothing could consume it.
    ///
    /// The single accounting point for `cdc.max_txn_delta_rows` / `cdc.max_txn_delta_bytes`. A
    /// breach fails the mutation that caused it -- pre-commit, so nothing is durable and nothing
    /// is published -- and marks the transaction abort-only: an `UPDATE` pushes a retraction and
    /// an insertion, so a half-pushed pair must never be allowed to reach `commit`.
    fn push_delta(
        &mut self,
        db: &Database,
        table_id: TableId,
        values: Vec<Value>,
        weight: Weight,
    ) -> Result<()> {
        self.delta_rows += 1;
        if !self.record_deltas {
            // Nothing can consume logical deltas for this transaction, so the buffer (a full
            // second copy of every mutated row) is pure overhead. `commit` re-checks the live
            // predicates and fails closed if a consumer appeared since this transaction began.
            //
            // The *materialisation* of `old_values`/`new_values` still happens inside
            // `btree::{update_row, delete_row}`; skipping that would change those signatures,
            // which is outside this fix.
            self.dropped_deltas = true;
            return Ok(());
        }
        let max_rows = db.config.cdc.max_txn_delta_rows;
        if max_rows != 0 && self.delta_rows > max_rows {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered {} logical delta rows, which exceeds the {max_rows} row \
                 per-transaction limit (cdc.max_txn_delta_rows); split the transaction \
                 into smaller commits",
                self.delta_rows
            )));
        }
        let max_bytes = db.config.cdc.max_txn_delta_bytes;
        let bytes = self.delta_bytes + estimate_delta_row_bytes(&values);
        if max_bytes != 0 && bytes > max_bytes {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered ~{bytes} bytes of logical deltas, which exceeds the \
                 {max_bytes} byte per-transaction limit (cdc.max_txn_delta_bytes); split \
                 the transaction into smaller commits"
            )));
        }
        self.delta_bytes = bytes;
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((values, weight));
        Ok(())
    }

    fn ensure_active(&self) -> Result<()> {
        if self.finished {
            Err(Error::TxnNotActive(self.snapshot.own_txn_id))
        } else if self.abort_only {
            Err(Error::TxnNeedsAbort(self.snapshot.own_txn_id))
        } else {
            Ok(())
        }
    }

    fn write_row<T>(
        &mut self,
        db: &Database,
        table: &TableHandle,
        row_id: RowId,
        write: impl FnOnce(&Database, &Snapshot) -> Result<T>,
    ) -> Result<T> {
        self.written_rows.insert((table.table_id, row_id));
        let result = write(db, &self.snapshot);
        if matches!(&result, Err(err) if !matches!(
            err, Error::WriteConflict { .. }
                | Error::InvalidSchema(_)
                | Error::TypeMismatch { .. }
                | Error::NotNullViolation { .. }
                | Error::UniqueViolation { .. }
                | Error::IndexKeyTooLarge { .. }
        )) {
            self.abort_only = true;
        }
        result
    }

    /// Check whether `prefix` conflicts with any visible or concurrent row in unique `index`.
    /// Returns `Ok(Some(row_id))` on visible conflict, `Err(WriteConflict)` on concurrent conflict,
    /// or `Ok(None)` if clear.
    fn check_unique_prefix(
        &self,
        db: &Database,
        table: &TableHandle,
        index: &IndexHandle,
        prefix: &[u8],
        exclude_row_id: Option<RowId>,
    ) -> Result<Option<RowId>> {
        let candidates = index_lookup_prefix(&db.bp, index, prefix)?;
        let mut concurrent: Option<(RowId, TxnId)> = None;
        let mut seen = HashSet::new();
        for rid in candidates {
            if Some(rid) == exclude_row_id || !seen.insert(rid) {
                continue;
            }
            match check_row_unique_conflict(
                &db.bp,
                &db.txn_mgr,
                table,
                rid,
                &index.def.column_indices,
                prefix,
                &self.snapshot,
            )? {
                UniqueCheckOutcome::VisibleConflict(conflict_rid) => {
                    return Ok(Some(conflict_rid));
                }
                UniqueCheckOutcome::ConcurrentConflict { row_id, holder } => {
                    concurrent = Some((row_id, holder));
                }
                UniqueCheckOutcome::NoConflict => {}
            }
        }
        if let Some((row_id, holder)) = concurrent {
            return Err(Error::WriteConflict {
                row_id: row_id.0,
                holder,
            });
        }
        Ok(None)
    }

    fn insert(&mut self, db: &Database, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let schema = handle.schema_snapshot();
        schema.validate_row(&values)?;

        let indexes = db.table_index_handles(table_id);
        let row_id = handle.allocate_row_id();
        let page_size = db.config.page_size;

        // Pre-encode all index entries cleanly before any storage mutation.
        let mut prepared_entries = Vec::with_capacity(indexes.len());
        let mut has_unique = false;
        for idx in &indexes {
            if idx.def.unique {
                has_unique = true;
            }
            let entry =
                encode_row_index_entry(&values, &idx.def.column_indices, row_id, page_size)?;
            let has_null = row_key_has_null(&values, &idx.def.column_indices);
            prepared_entries.push((Arc::clone(idx), entry, has_null));
        }

        // Hold the table's index maintenance exclusion across uniqueness validation, the base
        // write and the secondary insertions, so `VACUUM` cannot decide an entry is dead and
        // then prune it after this row has made it live again.
        let _maintenance =
            (!indexes.is_empty()).then(|| handle.index_maintenance_lock.read().unwrap());
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());
        if has_unique {
            for (idx, entry, has_null) in &prepared_entries {
                if idx.def.unique && !*has_null {
                    let prefix = strip_row_id(entry);
                    if self
                        .check_unique_prefix(db, &handle, idx, prefix, None)?
                        .is_some()
                    {
                        return Err(Error::UniqueViolation {
                            index: idx.def.name.clone(),
                            table: schema.name.clone(),
                        });
                    }
                }
            }
        }

        let inserted_page = self.write_row(db, &handle, row_id, |db, snap| {
            let outcome = insert_row(
                &db.bp,
                &db.txn_mgr,
                &handle,
                row_id,
                &values,
                snap.own_txn_id,
            )?;
            let mut catalog_dirty = outcome.root_changed;
            for (idx, entry, _) in &prepared_entries {
                let idx_out = index_insert(&db.bp, idx, entry)?;
                catalog_dirty |= idx_out.root_changed;
            }
            if catalog_dirty {
                db.persist_catalog()?;
            }
            Ok(outcome.page_id)
        })?;
        self.written_leaf_pages.insert(inserted_page);
        self.inserted_rows.insert((table_id, row_id));
        for (idx, entry, _) in prepared_entries {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        self.push_delta(db, table_id, values, 1)?;
        Ok(row_id)
    }

    fn get_projected(
        &self,
        db: &Database,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        point_get_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            row_id,
            projection,
            &self.snapshot,
            Some(&db.hint_sweeper),
        )
    }

    fn update(
        &mut self,
        db: &Database,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let indexes = db.table_index_handles(table_id);

        if indexes.is_empty() {
            let outcome = self.write_row(db, &handle, row_id, |db, snap| {
                let result = update_row(&db.bp, &db.txn_mgr, &handle, row_id, updates, snap)?;
                if result.as_ref().is_some_and(|update| update.root_changed) {
                    db.persist_catalog()?;
                }
                Ok(result)
            })?;
            let Some(outcome) = outcome else {
                return Ok(false);
            };
            self.written_leaf_pages.insert(outcome.page_id);
            self.push_delta(db, table_id, outcome.old_values, -1)?;
            self.push_delta(db, table_id, outcome.new_values, 1)?;
            return Ok(true);
        }

        let schema = handle.schema_snapshot();
        for &(col_idx, ref val) in updates {
            if col_idx >= schema.columns.len() {
                return Err(Error::InvalidSchema(format!(
                    "column index {col_idx} out of bounds"
                )));
            }
            val.validate_for_column(&schema.columns[col_idx])?;
        }

        // See `Self::insert`: the exclusion spans the old-key read, uniqueness validation,
        // the base update and the secondary insertions for the new key.
        let _maintenance = handle.index_maintenance_lock.read().unwrap();
        let has_unique = indexes.iter().any(|idx| idx.def.unique);
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());

        let Some(existing) = point_get(&db.bp, &db.txn_mgr, &handle, row_id, None, &self.snapshot)?
        else {
            return Ok(false);
        };
        let mut new_vals = existing.values.clone();
        for &(col_idx, ref val) in updates {
            new_vals[col_idx] = val.clone();
        }

        // Only update indexes whose indexed columns actually changed (HOT-like skip).
        let page_size = db.config.page_size;
        let mut changed_indexes = Vec::new();
        for idx in &indexes {
            let old_prefix = encode_row_key_prefix(&existing.values, &idx.def.column_indices);
            let new_prefix = encode_row_key_prefix(&new_vals, &idx.def.column_indices);
            if old_prefix != new_prefix {
                let entry =
                    encode_row_index_entry(&new_vals, &idx.def.column_indices, row_id, page_size)?;
                let has_null = row_key_has_null(&new_vals, &idx.def.column_indices);
                changed_indexes.push((Arc::clone(idx), entry, has_null));
            }
        }

        for (idx, entry, has_null) in &changed_indexes {
            if idx.def.unique && !*has_null {
                let prefix = strip_row_id(entry);
                if self
                    .check_unique_prefix(db, &handle, idx, prefix, Some(row_id))?
                    .is_some()
                {
                    return Err(Error::UniqueViolation {
                        index: idx.def.name.clone(),
                        table: schema.name.clone(),
                    });
                }
            }
        }

        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            let result = update_row(&db.bp, &db.txn_mgr, &handle, row_id, updates, snap)?;
            if let Some(ref upd) = result {
                let mut catalog_dirty = upd.root_changed;
                for (idx, entry, _) in &changed_indexes {
                    let idx_out = index_insert(&db.bp, idx, entry)?;
                    catalog_dirty |= idx_out.root_changed;
                }
                if catalog_dirty {
                    db.persist_catalog()?;
                }
            }
            Ok(result)
        })?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.written_leaf_pages.insert(outcome.page_id);
        for (idx, entry, _) in changed_indexes {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        self.push_delta(db, table_id, outcome.old_values, -1)?;
        self.push_delta(db, table_id, outcome.new_values, 1)?;
        Ok(true)
    }

    /// Marks the row's version deleted without clearing its slot, so the row's indexed
    /// prefixes are unchanged and no `index_maintenance_lock` is needed (see the invariant on
    /// `btree::row_has_live_key`).
    fn delete(&mut self, db: &Database, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            delete_row(&db.bp, &db.txn_mgr, &handle, row_id, snap)
        })?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.push_delta(db, table_id, outcome.old_values, -1)?;
        Ok(true)
    }

    fn pax_cursor<'a>(
        &'a self,
        db: &'a Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'a>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        let schema = handle.schema_snapshot();
        if let Some(columns) = projection
            && let Some(column) = columns
                .iter()
                .find(|&&column| column >= schema.columns.len())
        {
            return Err(Error::InvalidSchema(format!(
                "projection column {column} is out of bounds for table '{}'",
                schema.name
            )));
        }
        Ok(PaxRangeCursor::with_sweeper(
            &db.bp,
            &db.txn_mgr,
            PaxCursorTable::Shared(handle),
            schema,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
        ))
    }

    fn scan_arrow(
        &self,
        db: &Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        scan_arrow_batches_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_arrow_streaming(
        &self,
        db: &Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        max_rows: Option<usize>,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        scan_arrow_batches_streaming_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
            max_rows,
            on_batch,
        )
    }

    fn index_scan_range(
        &self,
        db: &Database,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let index = db.get_index_handle(index_id)?;
        index_scan_range(&db.bp, &index, lower, upper, on_row_id)
    }

    fn index_get(
        &self,
        db: &Database,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Vec<RowId>> {
        self.ensure_active()?;
        let index = db.get_index_handle(index_id)?;
        let prefix = encode_key_prefix(key_values);
        index_lookup_prefix(&db.bp, &index, &prefix)
    }

    fn find_unique_conflict(
        &self,
        db: &Database,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.ensure_active()?;
        if key_values.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(None);
        }
        let index = db.get_index_handle(index_id)?;
        let table = db.get_table_handle(index.table_id())?;
        let prefix = encode_key_prefix(key_values);
        self.check_unique_prefix(db, &table, &index, &prefix, None)
    }

    /// Consolidate pending per-table deltas into pure Z-set `ExecBatch`es for synchronous views
    /// and pre-encode bounded WAL chunks + `.clog` frame payload outside `commit_assign_lock`.
    fn prepare_commit_deltas(
        &self,
        db: &Database,
        record_cdc: bool,
        need_views: bool,
    ) -> Result<PreparedCommitDeltas> {
        if self.pending_deltas.is_empty() || (!record_cdc && !need_views) {
            return Ok(PreparedCommitDeltas {
                view_deltas: HashMap::new(),
                wal_chunks: Vec::new(),
                cdc_frame: None,
            });
        }
        let mut table_ids: Vec<TableId> = self.pending_deltas.keys().copied().collect();
        table_ids.sort_unstable();

        let mut view_deltas = HashMap::new();
        let mut chunk_payloads: Vec<Vec<u8>> = Vec::new();
        let chunk_rows = db.config.cdc.wal_chunk_rows.max(1);
        let chunk_bytes = db.config.cdc.wal_chunk_bytes.max(1);

        for tid in table_ids {
            let rows = &self.pending_deltas[&tid];
            if rows.is_empty() {
                continue;
            }
            let schema = db.table_schema(tid)?;
            let Some(consolidated) = consolidate_pending_deltas(&schema, rows)? else {
                continue;
            };
            if need_views && !record_cdc {
                view_deltas.insert(tid, consolidated);
                continue;
            }
            if need_views {
                view_deltas.insert(tid, consolidated.clone());
            }
            if record_cdc {
                let total = consolidated.num_rows();
                let mut offset = 0usize;
                // Bound each `LogicalDeltaChunk` by rows *and* bytes: wide rows (large
                // `VarBytes`/`VarChar` values) make a row count alone useless as a size bound.
                // `rows_per_chunk` only ever ratchets downward so one wide table does not
                // re-halve from `wal_chunk_rows` on every single chunk.
                let mut rows_per_chunk = chunk_rows;
                while offset < total {
                    let mut len = (total - offset).min(rows_per_chunk);
                    let payload = loop {
                        let slice = if offset == 0 && len == total {
                            consolidated.clone()
                        } else {
                            consolidated.slice(offset, len)
                        };
                        let mut buf = Vec::new();
                        encode_cdc_entry(
                            &CdcEntry::ZSetDelta {
                                table_id: tid,
                                schema_version: schema.version,
                                delta: slice,
                            },
                            &mut buf,
                        )?;
                        // A single row that still does not fit is emitted on its own; the
                        // per-transaction frame check below is the backstop for that case.
                        if buf.len() <= chunk_bytes || len == 1 {
                            break buf;
                        }
                        len = (len / 2).max(1);
                        rows_per_chunk = len;
                    };
                    chunk_payloads.push(payload);
                    offset += len;
                }
            }
        }

        let (wal_chunks, cdc_frame) = if chunk_payloads.is_empty() {
            (Vec::new(), None)
        } else {
            let frame = pack_frame_entries(&chunk_payloads)?;
            // `prepare_commit_deltas` runs *before* `execute_commit_stages`, so rejecting an
            // oversized frame here fails the transaction cleanly pre-commit: nothing reaches
            // `wal.log`, nothing is published, and `Drop` undoes the row versions as usual.
            // Deferring this to `SegmentWriter::append_frame` (Stage 3, after `TxnCommit` is
            // already fsynced) would durably commit a transaction whose CDC frame can never be
            // written, and the WAL-tail projection would then rebuild the same unwritable frame
            // on every subsequent `Database::open`.
            check_cdc_frame_fits(&db.config.cdc, frame.len())?;
            let total = chunk_payloads.len();
            let wal_recs: Vec<WalRecord> = chunk_payloads
                .into_iter()
                .enumerate()
                .map(|(i, payload)| WalRecord::LogicalDeltaChunk {
                    seq: i as u32,
                    is_last: i + 1 == total,
                    payload,
                })
                .collect();
            (wal_recs, Some(frame))
        };

        Ok(PreparedCommitDeltas {
            view_deltas,
            wal_chunks,
            cdc_frame,
        })
    }

    fn commit(&mut self, db: &Database) -> Result<u64> {
        self.commit_with_stats(db, None)
    }

    fn commit_with_stats(
        &mut self,
        db: &Database,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<u64> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let _ddl_gate = db.commit_ddl_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        let serialize_sync = !db.config.group_commit.enabled;

        let record_cdc = !self.pending_deltas.is_empty() && db.cdc.should_record();
        let has_sync_views = !self.pending_deltas.is_empty()
            && db.views.has_sync_views_for_any(self.pending_deltas.keys());

        // Fail closed if a consumer appeared after this transaction dropped its logical deltas.
        //
        // `record_cdc`/`has_sync_views` above are gated on a non-empty buffer, so both are
        // `false` exactly when the buffer was dropped -- the reconciliation needs the *un-gated*
        // live predicates. `written_rows` carries the `TableId` of every mutated row, so it
        // supplies the touched tables that `pending_deltas` no longer can (conservatively: it
        // also retains rows whose write found nothing to update, which can only make this check
        // stricter).
        //
        // Committing here would publish a `commit_ts` that is in neither the new consumer's
        // snapshot nor its tail -- the lost-commit hole F-004 closed. See
        // `Database::create_cdc_slot_with_snapshot`. Nothing has been staged yet (this runs
        // before `prepare_commit_deltas` and `execute_commit_stages`), so returning here leaves
        // exactly the state an oversized-frame rejection does: `finished` stays `false` and
        // `Drop`/`abort` undo the row versions.
        if self.dropped_deltas
            && (db.cdc.should_record()
                || db
                    .views
                    .has_views_for_any(self.written_rows.iter().map(|(tid, _)| tid)))
        {
            self.abort_only = true;
            return Err(Error::CdcConsumerRaced { txn: txn_id });
        }

        let PreparedCommitDeltas {
            view_deltas,
            wal_chunks,
            cdc_frame,
        } = self.prepare_commit_deltas(db, record_cdc, has_sync_views)?;

        // Pre-pay the `.clog` segment rotation this frame would otherwise force while holding
        // the commit sequencer (F-017). Only `commit_ddl_gate.read()` and
        // `checkpoint_gate.read()` are held here -- no `commit_publish_state`, no
        // `commit_assign_lock`, no WAL lock -- so `CdcLog::inner` stays a leaf. The result is
        // intentionally discarded: it is an optimization whose failure must not fail a
        // transaction that would otherwise commit, and `CdcLog::append_locked` keeps its own
        // rotation check as the backstop. See `CdcLog::prepare_append`.
        // The ticket promises this frame's space in the active segment, so concurrent committers
        // racing at a segment boundary rotate here, one at a time, and never in Stage 3.
        let cdc_ticket = cdc_frame
            .as_deref()
            .map(|frame| db.cdc.prepare_append(frame.len()));
        let cdc_frame_ref = cdc_frame
            .as_deref()
            .zip(cdc_ticket.as_ref())
            .map(|(payload, ticket)| CdcFrameRef { payload, ticket });

        let CommitStagesOk {
            commit_ts,
            view_outcome,
            cdc_outcome,
        } = if view_deltas.is_empty() {
            db.execute_commit_stages(
                txn_id,
                serialize_sync,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |_, _| RetiredViewResources::default(),
            )?
        } else if serialize_sync {
            db.views
                .commit_deltas_with_publish(&view_deltas, stats, |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        true,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                })?
        } else if let Some(prepared) = db.views.prepare_for_group_commit(&view_deltas)? {
            #[cfg(test)]
            {
                let hook = db.test_after_view_prepare_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            db.execute_commit_stages(
                txn_id,
                false,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |ts, tid| prepared.apply(ts, tid),
            )?
        } else {
            // Exact validation and topological preparation, serialized per view before TxnCommit.
            db.views
                .commit_deltas_with_publish(&view_deltas, stats, |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        false,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                })?
        };

        if self.finished {
            self.pending_deltas.clear();
            if !self.written_leaf_pages.is_empty() {
                db.hint_sweeper
                    .enqueue_pages(self.written_leaf_pages.drain());
            }
        }
        drop(_ddl_gate);
        drop(_checkpoint);
        if let Err(payload) = view_outcome {
            resume_unwind(payload);
        }
        // The transaction is committed, durable and published, and its bookkeeping above has
        // run; only the CDC stream failed. Report that distinguishably so a caller never
        // mistakes it for an abort and retries an already-applied transaction.
        if let Err(source) = cdc_outcome {
            return Err(Error::CommittedWithDegradedCdc {
                txn_id,
                commit_ts,
                source: Box::new(source),
            });
        }
        Ok(commit_ts)
    }

    fn abort_internal(&mut self, db: &Database) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.written_leaf_pages.clear();
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        db.txn_mgr.abort(txn_id, &db.wal)?;
        for (table_id, row_id) in self.written_rows.drain() {
            let handle = db.get_table_handle(table_id)?;
            undo_row(&db.bp, &handle, row_id, txn_id)?;
        }
        // Undo only removes slots and index entries, never introduces a prefix, so it needs no
        // `index_maintenance_lock` (see the invariant on `btree::row_has_live_key`). A vacuum
        // racing here either still sees the slot and keeps the entry, or sees it gone and
        // prunes the same entry this loop would have deleted.
        for (index_id, table_id, row_id, key) in self.written_index_entries.drain(..) {
            if self.inserted_rows.contains(&(table_id, row_id))
                && let Ok(index) = db.get_index_handle(index_id)
            {
                let _ = index_delete(&db.bp, &index, &key);
            }
        }
        self.inserted_rows.clear();
        self.pending_deltas.clear();
        Ok(())
    }
}

/// Snapshot Isolation read/write transaction handle. Automatically aborts on `Drop` if uncommitted.
pub struct Transaction<'db> {
    db: &'db Database,
    inner: TxnState,
}

impl<'db> Transaction<'db> {
    #[inline]
    pub fn txn_id(&self) -> TxnId {
        self.inner.snapshot.own_txn_id
    }

    #[inline]
    pub fn read_ts(&self) -> u64 {
        self.inner.snapshot.read_ts
    }

    /// Insert a new row and return its stable clustered `RowId`.
    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.inner.insert(self.db, table_id, values)
    }

    /// Point lookup by stable `RowId`.
    pub fn get(&self, table_id: TableId, row_id: RowId) -> Result<Option<Row>> {
        self.get_projected(table_id, row_id, None)
    }

    /// Projected point lookup reading only the requested column indices.
    pub fn get_projected(
        &self,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.inner
            .get_projected(self.db, table_id, row_id, projection)
    }

    /// Point update of one or more columns on `row_id`.
    /// Returns `Ok(true)` if the row existed and was updated, `Ok(false)` if not visible,
    /// or `Err(Error::WriteConflict)` on concurrent write-write conflict.
    pub fn update(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.inner.update(self.db, table_id, row_id, updates)
    }

    /// Logically delete `row_id` under MVCC without moving data.
    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(self.db, table_id, row_id)
    }

    /// Open an Arrow cursor over the half-open row ID range using this transaction's snapshot.
    /// `projection` takes zero-based user column indexes, or `None` for all user columns.
    /// Use one batching method for the cursor's lifetime. See [`PaxRangeCursor`].
    ///
    /// The transaction must remain active while the cursor is in use.
    ///
    /// ```compile_fail,E0505
    /// use fdb::{RowId, TableId, Transaction};
    /// fn commit_with_live_cursor(txn: Transaction<'_>, table: TableId) -> fdb::Result<()> {
    ///     let mut cursor = txn.pax_cursor(table, RowId(1)..RowId(10), None, false)?;
    ///     txn.commit()?;
    ///     cursor.next_batch()?;
    ///     Ok(())
    /// }
    /// ```
    pub fn pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'_>> {
        self.inner
            .pax_cursor(self.db, table_id, range, projection, include_row_id)
    }

    /// Apache Arrow vectorized scan of visible rows over `range`.
    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner
            .scan_arrow(self.db, table_id, range, projection, include_row_id)
    }

    /// Stream coalesced Arrow batches over `range`; return `Ok(false)` to stop early.
    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.inner.scan_arrow_streaming(
            self.db,
            table_id,
            range,
            projection,
            include_row_id,
            None,
            on_batch,
        )
    }

    /// Full-table Arrow vectorized scan.
    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false)
    }

    /// Stream candidate `RowId`s from a secondary index within encoded byte bounds `[lower, upper)`.
    /// Callbacks run after the index locks have been released.
    /// Callers must verify MVCC visibility (and recheck predicates) via `get` / `get_projected`.
    pub fn index_scan_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.inner
            .index_scan_range(self.db, index_id, lower, upper, on_row_id)
    }

    /// Lookup candidate `RowId`s matching an exact key (or leading prefix) in a secondary index.
    pub fn index_get(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        self.inner.index_get(self.db, index_id, key_values)
    }

    /// Check whether a unique index already has a visible conflicting row for `key_values`.
    pub fn find_unique_conflict(
        &self,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.inner
            .find_unique_conflict(self.db, index_id, key_values)
    }

    /// Commit the transaction durably to WAL and dispatch consolidated `ArrowZSetBatch` deltas
    /// to all registered DBSP materialized views in commit timestamp order.
    pub fn commit(mut self) -> Result<u64> {
        self.inner.commit(self.db)
    }

    /// Commit the transaction and credit any synchronous DBSP spine compactions applied during
    /// Stage 3 into `stats`.
    pub fn commit_with_stats(mut self, stats: &AtomicExecutionStats) -> Result<u64> {
        self.inner.commit_with_stats(self.db, Some(stats))
    }

    /// Abort the transaction, immediately undoing all in-page writes and logging `TxnAbort`.
    pub fn abort(mut self) -> Result<()> {
        self.inner.abort_internal(self.db)
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.inner.finished {
            let _ = self.inner.abort_internal(self.db);
        }
    }
}

/// Owned Snapshot Isolation transaction handle holding `Arc<Database>` (for stateful sessions).
/// Automatically aborts on `Drop` if uncommitted.
pub struct OwnedTransaction {
    db: Arc<Database>,
    inner: TxnState,
}

pub(crate) struct OwnedIndexScan {
    db: Arc<Database>,
    txn_id: TxnId,
    table: Arc<TableHandle>,
    index: Arc<IndexHandle>,
    cursor: IndexRangeCursor,
    projection: Vec<usize>,
    output_width: usize,
    key_slots: Vec<usize>,
}

impl OwnedTransaction {
    pub(crate) fn ensure_active(&self) -> Result<()> {
        self.inner.ensure_active()
    }

    pub(crate) fn write_statement<T>(
        &mut self,
        execute: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        // Counts every delta the transaction produced, including the ones a non-recording
        // transaction dropped, so this check is independent of whether `pending_deltas` is
        // being buffered at all.
        let before = self.inner.delta_rows;
        let result = execute(self);
        // Every successful row mutation has a pending delta, including repeated
        // writes to the same RowId. An incomplete storage write marks itself.
        if result.is_err() && self.inner.delta_rows != before {
            self.inner.abort_only = true;
        }
        result
    }

    #[inline]
    pub fn txn_id(&self) -> TxnId {
        self.inner.snapshot.own_txn_id
    }

    #[inline]
    pub fn read_ts(&self) -> u64 {
        self.inner.snapshot.read_ts
    }

    #[inline]
    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.inner.insert(&self.db, table_id, values)
    }

    pub fn get(&self, table_id: TableId, row_id: RowId) -> Result<Option<Row>> {
        self.get_projected(table_id, row_id, None)
    }

    pub fn get_projected(
        &self,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.inner
            .get_projected(&self.db, table_id, row_id, projection)
    }

    pub fn update(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.inner.update(&self.db, table_id, row_id, updates)
    }

    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(&self.db, table_id, row_id)
    }

    /// Open an Arrow cursor over the half-open row ID range using this transaction's snapshot.
    /// See [`Transaction::pax_cursor`] for projection and batching behavior.
    pub fn pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'_>> {
        self.inner
            .pax_cursor(&self.db, table_id, range, projection, include_row_id)
    }

    pub(crate) fn open_owned_pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        scan_config: PaxScanConfig,
    ) -> Result<OwnedPaxCursor> {
        self.inner.ensure_active()?;
        let handle = self.db.get_table_handle(table_id)?;
        let schema = handle.schema_snapshot();
        if let Some(columns) = projection
            && let Some(column) = columns
                .iter()
                .find(|&&column| column >= schema.columns.len())
        {
            return Err(Error::InvalidSchema(format!(
                "projection column {column} is out of bounds for table '{}'",
                schema.name
            )));
        }
        Ok(OwnedPaxCursor::new(
            handle,
            schema,
            range,
            projection,
            include_row_id,
            scan_config,
        ))
    }

    pub(crate) fn next_owned_pax_batch(
        &self,
        cursor: &mut OwnedPaxCursor,
        leaf_only: bool,
        filter: Option<(&crate::exec::LeafFilter, &crate::exec::ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        cursor.poll_batch(
            &self.db.bp,
            &self.db.txn_mgr,
            &self.inner.snapshot,
            Some(&self.db.hint_sweeper),
            leaf_only,
            filter,
        )
    }

    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner
            .scan_arrow(&self.db, table_id, range, projection, include_row_id)
    }

    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.scan_arrow_streaming_with_limit(
            table_id,
            range,
            projection,
            include_row_id,
            None,
            on_batch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_arrow_streaming_with_limit(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        max_rows: Option<usize>,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.inner.scan_arrow_streaming(
            &self.db,
            table_id,
            range,
            projection,
            include_row_id,
            max_rows,
            on_batch,
        )
    }

    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false)
    }

    pub(crate) fn open_owned_index_scan(
        &self,
        table_id: TableId,
        index_id: IndexId,
        lower: &[u8],
        projection: &[usize],
    ) -> Result<OwnedIndexScan> {
        self.ensure_active()?;
        let index = self.db.get_index_handle(index_id)?;
        if index.table_id() != table_id {
            return Err(Error::InvalidSchema(format!(
                "index '{}' does not belong to table {}",
                index.def.name, table_id.0
            )));
        }
        let table = self.db.get_table_handle(table_id)?;
        let schema = table.schema_snapshot();
        let mut projected_slots = vec![None; schema.columns.len()];
        for (slot, &column) in projection.iter().enumerate() {
            let projected_slot = projected_slots.get_mut(column).ok_or_else(|| {
                Error::InvalidSchema(format!(
                    "projection column {column} is out of bounds for table '{}'",
                    schema.name
                ))
            })?;
            *projected_slot = Some(slot);
        }

        // Retain the requested projection order and append missing columns only for recheck.
        let mut fetch_projection = projection.to_vec();
        let mut key_slots = Vec::with_capacity(index.def.column_indices.len());
        for &column in &index.def.column_indices {
            let projected_slot = projected_slots.get_mut(column).ok_or_else(|| {
                Error::InvalidSchema(format!(
                    "index '{}' column {column} is out of bounds for table '{}'",
                    index.def.name, schema.name
                ))
            })?;
            key_slots.push(*projected_slot.get_or_insert_with(|| {
                let slot = fetch_projection.len();
                fetch_projection.push(column);
                slot
            }));
        }
        Ok(OwnedIndexScan {
            db: Arc::clone(&self.db),
            txn_id: self.txn_id(),
            table,
            index,
            cursor: IndexRangeCursor::new(lower),
            projection: fetch_projection,
            output_width: projection.len(),
            key_slots,
        })
    }

    pub(crate) fn next_owned_index_rows(
        &self,
        scan: &mut OwnedIndexScan,
        upper: Option<&[u8]>,
        max_entries: usize,
        is_cancelled: impl Fn() -> bool,
    ) -> Result<Option<Vec<Row>>> {
        self.ensure_active()?;
        if scan.txn_id != self.txn_id() || !Arc::ptr_eq(&scan.db, &self.db) {
            return Err(Error::SqlExec(
                "index scan cursor belongs to a different transaction".into(),
            ));
        }
        let Some(keys) = scan
            .cursor
            .next_keys(&self.db.bp, &scan.index, upper, max_entries)?
        else {
            return Ok(None);
        };

        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            if is_cancelled() {
                break;
            }
            let row_id = decode_entry_row_id(&key)?;
            let Some(mut row) = point_get_with_sweeper(
                &self.db.bp,
                &self.db.txn_mgr,
                &scan.table,
                row_id,
                Some(&scan.projection),
                &self.inner.snapshot,
                Some(&self.db.hint_sweeper),
            )?
            else {
                continue;
            };
            if encode_row_key_prefix(&row.values, &scan.key_slots) == strip_row_id(&key) {
                row.values.truncate(scan.output_width);
                rows.push(row);
            }
        }
        Ok(Some(rows))
    }

    /// Stream candidate `RowId`s in `[lower, upper)`, invoking callbacks outside index locks.
    pub fn index_scan_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.inner
            .index_scan_range(&self.db, index_id, lower, upper, on_row_id)
    }

    pub fn index_get(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        self.inner.index_get(&self.db, index_id, key_values)
    }

    pub fn find_unique_conflict(
        &self,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.inner
            .find_unique_conflict(&self.db, index_id, key_values)
    }

    pub fn commit(mut self) -> Result<u64> {
        self.inner.commit(&self.db)
    }

    /// Commit the transaction and credit any synchronous DBSP spine compactions applied during
    /// Stage 3 into `stats`.
    pub fn commit_with_stats(mut self, stats: &AtomicExecutionStats) -> Result<u64> {
        self.inner.commit_with_stats(&self.db, Some(stats))
    }

    pub fn abort(mut self) -> Result<()> {
        self.inner.abort_internal(&self.db)
    }

    /// Finish a read-only transaction without writing a WAL record.
    /// Falls back to normal abort if any writes were performed.
    pub fn finish_readonly(mut self) -> Result<()> {
        if self.inner.finished {
            return Ok(());
        }
        if !self.inner.written_rows.is_empty() {
            return self.inner.abort_internal(&self.db);
        }
        self.inner.finished = true;
        self.db
            .txn_mgr
            .finish_readonly(self.inner.snapshot.own_txn_id);
        Ok(())
    }
}

impl Drop for OwnedTransaction {
    fn drop(&mut self) {
        if !self.inner.finished {
            let _ = self.inner.abort_internal(&self.db);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_cursor_retains_overflow_versions_between_chunks() {
        let dir = std::env::temp_dir().join(format!("fdb_retained_history_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    cursor_chunk_leaves: 1,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap();
        let table_id = db
            .create_table(
                "history",
                vec![ColumnDef::new("bytes", crate::DataType::VarBytes, false)],
            )
            .unwrap();
        let mut writer = db.begin_txn();
        let rows: Vec<_> = (0..128)
            .map(|n| {
                writer
                    .insert(table_id, vec![Value::VarBytes(vec![n; 1500])])
                    .unwrap()
            })
            .collect();
        let before = writer.commit().unwrap();
        let mut writer = db.begin_txn();
        for &row in rows.iter().skip(64) {
            writer.delete(table_id, row).unwrap();
        }
        let _after = writer.commit().unwrap();

        let table = db.get_table_handle(table_id).unwrap();
        assert!(
            db.split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)
                .unwrap()
                .est_leaf_count
                > 1
        );
        let snap = db.txn_mgr.snapshot_at(before);
        let mut cursor = crate::PaxRangeCursor::new(
            &db.bp,
            &db.txn_mgr,
            &table,
            RowId(0)..RowId(u64::MAX),
            None,
            true,
            &snap,
            db.config.exec.pax_scan_config(),
        );
        let snapshots_before = db.stats().buffer_pool.arrow_snapshots;
        let first = cursor.next_leaf_batch().unwrap().unwrap();
        assert_eq!(db.stats().buffer_pool.arrow_snapshots - snapshots_before, 1);
        assert!(first.num_rows() < rows.len());
        let stats = std::thread::scope(|scope| {
            scope.spawn(|| db.vacuum(table_id).unwrap()).join().unwrap()
        });
        assert_eq!(stats.overflow_chains_freed, 0);

        let mut seen = std::collections::BTreeMap::new();
        let mut batch = Some(first);
        while let Some(current) = batch {
            let ids = current
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .unwrap();
            let bytes = current
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::BinaryViewArray>()
                .unwrap();
            for (&id, bytes) in ids.values().iter().zip(bytes.iter()) {
                assert!(seen.insert(RowId(id), bytes.unwrap().to_vec()).is_none());
            }
            batch = cursor.next_leaf_batch().unwrap();
        }
        drop(cursor);
        assert_eq!(seen.len(), rows.len());
        for (n, row) in rows.iter().enumerate() {
            assert_eq!(seen[row], vec![n as u8; 1500]);
        }
        assert_eq!(db.vacuum(table_id).unwrap().overflow_chains_freed, 64);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn wal_sync_unwind_cancels_the_commit_and_preserves_later_view_updates() {
        for enabled in [true, false] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_cancel_wal_unwind_{enabled}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config = DbConfig {
                sync_on_commit: true,
                group_commit: GroupCommitConfig {
                    enabled,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, config.clone()).unwrap();
            let table = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let base_ts = db.latest_commit_ts();
            let view = db
                .create_materialized_view("counts", "SELECT n FROM t", ViewRefreshMode::Sync)
                .unwrap();
            let mut failed = db.begin_txn();
            let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
            *db.wal.test_sync_hook.lock().unwrap() =
                Some(Box::new(|| panic!("injected commit sync panic")));
            assert!(catch_unwind(AssertUnwindSafe(|| failed.commit())).is_err());
            assert!(!db.txn_mgr.has_active_txns());
            assert_eq!(view.in_flight_reservations(), 0);
            assert_eq!(db.latest_commit_ts(), base_ts);

            let mut next = db.begin_txn();
            let next_row = next.insert(table, vec![Value::Int64(22)]).unwrap();
            assert_eq!(next.commit().unwrap(), base_ts + 2);
            assert_eq!(view.steps(), 1);
            drop(view);
            drop(db);
            let reopened = Database::open(&dir, config).unwrap();
            let reader = reopened.begin_txn();
            assert!(reader.get(table, failed_row).unwrap().is_none());
            assert!(reader.get(table, next_row).unwrap().is_some());
            drop(reader);
            drop(reopened);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn exact_group_by_commit_allows_view_reads_while_wal_syncs() {
        let dir = std::env::temp_dir().join(format!("fdb_exact_view_read_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();
        let view = db
            .create_materialized_view(
                "counts",
                "SELECT n, COUNT(*) FROM t GROUP BY n",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        let mut writer = db.begin_txn();
        writer.insert(table, vec![Value::Int64(11)]).unwrap();
        let (entered, syncing) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let released = Mutex::new(released);
        *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Ok(())
        }));
        std::thread::scope(|scope| {
            let commit = scope.spawn(move || writer.commit().unwrap());
            syncing.recv_timeout(Duration::from_secs(5)).unwrap();
            let (send_snapshot, snapshot_ready) = std::sync::mpsc::channel();
            let reader = Arc::clone(&view);
            scope.spawn(move || {
                send_snapshot
                    .send(reader.materialize_rows().unwrap())
                    .unwrap();
            });
            let snapshot = snapshot_ready.recv_timeout(Duration::from_secs(2));
            release.send(()).unwrap();
            assert!(snapshot.unwrap().is_empty());
            assert_eq!(commit.join().unwrap(), base_ts + 1);
        });
        assert_eq!(view.steps(), 1);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn stage_one_and_two_failures_release_view_reservations_and_publish_slots() {
        for fail_spill in [true, false] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_release_commit_slot_{fail_spill}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config = DbConfig {
                sync_on_commit: true,
                group_commit: GroupCommitConfig {
                    auto_flush_bytes: 4096,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, config).unwrap();
            let table = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let base_ts = db.latest_commit_ts();
            let view = db
                .create_materialized_view("counts", "SELECT n FROM t", ViewRefreshMode::Sync)
                .unwrap();
            let mut failed = db.begin_txn();
            let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
            let hook = if fail_spill {
                for id in 100..210 {
                    let txn_id = TxnId(id);
                    db.wal
                        .append_buffered(txn_id, WalRecord::TxnAbort { txn_id })
                        .unwrap();
                }
                &db.wal.test_write_hook
            } else {
                &db.wal.test_sync_hook
            };
            *hook.lock().unwrap() = Some(Box::new(|| {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
            }));

            assert!(matches!(failed.commit(), Err(Error::Io(_))));
            assert_eq!(db.wal_stats().sync_epoch_errors, u64::from(!fail_spill));
            assert_eq!(db.latest_commit_ts(), base_ts);
            assert_eq!(view.in_flight_reservations(), 0);
            assert!(view.materialize_rows().unwrap().is_empty());

            let mut writer = db.begin_txn();
            writer.insert(table, vec![Value::Int64(22)]).unwrap();
            assert_eq!(writer.commit().unwrap(), base_ts + 2);
            assert_eq!(view.steps(), 1);
            assert!(db.begin_txn().get(table, failed_row).unwrap().is_none());
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn database_manager_rejects_direct_commit_without_consuming_a_slot() {
        let dir = std::env::temp_dir().join(format!("fdb_staged_only_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        let txn = db.begin_txn();
        let watermarks = db.txn_mgr.watermarks();
        let wal_lsn = db.wal.current_lsn();
        assert!(matches!(
            db.txn_mgr.commit(txn.txn_id(), &db.wal),
            Err(Error::InvalidConfig(_))
        ));
        assert_eq!(db.txn_mgr.watermarks(), watermarks);
        assert_eq!(db.wal.current_lsn(), wal_lsn);
        assert_eq!(txn.commit().unwrap(), 1);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reopen_keeps_an_aborted_tail_slot_out_of_the_commit_frontier() {
        let dir = std::env::temp_dir().join(format!("fdb_aborted_tail_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig::default();
        let db = Database::open(&dir, config.clone()).unwrap();
        assert_eq!(db.begin_txn().commit().unwrap(), 1);
        let txn = db.begin_txn();
        let txn_id = txn.txn_id();
        db.wal
            .append(
                txn_id,
                WalRecord::TxnCommit {
                    txn_id,
                    commit_ts: 2,
                },
            )
            .unwrap();
        txn.abort().unwrap();
        db.wal.flush_sync().unwrap();
        drop(db);

        let reopened = Database::open(&dir, config).unwrap();
        assert_eq!(reopened.latest_commit_ts(), 1);
        let txn = reopened.begin_txn();
        assert_eq!(txn.read_ts(), 1);
        assert_eq!(txn.commit().unwrap(), 3);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_commit_is_canceled_durably_or_reports_an_unknown_outcome() {
        for double_failure in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_cancel_commit_{double_failure}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config = DbConfig {
                sync_on_commit: true,
                ..Default::default()
            };
            let db = Database::open(&dir, config.clone()).unwrap();
            let table = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let base_ts = db.latest_commit_ts();
            let mut failed = db.begin_txn();
            let failed_id = failed.txn_id();
            let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
            let wal = Arc::clone(&db.wal);
            *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
                if double_failure {
                    *wal.test_sync_hook.lock().unwrap() =
                        Some(Box::new(|| Err(std::io::Error::other("abort sync failed"))));
                }
                Err(std::io::Error::other("commit sync failed"))
            }));

            let err = failed.commit().unwrap_err();
            let (frames, _, corrupt) = db.wal.read_all_frames().unwrap();
            assert!(!corrupt);
            let outcomes = frames
                .iter()
                .filter(|frame| frame.txn_id == failed_id)
                .filter(|frame| {
                    matches!(
                        frame.record,
                        WalRecord::TxnCommit { .. } | WalRecord::TxnAbort { .. }
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(outcomes.len(), 2);
            assert!(matches!(outcomes[0].record, WalRecord::TxnCommit { .. }));
            assert!(matches!(outcomes[1].record, WalRecord::TxnAbort { .. }));
            if double_failure {
                assert!(
                    matches!(err, Error::CommitOutcomeUnknown { txn_id, .. } if txn_id == failed_id)
                );
                assert!(db.wal.durable_lsn() < outcomes[1].lsn);
                assert!(db.txn_mgr.has_active_txns());
            } else {
                assert!(matches!(err, Error::Io(_)));
                assert!(db.wal.durable_lsn() >= outcomes[1].lsn);
                assert!(!db.txn_mgr.has_active_txns());
            }
            assert_eq!(db.latest_commit_ts(), base_ts);
            let mut next = db.begin_txn();
            let next_row = next.insert(table, vec![Value::Int64(22)]).unwrap();
            assert_eq!(next.commit().unwrap(), base_ts + 2);
            drop(db);

            let reopened = Database::open(&dir, config).unwrap();
            let reader = reopened.begin_txn();
            assert!(reader.get(table, failed_row).unwrap().is_none());
            assert!(reader.get(table, next_row).unwrap().is_some());
            drop(reader);
            drop(reopened);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn view_apply_unwind_preserves_committed_rows_and_releases_publish_slot() {
        for enabled in [true, false] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_publish_unwind_{enabled}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config = DbConfig {
                sync_on_commit: true,
                group_commit: GroupCommitConfig {
                    enabled,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, config.clone()).unwrap();
            let table = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let base_ts = db.latest_commit_ts();
            let mut first = db.begin_txn();
            let first_row = first.insert(table, vec![Value::Int64(11)]).unwrap();
            let mut second = db.begin_txn();
            let second_row = second.insert(table, vec![Value::Int64(22)]).unwrap();

            let (applying, start) = std::sync::mpsc::channel();
            *db.test_apply_views_hook.lock().unwrap() = Some(Box::new(move || {
                applying.send(()).unwrap();
                panic!("injected view apply panic");
            }));
            std::thread::scope(|scope| {
                let first = scope.spawn(move || first.commit());
                start.recv_timeout(Duration::from_secs(5)).unwrap();
                let second = scope.spawn(move || second.commit());
                assert!(first.join().is_err());
                assert_eq!(second.join().unwrap().unwrap(), base_ts + 2);
            });
            assert_eq!(db.latest_commit_ts(), base_ts + 2);

            {
                let reader = db.begin_txn();
                assert_eq!(
                    reader.get(table, first_row).unwrap().unwrap().values,
                    vec![Value::Int64(11)]
                );
                assert_eq!(
                    reader.get(table, second_row).unwrap().unwrap().values,
                    vec![Value::Int64(22)]
                );
            }
            drop(db);
            let reopened = Database::open(&dir, config).unwrap();
            let reader = reopened.begin_txn();
            assert!(reader.get(table, first_row).unwrap().is_some());
            assert!(reader.get(table, second_row).unwrap().is_some());
            drop(reader);
            drop(reopened);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_schema_compaction_preserves_unhinted_leaf_until_reopen() {
        for insert_path in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_failed_schema_compaction_{insert_path}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                hint_sweeper: HintSweeperConfig {
                    enabled: false,
                    quiet_read_stamping: false,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let mut txn = db.begin_txn();
            let mut rids = Vec::new();
            for i in 0..35 {
                rids.push(txn.insert(tid, vec![Value::Int64(i)]).unwrap());
            }
            txn.commit().unwrap();
            let root = db.get_table_handle(tid).unwrap().root_page();
            let before = db.bp.fetch_read(root).unwrap().to_vec();
            assert_eq!(PaxLeafRef::new(&before).unwrap().hinted_xmin_count(), 0);
            db.alter_table_add_column(
                tid,
                ColumnDef::new("pad", crate::DataType::VarChar, false)
                    .with_default(Value::VarChar("x".repeat(300))),
            )
            .unwrap();
            if insert_path {
                let mut txn = db.begin_txn();
                assert!(matches!(
                    txn.insert(tid, vec![Value::Int64(99), Value::VarChar("x".repeat(300))]),
                    Err(Error::PageFull { .. })
                ));
                txn.abort().unwrap();
            } else {
                assert!(matches!(db.vacuum(tid), Err(Error::PageFull { .. })));
            }
            assert_eq!(&*db.bp.fetch_read(root).unwrap(), before.as_slice());
            // Force the failed page to disk, then verify the absence of speculative hints
            // survives reopening and both scan and point-read visibility agree.
            db.checkpoint().unwrap();
            drop(db);
            let db = Database::open(&dir, cfg).unwrap();
            let page = db.bp.fetch_read(root).unwrap();
            let leaf = PaxLeafRef::new(&page).unwrap();
            assert_eq!(leaf.hinted_xmin_count(), 0);
            assert_eq!(leaf.max_commit_ts(), 0);
            drop(page);
            let txn = db.begin_txn();
            assert!(txn.get(tid, rids[0]).unwrap().is_some());
            assert_eq!(
                txn.scan_all_arrow(tid, None)
                    .unwrap()
                    .iter()
                    .map(|b| b.visible_count())
                    .sum::<usize>(),
                35
            );
            drop(txn);
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_compaction_wal_append_preserves_slots_deletes_and_overflow_chains() {
        for insert_path in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_failed_compaction_wal_{insert_path}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                group_commit: GroupCommitConfig {
                    auto_flush_bytes: 4096,
                    ..Default::default()
                },
                hint_sweeper: HintSweeperConfig {
                    enabled: false,
                    quiet_read_stamping: false,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("blob", crate::DataType::VarBytes, false)],
                )
                .unwrap();
            let blob = vec![0xAA; 2500];
            let mut txn = db.begin_txn();
            let rids: Vec<_> = (0..3)
                .map(|_| {
                    txn.insert(tid, vec![Value::VarBytes(blob.clone())])
                        .unwrap()
                })
                .collect();
            txn.commit().unwrap();
            let mut txn = db.begin_txn();
            txn.delete(tid, rids[0]).unwrap();
            txn.commit().unwrap();
            // Model a crash-aborted delete that has not yet been physically undone.
            let mut txn = db.begin_txn();
            txn.delete(tid, rids[1]).unwrap();
            db.txn_mgr.abort(txn.txn_id(), &db.wal).unwrap();
            txn.inner.finished = true;
            drop(txn);
            db.begin_txn().commit().unwrap(); // Put the deletion below the GC horizon.
            db.alter_table_add_column(
                tid,
                ColumnDef::new("n", crate::DataType::Int64, false).with_default(Value::Int64(7)),
            )
            .unwrap();
            let root = db.get_table_handle(tid).unwrap().root_page();
            let before = db.bp.fetch_read(root).unwrap().to_vec();
            let original = PageBuf::from_bytes(&before);
            let leaf = PaxLeafRef::new(&original).unwrap();
            assert_eq!(leaf.active_delete_count(), 2);
            let overflow = leaf.var_slots(0)[0].overflow_page();
            *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
            }));
            if insert_path {
                let mut txn = db.begin_txn();
                assert!(matches!(
                    txn.insert(tid, vec![Value::VarBytes(blob.clone()), Value::Int64(9)]),
                    Err(Error::Io(_))
                ));
                txn.abort().unwrap();
            } else {
                assert!(matches!(db.vacuum(tid), Err(Error::Io(_))));
            }
            assert_eq!(&*db.bp.fetch_read(root).unwrap(), before.as_slice());
            assert_eq!(
                db.bp.read_overflow_chain(overflow, blob.len()).unwrap(),
                blob
            );
            // A retry can still discover and reclaim the dead row's overflow chain.
            // Compaction must install its staged image without cloning a scan's old buffer.
            let snapshot = db.bp.fetch_arrow_snapshot(root).unwrap();
            let cow_before = db.bp.stats().cow_clones;
            let result = db.vacuum(tid).unwrap();
            assert_eq!(db.bp.stats().cow_clones, cow_before);
            assert_eq!(snapshot.as_slice(), before.as_slice());
            drop(snapshot);
            assert_eq!(result.slots_reclaimed, 1);
            assert_eq!(result.overflow_chains_freed, 1);
            assert_eq!(
                PageHeader::read_from(&db.disk.read_page(overflow).unwrap(), Some(overflow))
                    .unwrap()
                    .page_type,
                PageType::Free
            );
            db.checkpoint().unwrap();
            drop(db);
            let db = Database::open(&dir, cfg).unwrap();
            let txn = db.begin_txn();
            assert!(txn.get(tid, rids[0]).unwrap().is_none());
            for &rid in &rids[1..] {
                assert_eq!(
                    txn.get(tid, rid).unwrap().unwrap().values,
                    vec![Value::VarBytes(blob.clone()), Value::Int64(7)]
                );
            }
            assert_eq!(
                txn.scan_all_arrow(tid, None)
                    .unwrap()
                    .iter()
                    .map(|b| b.visible_count())
                    .sum::<usize>(),
                2
            );
            drop(txn);
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn pinned_root_rejects_drop_before_logging_or_changing_catalog() {
        let dir = std::env::temp_dir().join(format!("fdb_drop_preflight_{}", std::process::id()));
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        let table_id = db
            .create_table(
                "items",
                vec![ColumnDef::new("x", crate::DataType::Int32, false)],
            )
            .unwrap();
        let root = db.get_table_handle(table_id).unwrap().root_page();
        let pin = db.bp.fetch_read(root).unwrap();
        let before = db.wal.current_lsn();
        assert!(matches!(db.drop_table("items"), Err(Error::PagePinned(id)) if id == root));
        assert_eq!(db.table_id("items").unwrap(), table_id);
        assert_eq!(db.wal.current_lsn(), before);
        drop(pin);
        db.drop_table("items").unwrap();
        db.checkpoint().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn morsel_estimate_uses_full_occupancy_and_refreshes_after_vacuum() {
        let dir = std::env::temp_dir().join(format!("fdb_morsel_rows_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Database::open(&dir, config.clone()).unwrap();
        let table_id = db
            .create_table(
                "items",
                vec![ColumnDef::new("x", crate::DataType::VarChar, false)],
            )
            .unwrap();
        let range = RowId(0)..RowId(u64::MAX);
        let mut writer = db.begin_txn();
        let payload = Value::VarChar("x".repeat(900));
        let rows: Vec<_> = (0..600)
            .map(|_| writer.insert(table_id, vec![payload.clone()]).unwrap())
            .collect();
        writer.commit().unwrap();
        let plan = db.split_table_morsels(table_id, range.clone(), 4).unwrap();
        assert_eq!(plan.tree_height, 2);
        assert!((450..=810).contains(&plan.est_row_count), "{plan:?}");

        let reader = db.begin_txn();
        let small_range = rows[0]..rows[2];
        reader
            .scan_arrow(table_id, small_range, Some(&[]), false)
            .unwrap();
        assert_eq!(
            db.split_table_morsels(table_id, range.clone(), 4).unwrap(),
            plan
        );
        let total: usize = reader
            .scan_all_arrow(table_id, Some(&[]))
            .unwrap()
            .iter()
            .map(|batch| batch.batch().num_rows())
            .sum();
        assert_eq!(total, 600);
        drop(reader);
        assert_eq!(
            db.split_table_morsels(table_id, range.clone(), 4)
                .unwrap()
                .est_row_count,
            total
        );
        db.checkpoint().unwrap();
        drop(db);

        let db = Database::open(&dir, config).unwrap();
        let reopened = db.split_table_morsels(table_id, range.clone(), 4).unwrap();
        assert!(
            (450..=810).contains(&reopened.est_row_count),
            "{reopened:?}"
        );
        let mut writer = db.begin_txn();
        for row in rows.iter().step_by(2) {
            assert!(writer.delete(table_id, *row).unwrap());
        }
        writer.commit().unwrap();
        db.vacuum(table_id).unwrap();
        assert_eq!(
            db.split_table_morsels(table_id, range, 4)
                .unwrap()
                .est_row_count,
            300
        );
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn morsel_planning_takes_the_catalog_gate_before_resolving_the_table() {
        let dir = std::env::temp_dir().join(format!("fdb_morsel_admission_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                hint_sweeper: HintSweeperConfig {
                    enabled: false,
                    ..HintSweeperConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap();
        let table_id = db
            .create_table(
                "items",
                vec![ColumnDef::new("x", crate::DataType::Int32, false)],
            )
            .unwrap();
        let plan = std::thread::scope(|scope| {
            let catalog = db.catalog.write().unwrap();
            let reader = scope.spawn(|| db.split_table_morsels(table_id, RowId(0)..RowId(2), 1));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let gate_taken = loop {
                if db.checkpoint_gate.try_write().is_err() {
                    break true;
                }
                if std::time::Instant::now() >= deadline {
                    break false;
                }
                std::thread::yield_now();
            };
            drop(catalog);
            let plan = reader.join().unwrap().unwrap();
            assert!(
                gate_taken,
                "morsel planning must exclude exclusive catalog work"
            );
            plan
        });
        assert_eq!(plan.morsels, vec![RowId(0)..RowId(2)]);
        db.drop_table("items").unwrap();
        assert!(matches!(
            db.split_table_morsels(table_id, RowId(0)..RowId(2), 1),
            Err(Error::TableIdNotFound(id)) if id == table_id
        ));
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn drop_excludes_transaction_admission_until_catalog_removal() {
        let dir = std::env::temp_dir().join(format!("fdb_drop_admission_{}", std::process::id()));
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        db.create_table(
            "items",
            vec![ColumnDef::new("x", crate::DataType::Int32, false)],
        )
        .unwrap();

        let excludes_admission = std::thread::scope(|scope| {
            // Park DROP before the catalog write, with its transaction check underneath
            // the admission gate. That is the interval in which the old shared gate
            // allowed either begin method to register a new transaction.
            let catalog = db.catalog.read().unwrap();
            let dropper = scope.spawn(|| db.drop_table("items"));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut drop_started = false;
            while std::time::Instant::now() < deadline {
                if db.catalog_persist_lock.try_lock().is_err() {
                    drop_started = true;
                    break;
                }
                std::thread::yield_now();
            }
            let excludes_admission = db.checkpoint_gate.try_read().is_err();
            drop(catalog);
            dropper.join().unwrap().unwrap();
            assert!(drop_started, "DROP did not reach the catalog update");
            excludes_admission
        });

        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
        assert!(excludes_admission);
    }
    #[test]
    fn failed_checkpoint_io_preserves_committed_indexed_rows_on_reopen() {
        for sync_failure in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_checkpoint_io_{sync_failure}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = DbConfig {
                page_size: 8192,
                ..Default::default()
            };
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let (tid, indexes) = db
                .create_table_with_indexes(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                    vec![("i".into(), vec![0], true, false)],
                )
                .unwrap();
            db.checkpoint().unwrap();
            let mut txn = db.begin_txn();
            let rid = txn.insert(tid, vec![Value::Int64(42)]).unwrap();
            txn.commit().unwrap();
            let hook = if sync_failure {
                &db.disk.test_sync_hook
            } else {
                &db.disk.test_write_hook
            };
            *hook.lock().unwrap() = Some(Box::new(|| {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
            }));
            assert!(matches!(db.checkpoint(), Err(Error::Io(_))));
            drop(db);

            let reopened = Database::open(&dir, cfg).unwrap();
            let txn = reopened.begin_txn();
            assert_eq!(
                txn.get(tid, rid).unwrap().unwrap().values,
                vec![Value::Int64(42)]
            );
            assert_eq!(
                txn.index_get(indexes[0], &[Value::Int64(42)]).unwrap(),
                vec![rid]
            );
            drop(txn);
            reopened.checkpoint().unwrap();
            drop(reopened);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_compaction_spill_cannot_strand_the_overflow_pages_its_image_drops() {
        let dir = std::env::temp_dir().join(format!("fdb_strand_ovf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                ..Default::default()
            },
            group_commit: GroupCommitConfig {
                // Every page image crosses the spill threshold, so the compaction itself
                // is the operation whose write fails.
                auto_flush_bytes: 4096,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("memo", crate::DataType::VarChar, false)],
            )
            .unwrap();
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(tid, vec![Value::VarChar("x".repeat(cfg.page_size * 2))])
            .unwrap();
        txn.commit().unwrap();
        db.checkpoint().unwrap();
        let allocated = db.stats().total_pages_allocated;

        let mut txn = db.begin_txn();
        txn.delete(tid, rid).unwrap();
        txn.commit().unwrap();

        // The vacuum's compacted image drops the dead row's overflow references.
        *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
        }));
        assert!(matches!(db.vacuum(tid), Err(Error::Io(_))));

        // Flush whatever the failed vacuum left queued, then crash without a checkpoint.
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::VarChar("small".into())])
            .unwrap();
        txn.commit().unwrap();
        drop(db);

        // Recovery installs the compacted leaf, so it must retire the chain that image
        // abandons: three overflow pages that nothing references have to come back as
        // free pages rather than staying allocated forever.
        let reopened = Database::open(&dir, cfg).unwrap();
        let txn = reopened.begin_txn();
        assert!(txn.get(tid, rid).unwrap().is_none());
        drop(txn);
        for name in ["first", "second", "third"] {
            reopened
                .create_table(
                    name,
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
        }
        assert_eq!(reopened.stats().total_pages_allocated, allocated);
        reopened.checkpoint().unwrap();
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_catalog_wal_write_keeps_its_published_index_pages() {
        for sync_failure in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "fdb_catalog_io_{sync_failure}_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = DbConfig {
                page_size: 8192,
                group_commit: GroupCommitConfig {
                    // Root image fits; appending the catalog crosses the spill threshold.
                    auto_flush_bytes: 12_000,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            db.checkpoint().unwrap();
            let hook = if sync_failure {
                &db.wal.test_sync_hook
            } else {
                &db.wal.test_write_hook
            };
            *hook.lock().unwrap() = Some(Box::new(|| {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
            }));
            assert!(matches!(
                db.create_index("i", tid, vec![0], true),
                Err(Error::Io(_))
            ));
            // Once the catalog record is queued, an I/O failure has an uncertain outcome.
            // Keep the publication and its pages so a later flush cannot resurrect freed roots.
            assert!(db.index_exists("i"));
            let iid = db.all_indexes()[0].index_id;
            let mut txn = db.begin_txn();
            let rid = txn.insert(tid, vec![Value::Int64(7)]).unwrap();
            txn.commit().unwrap();
            drop(db);

            let reopened = Database::open(&dir, cfg).unwrap();
            assert!(reopened.index_exists("i"));
            let txn = reopened.begin_txn();
            assert_eq!(txn.index_get(iid, &[Value::Int64(7)]).unwrap(), vec![rid]);
            drop(txn);
            let mut txn = reopened.begin_txn();
            assert!(matches!(
                txn.insert(tid, vec![Value::Int64(7)]),
                Err(Error::UniqueViolation { .. })
            ));
            txn.abort().unwrap();
            reopened.checkpoint().unwrap();
            drop(reopened);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn resident_sweep_hints_rows_migrated_by_another_transactions_split() {
        use std::time::{Duration, Instant};

        let dir = std::env::temp_dir().join(format!("fdb_migrated_hints_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            buffer_pool_pages: 64,
            avg_varlen_budget: 200,
            sync_on_commit: false,
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                quiet_read_stamping: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("s", crate::DataType::VarChar, false)],
            )
            .unwrap();
        let handle = db.get_table_handle(tid).unwrap();
        let original_leaf = handle.root_page();
        let mut seed = db.begin_txn();
        let first = seed
            .insert(tid, vec![Value::VarChar("s".repeat(400))])
            .unwrap();
        for _ in 0..3 {
            seed.insert(tid, vec![Value::VarChar("s".repeat(400))])
                .unwrap();
        }
        seed.commit().unwrap();

        // Use the internal transaction state so the worker can be started only
        // after arranging the exact migration and the first, pre-commit sweep.
        let mut writer = TxnState::new(db.txn_mgr.begin(), db.records_deltas());
        for _ in 0..11 {
            writer
                .insert(&db, tid, vec![Value::VarChar("w".repeat(400))])
                .unwrap();
        }
        assert_eq!(writer.written_leaf_pages, HashSet::from([original_leaf]));
        let mut splitter = db.begin_txn();
        assert!(
            splitter
                .update(tid, first, &[(0, Value::VarChar("u".repeat(1024)))])
                .unwrap()
        );
        splitter.commit().unwrap();
        let sibling = PaxLeafRef::new(&db.bp.fetch_read(original_leaf).unwrap())
            .unwrap()
            .next_leaf();
        assert!(
            !sibling.is_none(),
            "the concurrent update must split the leaf"
        );
        assert_eq!(writer.written_leaf_pages, HashSet::from([original_leaf]));

        // The sibling has already been inspected while its migrated creator is
        // active. Such an inspection cannot stamp those slots or expose them.
        let inspected = db.hint_sweeper_stats().pages_inspected;
        db.hint_sweeper.on_quiet_scan_leaf(sibling);
        assert_eq!(db.hint_sweeper_stats().pages_inspected, inspected + 1);
        {
            let page = db.bp.fetch_read(sibling).unwrap();
            let leaf = PaxLeafRef::new(&page).unwrap();
            assert_eq!(leaf.active_delete_count(), 0);
            let migrated: Vec<_> = (0..leaf.slot_capacity())
                .filter(|&slot| {
                    leaf.is_occupied(slot) && leaf.xmins()[slot] == writer.snapshot.own_txn_id.0
                })
                .collect();
            assert!(
                !migrated.is_empty(),
                "the sibling must contain migrated rows"
            );
            let reader = db.begin_txn();
            let visibility = db.txn_mgr.build_visibility(&leaf, &reader.inner.snapshot);
            assert!(!visibility.used_fast_path);
            for slot in migrated {
                assert!(!crate::page::pax_leaf::bitmap_get(
                    leaf.xmin_hint_bitmap(),
                    slot
                ));
                assert!(!visibility.selection.contains(&(slot as u16)));
            }
        }

        db.hint_sweeper = HintSweeper::start(
            HintSweeperConfig {
                enabled: true,
                quiet_read_stamping: false,
                sweep_interval_ms: 10,
                batch_pages_per_tick: 64,
                ..Default::default()
            },
            Arc::clone(&db.bp),
            Arc::clone(&db.txn_mgr),
            Arc::clone(&db.checkpoint_gate),
        )
        .unwrap();
        // Commit enqueues only the original leaf, never the migrated sibling.
        writer.commit(&db).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let hinted = PaxLeafRef::new(&db.bp.fetch_read(sibling).unwrap())
                .unwrap()
                .all_occupied_xmin_hinted();
            if hinted || Instant::now() >= deadline {
                assert!(hinted, "resident sweep missed the migrated sibling");
                break;
            }
            // Reading page bytes directly does not enqueue a scan/point-read retry.
            std::thread::sleep(Duration::from_millis(1));
        }
        let before = db.stats();
        let reader = db.begin_txn();
        let batches = reader.scan_all_arrow(tid, None).unwrap();
        assert_eq!(
            db.split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
                .unwrap()
                .est_leaf_count,
            2
        );
        assert_eq!(batches.iter().map(|b| b.visible_count()).sum::<usize>(), 15);
        let after = db.stats();
        assert_eq!(
            after.visibility_fast_path_hits - before.visibility_fast_path_hits,
            1
        );
        drop(batches);
        drop(reader);
        drop(handle);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn leaf_split_preserves_hints_stamped_during_its_snapshot_window() {
        use crate::page::pax_leaf::PaxLayout;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!("fdb_split_hints_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                quiet_read_stamping: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let schema = db.table_schema(tid).unwrap();
        let capacity = PaxLayout::compute(8192, &schema, cfg.avg_varlen_budget)
            .unwrap()
            .slot_capacity;
        let mut txn = db.begin_txn();
        for i in 0..capacity {
            txn.insert(tid, vec![Value::Int64(i as i64)]).unwrap();
        }
        txn.commit().unwrap();

        // Force a sweep after the split takes its snapshot. A stamp must either be excluded
        // here or survive installation; otherwise these same slots are counted a second time.
        let attempted = Arc::new(AtomicBool::new(false));
        let handle = db.get_table_handle(tid).unwrap();
        let sweep_db = Arc::clone(&db);
        let attempted_hook = Arc::clone(&attempted);
        *handle.test_split_snapshot_hook.lock().unwrap() = Some(Box::new(move |pid| {
            attempted_hook.store(true, Ordering::SeqCst);
            sweep_db.hint_sweeper.on_quiet_scan_leaf(pid);
        }));
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(capacity as i64)])
            .unwrap();
        txn.commit().unwrap();
        assert!(attempted.load(Ordering::SeqCst));
        db.sweep_hints(tid).unwrap();
        assert_eq!(db.hint_sweeper_stats().slots_hinted, (capacity + 1) as u64);
        assert_eq!(db.sweep_hints(tid).unwrap().slots_hinted, 0);

        db.checkpoint().unwrap();
        drop(handle);
        drop(db);
        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.sweep_hints(tid).unwrap().slots_hinted, 0);
        let txn = reopened.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|batch| batch.visible_count())
            .sum();
        assert_eq!(rows, capacity + 1);
        drop(txn);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F1: `VACUUM` must not be able to delete a secondary index entry that an indexed writer
    /// revived while vacuum was between its liveness decision and its prune.
    ///
    /// The window is only reachable deterministically from inside the crate, through the
    /// private `test_vacuum_prune_hook` (the same approach as `WalManager`'s failure-injection
    /// unit tests), so this regression test lives here rather than in `tests/`.
    #[test]
    fn vacuum_cannot_prune_an_index_entry_a_writer_revived() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        use std::time::{Duration, Instant};

        let dir = std::env::temp_dir().join(format!("fdb_vacuum_revive_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            sync_on_commit: true,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let table_id = db
            .create_table(
                "accounts",
                vec![ColumnDef::new("k", crate::DataType::Int64, false)],
            )
            .unwrap();
        let index_id = db
            .create_index("accounts_k", table_id, vec![0], true)
            .unwrap();

        let row_id = {
            let mut txn = db.begin_txn();
            let row_id = txn.insert(table_id, vec![Value::Int64(0)]).unwrap();
            txn.commit().unwrap();
            row_id
        };
        // Move the row off key 0, leaving `(0, row_id)` stale but still physically present.
        {
            let mut txn = db.begin_txn();
            assert!(
                txn.update(table_id, row_id, &[(0, Value::Int64(1))])
                    .unwrap()
            );
            txn.commit().unwrap();
        }

        let paused = Arc::new(AtomicBool::new(false));
        let revived = Arc::new(AtomicBool::new(false));
        let revived_inside_window = Arc::new(AtomicBool::new(false));
        {
            let paused = Arc::clone(&paused);
            let revived = Arc::clone(&revived);
            let revived_inside_window = Arc::clone(&revived_inside_window);
            *db.test_vacuum_prune_hook.lock().unwrap() = Some(Box::new(move || {
                paused.store(true, AtomicOrdering::SeqCst);
                // Give the writer every chance to revive the key. With the exclusion in place
                // it cannot even start, so this wait is expected to run to its deadline.
                let deadline = Instant::now() + Duration::from_millis(500);
                while Instant::now() < deadline && !revived.load(AtomicOrdering::SeqCst) {
                    std::thread::yield_now();
                }
                revived_inside_window
                    .store(revived.load(AtomicOrdering::SeqCst), AtomicOrdering::SeqCst);
            }));
        }

        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !paused.load(AtomicOrdering::SeqCst) {
                    std::thread::yield_now();
                }
                let mut txn = db.begin_txn();
                assert!(
                    txn.update(table_id, row_id, &[(0, Value::Int64(0))])
                        .unwrap()
                );
                txn.commit().unwrap();
                revived.store(true, AtomicOrdering::SeqCst);
            });
            db.vacuum(table_id).unwrap();
        });

        assert!(
            !revived_inside_window.load(AtomicOrdering::SeqCst),
            "an indexed writer revived a key inside vacuum's decision-and-prune window"
        );

        let assert_consistent = |db: &Database| {
            let txn = db.begin_txn();
            let row = txn.get(table_id, row_id).unwrap().unwrap();
            assert_eq!(
                row.values,
                vec![Value::Int64(0)],
                "base row lost its revived key"
            );
            assert_eq!(
                txn.index_get(index_id, &[Value::Int64(0)]).unwrap(),
                vec![row_id],
                "the index lost the candidate for a live key"
            );
            drop(txn);
            let mut txn = db.begin_txn();
            let duplicate = txn.insert(table_id, vec![Value::Int64(0)]);
            assert!(
                matches!(duplicate, Err(Error::UniqueViolation { .. })),
                "UNIQUE validation accepted a duplicate of a live key: {duplicate:?}"
            );
            txn.abort().unwrap();
        };

        assert_consistent(&db);
        db.checkpoint().unwrap();
        drop(db);

        let reopened = Database::open(&dir, cfg).unwrap();
        assert_consistent(&reopened);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn crash_case_c2_durable_wal_commit_before_stage3_cdc_append_projects_on_reopen() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_c2_hook_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..Default::default()
        };

        let (tid, ts1, ts2) = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "events",
                    vec![ColumnDef::new("v", crate::DataType::Int64, false)],
                )
                .unwrap();
            let mut t1 = db.begin_txn();
            t1.insert(tid, vec![Value::Int64(10)]).unwrap();
            let ts1 = t1.commit().unwrap();

            // Inject C2: skip Stage 3 `cdc.append_committed` for t2 after `TxnCommit` is durable in WAL!
            *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| Ok(false)));
            let mut t2 = db.begin_txn();
            t2.insert(tid, vec![Value::Int64(20)]).unwrap();
            let ts2 = t2.commit().unwrap();

            // Live `cdc/` is missing ts2 right before crash!
            assert_eq!(db.cdc.last_commit_ts(), ts1);
            (tid, ts1, ts2)
        };

        // Reopen: WAL tail projection must restore ts2 into `cdc/` in strict commit_ts order!
        let db2 = Database::open(&dir, cfg).unwrap();
        assert_eq!(db2.cdc.last_commit_ts(), ts2);
        let mut reader = db2.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
        let b1 = reader.next_batch().unwrap().unwrap();
        let b2 = reader.next_batch().unwrap().unwrap();
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(b1.commit_ts, ts1);
        assert_eq!(b2.commit_ts, ts2);

        drop(reader);
        drop(db2);
        std::fs::remove_dir_all(dir).unwrap();
    }
    /// Regression for the permanent mid-stream CDC gap (F-002): a Stage 3 append failure at `T`
    /// used to leave `T` invisible to every consumer forever, because `T+1` appended cleanly and
    /// advanced `last_commit_ts` past the hole (reopen only projects `commit_ts > cdc_last_ts`).
    /// Now the first failure degrades the log, every later append is refused, and both frames
    /// come back in order on reopen.
    #[test]
    fn stage3_cdc_append_failure_leaves_no_silent_mid_stream_gap() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_stage3_fail_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..Default::default()
        };

        let (tid, rows, ts_t, ts_next) = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "events",
                    vec![ColumnDef::new("v", crate::DataType::Int64, false)],
                )
                .unwrap();
            let mut warm = db.begin_txn();
            warm.insert(tid, vec![Value::Int64(1)]).unwrap();
            let ts0 = warm.commit().unwrap();

            // T: make the Stage 3 CDC append fail with a retryable `Error::Io` cause.
            *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
                Err(Error::Io(std::io::Error::other(
                    "injected Stage 3 CDC append failure",
                )))
            }));
            let mut t = db.begin_txn();
            let txn_id_t = t.inner.snapshot.own_txn_id;
            let row_t = t.insert(tid, vec![Value::Int64(10)]).unwrap();
            let ts_t = match t.commit() {
                Err(Error::CommittedWithDegradedCdc {
                    txn_id, commit_ts, ..
                }) => {
                    assert_eq!(txn_id, txn_id_t);
                    commit_ts
                }
                other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
            };
            assert_eq!(ts_t, ts0 + 1);

            // T is committed and durable: its row is visible to a fresh snapshot.
            {
                let snap = db.begin_txn();
                assert!(
                    snap.get(tid, row_t).unwrap().is_some(),
                    "T must be committed"
                );
            }
            let degradation = db
                .cdc_degradation()
                .expect("T's failure must degrade the log");
            assert!(degradation.retryable, "an Error::Io cause heals on reopen");
            assert_eq!(degradation.at_commit_ts, ts_t);
            assert!(db.cdc_stats().degraded);
            assert_eq!(db.cdc.last_commit_ts(), ts0, "no frame may exist for T");

            // T+1: its frame must be *refused*, not silently appended past the hole.
            let mut t2 = db.begin_txn();
            let row_next = t2.insert(tid, vec![Value::Int64(20)]).unwrap();
            let ts_next = match t2.commit() {
                Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
                other => panic!("expected CommittedWithDegradedCdc for T+1, got {other:?}"),
            };
            assert_eq!(ts_next, ts_t + 1);
            assert_eq!(
                db.cdc.last_commit_ts(),
                ts0,
                "a degraded log must refuse to append past the gap"
            );
            assert_eq!(
                db.cdc_degradation().unwrap().at_commit_ts,
                ts_t,
                "the first degradation must keep naming the earliest gap"
            );
            (tid, vec![row_t, row_next], ts_t, ts_next)
        };

        // Reopen: the unprojected `wal.log` tail restores BOTH frames in order and heals the log.
        let db2 = Database::open(&dir, cfg).unwrap();
        assert!(!db2.cdc_stats().degraded);
        assert!(db2.cdc_degradation().is_none());
        assert_eq!(db2.cdc.last_commit_ts(), ts_next);
        let mut reader = db2.open_cdc_reader(ts_t, Some(vec![tid])).unwrap();
        let b1 = reader.next_batch().unwrap().unwrap();
        let b2 = reader.next_batch().unwrap().unwrap();
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(b1.commit_ts, ts_t);
        assert_eq!(b2.commit_ts, ts_next);
        {
            let snap = db2.begin_txn();
            for row in &rows {
                assert!(snap.get(tid, *row).unwrap().is_some());
            }
        }
        drop(reader);
        drop(db2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Companion to F-009's memory fix: the recovery buffering floor must never drop a frame the
    /// projection loop still needs. A commit whose Stage 3 CDC append was skipped (crash between
    /// the WAL fsync and the `.clog` append) is durable in `wal.log` but absent from the CDC log,
    /// so its `commit_ts` is above the reopened log's watermark and recovery must still
    /// materialise it — while the frames below the watermark stay unmaterialised. This is the
    /// property that makes `cdc_last_ts`, and not `MetaPageData::cdc_flushed_commit_ts`, the
    /// only safe predicate.
    #[test]
    fn recovery_still_materialises_the_cdc_frames_the_log_is_missing() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_tail_floor_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..DbConfig::default()
        };

        let (tid, row_skipped, ts_projected, ts_skipped) = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "events",
                    vec![ColumnDef::new("v", crate::DataType::Int64, false)],
                )
                .unwrap();
            let mut projected = db.begin_txn();
            projected.insert(tid, vec![Value::Int64(1)]).unwrap();
            let ts_projected = projected.commit().unwrap();

            // Crash between the WAL fsync and the `.clog` append: `Ok(false)` skips the append
            // without degrading the log, exactly as a process death there would leave it.
            *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| Ok(false)));
            let mut skipped = db.begin_txn();
            let row_skipped = skipped.insert(tid, vec![Value::Int64(2)]).unwrap();
            let ts_skipped = skipped.commit().unwrap();
            assert_eq!(
                db.cdc.last_commit_ts(),
                ts_projected,
                "the skipped commit must be absent from the CDC log"
            );
            assert!(db.cdc_degradation().is_none(), "a skip must not degrade");
            (tid, row_skipped, ts_projected, ts_skipped)
        };

        let db2 = Database::open(&dir, cfg).unwrap();
        let rec = db2.last_recovery().expect("reopen must run recovery");
        let materialised: Vec<u64> = rec
            .recovered_cdc_frames
            .iter()
            .map(|f| f.commit_ts())
            .collect();
        assert_eq!(
            materialised,
            vec![ts_skipped],
            "exactly the frame missing from the CDC log may be materialised \
             (projected frame {ts_projected} must be left in the WAL)"
        );

        // And it really was refilled, so the consumer sees a seamless stream.
        assert_eq!(db2.cdc.last_commit_ts(), ts_skipped);
        let mut reader = db2.open_cdc_reader(ts_skipped, Some(vec![tid])).unwrap();
        let batch = reader
            .next_batch()
            .unwrap()
            .expect("the refilled frame must be readable");
        assert_eq!(batch.commit_ts, ts_skipped);
        assert!(reader.next_batch().unwrap().is_none());
        {
            let snap = db2.begin_txn();
            assert!(snap.get(tid, row_skipped).unwrap().is_some());
        }

        drop(reader);
        drop(db2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Regression for F-004: with `cdc.enabled = false`, `create_cdc_slot_with_snapshot` used to
    /// take `commit_ddl_gate` for *read*, which excludes nothing, because commits hold the same
    /// shared lock. A transaction that had already reserved its `commit_ts` and decided "no CDC
    /// frame" then published *after* the slot had been pinned at the lower
    /// `published_commit_ts` — so it was in neither the consumer's snapshot nor its tail, and
    /// was permanently lost to that consumer. `snapshot + slot deltas` must equal the final
    /// table state, with zero gaps and zero duplicates.
    #[test]
    fn slot_creation_drains_commits_that_already_decided_not_to_record_cdc() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_slot_drain_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: true,
                    cdc: CdcConfig {
                        enabled: false,
                        ..CdcConfig::default()
                    },
                    ..DbConfig::default()
                },
            )
            .unwrap(),
        );
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut warm = db.begin_txn();
        let row_a = warm.insert(tid, vec![Value::Int64(1)]).unwrap();
        warm.commit().unwrap();
        assert!(
            !db.cdc.should_record(),
            "cdc is disabled and no slot exists yet"
        );

        // Park T in the F-004 window: `commit_ts` reserved, WAL durable, `record_cdc == false`,
        // nothing published, `commit_ddl_gate.read()` still held.
        let (parked_tx, parked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |ts| {
            parked_tx.send(ts).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        }));
        let writer = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let mut t = db.begin_txn();
                let row = t.insert(tid, vec![Value::Int64(2)]).unwrap();
                (row, t.commit().unwrap())
            })
        };
        let parked_ts = parked_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();

        // The consumer asks for a snapshot-aligned slot while T is reserved but unpublished.
        let (slot_tx, slot_rx) = std::sync::mpsc::channel();
        let consumer = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let created = db
                    .create_cdc_slot_with_snapshot("c", Some(vec![tid]))
                    .unwrap();
                slot_tx.send(created.0.acked_commit_ts).unwrap();
                created
            })
        };
        // Give slot creation a real chance to finish while T is parked. Pre-fix it did, pinning
        // the watermark below T's `commit_ts`; post-fix it is still blocked on the exclusive
        // gate. Either way T is released only afterwards, so the snapshot's contents below are a
        // deterministic consequence of which of the two happened.
        let pinned_before_t_published = slot_rx.recv_timeout(std::time::Duration::from_millis(300));

        release_tx.send(()).unwrap();
        let (row_b, ts_b) = writer.join().unwrap();
        assert_eq!(ts_b, parked_ts);
        let acked = match pinned_before_t_published {
            Ok(acked) => acked,
            Err(_) => slot_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap(),
        };
        let (_slot, snap) = consumer.join().unwrap();

        // T emitted no frame, so the only place it can be delivered is the snapshot.
        assert!(snap.get(tid, row_a).unwrap().is_some());
        assert!(
            snap.get(tid, row_b).unwrap().is_some(),
            "commit {ts_b} recorded no CDC frame, so losing it from the snapshot \
             (slot acked at {acked}) loses it from the consumer entirely"
        );
        assert!(
            acked >= ts_b,
            "the slot watermark ({acked}) must cover the drained commit ({ts_b})"
        );
        assert!(
            pinned_before_t_published.is_err(),
            "slot creation must block on the in-flight commit rather than pin a watermark \
             below it"
        );

        // Every commit that decides after the slot exists records a frame, cdc.enabled or not.
        assert!(db.cdc.should_record(), "the new slot pins recording on");
        let mut t2 = db.begin_txn();
        let row_c = t2.insert(tid, vec![Value::Int64(3)]).unwrap();
        let ts_c = t2.commit().unwrap();
        assert!(
            snap.get(tid, row_c).unwrap().is_none(),
            "C commits after the snapshot, so only the tail may deliver it"
        );

        let mut reader = db.open_cdc_slot("c").unwrap();
        let batch = reader
            .next_batch()
            .unwrap()
            .expect("C must be delivered by the slot tail");
        assert_eq!(batch.commit_ts, ts_c);
        assert!(
            reader.next_batch().unwrap().is_none(),
            "nothing may be delivered twice"
        );

        drop(reader);
        drop(snap);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A `CommittedWithDegradedCdc` commit must still run the caller's `finished` bookkeeping.
    /// Pre-fix `execute_commit_stages` dropped the CDC failure through `?` *before* returning to
    /// `TxnState::commit`, so `pending_deltas` were never cleared and the written leaf pages were
    /// never handed to the hint sweeper even though the transaction was committed and published.
    #[test]
    fn committed_with_degraded_cdc_still_finishes_the_transaction() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_degraded_bk_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                cdc: CdcConfig {
                    enabled: true,
                    ..CdcConfig::default()
                },
                sync_on_commit: true,
                ..Default::default()
            },
        )
        .unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();

        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
            Err(Error::Io(std::io::Error::other(
                "injected Stage 3 CDC append failure",
            )))
        }));
        // Drive `TxnState::commit` through the handle's fields so the transaction state stays
        // observable after the failing commit (`Transaction::commit` consumes the handle).
        let mut txn = db.begin_txn();
        let row = txn
            .inner
            .insert(txn.db, tid, vec![Value::Int64(7)])
            .unwrap();
        let err = txn.inner.commit(txn.db).unwrap_err();
        assert!(
            matches!(err, Error::CommittedWithDegradedCdc { .. }),
            "got {err:?}"
        );
        assert!(
            txn.inner.finished,
            "the transaction is committed, not pending"
        );
        assert!(
            txn.inner.pending_deltas.is_empty(),
            "commit() skipped clearing pending_deltas for a committed transaction"
        );
        assert!(
            txn.inner.written_leaf_pages.is_empty(),
            "commit() never handed the written leaf pages to the hint sweeper"
        );
        // Drop must not abort (or physically undo) an already-committed transaction.
        drop(txn);

        {
            let snap = db.begin_txn();
            assert!(
                snap.get(tid, row).unwrap().is_some(),
                "Drop undid a committed row"
            );
        }
        // Ordinary maintenance and reads keep working on a degraded-CDC database.
        db.vacuum(tid).unwrap();
        {
            let snap = db.begin_txn();
            assert_eq!(
                snap.get(tid, row).unwrap().unwrap().values[0],
                Value::Int64(7)
            );
        }
        assert!(db.cdc_stats().degraded);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-021: a panic in the Stage 3 CDC append must resolve the commit slot and advance the
    /// sequencer instead of poisoning it.
    ///
    /// Pre-fix the panic escaped `CommitSlotGuard::finish_ok` while `commit_publish_state` was
    /// held, so the mutex stayed poisoned (every later `commit()` panicked at
    /// `.lock().unwrap()`) *and* the slot was never resolved, so `next_publish_ts` never
    /// advanced and every other committer blocked on `commit_publish_cv` forever.
    #[test]
    fn stage3_cdc_append_panic_resolves_the_slot_without_poisoning_the_sequencer() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_panic_seq_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();

        // Both transactions are prepared up front so the second can enter Stage 3 while the
        // first is still inside it, holding the sequencer.
        let mut first = db.begin_txn();
        let first_row = first.insert(tid, vec![Value::Int64(10)]).unwrap();
        let mut second = db.begin_txn();
        let second_row = second.insert(tid, vec![Value::Int64(20)]).unwrap();

        let (entered, in_stage3) = std::sync::mpsc::channel();
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(move |_ts| {
            entered.send(()).unwrap();
            panic!("injected Stage 3 CDC append panic");
        }));

        let second_outcome = std::thread::scope(|scope| {
            let h1 = scope.spawn(move || first.commit());
            in_stage3.recv_timeout(Duration::from_secs(5)).unwrap();
            // (a) The panic surfaces to the committing caller rather than being swallowed.
            assert!(
                h1.join().is_err(),
                "the Stage 3 panic never reached the caller"
            );

            // (b) The sequencer is neither poisoned nor deadlocked.
            let (done, second_done) = std::sync::mpsc::channel();
            let h2 = scope.spawn(move || {
                let outcome = second.commit();
                done.send(()).unwrap();
                outcome
            });
            second_done
                .recv_timeout(Duration::from_secs(20))
                .expect("the second commit deadlocked on commit_publish_cv or panicked");
            h2.join().expect("the second commit panicked")
        });

        // The panicked `commit_ts` left an unconfirmed CDC frame, so the log is degraded and
        // the second commit is reported as committed-with-degraded-CDC. That is the F-002
        // contract, not a failure: refusing to append past the gap is what lets the reopen
        // below refill it from the `wal.log` logical tail.
        let second_ts = match second_outcome {
            Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
            other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
        };
        assert_eq!(second_ts, base_ts + 2, "commit_ts publication order broke");
        assert_eq!(db.latest_commit_ts(), base_ts + 2);
        let degradation = db
            .cdc
            .degradation()
            .expect("the panic must degrade the log");
        assert!(!degradation.retryable, "a panic is a permanent defect");
        assert_eq!(degradation.at_commit_ts, base_ts + 1);

        // (c) Neither transaction's rows were undone: both were published before the panic and
        // before the refused append respectively.
        {
            let snap = db.begin_txn();
            assert_eq!(
                snap.get(tid, first_row).unwrap().unwrap().values[0],
                Value::Int64(10),
                "the panicking transaction's committed rows were undone"
            );
            assert_eq!(
                snap.get(tid, second_row).unwrap().unwrap().values[0],
                Value::Int64(20)
            );
        }
        // Dropping the database after a Stage 3 panic must not panic either.
        drop(db);

        // A reopen heals the stream: both frames come back from the WAL logical tail in order.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert!(reopened.cdc.degradation().is_none());
        assert_eq!(reopened.cdc.last_commit_ts(), base_ts + 2);
        let mut reader = reopened
            .open_cdc_reader(base_ts + 1, Some(vec![tid]))
            .unwrap();
        let b1 = reader.next_batch().unwrap().unwrap();
        let b2 = reader.next_batch().unwrap().unwrap();
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(b1.commit_ts, base_ts + 1);
        assert_eq!(b2.commit_ts, base_ts + 2);
        drop(reader);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-036: a panic that poisons `CdcLog::inner` must not turn every later `CdcLog` call --
    /// `CdcLog::close()` from `impl Drop for Database` above all -- into a panic.
    ///
    /// Pre-fix all 29 `inner.lock().unwrap()` sites propagated the poison, so the log was
    /// unusable for the rest of the session and `Database::drop` panicked *inside* `Drop`
    /// (which aborts the process outright when it happens during an unwind). The recovery is
    /// not a silent one: it fails the log closed through the same degradation machinery a
    /// failed append uses, so a reopen can heal the stream.
    #[test]
    fn a_panic_poisoning_the_cdc_log_degrades_it_instead_of_wedging_the_database() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_poison_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut healthy = db.begin_txn();
        let healthy_row = healthy.insert(tid, vec![Value::Int64(1)]).unwrap();
        let ts1 = healthy.commit().unwrap();
        assert_eq!(db.cdc.last_commit_ts(), ts1);

        // Poison `inner` the only way it can be poisoned: a panic while it is held.
        let poisoned = catch_unwind(AssertUnwindSafe(|| db.cdc.test_poison_inner()));
        assert!(poisoned.is_err(), "the test panic did not unwind");

        // (a) Later `CdcLog` calls return instead of panicking.
        assert_eq!(db.cdc.last_commit_ts(), ts1);
        let stats = db.cdc_stats();
        assert!(stats.degraded);
        assert!(!stats.degraded_retryable);
        // (b) The log reports itself degraded, naming the panic, permanently.
        let degradation = db.cdc.degradation().expect("poison must degrade the log");
        assert!(!degradation.retryable, "a panic is a permanent defect");
        assert!(
            degradation.reason.contains("panic"),
            "the recorded reason must name the panic: {}",
            degradation.reason
        );
        assert_eq!(degradation.at_commit_ts, ts1);
        // Idempotent: repeated acquisitions keep the first reason and stay degraded.
        assert_eq!(db.cdc.degradation().unwrap().reason, degradation.reason);

        // (c) Live appends are refused, so the committing transaction is reported as
        // committed-with-degraded-CDC and no frame is appended past the gap.
        let mut blocked = db.begin_txn();
        let blocked_row = blocked.insert(tid, vec![Value::Int64(2)]).unwrap();
        let ts2 = match blocked.commit() {
            Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
            other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
        };
        assert_eq!(ts2, ts1 + 1);
        assert_eq!(
            db.cdc.last_commit_ts(),
            ts1,
            "a refused append must not advance last_commit_ts past the gap"
        );

        // (d) Dropping the `Database` runs `CdcLog::close()` on the poisoned mutex and must
        // neither panic nor abort.
        let dropped = catch_unwind(AssertUnwindSafe(|| drop(db)));
        assert!(
            dropped.is_ok(),
            "Database::drop panicked on a poisoned CdcLog"
        );

        // (e) A reopen heals the stream: a fresh `CdcLog` starts undegraded and the WAL-tail
        // projection restores the frame the poisoned session refused.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert!(reopened.cdc.degradation().is_none(), "reopen must heal");
        assert!(!reopened.cdc_stats().degraded);
        assert_eq!(reopened.cdc.last_commit_ts(), ts2);
        let mut reader = reopened.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
        let b1 = reader.next_batch().unwrap().unwrap();
        let b2 = reader.next_batch().unwrap().unwrap();
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(b1.commit_ts, ts1);
        assert_eq!(b2.commit_ts, ts2);
        drop(reader);
        // Both transactions' rows survived the poisoning.
        {
            let snap = reopened.begin_txn();
            assert_eq!(
                snap.get(tid, healthy_row).unwrap().unwrap().values[0],
                Value::Int64(1)
            );
            assert_eq!(
                snap.get(tid, blocked_row).unwrap().unwrap().values[0],
                Value::Int64(2)
            );
        }
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Regression for F-016: when a DDL's catalog install fails, its already-published CDC
    /// `commit_ts` used to vanish from the live stream with no error and no record. The install
    /// outcome is *uncertain*, so the frame must not be appended speculatively -- instead the log
    /// is degraded naming the DDL `commit_ts`, and a reopen re-projects the event from `wal.log`.
    #[test]
    fn failed_ddl_catalog_install_degrades_cdc_instead_of_dropping_the_event() {
        let dir = std::env::temp_dir().join(format!("fdb_cdc_ddl_install_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            cdc: CdcConfig {
                enabled: true,
                ..CdcConfig::default()
            },
            sync_on_commit: true,
            ..Default::default()
        };

        let (tid, ddl_ts, txn_ts) = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "evolve",
                    vec![ColumnDef::new("a", crate::DataType::Int64, false)],
                )
                .unwrap();
            let mut warm = db.begin_txn();
            warm.insert(tid, vec![Value::Int64(1)]).unwrap();
            warm.commit().unwrap();

            // Fail the `wal.flush_up_to` inside `install_logged_catalog_image` for the ALTER.
            *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
                Err(std::io::Error::other(
                    "injected catalog install flush failure",
                ))
            }));
            let err = db
                .alter_table_add_column(tid, ColumnDef::new("b", crate::DataType::Int64, true))
                .unwrap_err();
            assert!(
                matches!(err, Error::Io(_)),
                "the install error must be returned unchanged, got {err:?}"
            );

            let degradation = db
                .cdc_degradation()
                .expect("a dropped DDL frame must degrade the CDC log");
            assert!(degradation.retryable, "an Error::Io cause heals on reopen");
            assert!(
                degradation
                    .reason
                    .contains(&degradation.at_commit_ts.to_string()),
                "the reason must name the DDL commit_ts: {}",
                degradation.reason
            );
            let ddl_ts = degradation.at_commit_ts;

            // A later commit flushes the queued `LogicalDdl` record; its own frame is refused
            // because the log is already degraded.
            let mut t = db.begin_txn();
            t.insert(tid, vec![Value::Int64(2), Value::Null]).unwrap();
            let txn_ts = match t.commit() {
                Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
                other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
            };
            assert!(txn_ts > ddl_ts);
            (tid, ddl_ts, txn_ts)
        };

        // Reopen heals the log and delivers the DDL event that used to be dropped silently.
        let db2 = Database::open(&dir, cfg).unwrap();
        assert!(!db2.cdc_stats().degraded, "a reopen must heal the gap");
        let mut reader = db2.open_cdc_reader(ddl_ts, Some(vec![tid])).unwrap();
        let ddl = reader.next_batch().unwrap().unwrap();
        assert_eq!(ddl.commit_ts, ddl_ts);
        assert!(
            matches!(
                ddl.entries[0],
                crate::CdcEntry::Ddl(crate::CdcDdlEvent::AddColumn { .. })
            ),
            "expected the AddColumn DDL event, got {:?}",
            ddl.entries[0]
        );
        let data = reader.next_batch().unwrap().unwrap();
        assert_eq!(data.commit_ts, txn_ts);
        drop(reader);
        drop(db2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Regression for F-015: with `cdc.enabled = false`, no durable slot and no registered view,
    /// nothing in the process can consume logical Z-set deltas, so a mutating transaction must
    /// not hold a second in-memory copy of every row it touches. `prepare_commit_deltas` threw
    /// that buffer away unread; now it is never built. The mutations and the commit are
    /// unaffected.
    #[test]
    fn deltas_are_not_buffered_when_nothing_can_consume_them() {
        let dir = std::env::temp_dir().join(format!("fdb_f015_skip_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                cdc: CdcConfig {
                    enabled: false,
                    ..CdcConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        assert!(
            !db.records_deltas(),
            "cdc is disabled and there is no slot or view to consume deltas"
        );

        let mut seed = db.begin_txn();
        let kept = seed.insert(tid, vec![Value::Int64(1)]).unwrap();
        let removed = seed.insert(tid, vec![Value::Int64(2)]).unwrap();
        assert!(
            seed.inner.pending_deltas.is_empty(),
            "two inserts buffered logical deltas nothing can consume"
        );
        assert!(seed.inner.dropped_deltas);
        assert_eq!(seed.inner.delta_rows, 2, "the drops are still counted");
        assert_eq!(seed.inner.delta_bytes, 0);
        seed.commit().unwrap();

        let mut txn = db.begin_txn();
        assert!(txn.update(tid, kept, &[(0, Value::Int64(7))]).unwrap());
        assert!(txn.delete(tid, removed).unwrap());
        assert!(
            txn.inner.pending_deltas.is_empty(),
            "an update (retraction + insertion) and a delete buffered logical deltas \
             nothing can consume"
        );
        assert_eq!(txn.inner.delta_rows, 3);
        txn.commit().unwrap();

        let snap = db.begin_txn();
        assert_eq!(
            snap.get(tid, kept).unwrap().unwrap().values,
            vec![Value::Int64(7)]
        );
        assert!(snap.get(tid, removed).unwrap().is_none());
        drop(snap);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn snapshot_weight_total(snap: &crate::exec::spill::SpineSnapshot) -> i64 {
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let mut total = 0i64;
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            total += match eb.weights_slice() {
                Some(ws) => ws.iter().sum::<i64>(),
                None => eb.num_rows() as i64,
            };
        }
        total
    }

    fn view_test_db(label: &str, group_commit: bool) -> (PathBuf, Database, TableId) {
        let dir = std::env::temp_dir().join(format!(
            "fdb_view_pub_{label}_{group_commit}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                sync_on_commit: true,
                group_commit: GroupCommitConfig {
                    enabled: group_commit,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        (dir, db, table)
    }

    /// F-001: an enrollment that races a publication either sees the old snapshot and receives
    /// the event, or sees the new snapshot and receives nothing for that commit.
    #[test]
    fn view_cdc_enrollment_during_publication_has_no_duplicate_or_gap() {
        let cases = [
            ("tier1", true, "SELECT n FROM t", ViewRefreshMode::Sync),
            ("tier2", false, "SELECT n FROM t", ViewRefreshMode::Sync),
            (
                "exact",
                true,
                "SELECT n, COUNT(*) AS c FROM t GROUP BY n",
                ViewRefreshMode::Sync,
            ),
            ("async", true, "SELECT n FROM t", ViewRefreshMode::Async),
        ];
        for (label, group_commit, sql, mode) in cases {
            let (dir, db, table) = view_test_db(label, group_commit);
            let view = db.create_materialized_view("v", sql, mode).unwrap();
            let (paused_tx, paused_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            view.set_test_publication_hook(Box::new(move || {
                paused_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
            let db = Arc::new(db);
            let writer_db = Arc::clone(&db);
            let writer = std::thread::spawn(move || {
                let mut txn = writer_db.begin_txn();
                txn.insert(table, vec![Value::Int64(7)]).unwrap();
                txn.commit().unwrap()
            });
            paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let enroll_db = Arc::clone(&db);
            let enroller =
                std::thread::spawn(move || enroll_db.open_view_cdc_reader_with_snapshot("v"));
            std::thread::sleep(Duration::from_millis(50));
            release_tx.send(()).unwrap();
            let commit_ts = writer.join().unwrap();
            let (mut reader, snap) = enroller.join().unwrap().unwrap();
            if mode == ViewRefreshMode::Async {
                assert!(
                    db.wait_for_view_commit_ts("v", commit_ts, Some(Duration::from_secs(10)))
                        .unwrap()
                );
            }
            let start = snapshot_weight_total(&snap);
            let mut tail = 0i64;
            while let Some(batch) = reader.next_batch().unwrap() {
                assert!(batch.commit_ts <= commit_ts);
                for entry in batch.entries {
                    if let crate::cdc::CdcEntry::ViewZSetDelta { delta, .. } = entry {
                        tail += snapshot_weight_total(&delta);
                    }
                }
            }
            assert_eq!(
                start + tail,
                1,
                "{label}: snapshot plus tail must hold one row"
            );
            assert_eq!(
                start, 1,
                "{label}: enrollment waits for the publication boundary"
            );
            drop(reader);
            drop(view);
            drop(Arc::try_unwrap(db).ok().unwrap());
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// F-004: the synchronous barrier stays pending until Stage 3 has applied the view.
    #[test]
    fn sync_view_barrier_waits_for_view_publication() {
        for group_commit in [true, false] {
            let (dir, db, table) = view_test_db("barrier", group_commit);
            db.create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Sync)
                .unwrap();
            let target = db.latest_commit_ts() + 1;
            let (paused_tx, paused_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            *db.test_apply_views_hook.lock().unwrap() = Some(Box::new(move || {
                paused_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let mut txn = db.begin_txn();
                    txn.insert(table, vec![Value::Int64(1)]).unwrap();
                    txn.commit().unwrap()
                });
                paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                assert!(db.latest_commit_ts() >= target, "MVCC already published");
                assert!(db.view_applied_commit_ts("v").unwrap() < target);
                assert!(
                    !db.wait_for_view_commit_ts("v", target, Some(Duration::from_millis(100)))
                        .unwrap()
                );
                assert_eq!(
                    db.get_view("v").unwrap().materialize_rows().unwrap().len(),
                    0
                );
                release_tx.send(()).unwrap();
                assert_eq!(writer.join().unwrap(), target);
            });
            assert!(db.wait_for_view_commit_ts("v", target, None).unwrap());
            assert!(db.view_applied_commit_ts("v").unwrap() >= target);
            assert_eq!(
                db.get_view("v").unwrap().materialize_rows().unwrap().len(),
                1
            );
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// F-004: a no-timeout barrier on a future commit returns promptly when the view is dropped.
    #[test]
    fn sync_view_barrier_without_timeout_returns_after_drop() {
        let (dir, db, _table) = view_test_db("barrier_drop", true);
        db.create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let target = db.latest_commit_ts() + 100;
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                done_tx
                    .send(db.wait_for_view_commit_ts("v", target, None))
                    .unwrap();
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(db.drop_view("v").unwrap());
            let outcome = done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(!outcome.unwrap());
        });
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-001: enrollment during a coalesced async step waits for that step, so no subscriber
    /// receives one event spanning several source commits.
    #[test]
    fn view_cdc_enrollment_waits_for_coalesced_async_step() {
        let (dir, db, table) = view_test_db("coalesce", true);
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let (step_tx, step_rx) = std::sync::mpsc::channel::<usize>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let arm = |tx: std::sync::mpsc::Sender<usize>| {
            let rx = Arc::clone(&release_rx);
            view.set_test_async_step_hook(Box::new(move |count| {
                tx.send(count).unwrap();
                rx.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));
        };
        arm(step_tx.clone());
        let insert = |n: i64| {
            let mut txn = db.begin_txn();
            txn.insert(table, vec![Value::Int64(n)]).unwrap();
            txn.commit().unwrap()
        };
        insert(1);
        assert_eq!(step_rx.recv_timeout(Duration::from_secs(10)).unwrap(), 1);
        insert(2);
        let last = insert(3);
        arm(step_tx.clone());
        release_tx.send(()).unwrap();
        assert_eq!(step_rx.recv_timeout(Duration::from_secs(10)).unwrap(), 2);
        std::thread::scope(|scope| {
            let enroller = scope.spawn(|| db.open_view_cdc_reader_with_snapshot("v").unwrap());
            std::thread::sleep(Duration::from_millis(50));
            assert!(
                !enroller.is_finished(),
                "enrollment waits for the coalesced step"
            );
            release_tx.send(()).unwrap();
            let (mut reader, snap) = enroller.join().unwrap();
            assert_eq!(snapshot_weight_total(&snap), 3);
            assert!(reader.next_batch().unwrap().is_none());
        });
        assert!(
            db.wait_for_view_commit_ts("v", last, Some(Duration::from_secs(10)))
                .unwrap()
        );
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Commit a transaction whose logical delta cancels to nothing, so Stage 3 emits no CDC
    /// frame (`note_empty_commit`).
    fn commit_frameless(db: &Database, table: TableId) -> u64 {
        let mut txn = db.begin_txn();
        let row = txn.insert(table, vec![Value::Int64(-1)]).unwrap();
        assert!(txn.delete(table, row).unwrap());
        txn.commit().unwrap()
    }

    /// Commit one row whose Stage 3 CDC append fails, returning its (visible) `commit_ts`.
    fn commit_with_lost_cdc_frame(db: &Database, table: TableId, n: i64) -> u64 {
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
            Err(Error::Io(std::io::Error::other(
                "injected Stage 3 CDC append failure",
            )))
        }));
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(n)]).unwrap();
        match txn.commit() {
            Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
            other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
        }
    }

    /// F-002: a later frameless commit raises the observed head past a commit whose CDC frame
    /// was lost. The async worker must not treat that as proof the lost commit was empty: the
    /// barrier fails with a gap error and the view stays below the lost commit.
    #[test]
    fn async_view_barrier_fails_instead_of_crossing_lost_cdc_frame_after_empty_commit() {
        let (dir, db, table) = view_test_db("f002_empty", true);
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(1)]).unwrap();
        let applied = txn.commit().unwrap();
        assert!(
            db.wait_for_view_commit_ts("v", applied, Some(Duration::from_secs(10)))
                .unwrap()
        );

        let lost = commit_with_lost_cdc_frame(&db, table, 2);
        let empty = commit_frameless(&db, table);
        assert!(empty > lost);

        for target in [lost, empty] {
            let err = db
                .wait_for_view_commit_ts("v", target, Some(Duration::from_secs(10)))
                .expect_err("a barrier across a lost CDC frame must fail, not succeed or hang");
            assert!(err.to_string().contains("CDC log gap"), "{err}");
        }
        assert!(
            view.applied_commit_ts() < lost,
            "the view advanced across the lost commit {lost}: {}",
            view.applied_commit_ts()
        );
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 1);
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-002: a new async view's seed watermark is not commit activity, so registering it
    /// after a lost CDC frame must not let an existing async view skip that frame. The new view
    /// is seeded from MVCC and therefore does contain the lost commit's row.
    #[test]
    fn async_view_seed_watermark_does_not_let_another_view_cross_lost_cdc_frame() {
        let (dir, db, table) = view_test_db("f002_seed", true);
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let lost = commit_with_lost_cdc_frame(&db, table, 5);
        let seeded = db
            .create_materialized_view("v2", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        assert!(seeded.applied_commit_ts() >= lost);
        assert_eq!(snapshot_weight_total(&seeded.snapshot_output()), 1);
        assert!(seeded.last_error().is_none());

        let err = db
            .wait_for_view_commit_ts("v", lost, Some(Duration::from_secs(10)))
            .expect_err("a barrier across a lost CDC frame must fail");
        assert!(err.to_string().contains("CDC log gap"), "{err}");
        assert!(view.applied_commit_ts() < lost);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 0);
        drop((view, seeded));
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-003: on a log that has never recorded a frame, a frameless commit right after an async
    /// view's seed followed by the first real frame must not expire the view's reader -- the
    /// frameless commit is not lost history.
    #[test]
    fn async_view_survives_frameless_commit_before_first_cdc_frame() {
        let (dir, db, table) = view_test_db("f003", true);
        assert_eq!(db.cdc.min_available_commit_ts(), 0, "no frame recorded yet");
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
            started_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let seed_ts = view.applied_commit_ts();
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let empty = commit_frameless(&db, table);
        assert_eq!(empty, seed_ts + 1);
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(9)]).unwrap();
        let first_frame = txn.commit().unwrap();
        assert!(
            db.cdc.min_available_commit_ts() <= empty,
            "the frameless commit {empty} was reported as unavailable history"
        );
        release_tx.send(()).unwrap();

        assert!(
            db.wait_for_view_commit_ts("v", first_frame, Some(Duration::from_secs(10)))
                .unwrap()
        );
        assert!(view.last_error().is_none(), "{:?}", view.last_error());
        assert_eq!(
            view.materialize_rows().unwrap(),
            vec![vec![Value::Int64(9)]]
        );
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Open a database whose CDC log retains only a few small segments, create async view `v`
    /// over `t` with its worker parked before its first read, and commit until retention has
    /// evicted history the worker still needs. Returns the release sender and the last commit.
    fn async_view_behind_retention(
        label: &str,
    ) -> (
        PathBuf,
        Database,
        Arc<MaterializedView>,
        std::sync::mpsc::Sender<()>,
        u64,
    ) {
        let dir =
            std::env::temp_dir().join(format!("fdb_view_term_{label}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(
            &dir,
            DbConfig {
                sync_on_commit: true,
                cdc: CdcConfig {
                    enabled: true,
                    segment_size_bytes: 512,
                    max_retention_bytes: 2048,
                    ..CdcConfig::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
            started_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }));
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let seed_ts = view.applied_commit_ts();
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let mut last = seed_ts;
        for i in 0..2_000i64 {
            if db.cdc_stats().min_available_commit_ts > seed_ts + 1 {
                break;
            }
            let mut txn = db.begin_txn();
            for j in 0..16 {
                txn.insert(table, vec![Value::Int64(i * 16 + j)]).unwrap();
            }
            last = txn.commit().unwrap();
        }
        assert!(
            db.cdc_stats().min_available_commit_ts > seed_ts + 1,
            "retention never evicted the parked view's history"
        );
        (dir, db, view, release_tx, last)
    }

    /// F-024: a base CDC expiration that terminates the async worker reaches the barrier as the
    /// typed `CdcSlotExpired`, not a stringified `SqlExec`.
    #[test]
    fn async_view_barrier_reports_typed_cdc_slot_expired() {
        let (dir, db, view, release_tx, last) = async_view_behind_retention("barrier");
        release_tx.send(()).unwrap();
        match db.wait_for_view_commit_ts("v", last, Some(Duration::from_secs(10))) {
            Err(Error::CdcSlotExpired { slot, .. }) => assert_eq!(slot, "view:v"),
            other => panic!("expected CdcSlotExpired, got {other:?}"),
        }
        // A barrier issued after the failure sees the same typed error, and `last_error` keeps
        // its human-readable form.
        assert!(matches!(
            view.wait_for_commit_ts(last, None),
            Err(Error::CdcSlotExpired { .. })
        ));
        assert!(
            view.last_error()
                .is_some_and(|e| e.contains("evicted") && e.contains("view:v")),
            "{:?}",
            view.last_error()
        );
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-024: a view CDC tail blocked with no timeout wakes with the worker's typed terminal
    /// error instead of hanging until DROP.
    #[test]
    fn view_cdc_tail_without_timeout_wakes_with_worker_terminal_error() {
        let (dir, db, view, release_tx, _last) = async_view_behind_retention("tail");
        let mut reader = db.open_view_cdc_reader("v").unwrap();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let tail = std::thread::spawn(move || {
            let res = reader.next_batch_blocking(None);
            result_tx.send(res.map(|b| b.map(|b| b.commit_ts))).unwrap();
            reader
        });
        std::thread::sleep(Duration::from_millis(50));
        release_tx.send(()).unwrap();
        match result_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Err(Error::CdcSlotExpired { slot, .. })) => assert_eq!(slot, "view:v"),
            Ok(other) => panic!("expected CdcSlotExpired, got {other:?}"),
            Err(_) => panic!("view CDC tail stayed blocked after the async worker failed"),
        }
        let mut reader = tail.join().unwrap();
        // The terminal state is sticky for every later poll.
        assert!(matches!(
            reader.next_batch(),
            Err(Error::CdcSlotExpired { .. })
        ));
        drop(reader);
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-024: DROP's stop flag reaches an in-flight window partition replay, which aborts with
    /// nothing published, so DROP does not wait for the whole replay and the worker exits
    /// without recording an error.
    #[test]
    fn drop_view_cancels_in_flight_async_window_replay() {
        let (dir, db, table) = view_test_db("f024_drop", true);
        let view = db
            .create_materialized_view(
                "w",
                "SELECT n, ROW_NUMBER() OVER (ORDER BY n) AS rn FROM t",
                ViewRefreshMode::Async,
            )
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(1)]).unwrap();
        let first = txn.commit().unwrap();
        assert!(
            db.wait_for_view_commit_ts("w", first, Some(Duration::from_secs(10)))
                .unwrap()
        );
        let applied_before = view.applied_commit_ts();
        let steps_before = view.steps();
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 1);

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        view.set_test_window_replay_hook(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }));
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(2)]).unwrap();
        txn.commit().unwrap();
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        std::thread::scope(|scope| {
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let db = &db;
            scope.spawn(move || {
                let dropped = db.drop_view("w");
                done_tx.send(dropped).unwrap();
            });
            // `drop_view` marks the view dropped, then raises the stop flag and joins.
            let deadline = Instant::now() + Duration::from_secs(10);
            while !view.is_dropped() {
                assert!(Instant::now() < deadline, "drop_view never started");
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(100));
            release_tx.send(()).unwrap();
            assert!(
                done_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("drop_view did not complete")
                    .unwrap()
            );
        });
        assert_eq!(view.applied_commit_ts(), applied_before);
        assert_eq!(view.steps(), steps_before);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 1);
        assert!(view.last_error().is_none(), "{:?}", view.last_error());
        drop(view);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn stage3_test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fdb_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn reset_stage3_alloc_probe(db: &Database) {
        db.test_stage3_view_allocs.store(0, AtomicOrdering::SeqCst);
        db.test_stage3_view_applies.store(0, AtomicOrdering::SeqCst);
    }

    fn stage3_alloc_probe(db: &Database) -> (u64, u64) {
        (
            db.test_stage3_view_allocs.load(AtomicOrdering::SeqCst),
            db.test_stage3_view_applies.load(AtomicOrdering::SeqCst),
        )
    }

    /// F-005: Tier-1 reservations that publish in the reverse of their reservation order must
    /// still find enough pre-WAL capacity, and Stage-3 publication (including evicting a slow
    /// view CDC subscriber) must not allocate at all.
    #[test]
    fn stage3_tier1_reordered_group_commits_publish_without_allocating() {
        let dir = stage3_test_dir("stage3_tier1_no_alloc");
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let view = db
            .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(
            view.commit_mode(),
            crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
        );
        // One subscriber that the second publication evicts, and one that keeps up.
        view.set_cdc_buffer_limits(1, usize::MAX);
        let mut evicted_reader = db.open_view_cdc_reader("lin").unwrap();
        view.set_cdc_buffer_limits(16, usize::MAX);
        let mut live_reader = db.open_view_cdc_reader("lin").unwrap();

        // A reserves first (from an empty L0) and parks before Stage 1, so B and C reserve
        // later yet publish first.
        let mut a = db.begin_txn();
        a.insert(table, vec![Value::Int64(1)]).unwrap();
        let (parked_tx, parked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
            parked_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        reset_stage3_alloc_probe(&db);
        let (ts_a, ts_b, ts_c) = std::thread::scope(|scope| {
            let a = scope.spawn(move || a.commit().unwrap());
            parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(view.in_flight_reservations(), 1);
            let mut b = db.begin_txn();
            b.insert(table, vec![Value::Int64(2)]).unwrap();
            let ts_b = b.commit().unwrap();
            let mut c = db.begin_txn();
            c.insert(table, vec![Value::Int64(3)]).unwrap();
            let ts_c = c.commit().unwrap();
            assert_eq!(view.steps(), 2, "B and C published while A was parked");
            release_tx.send(()).unwrap();
            (a.join().unwrap(), ts_b, ts_c)
        });
        assert!(ts_b < ts_c && ts_c < ts_a, "A must publish last");
        assert_eq!(
            stage3_alloc_probe(&db),
            (0, 3),
            "Stage-3 Tier-1 publication allocated"
        );

        assert_eq!(view.in_flight_reservations(), 0);
        assert_eq!(view.steps(), 3);
        assert_eq!(view.applied_commit_ts(), ts_a);
        assert_eq!(view.spine_stats().mem_runs, 3);
        let mut rows = view.materialize_rows().unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int64(n) => n,
            _ => unreachable!(),
        });
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)]
            ]
        );
        for ts in [ts_b, ts_c, ts_a] {
            assert_eq!(live_reader.next_batch().unwrap().unwrap().commit_ts, ts);
        }
        assert!(matches!(
            evicted_reader.next_batch(),
            Err(Error::CdcSlotExpired { .. })
        ));
        drop((evicted_reader, live_reader, view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-005: Tier-2 exact publication of a stateful aggregate view, with one subscriber being
    /// evicted, performs no allocation at Stage 3 (with and without group commit).
    #[test]
    fn stage3_tier2_exact_publish_and_cdc_eviction_do_not_allocate() {
        for enabled in [true, false] {
            let dir = stage3_test_dir(&format!("stage3_tier2_no_alloc_{enabled}"));
            let config = DbConfig {
                sync_on_commit: true,
                group_commit: GroupCommitConfig {
                    enabled,
                    ..Default::default()
                },
                ..Default::default()
            };
            let db = Database::open(&dir, config).unwrap();
            let table = db
                .create_table(
                    "t",
                    vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                )
                .unwrap();
            let view = db
                .create_materialized_view(
                    "agg",
                    "SELECT n, COUNT(*) AS c FROM t GROUP BY n",
                    ViewRefreshMode::Sync,
                )
                .unwrap();
            assert_ne!(
                view.commit_mode(),
                crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
            );
            view.set_cdc_buffer_limits(1, usize::MAX);
            let mut evicted_reader = db.open_view_cdc_reader("agg").unwrap();
            view.set_cdc_buffer_limits(16, usize::MAX);
            let mut live_reader = db.open_view_cdc_reader("agg").unwrap();

            reset_stage3_alloc_probe(&db);
            let mut tss = Vec::new();
            for n in [1, 1, 2] {
                let mut txn = db.begin_txn();
                txn.insert(table, vec![Value::Int64(n)]).unwrap();
                tss.push(txn.commit().unwrap());
            }
            assert_eq!(
                stage3_alloc_probe(&db),
                (0, 3),
                "Stage-3 Tier-2 publication allocated (group commit {enabled})"
            );
            assert_eq!(view.steps(), 3);
            let mut rows = view.materialize_rows().unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Int64(n) => n,
                _ => unreachable!(),
            });
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::Int64(2)],
                    vec![Value::Int64(2), Value::Int64(1)]
                ]
            );
            for ts in &tss {
                assert_eq!(live_reader.next_batch().unwrap().unwrap().commit_ts, *ts);
            }
            assert!(matches!(
                evicted_reader.next_batch(),
                Err(Error::CdcSlotExpired { .. })
            ));
            drop((evicted_reader, live_reader, view, db));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// F-016: the Tier-1 weight proof is seeded from per-run weight bounds, not row counts. A
    /// shared constant `UNION ALL` subgraph consolidates to one row of weight `i64::MAX`; a unit
    /// insert of the same row on the base-table branch must be rejected before WAL instead of
    /// being appended as an L0 run whose combined key weight overflows on read.
    #[test]
    fn optimistic_init_bound_counts_constant_weight_not_rows() {
        let dir = stage3_test_dir("f016_const_weight");
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        let t = db
            .create_table(
                "t",
                vec![ColumnDef::new("x", crate::DataType::Int64, false)],
            )
            .unwrap();
        // c_i weighs 2^i for row (1) and d_i = c_0 + .. + c_i weighs 2^(i+1) - 1, so d_62
        // consolidates to a single row of weight i64::MAX.
        let mut ctes = vec![
            "c0 AS (SELECT 1 AS x)".to_string(),
            "d0 AS (SELECT x FROM c0)".to_string(),
        ];
        for i in 1..=62 {
            let p = i - 1;
            ctes.push(format!(
                "c{i} AS (SELECT x FROM c{p} UNION ALL SELECT x FROM c{p})"
            ));
            ctes.push(format!(
                "d{i} AS (SELECT x FROM c{i} UNION ALL SELECT x FROM d{p})"
            ));
        }
        let sql = format!(
            "WITH {} SELECT x FROM d62 UNION ALL SELECT x FROM t",
            ctes.join(", ")
        );
        let view = db
            .create_materialized_view("hot", &sql, ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(
            view.commit_mode(),
            crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
        );
        let expect_initial = |view: &MaterializedView| {
            let snap = view.snapshot_output();
            let cancelled = AtomicBool::new(false);
            let mut iter = snap.scan_all(&cancelled).unwrap();
            let mut total = 0i128;
            while let Some((eb, _)) = iter.next_batch().unwrap() {
                total += eb
                    .weights_slice()
                    .unwrap()
                    .iter()
                    .map(|&w| i128::from(w))
                    .sum::<i128>();
            }
            assert_eq!(total, i128::from(i64::MAX));
        };
        expect_initial(&view);
        let steps = view.steps();

        let mut w = db.begin_txn();
        let row = w.insert(t, vec![Value::Int64(1)]).unwrap();
        assert!(w.commit().is_err(), "overflowing view delta must abort");
        assert!(db.begin_txn().get(t, row).unwrap().is_none());
        assert_eq!(view.steps(), steps);
        assert_eq!(view.in_flight_reservations(), 0);
        expect_initial(&view);

        // A row that does not collide with the constant still commits.
        let mut ok = db.begin_txn();
        ok.insert(t, vec![Value::Int64(2)]).unwrap();
        ok.commit().unwrap();
        assert_eq!(view.steps(), steps + 1);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-016: a spilled exact delta must not pin an `OptimisticLinear` view on the exact path:
    /// the weight bound is recomputed from the published runs after every publication.
    #[test]
    fn small_spilled_exact_delta_keeps_view_tier1_eligible() {
        let dir = stage3_test_dir("f016_spilled_exact");
        let mut config = DbConfig::default();
        config.exec.spine_mem_budget_bytes = 16 * 1024;
        let db = Database::open(&dir, config).unwrap();
        let t = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let view = db
            .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(
            view.commit_mode(),
            crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
        );

        // Larger than the spine budget: Tier-1 admission fails and the exact delta spills.
        let mut big = db.begin_txn();
        for n in 0..4000 {
            big.insert(t, vec![Value::Int64(n)]).unwrap();
        }
        big.commit().unwrap();
        let delta = view.last_delta().unwrap();
        assert!(
            delta
                .runs()
                .iter()
                .any(|r| matches!(r, crate::exec::spill::SpineRun::OnDisk(_))),
            "exact delta should have spilled"
        );

        for n in [10_000, 10_001] {
            let saw_tier1 = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&saw_tier1);
            let v = Arc::clone(&view);
            *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
                flag.store(v.in_flight_reservations() == 1, AtomicOrdering::SeqCst);
            }));
            let mut w = db.begin_txn();
            w.insert(t, vec![Value::Int64(n)]).unwrap();
            w.commit().unwrap();
            assert!(
                saw_tier1.load(AtomicOrdering::SeqCst),
                "small linear write after a spilled exact step must take Tier-1"
            );
        }
        assert_eq!(view.materialize_rows().unwrap().len(), 4002);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-023: an exact-fallback commit parked inside WAL sync must not hold any per-view
    /// reservation mutex. A concurrent optimistic writer of the same view sees the admission
    /// marker, falls back, and publishes strictly after the parked commit.
    #[test]
    fn exact_fallback_releases_per_view_reservation_lock_during_wal_sync() {
        let dir = stage3_test_dir("exact_fallback_no_view_lock_in_sync");
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config).unwrap();
        let t = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let u = db
            .create_table(
                "u",
                vec![ColumnDef::new("k", crate::DataType::Int64, false)],
            )
            .unwrap();
        let lin = db
            .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let agg = db
            .create_materialized_view(
                "agg",
                "SELECT k, COUNT(*) AS c FROM u GROUP BY k",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        assert_eq!(
            lin.commit_mode(),
            crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
        );

        // W1 touches the stateful view too, so it takes the exact path for both views.
        let mut w1 = db.begin_txn();
        w1.insert(t, vec![Value::Int64(1)]).unwrap();
        w1.insert(u, vec![Value::Int64(7)]).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let entered_tx = Mutex::new(entered_tx);
        *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            entered_tx.lock().unwrap().send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            Ok(())
        }));
        std::thread::scope(|scope| {
            let w1 = scope.spawn(move || w1.commit().unwrap());
            entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Inside the WAL sync: both prepared views are admitted, yet unlocked.
            for view in [&lin, &agg] {
                assert!(view.exact_in_progress());
                assert!(
                    view.try_lock_reservations_for_test(),
                    "per-view reservation mutex held across WAL sync"
                );
            }
            assert_eq!(lin.steps(), 0);

            // W2 is an optimistic candidate for `lin` only; the marker forces it onto the
            // exact path, where it waits on the view's fallback lock behind W1.
            let w2 = scope.spawn(|| {
                let mut w2 = db.begin_txn();
                w2.insert(t, vec![Value::Int64(2)]).unwrap();
                w2.commit().unwrap()
            });
            std::thread::sleep(Duration::from_millis(100));
            assert!(
                !w2.is_finished(),
                "W2 must serialize behind the parked exact commit"
            );
            assert_eq!(lin.in_flight_reservations(), 0);
            assert!(lin.try_lock_reservations_for_test());

            release_tx.send(()).unwrap();
            let ts1 = w1.join().unwrap();
            let ts2 = w2.join().unwrap();
            assert!(ts1 < ts2);
            assert_eq!(lin.applied_commit_ts(), ts2);
            assert_eq!(agg.applied_commit_ts(), ts1);
        });
        for view in [&lin, &agg] {
            assert!(!view.exact_in_progress());
        }
        assert_eq!(lin.steps(), 2);
        assert_eq!(lin.materialize_rows().unwrap().len(), 2);
        assert_eq!(
            agg.materialize_rows().unwrap(),
            vec![vec![Value::Int64(7), Value::Int64(1)]]
        );

        // A WAL failure aborts the exact step and must clear the admission marker.
        *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::other("injected sync failure"))
        }));
        let mut failed = db.begin_txn();
        failed.insert(u, vec![Value::Int64(8)]).unwrap();
        assert!(failed.commit().is_err());
        assert!(!agg.exact_in_progress());
        drop((lin, agg, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A1.1 / F-001 + F-002: separately deny first-frame, lookahead, and concat admission under
    /// tight competing memory pressure, verify subscriber enrollment stays unblocked while waiting,
    /// release pressure, send another commit, and compare final rows/watermarks with single-commit
    /// replay. Also verify prompt cancellation during a pressure wait and typed permanent-oversize
    /// reporting without advancing past the oversized commit.
    #[test]
    fn async_view_recovers_from_first_frame_lookahead_and_concat_pressure() {
        // Worker publication wakes waiters just before the CDC pin is advanced.
        // Observe both sides, allowing that short interval but never a skipped commit.
        let check_progress = |db: &Database, v: &MaterializedView, ts: u64| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while db.cdc.test_view_watermark(v.view_id()) != Some(ts) && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(db.cdc.test_view_watermark(v.view_id()), Some(ts));
            assert_eq!(v.applied_commit_ts(), ts);
        };
        // --- Case 1: Deny first-frame admission, verify enrollment is unblocked, release, send 3rd commit ---
        {
            let dir = stage3_test_dir("a11_async_first_frame");
            let mut cfg = DbConfig::default();
            cfg.exec.memory_limit_bytes = 768 * 1024;
            cfg.exec.spine_mem_budget_bytes = 128 * 1024;
            let db = Database::open(&dir, cfg).unwrap();
            let t = db
                .create_table(
                    "t",
                    vec![
                        ColumnDef::new("id", crate::DataType::Int64, false),
                        ColumnDef::new("payload", crate::DataType::VarChar, false),
                    ],
                )
                .unwrap();

            let (start_tx, start_rx) = std::sync::mpsc::channel();
            let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
            *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
                start_tx.send(()).unwrap();
                release_start_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));
            let view = db
                .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
                .unwrap();
            let seed_ts = view.applied_commit_ts();
            start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Commit two ~24 KiB deltas while the worker is parked.
            let big = "a".repeat(24 * 1024);
            let mut tx1 = db.begin_txn();
            tx1.insert(t, vec![Value::Int64(1), Value::VarChar(big.clone())])
                .unwrap();
            let ts1 = tx1.commit().unwrap();
            let mut tx2 = db.begin_txn();
            tx2.insert(t, vec![Value::Int64(2), Value::VarChar(big.clone())])
                .unwrap();
            let ts2 = tx2.commit().unwrap();

            // Fill almost the entire MemoryManager so even first-frame decode is denied.
            let mut blocker = db.memory_manager().reserve("olap_blocker", None);
            let fill = db.memory_manager().available_bytes().saturating_sub(2048);
            blocker.try_grow(fill).unwrap();
            let pressure = view.observe_pressure();
            release_start_tx.send(()).unwrap();

            let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(phase, "first");
            check_progress(&db, &view, seed_ts);
            assert!(view.snapshot_output().is_physically_empty());
            assert_eq!(view.applied_commit_ts(), seed_ts);
            assert!(
                view.last_error().is_none(),
                "temporary first-frame pressure must not terminate async view: {:?}",
                view.last_error()
            );

            // Release a small sliver for subscriber enrollment while first-frame is still blocked,
            // proving CoalesceGuard is NOT held during the pressure wait.
            let sub_headroom = 16 * 1024;
            view.set_cdc_buffer_limits(16, 64 * 1024 * 1024);
            blocker.shrink(sub_headroom);
            let mut sub = db.open_view_cdc_reader("v").unwrap();
            assert_eq!(sub.position(), seed_ts);
            view.set_cdc_buffer_limits(1, 64 * 1024 * 1024);
            let mut slow = db.open_view_cdc_reader("v").unwrap();
            check_progress(&db, &view, seed_ts);

            // Release between the capacity and owner checks.
            drop(blocker);
            resume.send(()).unwrap();
            let mut tx3 = db.begin_txn();
            tx3.insert(t, vec![Value::Int64(3), Value::VarChar(big.clone())])
                .unwrap();
            let ts3 = tx3.commit().unwrap();

            assert!(
                db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                    .unwrap(),
                "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
                view.applied_commit_ts(),
                view.last_error(),
                db.memory_manager().used_bytes(),
                db.memory_manager().olap_used_bytes(),
                db.memory_manager().view_cdc_used_bytes(),
                db.memory_manager().spine_used_bytes(),
            );
            assert!(view.last_error().is_none(), "{:?}", view.last_error());
            assert_eq!(view.applied_commit_ts(), ts3);

            // Because the subscriber enrolled during the wait, retry saw the subscriber and
            // delivered every commit individually in strict order (no coalescing across commits).
            let mut seen_ts = Vec::new();
            while seen_ts.len() < 3 {
                let ev = sub
                    .next_batch_blocking(Some(Duration::from_secs(5)))
                    .unwrap()
                    .expect("expected per-commit view CDC event");
                seen_ts.push(ev.commit_ts);
            }
            assert_eq!(seen_ts, vec![ts1, ts2, ts3]);
            check_progress(&db, &view, ts3);
            assert!(matches!(
                slow.next_batch(),
                Err(Error::CdcSlotExpired { .. })
            ));
            drop(slow);

            let mut rows = view.materialize_rows().unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Int64(id) => id,
                _ => unreachable!(),
            });
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::VarChar(big.clone())],
                    vec![Value::Int64(2), Value::VarChar(big.clone())],
                    vec![Value::Int64(3), Value::VarChar(big)],
                ]
            );
            assert!(db.memory_manager().view_cdc_used_bytes() > 0);
            drop(sub);
            assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
            drop((view, db));
            std::fs::remove_dir_all(dir).unwrap();
        }

        // --- Case 2: Deny lookahead admission, verify 1st applies, no uncharged pending frame, then replay ---
        {
            let dir = stage3_test_dir("a11_async_lookahead");
            let mut cfg = DbConfig::default();
            cfg.exec.memory_limit_bytes = 1024 * 1024;
            cfg.exec.spine_mem_budget_bytes = 256 * 1024;
            let db = Database::open(&dir, cfg).unwrap();
            let t = db
                .create_table(
                    "t",
                    vec![
                        ColumnDef::new("id", crate::DataType::Int64, false),
                        ColumnDef::new("payload", crate::DataType::VarChar, false),
                    ],
                )
                .unwrap();

            let (start_tx, start_rx) = std::sync::mpsc::channel();
            let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
            *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
                start_tx.send(()).unwrap();
                release_start_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));
            let view = db
                .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
                .unwrap();
            start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Commit 1 is small (~4 KiB), Commit 2 is ~80 KiB.
            let mut tx1 = db.begin_txn();
            tx1.insert(
                t,
                vec![Value::Int64(10), Value::VarChar("s".repeat(4 * 1024))],
            )
            .unwrap();
            let ts1 = tx1.commit().unwrap();
            let mut tx2 = db.begin_txn();
            tx2.insert(
                t,
                vec![Value::Int64(20), Value::VarChar("L".repeat(80 * 1024))],
            )
            .unwrap();
            let ts2 = tx2.commit().unwrap();

            // Gate before lookahead so commit 1 is admitted, then deny commit 2's lookahead read.
            let (before_la_tx, before_la_rx) = std::sync::mpsc::channel();
            let (resume_la_tx, resume_la_rx) = std::sync::mpsc::channel::<()>();
            view.set_test_async_before_lookahead_hook(Box::new(move || {
                before_la_tx.send(()).unwrap();
                resume_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
            let (after_la_tx, after_la_rx) = std::sync::mpsc::channel();
            let (resume_after_tx, resume_after_rx) = std::sync::mpsc::channel::<()>();
            view.set_test_async_after_lookahead_hook(Box::new(move || {
                after_la_tx.send(()).unwrap();
                resume_after_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));

            release_start_tx.send(()).unwrap();
            before_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Commit 1 is admitted right now; leave ~70 KiB free (enough for commit 1's 4 KiB
            // step, strictly below commit 2's 80 KiB lookahead decode).
            let mut blocker = db.memory_manager().reserve("la_blocker", None);
            let hold = db
                .memory_manager()
                .available_bytes()
                .saturating_sub(70 * 1024);
            blocker.try_grow(hold).unwrap();
            resume_la_tx.send(()).unwrap();

            after_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            // Commit 2 was refused before decoding — view_cdc_used_bytes must hold only commit 1!
            assert!(
                db.memory_manager().view_cdc_used_bytes() < 32 * 1024,
                "refused lookahead must not keep uncharged/oversized bytes: {}",
                db.memory_manager().view_cdc_used_bytes()
            );
            resume_after_tx.send(()).unwrap();

            // Commit 1 applies cleanly despite lookahead refusal.
            assert!(
                db.wait_for_view_commit_ts("v", ts1, Some(Duration::from_secs(10)))
                    .unwrap()
            );
            check_progress(&db, &view, ts1);
            // Change the schema while frame 2 is still unadmitted. Replay
            // must project both widths onto the original view schema.
            db.alter_table_add_column(t, ColumnDef::new("extra", crate::DataType::Int64, true))
                .unwrap();
            check_progress(&db, &view, ts1);
            // Release blocker, send commit 3, and verify all 3 commits apply in order.
            drop(blocker);
            let mut tx3 = db.begin_txn();
            tx3.insert(
                t,
                vec![
                    Value::Int64(30),
                    Value::VarChar("m".repeat(4 * 1024)),
                    Value::Int64(99),
                ],
            )
            .unwrap();
            let ts3 = tx3.commit().unwrap();
            assert!(ts2 < ts3);
            assert!(
                db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                    .unwrap(),
                "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
                view.applied_commit_ts(),
                view.last_error(),
                db.memory_manager().used_bytes(),
                db.memory_manager().olap_used_bytes(),
                db.memory_manager().view_cdc_used_bytes(),
                db.memory_manager().spine_used_bytes(),
            );
            assert!(view.last_error().is_none(), "{:?}", view.last_error());
            let mut ids: Vec<i64> = view
                .materialize_rows()
                .unwrap()
                .into_iter()
                .map(|r| match r[0] {
                    Value::Int64(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            ids.sort_unstable();
            assert_eq!(ids, vec![10, 20, 30]);
            check_progress(&db, &view, ts3);
            drop((view, db));
            std::fs::remove_dir_all(dir).unwrap();
        }

        // --- Case 3: Deny concat admission (F-001), verify fallback to smaller group without failing ---
        {
            let dir = stage3_test_dir("a11_async_concat_fallback");
            let mut cfg = DbConfig::default();
            cfg.exec.memory_limit_bytes = 512 * 1024;
            cfg.exec.spine_mem_budget_bytes = 128 * 1024;
            let db = Database::open(&dir, cfg).unwrap();
            let t = db
                .create_table(
                    "t",
                    vec![
                        ColumnDef::new("id", crate::DataType::Int64, false),
                        ColumnDef::new("payload", crate::DataType::VarChar, false),
                    ],
                )
                .unwrap();

            let (start_tx, start_rx) = std::sync::mpsc::channel();
            let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
            *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
                start_tx.send(()).unwrap();
                release_start_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));
            let view = db
                .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
                .unwrap();
            start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Commit two ~20 KiB batches that coalesce into one burst before concat.
            let payload = "c".repeat(20 * 1024);
            let mut tx1 = db.begin_txn();
            tx1.insert(t, vec![Value::Int64(1), Value::VarChar(payload.clone())])
                .unwrap();
            let ts1 = tx1.commit().unwrap();
            let mut tx2 = db.begin_txn();
            tx2.insert(t, vec![Value::Int64(2), Value::VarChar(payload.clone())])
                .unwrap();
            let _ts2 = tx2.commit().unwrap();

            let (concat_tx, concat_rx) = std::sync::mpsc::channel();
            let (resume_concat_tx, resume_concat_rx) = std::sync::mpsc::channel::<()>();
            view.set_test_async_before_concat_hook(Box::new(move || {
                concat_tx.send(()).unwrap();
                resume_concat_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }));
            let step_counts = Arc::new(Mutex::new(Vec::new()));
            let sc = Arc::clone(&step_counts);
            view.set_test_async_step_hook(Box::new(move |count| {
                sc.lock().unwrap().push(count);
            }));

            release_start_tx.send(()).unwrap();
            // Worker has admitted BOTH commits and is about to reserve concat workspace.
            concat_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // Steal almost all remaining memory so `async_view_concat` is refused.
            let mut blocker = db.memory_manager().reserve("concat_blocker", None);
            let steal = db.memory_manager().available_bytes().saturating_sub(1024);
            blocker.try_grow(steal).unwrap();
            let pressure = view.observe_pressure();
            let seed = view.applied_commit_ts();
            resume_concat_tx.send(()).unwrap();

            let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(phase, "concat");
            check_progress(&db, &view, seed);
            resume.send(()).unwrap();
            assert!(
                view.last_error().is_none(),
                "F-001: concat refusal must never terminate async refresh: {:?}",
                view.last_error()
            );

            // Release pressure and send commit 3.
            drop(blocker);
            let mut tx3 = db.begin_txn();
            tx3.insert(t, vec![Value::Int64(3), Value::VarChar(payload.clone())])
                .unwrap();
            let ts3 = tx3.commit().unwrap();

            assert!(
                db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                    .unwrap(),
                "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
                view.applied_commit_ts(),
                view.last_error(),
                db.memory_manager().used_bytes(),
                db.memory_manager().olap_used_bytes(),
                db.memory_manager().view_cdc_used_bytes(),
                db.memory_manager().spine_used_bytes(),
            );
            assert!(view.last_error().is_none(), "{:?}", view.last_error());
            assert_eq!(view.applied_commit_ts(), ts3);
            assert!(ts1 < ts3);
            // The first step fell back to 1 commit (no concat!).
            assert_eq!(*step_counts.lock().unwrap(), vec![1]);
            let mut ids: Vec<i64> = view
                .materialize_rows()
                .unwrap()
                .into_iter()
                .map(|r| match r[0] {
                    Value::Int64(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            ids.sort_unstable();
            assert_eq!(ids, vec![1, 2, 3]);
            check_progress(&db, &view, ts3);
            assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
            drop((view, db));
            std::fs::remove_dir_all(dir).unwrap();
        }

        // --- Case 4: Prompt cancellation while waiting on pressure & permanent oversize detection ---
        {
            let dir = stage3_test_dir("a11_async_cancel_and_oversize");
            let mut cfg = DbConfig::default();
            cfg.exec.memory_limit_bytes = 96 * 1024;
            cfg.exec.spine_mem_budget_bytes = 32 * 1024;
            let db = Database::open(&dir, cfg).unwrap();
            let t = db
                .create_table(
                    "t",
                    vec![
                        ColumnDef::new("id", crate::DataType::Int64, false),
                        ColumnDef::new("payload", crate::DataType::VarChar, false),
                    ],
                )
                .unwrap();

            // 4a: Prompt cancellation while parked on temporary pressure.
            let view_cancel = db
                .create_materialized_view(
                    "v_cancel",
                    "SELECT id, payload FROM t",
                    ViewRefreshMode::Async,
                )
                .unwrap();
            let mut blocker = db.memory_manager().reserve("cancel_blocker", None);
            let fill = db.memory_manager().available_bytes().saturating_sub(512);
            blocker.try_grow(fill).unwrap();
            let mut tx1 = db.begin_txn();
            tx1.insert(
                t,
                vec![Value::Int64(1), Value::VarChar("z".repeat(8 * 1024))],
            )
            .unwrap();
            let pressure = view_cancel.observe_pressure();
            let _ts1 = tx1.commit().unwrap();
            let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(phase, "first");
            resume.send(()).unwrap();
            let t0 = Instant::now();
            assert!(db.drop_view("v_cancel").unwrap());
            assert!(
                t0.elapsed() < Duration::from_secs(2),
                "drop_view during pressure wait took {:?}",
                t0.elapsed()
            );
            drop((view_cancel, blocker));

            // 4b: Permanently oversized single frame (> 96 KiB limit) reports typed
            // MemoryLimitExceeded and does NOT advance applied_commit_ts or watermark.
            let view_over = db
                .create_materialized_view(
                    "v_over",
                    "SELECT id, payload FROM t",
                    ViewRefreshMode::Async,
                )
                .unwrap();
            let seed_ts = view_over.applied_commit_ts();
            let mut tx_big = db.begin_txn();
            tx_big
                .insert(
                    t,
                    vec![Value::Int64(99), Value::VarChar("X".repeat(120 * 1024))],
                )
                .unwrap();
            let big_ts = tx_big.commit().unwrap();
            match db.wait_for_view_commit_ts("v_over", big_ts, Some(Duration::from_secs(5))) {
                Err(Error::MemoryLimitExceeded { .. }) => {}
                other => {
                    panic!("expected typed MemoryLimitExceeded for oversized frame, got {other:?}")
                }
            }
            check_progress(&db, &view_over, seed_ts);
            assert_eq!(
                view_over.applied_commit_ts(),
                seed_ts,
                "applied_commit_ts must not advance past a permanently oversized frame"
            );
            drop((view_over, db));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// A1.1 / F-017: both first-event eviction (empty ring with allocated capacity) and full-ring
    /// eviction must retire the queue storage and its `ViewCdc` reservation together outside the
    /// hub lock as soon as the expired reader polls, even while the reader stays open.
    #[test]
    fn view_cdc_subscriber_eviction_retires_storage_and_reservation_together() {
        let dir = stage3_test_dir("a11_f017_eviction");
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("s", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();
        let view = db
            .create_materialized_view("v", "SELECT id, s FROM t", ViewRefreshMode::Sync)
            .unwrap();

        // 1. First-event eviction: max_bytes = 1 guarantees the very first event evicts while
        //    sub.queue.len() == 0 (but sub.queue.capacity() >= 64!).
        view.set_cdc_buffer_limits(64, 1);
        let mut first_evicted = db.open_view_cdc_reader("v").unwrap();
        let ring1_bytes = db.memory_manager().view_cdc_used_bytes();
        assert!(
            ring1_bytes > 0,
            "subscriber ring must reserve ViewCdc bytes"
        );

        // 2. Full-ring eviction: max_batches = 2, large max_bytes.
        view.set_cdc_buffer_limits(2, 64 * 1024 * 1024);
        let mut full_evicted = db.open_view_cdc_reader("v").unwrap();
        let both_rings = db.memory_manager().view_cdc_used_bytes();
        assert!(both_rings > ring1_bytes);
        let ring2_bytes = both_rings - ring1_bytes;

        // Commit 3 events: commit 1 evicts `first_evicted` (len == 0); commits 1..2 fill
        // `full_evicted` and commit 3 evicts it (len == 2).
        for i in 0..3i64 {
            let mut txn = db.begin_txn();
            txn.insert(
                t,
                vec![Value::Int64(i), Value::VarChar("payload".repeat(32))],
            )
            .unwrap();
            txn.commit().unwrap();
        }

        // Poll `first_evicted` while keeping it open: must return CdcSlotExpired AND release
        // its entire empty-but-allocated ring reservation immediately!
        match first_evicted.next_batch() {
            Err(Error::CdcSlotExpired { .. }) => {}
            other => panic!("expected CdcSlotExpired for first-event eviction, got {other:?}"),
        }
        assert_eq!(
            db.memory_manager().view_cdc_used_bytes(),
            ring2_bytes,
            "F-017: first-event eviction must release its empty allocated ring charge while reader remains open"
        );

        // Poll `full_evicted` while keeping it open: must return CdcSlotExpired AND release its
        // ring reservation outside the lock.
        match full_evicted.next_batch() {
            Err(Error::CdcSlotExpired { .. }) => {}
            other => panic!("expected CdcSlotExpired for full-ring eviction, got {other:?}"),
        }
        assert_eq!(
            db.memory_manager().view_cdc_used_bytes(),
            0,
            "F-017: full-ring eviction must release its ring charge while reader remains open"
        );

        drop((first_evicted, full_evicted, view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    // ------------------------------------------------------------------------------------
    // A4: off-gate seeding, per-view locking, flush coordination, cancellation, CDC floors.
    // ------------------------------------------------------------------------------------

    fn a4_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fdb_a4_{label}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Two tables `a(k, v)` and `b(k, w)` with a few rows each.
    fn a4_db(label: &str) -> (PathBuf, Arc<Database>, TableId, TableId) {
        let dir = a4_dir(label);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let a = db
            .create_table(
                "a",
                vec![
                    ColumnDef::new("k", crate::DataType::Int64, false),
                    ColumnDef::new("v", crate::DataType::Int64, false),
                ],
            )
            .unwrap();
        let b = db
            .create_table(
                "b",
                vec![
                    ColumnDef::new("k", crate::DataType::Int64, false),
                    ColumnDef::new("w", crate::DataType::Int64, false),
                ],
            )
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..40i64 {
            txn.insert(a, vec![Value::Int64(i % 4), Value::Int64(i)])
                .unwrap();
        }
        for k in 0..4i64 {
            txn.insert(b, vec![Value::Int64(k), Value::Int64(k * 100)])
                .unwrap();
        }
        txn.commit().unwrap();
        (dir, db, a, b)
    }

    fn a4_cleanup(dir: PathBuf, db: Arc<Database>) {
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn assert_commit_lands_while_view_seeds(mode: ViewRefreshMode) {
        let (dir, db, a, _) = a4_db(&format!("seed_unlocked_{mode:?}"));
        let landed = Arc::new(Mutex::new(None::<u64>));
        {
            let db2 = Arc::clone(&db);
            let landed = Arc::clone(&landed);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let (tx, rx) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let mut txn = db2.begin_txn();
                    txn.insert(a, vec![Value::Int64(9), Value::Int64(1000)])
                        .unwrap();
                    tx.send(txn.commit().unwrap()).unwrap();
                });
                // With the gate held across seeding this commit could not finish.
                let ts = rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("a commit blocked behind view seeding");
                *landed.lock().unwrap() = Some(ts);
            }));
        }
        let view = db
            .create_materialized_view("v", "SELECT k, v FROM a", mode)
            .unwrap();
        let ts = landed.lock().unwrap().expect("the seed hook did not run");
        assert!(
            db.wait_for_view_commit_ts("v", ts, Some(Duration::from_secs(10)))
                .unwrap()
        );
        // The commit that landed mid-seed is in the view exactly once.
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 41);
        assert!(!db.txn_mgr.has_active_txns(), "the seeding snapshot leaked");
        if mode == ViewRefreshMode::Sync {
            assert_eq!(
                db.cdc.test_view_watermark(view.view_id()),
                None,
                "the temporary seeding watermark leaked"
            );
        }
        drop(view);
        a4_cleanup(dir, db);
    }

    #[test]
    fn chained_sync_seed_merges_mixed_commit_once_and_recovers_from_eviction() {
        for evict in [false, true] {
            let (dir, db, a, b) = a4_db(&format!("seed_chain_{evict}"));
            let upstream = db
                .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
                .unwrap();
            if evict {
                upstream.set_cdc_buffer_limits(1, 1);
            }
            let writer = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let mut txn = writer.begin_txn();
                txn.insert(a, vec![Value::Int64(8), Value::Int64(81)])
                    .unwrap();
                txn.insert(b, vec![Value::Int64(8), Value::Int64(82)])
                    .unwrap();
                txn.commit().unwrap();
                // No upstream publication for this base-only commit.
                let mut txn = writer.begin_txn();
                txn.insert(b, vec![Value::Int64(8), Value::Int64(83)])
                    .unwrap();
                txn.commit().unwrap();
            }));
            let joined = db
                .create_materialized_view(
                    "j",
                    "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k",
                    ViewRefreshMode::Sync,
                )
                .unwrap();
            assert_eq!(snapshot_weight_total(&joined.snapshot_output()), 42);
            assert_eq!(joined.applied_commit_ts(), db.latest_commit_ts());
            let stats = db.stats().view_seeds;
            assert_eq!(stats.fresh_snapshots, u64::from(evict));
            assert_eq!(
                stats.gated_enrollment_failures + stats.gated_history_gaps + stats.gated_long_tails,
                0
            );
            assert!(stats.max_commit_lag >= 2);
            if !evict {
                assert!(stats.replay_bytes > 0);
                assert_eq!(stats.replay_frames, 2);
            }
            assert!(!db.txn_mgr.has_active_txns());
            assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
            drop((joined, upstream));
            a4_cleanup(dir, db);
        }
    }

    #[test]
    fn ddl_waits_for_internal_seed_without_holding_commit_gates() {
        for op in 0..3 {
            let (dir, db, a, b) = a4_db(&format!("seed_ddl_{op}"));
            if op == 1 {
                db.create_index("idx", b, vec![0], false).unwrap();
            }
            let (start, ready) = std::sync::mpsc::channel();
            let (release, resume) = std::sync::mpsc::channel();
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                start.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
            std::thread::scope(|scope| {
                let seed = scope.spawn(|| {
                    db.create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
                });
                ready.recv_timeout(Duration::from_secs(10)).unwrap();
                let ddl = scope.spawn(|| match op {
                    0 => db.create_index("idx", b, vec![0], false).map(|_| ()),
                    1 => db.drop_index("idx"),
                    _ => db.drop_table("b"),
                });
                let (guard, _) = db
                    .seed_changed
                    .wait_timeout_while(
                        db.seed_admission.lock().unwrap(),
                        Duration::from_secs(5),
                        |a| a.waiting_ddl == 0,
                    )
                    .unwrap();
                assert_eq!(guard.waiting_ddl, 1);
                drop(guard);
                let mut txn = db.begin_txn();
                txn.insert(a, vec![Value::Int64(8), Value::Int64(9)])
                    .unwrap();
                txn.commit().unwrap();
                release.send(()).unwrap();
                ddl.join().unwrap().unwrap();
                let view = seed.join().unwrap().unwrap();
                assert_eq!(snapshot_weight_total(&view.snapshot_output()), 41);
            });
            assert!(!db.txn_mgr.has_active_txns());
            a4_cleanup(dir, db);
        }
    }

    #[test]
    fn sync_seed_retries_first_frame_lookahead_concat_and_prepare_once() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
        let run = |inject: Option<usize>| {
            let (dir, db, a, _) = a4_db("seed_admission");
            let writer = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                for i in 1..=3 {
                    let mut txn = writer.begin_txn();
                    txn.insert(a, vec![Value::Int64(8), Value::Int64(i)])
                        .unwrap();
                    txn.commit().unwrap();
                }
            }));
            let create =
                || db.create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync);
            let (v, labels) = match inject {
                None => record_admission_labels(create),
                Some(n) => {
                    let (result, label) = refuse_nth_admission(n, create);
                    (result, vec![label.unwrap()])
                }
            };
            let view = v.unwrap();
            assert_eq!(snapshot_weight_total(&view.snapshot_output()), 43);
            assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
            assert_eq!(db.stats().view_seeds.replay_frames, 3);
            assert!(db.seed_admission.lock().unwrap().pins.is_empty());
            assert!(!db.txn_mgr.has_active_txns());
            assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
            assert_eq!(db.cdc.test_view_watermark(view.view_id()), None);
            drop(view);
            a4_cleanup(dir, db);
            labels
        };
        let labels = run(None);
        let first = labels
            .iter()
            .position(|&l| l == "async_view_cdc_decode")
            .unwrap();
        let metadata = labels.iter().position(|&l| l == "seed_metadata").unwrap();
        let lookahead = metadata + 1;
        assert_eq!(labels[lookahead], "async_view_cdc_decode");
        let concat = labels.iter().position(|&l| l == "seed_concat").unwrap();
        for n in [first, metadata, lookahead, concat, concat + 1] {
            assert_eq!(run(Some(n)), [labels[n]]);
        }
    }

    /// Refuse every admission a chained seed makes, one per run: tables, an upstream view, a
    /// mixed commit, an empty commit and a base-only commit. Each run registers the exact view
    /// or fails with `MemoryLimitExceeded`, and never leaks a pin, charge or registration.
    #[test]
    fn every_refused_seed_admission_is_exact_or_clean() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
        let (dir, db, a, b) = a4_db("seed_sweep");
        let upstream = db
            .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let upstream_rows = snapshot_weight_total(&upstream.snapshot_output());
        let sql = "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k";
        let baseline = db.memory_manager().used_bytes();
        // Each attempt commits a matching pair under its own key, so `expected` grows by one.
        let attempt = |round: i64, inject: Option<usize>| {
            let writer = Arc::clone(&db);
            // Injection is per thread, so commits on another one leave only the seed to refuse.
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let commits = move || {
                    let key = Value::Int64(100 + round);
                    let mut txn = writer.begin_txn();
                    txn.insert(a, vec![key.clone(), Value::Int64(1)]).unwrap();
                    txn.insert(b, vec![key, Value::Int64(1)]).unwrap();
                    txn.commit().unwrap();
                    writer.begin_txn().commit().unwrap();
                    // Two base-only commits coalesce into one burst.
                    for value in 1..=2 {
                        let mut txn = writer.begin_txn();
                        txn.insert(b, vec![Value::Int64(-1 - round), Value::Int64(value)])
                            .unwrap();
                        txn.commit().unwrap();
                    }
                };
                std::thread::spawn(commits).join().unwrap();
            }));
            let create = || db.create_materialized_view("j", sql, ViewRefreshMode::Sync);
            let (result, labels) = match inject {
                None => record_admission_labels(create),
                Some(n) => {
                    let (result, label) = refuse_nth_admission(n, create);
                    (result, label.into_iter().collect())
                }
            };
            // A refusal in phase A returns before the hook runs.
            let ran = db.test_view_seed_hook.lock().unwrap().take().is_none();
            assert!(db.seed_admission.lock().unwrap().pins.is_empty());
            assert!(!db.txn_mgr.has_active_txns());
            (result, labels, ran)
        };
        let mut expected = 40;
        let (view, labels, _) = attempt(0, None);
        expected += 1;
        assert_eq!(
            snapshot_weight_total(&view.unwrap().snapshot_output()),
            expected
        );
        assert!(db.drop_view("j").unwrap());
        for needed in ["async_view_cdc_decode", "seed_metadata", "seed_concat"] {
            assert!(labels.contains(&needed), "{needed} missing in {labels:?}");
        }
        let mut refused = 0;
        for n in 0..labels.len() {
            let (result, fired, ran) = attempt(n as i64 + 1, Some(n));
            expected += i64::from(ran);
            match result {
                Ok(view) => {
                    assert_eq!(
                        snapshot_weight_total(&view.snapshot_output()),
                        expected,
                        "admission {n} {fired:?}"
                    );
                    assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
                    drop(view);
                    assert!(db.drop_view("j").unwrap());
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    refused += 1;
                    assert!(db.views.get_view("j").is_none());
                }
                Err(error) => panic!("admission {n} {fired:?}: {error}"),
            }
            assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0, "{fired:?}");
        }
        eprintln!("seed admissions={} refused={refused}", labels.len());
        assert!(refused < labels.len());
        // Every hook committed exactly one row to the upstream's table.
        assert_eq!(
            snapshot_weight_total(&upstream.snapshot_output()),
            upstream_rows + (expected - 40)
        );
        // Only the upstream state, which grew with the commits, remains charged.
        assert!(db.memory_manager().used_bytes() >= baseline);
        assert!(db.drop_view("u").unwrap());
        drop(upstream);
        assert_eq!(db.memory_manager().used_bytes(), 0);
        a4_cleanup(dir, db);
    }

    /// Nothing a seed pinned or charged may outlive it, whatever its outcome.
    fn assert_seed_released(db: &Database, context: &str) {
        assert!(
            db.seed_admission.lock().unwrap().pins.is_empty(),
            "{context}"
        );
        assert!(!db.txn_mgr.has_active_txns(), "{context}");
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0, "{context}");
    }

    fn commit_pair(db: &Database, table: TableId, k: i64, v: i64) {
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(k), Value::Int64(v)])
            .unwrap();
        txn.commit().unwrap();
    }

    /// A writer that commits before every registration attempt leaves a short tail each time.
    /// It is replayed under the gate from one snapshot, not chased or rescanned.
    #[test]
    fn steady_writers_get_a_short_gated_replay_instead_of_a_gated_scan() {
        let (dir, db, a, _) = a4_db("seed_steady");
        let writer = Arc::downgrade(&db);
        *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
            commit_pair(&writer.upgrade().unwrap(), a, 9, call as i64);
        }));
        let view = db
            .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
        assert_eq!(calls, 1);
        assert_eq!(
            snapshot_weight_total(&view.snapshot_output()),
            40 + calls as i64
        );
        assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
        let stats = db.stats().view_seeds;
        assert_eq!(stats.gated_tail_replays, 1);
        assert_eq!(stats.replay_frames, calls);
        assert_eq!(stats.fresh_snapshots + stats.gated_long_tails, 0);
        assert!(stats.max_lag_bytes > 0);
        assert!(stats.max_gate_time <= stats.gate_time);
        // The registered view keeps stepping with later commits.
        *db.test_seed_register_hook.lock().unwrap() = None;
        commit_pair(&db, a, 9, -1);
        assert_eq!(
            snapshot_weight_total(&view.snapshot_output()),
            41 + calls as i64
        );
        assert_seed_released(&db, "steady");
        drop(view);
        a4_cleanup(dir, db);
    }

    /// A tail wider than one burst is chased off the gate until it stops shrinking, then
    /// finished under it without a rescan.
    #[test]
    fn wide_steady_writers_are_chased_then_finished_under_the_gate() {
        let dir = a4_dir("seed_wide_steady");
        let mut config = DbConfig::default();
        config.exec.memory_limit_bytes = 1024 * 1024;
        config.sync_on_commit = false;
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let wide = db
            .create_table(
                "wide",
                vec![
                    ColumnDef::new("k", crate::DataType::Int64, false),
                    ColumnDef::new("pad", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();
        let writer = Arc::downgrade(&db);
        *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |_| {
            let db = writer.upgrade().unwrap();
            for _ in 0..3 {
                let mut txn = db.begin_txn();
                for k in 0..20 {
                    txn.insert(
                        wide,
                        vec![Value::Int64(k), Value::VarChar("x".repeat(3_000))],
                    )
                    .unwrap();
                }
                txn.commit().unwrap();
            }
        }));
        let view = db
            .create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync)
            .unwrap();
        let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
        assert_eq!(
            snapshot_weight_total(&view.snapshot_output()),
            60 * calls as i64
        );
        let stats = db.stats().view_seeds;
        assert!(stats.max_lag_bytes > cdc_burst_byte_cap(db.memory_manager()) as u64);
        assert_eq!(
            (
                stats.gated_tail_replays,
                stats.fresh_snapshots,
                stats.gated_long_tails
            ),
            (1, 0, 0)
        );
        // The first lag is measured against nothing; the next ones do not shrink.
        assert_eq!(calls, VIEW_SEED_STALLED_ROUNDS + 1);
        assert_seed_released(&db, "wide");
        drop(view);
        a4_cleanup(dir, db);
    }

    /// Refuse each admission of the gated tail replay. The seed must fall back to another
    /// path and stay exact, or fail cleanly.
    #[test]
    fn refused_gated_tail_replay_is_exact_or_clean() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
        let attempt = |inject: Option<usize>| {
            let (dir, db, a, _) = a4_db("seed_gated_refusal");
            let writer = Arc::downgrade(&db);
            *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
                let db = writer.upgrade().unwrap();
                // Injection is per thread, so only the seed can be refused.
                std::thread::spawn(move || commit_pair(&db, a, 9, call as i64))
                    .join()
                    .unwrap();
            }));
            let create =
                || db.create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync);
            let (result, labels) = match inject {
                None => record_admission_labels(create),
                Some(n) => {
                    let (result, label) = refuse_nth_admission(n, create);
                    (result, label.into_iter().collect())
                }
            };
            let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
            match &result {
                Ok(view) => {
                    assert_eq!(
                        snapshot_weight_total(&view.snapshot_output()),
                        40 + calls as i64
                    );
                    assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    assert!(db.views.get_view("v").is_none());
                }
                Err(error) => panic!("{inject:?}: {error}"),
            }
            assert_seed_released(&db, &format!("{inject:?}"));
            let stats = db.stats().view_seeds;
            drop(result);
            a4_cleanup(dir, db);
            (labels, stats)
        };
        let (labels, stats) = attempt(None);
        assert_eq!(stats.gated_tail_replays, 1);
        // The last decode starts the gated replay; everything after it belongs to it.
        let gated = labels
            .iter()
            .rposition(|&l| l == "async_view_cdc_decode")
            .unwrap();
        let mut fell_back = 0;
        for (n, &label) in labels.iter().enumerate().skip(gated) {
            let (fired, stats) = attempt(Some(n));
            assert_eq!(fired, [label]);
            fell_back += stats.fresh_snapshots;
        }
        assert!(fell_back > 0, "no refusal reached the fallback: {labels:?}");
    }

    /// Cancel a chained seed at every admission it makes, then refuse that same admission.
    /// Cancellation ends with `Cancelled`, or with the exact view once no check remains.
    #[test]
    fn cancelled_seed_under_pressure_is_exact_or_clean() {
        use crate::exec::spill::memory::{act_at_nth_admission, record_admission_labels};
        let (dir, db, a, b) = a4_db("seed_cancel");
        let upstream = db
            .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let create = || {
            db.create_materialized_view(
                "j",
                "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k",
                ViewRefreshMode::Sync,
            )
        };
        let hook = |round: i64| {
            let writer = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let commits = move || {
                    commit_pair(&writer, a, 100 + round, 1);
                    commit_pair(&writer, b, 100 + round, 1);
                };
                std::thread::spawn(commits).join().unwrap();
            }));
        };
        let mut expected = 40;
        hook(0);
        let (view, labels) = record_admission_labels(create);
        expected += 1;
        assert_eq!(
            snapshot_weight_total(&view.unwrap().snapshot_output()),
            expected
        );
        assert!(db.drop_view("j").unwrap());
        // A hog that takes every free byte at the cancelled admission makes it fail as well.
        for hog in [false, true] {
            let mut cancelled = 0;
            for n in 0..labels.len() {
                hook(n as i64 + 1 + if hog { 1_000 } else { 0 });
                let held = Arc::new(Mutex::new(None));
                let action = {
                    let (db, held) = (Arc::clone(&db), Arc::clone(&held));
                    move || {
                        if let Some(flag) = db.test_seed_cancel.lock().unwrap().as_ref() {
                            flag.store(true, AtomicOrdering::Release);
                        }
                        if hog {
                            // Another thread, so the hog's admission is not the one observed.
                            let memory = Arc::clone(db.memory_manager());
                            let charge = std::thread::spawn(move || {
                                let mut charge = memory.reserve("hog", None);
                                let free = memory.limit_bytes() - memory.used_bytes();
                                charge.try_grow(free).unwrap();
                                charge
                            });
                            *held.lock().unwrap() = Some(charge.join().unwrap());
                        }
                    }
                };
                let (result, fired) = act_at_nth_admission(n, action, create);
                held.lock().unwrap().take();
                let ran = db.test_view_seed_hook.lock().unwrap().take().is_none();
                expected += i64::from(ran);
                let context = format!("hog={hog} admission {n} {fired:?}");
                match result {
                    Ok(view) => {
                        assert_eq!(
                            snapshot_weight_total(&view.snapshot_output()),
                            expected,
                            "{context}"
                        );
                        drop(view);
                        assert!(db.drop_view("j").unwrap());
                    }
                    Err(Error::Cancelled) => cancelled += 1,
                    Err(Error::MemoryLimitExceeded { .. }) if hog => {}
                    Err(error) => panic!("{context}: {error}"),
                }
                assert!(db.views.get_view("j").is_none(), "{context}");
                assert_seed_released(&db, &context);
            }
            eprintln!(
                "cancel hog={hog} admissions={} cancelled={cancelled}",
                labels.len()
            );
            assert!(hog || cancelled > 0);
        }
        assert!(db.drop_view("u").unwrap());
        drop(upstream);
        assert_eq!(db.memory_manager().used_bytes(), 0);
        a4_cleanup(dir, db);
    }

    /// Measure a seed's live heap with the test allocator, which knows nothing of the memory
    /// manager, and check that the tracked peak accounts for it.
    #[test]
    fn seed_heap_peak_is_covered_by_the_tracked_peak() {
        for (label, sql) in [
            ("project", "SELECT k, v FROM a"),
            ("group", "SELECT v, COUNT(*), SUM(k) FROM a GROUP BY v"),
        ] {
            let (dir, db, a, _) = a4_db("seed_peak");
            let mut txn = db.begin_txn();
            for i in 0..8_000 {
                txn.insert(a, vec![Value::Int64(i % 13), Value::Int64(1_000 + i)])
                    .unwrap();
            }
            txn.commit().unwrap();
            let writer = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let commits = move || {
                    for chunk in 0..3 {
                        let mut txn = writer.begin_txn();
                        for i in 0..2_000 {
                            let v = 100_000 + chunk * 2_000 + i;
                            txn.insert(a, vec![Value::Int64(i % 13), Value::Int64(v)])
                                .unwrap();
                        }
                        txn.commit().unwrap();
                    }
                };
                std::thread::spawn(commits).join().unwrap();
            }));
            // Load the scanned pages first, so the buffer pool is not counted as seed memory.
            let warm = db
                .create_materialized_view("warm", "SELECT k FROM b", ViewRefreshMode::Sync)
                .unwrap();
            assert!(db.drop_view("warm").unwrap());
            drop(warm);
            assert_eq!(db.memory_manager().used_bytes(), 0);
            let scope = crate::test_alloc::AllocScope::start();
            let view = db
                .create_materialized_view("v", sql, ViewRefreshMode::Sync)
                .unwrap();
            let heap = scope.snapshot().peak_net_bytes as usize;
            drop(scope);
            let tracked = db.memory_manager().peak_bytes();
            eprintln!("seed peak {label}: heap={heap} tracked={tracked}");
            // Catalog clones, plan nodes and other fixed-size state are not charged.
            assert!(
                heap <= tracked + 256 * 1024,
                "{label}: heap={heap} tracked={tracked}"
            );
            assert!(
                heap > 256 * 1024,
                "{label}: heap={heap} is too small to judge"
            );
            drop(view);
            a4_cleanup(dir, db);
        }
    }

    /// DDL queued behind a seed while the seed is refused memory: the DDL always completes,
    /// and the view is exact or cleanly refused.
    #[test]
    fn ddl_crossed_with_seed_pressure_completes_without_deadlock() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
        let attempt = |op: usize, inject: Option<usize>| {
            let (dir, db, a, b) = a4_db("seed_ddl_pressure");
            let (sent, ddl) = std::sync::mpsc::channel();
            let other = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                let queued = Arc::clone(&other);
                let handle = std::thread::spawn(move || match op {
                    0 => queued.create_index("idx", b, vec![0], false).map(|_| ()),
                    1 => queued.drop_table("b"),
                    _ => queued.create_index("idx", a, vec![0], false).map(|_| ()),
                });
                let (guard, timeout) = other
                    .seed_changed
                    .wait_timeout_while(
                        other.seed_admission.lock().unwrap(),
                        Duration::from_secs(10),
                        |s| s.waiting_ddl == 0,
                    )
                    .unwrap();
                assert!(!timeout.timed_out());
                drop(guard);
                let writer = Arc::clone(&other);
                std::thread::spawn(move || commit_pair(&writer, a, 8, 1))
                    .join()
                    .unwrap();
                sent.send(handle).unwrap();
            }));
            let create = || {
                db.create_materialized_view(
                    "v",
                    "SELECT k, SUM(v) FROM a GROUP BY k",
                    ViewRefreshMode::Sync,
                )
            };
            let (result, labels) = match inject {
                None => record_admission_labels(create),
                Some(n) => {
                    let (result, label) = refuse_nth_admission(n, create);
                    (result, label.into_iter().collect())
                }
            };
            let context = format!("op={op} {inject:?} {labels:?}");
            match &result {
                // Four groups and the one committed while the DDL waited.
                Ok(view) => assert_eq!(
                    snapshot_weight_total(&view.snapshot_output()),
                    5,
                    "{context}"
                ),
                Err(Error::MemoryLimitExceeded { .. }) => {}
                Err(error) => panic!("{context}: {error}"),
            }
            if let Ok(handle) = ddl.try_recv() {
                let deadline = Instant::now() + Duration::from_secs(10);
                while !handle.is_finished() {
                    assert!(Instant::now() < deadline, "DDL stuck: {context}");
                    std::thread::sleep(Duration::from_millis(1));
                }
                handle.join().unwrap().unwrap();
            }
            assert_seed_released(&db, &context);
            let refused = result.is_err();
            drop(result);
            a4_cleanup(dir, db);
            (labels, refused)
        };
        for op in 0..3 {
            let (labels, _) = attempt(op, None);
            let refused = (0..labels.len())
                .filter(|&n| attempt(op, Some(n)).1)
                .count();
            eprintln!("ddl op={op} admissions={} refused={refused}", labels.len());
            assert!(refused < labels.len());
        }
    }

    /// A view over three upstreams, one of them idle and two fed by the same commits, and a
    /// table. Same-commit changes merge once and the idle queue holds nothing back.
    #[test]
    fn fan_in_seed_merges_shared_commits_and_ignores_an_idle_upstream() {
        let (dir, db, a, b) = a4_db("seed_fan_in");
        let idle = db
            .create_table(
                "idle",
                vec![
                    ColumnDef::new("k", crate::DataType::Int64, false),
                    ColumnDef::new("x", crate::DataType::Int64, false),
                ],
            )
            .unwrap();
        for k in 0..10 {
            commit_pair(&db, idle, k, k);
        }
        for (name, sql) in [
            ("ua", "SELECT k, v FROM a"),
            ("uc", "SELECT k, COUNT(*) AS c FROM a GROUP BY k"),
            ("ui", "SELECT k, x FROM idle"),
        ] {
            db.create_materialized_view(name, sql, ViewRefreshMode::Sync)
                .unwrap();
        }
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            for round in 0..3 {
                let mut txn = writer.begin_txn();
                txn.insert(a, vec![Value::Int64(round), Value::Int64(500 + round)])
                    .unwrap();
                txn.insert(b, vec![Value::Int64(7), Value::Int64(round)])
                    .unwrap();
                txn.commit().unwrap();
                commit_pair(&writer, b, round, 1_000 + round);
            }
            commit_pair(&writer, a, 7, 700);
        }));
        let sql = "SELECT ua.v, uc.c, ui.x, b.w FROM ua JOIN uc ON ua.k = uc.k \
                   JOIN ui ON ua.k = ui.k JOIN b ON ua.k = b.k";
        db.create_materialized_view("j", sql, ViewRefreshMode::Sync)
            .unwrap();
        let rows = |db: &Arc<Database>, sql: &str| {
            let mut session = crate::SqlSession::new(Arc::clone(db));
            let mut rows: Vec<String> = match session.execute(sql).unwrap() {
                crate::SqlResult::Query { rows, .. } => {
                    rows.iter().map(|row| format!("{row:?}")).collect()
                }
                other => panic!("{other:?}"),
            };
            rows.sort();
            rows
        };
        let base = "SELECT a.v, c.c, idle.x, b.w FROM a \
                    JOIN (SELECT k, COUNT(*) AS c FROM a GROUP BY k) c ON a.k = c.k \
                    JOIN idle ON a.k = idle.k JOIN b ON a.k = b.k";
        let expected = rows(&db, base);
        assert!(expected.len() > 40);
        assert_eq!(rows(&db, "SELECT * FROM j"), expected);
        // The idle upstream is live, not skipped.
        commit_pair(&db, idle, 7, 70);
        assert_eq!(rows(&db, "SELECT * FROM j"), rows(&db, base));
        let stats = db.stats().view_seeds;
        assert_eq!(stats.fresh_snapshots + stats.gated_history_gaps, 0);
        assert_seed_released(&db, "fan-in");
        a4_cleanup(dir, db);
    }

    /// An upstream dropped and recreated during the scan makes the dependent stale, and a
    /// racing creation wins under `IF NOT EXISTS`.
    #[test]
    fn seed_rejects_a_recreated_upstream_and_if_not_exists_returns_the_winner() {
        let (dir, db, a, _) = a4_db("seed_recreate");
        db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let other = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            assert!(other.drop_view("u").unwrap());
            commit_pair(&other, a, 8, 8);
            other
                .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
                .unwrap();
        }));
        let error = db
            .create_materialized_view("j", "SELECT v FROM u", ViewRefreshMode::Sync)
            .err()
            .unwrap();
        assert!(error.to_string().contains("stale"), "{error}");
        assert!(db.views.get_view("j").is_none());
        assert_seed_released(&db, "recreated");
        let view = db
            .create_materialized_view("j", "SELECT v FROM u", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 41);

        let other = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            other
                .create_materialized_view("w", "SELECT k FROM a", ViewRefreshMode::Sync)
                .unwrap();
        }));
        let mut session = crate::SqlSession::new(Arc::clone(&db));
        session
            .execute("CREATE MATERIALIZED VIEW IF NOT EXISTS w REFRESH SYNC AS SELECT k, v FROM a")
            .unwrap();
        let winner = db.views.get_view("w").unwrap();
        assert_eq!(winner.output_schema().fields().len(), 1);
        assert_seed_released(&db, "if not exists");
        drop((session, winner, view));
        a4_cleanup(dir, db);
    }

    #[test]
    fn sync_seed_rejects_an_oversized_commit_and_releases_pins() {
        let dir = a4_dir("seed_oversized");
        let mut config = DbConfig::default();
        config.exec.memory_limit_bytes = 128 * 1024;
        config.sync_on_commit = false;
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let id = db
            .create_table(
                "wide",
                vec![
                    ColumnDef::new("k", crate::DataType::Int64, false),
                    ColumnDef::new("pad", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let mut txn = writer.begin_txn();
            for k in 0..48 {
                txn.insert(id, vec![Value::Int64(k), Value::VarChar("x".repeat(4096))])
                    .unwrap();
            }
            txn.commit().unwrap();
        }));
        let result = db.create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync);
        assert!(
            matches!(result, Err(Error::MemoryLimitExceeded { requested, limit }) if requested > limit && limit == 128 * 1024),
            "{:?}",
            result.err()
        );
        assert!(db.views.get_view("v").is_none());
        assert!(!db.txn_mgr.has_active_txns());
        assert!(!db.cdc.should_record());
        assert_eq!(db.memory_manager().used_bytes(), 0);
        let view = db
            .create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 48);
        drop(view);
        a4_cleanup(dir, db);
    }

    /// A4: view creation does not hold `commit_ddl_gate` across the snapshot scan; a commit
    /// that lands during seeding is caught up exactly once.
    #[test]
    fn sync_view_seeding_lets_commits_through_and_catches_them_up() {
        assert_commit_lands_while_view_seeds(ViewRefreshMode::Sync);
    }

    #[test]
    fn async_view_seeding_lets_commits_through_and_catches_them_up() {
        assert_commit_lands_while_view_seeds(ViewRefreshMode::Async);
    }

    /// A4: Phase C re-validates under the gate. A schema change during the unlocked scan makes
    /// the view stale, and every pin (MVCC snapshot, CDC watermark) is released.
    #[test]
    fn view_seeding_rejects_a_schema_change_made_during_the_unlocked_scan() {
        for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
            let (dir, db, a, _) = a4_db(&format!("seed_stale_{mode:?}"));
            {
                let db2 = Arc::clone(&db);
                *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                    db2.alter_table_add_column(
                        a,
                        ColumnDef::new("x", crate::DataType::Int64, false)
                            .with_default(Value::Int64(0)),
                    )
                    .unwrap();
                }));
            }
            let err = db
                .create_materialized_view("v", "SELECT k, v FROM a", mode)
                .err()
                .expect("a view over a table altered mid-seed must be stale");
            assert!(err.to_string().contains("stale"), "{err}");
            assert!(db.views.get_view("v").is_none());
            assert!(!db.txn_mgr.has_active_txns(), "the seeding snapshot leaked");
            assert!(!db.cdc.should_record(), "the seeding watermark leaked");
            a4_cleanup(dir, db);
        }
    }

    /// A4: a view of the same name registered while this one seeded wins; `IF NOT EXISTS`
    /// returns it.
    #[test]
    fn view_seeding_rechecks_the_name_under_the_gate() {
        let (dir, db, _, _) = a4_db("seed_name");
        let db2 = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            db2.create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
                .unwrap();
        }));
        let err = db
            .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .err()
            .unwrap();
        assert!(err.to_string().contains("already exists"), "{err}");
        assert_eq!(
            db.views
                .get_view("v")
                .unwrap()
                .output_schema()
                .fields()
                .len(),
            1
        );
        assert!(!db.txn_mgr.has_active_txns());
        a4_cleanup(dir, db);
    }

    /// F-011: a plan bound against upstream view `u` must not be created over a different
    /// registration of `u` (dropped and recreated with the same shape after binding).
    #[test]
    fn view_creation_rejects_a_plan_bound_to_a_replaced_upstream_registration() {
        for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
            let (dir, db, _, _) = a4_db(&format!("f011_{mode:?}"));
            db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
                .unwrap();
            let sql = "SELECT k FROM u";
            let crate::sql::binder::BoundStatement::Query(query) =
                crate::sql::binder::parse_and_bind(&db, sql).unwrap()
            else {
                unreachable!()
            };
            let plan = BoundViewPlan::bind(&db, &query, mode).unwrap();
            assert!(db.drop_view("u").unwrap());
            db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
                .unwrap();
            let err = db
                .create_materialized_view_from_graph("w", sql.into(), plan, mode, false, None)
                .err()
                .expect("a stale upstream registration must be rejected");
            assert!(err.to_string().contains("stale"), "{mode:?}: {err}");
            assert!(db.views.get_view("w").is_none());
            a4_cleanup(dir, db);
        }
    }

    /// F-034: a second view with an already registered `ViewId` is rejected and leaves the
    /// registry unchanged.
    #[test]
    fn registry_rejects_a_duplicate_view_id() {
        let (dir, db, _, _) = a4_db("f034_a");
        let (dir2, db2, _, _) = a4_db("f034_b");
        let v = db
            .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let w = db2
            .create_materialized_view("w", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(v.view_id(), w.view_id());
        let err = db.views.register(Arc::clone(&w)).unwrap_err();
        assert!(err.to_string().contains("already registered"), "{err}");
        assert!(db.views.get_view("w").is_none());
        assert!(Arc::ptr_eq(
            &db.views.get_view_by_id(v.view_id()).unwrap(),
            &v
        ));
        drop((v, w));
        a4_cleanup(dir, db);
        a4_cleanup(dir2, db2);
    }

    /// A4: an enrollment that unwinds between announcing itself and subscribing must not leave
    /// `pending_enrollments` raised, or every later publication would wait on it forever.
    #[test]
    fn panicking_cdc_enrollment_releases_its_pending_count() {
        let (dir, db, a, _) = a4_db("enroll_panic");
        let view = db
            .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        view.set_test_enrollment_hook(Box::new(|| panic!("injected enrollment panic")));
        let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = view.open_cdc_subscription();
        }));
        assert!(unwound.is_err());
        assert_eq!(view.test_pending_enrollments(), 0);
        // Publication still proceeds.
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(1), Value::Int64(1)])
            .unwrap();
        txn.commit().unwrap();
        let mut reader = db.open_view_cdc_reader("v").unwrap();
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(2), Value::Int64(2)])
            .unwrap();
        let ts = txn.commit().unwrap();
        let batch = reader
            .next_batch_blocking(Some(Duration::from_secs(10)))
            .unwrap()
            .expect("the view CDC tail stalled");
        assert_eq!(batch.commit_ts, ts);
        drop((reader, view));
        a4_cleanup(dir, db);
    }

    /// A4: a DDL's `commit_ts` is visible before its CDC frame exists, but the published
    /// frontier only passes it once the frame is appended.
    #[test]
    fn ddl_frontier_does_not_pass_the_ddl_before_its_cdc_frame() {
        let dir = a4_dir("ddl_frontier");
        let mut cfg = DbConfig::default();
        cfg.cdc.enabled = true;
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let seen = Arc::new(Mutex::new(None));
        {
            let seen = Arc::clone(&seen);
            *db.test_before_ddl_cdc_append_hook.lock().unwrap() =
                Some(Box::new(move |frontier, ddl_ts| {
                    *seen.lock().unwrap() = Some((frontier, ddl_ts));
                }));
        }
        db.create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
        let (frontier, ddl_ts) = seen.lock().unwrap().expect("the DDL appended no frame");
        assert!(
            frontier < ddl_ts,
            "published frontier {frontier} passed DDL {ddl_ts} before its CDC frame"
        );
        assert!(db.published_view_frontier() >= ddl_ts);
        a4_cleanup(dir, db);
    }

    /// A4: on a log with nothing recorded, `create_cdc_slot` refuses history it cannot serve
    /// up front instead of handing out a stream with a silent hole.
    #[test]
    fn cdc_slot_creation_refuses_unrecorded_history_up_front() {
        let (dir, db, a, _) = a4_db("slot_upfront");
        assert!(db.latest_commit_ts() >= 1);
        match db.create_cdc_slot("s", 1, None) {
            Err(Error::CdcSlotExpired { requested_ts, .. }) => assert_eq!(requested_ts, 1),
            other => panic!("expected CdcSlotExpired, got {other:?}"),
        }
        let from = db.latest_commit_ts() + 1;
        db.create_cdc_slot("s", from, None).unwrap();
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(1), Value::Int64(1)])
            .unwrap();
        let ts = txn.commit().unwrap();
        let mut reader = db.open_cdc_slot("s").unwrap();
        assert_eq!(reader.next_batch().unwrap().unwrap().commit_ts, ts);
        drop(reader);
        a4_cleanup(dir, db);
    }

    /// A4 CDC reopen floor: arm a slot at `seed_ts`, commit a frameless transaction, reopen
    /// before any frame exists, then commit a real row: the slot must stream it without a false
    /// `CdcSlotExpired`.
    #[test]
    fn cdc_arming_floor_survives_reopen_before_the_first_frame() {
        let (dir, db, a, _) = a4_db("floor_reopen");
        let (slot, snapshot_txn) = db.create_cdc_slot_with_snapshot("s", None).unwrap();
        let seed_ts = slot.acked_commit_ts;
        drop(snapshot_txn);
        let mut txn = db.begin_txn();
        let row = txn
            .insert(a, vec![Value::Int64(-1), Value::Int64(-1)])
            .unwrap();
        assert!(txn.delete(a, row).unwrap());
        let empty = txn.commit().unwrap();
        assert_eq!(empty, seed_ts + 1);
        assert_eq!(db.cdc.min_available_commit_ts(), 0, "no frame recorded yet");
        drop(db);

        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(7), Value::Int64(7)])
            .unwrap();
        let real = txn.commit().unwrap();
        assert!(db.cdc.min_available_commit_ts() <= empty);
        let mut reader = db
            .open_cdc_slot("s")
            .expect("false CdcSlotExpired after reopen");
        let batch = reader
            .next_batch()
            .unwrap()
            .expect("the real row is missing");
        assert_eq!(batch.commit_ts, real);
        drop(reader);
        a4_cleanup(dir, db);
    }

    /// F-025: a flush waits for a Tier-2 commit paused between WAL sync and publication, then
    /// flushes the published state; nothing the commit installed is lost, and the pre-flush
    /// in-memory runs are released by the flush itself.
    #[test]
    fn cancellation_without_drop_aborts_before_wal_and_stale_drop_cannot_remove_replacement() {
        let (dir, db, a, _) = a4_db("cancel_keeps_view");
        let view = db
            .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let before = db.latest_commit_ts();
        view.cancel();
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(9), Value::Int64(9)])
            .unwrap();
        assert!(matches!(txn.commit(), Err(Error::Cancelled)));
        assert_eq!(db.latest_commit_ts(), before);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 40);
        let pending = db.views.begin_drop("v").unwrap().unwrap();
        assert!(db.drop_view("v").unwrap());
        let next = db
            .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        assert!(db.views.finish_drop(&pending).unwrap().is_none());
        assert!(Arc::ptr_eq(&db.views.get_view("v").unwrap(), &next));
        assert_eq!(snapshot_weight_total(&next.snapshot_output()), 40);
        drop((pending, view, next));
        a4_cleanup(dir, db);
    }

    #[test]
    fn queued_flush_failure_releases_optimistic_writers_and_old_snapshot() {
        let (dir, db, a, _) = a4_db("flush_optimistic");
        let view = db
            .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let old = view.snapshot_output();
        let (paused, waiting) = std::sync::mpsc::channel();
        let (resume, go) = std::sync::mpsc::channel();
        *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| {
            paused.send(()).unwrap();
            go.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let write = |v| {
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(0), Value::Int64(v)])
                .unwrap();
            txn.commit().unwrap()
        };
        std::thread::scope(|scope| {
            let first = scope.spawn(|| write(41));
            waiting.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(view.in_flight_reservations(), 1);
            let failed = scope.spawn(|| {
                crate::exec::spill::run_file::fail_run_write_after(0, || {
                    view.flush_all_spines_to_disk(false)
                })
            });
            view.wait_for_exclusive_queue(1);
            let flush = scope.spawn(|| view.flush_all_spines_to_disk(false));
            view.wait_for_exclusive_queue(2);
            let writer = scope.spawn(|| {
                for i in 42..=61 {
                    write(i);
                }
            });
            view.wait_for_exclusive_queue(3);
            resume.send(()).unwrap();
            first.join().unwrap();
            assert!(failed.join().unwrap().is_err());
            flush.join().unwrap().unwrap();
            writer.join().unwrap();
        });
        assert_eq!(snapshot_weight_total(&old), 40);
        drop(old);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 61);
        assert_eq!(view.in_flight_reservations(), 0);
        assert!(!view.exact_in_progress());
        drop(view);
        a4_cleanup(dir, db);
    }

    /// Fail the test instead of hanging when `handles` do not finish in time.
    fn join_within(handles: Vec<std::thread::JoinHandle<()>>, limit: Duration, context: &str) {
        let deadline = Instant::now() + limit;
        for handle in handles {
            while !handle.is_finished() {
                assert!(Instant::now() < deadline, "{context}: a thread is stuck");
                std::thread::sleep(Duration::from_millis(1));
            }
            handle.join().unwrap();
        }
    }

    /// Refuse each admission of a commit's exact preparation while an async view exists. The
    /// commit pauses the worker, prepares again and succeeds.
    #[test]
    fn commit_refused_memory_pauses_async_workers_and_retries() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
        let (dir, db, a, _) = a4_db("commit_pause");
        let sql = "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k";
        let sync = db
            .create_materialized_view("s", sql, ViewRefreshMode::Sync)
            .unwrap();
        let lagging = db
            .create_materialized_view("l", sql, ViewRefreshMode::Async)
            .unwrap();
        let write = |k| {
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(k), Value::Int64(1)])
                .unwrap();
            txn.commit()
        };
        let (first, labels) = record_admission_labels(|| write(100));
        first.unwrap();
        let mut groups = 5;
        let mut refused = Vec::new();
        for n in 0..labels.len() {
            let (result, label) = refuse_nth_admission(n, || write(200 + n as i64));
            match result {
                Ok(_) => groups += 1,
                Err(Error::MemoryLimitExceeded { .. }) => refused.push(label.unwrap()),
                Err(error) => panic!("{n} {label:?}: {error}"),
            }
            assert_eq!(snapshot_weight_total(&sync.snapshot_output()), groups);
            assert!(!db.views.async_gate().is_paused());
        }
        eprintln!("commit admissions={labels:?} refused={refused:?}");
        assert!(refused.is_empty(), "{refused:?}");
        let last = db.latest_commit_ts();
        assert!(
            lagging
                .wait_for_commit_ts(last, Some(Duration::from_secs(10)))
                .unwrap()
        );
        assert_eq!(snapshot_weight_total(&lagging.snapshot_output()), groups);
        drop((sync, lagging));
        a4_cleanup(dir, db);
    }

    /// An async step holds nearly all memory until a commit asks for it. The commit waits for
    /// that step instead of failing.
    #[test]
    fn commit_waits_for_the_memory_of_a_running_async_step() {
        let (dir, db, a, _) = a4_db("commit_borrow");
        let sql = "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k";
        let sync = db
            .create_materialized_view("s", sql, ViewRefreshMode::Sync)
            .unwrap();
        let lagging = db
            .create_materialized_view("l", sql, ViewRefreshMode::Async)
            .unwrap();
        let (held, holding) = std::sync::mpsc::channel();
        let worker_db = Arc::downgrade(&db);
        lagging.set_test_async_step_hook(Box::new(move |_| {
            let db = worker_db.upgrade().unwrap();
            let memory = Arc::clone(db.memory_manager());
            let mut hog = memory.reserve("hog", None);
            hog.try_grow(memory.available_bytes()).unwrap();
            held.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while !db.views.async_gate().is_paused() && Instant::now() < deadline {
                std::thread::yield_now();
            }
        }));
        commit_pair(&db, a, 50, 1);
        holding.recv_timeout(Duration::from_secs(10)).unwrap();
        commit_pair(&db, a, 51, 1);
        assert_eq!(snapshot_weight_total(&sync.snapshot_output()), 6);
        let last = db.latest_commit_ts();
        assert!(
            lagging
                .wait_for_commit_ts(last, Some(Duration::from_secs(10)))
                .unwrap()
        );
        assert_eq!(snapshot_weight_total(&lagging.snapshot_output()), 6);
        drop((sync, lagging));
        a4_cleanup(dir, db);
    }

    /// Three writers stream optimistic commits while a fourth commits exact ones and two
    /// threads flush, one of them with injected write failures. No optimistic reservation may
    /// overtake a queued flush or exact writer, and every commit must reach the view.
    #[test]
    fn sustained_optimistic_stream_never_overtakes_queued_flushes() {
        const FLUSHES: usize = 25;
        let (dir, db, a, _) = a4_db("flush_stream");
        let view = db
            .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let old = view.snapshot_output();
        let stop = Arc::new(AtomicBool::new(false));
        let rows = Arc::new(std::sync::atomic::AtomicI64::new(40));
        let mut writers = Vec::new();
        for w in 0..4i64 {
            let (db, stop, rows) = (Arc::clone(&db), Arc::clone(&stop), Arc::clone(&rows));
            writers.push(std::thread::spawn(move || {
                // Writer 3 commits a duplicate-heavy batch, so run weights vary.
                let batch = if w == 3 { 64 } else { 1 };
                let mut i = 0;
                while !stop.load(AtomicOrdering::Acquire) {
                    let mut txn = db.begin_txn();
                    for j in 0..batch {
                        let v = if w == 3 { j % 4 } else { i };
                        txn.insert(a, vec![Value::Int64(10 + w), Value::Int64(v)])
                            .unwrap();
                    }
                    txn.commit().unwrap();
                    rows.fetch_add(batch, AtomicOrdering::Relaxed);
                    i += 1;
                }
            }));
        }
        let mut flushers = Vec::new();
        for failing in [false, true] {
            let view = Arc::clone(&view);
            flushers.push(std::thread::spawn(move || {
                for i in 0..FLUSHES {
                    // Let the stream resume first, or back-to-back flushes keep it out.
                    let seen = view.admission_counts().0;
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while view.admission_counts().0 < seen + 2 {
                        assert!(Instant::now() < deadline, "the optimistic stream stalled");
                        std::thread::yield_now();
                    }
                    if failing && i % 2 == 0 {
                        // Fails unless a flush just before it left nothing in memory.
                        let _ = crate::exec::spill::run_file::fail_run_write_after(0, || {
                            view.flush_all_spines_to_disk(false)
                        });
                    } else {
                        view.flush_all_spines_to_disk(false).unwrap();
                    }
                }
            }));
        }
        join_within(flushers, Duration::from_secs(60), "flushes");
        stop.store(true, AtomicOrdering::Release);
        join_within(writers, Duration::from_secs(60), "writers");
        let (optimistic, exclusive, overtaken) = view.admission_counts();
        eprintln!("stream optimistic={optimistic} exclusive={exclusive} overtaken={overtaken}");
        assert!(optimistic >= 2 * FLUSHES as u64);
        assert!(exclusive >= 2 * FLUSHES as u64);
        assert_eq!(overtaken, 0, "a reservation overtook a queued ticket");
        assert_eq!(
            snapshot_weight_total(&old),
            40,
            "an old snapshot must not move"
        );
        drop(old);
        let expected = rows.load(AtomicOrdering::Relaxed);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), expected);
        assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
        assert_eq!(view.in_flight_reservations(), 0);
        view.flush_all_spines_to_disk(false).unwrap();
        assert_eq!(view.spine_stats().mem_runs, 0);
        commit_pair(&db, a, 1, 1);
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), expected + 1);
        drop(view);
        a4_cleanup(dir, db);
    }

    /// Two threads drop and recreate one view by name while writers commit and a third view
    /// depends on a survivor. The survivor misses nothing and its drop stays rejected.
    #[test]
    fn racing_drops_and_replacements_lose_no_delta_of_a_survivor() {
        let (dir, db, a, _) = a4_db("drop_race");
        let survivor = db
            .create_materialized_view("s", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let dependent = db
            .create_materialized_view(
                "d",
                "SELECT k, COUNT(*) AS c FROM s GROUP BY k",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let rows = Arc::new(std::sync::atomic::AtomicI64::new(40));
        let mut writers = Vec::new();
        for w in 0..2i64 {
            let (db, stop, rows) = (Arc::clone(&db), Arc::clone(&stop), Arc::clone(&rows));
            writers.push(std::thread::spawn(move || {
                let mut i = 0;
                while !stop.load(AtomicOrdering::Acquire) {
                    commit_pair(&db, a, i % 4, 100 + w);
                    rows.fetch_add(1, AtomicOrdering::Relaxed);
                    i += 1;
                }
            }));
        }
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut droppers = Vec::new();
        for _ in 0..2 {
            let (db, dropped) = (Arc::clone(&db), Arc::clone(&dropped));
            droppers.push(std::thread::spawn(move || {
                for _ in 0..10 {
                    match db.create_materialized_view(
                        "v",
                        "SELECT v, COUNT(*) FROM a GROUP BY v",
                        ViewRefreshMode::Sync,
                    ) {
                        Ok(_) => {}
                        Err(error) => {
                            assert!(error.to_string().contains("already exists"), "{error}");
                        }
                    }
                    if db.drop_view("v").unwrap() {
                        dropped.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    let error = db.drop_view("s").unwrap_err();
                    assert!(matches!(error, Error::SqlExec(_)), "{error}");
                }
            }));
        }
        join_within(droppers, Duration::from_secs(60), "drops");
        stop.store(true, AtomicOrdering::Release);
        join_within(writers, Duration::from_secs(60), "writers");
        assert!(dropped.load(AtomicOrdering::Relaxed) >= 10);
        let expected = rows.load(AtomicOrdering::Relaxed);
        assert_eq!(snapshot_weight_total(&survivor.snapshot_output()), expected);
        for view in [&survivor, &dependent] {
            assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
        }
        assert_eq!(snapshot_weight_total(&dependent.snapshot_output()), 4);
        assert_seed_released(&db, "drop race");
        drop((survivor, dependent));
        a4_cleanup(dir, db);
    }

    /// Drop the database while views it handed out are being flushed, scanned and waited on.
    /// Every thread returns, and a reopened database holds every commit.
    #[test]
    fn shutdown_races_flushes_readers_and_waiters_without_hanging() {
        for round in 0..6 {
            let (dir, db, a, _) = a4_db("shutdown_race");
            let mut threads = Vec::new();
            for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
                let view = db
                    .create_materialized_view(
                        &format!("v{mode:?}"),
                        "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k",
                        mode,
                    )
                    .unwrap();
                for role in 0..3 {
                    let view = Arc::clone(&view);
                    threads.push(std::thread::spawn(move || match role {
                        0 => {
                            for _ in 0..20 {
                                // Shutdown cancels an async view, so its flush may stop early.
                                match view.flush_all_spines_to_disk(false) {
                                    Ok(()) | Err(Error::Cancelled) => {}
                                    Err(error) => panic!("{error}"),
                                }
                            }
                        }
                        1 => {
                            for _ in 0..20 {
                                assert!(snapshot_weight_total(&view.snapshot_output()) <= 5);
                            }
                        }
                        // Never reached: only shutdown or the deadline can end this wait.
                        _ => {
                            let wait =
                                view.wait_for_commit_ts(u64::MAX, Some(Duration::from_secs(20)));
                            assert!(!matches!(wait, Ok(true)));
                        }
                    }));
                }
            }
            for i in 0..round * 4 {
                commit_pair(&db, a, 9, i);
            }
            let started = Instant::now();
            drop(db);
            let stopped = started.elapsed();
            join_within(threads, Duration::from_secs(30), "shutdown");
            eprintln!(
                "shutdown round={round} drop={stopped:?} all={:?}",
                started.elapsed()
            );
            assert!(stopped < Duration::from_secs(10));
            let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
            let view = db
                .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
                .unwrap();
            assert_eq!(
                snapshot_weight_total(&view.snapshot_output()),
                40 + round * 4
            );
            drop(view);
            a4_cleanup(dir, db);
        }
    }

    #[test]
    fn view_flush_waits_for_an_in_flight_exact_commit() {
        let (dir, db, a, _) = a4_db("f025_flush");
        let view = db
            .create_materialized_view(
                "g",
                "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_ts| {
            paused_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        std::thread::scope(|scope| {
            let committer = scope.spawn(|| {
                let mut txn = db.begin_txn();
                for i in 0..20i64 {
                    txn.insert(a, vec![Value::Int64(i % 4), Value::Int64(1000 + i)])
                        .unwrap();
                }
                txn.commit().unwrap()
            });
            paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(
                view.exact_in_progress(),
                "the commit should hold the exact marker"
            );
            let (flushed_tx, flushed_rx) = std::sync::mpsc::channel();
            let view = &view;
            let flusher = scope.spawn(move || {
                view.flush_all_spines_to_disk(false).unwrap();
                flushed_tx.send(()).unwrap();
            });
            view.wait_for_exclusive_queue(1);
            let second = scope.spawn(move || view.flush_all_spines_to_disk(false).unwrap());
            view.wait_for_exclusive_queue(2);
            assert!(
                flushed_rx.try_recv().is_err(),
                "flush ran while an exact step sat between preparation and publication"
            );
            resume_tx.send(()).unwrap();
            committer.join().unwrap();
            flushed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            flusher.join().unwrap();
            second.join().unwrap();
        });
        assert_eq!(view.spine_stats().mem_runs, 0, "flush left in-memory runs");
        // The flush republished the output: readers no longer pin the pre-flush runs.
        let published = view.snapshot_output();
        assert!(
            published
                .runs()
                .iter()
                .all(|r| matches!(r, crate::exec::spill::SpineRun::OnDisk(_))),
            "the published output snapshot still references pre-flush in-memory runs"
        );
        drop(published);
        // 60 rows in 4 groups, 15 per group; SUM over the original and new values.
        let mut totals: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
        for i in 0..40i64 {
            let e = totals.entry(i % 4).or_default();
            e.0 += 1;
            e.1 += i;
        }
        for i in 0..20i64 {
            let e = totals.entry(i % 4).or_default();
            e.0 += 1;
            e.1 += 1000 + i;
        }
        let mut seen = BTreeMap::new();
        let cancelled = AtomicBool::new(false);
        let snap = view.snapshot_output();
        let mut iter = snap.scan_all(&cancelled).unwrap();
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            let cols: Vec<&arrow_array::Int64Array> = (0..3)
                .map(|c| eb.batch.column(c).as_any().downcast_ref().unwrap())
                .collect();
            for r in 0..eb.num_rows() {
                assert_eq!(eb.weights_slice().map_or(1, |w| w[r]), 1);
                seen.insert(cols[0].value(r), (cols[1].value(r), cols[2].value(r)));
            }
        }
        assert_eq!(seen, totals);
        // A commit after the flush still applies on top of the flushed runs.
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(0), Value::Int64(5)])
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(snapshot_weight_total(&view.snapshot_output()), 4);
        drop((iter, snap, view));
        a4_cleanup(dir, db);
    }

    /// A4: Tier-2 commits on disjoint views no longer serialize on one global lock across WAL
    /// sync: while one commit holds view `x`'s fallback lock, a commit that only steps view `y`
    /// completes.
    #[test]
    fn tier2_commits_on_disjoint_views_do_not_serialize() {
        let (dir, db, a, b) = a4_db("tier2_disjoint");
        let _x = db
            .create_materialized_view("x", "SELECT DISTINCT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let _y = db
            .create_materialized_view("y", "SELECT DISTINCT k FROM b", ViewRefreshMode::Sync)
            .unwrap();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        db.views
            .set_test_after_fallback_locks_hook(Box::new(move || {
                held_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
        std::thread::scope(|scope| {
            let db = &db;
            let slow = scope.spawn(move || {
                let mut txn = db.begin_txn();
                txn.insert(a, vec![Value::Int64(50), Value::Int64(0)])
                    .unwrap();
                txn.commit().unwrap()
            });
            held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let mut txn = db.begin_txn();
                txn.insert(b, vec![Value::Int64(60), Value::Int64(0)])
                    .unwrap();
                done_tx.send(txn.commit().unwrap()).unwrap();
            });
            let fast = done_rx.recv_timeout(Duration::from_secs(10));
            release_tx.send(()).unwrap();
            fast.expect("a commit on view y waited for the commit holding view x");
            slow.join().unwrap();
        });
        a4_cleanup(dir, db);
    }

    /// A4 cancellation: pause the step of the operator labelled `label`, then DROP the view:
    /// the drop returns promptly, the paused step observes the token and returns
    /// `Error::Cancelled` from inside the operator, and (Sync) the commit that ran it succeeds.
    fn assert_drop_cancels_operator(label: &'static str, sql: &str, mode: ViewRefreshMode) {
        let (dir, db, a, b) = a4_db(&format!("cancel_{label}_{mode:?}"));
        let hooks = Arc::new(crate::dbsp::ops::TestOpHooks::default());
        *db.test_op_hooks.lock().unwrap() = Some(Arc::clone(&hooks));
        let view = db.create_materialized_view("v", sql, mode).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        hooks.arm(
            label,
            Box::new(move |token: &AtomicBool| {
                entered_tx.send(()).unwrap();
                let deadline = Instant::now() + Duration::from_secs(10);
                while !token.load(AtomicOrdering::Acquire) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }),
        );
        std::thread::scope(|scope| {
            let committer = scope.spawn(|| {
                let mut txn = db.begin_txn();
                txn.insert(a, vec![Value::Int64(1), Value::Int64(77)])
                    .unwrap();
                txn.insert(b, vec![Value::Int64(1), Value::Int64(88)])
                    .unwrap();
                txn.commit()
            });
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| panic!("{label}/{mode:?}: the operator step never ran"));
            let started = Instant::now();
            assert!(db.drop_view("v").unwrap());
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "{label}/{mode:?}: drop_view waited for the step"
            );
            assert_eq!(
                hooks.wait_outcome(Duration::from_secs(10)),
                Some(true),
                "{label}/{mode:?}: the operator did not observe the cancellation"
            );
            committer
                .join()
                .unwrap()
                .unwrap_or_else(|e| panic!("{label}/{mode:?}: the commit failed: {e:?}"));
        });
        assert!(view.is_dropped());
        drop(view);
        a4_cleanup(dir, db);
    }

    const A4_OPERATOR_QUERIES: [(&str, &str); 5] = [
        ("distinct", "SELECT DISTINCT k FROM a"),
        ("join", "SELECT a.k, a.v, b.w FROM a JOIN b ON a.k = b.k"),
        ("group_by", "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k"),
        (
            "window",
            "SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM a",
        ),
        ("top_k", "SELECT k, v FROM a ORDER BY v DESC LIMIT 3"),
    ];

    #[test]
    fn drop_view_cancels_every_stateful_operator_in_a_sync_commit() {
        for (label, sql) in A4_OPERATOR_QUERIES {
            assert_drop_cancels_operator(label, sql, ViewRefreshMode::Sync);
        }
    }

    #[test]
    fn drop_view_cancels_every_stateful_operator_in_an_async_worker() {
        for (label, sql) in A4_OPERATOR_QUERIES {
            assert_drop_cancels_operator(label, sql, ViewRefreshMode::Async);
        }
    }

    /// A4: a view whose DROP has begun accepts no new dependents, so the drop can never be
    /// refused after it cancelled the view.
    #[test]
    fn a_view_being_dropped_accepts_no_dependents() {
        let (dir, db, _, _) = a4_db("drop_dependents");
        let u = db
            .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        db.views.begin_drop("u").unwrap().unwrap();
        let err = db
            .create_materialized_view("w", "SELECT k FROM u", ViewRefreshMode::Sync)
            .err()
            .expect("a dependent of a view being dropped was registered");
        assert!(err.to_string().contains("being dropped"), "{err}");
        assert!(db.drop_view("u").unwrap());
        drop(u);
        a4_cleanup(dir, db);
    }
}
