//! Apache Arrow vectorized scans and compute over PAX leaf pages,
//! and universal columnar `ExecBatch` primitives.

pub mod batch;
pub(crate) mod group_index;
pub(crate) mod join_core;
pub(crate) mod keys;
pub mod pipeline;
#[cfg(test)]
pub(crate) mod profile;
pub(crate) mod selection;
pub mod spill;
pub(crate) mod stop;
pub mod telemetry;
pub mod vec_expr;
pub mod xxh3;

use std::collections::VecDeque;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_arith::aggregate;
use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    GenericByteViewArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray, UInt16Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_ord::cmp;
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use arrow_select::{filter, take};

pub use batch::{
    ExecBatch, ExecBatchCoalescer, arrow_schema_from_metas, arrow_schema_from_types,
    arrow_type_to_fdb, compact_byte_view_record_batch, extract_value_at, rows_to_record_batch,
    value_to_array, zero_col_record_batch,
};
pub use pipeline::{
    BoxedOp, BoxedSink, BoxedSource, ExecContext, Pipeline, PipelineBatchIter, PipelineSink,
    PipelineSource, VectorizedOp, execute_pipeline, execute_pipelines,
};
pub use spill::{
    BloomKeyExtractor, ColumnarSpine, DEFAULT_MAX_OPEN_RUN_FDS, MemoryManager, MemoryPressure,
    MemoryReservation, MergeCursor, MergeMode, MergeRunSource, OpContext, QueryMemoryAccount,
    RunFdPool, RunFdPoolStats, RunFileReader, RunFileWriter, SpillManager, SpineBacking,
    SpineKeySpec, SpineRun, SpineScanIter, SpineSnapshot, SpineStats,
};
pub use vec_expr::{ColumnarValue, VecExpr};

use crate::btree::{TableHandle, descend_to_leaf};
use crate::error::{Error, Result};
use crate::mvcc::hint_sweeper::HintSweeper;
use crate::mvcc::txn::{HistoryRead, Snapshot, TxnManager};
use crate::page::pax_leaf::PaxLeafRef;
use crate::storage::buffer_pool::{BufferPool, FetchHint};
use crate::types::{PageId, RowId, TableSchema, Value};

/// Default number of PAX leaf pages snapshotted per `smo_lock.read()` chunk.
pub const DEFAULT_CURSOR_CHUNK_LEAVES: usize = 64;

/// Default target row count per coalesced output `RecordBatch`.
pub const DEFAULT_TARGET_BATCH_SIZE: usize = 4096;

/// Default target logical byte size per coalesced `ExecBatch` (4 MiB).
pub const DEFAULT_TARGET_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Minimum allowed configured `target_batch_bytes` (16 KiB).
pub const MIN_TARGET_BATCH_BYTES: usize = 16 * 1024;

/// Default total RAM budget across active OLAP spills and in-memory DBSP Spine levels (512 MiB).
pub const DEFAULT_MEMORY_LIMIT_BYTES: usize = 512 * 1024 * 1024;

/// Default spill trigger ratio of `memory_limit_bytes`.
pub const DEFAULT_SPILL_TRIGGER_RATIO: f64 = 0.75;

/// Default per-DBSP-Spine in-memory run budget before flushing L2+ to disk (32 MiB).
pub const DEFAULT_SPINE_MEM_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Default amount of new CDC data between background checkpoints of materialized views (64 MiB).
pub const DEFAULT_VIEW_CHECKPOINT_DELTA_BYTES: u64 = 64 * 1024 * 1024;

/// Default bound on the sum of the limits of all in-memory views (256 MiB).
pub const DEFAULT_IN_MEMORY_VIEW_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Default limit of an in-memory view that names none (64 MiB).
pub const DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES: usize = 64 * 1024 * 1024;

/// Limits an in-memory view can have. One run addresses its keys with 32-bit offsets.
pub(crate) const IN_MEMORY_VIEW_LIMIT_RANGE: std::ops::RangeInclusive<usize> =
    1024 * 1024..=u32::MAX as usize;

/// Maximum allowed parallel pipeline worker threads per query execution.
pub const MAX_WORKER_THREADS: usize = 256;

/// Unified execution configuration embedded in [`crate::DbConfig`].
#[derive(Debug, Clone)]
pub struct ExecutionConfig {
    /// Nonempty frontiers per recursive CTE, including the anchor.
    pub max_recursion_rounds: usize,
    /// Cumulative step rows per recursive CTE (zero means unlimited).
    pub max_recursion_rows: u64,
    /// Default `recursive_lazy_build_threshold` session setting θ in `0.0..=1.0` (ENG-4).
    /// A recursive step joined to an indexed base table probes the index while the
    /// cumulative frontier stays at most θ times the table's estimated row count, then
    /// builds the hoisted hash table once. `0.0` always hashes, `1.0` always probes.
    pub recursive_lazy_build_threshold: f64,
    /// Total RAM budget across active OLAP spills and in-memory DBSP Spine levels (default: 512 MiB).
    pub memory_limit_bytes: usize,
    /// Fraction of `memory_limit_bytes` above which global reservation pressure signals spill
    /// (default: 0.75).
    pub spill_trigger_ratio: f64,
    /// Root for temporary OLAP spill files. Each database uses a private child of a
    /// configured root. The default uses the database-local `<db_dir>/tmp_spill`.
    /// The root and its ancestors must be trusted to keep the spill directory in place.
    pub spill_dir: Option<PathBuf>,
    /// Database-wide limit for live ephemeral files, including session PAX pages.
    pub max_spill_bytes: Option<u64>,
    /// Worker threads for morsel-driven parallel pipelines (default: available parallelism, min 1).
    pub worker_threads: usize,
    /// Target rows per coalesced `ExecBatch` (default: 4096).
    pub target_batch_size: usize,
    /// Target logical bytes per coalesced `ExecBatch` (default: 4 MiB).
    pub target_batch_bytes: usize,
    /// PAX leaves scanned per `smo_lock.read()` chunk (default: 64).
    pub cursor_chunk_leaves: usize,
    /// Per-DBSP-Spine in-memory run budget before flushing L2+ to disk (default: 32 MiB).
    pub spine_mem_budget_bytes: usize,
    /// Bytes appended to the CDC log after which every materialized view is checkpointed in the
    /// background (default: 64 MiB). This bounds what an open has to replay. Zero turns the
    /// trigger off. Explicit and database checkpoints, and the first one of a new view, still
    /// run.
    pub view_checkpoint_delta_bytes: u64,
    /// Bound on the sum of the limits of all in-memory views (default: 256 MiB). It comes on
    /// top of `memory_limit_bytes`. Zero turns in-memory views off.
    pub in_memory_view_budget_bytes: usize,
    /// If set, all in-memory views that a user creates share one pool of this size, which the first
    /// of them claims from `in_memory_view_budget_bytes`. Their `limit_bytes` then claims nothing and
    /// is only the most that one of them may use. If the pool is full, the view that needs more is
    /// evicted. Zero (default) gives each view a pool of its own, as for views of the host.
    pub in_memory_view_user_budget_bytes: usize,
    /// Limit of an in-memory view created without `limit_bytes` (default: 64 MiB).
    pub in_memory_view_default_limit_bytes: usize,
    /// Computing time that a `REFRESH SYNC` in-memory view created without `limit_step_ms` may use
    /// in one commit, in milliseconds (default: 0, no limit). A view that needs more is evicted.
    /// Needs Linux or Android. A view that a user creates never gets more than this, whatever its
    /// `limit_step_ms` says.
    pub in_memory_view_default_limit_step_ms: u32,
    /// Computing time that all `REFRESH SYNC` in-memory views of one user together may use in one
    /// commit, in milliseconds (default: 0, no limit). Once it is used up, the view that is being
    /// computed is evicted, and so is each one of the user that the commit has not reached yet. Needs
    /// Linux or Android.
    pub in_memory_view_user_limit_step_ms: u32,
    /// Users may only create materialized views `IN MEMORY` (default: false). A durable `REFRESH
    /// SYNC` view whose query fails or is slow makes the commits of everybody fail or wait, and no
    /// limit applies to it. Existing views stay.
    pub user_views_in_memory_only: bool,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        let worker_threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .clamp(1, MAX_WORKER_THREADS);
        Self {
            max_recursion_rounds: pipeline::DEFAULT_MAX_RECURSION_ROUNDS,
            max_recursion_rows: 0,
            recursive_lazy_build_threshold: pipeline::DEFAULT_RECURSIVE_LAZY_BUILD_THRESHOLD,
            memory_limit_bytes: DEFAULT_MEMORY_LIMIT_BYTES,
            spill_trigger_ratio: DEFAULT_SPILL_TRIGGER_RATIO,
            spill_dir: None,
            max_spill_bytes: None,
            worker_threads,
            target_batch_size: DEFAULT_TARGET_BATCH_SIZE,
            target_batch_bytes: DEFAULT_TARGET_BATCH_BYTES,
            cursor_chunk_leaves: DEFAULT_CURSOR_CHUNK_LEAVES,
            spine_mem_budget_bytes: DEFAULT_SPINE_MEM_BUDGET_BYTES,
            view_checkpoint_delta_bytes: DEFAULT_VIEW_CHECKPOINT_DELTA_BYTES,
            in_memory_view_budget_bytes: DEFAULT_IN_MEMORY_VIEW_BUDGET_BYTES,
            in_memory_view_user_budget_bytes: 0,
            in_memory_view_default_limit_bytes: DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES,
            in_memory_view_default_limit_step_ms: 0,
            in_memory_view_user_limit_step_ms: 0,
            user_views_in_memory_only: false,
        }
    }
}

impl ExecutionConfig {
    /// Derive the low-level [`PaxScanConfig`] for [`PaxRangeCursor`], clamping sizes to valid floors.
    #[inline]
    pub fn pax_scan_config(&self) -> PaxScanConfig {
        PaxScanConfig {
            cursor_chunk_leaves: self.cursor_chunk_leaves.max(1),
            target_batch_size: self.target_batch_size.max(1),
            target_batch_bytes: self.target_batch_bytes.max(MIN_TARGET_BATCH_BYTES),
        }
    }

    /// Validate execution configuration invariants when opening a database.
    pub fn validate(&self) -> Result<()> {
        if self.max_recursion_rounds == 0
            || self.max_recursion_rounds > i64::MAX as usize
            || self.max_recursion_rows > i64::MAX as u64
        {
            return Err(Error::InvalidConfig("invalid recursion limits".into()));
        }
        if !(0.0..=1.0).contains(&self.recursive_lazy_build_threshold) {
            return Err(Error::InvalidConfig(format!(
                "exec.recursive_lazy_build_threshold must be in [0.0, 1.0], got {}",
                self.recursive_lazy_build_threshold
            )));
        }
        if self.memory_limit_bytes == 0 {
            return Err(Error::InvalidConfig(
                "exec.memory_limit_bytes must be > 0".into(),
            ));
        }
        if !self.spill_trigger_ratio.is_finite()
            || self.spill_trigger_ratio <= 0.0
            || self.spill_trigger_ratio > 1.0
        {
            return Err(Error::InvalidConfig(format!(
                "exec.spill_trigger_ratio must be finite in (0.0, 1.0], got {}",
                self.spill_trigger_ratio
            )));
        }
        for (field, size) in [
            ("spine_mem_budget_bytes", self.spine_mem_budget_bytes),
            ("worker_threads", self.worker_threads),
            ("target_batch_size", self.target_batch_size),
            ("cursor_chunk_leaves", self.cursor_chunk_leaves),
        ] {
            if size == 0 {
                return Err(Error::InvalidConfig(format!("exec.{field} must be > 0")));
            }
        }
        if self.target_batch_bytes < MIN_TARGET_BATCH_BYTES {
            return Err(Error::InvalidConfig(format!(
                "exec.target_batch_bytes must be >= {MIN_TARGET_BATCH_BYTES}, got {}",
                self.target_batch_bytes
            )));
        }
        if !IN_MEMORY_VIEW_LIMIT_RANGE.contains(&self.in_memory_view_default_limit_bytes) {
            return Err(Error::InvalidConfig(format!(
                "exec.in_memory_view_default_limit_bytes must be from {} to {}, got {}",
                IN_MEMORY_VIEW_LIMIT_RANGE.start(),
                IN_MEMORY_VIEW_LIMIT_RANGE.end(),
                self.in_memory_view_default_limit_bytes
            )));
        }
        // Without room for one user, no user could create a view. With a budget of zero there are no
        // in-memory views at all.
        let of_user = self.in_memory_view_user_budget_bytes;
        let budget = self.in_memory_view_budget_bytes;
        if of_user > 0
            && (!IN_MEMORY_VIEW_LIMIT_RANGE.contains(&of_user) || budget > 0 && of_user > budget)
        {
            return Err(Error::InvalidConfig(format!(
                "exec.in_memory_view_user_budget_bytes must be 0, or from {} to {} and at most \
                 exec.in_memory_view_budget_bytes, got {of_user}",
                IN_MEMORY_VIEW_LIMIT_RANGE.start(),
                IN_MEMORY_VIEW_LIMIT_RANGE.end(),
            )));
        }
        if self.in_memory_view_default_limit_step_ms > 0
            || self.in_memory_view_user_limit_step_ms > 0
        {
            crate::dbsp::step::check_time_limits_supported()?;
        }
        if self.worker_threads > MAX_WORKER_THREADS {
            return Err(Error::InvalidConfig(format!(
                "exec.worker_threads must be <= {MAX_WORKER_THREADS}, got {}",
                self.worker_threads
            )));
        }
        Ok(())
    }
}

/// Snapshot of runtime execution telemetry counters for a query or session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionStats {
    pub rows_scanned: u64,
    pub batches_processed: u64,
    pub pipelines_executed: u64,
    /// Peak tracked execution memory reserved by this query (bytes).
    pub peak_memory_bytes: u64,
    /// Total bytes written to temporary spill files by this query.
    pub bytes_spilled: u64,
    /// Total temporary spill files created by this query.
    pub spill_files_created: u64,
    /// Spine compactions performed during this statement or transaction commit.
    pub spine_compactions: u64,
    pub grace_hash_builds: u64,
    pub ram_hash_builds: u64,
    /// Adaptive recursive step rounds that probed a base-table index (ENG-4).
    pub recursive_inlj_rounds: u64,
    /// Adaptive recursive step rounds that probed the lazily built hash table (ENG-4).
    pub recursive_hash_rounds: u64,
    /// Step rounds evaluated by recursive CTE groups, including each group's final round.
    pub recursive_rounds: u64,
    /// Rows of every nonempty recursive frontier, anchors included.
    pub recursive_frontier_rows: u64,
    /// Largest single recursive frontier.
    pub recursive_max_frontier_rows: u64,
    /// Loop-invariant breakers hoisted out of recursive steps and built (ENG-1).
    pub recursive_invariant_builds: u64,
    /// Worst-case optimal multiway joins executed (ENG-8).
    pub multiway_joins: u64,
    /// Hash partitions a multiway join processed out of core.
    pub multiway_partitions: u64,
    /// Most partial bindings a multiway join found for any one variable prefix: the size of
    /// its largest intermediate result, had it been materialized.
    pub multiway_peak_rows: u64,
}

impl ExecutionStats {
    /// Add what a later part of the same statement did.
    pub(crate) fn absorb(&mut self, other: &Self) {
        self.rows_scanned += other.rows_scanned;
        self.batches_processed += other.batches_processed;
        self.pipelines_executed += other.pipelines_executed;
        self.peak_memory_bytes = self.peak_memory_bytes.max(other.peak_memory_bytes);
        self.bytes_spilled += other.bytes_spilled;
        self.spill_files_created += other.spill_files_created;
    }
}

/// Thread-safe execution telemetry accumulator updated by parallel pipeline workers.
#[derive(Debug)]
pub struct AtomicExecutionStats {
    rows_scanned: AtomicU64,
    batches_processed: AtomicU64,
    pipelines_executed: AtomicU64,
    peak_memory_bytes: AtomicU64,
    bytes_spilled: AtomicU64,
    spill_files_created: AtomicU64,
    spine_compactions: AtomicU64,
    grace_hash_builds: AtomicU64,
    ram_hash_builds: AtomicU64,
    recursive_inlj_rounds: AtomicU64,
    recursive_hash_rounds: AtomicU64,
    recursive_rounds: AtomicU64,
    recursive_frontier_rows: AtomicU64,
    recursive_max_frontier_rows: AtomicU64,
    recursive_invariant_builds: AtomicU64,
    multiway_joins: AtomicU64,
    multiway_partitions: AtomicU64,
    multiway_peak_rows: AtomicU64,
    query_mem: Arc<QueryMemoryAccount>,
    progress: Arc<telemetry::ExecutionProgress>,
    analyze: Option<Arc<telemetry::AnalyzeTelemetry>>,
}

impl Default for AtomicExecutionStats {
    fn default() -> Self {
        Self {
            rows_scanned: AtomicU64::new(0),
            batches_processed: AtomicU64::new(0),
            pipelines_executed: AtomicU64::new(0),
            peak_memory_bytes: AtomicU64::new(0),
            bytes_spilled: AtomicU64::new(0),
            spill_files_created: AtomicU64::new(0),
            spine_compactions: AtomicU64::new(0),
            grace_hash_builds: AtomicU64::new(0),
            ram_hash_builds: AtomicU64::new(0),
            recursive_inlj_rounds: AtomicU64::new(0),
            recursive_hash_rounds: AtomicU64::new(0),
            recursive_rounds: AtomicU64::new(0),
            recursive_frontier_rows: AtomicU64::new(0),
            recursive_max_frontier_rows: AtomicU64::new(0),
            recursive_invariant_builds: AtomicU64::new(0),
            multiway_joins: AtomicU64::new(0),
            multiway_partitions: AtomicU64::new(0),
            multiway_peak_rows: AtomicU64::new(0),
            query_mem: Arc::new(QueryMemoryAccount::new()),
            progress: Arc::default(),
            analyze: None,
        }
    }
}

impl AtomicExecutionStats {
    pub fn from_stats(stats: ExecutionStats) -> Self {
        Self {
            rows_scanned: AtomicU64::new(stats.rows_scanned),
            batches_processed: AtomicU64::new(stats.batches_processed),
            pipelines_executed: AtomicU64::new(stats.pipelines_executed),
            peak_memory_bytes: AtomicU64::new(stats.peak_memory_bytes),
            bytes_spilled: AtomicU64::new(stats.bytes_spilled),
            spill_files_created: AtomicU64::new(stats.spill_files_created),
            spine_compactions: AtomicU64::new(stats.spine_compactions),
            grace_hash_builds: AtomicU64::new(stats.grace_hash_builds),
            ram_hash_builds: AtomicU64::new(stats.ram_hash_builds),
            recursive_inlj_rounds: AtomicU64::new(stats.recursive_inlj_rounds),
            recursive_hash_rounds: AtomicU64::new(stats.recursive_hash_rounds),
            recursive_rounds: AtomicU64::new(stats.recursive_rounds),
            recursive_frontier_rows: AtomicU64::new(stats.recursive_frontier_rows),
            recursive_max_frontier_rows: AtomicU64::new(stats.recursive_max_frontier_rows),
            recursive_invariant_builds: AtomicU64::new(stats.recursive_invariant_builds),
            multiway_joins: AtomicU64::new(stats.multiway_joins),
            multiway_partitions: AtomicU64::new(stats.multiway_partitions),
            multiway_peak_rows: AtomicU64::new(stats.multiway_peak_rows),
            query_mem: Arc::new(QueryMemoryAccount::new()),
            progress: Arc::default(),
            analyze: None,
        }
    }

    /// Report recursion progress into `progress` (shared with a [`crate::CancelToken`]),
    /// clearing whatever an earlier statement left there.
    pub fn with_progress(mut self, progress: Arc<telemetry::ExecutionProgress>) -> Self {
        progress.reset();
        self.progress = progress;
        self
    }

    /// Collect `EXPLAIN ANALYZE` stage telemetry into `analyze`.
    pub fn with_analyze(mut self, analyze: Arc<telemetry::AnalyzeTelemetry>) -> Self {
        self.analyze = Some(analyze);
        self
    }

    /// Live recursion progress of this statement.
    #[inline]
    pub fn progress(&self) -> &Arc<telemetry::ExecutionProgress> {
        &self.progress
    }

    /// `EXPLAIN ANALYZE` telemetry, when requested.
    #[inline]
    pub(crate) fn analyze(&self) -> Option<&Arc<telemetry::AnalyzeTelemetry>> {
        self.analyze.as_ref()
    }

    /// Count one evaluated recursive step round.
    #[inline]
    pub(crate) fn record_recursive_step_round(&self) {
        self.recursive_rounds.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one nonempty recursive frontier of `rows` rows.
    #[inline]
    pub(crate) fn record_recursive_frontier(&self, rows: u64) {
        self.recursive_frontier_rows
            .fetch_add(rows, Ordering::Relaxed);
        self.recursive_max_frontier_rows
            .fetch_max(rows, Ordering::Relaxed);
    }

    /// Count one hoisted loop-invariant breaker build (ENG-1).
    #[inline]
    pub(crate) fn record_invariant_build(&self) {
        self.recursive_invariant_builds
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count one executed multiway join (ENG-8).
    #[inline]
    pub(crate) fn record_multiway_join(&self) {
        self.multiway_joins.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one out-of-core multiway join partition.
    #[inline]
    pub(crate) fn record_multiway_partition(&self) {
        self.multiway_partitions.fetch_add(1, Ordering::Relaxed);
    }

    /// Raise the peak partial-binding count of multiway joins to at least `rows`.
    #[inline]
    pub(crate) fn record_multiway_peak_rows(&self, rows: u64) {
        self.multiway_peak_rows.fetch_max(rows, Ordering::Relaxed);
    }

    /// Borrow the per-query memory account tracked across all [`MemoryReservation`]s of this query.
    #[inline]
    pub fn query_memory_account(&self) -> &Arc<QueryMemoryAccount> {
        &self.query_mem
    }

    #[inline]
    pub fn add_rows_scanned(&self, rows: u64) {
        self.rows_scanned.fetch_add(rows, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_batches_processed(&self, batches: u64) {
        self.batches_processed.fetch_add(batches, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_hash_build(&self, spilled: bool) {
        let counter = if spilled {
            &self.grace_hash_builds
        } else {
            &self.ram_hash_builds
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one adaptive recursive step round by the join mode it ran with (ENG-4).
    #[inline]
    pub(crate) fn record_recursive_round(&self, index_probe: bool) {
        let counter = if index_probe {
            &self.recursive_inlj_rounds
        } else {
            &self.recursive_hash_rounds
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_pipelines_executed(&self) {
        self.pipelines_executed.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_peak_memory(&self, bytes: u64) {
        self.peak_memory_bytes.fetch_max(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_bytes_spilled(&self, bytes: u64) {
        self.bytes_spilled.fetch_add(bytes, Ordering::Relaxed);
        #[cfg(test)]
        profile::observe(|p| p.spilled += bytes);
    }

    #[inline]
    pub fn inc_spill_files_created(&self) {
        self.spill_files_created.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_spine_compactions(&self, compactions: u64) {
        if compactions > 0 {
            self.spine_compactions
                .fetch_add(compactions, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn inc_spine_compactions(&self) {
        self.add_spine_compactions(1);
    }

    /// Read each counter independently. During concurrent updates the values may reflect
    /// different instants. Read after workers have finished for stable totals.
    pub fn snapshot(&self) -> ExecutionStats {
        let peak_mem = self
            .peak_memory_bytes
            .load(Ordering::Relaxed)
            .max(self.query_mem.peak_bytes() as u64);
        ExecutionStats {
            rows_scanned: self.rows_scanned.load(Ordering::Relaxed),
            batches_processed: self.batches_processed.load(Ordering::Relaxed),
            pipelines_executed: self.pipelines_executed.load(Ordering::Relaxed),
            peak_memory_bytes: peak_mem,
            bytes_spilled: self.bytes_spilled.load(Ordering::Relaxed),
            spill_files_created: self.spill_files_created.load(Ordering::Relaxed),
            spine_compactions: self.spine_compactions.load(Ordering::Relaxed),
            grace_hash_builds: self.grace_hash_builds.load(Ordering::Relaxed),
            ram_hash_builds: self.ram_hash_builds.load(Ordering::Relaxed),
            recursive_inlj_rounds: self.recursive_inlj_rounds.load(Ordering::Relaxed),
            recursive_hash_rounds: self.recursive_hash_rounds.load(Ordering::Relaxed),
            recursive_rounds: self.recursive_rounds.load(Ordering::Relaxed),
            recursive_frontier_rows: self.recursive_frontier_rows.load(Ordering::Relaxed),
            recursive_max_frontier_rows: self.recursive_max_frontier_rows.load(Ordering::Relaxed),
            recursive_invariant_builds: self.recursive_invariant_builds.load(Ordering::Relaxed),
            multiway_joins: self.multiway_joins.load(Ordering::Relaxed),
            multiway_partitions: self.multiway_partitions.load(Ordering::Relaxed),
            multiway_peak_rows: self.multiway_peak_rows.load(Ordering::Relaxed),
        }
    }
}

/// Tuning parameters for chunked, coalesced PAX scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaxScanConfig {
    /// Maximum PAX leaves snapshotted under a single `smo_lock.read()` acquisition.
    pub cursor_chunk_leaves: usize,
    /// Target rows per coalesced Arrow scan batch. DBSP deltas retain per-leaf batches.
    pub target_batch_size: usize,
    /// Target logical bytes per coalesced Arrow scan batch.
    pub target_batch_bytes: usize,
}

impl Default for PaxScanConfig {
    fn default() -> Self {
        Self {
            cursor_chunk_leaves: DEFAULT_CURSOR_CHUNK_LEAVES,
            target_batch_size: DEFAULT_TARGET_BATCH_SIZE,
            target_batch_bytes: DEFAULT_TARGET_BATCH_BYTES,
        }
    }
}

/// Dense, detached Apache Arrow batch containing visible rows coalesced across PAX leaves.
#[derive(Debug, Clone)]
pub struct ArrowPaxBatch {
    batch: RecordBatch,
}

impl ArrowPaxBatch {
    #[inline]
    pub fn new(batch: RecordBatch) -> Self {
        Self { batch }
    }

    #[inline]
    pub fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    #[inline]
    pub fn into_record_batch(self) -> RecordBatch {
        self.batch
    }

    #[inline]
    pub fn visible_count(&self) -> usize {
        self.batch.num_rows()
    }

    /// Return the dense batch of MVCC-visible rows.
    pub fn filter_visible(&self) -> Result<RecordBatch> {
        Ok(self.batch.clone())
    }

    /// Apply a predicate to the MVCC-visible rows.
    pub fn filter_with_predicate(&self, pred: &ColumnPredicate) -> Result<RecordBatch> {
        let mask = pred.eval(&self.batch)?;
        let out = filter::filter_record_batch(&self.batch, &mask)?;
        #[cfg(test)]
        {
            profile::transfer("scan_filter", &self.batch, None, &out, None);
            profile::observe(|p| {
                p.input += self.batch.num_rows();
                p.active += out.num_rows();
            });
        }
        Ok(out)
    }
}

fn detach_nulls(nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
    let nulls = nulls?;
    if nulls.null_count() == 0 {
        return None;
    }
    let inner = nulls.inner();
    let copied = Buffer::from_slice_ref(inner.inner().as_slice());
    Some(NullBuffer::new(BooleanBuffer::new(
        copied,
        inner.offset(),
        inner.len(),
    )))
}

fn detach_byte_view<T: ByteViewType>(arr: &GenericByteViewArray<T>) -> GenericByteViewArray<T> {
    let nulls = detach_nulls(arr.nulls());
    if arr.total_buffer_bytes_used() == 0 {
        let views = ScalarBuffer::<u128>::from(arr.views().as_ref().to_vec());
        // SAFETY: `arr` was validated upon construction and `total_buffer_bytes_used() == 0`
        // guarantees every non-null view is inline (<= 12 bytes), requiring zero data buffers.
        unsafe { GenericByteViewArray::<T>::new_unchecked(views, Arc::from([]), nulls) }
    } else {
        let compacted = arr.gc();
        let views = compacted.views().clone();
        let data_buffers = Arc::clone(compacted.data_buffers());
        // SAFETY: `compacted` was built by `GenericByteViewArray::gc()`, so `views` and
        // `data_buffers` are valid and detached, and `nulls` is a detached copy of `arr.nulls()`.
        unsafe { GenericByteViewArray::<T>::new_unchecked(views, data_buffers, nulls) }
    }
}

/// Bulk-copy all columns of a 100%-visible leaf batch out of `page_buf` so the page buffer's
/// `Arc` reference count immediately drops back to 1 (avoiding `arrow_select::filter`'s
/// `IterationStrategy::All` zero-copy slice).
fn detach_full_batch(raw_batch: &RecordBatch) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(raw_batch.num_columns());
    for col in raw_batch.columns() {
        macro_rules! detach_primitive {
            ($array:ty, $native:ty) => {{
                let arr = col.as_any().downcast_ref::<$array>().unwrap();
                let copied = Buffer::from_slice_ref(arr.values().as_ref());
                let scalar = ScalarBuffer::<$native>::new(copied, 0, arr.len());
                Arc::new(<$array>::new(scalar, detach_nulls(arr.nulls()))) as ArrayRef
            }};
        }

        let detached = match col.data_type() {
            DataType::Boolean => {
                let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                let inner = arr.values();
                let copied = Buffer::from_slice_ref(inner.inner().as_slice());
                let bb = BooleanBuffer::new(copied, inner.offset(), inner.len());
                Arc::new(BooleanArray::new(bb, detach_nulls(arr.nulls()))) as ArrayRef
            }
            // Packed PAX lists are decoded into independent Arrow buffers upfront.
            DataType::List(_) => Arc::clone(col),
            DataType::Int32 => detach_primitive!(Int32Array, i32),
            DataType::Int64 => detach_primitive!(Int64Array, i64),
            DataType::UInt64 => detach_primitive!(UInt64Array, u64),
            DataType::Float32 => detach_primitive!(Float32Array, f32),
            DataType::Float64 => detach_primitive!(Float64Array, f64),
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                detach_primitive!(TimestampMicrosecondArray, i64)
            }
            DataType::Utf8View => {
                let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                Arc::new(detach_byte_view(arr)) as ArrayRef
            }
            DataType::BinaryView => {
                let arr = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                Arc::new(detach_byte_view(arr)) as ArrayRef
            }
            other => {
                return Err(Error::Unsupported(format!(
                    "cannot project Arrow type {other}"
                )));
            }
        };
        columns.push(detached);
    }

    let options = RecordBatchOptions::new().with_row_count(Some(raw_batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        raw_batch.schema(),
        columns,
        &options,
    )?)
}

/// Compact `StringViewArray`/`BinaryViewArray` columns via `.gc()` so filtered/taken batches
/// never retain `page_buf` in `data_buffers()`.
#[inline]
fn compact_byte_view_columns(batch: RecordBatch) -> Result<RecordBatch> {
    batch::compact_owned_byte_view_record_batch(batch)
}

fn validate_pax_projection_types(batch: &RecordBatch) -> Result<()> {
    for column in batch.columns() {
        let data_type = column.data_type();
        if crate::types::DataType::from_arrow_type(data_type).is_none() {
            return Err(Error::Unsupported(format!(
                "cannot project Arrow type {data_type}"
            )));
        }
    }
    Ok(())
}

/// Vectorized extraction of visible rows out of a zero-copy PAX leaf `RecordBatch`.
///
/// Uses `detach_full_batch` when 100% of slots are selected, `arrow_select::filter` when the
/// selection is dense (>= 25% of slots and `mask` is available), and `arrow_select::take` when
/// selective or range-trimmed — compacting `Utf8View`/`BinaryView` buffers so the returned
/// `RecordBatch` never holds references to `page_buf`.
fn extract_selected_rows(
    raw_batch: &RecordBatch,
    selection: Vec<u16>,
    mask: Option<&BooleanArray>,
) -> Result<RecordBatch> {
    validate_pax_projection_types(raw_batch)?;
    let selected = selection.len();
    if selected == 0 {
        return Ok(RecordBatch::new_empty(raw_batch.schema()));
    }
    if raw_batch.num_columns() == 0 {
        let options = RecordBatchOptions::new().with_row_count(Some(selected));
        return Ok(RecordBatch::try_new_with_options(
            raw_batch.schema(),
            Vec::new(),
            &options,
        )?);
    }
    if selected == raw_batch.num_rows() {
        let out = detach_full_batch(raw_batch)?;
        #[cfg(test)]
        profile::transfer("pax", raw_batch, None, &out, None);
        return Ok(out);
    }
    let extracted = if let Some(arrow_mask) = mask
        && selected * 4 >= raw_batch.num_rows()
    {
        filter::filter_record_batch(raw_batch, arrow_mask)?
    } else {
        let indices = UInt16Array::from(selection);
        take::take_record_batch(raw_batch, &indices)?
    };
    #[cfg(test)]
    profile::transfer("pax", raw_batch, None, &extracted, None);
    compact_byte_view_columns(extracted)
}

pub(crate) enum PaxCursorTable<'a> {
    Borrowed(&'a TableHandle),
    Shared(Arc<TableHandle>),
}

impl AsRef<TableHandle> for PaxCursorTable<'_> {
    fn as_ref(&self) -> &TableHandle {
        match self {
            Self::Borrowed(table) => table,
            Self::Shared(table) => table,
        }
    }
}

/// Lifetime-free fence-key PAX leaf-chunk traversal state shared by [`PaxRangeCursor`]
/// and [`OwnedPaxCursor`].
struct PaxLeafChunkState {
    range: Range<RowId>,
    next_cursor: RowId,
    chunk_floor: RowId,
    cached_next_leaf: PageId,
    last_smo_epoch: u64,
    exhausted: bool,
    max_chunk_leaves: usize,
    cur_chunk_leaves: usize,
    buffered_leaves: VecDeque<(PageId, Buffer)>,
}

impl PaxLeafChunkState {
    fn new(range: Range<RowId>, chunk_leaves: usize) -> Self {
        let exhausted = range.start >= range.end;
        let max_chunk_leaves = chunk_leaves.max(1);
        Self {
            next_cursor: range.start,
            chunk_floor: range.start,
            range,
            cached_next_leaf: PageId::NONE,
            last_smo_epoch: u64::MAX,
            exhausted,
            max_chunk_leaves,
            cur_chunk_leaves: max_chunk_leaves.min(4),
            buffered_leaves: VecDeque::new(),
        }
    }

    fn next_leaf(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
    ) -> Result<Option<(PageId, Buffer)>> {
        if self.buffered_leaves.is_empty() {
            self.refill_chunk(bp, table)?;
        }
        Ok(self.buffered_leaves.pop_front())
    }

    /// Snapshot the next bounded chunk of PAX leaf `Buffer`s under a brief `smo_lock.read()`,
    /// recording the fence key (`max_key`) for exact continuation across concurrent splits.
    fn refill_chunk(&mut self, bp: &BufferPool, table: &TableHandle) -> Result<()> {
        if self.exhausted {
            return Ok(());
        }
        let chunk_limit = self.cur_chunk_leaves;
        {
            let _smo = table.smo_lock.read().unwrap();
            table.ensure_structure_ready()?;
            let epoch = table.smo_epoch();
            let reuse_sibling = epoch == self.last_smo_epoch && !self.cached_next_leaf.is_none();
            let mut cur = if reuse_sibling {
                self.cached_next_leaf
            } else {
                descend_to_leaf(bp, table, self.next_cursor)?.0
            };
            self.chunk_floor = self.next_cursor;

            let mut taken = 0usize;
            let mut last_max = self.next_cursor;
            let mut last_next = PageId::NONE;
            while !cur.is_none() && taken < chunk_limit && last_max < self.range.end {
                let page_buf = bp.fetch_arrow_snapshot_with_hint(cur, FetchHint::BulkScan)?;
                let leaf = PaxLeafRef::new(page_buf.as_slice())?;
                if leaf.min_key() >= self.range.end {
                    self.exhausted = true;
                    break;
                }
                leaf.validate_scan_fence(last_max, taken == 0 && !reuse_sibling)?;
                last_max = leaf.max_key();
                last_next = leaf.next_leaf();
                self.buffered_leaves.push_back((cur, page_buf));
                taken += 1;
                cur = last_next;
            }

            if self.exhausted || last_next.is_none() || last_max >= self.range.end {
                self.exhausted = true;
            } else {
                self.next_cursor = last_max;
                self.cached_next_leaf = last_next;
                self.last_smo_epoch = epoch;
            }
        }
        // `smo_lock.read()` is dropped before extraction and downstream processing.
        self.cur_chunk_leaves =
            (self.cur_chunk_leaves.saturating_mul(2)).min(self.max_chunk_leaves);
        Ok(())
    }
}

/// Remainder of a single PAX leaf whose visible selection exceeded `target_batch_bytes` or
/// `target_batch_size`, extracted in bounded byte chunks without reading unselected overflow pages.
struct PendingLeafExtraction {
    page_buf: Buffer,
    selection: Vec<u16>,
    offset: usize,
    /// Leaf to report to the hint sweeper once the last chunk drops `page_buf`, so quiet-read
    /// stamping still sees `strong_count == 1` (zero CoW).
    quiet_leaf: Option<PageId>,
}

/// Lifetime-free core PAX visibility-extraction and coalescing state machine shared by both
/// [`PaxRangeCursor`] (borrowed handle API) and [`OwnedPaxCursor`] (`'static + Send` pipeline API).
struct PaxCursorCore {
    chunks: PaxLeafChunkState,
    schema: TableSchema,
    projection: Option<Vec<usize>>,
    include_row_id: bool,
    target_batch_size: usize,
    target_batch_bytes: usize,
    pending_leaf: Option<PendingLeafExtraction>,
    finished: bool,
    failed: bool,
    occupancy: Option<(u64, u64, u64)>,
    coalescer: ExecBatchCoalescer,
}

impl PaxCursorCore {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table: &TableHandle,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        config: PaxScanConfig,
    ) -> Self {
        let arrow_schema: SchemaRef = schema.to_arrow_schema(projection, include_row_id);
        let occupancy = (range.start <= RowId(1) && range.end == RowId(u64::MAX))
            .then(|| (table.smo_epoch(), 0, 0));
        let target_batch_size = config.target_batch_size.max(1);
        let target_batch_bytes = config.target_batch_bytes.max(1);
        Self {
            chunks: PaxLeafChunkState::new(range, config.cursor_chunk_leaves),
            schema,
            projection: projection.map(|p| p.to_vec()),
            include_row_id,
            target_batch_size,
            target_batch_bytes,
            pending_leaf: None,
            finished: false,
            failed: false,
            occupancy,
            coalescer: ExecBatchCoalescer::with_byte_limit(
                arrow_schema,
                target_batch_size,
                target_batch_bytes,
            ),
        }
    }

    fn extract_next_leaf_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        let ovf_reader = bp.overflow_store();
        if let Some(mut pending) = self.pending_leaf.take() {
            let leaf = PaxLeafRef::new(pending.page_buf.as_slice())?;
            let remaining = &pending.selection[pending.offset..];
            let chunk_len = leaf.chunk_selection_by_bytes(
                &self.schema,
                self.projection.as_deref(),
                self.include_row_id,
                remaining,
                self.target_batch_size,
                self.target_batch_bytes,
            )?;
            let sub = &remaining[..chunk_len];
            let raw_batch = leaf.to_arrow_record_batch_selected(
                &pending.page_buf,
                &self.schema,
                self.projection.as_deref(),
                self.include_row_id,
                &ovf_reader,
                |slot| sub.binary_search(&(slot as u16)).is_ok(),
            )?;
            let batch = extract_selected_rows(&raw_batch, sub.to_vec(), None)?;
            drop(raw_batch);
            pending.offset += chunk_len;
            if pending.offset < pending.selection.len() {
                self.pending_leaf = Some(pending);
            } else {
                let quiet_leaf = pending.quiet_leaf;
                drop(pending);
                if let (Some(leaf_id), Some(sweeper)) = (quiet_leaf, hint_sweeper) {
                    sweeper.on_quiet_scan_leaf(leaf_id);
                }
            }
            return Ok(Some(batch));
        }

        while let Some((leaf_id, page_buf)) = self.chunks.next_leaf(bp, table)? {
            let (batch_opt, pending_opt, has_unhinted_committed) = {
                let leaf = PaxLeafRef::new(page_buf.as_slice())?;
                let mut vis = txn_mgr.build_visibility(&leaf, snap);
                let effective_start = self.chunks.chunk_floor;
                let needs_range_trim =
                    leaf.min_key() < effective_start || leaf.max_key() > self.chunks.range.end;
                if needs_range_trim {
                    let row_ids = leaf.row_ids();
                    let active_range = effective_start..self.chunks.range.end;
                    vis.selection
                        .retain(|&slot| active_range.contains(&RowId(row_ids[usize::from(slot)])));
                }
                // Only an exact, total predicate can run over all physical slots.
                // Keep TRUE in the visible range. Once the selection changes,
                // the old visibility mask no longer describes it, so it is
                // rebuilt from the selection before it drives extraction.
                if let Some((bound, ctx)) = filter {
                    ctx.op_context().check_cancelled()?;
                    ctx.stats.add_rows_scanned(vis.selection.len() as u64);
                    if !vis.selection.is_empty() {
                        let mut scratch = ctx
                            .op_context()
                            .reserve_memory("leaf_predicate", spill::ReservationKind::Olap);
                        let bitmap = leaf.slot_capacity().div_ceil(512) * 64;
                        pipeline::pressure::request_relief(
                            &mut scratch,
                            bitmap * 2 * bound.mask_count,
                            ctx,
                        )?;
                        let operands = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            Some(&bound.projection),
                            bound.row_id,
                            &ovf_reader,
                            |_| false,
                        )?;
                        let result = bound.predicate.eval(&operands)?;
                        #[cfg(test)]
                        profile::event("leaf_predicate", result.len().div_ceil(8));
                        let before = vis.selection.len();
                        vis.selection
                            .retain(|&s| result.is_valid(s as usize) && result.value(s as usize));
                        if needs_range_trim || vis.selection.len() != before {
                            let slots = vis.arrow_mask.len();
                            let mut bits = arrow_buffer::BooleanBufferBuilder::new(slots);
                            bits.append_n(slots, false);
                            for &slot in &vis.selection {
                                bits.set_bit(usize::from(slot), true);
                            }
                            vis.arrow_mask = BooleanArray::new(bits.finish(), None);
                        }
                    }
                }
                // With a bound filter the mask is exact again. Extraction can
                // use it instead of searching the selection for every slot.
                let needs_range_trim = needs_range_trim && filter.is_none();
                if let Some((_, rows, leaves)) = &mut self.occupancy {
                    *rows += leaf.estimated_live_rows() as u64;
                    *leaves += 1;
                }
                if vis.selection.is_empty() {
                    (None, None, vis.has_unhinted_committed)
                } else {
                    let chunk_len = leaf.chunk_selection_by_bytes(
                        &self.schema,
                        self.projection.as_deref(),
                        self.include_row_id,
                        &vis.selection,
                        self.target_batch_size,
                        self.target_batch_bytes,
                    )?;
                    if chunk_len >= vis.selection.len() {
                        let raw_batch = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            self.projection.as_deref(),
                            self.include_row_id,
                            &ovf_reader,
                            |slot| {
                                if needs_range_trim {
                                    vis.selection.binary_search(&(slot as u16)).is_ok()
                                } else {
                                    vis.arrow_mask.value(slot)
                                }
                            },
                        )?;
                        let mask = (!needs_range_trim).then_some(&vis.arrow_mask);
                        let batch = extract_selected_rows(&raw_batch, vis.selection, mask)?;
                        (Some(batch), None, vis.has_unhinted_committed)
                    } else {
                        let sub = &vis.selection[..chunk_len];
                        let raw_batch = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            self.projection.as_deref(),
                            self.include_row_id,
                            &ovf_reader,
                            |slot| sub.binary_search(&(slot as u16)).is_ok(),
                        )?;
                        let batch = extract_selected_rows(&raw_batch, sub.to_vec(), None)?;
                        let pending = PendingLeafExtraction {
                            page_buf: page_buf.clone(),
                            selection: vis.selection,
                            offset: chunk_len,
                            quiet_leaf: vis.has_unhinted_committed.then_some(leaf_id),
                        };
                        // The pending remainder reports the leaf after its last chunk.
                        (Some(batch), Some(pending), false)
                    }
                }
            };
            // Drop `page_buf` before notifying the sweeper so quiet scans see
            // `strong_count == 1` (zero CoW!).
            drop(page_buf);
            self.pending_leaf = pending_opt;
            if has_unhinted_committed && let Some(sweeper) = hint_sweeper {
                sweeper.on_quiet_scan_leaf(leaf_id);
            }
            if let Some(batch) = batch_opt {
                return Ok(Some(batch));
            }
        }
        if let Some((epoch, rows, leaves)) = self.occupancy.take()
            && leaves > 0
            && epoch == table.smo_epoch()
        {
            table.record_leaf_occupancy(rows, leaves);
        }
        Ok(None)
    }

    fn coalesce_next_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.coalescer.next_completed() {
                return Ok(Some(batch.into_record_batch()));
            }
            if self.finished {
                return Ok(None);
            }
            match self.extract_next_leaf_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)? {
                Some(leaf_batch) => {
                    self.coalescer.push(ExecBatch::new(leaf_batch))?;
                }
                None => {
                    self.finished = true;
                    self.coalescer.finish()?;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        leaf_only: bool,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        if self.failed {
            return Err(Error::ScanCursorFailed);
        }
        let result = if leaf_only {
            self.extract_next_leaf_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)
        } else {
            self.coalesce_next_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)
        };
        if result.is_err() {
            self.failed = true;
            self.pending_leaf = None;
            self.chunks.buffered_leaves.clear();
            self.occupancy = None;
        }
        result
    }
}

/// Fence-key cursor scanning `[range.start, range.end)` in bounded leaf chunks.
/// The table structure lock is released before extraction and callbacks.
/// Use either [`Self::next_batch`] or [`Self::next_leaf_batch`] throughout a scan.
pub struct PaxRangeCursor<'a> {
    bp: &'a BufferPool,
    txn_mgr: &'a TxnManager,
    table: PaxCursorTable<'a>,
    snap: &'a Snapshot,
    hint_sweeper: Option<&'a HintSweeper>,
    history: Option<HistoryRead<'a>>,
    core: PaxCursorCore,
}

impl<'a> PaxRangeCursor<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        bp: &'a BufferPool,
        txn_mgr: &'a TxnManager,
        table: &'a TableHandle,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        snap: &'a Snapshot,
        config: PaxScanConfig,
    ) -> Self {
        Self::with_sweeper(
            bp,
            txn_mgr,
            PaxCursorTable::Borrowed(table),
            table.schema_snapshot(),
            range,
            projection,
            include_row_id,
            snap,
            None,
            config,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_sweeper(
        bp: &'a BufferPool,
        txn_mgr: &'a TxnManager,
        table: PaxCursorTable<'a>,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        snap: &'a Snapshot,
        hint_sweeper: Option<&'a HintSweeper>,
        config: PaxScanConfig,
    ) -> Self {
        let core = PaxCursorCore::new(
            table.as_ref(),
            schema,
            range,
            projection,
            include_row_id,
            config,
        );
        let history = (snap.own_txn_id.is_none() && !core.chunks.exhausted).then(|| {
            let _smo = table.as_ref().smo_lock.read().unwrap();
            txn_mgr.retain_history(snap.read_ts)
        });
        Self {
            bp,
            txn_mgr,
            table,
            snap,
            hint_sweeper,
            history,
            core,
        }
    }

    /// Return the next non-empty detached per-leaf `RecordBatch` (without coalescing).
    /// A read error ends the cursor. Subsequent reads return `Error::ScanCursorFailed`.
    pub fn next_leaf_batch(&mut self) -> Result<Option<RecordBatch>> {
        let result = self.core.poll_batch(
            self.bp,
            self.table.as_ref(),
            self.txn_mgr,
            self.snap,
            self.hint_sweeper,
            true,
            None,
        );
        if matches!(result, Ok(None) | Err(_)) {
            self.history = None;
        }
        result
    }

    /// Return the next coalesced `RecordBatch` (targeting `config.target_batch_size` rows).
    /// A read error ends the cursor. Subsequent reads return `Error::ScanCursorFailed`.
    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let result = self.core.poll_batch(
            self.bp,
            self.table.as_ref(),
            self.txn_mgr,
            self.snap,
            self.hint_sweeper,
            false,
            None,
        );
        if self.core.finished || matches!(result, Ok(None) | Err(_)) {
            self.history = None;
        }
        result
    }
}

/// Owned `'static + Send` fence-key PAX cursor state for morsel-driven push pipelines.
///
/// Shares [`PaxCursorCore`] with [`PaxRangeCursor`] while borrowing `&BufferPool`,
/// `&TxnManager`, `&Snapshot`, and `Option<&HintSweeper>` only during each poll.
pub(crate) struct OwnedPaxCursor {
    table: Arc<TableHandle>,
    core: PaxCursorCore,
}

impl OwnedPaxCursor {
    pub(crate) fn table_id(&self) -> crate::types::TableId {
        self.table.table_id
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: Arc<TableHandle>,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        config: PaxScanConfig,
    ) -> Self {
        let core = PaxCursorCore::new(&table, schema, range, projection, include_row_id, config);
        Self { table, core }
    }

    pub(crate) fn poll_batch(
        &mut self,
        bp: &BufferPool,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        leaf_only: bool,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        self.core.poll_batch(
            bp,
            &self.table,
            txn_mgr,
            snap,
            hint_sweeper,
            leaf_only,
            filter,
        )
    }
}

/// Scan the visible rows in the half-open row ID range using the default chunk and batch sizes.
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
) -> Result<Vec<ArrowPaxBatch>> {
    scan_arrow_batches_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        snap,
        None,
        PaxScanConfig::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    config: PaxScanConfig,
) -> Result<Vec<ArrowPaxBatch>> {
    let mut cursor = PaxRangeCursor::with_sweeper(
        bp,
        txn_mgr,
        PaxCursorTable::Borrowed(table),
        table.schema_snapshot(),
        range,
        projection,
        include_row_id,
        snap,
        hint_sweeper,
        config,
    );
    let mut out = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        out.push(ArrowPaxBatch::new(batch));
    }
    Ok(out)
}

/// Stream coalesced batches over `range` using the default chunk and batch sizes.
/// Returning `Ok(false)` from `on_batch` stops the scan early (e.g. for `LIMIT` queries).
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches_streaming(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    scan_arrow_batches_streaming_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        snap,
        None,
        PaxScanConfig::default(),
        None,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_streaming_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    config: PaxScanConfig,
    max_rows: Option<usize>,
    mut on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    if max_rows == Some(0) {
        return Ok(());
    }
    let mut cursor = PaxRangeCursor::with_sweeper(
        bp,
        txn_mgr,
        PaxCursorTable::Borrowed(table),
        table.schema_snapshot(),
        range,
        projection,
        include_row_id,
        snap,
        hint_sweeper,
        config,
    );
    // Give small limits a chance to stop after each leaf. Filtering in the consumer
    // can require reading several leaves, so keep each leaf in a single batch.
    let next_batch = if max_rows.is_some_and(|limit| limit < config.target_batch_size.max(1)) {
        PaxRangeCursor::next_leaf_batch
    } else {
        PaxRangeCursor::next_batch
    };
    while let Some(batch) = next_batch(&mut cursor)? {
        if !on_batch(ArrowPaxBatch::new(batch))? {
            break;
        }
    }
    Ok(())
}

/// Composable Arrow vectorized predicate operating directly on `RecordBatch` columns.
#[derive(Debug, Clone)]
pub enum ColumnPredicate {
    Eq { col: usize, value: Value },
    Ne { col: usize, value: Value },
    Lt { col: usize, value: Value },
    Le { col: usize, value: Value },
    Gt { col: usize, value: Value },
    Ge { col: usize, value: Value },
    IsNull { col: usize },
    IsNotNull { col: usize },
    And(Box<ColumnPredicate>, Box<ColumnPredicate>),
    Or(Box<ColumnPredicate>, Box<ColumnPredicate>),
}

/// Bound for a single execution. Slots address just the fixed-width inputs
/// needed by the complete predicate, independently of the payload projection.
pub(crate) struct LeafFilter {
    projection: Vec<usize>,
    row_id: bool,
    predicate: ColumnPredicate,
    mask_count: usize,
}

impl LeafFilter {
    pub(crate) fn bind(
        pred: &ColumnPredicate,
        columns: &[usize],
        rid: bool,
        types: &[crate::types::DataType],
    ) -> Option<Self> {
        use crate::types::DataType as SqlType;
        #[cfg(test)]
        if profile::reference() {
            return None;
        }
        fn remap(
            p: &mut ColumnPredicate,
            slot: &mut impl FnMut(usize) -> Option<usize>,
        ) -> Option<usize> {
            use ColumnPredicate::*;
            match p {
                And(a, b) | Or(a, b) => Some(remap(a, slot)?.max(1 + remap(b, slot)?).max(3)),
                Eq { col, .. }
                | Ne { col, .. }
                | Lt { col, .. }
                | Le { col, .. }
                | Gt { col, .. }
                | Ge { col, .. }
                | IsNull { col }
                | IsNotNull { col } => {
                    *col = slot(*col)?;
                    Some(1)
                }
            }
        }
        let mut predicate = pred.clone();
        let mut row_id = false;
        remap(&mut predicate, &mut |i| {
            if matches!(
                types.get(i)?,
                SqlType::VarChar | SqlType::VarBytes | SqlType::List { .. }
            ) {
                return None;
            }
            row_id |= rid && i == 0;
            Some(i)
        })?;
        let mut projection = Vec::new();
        let mask_count = remap(&mut predicate, &mut |i| {
            if rid && i == 0 {
                return Some(0);
            }
            let c = *columns.get(i - usize::from(rid))?;
            let j = projection.iter().position(|&x| x == c).unwrap_or_else(|| {
                projection.push(c);
                projection.len() - 1
            });
            Some(j + usize::from(row_id))
        })?;
        Some(Self {
            projection,
            row_id,
            predicate,
            mask_count,
        })
    }
}

impl ColumnPredicate {
    pub fn eval(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let column = |index: usize| {
            batch.columns().get(index).ok_or_else(|| {
                Error::InvalidSchema(format!("predicate column {index} is out of bounds"))
            })
        };
        match self {
            ColumnPredicate::IsNull { col } => {
                let arr = column(*col)?;
                Ok(arrow_arith::boolean::is_null(arr)?)
            }
            ColumnPredicate::IsNotNull { col } => {
                let arr = column(*col)?;
                Ok(arrow_arith::boolean::is_not_null(arr)?)
            }
            ColumnPredicate::And(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::and_kleene(&ma, &mb)?)
            }
            ColumnPredicate::Or(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::or_kleene(&ma, &mb)?)
            }
            ColumnPredicate::Eq { col, value } => eval_cmp(column(*col)?, value, CmpOp::Eq),
            ColumnPredicate::Ne { col, value } => eval_cmp(column(*col)?, value, CmpOp::Ne),
            ColumnPredicate::Lt { col, value } => eval_cmp(column(*col)?, value, CmpOp::Lt),
            ColumnPredicate::Le { col, value } => eval_cmp(column(*col)?, value, CmpOp::Le),
            ColumnPredicate::Gt { col, value } => eval_cmp(column(*col)?, value, CmpOp::Gt),
            ColumnPredicate::Ge { col, value } => eval_cmp(column(*col)?, value, CmpOp::Ge),
        }
    }
}

#[derive(Clone, Copy)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

fn eval_cmp(col: &Arc<dyn Array>, val: &Value, op: CmpOp) -> Result<BooleanArray> {
    let apply =
        |lhs: &dyn arrow_array::Datum, rhs: &dyn arrow_array::Datum| -> Result<BooleanArray> {
            #[cfg(test)]
            profile::event("arrow_cmp", col.len().div_ceil(8));
            let res = match op {
                CmpOp::Eq => cmp::eq(lhs, rhs)?,
                CmpOp::Ne => cmp::neq(lhs, rhs)?,
                CmpOp::Lt => cmp::lt(lhs, rhs)?,
                CmpOp::Le => cmp::lt_eq(lhs, rhs)?,
                CmpOp::Gt => cmp::gt(lhs, rhs)?,
                CmpOp::Ge => cmp::gt_eq(lhs, rhs)?,
            };
            Ok(res)
        };
    match val {
        Value::Bool(v) => apply(col, &BooleanArray::new_scalar(*v)),
        Value::Int32(v) => apply(col, &Int32Array::new_scalar(*v)),
        Value::Int64(v) => apply(col, &Int64Array::new_scalar(*v)),
        Value::Timestamp(v) => apply(col, &TimestampMicrosecondArray::new_scalar(*v)),
        Value::UInt64(v) => apply(col, &UInt64Array::new_scalar(*v)),
        Value::Float32(v) => apply(col, &Float32Array::new_scalar(*v)),
        Value::Float64(v) => apply(col, &Float64Array::new_scalar(*v)),
        Value::VarChar(s) => apply(col, &StringViewArray::new_scalar(s.as_str())),
        Value::VarBytes(bytes) => apply(col, &BinaryViewArray::new_scalar(bytes.as_slice())),
        _ => Err(Error::Unsupported(format!(
            "predicate comparison unsupported for {:?}",
            val.type_name()
        ))),
    }
}

/// Vectorized aggregation summary computed directly via Apache Arrow compute kernels.
#[derive(Debug, Clone, Default)]
pub struct NumericAggSummary {
    pub count: u64,
    pub sum_i64: i64,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub sum_f64: f64,
    pub min_f64: Option<f64>,
    pub max_f64: Option<f64>,
}

/// Compute vectorized `count` / `sum` / `min` / `max` over an `Int64` column across `ArrowPaxBatch`es
/// using optional `ColumnPredicate` pushdown and Arrow compute kernels.
pub fn aggregate_i64_batches(
    batches: &[ArrowPaxBatch],
    col_idx: usize,
    predicate: Option<&ColumnPredicate>,
) -> Result<NumericAggSummary> {
    let mut out = NumericAggSummary::default();
    for b in batches {
        let filtered = match predicate {
            Some(p) => b.filter_with_predicate(p)?,
            None => b.filter_visible()?,
        };
        if filtered.num_rows() == 0 {
            continue;
        }
        let arr = filtered
            .column(col_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::TypeMismatch {
                column: format!("col[{col_idx}]"),
                expected: "INT64",
                actual: "other",
            })?;
        let non_null = (arr.len() - arr.null_count()) as u64;
        if non_null == 0 {
            continue;
        }
        out.count += non_null;
        if let Some(s) = aggregate::sum(arr) {
            out.sum_i64 += s;
        }
        if let Some(mn) = aggregate::min(arr) {
            out.min_i64 = Some(out.min_i64.map_or(mn, |cur| cur.min(mn)));
        }
        if let Some(mx) = aggregate::max(arr) {
            out.max_i64 = Some(out.max_i64.map_or(mx, |cur| cur.max(mx)));
        }
    }
    Ok(out)
}

/// Compute vectorized `count` / `sum` / `min` / `max` over a `Float64` column across `ArrowPaxBatch`es.
pub fn aggregate_f64_batches(
    batches: &[ArrowPaxBatch],
    col_idx: usize,
    predicate: Option<&ColumnPredicate>,
) -> Result<NumericAggSummary> {
    let mut out = NumericAggSummary::default();
    for b in batches {
        let filtered = match predicate {
            Some(p) => b.filter_with_predicate(p)?,
            None => b.filter_visible()?,
        };
        if filtered.num_rows() == 0 {
            continue;
        }
        let arr = filtered
            .column(col_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Error::TypeMismatch {
                column: format!("col[{col_idx}]"),
                expected: "FLOAT64",
                actual: "other",
            })?;
        let non_null = (arr.len() - arr.null_count()) as u64;
        if non_null == 0 {
            continue;
        }
        out.count += non_null;
        if let Some(s) = aggregate::sum(arr) {
            out.sum_f64 += s;
        }
        if let Some(mn) = aggregate::min(arr) {
            out.min_f64 = Some(out.min_f64.map_or(mn, |cur| cur.min(mn)));
        }
        if let Some(mx) = aggregate::max(arr) {
            out.max_f64 = Some(out.max_f64.map_or(mx, |cur| cur.max(mx)));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::{Array, BinaryViewArray, Int64Array, StringViewArray};

    use super::*;
    use crate::btree::{init_empty_table_root, insert_row};
    use crate::page::pax_leaf::{PaxLayout, PaxLeafMut};
    use crate::page::{PageBuf, stamp_page_checksum};
    use crate::storage::disk::DiskManager;
    use crate::types::{ColumnDef, DataType as FdbDataType, Lsn, TableId, TableSchema, TxnId};
    use crate::wal::manager::WalManager;

    #[test]
    fn unsupported_projection_type_is_rejected_for_all_selection_paths() {
        let raw = RecordBatch::try_from_iter([(
            "unsupported",
            Arc::new(arrow_array::StringArray::from(vec!["value"; 8])) as ArrayRef,
        )])
        .unwrap();
        let mask = BooleanArray::from(vec![true, true, true, false, false, false, false, false]);
        let results = [
            extract_selected_rows(&raw, (0..8).collect(), None),
            extract_selected_rows(&raw, vec![0, 1, 2], Some(&mask)),
            extract_selected_rows(&raw, vec![0], None),
        ];
        for result in results {
            assert!(matches!(
                result,
                Err(Error::Unsupported(message)) if message == "cannot project Arrow type Utf8"
            ));
        }
    }

    #[test]
    fn vectorized_extraction_detaches_page_buf_across_all_selectivity_paths() {
        let dir = std::env::temp_dir().join(format!("fdb_exec_detach_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(32, Arc::clone(&disk), Arc::clone(&wal));

        let schema = TableSchema {
            table_id: TableId(1),
            name: "all_types".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("b", FdbDataType::Bool, true),
                ColumnDef::new("i32", FdbDataType::Int32, true),
                ColumnDef::new("i64", FdbDataType::Int64, true),
                ColumnDef::new("u64", FdbDataType::UInt64, true),
                ColumnDef::new("f32", FdbDataType::Float32, true),
                ColumnDef::new("f64", FdbDataType::Float64, true),
                ColumnDef::new("ts", FdbDataType::Timestamp, true),
                ColumnDef::new("s", FdbDataType::VarChar, true),
                ColumnDef::new("bin", FdbDataType::VarBytes, true),
            ],
        };
        let layout = PaxLayout::compute(8192, &schema, 24).unwrap();
        let cap = layout.slot_capacity;
        let mut page = PageBuf::new(8192);
        let mut ovf = bp.overflow_store();
        let mut filled = 0usize;
        page.with_mut(|bytes| {
            let mut leaf = PaxLeafMut::init(
                bytes,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn::ZERO,
            );
            for i in 0..cap {
                let s = if i % 7 == 0 {
                    Value::Null
                } else if i % 5 == 0 {
                    Value::VarChar(format!("s{i}")) // inline <= 12B
                } else if i == 3 {
                    Value::VarChar("O".repeat(2600)) // overflow
                } else {
                    Value::VarChar(format!("heap-string-payload-{i:04}")) // heap > 12B
                };
                let bin = if i % 6 == 0 {
                    Value::Null
                } else if i % 2 == 0 {
                    Value::VarBytes(vec![i as u8; 4])
                } else {
                    Value::VarBytes(vec![i as u8; 20])
                };
                let row = vec![
                    if i % 4 == 0 {
                        Value::Null
                    } else {
                        Value::Bool(i % 2 == 0)
                    },
                    Value::Int32(i as i32),
                    Value::Int64((i as i64) * 10),
                    Value::UInt64(i as u64 + 100),
                    Value::Float32(i as f32 * 0.5),
                    Value::Float64(i as f64 * 1.25),
                    Value::Timestamp(1_000_000 + i as i64),
                    s,
                    bin,
                ];
                if leaf
                    .insert_row(&schema, RowId((i + 1) as u64), TxnId(1), &row, &mut ovf)
                    .is_err()
                {
                    break;
                }
                filled += 1;
            }
            stamp_page_checksum(bytes);
        });
        assert!(filled >= 8);

        let ovf_reader = bp.overflow_store();
        // A projection that excludes the overflow slot must never consult the overflow reader.
        let buf = page.arrow_buffer();
        let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
        let raw = leaf
            .to_arrow_record_batch_selected(
                &buf,
                &schema,
                Some(&[7]),
                false,
                &crate::page::pax_leaf::NoOverflowReader,
                |slot| slot == 1,
            )
            .unwrap();
        let selected = extract_selected_rows(&raw, vec![1], None).unwrap();
        let text = selected
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(text.value(0), "heap-string-payload-0001");
        drop(raw);
        drop(buf);

        let verify_detached = |page: &PageBuf, selection: Vec<u16>, use_mask: bool| {
            let buf = page.arrow_buffer();
            let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
            let raw = leaf
                .to_arrow_record_batch(&buf, &schema, None, true, &ovf_reader)
                .unwrap();
            let mask_arr = if use_mask {
                let mut bools = vec![false; raw.num_rows()];
                for &s in &selection {
                    bools[usize::from(s)] = true;
                }
                Some(BooleanArray::from(bools))
            } else {
                None
            };
            let detached =
                extract_selected_rows(&raw, selection.clone(), mask_arr.as_ref()).unwrap();
            drop(raw);
            // Drop our local `buf`; only `page` should still own the underlying allocation,
            // proving `detached` holds ZERO references to `page_buf`!
            drop(buf);
            // Verify every detached column passes full Arrow validation and string/binary views are tight.
            assert_eq!(detached.num_rows(), selection.len());
            for col in detached.columns() {
                col.to_data().validate_full().unwrap();
            }
            let sv = detached
                .column(8)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let expected_str_bytes: usize = (0..sv.len())
                .filter(|&i| !sv.is_null(i) && sv.value(i).len() > 12)
                .map(|i| sv.value(i).len())
                .sum();
            let actual_str_bytes: usize = sv.data_buffers().iter().map(|b| b.len()).sum();
            assert_eq!(actual_str_bytes, expected_str_bytes);

            let bv = detached
                .column(9)
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap();
            let expected_bin_bytes: usize = (0..bv.len())
                .filter(|&i| !bv.is_null(i) && bv.value(i).len() > 12)
                .map(|i| bv.value(i).len())
                .sum();
            let actual_bin_bytes: usize = bv.data_buffers().iter().map(|b| b.len()).sum();
            assert_eq!(actual_bin_bytes, expected_bin_bytes);
            detached
        };

        // 1. Dense partial selection (>= 25%, uses `filter_record_batch`).
        let dense_sel: Vec<u16> = (0..filled as u16).collect();
        let kept_dense = verify_detached(&page, dense_sel, true);
        // 2. Sparse selection (< 25%, uses `take_record_batch` with UInt16Array).
        let sparse_sel = vec![0u16, 3u16];
        let kept_sparse = verify_detached(&page, sparse_sel, true);
        // 3. Mask-less selection (range-trimmed path).
        let trimmed_sel = vec![1u16, 2u16, 4u16];
        let kept_trimmed = verify_detached(&page, trimmed_sel, false);
        // 4. Full-page selection (`selected == raw.num_rows()`, triggers `detach_full_batch`).
        let full_sel: Vec<u16> = (0..cap as u16).collect();
        let kept_full = verify_detached(&page, full_sel, true);

        // While ALL four extracted batches remain alive, `page` must STILL be uniquely owned
        // (zero CoW clones on `try_with_mut_inplace`)!
        assert!(
            page.try_with_mut_inplace(|_| ()).is_some(),
            "extracted RecordBatch retained a reference to page_buf!"
        );
        drop((kept_dense, kept_sparse, kept_trimmed, kept_full));

        // 5. 0-column projection preserves exact row count.
        let buf = page.arrow_buffer();
        let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
        let raw_empty = leaf
            .to_arrow_record_batch(&buf, &schema, Some(&[]), false, &ovf_reader)
            .unwrap();
        let empty_proj = extract_selected_rows(&raw_empty, vec![0, 1, 2], None).unwrap();
        assert_eq!((empty_proj.num_rows(), empty_proj.num_columns()), (3, 0));
        drop(raw_empty);
        drop(buf);

        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pax_range_cursor_coalesces_and_stops_after_a_partial_chunk_error() {
        let dir = std::env::temp_dir().join(format!("fdb_exec_cursor_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(64, Arc::clone(&disk), Arc::clone(&wal));
        let mgr = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "nums".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("v", FdbDataType::Int64, false),
                ColumnDef::new("label", FdbDataType::VarChar, false),
            ],
        };
        let root = init_empty_table_root(&bp, &schema, 32).unwrap();
        let table = TableHandle::new(schema, root, RowId(1), 32, None, None);

        let snap_w = mgr.begin();
        for i in 0..1200i64 {
            let rid = table.allocate_row_id();
            insert_row(
                &bp,
                &mgr,
                &table,
                rid,
                &[Value::Int64(i), Value::VarChar("x".repeat(900))],
                snap_w.own_txn_id,
            )
            .unwrap();
        }
        mgr.commit(snap_w.own_txn_id, &wal).unwrap();

        let snap_r = mgr.begin();
        let cfg = PaxScanConfig {
            cursor_chunk_leaves: 1,
            target_batch_size: 500,
            ..PaxScanConfig::default()
        };
        let mut cursor = PaxRangeCursor::new(
            &bp,
            &mgr,
            &table,
            RowId(0)..RowId(u64::MAX),
            Some(&[0]),
            false,
            &snap_r,
            cfg,
        );
        let mut sizes = Vec::new();
        let mut sum = 0i64;
        while let Some(batch) = cursor.next_batch().unwrap() {
            sizes.push(batch.num_rows());
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            sum += aggregate::sum(arr).unwrap_or(0);
        }
        assert_eq!(sizes, vec![500, 500, 200]);
        assert_eq!(sum, (0..1200i64).sum::<i64>());

        let last = descend_to_leaf(&bp, &table, RowId(u64::MAX - 1)).unwrap().0;
        let last = bp.fetch_read(last).unwrap();
        let leaf = PaxLeafRef::new(&last).unwrap();
        assert_eq!(leaf.max_key(), RowId(u64::MAX));
        leaf.validate_scan_fence(RowId(u64::MAX - 1), true).unwrap();
        leaf.validate_scan_fence(leaf.min_key(), false).unwrap();
        assert!(leaf.validate_scan_fence(leaf.max_key(), false).is_err());
        assert!(leaf.validate_scan_fence(leaf.min_key(), true).is_ok());
        drop(last);

        drop(cursor);
        bp.flush_all().unwrap();
        let range = RowId(0)..RowId(u64::MAX);
        let leaves = crate::btree::collect_leaves_in_range(&bp, &table, range.clone()).unwrap();
        let pinned_pool = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));
        let root_pin = pinned_pool.fetch_read(table.root_page()).unwrap();
        let pins: Vec<_> = (0..leaves.len())
            .filter(|&i| i != 1)
            .take(15)
            .map(|i| pinned_pool.fetch_read(leaves[i]).unwrap())
            .collect();
        assert_eq!(pins.len(), 15);
        let mut cursor = PaxRangeCursor::new(
            &pinned_pool,
            &mgr,
            &table,
            range,
            Some(&[0]),
            false,
            &snap_r,
            PaxScanConfig {
                cursor_chunk_leaves: 4,
                ..cfg
            },
        );
        let before = pinned_pool.stats().arrow_snapshots;
        assert!(matches!(cursor.next_batch(), Err(Error::BufferPoolFull)));
        assert_eq!(pinned_pool.stats().arrow_snapshots - before, 1);
        drop(pins);
        drop(root_pin);
        assert!(matches!(
            cursor.next_leaf_batch(),
            Err(Error::ScanCursorFailed)
        ));
        assert!(matches!(cursor.next_batch(), Err(Error::ScanCursorFailed)));
        drop(cursor);
        drop(pinned_pool);
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn execution_config_validation_and_stats() {
        let cfg = ExecutionConfig::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.pax_scan_config().cursor_chunk_leaves, 64);
        assert_eq!(cfg.pax_scan_config().target_batch_size, 4096);
        assert!(cfg.worker_threads >= 1);
        assert_eq!(cfg.spill_dir, None);

        let bad_mem = ExecutionConfig {
            memory_limit_bytes: 0,
            ..ExecutionConfig::default()
        };
        assert!(matches!(bad_mem.validate(), Err(Error::InvalidConfig(_))));

        for ratio in [0.0, -0.5, 1.01, f64::NAN, f64::INFINITY] {
            let bad_ratio = ExecutionConfig {
                spill_trigger_ratio: ratio,
                ..ExecutionConfig::default()
            };
            assert!(matches!(bad_ratio.validate(), Err(Error::InvalidConfig(_))));
        }
        for theta in [-0.01, 1.01, f64::NAN] {
            let bad_theta = ExecutionConfig {
                recursive_lazy_build_threshold: theta,
                ..ExecutionConfig::default()
            };
            assert!(matches!(bad_theta.validate(), Err(Error::InvalidConfig(_))));
        }

        let bad_spine = ExecutionConfig {
            spine_mem_budget_bytes: 0,
            ..ExecutionConfig::default()
        };
        assert!(matches!(bad_spine.validate(), Err(Error::InvalidConfig(_))));

        let stats = AtomicExecutionStats::default();
        stats.add_rows_scanned(100);
        stats.add_rows_scanned(50);
        stats.add_batches_processed(3);
        stats.inc_pipelines_executed();
        stats.record_peak_memory(4096);
        stats.record_peak_memory(2048);
        stats.record_peak_memory(8192);
        stats.add_bytes_spilled(1024);
        stats.inc_spill_files_created();
        stats.inc_spine_compactions();
        stats.record_recursive_round(true);
        stats.record_recursive_round(true);
        stats.record_recursive_round(false);
        assert_eq!(
            stats.snapshot(),
            ExecutionStats {
                rows_scanned: 150,
                batches_processed: 3,
                pipelines_executed: 1,
                peak_memory_bytes: 8192,
                bytes_spilled: 1024,
                spill_files_created: 1,
                spine_compactions: 1,
                grace_hash_builds: 0,
                ram_hash_builds: 0,
                recursive_inlj_rounds: 2,
                recursive_hash_rounds: 1,
                ..ExecutionStats::default()
            }
        );
    }

    #[test]
    fn execution_config_standalone_pax_adapter_clamps_zero_sizes() {
        let config = ExecutionConfig {
            cursor_chunk_leaves: 0,
            target_batch_size: 0,
            target_batch_bytes: 0,
            ..ExecutionConfig::default()
        };
        assert_eq!(
            config.pax_scan_config(),
            PaxScanConfig {
                cursor_chunk_leaves: 1,
                target_batch_size: 1,
                target_batch_bytes: MIN_TARGET_BATCH_BYTES,
            },
        );
        // F-014: reject 16,383-byte target and accept 16,384-byte target.
        let too_small = ExecutionConfig {
            target_batch_bytes: MIN_TARGET_BATCH_BYTES - 1,
            ..ExecutionConfig::default()
        };
        assert!(matches!(too_small.validate(), Err(Error::InvalidConfig(_))));
        let exact_min = ExecutionConfig {
            target_batch_bytes: MIN_TARGET_BATCH_BYTES,
            ..ExecutionConfig::default()
        };
        assert!(exact_min.validate().is_ok());
    }
}
