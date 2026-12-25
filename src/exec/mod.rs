//! Apache Arrow vectorized scans and compute over PAX leaf pages,
//! and universal columnar `ExecBatch` primitives.

pub mod batch;
pub(crate) mod block;
pub(crate) mod cursor;
#[cfg(test)]
mod database_tests;
pub(crate) mod group_index;
pub(crate) mod join_core;
pub(crate) mod keys;
pub mod pipeline;
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) mod profile;
pub(crate) mod selection;
pub mod spill;
pub(crate) mod stop;
pub(crate) mod storage;
pub mod telemetry;
pub mod vec_expr;
pub mod xxh3;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_arith::aggregate;
use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_ord::cmp;
use arrow_select::filter;

pub use batch::{
    ExecBatch, ExecBatchCoalescer, arrow_schema_from_metas, arrow_schema_from_types,
    arrow_type_to_fdb, compact_byte_view_record_batch, extract_value_at, rows_to_record_batch,
    value_to_array, zero_col_record_batch,
};
pub use cursor::{PaxRangeCursor, scan_arrow_batches, scan_arrow_batches_streaming};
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

use crate::error::{Error, Result};
use crate::types::Value;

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
        #[cfg(any(test, feature = "test-hooks"))]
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
        #[cfg(any(test, feature = "test-hooks"))]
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
            #[cfg(any(test, feature = "test-hooks"))]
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
    use super::*;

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
