//! Out-of-core size-tiered LSM-spine (`ColumnarSpine`) and lock-free [`SpineSnapshot`].
//!
//! Levels:
//! - `L0`: recent immutable in-memory sorted & consolidated runs (`Arc<MemSpineRun>`).
//! - `L1`: compacted in-memory sorted runs (L0 merges into L1 when `levels[0].len() >= LEVEL_FANOUT`).
//! - `L2..Lk`: exponentially growing immutable on-disk Format v1 `.spine` files (`Arc<RunFileReader>`),
//!   flushed from `L0 + L1` whenever `levels[1].len() >= LEVEL_FANOUT`, `total_mem_bytes` exceeds
//!   `mem_budget_bytes`, or `MemoryManager` signals `ShouldSpill` / `MemoryLimitExceeded`.
//!
//! Every entry is keyed by a canonical, strictly injective `full_key = prefix_key || full_row_tiebreaker`
//! (or `full_key == prefix_key` for `FullRow`). Equal `full_key`s guarantee identical payloads,
//! enabling bounded-memory consolidation via `MergeMode::SpineConsolidate`.

use std::mem::size_of;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_array::{Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use arrow_select::take::take_record_batch;

use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, arrow_type_to_fdb,
    compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::block::EncodedKeys;
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{
    MemoryManager, MemoryPressure, MemoryReservation, OwnedEncodedKeys, QueryMemoryAccount,
    ReservationKind, exec_batch_memory_bytes, logical_array_bytes,
};
use crate::exec::spill::merge::{
    MergeCursor, MergeMode, MergeRunSource, PredecessorHit, ReverseMergeCursor,
};
use crate::exec::spill::run_file::{
    BloomKeyExtractor, DecodedRunBlock, RunFdPool, RunFileReader, RunFileWriter, RunWriteOptions,
    SortKeyDir, batch_reservation_overhead, retain_shared_batch_reservation,
};
use crate::exec::spill::workspace::SpillWorkspace;
use crate::exec::stop;
use crate::index::key::{
    encode_sort_key_columns_flat, encoded_sort_key_column_total_bytes, prefix_successor,
};
use crate::types::DataType;

/// Number of runs per LSM level before triggering size-tiered compaction to the next level.
pub const LEVEL_FANOUT: usize = 4;

/// Key encoding specification for a [`ColumnarSpine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpineKeySpec {
    /// Key = all payload columns ascending `NULLS LAST` (`Distinct`, output spine).
    FullRow,
    /// Key = leading sort prefix columns + optional full-row tiebreaker
    /// (`GroupBy`, `Min`/`Max`, `Window`, `TopK`).
    SortPrefix {
        prefix_cols: Vec<(usize, SortKeyDir)>,
        prefix_types: Vec<DataType>,
        append_row_tiebreaker: bool,
    },
    /// Key supplied explicitly by caller (computed join / window expressions) with a known
    /// persisted [`BloomKeyExtractor`] policy.
    External {
        sort_dirs: Vec<SortKeyDir>,
        bloom_extractor: BloomKeyExtractor,
    },
}

impl SpineKeySpec {
    pub fn sort_dirs(&self, schema: &SchemaRef) -> Vec<SortKeyDir> {
        let asc_nl = SortKeyDir {
            asc: true,
            nulls_first: false,
        };
        match self {
            SpineKeySpec::FullRow => vec![asc_nl; schema.fields().len()],
            SpineKeySpec::SortPrefix {
                prefix_cols,
                append_row_tiebreaker,
                ..
            } => {
                let mut dirs: Vec<SortKeyDir> = prefix_cols.iter().map(|&(_, d)| d).collect();
                if *append_row_tiebreaker {
                    dirs.extend(std::iter::repeat_n(asc_nl, schema.fields().len()));
                }
                dirs
            }
            SpineKeySpec::External { sort_dirs, .. } => sort_dirs.clone(),
        }
    }

    pub fn bloom_extractor(&self) -> BloomKeyExtractor {
        match self {
            SpineKeySpec::FullRow => BloomKeyExtractor::FullKey,
            SpineKeySpec::SortPrefix {
                prefix_cols,
                prefix_types,
                ..
            } => {
                if prefix_cols.is_empty() {
                    BloomKeyExtractor::FullKey
                } else {
                    BloomKeyExtractor::SortPrefix(
                        prefix_types
                            .iter()
                            .copied()
                            .zip(prefix_cols.iter().map(|&(_, d)| d))
                            .collect(),
                    )
                }
            }
            SpineKeySpec::External {
                bloom_extractor, ..
            } => bloom_extractor.clone(),
        }
    }

    /// Validate that this key spec is well-formed and strictly injective for `schema` (F-021).
    pub fn validate(&self, schema: &SchemaRef) -> Result<()> {
        match self {
            SpineKeySpec::FullRow => Ok(()),
            SpineKeySpec::SortPrefix {
                prefix_cols,
                prefix_types,
                append_row_tiebreaker,
            } => {
                if prefix_cols.len() != prefix_types.len() {
                    return Err(Error::InvalidSchema(format!(
                        "SpineKeySpec::SortPrefix prefix_cols len ({}) != prefix_types len ({})",
                        prefix_cols.len(),
                        prefix_types.len()
                    )));
                }
                let num_cols = schema.fields().len();
                let mut covered = vec![false; num_cols];
                for (i, &(col_idx, _)) in prefix_cols.iter().enumerate() {
                    let field = schema.fields().get(col_idx).ok_or_else(|| {
                        Error::InvalidSchema(format!(
                            "SpineKeySpec::SortPrefix column {col_idx} out of bounds ({num_cols})"
                        ))
                    })?;
                    let actual_dt = arrow_type_to_fdb(field.data_type())?;
                    if actual_dt != prefix_types[i] {
                        return Err(Error::InvalidSchema(format!(
                            "SpineKeySpec::SortPrefix column {col_idx} type {:?} != schema type {:?}",
                            prefix_types[i], actual_dt
                        )));
                    }
                    covered[col_idx] = true;
                }
                if !append_row_tiebreaker && !covered.iter().all(|&c| c) {
                    return Err(Error::InvalidSchema(
                        "SpineKeySpec::SortPrefix with append_row_tiebreaker=false must cover every payload column to guarantee injective keys".into(),
                    ));
                }
                Ok(())
            }
            SpineKeySpec::External {
                sort_dirs,
                bloom_extractor,
            } => {
                bloom_extractor.validate()?;
                if let BloomKeyExtractor::SortPrefix(cols) = bloom_extractor
                    && !sort_dirs.is_empty()
                {
                    if sort_dirs.len() < cols.len() {
                        return Err(Error::InvalidSchema(format!(
                            "SpineKeySpec::External SortPrefix Bloom policy ({} cols) exceeds sort_dirs ({})",
                            cols.len(),
                            sort_dirs.len()
                        )));
                    }
                    for (idx, (&(_, bdir), &sdir)) in cols.iter().zip(sort_dirs.iter()).enumerate()
                    {
                        if bdir != sdir {
                            return Err(Error::InvalidSchema(format!(
                                "SpineKeySpec::External SortPrefix Bloom direction at column {idx} disagrees with sort_dirs"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// Exact encoded-key footprint and temporary peak bytes for `batch[offset..offset + len]`,
    /// performing zero heap allocations. Accounts for `0x00` escaping and duplicate prefix +
    /// full-row tiebreaker encoding (`F-008`).
    pub(crate) fn estimate_encoded_keys_bytes(
        &self,
        batch: &RecordBatch,
        offset: usize,
        len: usize,
    ) -> Result<EncodedKeysEstimate> {
        let schema = batch.schema();
        self.validate(&schema)?;
        if len == 0 {
            return Ok(EncodedKeysEstimate {
                packed_bytes: size_of::<EncodedKeys>(),
                peak_encode_bytes: size_of::<EncodedKeys>(),
            });
        }
        let mut total_bytes = 0usize;
        match self {
            SpineKeySpec::FullRow => {
                for col in batch.columns() {
                    total_bytes = total_bytes.saturating_add(encoded_sort_key_column_total_bytes(
                        col.as_ref(),
                        offset,
                        len,
                    )?);
                }
            }
            SpineKeySpec::SortPrefix {
                prefix_cols,
                append_row_tiebreaker,
                ..
            } => {
                for &(col_idx, _) in prefix_cols {
                    let col = batch.columns().get(col_idx).ok_or_else(|| {
                        Error::InvalidSchema(format!(
                            "SpineKeySpec prefix column {col_idx} out of bounds ({})",
                            batch.num_columns()
                        ))
                    })?;
                    total_bytes = total_bytes.saturating_add(encoded_sort_key_column_total_bytes(
                        col.as_ref(),
                        offset,
                        len,
                    )?);
                }
                if *append_row_tiebreaker {
                    for col in batch.columns() {
                        total_bytes = total_bytes.saturating_add(
                            encoded_sort_key_column_total_bytes(col.as_ref(), offset, len)?,
                        );
                    }
                }
            }
            SpineKeySpec::External { .. } => {
                return Err(Error::InvalidSchema(
                    "External SpineKeySpec requires explicit EncodedKeys via prepare_keyed_delta"
                        .into(),
                ));
            }
        }
        let packed_bytes = total_bytes
            .saturating_add(len.saturating_add(1).saturating_mul(size_of::<u32>()))
            .saturating_add(size_of::<EncodedKeys>());
        let peak_encode_bytes = packed_bytes.saturating_add(len.saturating_mul(size_of::<usize>()));
        Ok(EncodedKeysEstimate {
            packed_bytes,
            peak_encode_bytes,
        })
    }

    /// Encode keys for rows `offset..offset + len` of `batch` directly into a flat [`EncodedKeys`].
    pub(crate) fn encode_keys_range(
        &self,
        batch: &RecordBatch,
        offset: usize,
        len: usize,
    ) -> Result<EncodedKeys> {
        let schema = batch.schema();
        self.validate(&schema)?;
        if len == 0 {
            return Ok(EncodedKeys::new());
        }
        let mut cols: Vec<(&dyn arrow_array::Array, bool, bool)> = Vec::new();
        match self {
            SpineKeySpec::FullRow => {
                cols.reserve(batch.num_columns());
                for col in batch.columns() {
                    cols.push((col.as_ref(), true, false));
                }
            }
            SpineKeySpec::SortPrefix {
                prefix_cols,
                append_row_tiebreaker,
                ..
            } => {
                cols.reserve(
                    prefix_cols.len()
                        + if *append_row_tiebreaker {
                            batch.num_columns()
                        } else {
                            0
                        },
                );
                for &(col_idx, dir) in prefix_cols {
                    let col = batch.columns().get(col_idx).ok_or_else(|| {
                        Error::InvalidSchema(format!(
                            "SpineKeySpec prefix column {col_idx} out of bounds ({})",
                            batch.num_columns()
                        ))
                    })?;
                    cols.push((col.as_ref(), dir.asc, dir.nulls_first));
                }
                if *append_row_tiebreaker {
                    for col in batch.columns() {
                        cols.push((col.as_ref(), true, false));
                    }
                }
            }
            SpineKeySpec::External { .. } => {
                return Err(Error::InvalidSchema(
                    "External SpineKeySpec requires explicit EncodedKeys via prepare_keyed_delta"
                        .into(),
                ));
            }
        }
        encode_sort_key_columns_flat(&cols, offset, len)
    }

    /// Encode keys for every row of `batch` according to this spec.
    pub fn encode_keys(&self, batch: &RecordBatch) -> Result<EncodedKeys> {
        self.encode_keys_range(batch, 0, batch.num_rows())
    }
}

/// Exact encoded key footprint and encoding peak bytes returned by
/// [`SpineKeySpec::estimate_encoded_keys_bytes`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct EncodedKeysEstimate {
    pub(crate) packed_bytes: usize,
    pub(crate) peak_encode_bytes: usize,
}

/// Pre-admitted replacement state for a [`ColumnarSpine`] produced before WAL submission.
///
/// Installing via [`ColumnarSpine::apply_prepared`] performs zero fallible allocations, zero
/// block reads, zero spill writes, and zero compactions.
pub struct PreparedSpineUpdate {
    is_noop: bool,
    next_levels: Vec<Vec<SpineRun>>,
    /// Carries its own charge (see [`SpineRuns`]).
    next_runs: SpineRunList,
    next_mem_bytes: usize,
    added_compactions: u64,
    schema: SchemaRef,
    memory: Arc<MemoryManager>,
    target_batch_size: usize,
}

impl PreparedSpineUpdate {
    /// Clone an immutable [`SpineSnapshot`] reflecting the exact post-update state without
    /// mutating the live spine.
    pub fn snapshot(&self) -> SpineSnapshot {
        SpineSnapshot::from_runs(
            Arc::clone(&self.schema),
            Arc::clone(&self.next_runs),
            Arc::clone(&self.memory),
            self.target_batch_size,
        )
    }

    #[inline]
    pub fn is_noop(&self) -> bool {
        self.is_noop
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.added_compactions
    }

    #[inline]
    pub fn run_count(&self) -> usize {
        self.next_runs.len()
    }
}

/// Retired run/file owners returned by [`ColumnarSpine::apply_prepared`] so they can be dropped
/// (and unlinked on disk) after releasing Stage-3 publication locks.
#[derive(Default)]
pub struct RetiredSpineResources {
    _old_levels: Vec<Vec<SpineRun>>,
    _old_runs: Option<SpineRunList>,
}

/// Size-tiered out-of-core LSM-spine backing every stateful DBSP operator and materialized view.
pub struct ColumnarSpine {
    schema: SchemaRef,
    key_spec: SpineKeySpec,
    levels: Vec<Vec<SpineRun>>,
    /// Carries its own charge (see [`SpineRuns`]), so it outlives republication while any
    /// snapshot still shares it.
    published_runs: SpineRunList,
    mem_budget_bytes: usize,
    total_mem_bytes: usize,
    memory: Arc<MemoryManager>,
    backing: SpineBacking,
    /// The backing refuses to create files (see [`ram`]).
    ram_only: bool,
    target_batch_size: usize,
    enable_bloom: bool,
    compactions: u64,
    global_compactions: Option<Arc<AtomicU64>>,
    exec_stats: Option<Arc<AtomicExecutionStats>>,
    /// Cancellation token of the owning operation (a materialized view's circuit), polled by
    /// staging, validation, compaction and flush scans. Never set for a standalone spine.
    cancel: Arc<AtomicBool>,
    /// See [`Self::content_version`].
    content_version: u64,
    /// Optional OLAP query memory account when this spine serves a batch operator (e.g. P7.4).
    query_account: Option<Arc<QueryMemoryAccount>>,
}

impl ColumnarSpine {
    pub fn new(
        schema: SchemaRef,
        key_spec: SpineKeySpec,
        mem_budget_bytes: usize,
        memory: Arc<MemoryManager>,
        backing: SpineBacking,
        target_batch_size: usize,
        global_compactions: Option<Arc<AtomicU64>>,
    ) -> Result<Self> {
        key_spec.validate(&schema)?;
        let mut levels = Vec::with_capacity(4);
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        Ok(Self {
            schema,
            key_spec,
            levels,
            published_runs: Arc::new(SpineRuns::default()),
            mem_budget_bytes: mem_budget_bytes.max(1),
            total_mem_bytes: 0,
            memory,
            ram_only: backing.is_refusing(),
            backing,
            target_batch_size: target_batch_size.max(1),
            enable_bloom: true,
            compactions: 0,
            global_compactions,
            exec_stats: None,
            cancel: Arc::new(AtomicBool::new(false)),
            content_version: 0,
            query_account: None,
        })
    }

    /// Attach a query memory account so all allocations of this spine charge `ReservationKind::Olap`
    /// to that query instead of global `ReservationKind::Spine`.
    pub(crate) fn set_query_account(&mut self, account: Option<Arc<QueryMemoryAccount>>) {
        self.query_account = account;
    }

    #[inline]
    pub(super) fn reserve(&self, label: &'static str) -> MemoryReservation {
        let kind = if self.query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        self.memory
            .reserve_with_kind(label, kind, self.query_account.clone())
    }

    /// Share `cancel` as this spine's cancellation token. Every merge, staging and compaction
    /// scan of this spine then returns [`Error::Cancelled`] once it is set.
    pub(crate) fn set_cancellation(&mut self, cancel: Arc<AtomicBool>) {
        self.cancel = cancel;
    }

    /// A shared handle to this spine's cancellation token.
    #[inline]
    pub(crate) fn cancellation(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    /// Attach per-execution telemetry so compactions applied to this spine also increment
    /// `ExecutionStats::spine_compactions` (F-026).
    pub fn set_exec_stats(&mut self, stats: Option<Arc<AtomicExecutionStats>>) {
        self.exec_stats = stats;
    }

    pub(crate) fn set_enable_bloom(&mut self, enabled: bool) {
        self.enable_bloom = enabled;
    }

    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[inline]
    pub fn key_spec(&self) -> &SpineKeySpec {
        &self.key_spec
    }

    #[inline]
    pub fn mem_budget_bytes(&self) -> usize {
        self.mem_budget_bytes
    }

    #[inline]
    pub fn memory(&self) -> &Arc<MemoryManager> {
        &self.memory
    }

    #[inline]
    pub fn backing(&self) -> &SpineBacking {
        &self.backing
    }

    /// Constant-time lock-free snapshot clone sharing the immutable run list.
    pub fn snapshot(&self) -> SpineSnapshot {
        SpineSnapshot::from_runs(
            Arc::clone(&self.schema),
            Arc::clone(&self.published_runs),
            Arc::clone(&self.memory),
            self.target_batch_size,
        )
    }

    /// Stream all consolidated non-zero rows in `[lo, hi)` over the current published snapshot.
    pub fn seek_range_iter<'a>(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.snapshot().seek_range_iter(lo, hi, cancelled)
    }

    /// Stream all consolidated non-zero rows in `[lo, hi)` with an optional exact Bloom prefix.
    pub fn seek_range_iter_with_bloom<'a>(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.snapshot()
            .seek_range_iter_with_bloom(lo, hi, bloom_prefix, cancelled)
    }

    /// Find the greatest surviving positive key in `[lo, hi)` over the current published snapshot.
    pub fn seek_le(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.snapshot().seek_le(lo, hi, bloom_prefix, cancelled)
    }

    /// Like [`Self::seek_le`], additionally returning the winning row's [`OwnedEncodedKeys`].
    pub fn seek_le_keyed(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.snapshot()
            .seek_le_keyed(lo, hi, bloom_prefix, cancelled)
    }

    /// Find the next distinct live non-NULL timestamp after `after_ts` in sort order under `prefix`.
    pub fn next_live_timestamp(
        &self,
        prefix: &[u8],
        dir: SortKeyDir,
        after_ts: Option<i64>,
        bloom_compatible: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<i64>> {
        self.snapshot()
            .next_live_timestamp(prefix, dir, after_ts, bloom_compatible, cancelled)
    }

    /// Upper bound on the absolute logical weight of any key in the published spine: the sum
    /// over runs of [`SpineRun::key_weight_bound`] (a key appears in each consolidated run at
    /// most once, or as overflow-split pieces covered by the run bound). Allocation-free, O(runs).
    #[doc(hidden)]
    pub fn key_weight_bound(&self) -> u128 {
        runs_key_weight_bound(&self.published_runs)
    }

    /// Operational telemetry for this spine.
    pub fn stats(&self) -> SpineStats {
        let mut mem_runs = 0usize;
        let mut disk_runs = 0usize;
        let mut total_disk_bytes = 0u64;
        let mut disk_meta_bytes = 0usize;
        for level in &self.levels {
            for run in level {
                match run {
                    SpineRun::InMemory(_) => mem_runs += 1,
                    SpineRun::OnDisk(r) => {
                        disk_runs += 1;
                        total_disk_bytes = total_disk_bytes.saturating_add(r.file_bytes());
                        disk_meta_bytes =
                            disk_meta_bytes.saturating_add(r.reserved_metadata_bytes());
                    }
                }
            }
        }
        SpineStats {
            total_mem_bytes: self.total_mem_bytes,
            total_disk_bytes,
            mem_runs,
            disk_runs,
            compactions: self.compactions,
            total_reserved_bytes: self
                .total_mem_bytes
                .saturating_add(disk_meta_bytes)
                .saturating_add(self.published_runs.charged_bytes()),
        }
    }

    /// Check whether an optimistic Tier-1 L0 append fits without triggering compaction or spilling.
    pub fn can_accept_optimistic_l0(
        &self,
        pending_l0_slots: usize,
        pending_mem_bytes: usize,
        incoming_mem_bytes: usize,
    ) -> bool {
        let l0_len = self.levels.first().map_or(0, Vec::len);
        if l0_len.saturating_add(pending_l0_slots).saturating_add(1) >= LEVEL_FANOUT {
            return false;
        }
        if self
            .total_mem_bytes
            .saturating_add(pending_mem_bytes)
            .saturating_add(incoming_mem_bytes)
            > self.mem_budget_bytes
        {
            return false;
        }
        if self.ram_only
            && self.is_ram_merge_due(pending_mem_bytes.saturating_add(incoming_mem_bytes))
        {
            return false;
        }
        !self.memory.should_spill()
    }

    /// Build a standalone sorted, consolidated in-memory run for optimistic Tier-1 staging
    /// without touching this spine's levels. Returns `Ok(None)` if all rows cancel to zero.
    pub fn build_mem_run(&self, batch: &ExecBatch) -> Result<Option<Arc<MemSpineRun>>> {
        if batch.is_empty() {
            return Ok(None);
        }
        let est = self
            .key_spec
            .estimate_encoded_keys_bytes(&batch.batch, 0, batch.num_rows())?;
        let mut key_res = self.reserve("spine_key_encode");
        key_res.try_grow(est.peak_encode_bytes)?;
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        key_res.resize(keys.memory_bytes())?;
        let owned_keys = OwnedEncodedKeys::with_reservation(keys, key_res);
        let build_res = self.reserve("spine_mem_run");
        self.try_build_mem_run_keyed_with_res(batch, &owned_keys, false, build_res)
    }

    /// Build a standalone sorted, consolidated `FullRow` in-memory run completely lock-free
    /// (used by Tier-1 `OptimisticLinear` group commit outside `circuit_lock`).
    #[doc(hidden)]
    pub fn build_standalone_fullrow_mem_run(
        schema: &SchemaRef,
        memory: &Arc<MemoryManager>,
        batch: &ExecBatch,
    ) -> Result<Option<Arc<MemSpineRun>>> {
        if batch.is_empty() {
            return Ok(None);
        }
        let est =
            SpineKeySpec::FullRow.estimate_encoded_keys_bytes(&batch.batch, 0, batch.num_rows())?;
        let mut key_res =
            memory.reserve_with_kind("spine_key_encode", ReservationKind::Spine, None);
        key_res.try_grow(est.peak_encode_bytes)?;
        let keys = SpineKeySpec::FullRow.encode_keys(&batch.batch)?;
        key_res.resize(keys.memory_bytes())?;
        let owned_keys = OwnedEncodedKeys::with_reservation(keys, key_res);
        let build_res = memory.reserve_with_kind("spine_mem_run", ReservationKind::Spine, None);
        build_mem_run_keyed_range(
            schema,
            batch,
            0,
            batch.num_rows(),
            &owned_keys,
            0,
            false,
            build_res,
        )
    }

    /// Upper bound on the published run count after any number of concurrently admitted
    /// optimistic L0 appends land, in any order.
    ///
    /// Admission ([`Self::can_accept_optimistic_l0`]) keeps `L0 + pending < LEVEL_FANOUT`, so
    /// once every in-flight reservation has published, L0 holds at most `LEVEL_FANOUT - 1` runs.
    /// Levels `>= 1` change only through an exact [`Self::apply_prepared`] (which is never
    /// admitted while an optimistic reservation is in flight) or a checkpoint
    /// [`Self::flush_all_to_disk`], which collapses everything into at most one run. Hence the
    /// published list never exceeds `max(levels_ge1, 1) + LEVEL_FANOUT - 1 <= levels_ge1 +
    /// LEVEL_FANOUT` runs while the reservation is alive, whatever the publication order.
    #[doc(hidden)]
    pub fn optimistic_published_run_bound(&self) -> usize {
        let ge1: usize = self.levels.iter().skip(1).map(Vec::len).sum();
        ge1.saturating_add(LEVEL_FANOUT)
    }

    /// Infallible Stage-3 installation of a pre-staged optimistic L0 run.
    ///
    /// `next_runs` must be uniquely owned and pre-sized (pre-WAL) to at least
    /// [`Self::optimistic_published_run_bound`] at reservation time; it is filled in place so
    /// publication performs no allocation.
    pub fn apply_optimistic_l0_run(
        &mut self,
        run: Arc<MemSpineRun>,
        mut next_runs: SpineRunList,
        next_runs_res: MemoryReservation,
    ) -> RetiredSpineResources {
        debug_assert!(self.levels[0].len() < self.levels[0].capacity());
        self.content_version += 1;
        self.total_mem_bytes = self.total_mem_bytes.saturating_add(run.mem_bytes);
        self.levels[0].push(SpineRun::InMemory(run));
        let total: usize = self.levels.iter().map(Vec::len).sum();
        let buf = match Arc::get_mut(&mut next_runs) {
            Some(buf) => buf,
            None => {
                // Never shared before publication; tolerate it in release builds by copying.
                debug_assert!(
                    false,
                    "optimistic published-run buffer must be uniquely owned"
                );
                next_runs = Arc::new(SpineRuns::from(Vec::with_capacity(total)));
                Arc::get_mut(&mut next_runs).expect("fresh Arc is unique")
            }
        };
        // Bind the pre-WAL charge to the list allocation itself (a move; allocation-free).
        buf.set_charge(next_runs_res);
        debug_assert!(
            total <= buf.capacity(),
            "optimistic published-run bound violated: {total} > {}",
            buf.capacity()
        );
        buf.clear();
        for level in &self.levels {
            buf.extend(level.iter().cloned());
        }
        let old_runs = std::mem::replace(&mut self.published_runs, next_runs);
        RetiredSpineResources {
            _old_levels: Vec::new(),
            _old_runs: Some(old_runs),
        }
    }

    /// Encode keys per `key_spec` and prepare an update without mutating live levels.
    pub fn prepare_delta(&self, batch: &ExecBatch) -> Result<PreparedSpineUpdate> {
        if batch.is_empty() {
            return Ok(self.noop_update());
        }
        let Some(staged_run) = self.stage_unkeyed_batch(batch)? else {
            return Ok(self.noop_update());
        };
        self.prepare_from_staged_runs(vec![staged_run])
    }

    /// Prepare a spine update from an already-keyed `ExecBatch` without mutating live levels.
    pub fn prepare_keyed_delta(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
    ) -> Result<PreparedSpineUpdate> {
        self.prepare_keyed_delta_inner(batch, keys, false)
    }

    /// Prepare a spine update and verify every touched key's final logical weight fits in `i64`.
    pub fn prepare_keyed_delta_checked(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
    ) -> Result<PreparedSpineUpdate> {
        self.prepare_keyed_delta_inner(batch, keys, true)
    }

    fn prepare_keyed_delta_inner(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
        validate_final_i64: bool,
    ) -> Result<PreparedSpineUpdate> {
        if batch.is_empty() {
            return Ok(self.noop_update());
        }
        keys.validate_for_rows(batch.num_rows())?;
        let staged = self.stage_incoming_keyed_batch(batch, keys)?;
        let Some(staged_run) = staged else {
            return Ok(self.noop_update());
        };
        if validate_final_i64 {
            self.validate_final_i64_weights(std::slice::from_ref(&staged_run))?;
        }
        self.prepare_from_staged_runs(vec![staged_run])
    }

    /// Prepare a spine update from a replayable [`SpineSnapshot`] delta (in-memory or spilled)
    /// by streaming it in bounded batches without holding the full delta in RAM.
    pub fn prepare_delta_snapshot(
        &self,
        delta: &SpineSnapshot,
        validate_final_i64: bool,
    ) -> Result<PreparedSpineUpdate> {
        let key_spec = &self.key_spec;
        let (staged, _) = self.stage_snapshot_with_keys(delta, |eb| {
            let keys = key_spec.encode_keys(&eb.batch)?;
            Ok(Some((eb.clone(), keys)))
        })?;
        self.prepare_from_staged_runs_inner(staged, validate_final_i64)
    }

    /// Stage a replayable [`SpineSnapshot`] delta using a caller-supplied key encoder into
    /// consolidated runs ordered by this spine's key order (spilling to `.spine` if needed).
    ///
    /// Returns both the staged runs (ready for [`Self::prepare_from_staged_runs`]) and a
    /// [`SpineSnapshot`] over just those staged runs so operators can iterate the sorted,
    /// consolidated delta in bounded memory.
    pub(crate) fn stage_snapshot_with_keys<F>(
        &self,
        delta: &SpineSnapshot,
        mut encode_fn: F,
    ) -> Result<(Vec<SpineRun>, SpineSnapshot)>
    where
        F: FnMut(&ExecBatch) -> Result<Option<(ExecBatch, EncodedKeys)>>,
    {
        self.stage_snapshot(delta, false, |eb, _| encode_fn(eb))
    }

    /// Keep a source key owner alive only while a compatible prefix is
    /// borrowed by the downstream encoder. Payload-only consumers continue
    /// to skip merge-key materialization.
    pub(crate) fn stage_snapshot<F>(
        &self,
        delta: &SpineSnapshot,
        with_keys: bool,
        encode_fn: F,
    ) -> Result<(Vec<SpineRun>, SpineSnapshot)>
    where
        F: FnMut(&ExecBatch, Option<&EncodedKeys>) -> Result<Option<(ExecBatch, EncodedKeys)>>,
    {
        if delta.is_physically_empty() {
            return Ok((
                Vec::new(),
                SpineSnapshot::empty(
                    Arc::clone(&self.schema),
                    Arc::clone(&self.memory),
                    self.target_batch_size,
                ),
            ));
        }
        let cancelled = Arc::clone(&self.cancel);
        self.stage_scan(delta.scan_all(&cancelled)?, with_keys, encode_fn)
    }

    fn stage_scan<F>(
        &self,
        mut iter: SpineScanIter<'_>,
        with_keys: bool,
        mut encode_fn: F,
    ) -> Result<(Vec<SpineRun>, SpineSnapshot)>
    where
        F: FnMut(&ExecBatch, Option<&EncodedKeys>) -> Result<Option<(ExecBatch, EncodedKeys)>>,
    {
        let mut stager = self.run_stager();

        loop {
            let (eb, source) = if with_keys {
                let Some((eb, keys)) = iter.next_batch()? else {
                    break;
                };
                (eb, Some(keys))
            } else {
                let Some(eb) = iter.next_payload_batch()? else {
                    break;
                };
                (eb, None)
            };
            if eb.is_empty() {
                continue;
            }
            let Some((keyed_eb, keys)) = encode_fn(&eb, source.as_deref())? else {
                continue;
            };
            drop(source);
            if keyed_eb.is_empty() {
                continue;
            }
            stager.push(&keyed_eb, &keys)?;
        }

        drop(iter);
        let all_staged = stager.finish()?;
        let staged_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.schema),
            all_staged.clone(),
            Arc::clone(&self.memory),
            self.target_batch_size,
        );
        Ok((all_staged, staged_snap))
    }

    /// Collect keyed batches into bounded runs in this spine's key order.
    pub(crate) fn run_stager(&self) -> SpineRunStager<'_> {
        SpineRunStager {
            spine: self,
            mem_runs: Vec::new(),
            disk_runs: Vec::new(),
            staged_mem_bytes: 0,
        }
    }

    /// Prepare a spine update directly from already-staged sorted runs (using this spine's key spec).
    pub(crate) fn prepare_from_staged_runs(
        &self,
        staged_runs: Vec<SpineRun>,
    ) -> Result<PreparedSpineUpdate> {
        self.prepare_from_staged_runs_inner(staged_runs, false)
    }

    /// Prepare a spine update from already-staged runs, optionally checking final `i64` weight bounds.
    pub(crate) fn prepare_from_staged_runs_inner(
        &self,
        staged_runs: Vec<SpineRun>,
        validate_final_i64: bool,
    ) -> Result<PreparedSpineUpdate> {
        if staged_runs.is_empty() {
            return Ok(self.noop_update());
        }
        if validate_final_i64 {
            self.validate_final_i64_weights(&staged_runs)?;
        }
        let mut next_levels = self.levels.clone();
        while next_levels.len() < 3 {
            next_levels.push(Vec::new());
        }
        if self.ram_only {
            for run in staged_runs {
                next_levels[0].extend(self.adopt_run(run)?);
            }
            let merges = self.settle_ram_levels(&mut next_levels)?;
            return self.finish_update(next_levels, merges);
        }
        let mut next_mem_bytes = self.total_mem_bytes;
        let mut added_compactions = 0u64;

        for run in staged_runs {
            match run {
                SpineRun::InMemory(m) => {
                    next_mem_bytes = next_mem_bytes.saturating_add(m.mem_bytes);
                    next_levels[0].push(SpineRun::InMemory(m));
                }
                SpineRun::OnDisk(d) => {
                    next_levels[2].push(SpineRun::OnDisk(d));
                }
            }
        }

        let need_flush_l0_l1 = next_mem_bytes > self.mem_budget_bytes
            || self.memory.should_spill()
            || (next_levels[0].len() >= LEVEL_FANOUT && next_levels[1].len() + 1 >= LEVEL_FANOUT);

        if !need_flush_l0_l1 && next_levels[0].len() >= LEVEL_FANOUT {
            match self.compact_runs_to_mem(&next_levels[0]) {
                Ok(Some(merged))
                    if next_mem_bytes
                        .saturating_sub(
                            next_levels[0]
                                .iter()
                                .map(SpineRun::mem_bytes)
                                .sum::<usize>(),
                        )
                        .saturating_add(merged.mem_bytes)
                        <= self.mem_budget_bytes
                        && !self.memory.should_spill() =>
                {
                    let old_l0_bytes: usize = next_levels[0].iter().map(SpineRun::mem_bytes).sum();
                    next_levels[0].clear();
                    next_mem_bytes = next_mem_bytes
                        .saturating_sub(old_l0_bytes)
                        .saturating_add(merged.mem_bytes);
                    next_levels[1].push(SpineRun::InMemory(merged));
                    added_compactions += 1;
                }
                Ok(None) => {
                    let old_l0_bytes: usize = next_levels[0].iter().map(SpineRun::mem_bytes).sum();
                    next_levels[0].clear();
                    next_mem_bytes = next_mem_bytes.saturating_sub(old_l0_bytes);
                    added_compactions += 1;
                }
                Ok(Some(_)) | Err(Error::MemoryLimitExceeded { .. }) => {
                    // Fall through to disk flush below.
                    let mut to_flush = std::mem::take(&mut next_levels[0]);
                    to_flush.extend(std::mem::take(&mut next_levels[1]));
                    if !to_flush.is_empty() {
                        if let Some(disk_run) = self.compact_runs_to_disk(to_flush, false)? {
                            next_levels[2].push(SpineRun::OnDisk(disk_run));
                        }
                        next_mem_bytes = 0;
                        added_compactions += 1;
                    }
                }
                Err(e) => return Err(e),
            }
        } else if need_flush_l0_l1 && (!next_levels[0].is_empty() || !next_levels[1].is_empty()) {
            let mut to_flush = std::mem::take(&mut next_levels[0]);
            to_flush.extend(std::mem::take(&mut next_levels[1]));
            if let Some(disk_run) = self.compact_runs_to_disk(to_flush, false)? {
                next_levels[2].push(SpineRun::OnDisk(disk_run));
            }
            next_mem_bytes = 0;
            added_compactions += 1;
        }

        // Cascade on-disk level compactions L2 -> L3 -> ...
        let mut lvl = 2usize;
        while lvl < next_levels.len() && next_levels[lvl].len() >= LEVEL_FANOUT {
            let to_merge = std::mem::take(&mut next_levels[lvl]);
            if next_levels.len() <= lvl + 1 {
                next_levels.push(Vec::new());
            }
            if let Some(merged) = self.compact_runs_to_disk(to_merge, false)? {
                next_levels[lvl + 1].push(SpineRun::OnDisk(merged));
            }
            added_compactions += 1;
            lvl += 1;
        }
        debug_assert_eq!(
            next_mem_bytes,
            next_levels
                .iter()
                .flatten()
                .map(SpineRun::mem_bytes)
                .sum::<usize>()
        );
        self.finish_update(next_levels, added_compactions)
    }

    /// Build everything Stage 3 needs to install `next_levels`.
    fn finish_update(
        &self,
        mut next_levels: Vec<Vec<SpineRun>>,
        added_compactions: u64,
    ) -> Result<PreparedSpineUpdate> {
        while next_levels.len() > 3 && next_levels.last().is_some_and(Vec::is_empty) {
            next_levels.pop();
        }
        let next_mem_bytes = next_levels.iter().flatten().map(SpineRun::mem_bytes).sum();
        // `reserve` is relative to `len`, so ask for the shortfall against `len` to guarantee
        // `capacity >= LEVEL_FANOUT`: Tier-1 `apply_optimistic_l0_run` pushes into L0 at Stage 3
        // and relies on this headroom to never reallocate.
        let l0_len = next_levels[0].len();
        next_levels[0].reserve(LEVEL_FANOUT.saturating_sub(l0_len));

        // Pre-build & charge `published_runs` slice so Stage 3 apply is infallible.
        let total_run_count: usize = next_levels.iter().map(Vec::len).sum();
        let mut next_runs_reservation = self.reserve("spine_published_runs");
        next_runs_reservation.try_grow(total_run_count.saturating_mul(size_of::<SpineRun>()))?;
        let mut flat = Vec::with_capacity(total_run_count);
        for level in &next_levels {
            flat.extend(level.iter().cloned());
        }
        let next_runs: SpineRunList = Arc::new(SpineRuns::charged(flat, next_runs_reservation));

        Ok(PreparedSpineUpdate {
            is_noop: false,
            next_levels,
            next_runs,
            next_mem_bytes,
            added_compactions,
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        })
    }

    /// Infallibly install a [`PreparedSpineUpdate`], returning retired run/file owners to drop
    /// outside Stage-3 publication locks.
    pub fn apply_prepared(&mut self, update: PreparedSpineUpdate) -> RetiredSpineResources {
        if update.is_noop {
            return RetiredSpineResources::default();
        }
        self.content_version += 1;
        let old_levels = std::mem::replace(&mut self.levels, update.next_levels);
        let old_runs = std::mem::replace(&mut self.published_runs, update.next_runs);
        self.total_mem_bytes = update.next_mem_bytes;
        if update.added_compactions > 0 {
            self.compactions = self.compactions.saturating_add(update.added_compactions);
            if let Some(ref g) = self.global_compactions {
                g.fetch_add(update.added_compactions, Ordering::Relaxed);
            }
            if let Some(ref st) = self.exec_stats {
                st.add_spine_compactions(update.added_compactions);
            }
        }
        RetiredSpineResources {
            _old_levels: old_levels,
            _old_runs: Some(old_runs),
        }
    }

    /// Convenience helper outside the durable commit path: prepare and immediately install.
    pub fn insert_delta(&mut self, batch: &ExecBatch) -> Result<()> {
        let prepared = self.prepare_delta(batch)?;
        let _retired = self.apply_prepared(prepared);
        Ok(())
    }

    /// Convenience helper outside the durable commit path: prepare and immediately install keyed batch.
    pub fn insert_keyed_delta(&mut self, batch: &ExecBatch, keys: &EncodedKeys) -> Result<()> {
        let prepared = self.prepare_keyed_delta(batch, keys)?;
        let _retired = self.apply_prepared(prepared);
        Ok(())
    }

    /// Move all runs into one on-disk run of this spine's own backing, optionally calling
    /// `fdatasync`. The contents do not change. This frees memory; a view checkpoint copies
    /// the state instead and leaves the live spine alone (see [`SpineCapture::export`]).
    ///
    /// A RAM-only spine merges its runs into one in RAM instead, if there is room.
    pub fn flush_all_to_disk(&mut self, sync_data: bool) -> Result<Vec<Arc<RunFileReader>>> {
        if self.ram_only {
            let merged = match self.merge_runs_in_ram(&self.published_runs, true) {
                Err(Error::MemoryLimitExceeded { .. }) => return Ok(Vec::new()),
                merged => merged?,
            };
            let mut levels = vec![Vec::new(), Vec::new(), Vec::new()];
            levels[2].extend(merged.map(SpineRun::InMemory));
            let update = self.finish_update(levels, 1)?;
            let version = self.content_version;
            let _retired = self.apply_prepared(update);
            self.content_version = version;
            return Ok(Vec::new());
        }
        let mut all_runs: Vec<SpineRun> = Vec::new();
        for level in &self.levels {
            all_runs.extend(level.iter().cloned());
        }
        if all_runs.is_empty() {
            return Ok(Vec::new());
        }
        let mut next_levels = vec![
            Vec::with_capacity(LEVEL_FANOUT),
            Vec::with_capacity(LEVEL_FANOUT),
            Vec::with_capacity(LEVEL_FANOUT),
        ];
        let mut out = Vec::new();
        if let Some(merged) = self.compact_runs_to_disk(all_runs, sync_data)? {
            out.push(Arc::clone(&merged));
            next_levels[2].push(SpineRun::OnDisk(merged));
        }
        let mut next_runs_reservation = self.reserve("spine_published_runs");
        next_runs_reservation.try_grow(out.len().saturating_mul(size_of::<SpineRun>()))?;
        let next_runs: SpineRunList = Arc::new(SpineRuns::charged(
            next_levels[2].clone(),
            next_runs_reservation,
        ));
        let version = self.content_version;
        let _retired = self.apply_prepared(PreparedSpineUpdate {
            is_noop: false,
            next_levels,
            next_runs,
            next_mem_bytes: 0,
            added_compactions: 1,
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        });
        self.content_version = version;
        Ok(out)
    }

    pub(crate) fn noop_update(&self) -> PreparedSpineUpdate {
        PreparedSpineUpdate {
            is_noop: true,
            next_levels: Vec::new(),
            next_runs: Arc::clone(&self.published_runs),
            next_mem_bytes: self.total_mem_bytes,
            added_compactions: 0,
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        }
    }

    /// Compact all runs in a prepared update into a single consolidated run (in RAM when under
    /// budget, else on disk) to purge accumulated leading tombstones before Stage 3 applies it
    /// (used by `SpineGroupByOp` `MIN`/`MAX` hot-prefix tombstone cleanup, F-022).
    pub(crate) fn compact_prepared_update(
        &self,
        update: PreparedSpineUpdate,
    ) -> Result<PreparedSpineUpdate> {
        let mut all_runs: Vec<SpineRun> = if update.is_noop {
            self.published_runs.iter().cloned().collect()
        } else {
            update
                .next_levels
                .iter()
                .flat_map(|lvl| lvl.iter().cloned())
                .collect()
        };
        all_runs.retain(|r| !r.is_empty());
        if all_runs.len() <= 1 {
            return Ok(update);
        }
        if self.ram_only {
            let merged = match self.merge_runs_in_ram(&all_runs, true) {
                // The unmerged runs hold the same rows.
                Err(Error::MemoryLimitExceeded { .. }) => return Ok(update),
                merged => merged?,
            };
            let mut levels = vec![Vec::new(), Vec::new(), Vec::new()];
            levels[2].extend(merged.map(SpineRun::InMemory));
            return self.finish_update(levels, update.added_compactions.saturating_add(1));
        }
        let mut next_levels = vec![
            Vec::with_capacity(LEVEL_FANOUT),
            Vec::with_capacity(LEVEL_FANOUT),
            Vec::with_capacity(LEVEL_FANOUT),
        ];
        let mut next_mem_bytes = 0usize;
        let has_disk = all_runs.iter().any(|r| matches!(r, SpineRun::OnDisk(_)));
        if !has_disk && !self.memory.should_spill() {
            match self.compact_runs_to_mem(&all_runs) {
                Ok(Some(mem))
                    if mem.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill() =>
                {
                    next_mem_bytes = mem.mem_bytes;
                    next_levels[1].push(SpineRun::InMemory(mem));
                }
                Ok(None) => {}
                Ok(Some(_)) | Err(Error::MemoryLimitExceeded { .. }) => {
                    if let Some(disk) = self.compact_runs_to_disk(all_runs, false)? {
                        next_levels[2].push(SpineRun::OnDisk(disk));
                    }
                }
                Err(e) => return Err(e),
            }
        } else if let Some(disk) = self.compact_runs_to_disk(all_runs, false)? {
            next_levels[2].push(SpineRun::OnDisk(disk));
        }

        let total_run_count: usize = next_levels.iter().map(Vec::len).sum();
        let mut next_runs_reservation = self.reserve("spine_published_runs");
        next_runs_reservation.try_grow(total_run_count.saturating_mul(size_of::<SpineRun>()))?;
        let mut flat = Vec::with_capacity(total_run_count);
        for level in &next_levels {
            flat.extend(level.iter().cloned());
        }
        let next_runs: SpineRunList = Arc::new(SpineRuns::charged(flat, next_runs_reservation));
        Ok(PreparedSpineUpdate {
            is_noop: false,
            next_levels,
            next_runs,
            next_mem_bytes,
            added_compactions: update.added_compactions.saturating_add(1),
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        })
    }

    fn validate_final_i64_weights(&self, delta_runs: &[SpineRun]) -> Result<()> {
        let mut total_key_bound = 0u128;
        for run in self.published_runs.iter().chain(delta_runs.iter()) {
            total_key_bound = total_key_bound.saturating_add(run.key_weight_bound());
            if total_key_bound > i64::MAX as u128 {
                break;
            }
        }
        if total_key_bound <= i64::MAX as u128 {
            return Ok(());
        }
        let sources: Vec<MergeRunSource> = delta_runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(());
        }
        // Keep delta sums wide (`split_overflow_pieces: true`) so a delta summing to `i64::MAX + 1`
        // that cancels against `old_w = -1` validates in exact `i128` BEFORE narrowing (F-020).
        let cancelled = Arc::clone(&self.cancel);
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: true,
            },
            self.target_batch_size,
            self.reserve("spine_validate_i64"),
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);

        let old_snap = self.snapshot();
        let old_empty = old_snap.is_physically_empty();
        let mut probe = (!old_empty).then(|| old_snap.weight_probe());
        let mut check_key = |key: &[u8], delta_w: i128| -> Result<()> {
            let old_w = match probe.as_mut() {
                Some(p) => p.get_weight(key)?,
                None => 0i128,
            };
            let new_w = old_w.checked_add(delta_w).ok_or_else(|| {
                Error::SqlExec("Z-set weight overflow during spine preparation".into())
            })?;
            if i64::try_from(new_w).is_err() {
                return Err(Error::SqlExec(
                    "Z-set weight overflow during spine preparation".into(),
                ));
            }
            Ok(())
        };

        let mut pending: Option<(Vec<u8>, i128)> = None;
        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            let ws = eb.weights_slice();
            for row in 0..eb.num_rows() {
                let k = keys.key_at(row);
                let dw = i128::from(ws.map_or(1i64, |s| s[row]));
                match pending.as_mut() {
                    Some((pk, acc)) if pk.as_slice() == k => {
                        *acc = acc.checked_add(dw).ok_or_else(|| {
                            Error::SqlExec("Z-set weight overflow during spine preparation".into())
                        })?;
                    }
                    Some(_) => {
                        let (prev_k, prev_acc) = pending.take().unwrap();
                        check_key(&prev_k, prev_acc)?;
                        pending = Some((k.to_vec(), dw));
                    }
                    None => {
                        pending = Some((k.to_vec(), dw));
                    }
                }
            }
        }
        if let Some((prev_k, prev_acc)) = pending {
            check_key(&prev_k, prev_acc)?;
        }
        Ok(())
    }

    /// Encode keys per `key_spec` and stage `batch` like [`Self::stage_incoming_keyed_batch`].
    ///
    /// Encoded keys carry their own [`OwnedEncodedKeys`] reservation independent of the sort/build
    /// scratch reservation so a builder refusal NEVER releases the charge of live keys (`F-008`).
    fn stage_unkeyed_batch(&self, batch: &ExecBatch) -> Result<Option<SpineRun>> {
        let est = self
            .key_spec
            .estimate_encoded_keys_bytes(&batch.batch, 0, batch.num_rows())?;
        let mut key_res = self.reserve("spine_key_encode");
        if let Err(err) = key_res.try_grow(est.peak_encode_bytes) {
            return match err {
                Error::MemoryLimitExceeded { .. } if !self.ram_only => self
                    .spill_oversized_batch(batch, ChunkKeys::Encode(&self.key_spec))
                    .map(|opt| opt.map(SpineRun::OnDisk)),
                other => Err(other),
            };
        }
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        key_res.resize(keys.memory_bytes())?;
        let owned_keys = OwnedEncodedKeys::with_reservation(keys, key_res);

        let build_res = self.reserve("spine_mem_run");
        match self.try_build_mem_run_keyed_with_res(batch, &owned_keys, true, build_res) {
            Ok(Some(mem_run)) => {
                // Encoded input keys are no longer needed once `mem_run` owns its consolidated keys.
                drop(owned_keys);
                if self.ram_only
                    || mem_run.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill()
                {
                    Ok(Some(SpineRun::InMemory(mem_run)))
                } else {
                    match self.write_single_mem_run_to_disk(mem_run) {
                        Ok(disk) => Ok(disk.map(SpineRun::OnDisk)),
                        Err(Error::MemoryLimitExceeded { .. }) => self
                            .spill_oversized_batch(batch, ChunkKeys::Encode(&self.key_spec))
                            .map(|opt| opt.map(SpineRun::OnDisk)),
                        Err(e) => Err(e),
                    }
                }
            }
            Ok(None) => Ok(None),
            Err(Error::MemoryLimitExceeded { .. }) if !self.ram_only => {
                // Retry chunked staging while `owned_keys` stays charged in its own reservation;
                // if holding the full key buffer still leaves too little room, release it and
                // re-encode per admitted chunk.
                match self.spill_oversized_batch(batch, ChunkKeys::Encoded(&owned_keys)) {
                    Ok(opt) => Ok(opt.map(SpineRun::OnDisk)),
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        drop(owned_keys);
                        self.spill_oversized_batch(batch, ChunkKeys::Encode(&self.key_spec))
                            .map(|opt| opt.map(SpineRun::OnDisk))
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Sort & consolidate an incoming keyed batch into either a single `MemSpineRun` or a spilled
    /// `OnDisk` run if it exceeds `mem_budget_bytes` or encounters memory pressure.
    pub(crate) fn stage_incoming_keyed_batch(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
    ) -> Result<Option<SpineRun>> {
        let build_res = self.reserve("spine_mem_run");
        match self.try_build_mem_run_keyed_with_res(batch, keys, true, build_res) {
            Ok(Some(mem_run)) => {
                if self.ram_only
                    || mem_run.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill()
                {
                    Ok(Some(SpineRun::InMemory(mem_run)))
                } else {
                    match self.write_single_mem_run_to_disk(mem_run) {
                        Ok(disk) => Ok(disk.map(SpineRun::OnDisk)),
                        Err(Error::MemoryLimitExceeded { .. }) => self
                            .spill_oversized_batch(batch, ChunkKeys::Encoded(keys))
                            .map(|opt| opt.map(SpineRun::OnDisk)),
                        Err(e) => Err(e),
                    }
                }
            }
            Ok(None) => Ok(None),
            Err(Error::MemoryLimitExceeded { .. }) if !self.ram_only => {
                // Oversized incoming delta: chunk into admitted slices, spill each chunk, and merge.
                self.spill_oversized_batch(batch, ChunkKeys::Encoded(keys))
                    .map(|opt| opt.map(SpineRun::OnDisk))
            }
            Err(e) => Err(e),
        }
    }

    fn try_build_mem_run_keyed_with_res(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
        allow_split_pieces: bool,
        res: MemoryReservation,
    ) -> Result<Option<Arc<MemSpineRun>>> {
        build_mem_run_keyed_range(
            &self.schema,
            batch,
            0,
            batch.num_rows(),
            keys,
            0,
            allow_split_pieces,
            res,
        )
    }
}

mod run;
pub use run::*;
mod snapshot;
pub use snapshot::*;
mod probe;
pub(crate) use probe::*;
mod stager;
#[doc(hidden)]
pub use stager::*;
mod checkpoint;
#[doc(hidden)]
pub use checkpoint::*;
mod compact;
use compact::*;
mod ram;
#[doc(hidden)]
pub use ram::CommitMergeBudget;
#[cfg(test)]
use ram::RAM_MAX_RUNS;
mod retain;
#[cfg(test)]
mod tests;
