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
use arrow_schema::SchemaRef;
use arrow_select::take::take_record_batch;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{
    MemoryManager, MemoryPressure, MemoryReservation, QueryMemoryAccount, exec_batch_memory_bytes,
};
use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};
use crate::exec::spill::run_file::{
    BloomKeyExtractor, RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir,
};
use crate::index::key::{encode_row_key_columns, encode_sort_key_column, prefix_successor};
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

    /// Encode keys for every row of `batch` according to this spec.
    pub fn encode_keys(&self, batch: &RecordBatch) -> Result<EncodedKeys> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(EncodedKeys::new());
        }
        match self {
            SpineKeySpec::FullRow => {
                let row_keys = encode_row_key_columns(batch)?;
                EncodedKeys::from_row_keys(&row_keys)
            }
            SpineKeySpec::SortPrefix {
                prefix_cols,
                append_row_tiebreaker,
                ..
            } => {
                let cap = (prefix_cols.len()
                    + if *append_row_tiebreaker {
                        batch.num_columns()
                    } else {
                        0
                    })
                .saturating_mul(10);
                let mut row_keys = vec![Vec::with_capacity(cap); n];
                for &(col_idx, dir) in prefix_cols {
                    let col = batch.columns().get(col_idx).ok_or_else(|| {
                        Error::InvalidSchema(format!(
                            "SpineKeySpec prefix column {col_idx} out of bounds ({})",
                            batch.num_columns()
                        ))
                    })?;
                    encode_sort_key_column(col.as_ref(), dir.asc, dir.nulls_first, &mut row_keys)?;
                }
                if *append_row_tiebreaker {
                    for col in batch.columns() {
                        encode_sort_key_column(col.as_ref(), true, false, &mut row_keys)?;
                    }
                }
                EncodedKeys::from_row_keys(&row_keys)
            }
            SpineKeySpec::External { .. } => Err(Error::InvalidSchema(
                "External SpineKeySpec requires explicit EncodedKeys via prepare_keyed_delta"
                    .into(),
            )),
        }
    }
}

/// Storage backing for on-disk L2+ runs of a [`ColumnarSpine`].
#[derive(Clone)]
pub enum SpineBacking {
    /// Phase 5 default: ephemeral `.spine` files managed by [`SpillManager`] (unlink-on-drop,
    /// swept on database open).
    Ephemeral {
        spill: Arc<SpillManager>,
        spine_id: u64,
        next_run_id: Arc<AtomicU64>,
    },
    /// Phase 6 ready: durable directory `<db_dir>/views/v_<id>/run_<run_id>.spine`.
    Directory {
        dir: PathBuf,
        next_run_id: Arc<AtomicU64>,
    },
}

impl SpineBacking {
    /// Create a fresh ephemeral backing allocating a unique `spine_id` from `spill`.
    pub fn ephemeral(spill: Arc<SpillManager>) -> Self {
        let spine_id = spill.alloc_spine_id();
        Self::Ephemeral {
            spill,
            spine_id,
            next_run_id: Arc::new(AtomicU64::new(1)),
        }
    }

    fn create_writer(
        &self,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<RunFileWriter> {
        match self {
            SpineBacking::Ephemeral {
                spill,
                spine_id,
                next_run_id,
            } => {
                let run_id = next_run_id.fetch_add(1, Ordering::Relaxed);
                RunFileWriter::create_spine(spill, *spine_id, run_id, schema, options, reservation)
            }
            SpineBacking::Directory { dir, next_run_id } => {
                let run_id = next_run_id.fetch_add(1, Ordering::Relaxed);
                let path = dir.join(format!("run_{run_id}.spine"));
                RunFileWriter::create_directory_spine(path, schema, options, reservation)
            }
        }
    }
}

/// Immutable in-memory sorted and consolidated weighted run held in L0/L1.
#[derive(Debug)]
pub struct MemSpineRun {
    batch: ExecBatch,
    keys: Arc<EncodedKeys>,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    mem_bytes: usize,
    has_split_pieces: bool,
    _reservation: MemoryReservation,
}

impl MemSpineRun {
    #[inline]
    pub fn row_count(&self) -> usize {
        self.batch.num_rows()
    }

    #[inline]
    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    #[inline]
    pub fn batch(&self) -> &ExecBatch {
        &self.batch
    }

    #[inline]
    pub fn keys(&self) -> &Arc<EncodedKeys> {
        &self.keys
    }

    #[inline]
    pub fn min_key(&self) -> &[u8] {
        &self.min_key
    }

    #[inline]
    pub fn max_key(&self) -> &[u8] {
        &self.max_key
    }

    /// Maximum absolute weight across rows in this run (for optimistic headroom checks).
    pub fn max_abs_weight(&self) -> u128 {
        self.batch
            .weights_slice()
            .map_or(if self.batch.is_empty() { 0 } else { 1 }, |ws| {
                ws.iter()
                    .map(|&w| u128::from(w.unsigned_abs()))
                    .max()
                    .unwrap_or(0)
            })
    }

    /// Sum of absolute weights across rows in this run.
    pub fn total_abs_weight(&self) -> u128 {
        self.batch
            .weights_slice()
            .map_or(self.batch.num_rows() as u128, |ws| {
                ws.iter().fold(0u128, |acc, &w| {
                    acc.saturating_add(u128::from(w.unsigned_abs()))
                })
            })
    }
}

/// One immutable sorted run inside a [`ColumnarSpine`] or [`SpineSnapshot`].
#[derive(Debug, Clone)]
pub enum SpineRun {
    InMemory(Arc<MemSpineRun>),
    OnDisk(Arc<RunFileReader>),
}

impl SpineRun {
    #[inline]
    pub fn row_count(&self) -> u64 {
        match self {
            SpineRun::InMemory(r) => r.batch.num_rows() as u64,
            SpineRun::OnDisk(r) => r.row_count(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }

    #[inline]
    pub(crate) fn abs_weight_bound(&self) -> u128 {
        match self {
            SpineRun::InMemory(r) => r.total_abs_weight(),
            SpineRun::OnDisk(r) => r.abs_weight_bound(),
        }
    }

    #[inline]
    pub fn min_key(&self) -> Option<&[u8]> {
        match self {
            SpineRun::InMemory(r) => (!r.batch.is_empty()).then_some(r.min_key.as_slice()),
            SpineRun::OnDisk(r) => r.min_key(),
        }
    }

    #[inline]
    pub fn max_key(&self) -> Option<&[u8]> {
        match self {
            SpineRun::InMemory(r) => (!r.batch.is_empty()).then_some(r.max_key.as_slice()),
            SpineRun::OnDisk(r) => r.max_key(),
        }
    }

    #[inline]
    pub fn mem_bytes(&self) -> usize {
        match self {
            SpineRun::InMemory(r) => r.mem_bytes,
            SpineRun::OnDisk(_) => 0,
        }
    }

    #[inline]
    pub fn disk_bytes(&self) -> u64 {
        match self {
            SpineRun::InMemory(_) => 0,
            SpineRun::OnDisk(r) => r.file_bytes(),
        }
    }

    #[inline]
    pub fn may_contain_key(&self, full_key: &[u8]) -> bool {
        match self {
            SpineRun::InMemory(r) => {
                !r.batch.is_empty()
                    && full_key >= r.min_key.as_slice()
                    && full_key <= r.max_key.as_slice()
            }
            SpineRun::OnDisk(r) => r.may_contain_key(full_key),
        }
    }

    #[inline]
    pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
        match self {
            SpineRun::InMemory(r) => {
                if r.batch.is_empty() || r.max_key.as_slice() < prefix {
                    return false;
                }
                if let Some(succ) = prefix_successor(prefix)
                    && r.min_key.as_slice() >= succ.as_slice()
                {
                    return false;
                }
                true
            }
            SpineRun::OnDisk(r) => r.may_contain_prefix(prefix),
        }
    }

    pub fn to_merge_source(&self) -> MergeRunSource {
        match self {
            SpineRun::InMemory(r) => MergeRunSource::InMemoryShared {
                batch: r.batch.clone(),
                keys: Arc::clone(&r.keys),
            },
            SpineRun::OnDisk(r) => MergeRunSource::OnDisk(Arc::clone(r)),
        }
    }
}

/// Telemetry counters for a single [`ColumnarSpine`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpineStats {
    pub total_mem_bytes: usize,
    pub total_disk_bytes: u64,
    pub mem_runs: usize,
    pub disk_runs: usize,
    pub compactions: u64,
}

/// Constant-time cloneable, lock-free immutable snapshot of a [`ColumnarSpine`] (or a
/// consolidated, potentially spill-backed delta).
#[derive(Debug, Clone)]
pub struct SpineSnapshot {
    schema: SchemaRef,
    runs: Arc<[SpineRun]>,
    memory: Arc<MemoryManager>,
    target_batch_size: usize,
}

impl SpineSnapshot {
    /// Construct an empty snapshot carrying zero runs.
    pub fn empty(schema: SchemaRef, memory: Arc<MemoryManager>, target_batch_size: usize) -> Self {
        Self {
            schema,
            runs: Arc::from([]),
            memory,
            target_batch_size: target_batch_size.max(1),
        }
    }

    /// Construct a snapshot directly over an immutable slice of runs.
    pub fn from_runs(
        schema: SchemaRef,
        runs: Arc<[SpineRun]>,
        memory: Arc<MemoryManager>,
        target_batch_size: usize,
    ) -> Self {
        Self {
            schema,
            runs,
            memory,
            target_batch_size: target_batch_size.max(1),
        }
    }

    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[inline]
    pub fn runs(&self) -> &[SpineRun] {
        &self.runs
    }

    #[inline]
    pub fn run_count(&self) -> usize {
        self.runs.len()
    }

    #[inline]
    pub fn is_physically_empty(&self) -> bool {
        self.runs.iter().all(SpineRun::is_empty)
    }

    #[inline]
    pub fn memory(&self) -> &Arc<MemoryManager> {
        &self.memory
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.target_batch_size
    }

    /// Approximate total retained byte footprint (in-memory + on-disk) for bounded subscriber caps.
    pub fn total_bytes_estimate(&self) -> usize {
        self.runs.iter().fold(0usize, |acc, run| {
            acc.saturating_add(run.mem_bytes())
                .saturating_add(usize::try_from(run.disk_bytes()).unwrap_or(usize::MAX))
        })
    }

    /// Build a new immutable overlay snapshot combining `self`'s runs with `extra` runs.
    pub fn with_extra_runs(&self, extra: &[SpineRun]) -> Self {
        if extra.is_empty() {
            return self.clone();
        }
        let mut combined = Vec::with_capacity(self.runs.len() + extra.len());
        combined.extend(self.runs.iter().cloned());
        combined.extend(extra.iter().cloned());
        Self {
            schema: Arc::clone(&self.schema),
            runs: Arc::from(combined),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        }
    }

    /// Stream all consolidated non-zero rows from this snapshot in full-key order.
    pub fn scan_all<'a>(&self, cancelled: &'a AtomicBool) -> Result<SpineScanIter<'a>> {
        self.scan_all_with_account(cancelled, None)
    }

    /// Construct an owned, `'static + Send` streaming cursor charging merge memory to `reservation`
    /// (used by lock-free `SpineScanSource`).
    pub(crate) fn owned_scan_cursor(
        &self,
        reservation: MemoryReservation,
    ) -> Result<OwnedSpineScanCursor> {
        let inner = self.build_scan_inner(reservation)?;
        Ok(OwnedSpineScanCursor { inner })
    }

    /// Stream all consolidated non-zero rows charging merge memory to `query_account`.
    pub(crate) fn scan_all_with_account<'a>(
        &self,
        cancelled: &'a AtomicBool,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> Result<SpineScanIter<'a>> {
        let res = self.memory.reserve("spine_scan_cursor", query_account);
        let inner = self.build_scan_inner(res)?;
        Ok(SpineScanIter { inner, cancelled })
    }

    fn build_scan_inner(&self, res: MemoryReservation) -> Result<SpineScanInner> {
        if self.runs.is_empty() {
            return Ok(SpineScanInner::Empty);
        }
        if self.runs.len() == 1
            && let SpineRun::InMemory(mem) = &self.runs[0]
            && !mem.has_split_pieces
        {
            return Ok(SpineScanInner::SingleMem {
                run: Arc::clone(mem),
                offset: 0,
                end: mem.batch.num_rows(),
                target_batch_size: self.target_batch_size,
            });
        }
        let sources: Vec<MergeRunSource> = self
            .runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(SpineScanInner::Empty);
        }
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            self.target_batch_size,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineScanInner::Merge(Box::new(cursor)))
    }

    /// Stream all consolidated non-zero rows whose `full_key` starts with `prefix`.
    pub fn seek_prefix_iter<'a>(
        &self,
        prefix: &[u8],
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.seek_prefix_iter_with_batch_size(prefix, self.target_batch_size, cancelled)
    }

    fn seek_prefix_iter_with_batch_size<'a>(
        &self,
        prefix: &[u8],
        batch_size: usize,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        let matching: Vec<&SpineRun> = self
            .runs
            .iter()
            .filter(|r| r.may_contain_prefix(prefix))
            .collect();
        if matching.is_empty() {
            return Ok(SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            });
        }
        if matching.len() == 1
            && let SpineRun::InMemory(mem) = matching[0]
            && !mem.has_split_pieces
        {
            let lo = binary_search_keys(&mem.keys, prefix);
            let hi = match prefix_successor(prefix) {
                Some(succ) => binary_search_keys(&mem.keys, &succ),
                None => mem.keys.len(),
            };
            if lo >= hi {
                return Ok(SpineScanIter {
                    inner: SpineScanInner::Empty,
                    cancelled,
                });
            }
            return Ok(SpineScanIter {
                inner: SpineScanInner::SingleMem {
                    run: Arc::clone(mem),
                    offset: lo,
                    end: hi,
                    target_batch_size: batch_size.max(1),
                },
                cancelled,
            });
        }
        let sources: Vec<MergeRunSource> = matching
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res = self.memory.reserve("spine_prefix_cursor", None);
        let mut cursor = MergeCursor::new_for_prefix(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            prefix,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineScanIter {
            inner: SpineScanInner::Merge(Box::new(cursor)),
            cancelled,
        })
    }

    /// Exact consolidated weight (`i128`) for `full_key` across all in-memory and on-disk runs,
    /// summing any signed pieces spanning runs or block boundaries.
    pub fn get_exact_weight(&self, full_key: &[u8]) -> Result<i128> {
        let mut total = 0i128;
        for run in self.runs.iter() {
            if !run.may_contain_key(full_key) {
                continue;
            }
            match run {
                SpineRun::InMemory(mem) => {
                    let mut pos = binary_search_keys(&mem.keys, full_key);
                    let weights = mem.batch.weights_slice();
                    while pos < mem.keys.len() && mem.keys.key_at(pos) == full_key {
                        let w = weights.map_or(1i64, |ws| ws[pos]);
                        total = total.checked_add(i128::from(w)).ok_or_else(|| {
                            Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                        })?;
                        pos += 1;
                    }
                }
                SpineRun::OnDisk(reader) => {
                    let Some(mut b_idx) = reader.seek_block(full_key) else {
                        continue;
                    };
                    let entries = reader.index_entries();
                    let has_fences = reader.fences_retained();
                    while b_idx < entries.len() {
                        let entry = &entries[b_idx];
                        if has_fences && entry.min_key.as_slice() > full_key {
                            break;
                        }
                        let decoded = reader.read_block_reserved(
                            b_idx,
                            self.memory.reserve("spine_point_get", None),
                        )?;
                        let keys = decoded.keys.as_ref().ok_or_else(|| Error::SpillCorrupt {
                            path: reader.path().to_path_buf(),
                            reason: format!("spine block {b_idx} missing encoded keys"),
                        })?;
                        if keys.key_at(0) > full_key {
                            break;
                        }
                        let mut pos = binary_search_keys(keys, full_key);
                        let weights = decoded.batch.weights_slice();
                        while pos < keys.len() && keys.key_at(pos) == full_key {
                            let w = weights.map_or(1i64, |ws| ws[pos]);
                            total = total.checked_add(i128::from(w)).ok_or_else(|| {
                                Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                            })?;
                            pos += 1;
                        }
                        if keys.key_at(keys.len() - 1) > full_key {
                            break;
                        }
                        b_idx += 1;
                    }
                }
            }
        }
        Ok(total)
    }

    /// Return the very first consolidated row with `weight > 0` under `prefix` (in key order).
    ///
    /// Used by `SpineGroupByOp` for retraction-safe O(log B) `MIN`/`MAX` queries.
    pub fn first_positive_under_prefix(
        &self,
        prefix: &[u8],
    ) -> Result<Option<(RecordBatch, usize)>> {
        let cancelled = AtomicBool::new(false);
        let mut iter = self.seek_prefix_iter_with_batch_size(prefix, 16, &cancelled)?;
        while let Some((eb, _)) = iter.next_batch()? {
            if let Some(ws) = eb.weights_slice() {
                for (i, &w) in ws.iter().enumerate() {
                    if w > 0 {
                        return Ok(Some((eb.batch, i)));
                    }
                }
            } else if !eb.is_empty() {
                return Ok(Some((eb.batch, 0)));
            }
        }
        Ok(None)
    }

    /// Stream the positive-weight slice `[offset, offset + limit)` in sorted key order,
    /// accounting for row multiplicities without expanding weights into repeated rows.
    pub fn positive_range_iter<'a>(
        &self,
        offset: usize,
        limit: usize,
        cancelled: &'a AtomicBool,
    ) -> Result<SpinePositiveRangeIter<'a>> {
        let inner = if limit == 0 {
            SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            }
        } else {
            self.scan_all(cancelled)?
        };
        Ok(SpinePositiveRangeIter {
            inner,
            skip_remaining: offset as u128,
            take_remaining: limit as u128,
        })
    }
}

enum SpineScanInner {
    Empty,
    SingleMem {
        run: Arc<MemSpineRun>,
        offset: usize,
        end: usize,
        target_batch_size: usize,
    },
    Merge(Box<MergeCursor>),
}

/// Owned `'static + Send` streaming cursor over consolidated non-zero `(ExecBatch, EncodedKeys)`
/// from a [`SpineSnapshot`].
pub(crate) struct OwnedSpineScanCursor {
    inner: SpineScanInner,
}

impl OwnedSpineScanCursor {
    pub(crate) fn next_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match &mut self.inner {
            SpineScanInner::Empty => Ok(None),
            SpineScanInner::SingleMem {
                run,
                offset,
                end,
                target_batch_size,
            } => {
                if *offset >= *end {
                    return Ok(None);
                }
                let len = (*end - *offset).min(*target_batch_size);
                let batch = if *offset == 0 && len == run.batch.num_rows() {
                    run.batch.clone()
                } else {
                    run.batch.slice(*offset, len)
                };
                let keys = run.keys.slice(*offset, len);
                *offset += len;
                Ok(Some((batch, keys)))
            }
            SpineScanInner::Merge(cursor) => cursor.next_batch(cancelled),
        }
    }
}

/// Streaming iterator over consolidated non-zero `(ExecBatch, EncodedKeys)` from a [`SpineSnapshot`].
pub struct SpineScanIter<'a> {
    inner: SpineScanInner,
    cancelled: &'a AtomicBool,
}

impl SpineScanIter<'_> {
    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match &mut self.inner {
            SpineScanInner::Empty => Ok(None),
            SpineScanInner::SingleMem {
                run,
                offset,
                end,
                target_batch_size,
            } => {
                if *offset >= *end {
                    return Ok(None);
                }
                let len = (*end - *offset).min(*target_batch_size);
                let batch = if *offset == 0 && len == run.batch.num_rows() {
                    run.batch.clone()
                } else {
                    run.batch.slice(*offset, len)
                };
                let keys = run.keys.slice(*offset, len);
                *offset += len;
                Ok(Some((batch, keys)))
            }
            SpineScanInner::Merge(cursor) => cursor.next_batch(self.cancelled),
        }
    }
}

/// Streaming iterator emitting the exact `[offset, offset + limit)` positive-weight window of a
/// [`SpineSnapshot`] (counting multiplicities toward `offset` and `limit`).
pub struct SpinePositiveRangeIter<'a> {
    inner: SpineScanIter<'a>,
    skip_remaining: u128,
    take_remaining: u128,
}

impl SpinePositiveRangeIter<'_> {
    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        if self.take_remaining == 0 {
            return Ok(None);
        }
        while let Some((eb, keys)) = self.inner.next_batch()? {
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            let ws = eb.weights_slice();
            let mut indices: Vec<u32> = Vec::new();
            let mut out_weights: Vec<i64> = Vec::new();
            for row in 0..n {
                let w = ws.map_or(1i64, |s| s[row]);
                if w <= 0 {
                    continue;
                }
                let mut avail = w as u128;
                if self.skip_remaining > 0 {
                    let skipped = self.skip_remaining.min(avail);
                    self.skip_remaining -= skipped;
                    avail -= skipped;
                }
                if avail == 0 {
                    continue;
                }
                let taken = avail.min(self.take_remaining);
                self.take_remaining -= taken;
                indices.push(row as u32);
                out_weights.push(taken as i64);
                if self.take_remaining == 0 {
                    break;
                }
            }
            if indices.is_empty() {
                if self.take_remaining == 0 {
                    return Ok(None);
                }
                continue;
            }
            let taken_rb = if indices.len() == n {
                eb.batch
            } else {
                let idx_arr = UInt32Array::from(indices.clone());
                let gathered = take_record_batch(&eb.batch, &idx_arr)?;
                compact_owned_byte_view_record_batch(gathered)?
            };
            let taken_keys = if indices.len() == n {
                keys
            } else {
                keys.take(&indices)?
            };
            let out_eb = ExecBatch::with_weights(taken_rb, Int64Array::from(out_weights))?;
            return Ok(Some((out_eb, taken_keys)));
        }
        Ok(None)
    }
}

/// Pre-admitted replacement state for a [`ColumnarSpine`] produced before WAL submission.
///
/// Installing via [`ColumnarSpine::apply_prepared`] performs zero fallible allocations, zero
/// block reads, zero spill writes, and zero compactions.
pub struct PreparedSpineUpdate {
    is_noop: bool,
    next_levels: Vec<Vec<SpineRun>>,
    next_runs: Arc<[SpineRun]>,
    next_runs_reservation: MemoryReservation,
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
}

/// Retired run/file owners returned by [`ColumnarSpine::apply_prepared`] so they can be dropped
/// (and unlinked on disk) after releasing Stage-3 publication locks.
#[derive(Default)]
pub struct RetiredSpineResources {
    _old_levels: Vec<Vec<SpineRun>>,
    _old_runs: Option<Arc<[SpineRun]>>,
    _old_res: Option<MemoryReservation>,
}

/// Size-tiered out-of-core LSM-spine backing every stateful DBSP operator and materialized view.
pub struct ColumnarSpine {
    schema: SchemaRef,
    key_spec: SpineKeySpec,
    levels: Vec<Vec<SpineRun>>,
    published_runs: Arc<[SpineRun]>,
    published_runs_res: MemoryReservation,
    mem_budget_bytes: usize,
    total_mem_bytes: usize,
    memory: Arc<MemoryManager>,
    backing: SpineBacking,
    target_batch_size: usize,
    enable_bloom: bool,
    compactions: u64,
    global_compactions: Option<Arc<AtomicU64>>,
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
    ) -> Self {
        let mut levels = Vec::with_capacity(4);
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        levels.push(Vec::with_capacity(LEVEL_FANOUT));
        let published_runs_res = memory.reserve("spine_published_runs", None);
        Self {
            schema,
            key_spec,
            levels,
            published_runs: Arc::from([]),
            published_runs_res,
            mem_budget_bytes: mem_budget_bytes.max(1),
            total_mem_bytes: 0,
            memory,
            backing,
            target_batch_size: target_batch_size.max(1),
            enable_bloom: true,
            compactions: 0,
            global_compactions,
        }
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

    /// Operational telemetry for this spine.
    pub fn stats(&self) -> SpineStats {
        let mut mem_runs = 0usize;
        let mut disk_runs = 0usize;
        let mut total_disk_bytes = 0u64;
        for level in &self.levels {
            for run in level {
                match run {
                    SpineRun::InMemory(_) => mem_runs += 1,
                    SpineRun::OnDisk(r) => {
                        disk_runs += 1;
                        total_disk_bytes = total_disk_bytes.saturating_add(r.file_bytes());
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
        !self.memory.should_spill()
    }

    /// Build a standalone sorted, consolidated in-memory run for optimistic Tier-1 staging
    /// without touching this spine's levels. Returns `Ok(None)` if all rows cancel to zero.
    pub fn build_mem_run(&self, batch: &ExecBatch) -> Result<Option<Arc<MemSpineRun>>> {
        if batch.is_empty() {
            return Ok(None);
        }
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        self.try_build_mem_run_keyed(batch, &keys, false)
    }

    /// Build a standalone sorted, consolidated `FullRow` in-memory run completely lock-free
    /// (used by Tier-1 `OptimisticLinear` group commit outside `circuit_lock`).
    pub(crate) fn build_standalone_fullrow_mem_run(
        schema: &SchemaRef,
        memory: &Arc<MemoryManager>,
        batch: &ExecBatch,
    ) -> Result<Option<Arc<MemSpineRun>>> {
        if batch.is_empty() {
            return Ok(None);
        }
        let keys = SpineKeySpec::FullRow.encode_keys(&batch.batch)?;
        build_mem_run_keyed_standalone(schema, memory, batch, &keys, false)
    }

    /// Infallible Stage-3 installation of a pre-staged optimistic L0 run using pre-reserved
    /// snapshot capacity.
    pub fn apply_optimistic_l0_run(
        &mut self,
        run: Arc<MemSpineRun>,
        mut next_runs_buf: Vec<SpineRun>,
        next_runs_res: MemoryReservation,
    ) -> RetiredSpineResources {
        debug_assert!(self.levels[0].len() < self.levels[0].capacity());
        self.total_mem_bytes = self.total_mem_bytes.saturating_add(run.mem_bytes);
        self.levels[0].push(SpineRun::InMemory(run));
        next_runs_buf.clear();
        for level in &self.levels {
            next_runs_buf.extend(level.iter().cloned());
        }
        let next_runs: Arc<[SpineRun]> = Arc::from(next_runs_buf);
        let old_runs = std::mem::replace(&mut self.published_runs, next_runs);
        let old_res = std::mem::replace(&mut self.published_runs_res, next_runs_res);
        RetiredSpineResources {
            _old_levels: Vec::new(),
            _old_runs: Some(old_runs),
            _old_res: Some(old_res),
        }
    }

    /// Encode keys per `key_spec` and prepare an update without mutating live levels.
    pub fn prepare_delta(&self, batch: &ExecBatch) -> Result<PreparedSpineUpdate> {
        if batch.is_empty() {
            return Ok(self.noop_update());
        }
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        self.prepare_keyed_delta(batch, &keys)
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
        let cancelled = AtomicBool::new(false);
        let mut iter = delta.scan_all(&cancelled)?;
        let mut mem_runs: Vec<SpineRun> = Vec::new();
        let mut disk_runs: Vec<SpineRun> = Vec::new();
        let mut staged_mem_bytes = 0usize;

        while let Some((eb, _)) = iter.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            let Some((keyed_eb, keys)) = encode_fn(&eb)? else {
                continue;
            };
            if keyed_eb.is_empty() {
                continue;
            }
            let Some(run) = self.stage_incoming_keyed_batch(&keyed_eb, &keys)? else {
                continue;
            };
            drop((eb, keyed_eb, keys));
            match &run {
                SpineRun::InMemory(m) => {
                    staged_mem_bytes = staged_mem_bytes.saturating_add(m.mem_bytes);
                    mem_runs.push(run);
                    if staged_mem_bytes > self.mem_budget_bytes
                        || self.memory.should_spill()
                        || mem_runs.len() >= LEVEL_FANOUT
                    {
                        let to_spill = std::mem::take(&mut mem_runs);
                        staged_mem_bytes = 0;
                        if let Some(d) = self.compact_runs_to_disk(to_spill, false)? {
                            disk_runs.push(SpineRun::OnDisk(d));
                        }
                    }
                }
                SpineRun::OnDisk(_) => {
                    disk_runs.push(run);
                }
            }
            if disk_runs.len() >= LEVEL_FANOUT * 2 {
                let to_merge = std::mem::take(&mut disk_runs);
                if let Some(d) = self.compact_runs_to_disk(to_merge, false)? {
                    disk_runs.push(SpineRun::OnDisk(d));
                }
            }
        }

        drop(iter);

        let mut all_staged = Vec::new();
        if !disk_runs.is_empty() {
            if !mem_runs.is_empty() {
                disk_runs.extend(mem_runs);
            }
            if let Some(merged) = self.compact_runs_to_disk(disk_runs, false)? {
                all_staged.push(SpineRun::OnDisk(merged));
            }
        } else if mem_runs.len() == 1 {
            all_staged.push(mem_runs.pop().unwrap());
        } else if mem_runs.len() > 1 {
            match self.compact_runs_to_mem(&mem_runs) {
                Ok(Some(m))
                    if m.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill() =>
                {
                    all_staged.push(SpineRun::InMemory(m));
                }
                Ok(None) => {}
                Ok(Some(_)) | Err(Error::MemoryLimitExceeded { .. }) => {
                    if let Some(d) = self.compact_runs_to_disk(mem_runs, false)? {
                        all_staged.push(SpineRun::OnDisk(d));
                    }
                }
                Err(e) => return Err(e),
            }
        }

        let staged_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.schema),
            Arc::from(all_staged.clone()),
            Arc::clone(&self.memory),
            self.target_batch_size,
        );
        Ok((all_staged, staged_snap))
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
        while next_levels.len() > 3 && next_levels.last().is_some_and(Vec::is_empty) {
            next_levels.pop();
        }
        if next_levels[0].capacity() < LEVEL_FANOUT {
            let need = LEVEL_FANOUT - next_levels[0].capacity();
            next_levels[0].reserve(need);
        }

        // Pre-build & charge `published_runs` slice so Stage 3 apply is infallible.
        let total_run_count: usize = next_levels.iter().map(Vec::len).sum();
        let mut next_runs_reservation = self.memory.reserve("spine_published_runs", None);
        next_runs_reservation.try_grow(total_run_count.saturating_mul(size_of::<SpineRun>()))?;
        let mut flat = Vec::with_capacity(total_run_count);
        for level in &next_levels {
            flat.extend(level.iter().cloned());
        }
        let next_runs: Arc<[SpineRun]> = Arc::from(flat);

        Ok(PreparedSpineUpdate {
            is_noop: false,
            next_levels,
            next_runs,
            next_runs_reservation,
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
        let old_levels = std::mem::replace(&mut self.levels, update.next_levels);
        let old_runs = std::mem::replace(&mut self.published_runs, update.next_runs);
        let old_res = std::mem::replace(&mut self.published_runs_res, update.next_runs_reservation);
        self.total_mem_bytes = update.next_mem_bytes;
        if update.added_compactions > 0 {
            self.compactions = self.compactions.saturating_add(update.added_compactions);
            if let Some(ref g) = self.global_compactions {
                g.fetch_add(update.added_compactions, Ordering::Relaxed);
            }
        }
        RetiredSpineResources {
            _old_levels: old_levels,
            _old_runs: Some(old_runs),
            _old_res: Some(old_res),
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

    /// Phase 6 checkpoint hook: flush all in-memory and on-disk runs into durable `.spine`
    /// files, optionally calling `fdatasync`.
    pub fn flush_all_to_disk(&mut self, sync_data: bool) -> Result<Vec<Arc<RunFileReader>>> {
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
        let mut next_runs_reservation = self.memory.reserve("spine_published_runs", None);
        next_runs_reservation.try_grow(out.len().saturating_mul(size_of::<SpineRun>()))?;
        let next_runs: Arc<[SpineRun]> = Arc::from(next_levels[2].clone());
        let _retired = self.apply_prepared(PreparedSpineUpdate {
            is_noop: false,
            next_levels,
            next_runs,
            next_runs_reservation,
            next_mem_bytes: 0,
            added_compactions: 1,
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        });
        Ok(out)
    }

    fn noop_update(&self) -> PreparedSpineUpdate {
        PreparedSpineUpdate {
            is_noop: true,
            next_levels: Vec::new(),
            next_runs: Arc::clone(&self.published_runs),
            next_runs_reservation: self.memory.reserve("spine_noop", None),
            next_mem_bytes: self.total_mem_bytes,
            added_compactions: 0,
            schema: Arc::clone(&self.schema),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        }
    }

    fn validate_final_i64_weights(&self, delta_runs: &[SpineRun]) -> Result<()> {
        let mut total_abs = 0u128;
        for run in self.published_runs.iter().chain(delta_runs.iter()) {
            total_abs = total_abs.saturating_add(run.abs_weight_bound());
            if total_abs > i64::MAX as u128 {
                break;
            }
        }
        if total_abs <= i64::MAX as u128 {
            return Ok(());
        }
        let cancelled = AtomicBool::new(false);
        let old_snap = self.snapshot();
        let delta_snap = SpineSnapshot::from_runs(
            Arc::clone(&self.schema),
            Arc::from(delta_runs.to_vec()),
            Arc::clone(&self.memory),
            self.target_batch_size,
        );
        let mut iter = delta_snap.scan_all(&cancelled)?;
        while let Some((eb, keys)) = iter.next_batch()? {
            let ws = eb.weights_slice();
            if old_snap.is_physically_empty() {
                // `scan_all` already verified every delta weight fits in `i64`.
                continue;
            }
            for row in 0..eb.num_rows() {
                let dw = i128::from(ws.map_or(1i64, |s| s[row]));
                let old_w = old_snap.get_exact_weight(keys.key_at(row))?;
                let new_w = old_w.checked_add(dw).ok_or_else(|| {
                    Error::SqlExec("Z-set weight overflow during spine preparation".into())
                })?;
                if i64::try_from(new_w).is_err() {
                    return Err(Error::SqlExec(
                        "Z-set weight overflow during spine preparation".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Sort & consolidate an incoming keyed batch into either a single `MemSpineRun` or a spilled
    /// `OnDisk` run if it exceeds `mem_budget_bytes` or encounters memory pressure.
    fn stage_incoming_keyed_batch(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
    ) -> Result<Option<SpineRun>> {
        match self.try_build_mem_run_keyed(batch, keys, true) {
            Ok(Some(mem_run)) => {
                if mem_run.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill() {
                    Ok(Some(SpineRun::InMemory(mem_run)))
                } else {
                    let disk = self.write_single_mem_run_to_disk(mem_run)?;
                    Ok(disk.map(SpineRun::OnDisk))
                }
            }
            Ok(None) => Ok(None),
            Err(Error::MemoryLimitExceeded { .. }) => {
                // Oversized incoming delta: chunk into admitted slices, spill each chunk, and merge.
                self.spill_oversized_keyed_batch(batch, keys)
                    .map(|opt| opt.map(SpineRun::OnDisk))
            }
            Err(e) => Err(e),
        }
    }

    fn try_build_mem_run_keyed(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
        allow_split_pieces: bool,
    ) -> Result<Option<Arc<MemSpineRun>>> {
        build_mem_run_keyed_standalone(&self.schema, &self.memory, batch, keys, allow_split_pieces)
    }
}

fn build_mem_run_keyed_standalone(
    schema: &SchemaRef,
    memory: &Arc<MemoryManager>,
    batch: &ExecBatch,
    keys: &EncodedKeys,
    allow_split_pieces: bool,
) -> Result<Option<Arc<MemSpineRun>>> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(None);
    }
    let weights = batch.weights_slice();
    let non_zero_count = match weights {
        Some(ws) => ws.iter().filter(|&&w| w != 0).count(),
        None => n,
    };
    if non_zero_count == 0 {
        return Ok(None);
    }

    // Estimate sorting + consolidation workspace conservatively and admit up front.
    let est_batch_bytes = exec_batch_memory_bytes(batch);
    let est_key_bytes = keys.memory_bytes();
    let est_sort_scratch = non_zero_count
        .saturating_mul(size_of::<u32>() * 2 + size_of::<i64>() + 8)
        .saturating_add(est_batch_bytes)
        .saturating_add(est_key_bytes)
        .saturating_add(size_of::<MemSpineRun>());

    let mut res = memory.reserve("spine_mem_run", None);
    res.try_grow(est_sort_scratch)?;

    let mut order: Vec<u32> = Vec::with_capacity(non_zero_count);
    for i in 0..n {
        if weights.is_none_or(|ws| ws[i] != 0) {
            order.push(i as u32);
        }
    }
    order.sort_unstable_by(|&a, &b| {
        keys.key_at(a as usize)
            .cmp(keys.key_at(b as usize))
            .then_with(|| a.cmp(&b))
    });

    let mut picks: Vec<u32> = Vec::with_capacity(order.len());
    let mut out_weights: Vec<i64> = Vec::with_capacity(order.len());
    let mut out_keys = EncodedKeys::with_capacity(order.len(), keys.bytes.len());
    let mut has_split_pieces = false;

    let mut i = 0usize;
    while i < order.len() {
        let rep_idx = order[i] as usize;
        let k = keys.key_at(rep_idx);
        let mut acc = i128::from(weights.map_or(1i64, |ws| ws[rep_idx]));
        let mut j = i + 1;
        while j < order.len() && keys.key_at(order[j] as usize) == k {
            let w = weights.map_or(1i64, |ws| ws[order[j] as usize]);
            acc = acc.checked_add(i128::from(w)).ok_or_else(|| {
                Error::SqlExec("Z-set weight overflow while consolidating spine run".into())
            })?;
            j += 1;
        }
        if acc != 0 {
            if let Ok(w) = i64::try_from(acc) {
                picks.push(rep_idx as u32);
                out_weights.push(w);
                out_keys.push_key(k)?;
            } else if allow_split_pieces {
                has_split_pieces = true;
                let mut rem = acc;
                while rem != 0 {
                    let piece = if rem > i128::from(i64::MAX) {
                        i64::MAX
                    } else if rem < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        rem as i64
                    };
                    rem -= i128::from(piece);
                    picks.push(rep_idx as u32);
                    out_weights.push(piece);
                    out_keys.push_key(k)?;
                }
            } else {
                return Err(Error::SqlExec(
                    "Z-set weight overflow while consolidating spine run".into(),
                ));
            }
        }
        i = j;
    }

    if picks.is_empty() {
        return Ok(None);
    }

    let rb = if schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(schema), picks.len())?
    } else {
        let idx_arr = UInt32Array::from(picks);
        let taken = take_record_batch(&batch.batch, &idx_arr)?;
        compact_owned_byte_view_record_batch(taken)?
    };
    let out_eb = ExecBatch::with_weights(rb, Int64Array::from(out_weights))?;
    let min_key = out_keys.key_at(0).to_vec();
    let max_key = out_keys.key_at(out_keys.len() - 1).to_vec();

    let live_bytes = exec_batch_memory_bytes(&out_eb)
        .saturating_add(out_keys.memory_bytes())
        .saturating_add(min_key.capacity())
        .saturating_add(max_key.capacity())
        .saturating_add(size_of::<MemSpineRun>());
    res.resize(live_bytes)?;

    Ok(Some(Arc::new(MemSpineRun {
        batch: out_eb,
        keys: Arc::new(out_keys),
        min_key,
        max_key,
        mem_bytes: live_bytes,
        has_split_pieces,
        _reservation: res,
    })))
}

impl ColumnarSpine {
    fn max_disk_block_bytes(&self) -> usize {
        (self.memory.limit_bytes() / 32).clamp(64 * 1024, 256 * 1024)
    }

    fn write_single_mem_run_to_disk(
        &self,
        mem_run: Arc<MemSpineRun>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = mem_run.row_count();
        opts.bloom_extractor = self.key_spec.bloom_extractor();
        let mut writer = self.backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory.reserve("spine_disk_run_meta", None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }
        let n = mem_run.row_count();
        let max_block = self.max_disk_block_bytes();
        let avg_row = (mem_run.mem_bytes / n.max(1)).max(1);
        let rows_per_block = (max_block / avg_row).clamp(1, self.target_batch_size);
        if n <= rows_per_block {
            writer.append_bounded_opt(&mem_run.batch, Some(mem_run.keys.as_ref()), None)?;
        } else {
            let mut off = 0usize;
            while off < n {
                let len = (n - off).min(rows_per_block);
                let sub_batch = mem_run.batch.slice(off, len).compact_sparse_views()?;
                let sub_keys = mem_run.keys.slice(off, len);
                writer.append_bounded_opt(&sub_batch, Some(&sub_keys), None)?;
                off += len;
            }
        }
        drop(mem_run);
        let reader = writer.finish_with_sync(None, false)?;
        Ok((reader.row_count() > 0).then_some(reader))
    }

    fn spill_oversized_keyed_batch(
        &self,
        batch: &ExecBatch,
        keys: &EncodedKeys,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let total = batch.num_rows();
        let mut chunk_runs: Vec<SpineRun> = Vec::new();
        let mut offset = 0usize;
        let mut chunk_rows = self.target_batch_size.min(total).max(1);

        while offset < total {
            let mut len = (total - offset).min(chunk_rows);
            let mem_run = loop {
                let sub_batch = batch.slice(offset, len).compact_sparse_views()?;
                let sub_keys = keys.slice(offset, len);
                match self.try_build_mem_run_keyed(&sub_batch, &sub_keys, true) {
                    Ok(opt) => break opt,
                    Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                        len = (len / 2).max(1);
                        chunk_rows = len;
                    }
                    Err(e) => return Err(e),
                }
            };
            offset += len;
            if let Some(mem_run) = mem_run
                && let Some(disk_run) = self.write_single_mem_run_to_disk(mem_run)?
            {
                chunk_runs.push(SpineRun::OnDisk(disk_run));
            }
        }

        if chunk_runs.is_empty() {
            return Ok(None);
        }
        if chunk_runs.len() == 1
            && let SpineRun::OnDisk(reader) = chunk_runs.pop().unwrap()
        {
            return Ok(Some(reader));
        }
        self.compact_runs_to_disk(chunk_runs, false)
    }

    fn compact_runs_to_mem(&self, runs: &[SpineRun]) -> Result<Option<Arc<MemSpineRun>>> {
        let sources: Vec<MergeRunSource> = runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(None);
        }
        let cancelled = AtomicBool::new(false);
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: true,
            },
            self.target_batch_size,
            self.memory.reserve("spine_l0_compact_merge", None),
        )?;

        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut weights: Vec<i64> = Vec::new();
        let mut out_keys = EncodedKeys::new();
        let mut acc_res = self.memory.reserve("spine_l1_mem_run", None);
        let mut has_split_pieces = false;
        let mut last_key: Option<Vec<u8>> = None;

        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            if eb.is_empty() {
                continue;
            }
            let added = exec_batch_memory_bytes(&eb).saturating_add(keys.memory_bytes());
            if acc_res.reserved().saturating_add(added) > self.mem_budget_bytes {
                return Err(Error::MemoryLimitExceeded {
                    requested: acc_res.reserved().saturating_add(added),
                    limit: self.mem_budget_bytes,
                });
            }
            let pressure = acc_res.try_grow(added)?;
            if pressure == MemoryPressure::ShouldSpill {
                return Err(Error::MemoryLimitExceeded {
                    requested: self.memory.used_bytes(),
                    limit: self.memory.spill_trigger_bytes(),
                });
            }
            for row in 0..keys.len() {
                let k = keys.key_at(row);
                if last_key.as_deref() == Some(k) {
                    has_split_pieces = true;
                }
                out_keys.push_key(k)?;
                if row + 1 == keys.len() {
                    last_key = Some(k.to_vec());
                }
            }
            if let Some(ws) = eb.weights_slice() {
                weights.extend_from_slice(ws);
            } else {
                weights.extend(std::iter::repeat_n(1i64, eb.num_rows()));
            }
            batches.push(eb.batch);
        }
        drop(cursor);

        if batches.is_empty() {
            return Ok(None);
        }
        let total_rows = weights.len();
        let combined = if self.schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.schema), total_rows)?
        } else if batches.len() == 1 {
            batches.pop().unwrap()
        } else {
            let concat = arrow_select::concat::concat_batches(&self.schema, &batches)?;
            compact_owned_byte_view_record_batch(concat)?
        };
        drop(batches);

        let out_eb = ExecBatch::with_weights(combined, Int64Array::from(weights))?;
        let min_key = out_keys.key_at(0).to_vec();
        let max_key = out_keys.key_at(out_keys.len() - 1).to_vec();
        let live_bytes = exec_batch_memory_bytes(&out_eb)
            .saturating_add(out_keys.memory_bytes())
            .saturating_add(min_key.capacity())
            .saturating_add(max_key.capacity())
            .saturating_add(size_of::<MemSpineRun>());
        acc_res.resize(live_bytes)?;

        Ok(Some(Arc::new(MemSpineRun {
            batch: out_eb,
            keys: Arc::new(out_keys),
            min_key,
            max_key,
            mem_bytes: live_bytes,
            has_split_pieces,
            _reservation: acc_res,
        })))
    }

    /// Consume a temporary spine and consolidate all of its runs into at most one on-disk
    /// `.spine` run using multi-pass fan-in reduction and bounded write headroom.
    pub(crate) fn compact_into_single_disk_run(
        mut self,
        split_overflow_pieces: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let mut all_runs = Vec::new();
        for lvl in &mut self.levels {
            all_runs.append(lvl);
        }
        self.published_runs = Arc::from([]);
        self.published_runs_res.release_all();
        self.total_mem_bytes = 0;
        self.compact_runs_to_disk_inner(all_runs, false, split_overflow_pieces)
    }

    fn compact_runs_to_disk(
        &self,
        runs: Vec<SpineRun>,
        sync_data: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        self.compact_runs_to_disk_inner(runs, sync_data, true)
    }

    fn compact_runs_to_disk_inner(
        &self,
        mut runs: Vec<SpineRun>,
        sync_data: bool,
        split_overflow_pieces: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        runs.retain(|r| !r.is_empty());
        if runs.is_empty() {
            return Ok(None);
        }
        let cancelled = AtomicBool::new(false);

        // Multi-pass fan-in reduction if simultaneous disk block reads would exceed available budget.
        let read_budget = |run: &SpineRun| match run {
            SpineRun::InMemory(_) => MergeCursor::run_overhead_bytes(1),
            SpineRun::OnDisk(r) => r
                .max_retained_block_read_bytes()
                .saturating_add(MergeCursor::run_overhead_bytes(1)),
        };

        while runs.len() > 2 {
            let total_read: usize = runs.iter().map(read_budget).fold(0, usize::saturating_add);
            if total_read <= self.memory.available_bytes() / 4 {
                break;
            }
            let prev_len = runs.len();
            let mut next_runs = Vec::with_capacity(runs.len().div_ceil(2));
            let mut iter = runs.into_iter().peekable();
            while let Some(first) = iter.next() {
                let avail = self.memory.available_bytes();
                let mut chunk_read = read_budget(&first);
                let mut chunk = vec![first];
                while let Some(next) = iter.peek() {
                    let with_next = chunk_read.saturating_add(read_budget(next));
                    if chunk.len() >= 2 && with_next > avail / 4 {
                        break;
                    }
                    if chunk.len() == 1 && with_next > avail && prev_len == 2 {
                        break;
                    }
                    chunk_read = with_next;
                    chunk.push(iter.next().unwrap());
                }
                if chunk.len() == 1 {
                    next_runs.push(chunk.pop().unwrap());
                } else if let Some(merged) =
                    self.merge_chunk_to_disk(chunk, false, &cancelled, true)?
                {
                    next_runs.push(SpineRun::OnDisk(merged));
                }
            }
            if next_runs.len() == prev_len {
                runs = next_runs;
                break;
            }
            runs = next_runs;
        }

        if runs.is_empty() {
            return Ok(None);
        }
        self.merge_chunk_to_disk(runs, sync_data, &cancelled, split_overflow_pieces)
    }

    fn merge_chunk_to_disk(
        &self,
        runs: Vec<SpineRun>,
        sync_data: bool,
        cancelled: &AtomicBool,
        split_overflow_pieces: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let est_rows: usize = runs
            .iter()
            .map(|r| usize::try_from(r.row_count()).unwrap_or(usize::MAX))
            .fold(0, usize::saturating_add);
        let sources: Vec<MergeRunSource> = runs.iter().map(SpineRun::to_merge_source).collect();
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            },
            self.target_batch_size,
            self.memory.reserve("spine_disk_compact_merge", None),
        )?;

        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = est_rows;
        opts.bloom_extractor = self.key_spec.bloom_extractor();

        let mut writer = self.backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory.reserve("spine_disk_run_meta", None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }

        let max_block = self.max_disk_block_bytes();
        loop {
            let avail = self.memory.available_bytes();
            // Reserve 2x the output batch cap as write headroom BEFORE calling `cursor.next_batch`,
            // then release it right before `writer.append_bounded_opt` so block encoding never
            // triggers recursive halving and tiny-block index bloat.
            let batch_cap = (avail / 4).min(max_block).max(1);
            let mut write_headroom = self.memory.reserve("spine_write_headroom", None);
            let want = batch_cap.saturating_mul(2).min(avail / 3);
            let _ = write_headroom.try_grow(want);
            cursor.set_output_limit(batch_cap.saturating_mul(2).min(avail / 3).max(1));
            let output = cursor.next_batch(cancelled)?;
            drop(write_headroom);
            let Some((batch, keys)) = output else {
                break;
            };
            writer.append_bounded_opt(&batch, Some(&keys), None)?;
        }
        drop(cursor);
        drop(runs);
        let reader = writer.finish_with_sync(None, sync_data)?;
        Ok((reader.row_count() > 0).then_some(reader))
    }
}

fn binary_search_keys(keys: &EncodedKeys, target: &[u8]) -> usize {
    let mut lo = 0usize;
    let mut hi = keys.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if keys.key_at(mid) < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
    use arrow_array::{Float64Array, Int64Array, StringViewArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::index::key::encode_value;
    use crate::types::Value;

    fn kv_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, true),
            Field::new("v", ArrowDataType::Utf8View, true),
        ]))
    }

    fn make_kv_batch(schema: &SchemaRef, rows: &[(Option<i64>, Option<&str>, i64)]) -> ExecBatch {
        let mut ks = Vec::with_capacity(rows.len());
        let mut sb = StringViewBuilder::new();
        let mut ws = Vec::with_capacity(rows.len());
        for &(k, v, w) in rows {
            ks.push(k);
            match v {
                Some(s) => sb.append_value(s),
                None => sb.append_null(),
            }
            ws.push(w);
        }
        let rb = RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(Int64Array::from(ks)), Arc::new(sb.finish())],
        )
        .unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
    }

    fn drain_kv(snap: &SpineSnapshot) -> Vec<(Option<i64>, Option<String>, i64)> {
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let mut out = Vec::new();
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            let ks = eb
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let vs = eb
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let ws = eb.weights_slice().unwrap();
            for (i, &w) in ws.iter().enumerate().take(eb.num_rows()) {
                out.push((
                    ks.is_valid(i).then(|| ks.value(i)),
                    vs.is_valid(i).then(|| vs.value(i).to_owned()),
                    w,
                ));
            }
        }
        out
    }

    #[test]
    fn multi_level_compaction_cancels_zeros_preserves_negatives_and_total_cmp_floats() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let global_comp = Arc::new(AtomicU64::new(0));
        let schema = Arc::new(Schema::new(vec![
            Field::new("f", ArrowDataType::Float64, true),
            Field::new("s", ArrowDataType::Utf8View, true),
            Field::new("b", ArrowDataType::BinaryView, true),
        ]));

        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            16 * 1024, // force L0 -> L1 -> L2 -> L3
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            128,
            Some(Arc::clone(&global_comp)),
        );

        let long_s = "long_string_payload_".repeat(16);
        let long_b = vec![0xABu8; 256];
        type FloatRow<'a> = (Option<f64>, Option<&'a str>, Option<&'a [u8]>, i64);
        let make_batch = |rows: &[FloatRow<'_>]| {
            let fs = Float64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
            let mut sb = StringViewBuilder::new();
            let mut bb = BinaryViewBuilder::new();
            let mut ws = Vec::with_capacity(rows.len());
            for r in rows {
                match r.1 {
                    Some(s) => sb.append_value(s),
                    None => sb.append_null(),
                }
                match r.2 {
                    Some(b) => bb.append_value(b),
                    None => bb.append_null(),
                }
                ws.push(r.3);
            }
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(fs), Arc::new(sb.finish()), Arc::new(bb.finish())],
            )
            .unwrap();
            ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
        };

        // Insert -0.0, +0.0, NaN, NULL, negative weights, and cancelling rows across many steps.
        spine
            .insert_delta(&make_batch(&[
                (Some(-0.0), Some(&long_s), Some(&long_b), 2),
                (Some(0.0), Some(&long_s), Some(&long_b), 3),
                (Some(f64::NAN), Some("nan"), None, 1),
                (None, None, None, -4), // negative weight preserved for EXCEPT
                (Some(42.0), Some("cancel"), Some(b"z"), 5),
            ]))
            .unwrap();

        for i in 0..40 {
            let v = format!("row_{i:03}_{long_s}");
            spine
                .insert_delta(&make_batch(&[(
                    Some(i as f64 + 100.0),
                    Some(&v),
                    Some(&long_b),
                    1,
                )]))
                .unwrap();
        }
        // Cancel 42.0 and increment -0.0
        spine
            .insert_delta(&make_batch(&[
                (Some(42.0), Some("cancel"), Some(b"z"), -5),
                (Some(-0.0), Some(&long_s), Some(&long_b), -1),
            ]))
            .unwrap();

        let stats = spine.stats();
        assert!(stats.compactions > 0, "expected compactions, got {stats:?}");
        assert!(
            stats.total_disk_bytes > 0,
            "expected disk runs, got {stats:?}"
        );
        assert!(stats.total_mem_bytes <= spine.mem_budget_bytes());
        assert_eq!(global_comp.load(Ordering::Relaxed), stats.compactions);

        // Scan and verify exact entries.
        let snap = spine.snapshot();
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let mut seen = Vec::new();
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            let fs = eb
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let ws = eb.weights_slice().unwrap();
            for (i, &w) in ws.iter().enumerate().take(eb.num_rows()) {
                seen.push((fs.is_valid(i).then(|| fs.value(i).to_bits()), w));
            }
        }
        assert_eq!(seen.len(), 44); // -0.0, +0.0, 40 rows, NaN, NULL
        assert!(seen.contains(&(Some((-0.0f64).to_bits()), 1)));
        assert!(seen.contains(&(Some((0.0f64).to_bits()), 3)));
        assert!(seen.contains(&(Some(f64::NAN.to_bits()), 1)));
        assert!(seen.contains(&(None, -4)));
        assert!(!seen.iter().any(|(f, _)| *f == Some(42.0f64.to_bits())));

        drop((iter, snap, spine));
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn snapshot_isolation_preserves_pre_mutation_state_across_compactions() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            4096,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        );

        spine
            .insert_delta(&make_kv_batch(
                &schema,
                &[(Some(1), Some("a"), 1), (Some(2), Some("b"), 2)],
            ))
            .unwrap();
        let snap_before = spine.snapshot();

        for step in 0..20 {
            let s = format!("step_{step:02}_padding_to_trigger_spills_and_compactions");
            spine
                .insert_delta(&make_kv_batch(
                    &schema,
                    &[(Some(10 + step), Some(&s), 1), (Some(2), Some("b"), 1)],
                ))
                .unwrap();
        }
        // Delete key 1 after taking snapshot.
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("a"), -1)]))
            .unwrap();

        // Pre-mutation snapshot must still return exact pre-mutation rows!
        assert_eq!(
            drain_kv(&snap_before),
            vec![
                (Some(1), Some("a".into()), 1),
                (Some(2), Some("b".into()), 2),
            ]
        );
        // Live snapshot has all post-mutation updates.
        let live_rows = drain_kv(&spine.snapshot());
        assert_eq!(live_rows.len(), 21); // key 2 (w=22) + 20 inserted keys
        assert!(live_rows.contains(&(Some(2), Some("b".into()), 22)));
        assert!(!live_rows.iter().any(|r| r.0 == Some(1)));

        drop((snap_before, spine));
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn prefix_seek_exact_weight_first_positive_extremum_and_topk_range_across_mixed_levels() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", ArrowDataType::Int64, false),
            Field::new("val", ArrowDataType::Int64, false),
        ]));
        let make_gv = |rows: &[(i64, i64, i64)]| {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap();
            ExecBatch::with_weights(
                rb,
                Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>()),
            )
            .unwrap()
        };

        // Test both ASC (MIN) and DESC (MAX) extremum spines across disk + RAM levels.
        for (asc, expected_initial, expected_after_retract) in
            [(true, 10i64, 20i64), (false, 30i64, 20i64)]
        {
            let key_spec = SpineKeySpec::SortPrefix {
                prefix_cols: vec![
                    (
                        0,
                        SortKeyDir {
                            asc: true,
                            nulls_first: false,
                        },
                    ),
                    (
                        1,
                        SortKeyDir {
                            asc,
                            nulls_first: false,
                        },
                    ),
                ],
                prefix_types: vec![DataType::Int64, DataType::Int64],
                append_row_tiebreaker: false,
            };
            let mut spine = ColumnarSpine::new(
                Arc::clone(&schema),
                key_spec,
                1024, // force spills to disk
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                32,
                None,
            );
            // Insert group 1 values (10, 20, 30) and filler groups to push group 1 to disk.
            spine
                .insert_delta(&make_gv(&[(1, 10, 1), (1, 20, 2), (1, 30, 1)]))
                .unwrap();
            for g in 2..30i64 {
                spine.insert_delta(&make_gv(&[(g, g * 10, 1)])).unwrap();
            }

            let mut p1 = Vec::new();
            encode_value(&Value::Int64(1), &mut p1);
            let snap = spine.snapshot();
            let (rb, idx) = snap.first_positive_under_prefix(&p1).unwrap().unwrap();
            let v = rb
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(idx);
            assert_eq!(v, expected_initial);

            // Retract the current extremum in L0 (while old value sits on disk L2)!
            spine
                .insert_delta(&make_gv(&[(1, expected_initial, -1)]))
                .unwrap();
            let snap2 = spine.snapshot();
            let (rb2, idx2) = snap2.first_positive_under_prefix(&p1).unwrap().unwrap();
            let v2 = rb2
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(idx2);
            assert_eq!(v2, expected_after_retract);

            // Verify exact weight lookup across mixed levels.
            let mut key_1_20 = p1.clone();
            crate::index::key::encode_value_ordered(&Value::Int64(20), asc, false, &mut key_1_20);
            assert_eq!(snap2.get_exact_weight(&key_1_20).unwrap(), 2);

            // Verify positive_range_iter counting multiplicities for TopK [offset=1, limit=3).
            let cancelled = AtomicBool::new(false);
            let mut rng = snap2.positive_range_iter(1, 3, &cancelled).unwrap();
            let mut total_w = 0i64;
            while let Some((eb, _)) = rng.next_batch().unwrap() {
                total_w += eb.weights_slice().unwrap().iter().sum::<i64>();
            }
            assert_eq!(total_w, 3);
        }

        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn prepared_update_does_not_mutate_live_spine_until_apply() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            64 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        );
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
            .unwrap();

        let prepared = spine
            .prepare_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
            .unwrap();
        // Live spine still sees only row 1; prepared preview sees rows 1 and 2.
        assert_eq!(drain_kv(&spine.snapshot()).len(), 1);
        assert_eq!(drain_kv(&prepared.snapshot()).len(), 2);

        // Dropping prepared without applying leaves live spine untouched.
        drop(prepared);
        assert_eq!(drain_kv(&spine.snapshot()).len(), 1);

        // Now prepare and apply.
        let prepared2 = spine
            .prepare_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
            .unwrap();
        let retired = spine.apply_prepared(prepared2);
        assert_eq!(drain_kv(&spine.snapshot()).len(), 2);
        drop(retired);
        drop(spine);
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }
}
