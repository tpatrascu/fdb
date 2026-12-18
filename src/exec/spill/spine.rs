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

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, arrow_type_to_fdb,
    compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{
    MemoryManager, MemoryPressure, MemoryReservation, OwnedEncodedKeys, QueryMemoryAccount,
    ReservationKind, exec_batch_memory_bytes, logical_array_bytes,
};
use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};
use crate::exec::spill::run_file::{
    BloomKeyExtractor, DecodedRunBlock, RunFdPool, RunFileReader, RunFileWriter, RunWriteOptions,
    SortKeyDir, batch_reservation_overhead, retain_shared_batch_reservation,
};
use crate::exec::spill::workspace::SpillWorkspace;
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
        fd_pool: Arc<RunFdPool>,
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
            SpineBacking::Directory {
                dir,
                next_run_id,
                fd_pool,
            } => {
                let run_id = next_run_id.fetch_add(1, Ordering::Relaxed);
                let path = dir.join(format!("run_{run_id}.spine"));
                RunFileWriter::create_directory_spine_in_pool(
                    path,
                    Arc::clone(fd_pool),
                    schema,
                    options,
                    reservation,
                )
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
    /// Cached [`Self::key_weight_bound`], computed once at construction.
    key_weight_bound: u128,
    /// Charge for `batch`, `keys`, and this struct. Shared with every Arrow buffer of `batch`
    /// (see [`retain_shared_batch_reservation`]) and with merge cursors reading `keys`, so the
    /// bytes stay charged while any alias outlives this run (e.g. after compaction or DROP).
    reservation: Arc<MemoryReservation>,
}

/// Upper bound on `|sum of weights|` of any single key in a sorted, consolidated run: the
/// largest `|weight|` when every key occupies one row, else (overflow-split pieces of one key
/// share several rows) the sum of all `|weight|`s.
fn mem_run_key_weight_bound(eb: &ExecBatch, has_split_pieces: bool) -> u128 {
    match eb.weights_slice() {
        None if has_split_pieces => eb.num_rows() as u128,
        None => u128::from(!eb.is_empty()),
        Some(ws) if has_split_pieces => ws.iter().fold(0u128, |acc, &w| {
            acc.saturating_add(u128::from(w.unsigned_abs()))
        }),
        Some(ws) => ws
            .iter()
            .map(|&w| u128::from(w.unsigned_abs()))
            .max()
            .unwrap_or(0),
    }
}

impl MemSpineRun {
    /// Build a [`MemSpineRun`] directly from an already-sorted, consolidated `(batch, keys)` pair
    /// without re-encoding or re-sorting (used by zero-re-sort `DeltaConsolidator::finish`).
    pub(crate) fn from_sorted_consolidated(
        batch: ExecBatch,
        keys: EncodedKeys,
        has_split_pieces: bool,
        res: MemoryReservation,
    ) -> Result<Arc<Self>> {
        Self::new_charged(batch, keys, has_split_pieces, res)
    }

    /// Build a run whose charge `res` (grown to the live footprint) is co-owned by every Arrow
    /// buffer of `batch`, so slices and clones handed out by scans keep it charged.
    fn new_charged(
        mut batch: ExecBatch,
        keys: EncodedKeys,
        has_split_pieces: bool,
        mut res: MemoryReservation,
    ) -> Result<Arc<Self>> {
        // Absorb any exclusive `Charged` reservation carried by `batch` and detach shared,
        // foreign-manager, or externally pinned aliases so buffers are NEVER double-charged or
        // nested in two custom allocations.
        if batch.is_charged_or_pinned() {
            let (staged, _) = crate::exec::batch::StagedBatch::prepare_strict(batch, &res)?;
            let (b, _) = staged.absorb_into(&mut res);
            batch = b;
        }
        let min_key = keys.key_at(0).to_vec();
        let max_key = keys.key_at(keys.len() - 1).to_vec();
        let live_bytes = exec_batch_memory_bytes(&batch)
            .saturating_add(keys.memory_bytes())
            .saturating_add(min_key.capacity())
            .saturating_add(max_key.capacity())
            .saturating_add(size_of::<MemSpineRun>())
            .saturating_add(batch_reservation_overhead(
                batch.num_columns(),
                batch.weights.is_some(),
            ));
        res.resize(live_bytes)?;
        let reservation = Arc::new(res);
        let batch = retain_shared_batch_reservation(batch, Arc::clone(&reservation))?;
        let key_weight_bound = mem_run_key_weight_bound(&batch, has_split_pieces);
        Ok(Arc::new(MemSpineRun {
            batch,
            keys: Arc::new(keys),
            min_key,
            max_key,
            mem_bytes: live_bytes,
            has_split_pieces,
            key_weight_bound,
            reservation,
        }))
    }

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

    /// Upper bound on the absolute combined weight of any single key in this run (the largest
    /// row `|weight|`, or the total `|weight|` if overflow-split pieces share a key). O(1).
    #[inline]
    pub fn key_weight_bound(&self) -> u128 {
        self.key_weight_bound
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

    /// Upper bound on the absolute combined weight of any single key within this run. O(1).
    ///
    /// Both in-memory and on-disk runs (including reopened `.spine` files) carry persisted
    /// exact per-key weight bounds.
    #[inline]
    pub(crate) fn key_weight_bound(&self) -> u128 {
        match self {
            SpineRun::InMemory(r) => r.key_weight_bound(),
            SpineRun::OnDisk(r) => r.key_weight_bound(),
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
                owner: Arc::clone(&r.reservation),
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
    /// Total `MemoryManager` bytes reserved by this spine (in-memory runs + disk run metadata +
    /// snapshot run-list charge).
    pub(crate) total_reserved_bytes: usize,
}

/// Run vector behind a [`SpineRunList`], co-owning the memory charge for its own allocation.
///
/// The charge lives inside the shared allocation so it is released only when the last
/// [`SpineRunList`] alias (the live spine, any [`SpineSnapshot`], or retired resources) drops,
/// never while an older snapshot still holds the list.
#[derive(Debug, Default)]
pub struct SpineRuns {
    runs: Vec<SpineRun>,
    charge: Option<MemoryReservation>,
}

impl SpineRuns {
    /// Wrap `runs` together with the reservation charged for their allocation.
    pub(crate) fn charged(runs: Vec<SpineRun>, charge: MemoryReservation) -> Self {
        Self {
            runs,
            charge: Some(charge),
        }
    }

    /// Bind `charge` to this list, releasing any previously bound charge. Allocation-free.
    pub(crate) fn set_charge(&mut self, charge: MemoryReservation) {
        self.charge = Some(charge);
    }

    /// Bytes charged for this list's allocation (0 when uncharged).
    pub fn charged_bytes(&self) -> usize {
        self.charge.as_ref().map_or(0, MemoryReservation::reserved)
    }
}

impl From<Vec<SpineRun>> for SpineRuns {
    fn from(runs: Vec<SpineRun>) -> Self {
        Self { runs, charge: None }
    }
}

impl std::ops::Deref for SpineRuns {
    type Target = Vec<SpineRun>;

    #[inline]
    fn deref(&self) -> &Vec<SpineRun> {
        &self.runs
    }
}

impl std::ops::DerefMut for SpineRuns {
    #[inline]
    fn deref_mut(&mut self) -> &mut Vec<SpineRun> {
        &mut self.runs
    }
}

/// Shared immutable run list behind a [`SpineSnapshot`].
///
/// A `Vec` rather than a slice so a uniquely owned buffer sized and charged before WAL
/// submission can be filled in place at Stage 3 (via [`Arc::get_mut`]) without any allocation,
/// even when the final run count is only known at publication time.
pub type SpineRunList = Arc<SpineRuns>;

/// Conversion into a [`SpineRunList`] for [`SpineSnapshot::from_runs`].
pub trait IntoSpineRunList {
    fn into_spine_run_list(self) -> SpineRunList;
}

impl IntoSpineRunList for SpineRunList {
    #[inline]
    fn into_spine_run_list(self) -> SpineRunList {
        self
    }
}

impl IntoSpineRunList for Vec<SpineRun> {
    #[inline]
    fn into_spine_run_list(self) -> SpineRunList {
        Arc::new(SpineRuns::from(self))
    }
}

/// Constant-time cloneable, lock-free immutable snapshot of a [`ColumnarSpine`] (or a
/// consolidated, potentially spill-backed delta).
#[derive(Debug, Clone)]
pub struct SpineSnapshot {
    schema: SchemaRef,
    runs: SpineRunList,
    memory: Arc<MemoryManager>,
    target_batch_size: usize,
}

impl SpineSnapshot {
    /// Construct an empty snapshot carrying zero runs.
    pub fn empty(schema: SchemaRef, memory: Arc<MemoryManager>, target_batch_size: usize) -> Self {
        Self {
            schema,
            runs: Arc::new(SpineRuns::default()),
            memory,
            target_batch_size: target_batch_size.max(1),
        }
    }

    /// Construct a snapshot directly over an immutable list of runs.
    pub fn from_runs(
        schema: SchemaRef,
        runs: impl IntoSpineRunList,
        memory: Arc<MemoryManager>,
        target_batch_size: usize,
    ) -> Self {
        Self {
            schema,
            runs: runs.into_spine_run_list(),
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

    /// Total `MemoryManager` bytes reserved by this snapshot's run list and runs (in-memory runs
    /// plus on-disk reader metadata).
    pub(crate) fn total_reserved_bytes(&self) -> usize {
        let mut total = self.runs.charged_bytes();
        for run in self.runs.iter() {
            total = total.saturating_add(match run {
                SpineRun::InMemory(m) => m.mem_bytes(),
                SpineRun::OnDisk(r) => r.reserved_metadata_bytes(),
            });
        }
        total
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
            runs: Arc::new(SpineRuns::from(combined)),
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
        let kind = if query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        let res = self
            .memory
            .reserve_with_kind("spine_scan_cursor", kind, query_account);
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
        let res =
            self.memory
                .reserve_with_kind("spine_prefix_cursor", ReservationKind::Spine, None);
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
                    let Some(mut b_idx) = reader.seek_block(full_key)? else {
                        continue;
                    };
                    let block_count = reader.block_count();
                    while b_idx < block_count {
                        if reader.block_min_key_gt(b_idx, full_key) {
                            break;
                        }
                        let decoded = reader.read_block_reserved(
                            b_idx,
                            self.memory.reserve_with_kind(
                                "spine_point_get",
                                ReservationKind::Spine,
                                None,
                            ),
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

    /// Construct a reusable sorted-key weight prober that caches decoded disk blocks across
    /// consecutive sorted probes (converting N point reads into one forward block sweep).
    pub(crate) fn weight_probe(&self) -> SpineWeightProbe {
        let runs = self
            .runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(|run| match run {
                SpineRun::InMemory(mem) => WeightProbeRun::InMemory {
                    run: Arc::clone(mem),
                    pos: 0,
                },
                SpineRun::OnDisk(reader) => WeightProbeRun::OnDisk {
                    reader: Arc::clone(reader),
                    cached_block_idx: None,
                    cached_block: None,
                },
            })
            .collect();
        SpineWeightProbe {
            runs,
            memory: Arc::clone(&self.memory),
        }
    }

    /// Construct a reusable seekable prefix cursor for repeated sorted prefix lookups (e.g.
    /// `SpineGroupByOp` `MIN`/`MAX` and `state_spine` lookups) without allocating a fresh
    /// `MergeCursor` per group.
    pub(crate) fn reusable_prefix_cursor(&self, batch_size: usize) -> Result<SpinePrefixCursor> {
        let non_empty: Vec<&SpineRun> = self.runs.iter().filter(|r| !r.is_empty()).collect();
        if non_empty.is_empty() {
            return Ok(SpinePrefixCursor::Empty);
        }
        if non_empty.len() == 1
            && let SpineRun::InMemory(mem) = non_empty[0]
            && !mem.has_split_pieces
        {
            return Ok(SpinePrefixCursor::SingleMem {
                run: Arc::clone(mem),
            });
        }
        let sources: Vec<MergeRunSource> = non_empty
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res = self.memory.reserve_with_kind(
            "spine_reusable_prefix_cursor",
            ReservationKind::Spine,
            None,
        );
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpinePrefixCursor::Merge(Box::new(cursor)))
    }

    /// Return the very first consolidated row with `weight > 0` under `prefix` (in key order),
    /// retaining its batch ownership until the caller drops it (`F-003`).
    ///
    /// Used by `SpineGroupByOp` for retraction-safe O(log B) `MIN`/`MAX` queries.
    pub fn first_positive_under_prefix(&self, prefix: &[u8]) -> Result<Option<(ExecBatch, usize)>> {
        let cancelled = AtomicBool::new(false);
        let mut iter = self.seek_prefix_iter_with_batch_size(prefix, 16, &cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            if let Some(ws) = eb.weights_slice() {
                for (i, &w) in ws.iter().enumerate() {
                    if w > 0 {
                        return Ok(Some((eb, i)));
                    }
                }
            } else if !eb.is_empty() {
                return Ok(Some((eb, 0)));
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
            memory: Arc::clone(&self.memory),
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
    pub(crate) fn next_payload_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<ExecBatch>> {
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
                *offset += len;
                Ok(Some(batch))
            }
            SpineScanInner::Merge(cursor) => cursor.next_payload_batch(cancelled),
        }
    }
}

/// Streaming iterator over consolidated non-zero `(ExecBatch, OwnedEncodedKeys)` from a [`SpineSnapshot`].
pub struct SpineScanIter<'a> {
    inner: SpineScanInner,
    cancelled: &'a AtomicBool,
}

impl SpineScanIter<'_> {
    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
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
                let (batch, keys) = if *offset == 0 && len == run.batch.num_rows() {
                    (
                        run.batch.clone(),
                        OwnedEncodedKeys::from_arc(
                            Arc::clone(&run.keys),
                            Some(Arc::clone(&run.reservation)),
                        ),
                    )
                } else {
                    let key_bytes = run.keys.slice_memory_bytes(*offset, len);
                    let mut key_res = run.reservation.sibling("spine_scan_keys_slice");
                    key_res.try_grow(key_bytes)?;
                    let sliced = run.keys.slice(*offset, len);
                    key_res.resize(sliced.memory_bytes())?;
                    if !sliced.is_empty() {
                        crate::cdc::codec::note_scan_output_key_built();
                    }
                    (
                        run.batch.slice(*offset, len),
                        OwnedEncodedKeys::with_reservation(sliced, key_res),
                    )
                };
                *offset += len;
                Ok(Some((batch, keys)))
            }
            SpineScanInner::Merge(cursor) => cursor.next_batch(self.cancelled),
        }
    }

    /// Stream the next consolidated payload batch without slicing or copying output keys (`F-013`).
    pub fn next_payload_batch(&mut self) -> Result<Option<ExecBatch>> {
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
                *offset += len;
                Ok(Some(batch))
            }
            SpineScanInner::Merge(cursor) => cursor.next_payload_batch(self.cancelled),
        }
    }
}

/// Streaming iterator emitting the exact `[offset, offset + limit)` positive-weight window of a
/// [`SpineSnapshot`] (counting multiplicities toward `offset` and `limit`).
pub struct SpinePositiveRangeIter<'a> {
    inner: SpineScanIter<'a>,
    memory: Arc<MemoryManager>,
    skip_remaining: u128,
    take_remaining: u128,
}

impl SpinePositiveRangeIter<'_> {
    fn collect_positive_indices(&mut self, eb: &ExecBatch) -> (Vec<u32>, Vec<i64>) {
        let n = eb.num_rows();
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
        (indices, out_weights)
    }

    fn materialize_positive_batch(
        &self,
        eb: ExecBatch,
        indices: &[u32],
        out_weights: Vec<i64>,
    ) -> Result<ExecBatch> {
        let n = eb.num_rows();
        if indices.len() == n {
            let mut w_res =
                self.memory
                    .reserve_with_kind("spine_range_weights", ReservationKind::Spine, None);
            w_res.try_grow(out_weights.len().saturating_mul(size_of::<i64>()))?;
            let w_arr = Int64Array::from(out_weights);
            w_res.resize(logical_array_bytes(&w_arr))?;
            Ok(ExecBatch::from_derived(
                eb.batch.clone(),
                Some(w_arr),
                &[&eb],
                Some(w_res),
            ))
        } else {
            let sizer = BatchRowSizer::from_exec_batch(&eb);
            let payload_bytes = indices.iter().fold(0usize, |acc, &r| {
                acc.saturating_add(sizer.row_bytes(r as usize))
            });
            let idx_bytes = indices.len().saturating_mul(size_of::<u32>());
            let w_bytes = out_weights.len().saturating_mul(size_of::<i64>());
            let wrapper_bytes = eb
                .batch
                .num_columns()
                .saturating_mul(128)
                .saturating_add(256);
            let peak = payload_bytes
                .saturating_mul(2)
                .saturating_add(idx_bytes)
                .saturating_add(w_bytes)
                .saturating_add(wrapper_bytes);
            let mut batch_res =
                self.memory
                    .reserve_with_kind("spine_range_gather", ReservationKind::Spine, None);
            batch_res.try_grow(peak)?;
            let idx_arr = UInt32Array::from(indices.to_vec());
            let gathered = take_record_batch(&eb.batch, &idx_arr)?;
            let taken_rb = compact_owned_byte_view_record_batch(gathered)?;
            let out_eb = ExecBatch::with_weights(taken_rb, Int64Array::from(out_weights))?;
            batch_res.resize(exec_batch_memory_bytes(&out_eb))?;
            Ok(out_eb.attach_reservation(batch_res))
        }
    }

    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        if self.take_remaining == 0 {
            return Ok(None);
        }
        while let Some((eb, keys)) = self.inner.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            let n = eb.num_rows();
            let (indices, out_weights) = self.collect_positive_indices(&eb);
            if indices.is_empty() {
                if self.take_remaining == 0 {
                    return Ok(None);
                }
                continue;
            }
            let taken_keys = if indices.len() == n {
                keys
            } else {
                let key_bytes = keys.take_memory_bytes(&indices);
                let mut key_res = self.memory.reserve_with_kind(
                    "spine_range_keys_take",
                    ReservationKind::Spine,
                    None,
                );
                key_res.try_grow(key_bytes)?;
                let taken = keys.take(&indices)?;
                key_res.resize(taken.memory_bytes())?;
                if !taken.is_empty() {
                    crate::cdc::codec::note_scan_output_key_built();
                }
                OwnedEncodedKeys::with_reservation(taken, key_res)
            };
            let out_eb = self.materialize_positive_batch(eb, &indices, out_weights)?;
            return Ok(Some((out_eb, taken_keys)));
        }
        Ok(None)
    }

    /// Stream the positive-weight slice without building or copying output keys (`F-013`).
    pub fn next_payload_batch(&mut self) -> Result<Option<ExecBatch>> {
        if self.take_remaining == 0 {
            return Ok(None);
        }
        while let Some(eb) = self.inner.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            let (indices, out_weights) = self.collect_positive_indices(&eb);
            if indices.is_empty() {
                if self.take_remaining == 0 {
                    return Ok(None);
                }
                continue;
            }
            let out_eb = self.materialize_positive_batch(eb, &indices, out_weights)?;
            return Ok(Some(out_eb));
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

/// Forward-sweeping exact weight prober caching the active decoded block per on-disk run so
/// batches of sorted point lookups decode each touched disk block once instead of once per row.
pub(crate) struct SpineWeightProbe {
    runs: Vec<WeightProbeRun>,
    memory: Arc<MemoryManager>,
}

enum WeightProbeRun {
    InMemory {
        run: Arc<MemSpineRun>,
        pos: usize,
    },
    OnDisk {
        reader: Arc<RunFileReader>,
        cached_block_idx: Option<usize>,
        cached_block: Option<Box<DecodedRunBlock>>,
    },
}

impl SpineWeightProbe {
    fn evict_all_disk_blocks(&mut self) {
        for run in &mut self.runs {
            if let WeightProbeRun::OnDisk {
                cached_block_idx,
                cached_block,
                ..
            } = run
            {
                *cached_block = None;
                *cached_block_idx = None;
            }
        }
    }

    fn load_disk_block(
        memory: &Arc<MemoryManager>,
        reader: &RunFileReader,
        block_idx: usize,
    ) -> Result<DecodedRunBlock> {
        reader.read_block_reserved(
            block_idx,
            memory.reserve_with_kind("spine_weight_probe", ReservationKind::Spine, None),
        )
    }

    /// Return the exact consolidated `i128` weight for `full_key` across all runs.
    ///
    /// Optimized for keys probed in non-decreasing order; also handles arbitrary order cleanly.
    pub(crate) fn get_weight(&mut self, full_key: &[u8]) -> Result<i128> {
        let mut total = 0i128;
        let run_count = self.runs.len();
        for idx in 0..run_count {
            match &mut self.runs[idx] {
                WeightProbeRun::InMemory { run, pos } => {
                    if run.batch.is_empty()
                        || full_key < run.min_key.as_slice()
                        || full_key > run.max_key.as_slice()
                    {
                        continue;
                    }
                    let keys = run.keys.as_ref();
                    if *pos > 0 && (*pos >= keys.len() || keys.key_at(*pos) > full_key) {
                        *pos = binary_search_keys(keys, full_key);
                    } else {
                        // Forward galloping search from `*pos` for O(1) amortized sorted lookups.
                        let len = keys.len();
                        if *pos < len && keys.key_at(*pos) < full_key {
                            let mut step = 1usize;
                            let mut hi = (*pos + step).min(len);
                            while hi < len && keys.key_at(hi) < full_key {
                                *pos = hi;
                                step = step.saturating_mul(2);
                                hi = (*pos + step).min(len);
                            }
                            let mut lo = *pos;
                            while lo < hi {
                                let mid = lo + (hi - lo) / 2;
                                if keys.key_at(mid) < full_key {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            *pos = lo;
                        }
                    }
                    let weights = run.batch.weights_slice();
                    let mut scan = *pos;
                    while scan < keys.len() && keys.key_at(scan) == full_key {
                        let w = weights.map_or(1i64, |ws| ws[scan]);
                        total = total.checked_add(i128::from(w)).ok_or_else(|| {
                            Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                        })?;
                        scan += 1;
                    }
                    *pos = scan;
                }
                WeightProbeRun::OnDisk { reader, .. } => {
                    if !reader.may_contain_key(full_key) {
                        continue;
                    }
                    let reader = Arc::clone(reader);
                    let block_count = reader.block_count();
                    let start_block = {
                        let WeightProbeRun::OnDisk {
                            cached_block_idx,
                            cached_block,
                            ..
                        } = &self.runs[idx]
                        else {
                            unreachable!()
                        };
                        if let (Some(c_idx), Some(blk)) = (*cached_block_idx, cached_block.as_ref())
                            && let Some(keys) = blk.keys.as_ref()
                            && !keys.is_empty()
                            && full_key >= keys.key_at(0)
                            && full_key <= keys.key_at(keys.len() - 1)
                        {
                            Some(c_idx)
                        } else {
                            reader.seek_block(full_key)?
                        }
                    };
                    let Some(mut b_idx) = start_block else {
                        continue;
                    };
                    while b_idx < block_count {
                        if reader.block_min_key_gt(b_idx, full_key) {
                            break;
                        }
                        let is_cached = matches!(
                            &self.runs[idx],
                            WeightProbeRun::OnDisk {
                                cached_block_idx: Some(c),
                                cached_block: Some(_),
                                ..
                            } if *c == b_idx
                        );
                        if !is_cached {
                            if let WeightProbeRun::OnDisk {
                                cached_block_idx,
                                cached_block,
                                ..
                            } = &mut self.runs[idx]
                            {
                                *cached_block = None;
                                *cached_block_idx = None;
                            }
                            let decoded = match Self::load_disk_block(&self.memory, &reader, b_idx)
                            {
                                Ok(blk) => blk,
                                Err(Error::MemoryLimitExceeded { .. }) => {
                                    // Under a tight cap, evict other runs' cached blocks and retry.
                                    self.evict_all_disk_blocks();
                                    Self::load_disk_block(&self.memory, &reader, b_idx)?
                                }
                                Err(e) => return Err(e),
                            };
                            if let WeightProbeRun::OnDisk {
                                cached_block_idx,
                                cached_block,
                                ..
                            } = &mut self.runs[idx]
                            {
                                *cached_block_idx = Some(b_idx);
                                *cached_block = Some(Box::new(decoded));
                            }
                        }
                        let WeightProbeRun::OnDisk {
                            cached_block: Some(decoded),
                            ..
                        } = &self.runs[idx]
                        else {
                            unreachable!()
                        };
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
}

/// First consolidated positive-weight row `(batch, row_idx, weight)` returned by a prefix probe,
/// keeping the [`ExecBatch`] owner alive while callers read its columns (`F-003`).
pub(crate) type FirstPositiveHit = (ExecBatch, usize, i64);

/// Reusable seekable prefix cursor over a [`SpineSnapshot`] (avoids allocating a fresh
/// `MergeCursor` per touched group in `SpineGroupByOp`).
pub(crate) enum SpinePrefixCursor {
    Empty,
    SingleMem { run: Arc<MemSpineRun> },
    Merge(Box<MergeCursor>),
}

impl SpinePrefixCursor {
    /// Return `(Option<(batch, row_idx, weight)>, skipped_cancelled_keys)` for the very first
    /// consolidated row with `weight > 0` under `prefix`.
    pub(crate) fn first_positive_under_prefix(
        &mut self,
        prefix: &[u8],
        cancelled: &AtomicBool,
    ) -> Result<(Option<FirstPositiveHit>, u64)> {
        if cancelled.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        match self {
            SpinePrefixCursor::Empty => Ok((None, 0)),
            SpinePrefixCursor::SingleMem { run } => {
                let lo = binary_search_keys(&run.keys, prefix);
                let hi = match prefix_successor(prefix) {
                    Some(succ) => binary_search_keys(&run.keys, &succ),
                    None => run.keys.len(),
                };
                let ws = run.batch.weights_slice();
                for row in lo..hi {
                    let w = ws.map_or(1i64, |s| s[row]);
                    if w > 0 {
                        return Ok((Some((run.batch.clone(), row, w)), 0));
                    }
                }
                Ok((None, 0))
            }
            SpinePrefixCursor::Merge(cursor) => {
                cursor.seek_prefix(prefix)?;
                while let Some(eb) = cursor.next_payload_batch(cancelled)? {
                    if let Some(ws) = eb.weights_slice() {
                        for (i, &w) in ws.iter().enumerate() {
                            if w > 0 {
                                let skipped = cursor.skipped_cancelled_keys();
                                return Ok((Some((eb, i, w)), skipped));
                            }
                        }
                    } else if !eb.is_empty() {
                        let skipped = cursor.skipped_cancelled_keys();
                        return Ok((Some((eb, 0, 1)), skipped));
                    }
                }
                Ok((None, cursor.skipped_cancelled_keys()))
            }
        }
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
    target_batch_size: usize,
    enable_bloom: bool,
    compactions: u64,
    global_compactions: Option<Arc<AtomicU64>>,
    exec_stats: Option<Arc<AtomicExecutionStats>>,
    /// Cancellation token of the owning operation (a materialized view's circuit), polled by
    /// staging, validation, compaction and flush scans. Never set for a standalone spine.
    cancel: Arc<AtomicBool>,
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
            backing,
            target_batch_size: target_batch_size.max(1),
            enable_bloom: true,
            compactions: 0,
            global_compactions,
            exec_stats: None,
            cancel: Arc::new(AtomicBool::new(false)),
        })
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

    /// Upper bound on the absolute logical weight of any key in the published spine: the sum
    /// over runs of [`SpineRun::key_weight_bound`] (a key appears in each consolidated run at
    /// most once, or as overflow-split pieces covered by the run bound). Allocation-free, O(runs).
    pub(crate) fn key_weight_bound(&self) -> u128 {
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
        let mut key_res =
            self.memory
                .reserve_with_kind("spine_key_encode", ReservationKind::Spine, None);
        key_res.try_grow(est.peak_encode_bytes)?;
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        key_res.resize(keys.memory_bytes())?;
        let owned_keys = OwnedEncodedKeys::with_reservation(keys, key_res);
        let build_res =
            self.memory
                .reserve_with_kind("spine_mem_run", ReservationKind::Spine, None);
        self.try_build_mem_run_keyed_with_res(batch, &owned_keys, false, build_res)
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
    pub(crate) fn optimistic_published_run_bound(&self) -> usize {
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
        mut encode_fn: F,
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
        let mut iter = delta.scan_all(&cancelled)?;
        let mut mem_runs: Vec<SpineRun> = Vec::new();
        let mut disk_runs: Vec<SpineRun> = Vec::new();
        let mut staged_mem_bytes = 0usize;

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
            all_staged.clone(),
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
        // `reserve` is relative to `len`, so ask for the shortfall against `len` to guarantee
        // `capacity >= LEVEL_FANOUT`: Tier-1 `apply_optimistic_l0_run` pushes into L0 at Stage 3
        // and relies on this headroom to never reallocate.
        let l0_len = next_levels[0].len();
        next_levels[0].reserve(LEVEL_FANOUT.saturating_sub(l0_len));

        // Pre-build & charge `published_runs` slice so Stage 3 apply is infallible.
        let total_run_count: usize = next_levels.iter().map(Vec::len).sum();
        let mut next_runs_reservation =
            self.memory
                .reserve_with_kind("spine_published_runs", ReservationKind::Spine, None);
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
        let mut next_runs_reservation =
            self.memory
                .reserve_with_kind("spine_published_runs", ReservationKind::Spine, None);
        next_runs_reservation.try_grow(out.len().saturating_mul(size_of::<SpineRun>()))?;
        let next_runs: SpineRunList = Arc::new(SpineRuns::charged(
            next_levels[2].clone(),
            next_runs_reservation,
        ));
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
        Ok(out)
    }

    fn noop_update(&self) -> PreparedSpineUpdate {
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
        let mut next_runs_reservation =
            self.memory
                .reserve_with_kind("spine_published_runs", ReservationKind::Spine, None);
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
            self.memory
                .reserve_with_kind("spine_validate_i64", ReservationKind::Spine, None),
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
        let mut key_res =
            self.memory
                .reserve_with_kind("spine_key_encode", ReservationKind::Spine, None);
        if let Err(err) = key_res.try_grow(est.peak_encode_bytes) {
            return match err {
                Error::MemoryLimitExceeded { .. } => self
                    .spill_oversized_batch(batch, ChunkKeys::Encode(&self.key_spec))
                    .map(|opt| opt.map(SpineRun::OnDisk)),
                other => Err(other),
            };
        }
        let keys = self.key_spec.encode_keys(&batch.batch)?;
        key_res.resize(keys.memory_bytes())?;
        let owned_keys = OwnedEncodedKeys::with_reservation(keys, key_res);

        let build_res =
            self.memory
                .reserve_with_kind("spine_mem_run", ReservationKind::Spine, None);
        match self.try_build_mem_run_keyed_with_res(batch, &owned_keys, true, build_res) {
            Ok(Some(mem_run)) => {
                // Encoded input keys are no longer needed once `mem_run` owns its consolidated keys.
                drop(owned_keys);
                if mem_run.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill() {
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
            Err(Error::MemoryLimitExceeded { .. }) => {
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
        let build_res =
            self.memory
                .reserve_with_kind("spine_mem_run", ReservationKind::Spine, None);
        match self.try_build_mem_run_keyed_with_res(batch, keys, true, build_res) {
            Ok(Some(mem_run)) => {
                if mem_run.mem_bytes <= self.mem_budget_bytes && !self.memory.should_spill() {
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
            Err(Error::MemoryLimitExceeded { .. }) => {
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

/// Key source for chunked staging of an oversized batch.
enum ChunkKeys<'a> {
    /// Caller-encoded keys covering every row of the batch.
    Encoded(&'a EncodedKeys),
    /// Encode each admitted chunk with this spec.
    Encode(&'a SpineKeySpec),
}

#[cfg(test)]
std::thread_local! {
    static TEST_BEFORE_SPINE_SPILL_RETRY_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn set_test_before_spine_spill_retry_hook(hook: Option<Box<dyn FnMut()>>) {
    TEST_BEFORE_SPINE_SPILL_RETRY_HOOK.with(|slot| {
        *slot.borrow_mut() = hook;
    });
}

fn count_byte_view_columns(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .filter(|c| {
            matches!(
                c.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        })
        .count()
}

/// Exact workspace peak for [`build_mem_run_keyed_range`] over `batch[offset..offset + len]`,
/// performing zero heap allocations.
fn estimate_build_mem_run_range_bytes(
    batch: &ExecBatch,
    offset: usize,
    len: usize,
    non_zero_count: usize,
    range_key_payload_bytes: usize,
    max_key_len: usize,
) -> usize {
    let view_cols = count_byte_view_columns(&batch.batch);
    let order_and_picks = non_zero_count.saturating_mul(size_of::<u32>() * 2);
    let out_weights = non_zero_count.saturating_mul(size_of::<i64>());
    let out_keys = range_key_payload_bytes
        .saturating_add(
            non_zero_count
                .saturating_add(1)
                .saturating_mul(size_of::<u32>()),
        )
        .saturating_add(size_of::<EncodedKeys>());
    // `take_record_batch` allocates a temporary 16-byte views buffer per view column before
    // `compact_owned_byte_view_record_batch` replaces it with a packed copy.
    let taken_view_scratch = view_cols.saturating_mul(non_zero_count).saturating_mul(16);
    let detached_payload = batch.exact_detached_peak_bytes(offset, len);
    let min_max_keys = max_key_len.saturating_mul(2);
    order_and_picks
        .saturating_add(out_weights)
        .saturating_add(out_keys)
        .saturating_add(taken_view_scratch)
        .saturating_add(detached_payload)
        .saturating_add(min_max_keys)
        .saturating_add(size_of::<MemSpineRun>())
        .saturating_add(batch_reservation_overhead(batch.num_columns(), true))
}

#[allow(clippy::too_many_arguments)]
fn build_mem_run_keyed_range(
    schema: &SchemaRef,
    batch: &ExecBatch,
    offset: usize,
    len: usize,
    keys: &EncodedKeys,
    keys_offset: usize,
    allow_split_pieces: bool,
    mut res: MemoryReservation,
) -> Result<Option<Arc<MemSpineRun>>> {
    if len == 0 {
        return Ok(None);
    }
    let weights = batch.weights_slice();
    let non_zero_count = match weights {
        Some(ws) => ws[offset..offset + len].iter().filter(|&&w| w != 0).count(),
        None => len,
    };
    if non_zero_count == 0 {
        return Ok(None);
    }

    let range_key_payload_bytes = (keys.offsets[keys_offset + len] as usize)
        .saturating_sub(keys.offsets[keys_offset] as usize);
    let mut max_key_len = 0usize;
    for i in 0..len {
        let klen = (keys.offsets[keys_offset + i + 1] as usize)
            .saturating_sub(keys.offsets[keys_offset + i] as usize);
        if klen > max_key_len {
            max_key_len = klen;
        }
    }
    let est_sort_scratch = estimate_build_mem_run_range_bytes(
        batch,
        offset,
        len,
        non_zero_count,
        range_key_payload_bytes,
        max_key_len,
    );

    res.resize(est_sort_scratch)?;

    let mut order: Vec<u32> = Vec::with_capacity(non_zero_count);
    for local in 0..len {
        if weights.is_none_or(|ws| ws[offset + local] != 0) {
            order.push(local as u32);
        }
    }
    order.sort_unstable_by(|&a, &b| {
        keys.key_at(keys_offset + a as usize)
            .cmp(keys.key_at(keys_offset + b as usize))
            .then_with(|| a.cmp(&b))
    });

    let mut picks: Vec<u32> = Vec::with_capacity(order.len());
    let mut out_weights: Vec<i64> = Vec::with_capacity(order.len());
    let mut out_keys = EncodedKeys::with_capacity(order.len(), range_key_payload_bytes);
    let mut has_split_pieces = false;

    let mut i = 0usize;
    while i < order.len() {
        let rep_local = order[i] as usize;
        let rep_batch_idx = offset + rep_local;
        let k = keys.key_at(keys_offset + rep_local);
        let mut acc = i128::from(weights.map_or(1i64, |ws| ws[rep_batch_idx]));
        let mut j = i + 1;
        while j < order.len() && keys.key_at(keys_offset + order[j] as usize) == k {
            let w = weights.map_or(1i64, |ws| ws[offset + order[j] as usize]);
            acc = acc.checked_add(i128::from(w)).ok_or_else(|| {
                Error::SqlExec("Z-set weight overflow while consolidating spine run".into())
            })?;
            j += 1;
        }
        if acc != 0 {
            if let Ok(w) = i64::try_from(acc) {
                picks.push(rep_batch_idx as u32);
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
                    picks.push(rep_batch_idx as u32);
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

    drop(order);
    let rb = if schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(schema), picks.len())?
    } else {
        let idx_arr = UInt32Array::from(picks);
        let taken = take_record_batch(&batch.batch, &idx_arr)?;
        compact_owned_byte_view_record_batch(taken)?
    };
    let out_eb = ExecBatch::with_weights(rb, Int64Array::from(out_weights))?;
    MemSpineRun::new_charged(out_eb, out_keys, has_split_pieces, res).map(Some)
}

/// Sum of [`SpineRun::key_weight_bound`] over `runs` (saturating). Allocation-free.
pub(crate) fn runs_key_weight_bound(runs: &[SpineRun]) -> u128 {
    runs.iter()
        .fold(0u128, |acc, r| acc.saturating_add(r.key_weight_bound()))
}

impl ColumnarSpine {
    /// Upper bound on the distinct Bloom keys in `runs`, used to size a replacement run's
    /// filter. Many rows sharing one join/sort prefix need only one filter entry, so sizing by
    /// row count would demand filter memory far beyond what pruning can use.
    fn bloom_key_bound(&self, runs: &[SpineRun]) -> usize {
        runs.iter()
            .map(|run| match run {
                SpineRun::InMemory(m) => self.mem_run_bloom_keys(m),
                SpineRun::OnDisk(r) => {
                    let rows = usize::try_from(r.row_count()).unwrap_or(usize::MAX);
                    r.distinct_prefix_count()
                        .map_or(rows, |d| usize::try_from(d).unwrap_or(usize::MAX))
                }
            })
            .fold(0, usize::saturating_add)
    }

    /// Distinct Bloom keys in a sorted in-memory run (its row count when Bloom is off or a key
    /// does not decode under the extractor).
    fn mem_run_bloom_keys(&self, run: &MemSpineRun) -> usize {
        let rows = run.row_count();
        if !self.enable_bloom {
            return rows;
        }
        let extractor = self.key_spec.bloom_extractor();
        let keys = run.keys.as_ref();
        let mut prev: Option<&[u8]> = None;
        let mut distinct = 0usize;
        for i in 0..keys.len() {
            let Ok(prefix) = extractor.extract_prefix(keys.key_at(i)) else {
                return rows;
            };
            if prev != Some(prefix) {
                distinct += 1;
                prev = Some(prefix);
            }
        }
        distinct
    }

    fn max_disk_block_bytes(&self) -> usize {
        (self.memory.limit_bytes() / 32).clamp(64 * 1024, 256 * 1024)
    }

    fn write_single_mem_run_to_disk(
        &self,
        mem_run: Arc<MemSpineRun>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = self.mem_run_bloom_keys(&mem_run);
        opts.bloom_extractor = self.key_spec.bloom_extractor();
        let mut writer = self.backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory
                .reserve_with_kind("spine_disk_run_meta", ReservationKind::Spine, None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }
        let n = mem_run.row_count();
        let max_block = self.max_disk_block_bytes();
        let sizer = BatchRowSizer::from_exec_batch(&mem_run.batch);
        let mut off = 0usize;
        while off < n {
            let mut len = 0usize;
            let mut acc_bytes = 0usize;
            while off + len < n && len < self.target_batch_size {
                let r = off + len;
                let rb = sizer
                    .row_bytes(r)
                    .saturating_add(mem_run.keys.key_at(r).len())
                    .saturating_add(size_of::<u32>());
                if len > 0 && acc_bytes.saturating_add(rb) > max_block {
                    break;
                }
                acc_bytes = acc_bytes.saturating_add(rb);
                len += 1;
            }
            if off == 0 && len == n {
                writer.append_bounded_opt(&mem_run.batch, Some(mem_run.keys.as_ref()), None)?;
            } else {
                let mut slice_res = self.memory.reserve_with_kind(
                    "spine_disk_block_slice",
                    ReservationKind::Spine,
                    None,
                );
                let key_slice_bytes = mem_run.keys.slice_memory_bytes(off, len);
                let sub_compact_bound = mem_run.batch.exact_detached_peak_bytes(off, len);
                slice_res.try_grow(key_slice_bytes.saturating_add(sub_compact_bound))?;
                let sub_batch = mem_run.batch.slice(off, len).compact_sparse_views()?;
                let sub_keys = mem_run.keys.slice(off, len);
                writer.append_bounded_opt(&sub_batch, Some(&sub_keys), None)?;
            }
            off += len;
        }
        drop(mem_run);
        let reader = writer.finish_with_sync(None, false)?;
        Ok((reader.row_count() > 0).then_some(reader))
    }

    /// Stage an oversized batch in admitted chunks, spilling each chunk, and merge the results.
    ///
    /// Pre-admits exact per-range encoding and consolidation workspace BEFORE slicing or encoding
    /// any rows; a refused single-row chunk returns `Err(MemoryLimitExceeded)` immediately with
    /// zero allocations (`F-008`).
    fn spill_oversized_batch(
        &self,
        batch: &ExecBatch,
        keys: ChunkKeys<'_>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        #[cfg(test)]
        TEST_BEFORE_SPINE_SPILL_RETRY_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook();
            }
        });
        let total = batch.num_rows();
        if total == 0 {
            return Ok(None);
        }
        let mut chunk_runs: Vec<SpineRun> = Vec::new();
        let mut offset = 0usize;
        let sizer = BatchRowSizer::from_exec_batch(batch);
        let weights = batch.weights_slice();

        while offset < total {
            let avail_budget = (self.memory.available_bytes() / 4).max(1);
            let (mut len, _) = sizer.next_chunk(offset, self.target_batch_size, avail_budget);
            len = len.max(1);
            let mem_run = loop {
                let non_zero_count = match weights {
                    Some(ws) => ws[offset..offset + len].iter().filter(|&&w| w != 0).count(),
                    None => len,
                };
                if non_zero_count == 0 {
                    break None;
                }
                match keys {
                    ChunkKeys::Encoded(all_keys) => {
                        let range_key_payload_bytes = (all_keys.offsets[offset + len] as usize)
                            .saturating_sub(all_keys.offsets[offset] as usize);
                        let mut max_key_len = 0usize;
                        for i in 0..len {
                            let klen = (all_keys.offsets[offset + i + 1] as usize)
                                .saturating_sub(all_keys.offsets[offset + i] as usize);
                            if klen > max_key_len {
                                max_key_len = klen;
                            }
                        }
                        let need = estimate_build_mem_run_range_bytes(
                            batch,
                            offset,
                            len,
                            non_zero_count,
                            range_key_payload_bytes,
                            max_key_len,
                        );
                        let mut build_res = self.memory.reserve_with_kind(
                            "spine_oversized_chunk",
                            ReservationKind::Spine,
                            None,
                        );
                        if let Err(err) = build_res.try_grow(need) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) && len > 1 {
                                len = (len / 2).max(1);
                                continue;
                            }
                            return Err(err);
                        }
                        match build_mem_run_keyed_range(
                            &self.schema,
                            batch,
                            offset,
                            len,
                            all_keys,
                            offset,
                            true,
                            build_res,
                        ) {
                            Ok(opt) => break opt,
                            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                                len = (len / 2).max(1);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    ChunkKeys::Encode(spec) => {
                        let key_est =
                            spec.estimate_encoded_keys_bytes(&batch.batch, offset, len)?;
                        let range_key_payload_bytes = key_est
                            .packed_bytes
                            .saturating_sub(size_of::<EncodedKeys>())
                            .saturating_sub(len.saturating_add(1).saturating_mul(size_of::<u32>()));
                        let build_est = estimate_build_mem_run_range_bytes(
                            batch,
                            offset,
                            len,
                            non_zero_count,
                            range_key_payload_bytes,
                            range_key_payload_bytes,
                        );
                        let total_peak = key_est
                            .peak_encode_bytes
                            .max(key_est.packed_bytes.saturating_add(build_est));
                        let mut chunk_res = self.memory.reserve_with_kind(
                            "spine_oversized_chunk",
                            ReservationKind::Spine,
                            None,
                        );
                        if let Err(err) = chunk_res.try_grow(total_peak) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) && len > 1 {
                                len = (len / 2).max(1);
                                continue;
                            }
                            // Hard refusal for a single row: return immediately with ZERO allocations.
                            return Err(err);
                        }
                        let sub_keys = spec.encode_keys_range(&batch.batch, offset, len)?;
                        let sub_key_bytes = sub_keys.memory_bytes();
                        let sub_key_res =
                            chunk_res.try_split_off(sub_key_bytes, "spine_oversized_chunk_keys");
                        let owned_sub_keys =
                            OwnedEncodedKeys::with_reservation(sub_keys, sub_key_res);
                        match build_mem_run_keyed_range(
                            &self.schema,
                            batch,
                            offset,
                            len,
                            &owned_sub_keys,
                            0,
                            true,
                            chunk_res,
                        ) {
                            Ok(opt) => break opt,
                            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                                len = (len / 2).max(1);
                            }
                            Err(e) => return Err(e),
                        }
                    }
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
        let cancelled = Arc::clone(&self.cancel);
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: true,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("spine_l0_compact_merge", ReservationKind::Spine, None),
        )?;

        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut weights: Vec<i64> = Vec::new();
        let mut out_keys = EncodedKeys::new();
        let mut acc_res =
            self.memory
                .reserve_with_kind("spine_l1_mem_run", ReservationKind::Spine, None);
        let mut has_split_pieces = false;
        let mut last_key: Option<Vec<u8>> = None;

        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            if eb.is_empty() {
                continue;
            }
            // Zero-copy stage `eb` transactionally and absorb into `acc_res`.
            let (staged, pressure) = match StagedBatch::prepare(
                eb,
                &acc_res,
                acc_res.reserved(),
                Some(self.mem_budget_bytes),
            )? {
                PrepareStage::Ready { staged, pressure } => (staged, pressure),
                PrepareStage::NeedCapacity { needed, .. } => {
                    return Err(Error::MemoryLimitExceeded {
                        requested: acc_res.reserved().saturating_add(needed),
                        limit: self.mem_budget_bytes.min(self.memory.limit_bytes()),
                    });
                }
            };
            let (staged_eb, _) = staged.absorb_into(&mut acc_res);
            if pressure == MemoryPressure::ShouldSpill {
                return Err(Error::MemoryLimitExceeded {
                    requested: self.memory.used_bytes(),
                    limit: self.memory.spill_trigger_bytes(),
                });
            }
            let key_bytes = keys.memory_bytes();
            if acc_res.reserved().saturating_add(key_bytes) > self.mem_budget_bytes {
                return Err(Error::MemoryLimitExceeded {
                    requested: acc_res.reserved().saturating_add(key_bytes),
                    limit: self.mem_budget_bytes,
                });
            }
            let key_pressure = acc_res.try_grow(key_bytes)?;
            if key_pressure == MemoryPressure::ShouldSpill {
                return Err(Error::MemoryLimitExceeded {
                    requested: self.memory.used_bytes(),
                    limit: self.memory.spill_trigger_bytes(),
                });
            }
            for row in 0..keys.len() {
                let k = keys.key_at(row);
                let prev_eq = if row == 0 {
                    last_key.as_deref() == Some(k)
                } else {
                    keys.key_at(row - 1) == k
                };
                if prev_eq {
                    has_split_pieces = true;
                }
                out_keys.push_key(k)?;
            }
            if !keys.is_empty() {
                last_key = Some(keys.key_at(keys.len() - 1).to_vec());
            }
            drop(keys);
            if let Some(ws) = staged_eb.weights_slice() {
                weights.extend_from_slice(ws);
            } else {
                weights.extend(std::iter::repeat_n(1i64, staged_eb.num_rows()));
            }
            batches.push(staged_eb.batch);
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
            let batches_bytes = batches.iter().fold(0usize, |acc, rb| {
                acc.saturating_add(crate::exec::spill::record_batch_memory_bytes(rb))
            });
            let mut concat_res =
                self.memory
                    .reserve_with_kind("spine_l1_concat", ReservationKind::Spine, None);
            concat_res.try_grow(batches_bytes)?;
            let concat = arrow_select::concat::concat_batches(&self.schema, &batches)?;
            let compacted = compact_owned_byte_view_record_batch(concat)?;
            drop(batches);
            acc_res.shrink(batches_bytes);
            acc_res.absorb(&mut concat_res);
            compacted
        };

        let out_eb = ExecBatch::with_weights(combined, Int64Array::from(weights))?;
        MemSpineRun::new_charged(out_eb, out_keys, has_split_pieces, acc_res).map(Some)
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
        self.published_runs = Arc::new(SpineRuns::default());
        self.total_mem_bytes = 0;
        self.compact_runs_to_disk_inner(all_runs, false, split_overflow_pieces)
    }

    pub(crate) fn compact_runs_to_disk(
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
        let cancelled = Arc::clone(&self.cancel);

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
        let est_keys = self.bloom_key_bound(&runs);
        let sources: Vec<MergeRunSource> = runs.iter().map(SpineRun::to_merge_source).collect();
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("spine_disk_compact_merge", ReservationKind::Spine, None),
        )?;

        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = est_keys;
        opts.bloom_extractor = self.key_spec.bloom_extractor();

        let mut writer = self.backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory
                .reserve_with_kind("spine_disk_run_meta", ReservationKind::Spine, None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }

        let max_block = self.max_disk_block_bytes();
        let max_read_block: usize = runs
            .iter()
            .filter_map(|r| match r {
                SpineRun::OnDisk(reader) => Some(reader.max_retained_block_read_bytes()),
                SpineRun::InMemory(_) => None,
            })
            .max()
            .unwrap_or(0);
        // Protect the next disk-block refill for the whole pass: output batches and writer
        // scratch may take every free byte, but the refill borrows from this workspace and
        // returns it when the block is consumed. A pass whose refill cannot be funded up front
        // must not start.
        let mut refill_workspace = SpillWorkspace::new(
            &self
                .memory
                .reserve_with_kind("spine_merge_refill", ReservationKind::Spine, None),
            "spine_merge_refill",
        );
        if !refill_workspace.ensure(max_read_block)? {
            return Err(Error::MemoryLimitExceeded {
                requested: self.memory.used_bytes().saturating_add(max_read_block),
                limit: self.memory.limit_bytes(),
            });
        }
        let _scope = crate::exec::spill::workspace::admission_scope("spine", "merge");
        loop {
            let step = refill_workspace.drain_for(MERGE_REFILL_LABELS, || {
                // Refill any exhausted run block BEFORE sizing writer headroom so the
                // positional read never overlaps with `write_headroom` or the prior output.
                cursor.load_pending_run(cancelled)?;
                let avail = self.memory.available_bytes();
                let batch_cap = (avail / 4).min(max_block).max(1);
                let mut write_headroom = self.memory.reserve_with_kind(
                    "spine_write_headroom",
                    ReservationKind::Spine,
                    None,
                );
                // Optional: a larger output batch and its encoding scratch. The writer and
                // the cursor fall back to smaller units when it is refused.
                let _ =
                    write_headroom.try_grow_optional(batch_cap.saturating_mul(2).min(avail / 3));
                cursor.set_output_limit(batch_cap.saturating_mul(2).min(avail / 3).max(1));
                let Some((batch, keys)) = cursor.next_batch(cancelled)? else {
                    return Ok(false);
                };
                writer.with_workspace(&mut write_headroom, |w| {
                    w.append_bounded_opt(&batch, Some(&keys), None)
                })?;
                Ok::<_, Error>(true)
            })?;
            if !step {
                break;
            }
        }
        drop(refill_workspace);
        drop(cursor);
        drop(runs);
        let reader = writer.finish_with_sync(None, sync_data)?;
        Ok((reader.row_count() > 0).then_some(reader))
    }
}

/// Reservations a spine merge pass may fund from its protected workspace: the next disk-block
/// refill and the mandatory part of an output batch (its wrappers, first row and final
/// assembly). Optional output growth never borrows (see `MergeCursor`), so the refill stays
/// covered whenever it is not itself held.
const MERGE_REFILL_LABELS: &[&str] = &["merge_disk_block", "merge_spine_output"];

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
    fn oversized_owned_fixed_width_batch_stages_in_detached_admitted_chunks() {
        const CAP: usize = 256 * 1024;
        const ROWS: i64 = 40_000;
        const KEYS: i64 = 1_000;
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(CAP, 0.75));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        // Owned Int64 payload and weight buffers of 320 KB each: far above the cap, while
        // every row is only a few dozen bytes of workspace.
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(
                (0..ROWS).map(|i| i % KEYS),
            ))],
        )
        .unwrap();
        let batch = ExecBatch::with_weights(
            rb,
            Int64Array::from_iter_values((0..ROWS).map(|i| if i % 2 == 0 { 2 } else { -1 })),
        )
        .unwrap();
        assert!(exec_batch_memory_bytes(&batch) > CAP);

        // A zero-copy one-row slice still reports the whole shared buffers; a detached one
        // reports only its own row, so a one-row workspace fits.
        assert!(exec_batch_memory_bytes(&batch.slice(0, 1)) > CAP);
        let one_row = batch.detach_rows(0, 1).unwrap();
        assert!(exec_batch_memory_bytes(&one_row) < 1024);
        let one_keys = SpineKeySpec::FullRow.encode_keys(&one_row.batch).unwrap();
        assert!(
            build_mem_run_keyed_range(
                &schema,
                &one_row,
                0,
                one_row.num_rows(),
                &one_keys,
                0,
                false,
                mem.reserve("test_one_row", None),
            )
            .unwrap()
            .is_some()
        );
        // Key encoding of the whole batch is refused before any keys are allocated.
        assert!(matches!(
            ColumnarSpine::build_standalone_fullrow_mem_run(&schema, &mem, &batch),
            Err(Error::MemoryLimitExceeded { .. })
        ));

        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            16 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            1024,
            None,
        )
        .unwrap();
        spine.insert_delta(&batch).unwrap();
        assert!(mem.peak_bytes() <= CAP);

        let cancelled = AtomicBool::new(false);
        let mut iter = spine.snapshot().scan_all(&cancelled).unwrap();
        let mut got = Vec::new();
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            let ks = eb
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ws = eb.weights_slice().unwrap();
            got.extend((0..eb.num_rows()).map(|i| (ks.value(i), ws[i])));
        }
        // Each key appears 40 times, alternating +2 / -1 by row parity (keys keep parity).
        let want: Vec<(i64, i64)> = (0..KEYS)
            .map(|k| (k, if k % 2 == 0 { 80 } else { -40 }))
            .collect();
        assert_eq!(got, want);
        assert!(mem.peak_bytes() <= CAP);
    }

    /// Probe 1(c)(v) / 2(d)(iv): a wide `BinaryView` row among short rows whose singleton
    /// chunk is refused fails with `MemoryLimitExceeded` without allocating after the retry
    /// starts, leaves the spine unchanged, and returns memory to the baseline.
    #[test]
    fn oversized_spine_singleton_refusal_allocates_nothing_and_leaves_spine_unchanged() {
        use std::cell::RefCell;
        use std::rc::Rc;

        const CAP: usize = 1024 * 1024;
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(CAP, 0.75));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "b",
            ArrowDataType::BinaryView,
            false,
        )]));
        let mut builder = BinaryViewBuilder::new();
        let wide = vec![0u8; 48 * 1024];
        builder.append_value(&wide);
        for i in 0..8u8 {
            builder.append_value([i]);
        }
        let batch = ExecBatch::new(
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(builder.finish())]).unwrap(),
        );
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            16 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            1024,
            None,
        )
        .unwrap();
        // Leave less headroom than the wide row's key encoding needs.
        let mut held = mem.reserve("competing", None);
        held.try_grow(CAP - 32 * 1024).unwrap();
        let baseline = mem.used_bytes();

        let scope: Rc<RefCell<Option<crate::test_alloc::AllocScope>>> = Rc::default();
        let hook_scope = Rc::clone(&scope);
        set_test_before_spine_spill_retry_hook(Some(Box::new(move || {
            *hook_scope.borrow_mut() = Some(crate::test_alloc::AllocScope::start());
        })));
        let refused = spine.insert_delta(&batch);
        let metrics = scope
            .borrow()
            .as_ref()
            .map(crate::test_alloc::AllocScope::snapshot);
        scope.borrow_mut().take();
        set_test_before_spine_spill_retry_hook(None);

        assert!(
            matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
            "{refused:?}"
        );
        let metrics = metrics.expect("the oversized retry path must run");
        assert_eq!(metrics.alloc_count, 0, "{metrics:?}");
        assert_eq!(mem.used_bytes(), baseline);
        assert!(spine.snapshot().is_physically_empty());
        assert_eq!(spill.active_file_count(), 0);

        drop(held);
        spine.insert_delta(&batch).unwrap();
        assert!(!spine.snapshot().is_physically_empty());
        drop(spine);
        assert_eq!(mem.used_bytes(), 0);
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
        )
        .unwrap();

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
        )
        .unwrap();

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
            )
            .unwrap();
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
            let (eb, idx) = snap.first_positive_under_prefix(&p1).unwrap().unwrap();
            let v = eb
                .batch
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
            let (eb2, idx2) = snap2.first_positive_under_prefix(&p1).unwrap().unwrap();
            let v2 = eb2
                .batch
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
        )
        .unwrap();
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

    fn mem_spine(mem: &Arc<MemoryManager>, spill: &Arc<SpillManager>) -> ColumnarSpine {
        ColumnarSpine::new(
            kv_schema(),
            SpineKeySpec::FullRow,
            1024 * 1024,
            Arc::clone(mem),
            SpineBacking::ephemeral(Arc::clone(spill)),
            64,
            None,
        )
        .unwrap()
    }

    fn in_memory_run_bytes(snap: &SpineSnapshot) -> usize {
        snap.runs()
            .iter()
            .map(|r| match r {
                SpineRun::InMemory(m) => m.mem_bytes(),
                SpineRun::OnDisk(_) => panic!("expected in-memory runs only"),
            })
            .sum()
    }

    #[test]
    fn multi_run_cursor_keeps_run_charges_until_dropped_after_spine_retirement() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = mem_spine(&mem, &spill);
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
            .unwrap();
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 2)]))
            .unwrap();
        let snap = spine.snapshot();
        assert_eq!(snap.run_count(), 2);
        let run_bytes = in_memory_run_bytes(&snap);
        assert!(run_bytes > 0);

        let mut cursor = snap
            .owned_scan_cursor(mem.reserve("test_scan", None))
            .unwrap();
        // Retire every other owner of the runs: the snapshot, the live spine, its run list.
        drop((snap, spine));
        assert!(
            mem.used_bytes() >= run_bytes,
            "retired runs read by a live cursor must stay charged: used {} < runs {run_bytes}",
            mem.used_bytes()
        );

        let cancelled = AtomicBool::new(false);
        let eb = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
        assert_eq!(eb.weights_slice().unwrap(), &[1, 2]);
        assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
        drop(eb);
        drop(cursor);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn single_run_batch_alias_keeps_run_charge_until_alias_dropped() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = mem_spine(&mem, &spill);
        spine
            .insert_delta(&make_kv_batch(
                &schema,
                &[(Some(1), Some("one"), 1), (Some(2), Some("two"), 3)],
            ))
            .unwrap();
        let snap = spine.snapshot();
        assert_eq!(snap.run_count(), 1);
        let run_bytes = in_memory_run_bytes(&snap);

        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let (alias, _) = iter.next_batch().unwrap().unwrap();
        assert!(matches!(iter.inner, SpineScanInner::SingleMem { .. }));
        drop(iter);
        drop((snap, spine));
        // Only the run's own charge remains: it is co-owned by the escaped batch buffers.
        assert_eq!(mem.used_bytes(), run_bytes);
        assert_eq!(alias.weights_slice().unwrap(), &[1, 3]);

        let slice = alias.slice(1, 1);
        drop(alias);
        assert_eq!(mem.used_bytes(), run_bytes, "slices also keep the charge");
        drop(slice);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn old_snapshot_keeps_run_list_charge_across_republish() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = mem_spine(&mem, &spill);
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
            .unwrap();
        let old = spine.snapshot();
        let list_charge = old.runs.charged_bytes();
        assert!(list_charge > 0, "published run list must be charged");
        let run_bytes = in_memory_run_bytes(&old);

        // Republish twice (retiring the old list from the spine), then drop the spine.
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
            .unwrap();
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(3), Some("three"), 1)]))
            .unwrap();
        drop(spine);
        assert_eq!(mem.used_bytes(), run_bytes + list_charge);
        assert_eq!(drain_kv(&old), vec![(Some(1), Some("one".into()), 1)]);

        drop(old);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn hot_prefix_compaction_degrades_bloom_instead_of_failing_under_cap() {
        const CAP: usize = 1024 * 1024;
        const BATCH: i64 = 4096;
        const BATCHES: i64 = 96;
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(CAP, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", ArrowDataType::Int64, false),
            Field::new("val", ArrowDataType::Int64, false),
        ]));
        let asc = SortKeyDir {
            asc: true,
            nulls_first: false,
        };
        // One Bloom prefix (`grp`) shared by every row; rows stay distinct via the tiebreaker.
        let key_spec = SpineKeySpec::SortPrefix {
            prefix_cols: vec![(0, asc)],
            prefix_types: vec![DataType::Int64],
            append_row_tiebreaker: true,
        };
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            key_spec,
            64 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            1024,
            None,
        )
        .unwrap();
        for b in 0..BATCHES {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(
                        7,
                        BATCH as usize,
                    ))),
                    Arc::new(Int64Array::from_iter_values(b * BATCH..(b + 1) * BATCH)),
                ],
            )
            .unwrap();
            let eb = ExecBatch::with_weights(
                rb,
                Int64Array::from_iter_values(std::iter::repeat_n(1, BATCH as usize)),
            )
            .unwrap();
            spine.insert_delta(&eb).unwrap();
        }
        assert!(mem.peak_bytes() <= CAP);

        let snap = spine.snapshot();
        let disk: Vec<&Arc<RunFileReader>> = snap
            .runs()
            .iter()
            .filter_map(|r| match r {
                SpineRun::OnDisk(d) => Some(d),
                SpineRun::InMemory(_) => None,
            })
            .collect();
        assert!(!disk.is_empty());
        // Filters are sized by the single distinct prefix, not the row count.
        for r in &disk {
            assert!(r.bloom_block_count().is_some_and(|b| b <= 2));
        }

        let mut p7 = Vec::new();
        encode_value(&Value::Int64(7), &mut p7);
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.seek_prefix_iter(&p7, &cancelled).unwrap();
        let mut vals = Vec::new();
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            let vs = eb
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(eb.weights_slice().unwrap().iter().all(|&w| w == 1));
            vals.extend(vs.values().iter().copied());
        }
        drop(iter);
        assert_eq!(vals, (0..BATCH * BATCHES).collect::<Vec<_>>());

        let mut p8 = Vec::new();
        encode_value(&Value::Int64(8), &mut p8);
        let mut iter = snap.seek_prefix_iter(&p8, &cancelled).unwrap();
        assert!(iter.next_batch().unwrap().is_none());
        drop(iter);
        drop(snap);
        drop(spine);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn compact_runs_to_mem_chained_has_no_nested_allocation_2x_leak() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            512 * 1024, // Keep compacted runs in RAM across repeated L0 -> L1 compactions.
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            256,
            None,
        )
        .unwrap();
        let payload = "P".repeat(256);
        for round in 0..10i64 {
            let rows: Vec<(Option<i64>, Option<&str>, i64)> = (0..8)
                .map(|j| (Some(round * 8 + j), Some(payload.as_str()), 1))
                .collect();
            spine.insert_delta(&make_kv_batch(&schema, &rows)).unwrap();
        }
        let snap = spine.snapshot();
        let mem_runs: Vec<Arc<MemSpineRun>> = snap
            .runs()
            .iter()
            .filter_map(|r| match r {
                SpineRun::InMemory(m) => Some(Arc::clone(m)),
                SpineRun::OnDisk(_) => None,
            })
            .collect();
        let mem_bytes: usize = mem_runs.iter().map(|m| m.mem_bytes()).sum();
        assert!(mem_bytes > 0);
        // Drop the spine and snapshot (`SpineRuns` handle Vec reservation) while keeping every
        // compacted `MemSpineRun`: each run must be charged to the exact byte (no 2x leak).
        drop(snap);
        drop(spine);
        assert_eq!(mem.used_bytes(), mem_bytes);
        assert_eq!(mem.spine_used_bytes(), mem_bytes);
        drop(mem_runs);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mem.spine_used_bytes(), 0);
    }

    #[test]
    fn zero_col_mem_spine_run_retains_charge_until_dropped() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
        let schema = Arc::new(Schema::empty());
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            256 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        )
        .unwrap();
        let rb = crate::exec::batch::zero_col_record_batch(Arc::clone(&schema), 4).unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, 1, 1, 1])).unwrap();
        spine.insert_delta(&eb).unwrap();
        let snap = spine.snapshot();
        assert!(mem.spine_used_bytes() > 0);
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let (out_eb, out_keys) = iter.next_batch().unwrap().unwrap();
        drop(iter);
        drop(snap);
        drop(spine);
        // Even with 0 columns and the spine retired, the returned alias keeps the charge alive.
        assert!(mem.spine_used_bytes() > 0);
        drop(out_keys);
        assert!(mem.spine_used_bytes() > 0);
        drop(out_eb);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mem.spine_used_bytes(), 0);
    }

    #[test]
    fn f020_wide_weight_intermediate_splits_match_i128_oracle() {
        use crate::exec::AtomicExecutionStats;
        use crate::exec::spill::merge::reduce_sorted_runs;

        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
        let schema = kv_schema();
        let cancelled = AtomicBool::new(false);

        // Helper writing one single-key weighted disk run.
        let write_disk_run = |w: i64| -> Arc<RunFileReader> {
            let eb = make_kv_batch(&schema, &[(Some(42), Some("hot"), w)]);
            let keys = SpineKeySpec::FullRow.encode_keys(&eb.batch).unwrap();
            let opts = RunWriteOptions::sorted(Vec::new(), true);
            let sid = spill.alloc_spine_id();
            let mut writer = RunFileWriter::create_spine(
                &spill,
                sid,
                1,
                Arc::clone(&schema),
                opts,
                mem.reserve("f020_disk_run", None),
            )
            .unwrap();
            writer.append_block(&eb, Some(&keys), None).unwrap();
            writer.finish_with_sync(None, false).unwrap()
        };

        // Case 1: Fan-in 2 reduction over [i64::MAX, +1, -1] (SpineConsolidate & ZSetConsolidate).
        // Intermediate merge of [i64::MAX, +1] must split rather than fail; final merge with -1
        // yields exact i64::MAX matching the i128 oracle.
        for mode in [
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            MergeMode::ZSetConsolidate,
        ] {
            let runs = vec![
                write_disk_run(i64::MAX),
                write_disk_run(1),
                write_disk_run(-1),
            ];
            let stats = AtomicExecutionStats::default();
            let reduced = reduce_sorted_runs(
                runs,
                &schema,
                &[],
                mode,
                2,
                16,
                1,
                &mem,
                &spill,
                &stats,
                &cancelled,
            )
            .unwrap();
            assert!(reduced.len() <= 2);
            let sources: Vec<MergeRunSource> =
                reduced.into_iter().map(MergeRunSource::OnDisk).collect();
            let mut cursor = MergeCursor::new(
                Arc::clone(&schema),
                sources,
                mode,
                16,
                mem.reserve("f020_final", None),
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
                let ws = eb.weights_slice().unwrap();
                for &w in ws {
                    out.push(w);
                }
            }
            assert_eq!(
                out,
                vec![i64::MAX],
                "mode {mode:?} diverged from i128 oracle"
            );
        }

        // Case 2: Checked spine preparation where `old = -1` and multi-run delta sums to
        // `i64::MAX + 1` (exact i128 net = `i64::MAX`).
        {
            let mut spine = ColumnarSpine::new(
                Arc::clone(&schema),
                SpineKeySpec::FullRow,
                4 * 1024 * 1024,
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                64,
                None,
            )
            .unwrap();
            spine
                .insert_delta(&make_kv_batch(&schema, &[(Some(42), Some("hot"), -1)]))
                .unwrap();
            let delta_runs = vec![
                SpineRun::OnDisk(write_disk_run(i64::MAX)),
                SpineRun::OnDisk(write_disk_run(1)),
            ];
            let upd = spine
                .prepare_from_staged_runs_inner(delta_runs, true)
                .unwrap();
            let _ = spine.apply_prepared(upd);
            let rows = drain_kv(&spine.snapshot());
            assert_eq!(rows, vec![(Some(42), Some("hot".to_string()), i64::MAX)]);
        }

        // Case 3: 4-insert L0 -> L1 RAM compaction producing split pieces (`i64::MAX + 1`),
        // followed by `-1` cancelling back to exact `i64::MAX`.
        {
            let mut spine = ColumnarSpine::new(
                Arc::clone(&schema),
                SpineKeySpec::FullRow,
                4 * 1024 * 1024,
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                64,
                None,
            )
            .unwrap();
            // Insert 4 L0 runs via `prepare_from_staged_runs_inner(..., false)` so L0 hits
            // `LEVEL_FANOUT = 4` and compacts into L1 RAM with split pieces for key 42.
            for (k, w) in [
                (42i64, i64::MAX),
                (42i64, 1i64),
                (99i64, 5i64),
                (100i64, 7i64),
            ] {
                let eb = make_kv_batch(&schema, &[(Some(k), Some("v"), w)]);
                let keys = SpineKeySpec::FullRow.encode_keys(&eb.batch).unwrap();
                let run = spine
                    .stage_incoming_keyed_batch(&eb, &keys)
                    .unwrap()
                    .unwrap();
                let upd = spine
                    .prepare_from_staged_runs_inner(vec![run], false)
                    .unwrap();
                let _ = spine.apply_prepared(upd);
            }
            assert!(
                spine.stats().compactions >= 1,
                "expected L0->L1 RAM compaction on 4th insert"
            );
            // Verify L1 RAM run tracked `has_split_pieces` and `get_exact_weight` returns i64::MAX + 1.
            let probe_eb = make_kv_batch(&schema, &[(Some(42), Some("v"), 1)]);
            let probe_keys = SpineKeySpec::FullRow.encode_keys(&probe_eb.batch).unwrap();
            assert_eq!(
                spine
                    .snapshot()
                    .get_exact_weight(probe_keys.key_at(0))
                    .unwrap(),
                i128::from(i64::MAX) + 1
            );
            // Now cancel by `-1` -> final validated net weight is exact `i64::MAX`.
            spine
                .insert_delta(&make_kv_batch(&schema, &[(Some(42), Some("v"), -1)]))
                .unwrap();
            let rows = drain_kv(&spine.snapshot());
            assert_eq!(
                rows,
                vec![
                    (Some(42), Some("v".to_string()), i64::MAX),
                    (Some(99), Some("v".to_string()), 5),
                    (Some(100), Some("v".to_string()), 7),
                ]
            );
        }

        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn f021_sort_prefix_injectivity_enforced() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("b", ArrowDataType::Int64, false),
        ]));

        // Partial prefix without row tiebreaker is non-injective and MUST be rejected.
        let partial = SpineKeySpec::SortPrefix {
            prefix_cols: vec![(0, SortKeyDir::asc())],
            prefix_types: vec![DataType::Int64],
            append_row_tiebreaker: false,
        };
        assert!(matches!(
            ColumnarSpine::new(
                Arc::clone(&schema),
                partial,
                64 * 1024,
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                64,
                None,
            ),
            Err(Error::InvalidSchema(_))
        ));

        // Duplicate column covering only col 0 without row tiebreaker must ALSO be rejected.
        let dup_partial = SpineKeySpec::SortPrefix {
            prefix_cols: vec![
                (0, SortKeyDir::asc()),
                (
                    0,
                    SortKeyDir {
                        asc: false,
                        nulls_first: false,
                    },
                ),
            ],
            prefix_types: vec![DataType::Int64, DataType::Int64],
            append_row_tiebreaker: false,
        };
        assert!(matches!(
            ColumnarSpine::new(
                Arc::clone(&schema),
                dup_partial,
                64 * 1024,
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                64,
                None,
            ),
            Err(Error::InvalidSchema(_))
        ));

        // Full-coverage prefix without row tiebreaker IS injective and MUST be accepted.
        let full_cov = SpineKeySpec::SortPrefix {
            prefix_cols: vec![
                (0, SortKeyDir::asc()),
                (
                    1,
                    SortKeyDir {
                        asc: false,
                        nulls_first: false,
                    },
                ),
            ],
            prefix_types: vec![DataType::Int64, DataType::Int64],
            append_row_tiebreaker: false,
        };
        let spine = ColumnarSpine::new(
            Arc::clone(&schema),
            full_cov,
            64 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        );
        assert!(spine.is_ok());
    }
}
