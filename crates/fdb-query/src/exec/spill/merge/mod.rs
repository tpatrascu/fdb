//! Reusable k-way streaming `MergeCursor` over any mix of in-memory sorted runs and
//! on-disk `.run` / `.spine` files, supporting both `RawSort` (OLAP) and `ZSetConsolidate`
//! (DBSP / `Distinct`) modes plus `O(log B)` `seek` and multi-pass fan-in reduction.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::SchemaRef;
use arrow_select::interleave::interleave;

use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::block::EncodedKeys;
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{
    MemoryManager, MemoryReservation, OwnedEncodedKeys, exec_batch_memory_bytes,
    record_batch_memory_bytes,
};
use crate::exec::spill::run_file::{
    DecodedRunBlock, RUN_FIXED_BYTES, RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir,
    spill_gather_row_bytes, spill_schema_bytes, spill_write_row_headroom,
};
use crate::exec::spill::workspace::{SpillWorkspace, admission_scope};
use crate::exec::stop;
use crate::index::key::{
    TAG_NON_NULL, TAG_NULL, encode_ordered_bytes, encode_value, prefix_successor,
};
use crate::sql::types::ColumnReader;
use crate::types::{DataType, Value};

/// Full-scan filter for certified expired blocks. Callers must also filter
/// individual rows of mixed blocks using the identical key predicate.
pub(crate) type BlockSkip = Arc<dyn Fn(&[u8], &[u8]) -> Result<bool> + Send + Sync>;

const RAW_GATHER_ROW_OVERHEAD: usize = 64;

/// Merging semantics of [`MergeCursor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMode {
    /// Emit every row in sorted encoded-key order (OLAP external sort, window, SMJ).
    RawSort,
    /// Sum `i64` weights of equal payloads within each encoded key (`checked_add`), dropping
    /// entries whose net weight is zero. Emit survivors in first-seen order within each key.
    /// Replay oversized prefix groups in bounded windows.
    ZSetConsolidate,
    /// Spine-only full-row-key consolidation: equal encoded keys guarantee identical payloads.
    /// Sums weights in checked `i128`, discards zero totals, and either checks `i64` fit at the
    /// logical output boundary (`split_overflow_pieces = false`) or splits intermediate sums
    /// outside `i64` into signed `i64` pieces (`split_overflow_pieces = true`) so later
    /// consolidation with remaining runs preserves cancellation.
    SpineConsolidate { split_overflow_pieces: bool },
}

/// One sorted input stream fed into [`MergeCursor`].
#[derive(Debug, Clone)]
pub enum MergeRunSource {
    InMemory {
        batch: ExecBatch,
        keys: EncodedKeys,
    },
    InMemoryShared {
        batch: ExecBatch,
        keys: Arc<EncodedKeys>,
        /// Charge for the shared `batch`/`keys`, held by the cursor so the bytes stay charged
        /// while it reads them even if their original owner (a spine run) is retired.
        owner: Arc<MemoryReservation>,
    },
    OnDisk(Arc<RunFileReader>),
}

struct ZSetGroup {
    key: Box<[u8]>,
    _key_memory: MemoryReservation,
    next_window_start: Option<usize>,
    window: Option<ZSetWindow>,
    rewind: bool,
}

struct ZSetWindow {
    /// Reversed after reduction so rows can be popped in first-seen order.
    rows: Vec<ZSetRow>,
    memory: MemoryReservation,
}

struct ZSetRow {
    batch: RecordBatch,
    weight: i128,
    /// Compact representative and its share of future output gathering.
    bytes: usize,
}

struct ZSetCandidates {
    index: HashMap<Box<[u8]>, usize>,
    window: ZSetWindow,
}

impl ZSetCandidates {
    fn finish(self) -> Result<ZSetWindow> {
        let Self { index, mut window } = self;
        drop(index);
        window.memory.resize(window.rows.iter().fold(
            window.rows.capacity().saturating_mul(size_of::<ZSetRow>()),
            |bytes, row| bytes.saturating_add(row.bytes),
        ))?;
        window.rows.reverse();
        Ok(window)
    }
}

struct PendingSpineKey {
    key: Box<[u8]>,
    rep_batch: RecordBatch,
    acc: i128,
    sum_complete: bool,
    memory: MemoryReservation,
}

/// Streaming k-way merge cursor over in-memory and on-disk sorted runs.
pub struct MergeCursor {
    schema: SchemaRef,
    mode: MergeMode,
    target_batch_size: usize,
    runs: Vec<RunCursor>,
    heap: RunMinHeap,
    reservation: MemoryReservation,
    bound_reservation: MemoryReservation,
    pending_run: Option<usize>,
    output_limit: usize,
    workspace: Option<SpillWorkspace>,
    /// Whether any input run carries explicit Z-set weights (`weights = Some`).
    preserve_weights: bool,
    /// Intermediate `reduce_sorted_runs` passes split overflowed `ZSetConsolidate` weights into
    /// signed `i64` pieces so later passes preserve cancellation.
    split_zset_overflow: bool,
    /// Optional exclusive upper key bound (e.g., `prefix_successor(prefix)`).
    upper_bound: Option<Box<[u8]>>,
    zset_group: Option<Box<ZSetGroup>>,
    spine_pending: Option<Box<PendingSpineKey>>,
    /// Number of cancelled keys (net weight 0) skipped in `SpineConsolidate` since creation/seek.
    skipped_cancelled_keys: u64,
    /// Largest block a run keeps after a prefix lookup leaves it. Zero for other scans.
    park_bytes: usize,
    #[cfg(test)]
    test_before_raw_gather_hook: Option<Box<dyn FnMut() + Send>>,
}

impl MergeCursor {
    pub(crate) fn run_overhead_bytes(run_count: usize) -> usize {
        run_count.saturating_mul(size_of::<RunCursor>() + size_of::<usize>())
    }

    pub fn new(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::new_filtered(schema, sources, mode, target_batch_size, None, reservation)
    }

    pub(crate) fn new_filtered(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        skip: Option<BlockSkip>,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::new_bounded(
            schema,
            sources,
            mode,
            target_batch_size,
            None,
            None,
            None,
            skip,
            reservation,
        )
    }

    /// Fund a raw sort consumer before loading its first head. The refill and first
    /// output remain protected across pulls.
    pub(crate) fn new_raw_disk(
        schema: SchemaRef,
        readers: &[Arc<RunFileReader>],
        target_batch_size: usize,
        reservation: MemoryReservation,
        granted: Option<SpillWorkspace>,
    ) -> Result<Self> {
        let _scope = admission_scope("merge", "raw_open");
        let budget = MergePassBudget::for_readers(readers);
        let mut workspace =
            granted.unwrap_or_else(|| SpillWorkspace::new(&reservation, "merge_raw_workspace"));
        let required = budget.required(&schema, false, false);
        if !workspace.ensure(required)? {
            return Err(merge_refusal(&reservation, required));
        }
        let mut cursor = workspace.drain_for(MERGE_PASS_LABELS, || {
            let sources = readers
                .iter()
                .cloned()
                .map(MergeRunSource::OnDisk)
                .collect();
            Self::new(
                schema,
                sources,
                MergeMode::RawSort,
                target_batch_size,
                reservation,
            )
        })?;
        cursor.workspace = Some(workspace);
        Ok(cursor)
    }

    /// Construct a merge cursor pre-seeked to `prefix` with exclusive upper bound
    /// `prefix_successor(prefix)` so disk blocks outside the prefix are never decoded.
    pub fn new_for_prefix(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        prefix: &[u8],
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let upper = prefix_successor(prefix).map(Vec::into_boxed_slice);
        Self::new_bounded(
            schema,
            sources,
            mode,
            target_batch_size,
            Some(prefix),
            upper,
            Some(prefix),
            None,
            reservation,
        )
    }

    /// Construct a merge cursor pre-positioned to the half-open interval `[lo, hi)` (inclusive
    /// `lo`, optional exclusive `hi`) without decoding block 0 when `lo` skips earlier blocks.
    ///
    /// Pass `bloom_prefix = Some(pfx)` only when the entire `[lo, hi)` range lies within an exact,
    /// descriptor-compatible prefix `pfx`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_range(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let upper = hi.map(|h| h.to_vec().into_boxed_slice());
        Self::new_bounded(
            schema,
            sources,
            mode,
            target_batch_size,
            Some(lo),
            upper,
            bloom_prefix,
            None,
            reservation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_bounded(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        initial_seek: Option<&[u8]>,
        upper_bound: Option<Box<[u8]>>,
        bloom_prefix: Option<&[u8]>,
        skip: Option<BlockSkip>,
        mut reservation: MemoryReservation,
    ) -> Result<Self> {
        let target_batch_size = target_batch_size.max(1);
        let preserve_weights = matches!(
            mode,
            MergeMode::ZSetConsolidate | MergeMode::SpineConsolidate { .. }
        ) || sources.iter().any(|s| match s {
            MergeRunSource::InMemory { batch, .. }
            | MergeRunSource::InMemoryShared { batch, .. } => batch.weights.is_some(),
            MergeRunSource::OnDisk(r) => r.has_weights(),
        });

        let run_count = sources.len();
        let mut source_memory = reservation.sibling("merge_sources");
        source_memory.try_grow(
            sources
                .capacity()
                .saturating_mul(size_of::<MergeRunSource>()),
        )?;
        let bound_bytes = upper_bound.as_ref().map_or(0, |b| b.len());
        let mut bound_reservation = reservation.sibling("merge_upper_bound");
        bound_reservation.try_grow(bound_bytes)?;
        reservation.try_grow(Self::run_overhead_bytes(run_count))?;
        let mut runs = Vec::with_capacity(run_count);
        let mut heap = RunMinHeap::with_capacity(run_count);
        for (run_idx, src) in sources.into_iter().enumerate() {
            let cur = RunCursor::from_source(
                src,
                initial_seek,
                upper_bound.as_deref(),
                bloom_prefix,
                skip.clone(),
                &reservation,
            )?;
            let active = cur.has_active_row(upper_bound.as_deref());
            runs.push(cur);
            if active {
                heap.push(run_idx, &runs);
            }
        }

        Ok(Self {
            schema,
            mode,
            target_batch_size,
            runs,
            heap,
            reservation,
            bound_reservation,
            pending_run: None,
            output_limit: usize::MAX,
            workspace: None,
            preserve_weights,
            split_zset_overflow: false,
            upper_bound,
            zset_group: None,
            spine_pending: None,
            skipped_cancelled_keys: 0,
            park_bytes: 0,
            #[cfg(test)]
            test_before_raw_gather_hook: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn set_test_before_raw_gather_hook(&mut self, hook: Box<dyn FnMut() + Send>) {
        self.test_before_raw_gather_hook = Some(hook);
    }

    /// Limit output batch memory used during consolidation or raw sorting.
    pub(crate) fn set_output_limit(&mut self, output_limit: usize) {
        self.output_limit = output_limit;
    }

    /// Number of cancelled (zero net weight) keys skipped in `SpineConsolidate` since creation or
    /// the last `seek` / `seek_prefix`.
    #[inline]
    pub(crate) fn skipped_cancelled_keys(&self) -> u64 {
        self.skipped_cancelled_keys
    }

    /// Reposition all input runs to the first entry with `encoded_key >= target_key` (unbounded).
    pub fn seek(&mut self, target_key: &[u8]) -> Result<()> {
        self.upper_bound = None;
        self.bound_reservation.release_all();
        self.zset_group = None;
        self.spine_pending = None;
        self.skipped_cancelled_keys = 0;
        self.seek_runs(target_key, None, false, &mut || Ok(()))
    }

    /// Reposition all input runs to keys starting with `prefix` (`[prefix, prefix_successor(prefix))`).
    pub fn seek_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        let upper = prefix_successor(prefix).map(Vec::into_boxed_slice);
        let new_len = upper.as_ref().map_or(0, |b| b.len());
        // Resize live bound charge in place BEFORE mutating `upper_bound`: if growing fails under
        // a memory cap, both the old `upper_bound` and its exact charge remain intact (F-018).
        self.bound_reservation.resize(new_len)?;
        self.upper_bound = upper;
        self.zset_group = None;
        self.spine_pending = None;
        self.skipped_cancelled_keys = 0;
        self.seek_runs(prefix, Some(prefix), true, &mut || Ok(()))
    }

    /// Reposition all input runs to the half-open key interval `[lo, hi)` (inclusive `lo`,
    /// optional exclusive `hi`). Replaces the charged upper bound transactionally and clears
    /// pending merge groups, split pieces, and heap state.
    pub fn seek_range(&mut self, lo: &[u8], hi: Option<&[u8]>) -> Result<()> {
        let never = AtomicBool::new(false);
        self.seek_range_with_bloom(lo, hi, None, &never)
    }

    /// Reposition all input runs to `[lo, hi)` with an optional descriptor-compatible Bloom
    /// prefix and cancellation polling across runs.
    pub fn seek_range_with_bloom(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        let new_len = hi.map_or(0, <[u8]>::len);
        // Reserve the new upper bound BEFORE allocating or mutating cursor state so an OOM
        // failure leaves the prior upper bound and cursor reservation intact.
        self.bound_reservation.resize(new_len)?;
        self.upper_bound = hi.map(|h| h.to_vec().into_boxed_slice());
        self.zset_group = None;
        self.spine_pending = None;
        self.skipped_cancelled_keys = 0;
        self.seek_runs(lo, bloom_prefix, true, &mut || {
            if cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            Ok(())
        })
    }

    fn clear_position(&mut self) {
        self.heap.clear();
        self.pending_run = None;
        for cur in &mut self.runs {
            if matches!(cur.source, RunCursorSource::OnDisk { .. }) {
                cur.clear_disk_block();
            }
        }
    }

    fn seek_runs(
        &mut self,
        target_key: &[u8],
        bloom_prefix: Option<&[u8]>,
        allow_park: bool,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let result = self.seek_runs_inner(target_key, bloom_prefix, allow_park, check_cancelled);
        if result.is_err() {
            self.clear_position();
        }
        result
    }

    fn seek_runs_inner(
        &mut self,
        target_key: &[u8],
        bloom_prefix: Option<&[u8]>,
        allow_park: bool,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        self.heap.clear();
        self.pending_run = None;
        let upper = self.upper_bound.as_deref();
        // Blocks kept for later lookups use at most about a quarter of the memory that is free
        // without them.
        let park_bytes = if allow_park {
            let kept: usize = self.runs.iter().map(RunCursor::disk_block_bytes).sum();
            let free = self.reservation.available_bytes().saturating_add(kept);
            (free / 4).saturating_sub(kept)
        } else {
            0
        };
        self.park_bytes = park_bytes;
        // Release any loaded disk blocks that will NOT be reused by this seek BEFORE reading
        // replacement blocks so tight memory caps never experience double-block overlap. A run
        // this seek skips keeps its block within `park_bytes`.
        for cur in &mut self.runs {
            let keep = match &cur.source {
                RunCursorSource::InMemory => true,
                RunCursorSource::OnDisk {
                    reader,
                    loaded_block_idx,
                    ..
                } => {
                    if loaded_block_idx.is_none() {
                        false
                    } else if !reader.may_overlap_range(target_key, upper, bloom_prefix) {
                        park_bytes > 0
                    } else {
                        *loaded_block_idx == reader.seek_block(target_key)?
                    }
                }
            };
            if !keep {
                cur.clear_disk_block();
            }
        }
        for run_idx in 0..self.runs.len() {
            check_cancelled()?;
            let res = &self.reservation;
            match self.runs[run_idx].seek(target_key, upper, bloom_prefix, res, park_bytes) {
                // Blocks kept for later lookups never cost a mandatory read its memory.
                Err(error @ Error::MemoryLimitExceeded { .. }) => {
                    let mut released = false;
                    for (idx, cur) in self.runs.iter_mut().enumerate() {
                        let later = idx > run_idx || !cur.has_active_row(upper);
                        if idx != run_idx && later && cur.disk_block_bytes() > 0 {
                            cur.clear_disk_block();
                            released = true;
                        }
                    }
                    if !released {
                        return Err(error);
                    }
                    self.runs[run_idx].seek(target_key, upper, bloom_prefix, res, 0)?;
                }
                sought => sought?,
            }
            if self.runs[run_idx].has_active_row(upper) {
                self.heap.push(run_idx, &self.runs);
            }
        }
        Ok(())
    }

    /// Returns `true` when all runs, pending refills, and buffered groups are drained.
    #[inline]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.heap.is_empty()
            && self.pending_run.is_none()
            && self.zset_group.is_none()
            && self.spine_pending.is_none()
    }

    /// Pull the next merged `(ExecBatch, OwnedEncodedKeys)` batch (up to `target_batch_size` rows),
    /// returning `Ok(None)` when all runs are exhausted.
    ///
    /// The returned [`ExecBatch`] and [`OwnedEncodedKeys`] carry independent [`MemoryReservation`]s
    /// so dropping keys frees key memory immediately and dropping the batch never leaks key charges.
    pub fn next_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        match self.mode {
            MergeMode::RawSort => self.next_batch_raw_keyed(cancelled),
            MergeMode::ZSetConsolidate => self.next_batch_consolidate_keyed(|| {
                if cancelled.load(AtomicOrdering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            }),
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            } => self.next_batch_spine_consolidate_keyed(split_overflow_pieces, || {
                if cancelled.load(AtomicOrdering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            }),
        }
    }

    pub(crate) fn next_raw_batch_headroom(&self) -> Result<usize> {
        let loaded_row = self
            .heap
            .peek()
            .map(|r| self.raw_gather_row_bytes_for(r, self.runs[r].row_idx, false));
        if let Some(run_idx) = self.pending_run
            && let RunCursorSource::OnDisk {
                reader,
                next_block_idx,
                ..
            } = &self.runs[run_idx].source
            && let Some(row_bound) = reader.block_gather_row_bound_at(*next_block_idx)?
        {
            // Either the replacement block or the smallest already loaded head can supply
            // the first output row after the refill.
            let pending_row = row_bound.saturating_add(RAW_GATHER_ROW_OVERHEAD);
            let gather = self
                .raw_gather_metadata_bytes()
                .saturating_add(pending_row.max(loaded_row.unwrap_or_default()));
            return Ok(reader
                .retained_block_headroom_at(*next_block_idx, gather)?
                .unwrap_or(0));
        }
        Ok(loaded_row.map_or(0, |row| {
            self.raw_gather_metadata_bytes().saturating_add(row)
        }))
    }

    pub(crate) fn next_payload_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<ExecBatch>> {
        let _scope = admission_scope("merge", "payload");
        if let Some(workspace) = self.workspace.take() {
            let result = workspace.drain_for(MERGE_PASS_LABELS, || {
                self.next_batch_raw(cancelled, None)
                    .map(|batch| batch.map(|(batch, _)| batch))
            });
            self.workspace = Some(workspace);
            return result;
        }
        match self.mode {
            MergeMode::RawSort => self
                .next_batch_raw(cancelled, None)
                .map(|opt| opt.map(|(b, _)| b)),
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            } => self
                .next_batch_spine_consolidate(split_overflow_pieces, None, || {
                    if cancelled.load(AtomicOrdering::Relaxed) {
                        return Err(Error::Cancelled);
                    }
                    Ok(())
                })
                .map(|opt| opt.map(|(b, _)| b)),
            MergeMode::ZSetConsolidate => self
                .next_batch_consolidate(None, || {
                    if cancelled.load(AtomicOrdering::Relaxed) {
                        return Err(Error::Cancelled);
                    }
                    Ok(())
                })
                .map(|opt| opt.map(|(b, _)| b)),
        }
    }

    fn is_on_disk_block_tail(&self, run_idx: usize) -> bool {
        let cur = &self.runs[run_idx];
        matches!(cur.source, RunCursorSource::OnDisk { .. })
            && cur
                .current_batch
                .as_ref()
                .is_some_and(|b| cur.row_idx + 1 >= b.num_rows())
    }

    /// Advance the root run in place without popping+pushing when it stays within its current block.
    fn advance_heap_top(&mut self) -> bool {
        let run_idx = self.heap.peek().expect("non-empty heap");
        let upper = self.upper_bound.as_deref();
        let cur = &mut self.runs[run_idx];
        cur.row_idx += 1;
        if cur.has_active_row(upper) {
            self.heap.replace_top(&self.runs);
            return false;
        }
        // Exhausted current batch or hit upper bound: pop from heap and handle disk refill.
        self.heap.pop(&self.runs);
        let cur = &mut self.runs[run_idx];
        if let Some(hi) = upper
            && let Some(keys) = &cur.current_keys
            && cur.row_idx < keys.len()
            && keys.key_at(cur.row_idx) >= hi
        {
            if matches!(cur.source, RunCursorSource::OnDisk { .. }) {
                cur.exhaust_disk(self.park_bytes);
            } else {
                cur.row_idx = keys.len();
            }
            return false;
        }
        if matches!(cur.source, RunCursorSource::OnDisk { .. }) {
            if cur.next_disk_block_reaches_bound(upper) {
                cur.exhaust_disk(self.park_bytes);
                return false;
            }
            cur.clear_disk_block();
            self.pending_run = Some(run_idx);
            return true;
        }
        false
    }

    pub(crate) fn load_pending_run(&mut self, cancelled: &AtomicBool) -> Result<()> {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        self.refill_pending_run()
    }

    fn refill_pending_run(&mut self) -> Result<()> {
        if let Some(run_idx) = self.pending_run {
            let upper = self.upper_bound.as_deref();
            self.runs[run_idx].load_next_block(upper, &self.reservation)?;
            if self.runs[run_idx].has_active_row(upper) {
                self.heap.push(run_idx, &self.runs);
            }
            self.pending_run = None;
        }
        Ok(())
    }

    fn next_batch_raw_keyed(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let mut keys = EncodedKeys::new();
        let Some((batch, keys_res)) = self.next_batch_raw(cancelled, Some(&mut keys))? else {
            return Ok(None);
        };
        let owned_keys = match keys_res {
            Some(res) => OwnedEncodedKeys::with_reservation(keys, res),
            None => OwnedEncodedKeys::new(keys),
        };
        Ok(Some((batch, owned_keys)))
    }

    fn next_batch_raw(
        &mut self,
        cancelled: &AtomicBool,
        mut out_keys: Option<&mut EncodedKeys>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        self.load_pending_run(cancelled)?;
        if self.heap.is_empty() {
            return Ok(None);
        }
        let output_limit = if out_keys.is_some() {
            self.output_limit
        } else {
            // A payload consumer can need scratch to write or stage this batch before it
            // releases the Arrow buffers. Size the gather after loading the pending head.
            self.reservation.available_bytes() / 2
        };
        // Keep the blocks referenced by picks AND their reservations alive until gather completes
        // and the raw RecordBatch clones are dropped (F-003).
        let num_runs = self.runs.len();
        let mut output_memory = self.reservation.sibling("merge_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut src_charges: Vec<Arc<MemoryReservation>> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut out_weights: Vec<i64> = Vec::new();

        while picks.len() < self.target_batch_size {
            if picks.len() & 1023 == 0 && cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let Some(r) = self.heap.peek() else {
                break;
            };
            let row = self.runs[r].row_idx;
            let row_bytes = self.raw_gather_row_bytes_for(r, row, out_keys.is_some());
            if !picks.is_empty()
                && output_memory.reserved().saturating_add(row_bytes) > output_limit
            {
                break;
            }
            // Only the first row is mandatory; later rows never borrow protected bytes.
            let grown = if picks.is_empty() {
                output_memory.try_grow(row_bytes)
            } else {
                output_memory.try_grow_optional(row_bytes)
            };
            if let Err(error) = grown {
                if picks.is_empty() {
                    return Err(error);
                }
                break;
            }
            let slot = match active_slot[r] {
                Some(s) => s,
                None => {
                    let eb = self.runs[r]
                        .current_batch
                        .as_ref()
                        .expect("heap item references loaded run batch");
                    let s = batches.len();
                    batches.push(eb.batch.clone());
                    if let Some(res) = &self.runs[r].block_reservation {
                        src_charges.push(Arc::clone(res));
                    }
                    src_charges.extend(eb.owner_reservations());
                    active_slot[r] = Some(s);
                    s
                }
            };
            if self.preserve_weights {
                out_weights.push(self.runs[r].current_weight());
            }
            picks.push((slot, row));
            if let Some(keys) = &mut out_keys {
                keys.push_key(self.runs[r].current_key())?;
            }

            if self.advance_heap_top() {
                // Finish this output before loading the replacement for its exhausted block.
                break;
            }
        }

        if picks.is_empty() {
            return Ok(None);
        }
        #[cfg(test)]
        if let Some(hook) = self.test_before_raw_gather_hook.as_mut() {
            hook();
        }
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let eb = if self.preserve_weights {
            ExecBatch::with_weights(rb, Int64Array::from(out_weights))?
        } else {
            ExecBatch::new(rb)
        };
        drop(picks);
        drop(batches);
        drop(src_charges);
        drop(active_slot);
        let batch_bytes = exec_batch_memory_bytes(&eb);
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
        if out_keys.as_deref().is_some_and(|k| !k.is_empty()) {
            crate::exec::block::note_scan_output_key_built();
        }
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = out_keys
            .is_some()
            .then(|| output_memory.try_split_off(keys_bytes, "merge_output_keys"));
        Ok(Some((eb.attach_reservation(output_memory), keys_res)))
    }

    fn raw_gather_metadata_bytes(&self) -> usize {
        // Admit the wrappers before advancing the cursor, even when grow stops collection early.
        self.schema
            .fields()
            .len()
            .saturating_mul(384)
            .saturating_add(self.runs.len().saturating_mul(64))
            .saturating_add(256)
    }

    fn raw_gather_row_bytes_for(&self, run_idx: usize, row_idx: usize, keyed: bool) -> usize {
        let cur = &self.runs[run_idx];
        let batch = cur
            .current_batch
            .as_ref()
            .expect("heap item references loaded run batch");
        let key_bytes = if keyed {
            cur.current_keys
                .as_ref()
                .expect("heap item references loaded keys")
                .key_at(row_idx)
                .len()
                .saturating_mul(2)
        } else {
            0
        };
        spill_gather_row_bytes(&batch.batch, row_idx)
            .saturating_add(RAW_GATHER_ROW_OVERHEAD)
            .saturating_add(key_bytes)
    }
}

fn add_zset_weight(total: &mut i128, weight: i64) -> Result<()> {
    *total = total.checked_add(i128::from(weight)).ok_or_else(|| {
        Error::SqlExec("Z-set weight overflow during MergeCursor consolidation".into())
    })?;
    Ok(())
}

fn view_selection_scratch(batch: &RecordBatch) -> usize {
    // Arrow interleave creates an index slot for every source view buffer, even for one pick.
    batch
        .columns()
        .iter()
        .map(|column| {
            if let Some(array) = column.as_any().downcast_ref::<StringViewArray>() {
                array.data_buffers().len()
            } else if let Some(array) = column.as_any().downcast_ref::<BinaryViewArray>() {
                array.data_buffers().len()
            } else {
                0
            }
        })
        .max()
        .unwrap_or(0)
        .saturating_mul(size_of::<u32>())
}

/// Interleave rows `(batch_idx, row_idx)` from `batches` into a single compact `RecordBatch`.
pub(in crate::exec::spill) fn gather_interleaved(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    picks: &[(usize, usize)],
) -> Result<RecordBatch> {
    if schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(schema), picks.len());
    }
    let num_cols = schema.fields().len();
    let mut cols = Vec::with_capacity(num_cols);
    let mut col_refs: Vec<&dyn Array> = Vec::with_capacity(batches.len());
    for c in 0..num_cols {
        col_refs.clear();
        for b in batches {
            col_refs.push(b.column(c).as_ref());
        }
        stop::check()?;
        let arr = interleave(&col_refs, picks)?;
        cols.push(arr);
    }
    let rb = RecordBatch::try_new(Arc::clone(schema), cols)?;
    compact_owned_byte_view_record_batch(rb)
}

mod cursor;
use cursor::*;
mod consolidate;
mod reverse;
pub use reverse::*;
mod passes;
pub use passes::*;
#[cfg(test)]
mod tests;
