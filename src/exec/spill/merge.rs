//! Reusable k-way streaming `MergeCursor` over any mix of in-memory sorted runs and
//! on-disk `.run` / `.spine` files, supporting both `RawSort` (OLAP) and `ZSetConsolidate`
//! (DBSP / `Distinct`) modes plus `O(log B)` `seek` and multi-pass fan-in reduction.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use arrow_array::{Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::SchemaRef;
use arrow_select::interleave::interleave;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{
    MemoryManager, MemoryReservation, OwnedEncodedKeys, exec_batch_memory_bytes,
    record_batch_memory_bytes,
};
use crate::exec::spill::run_file::{
    DecodedRunBlock, RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir,
    spill_gather_row_bytes,
};
use crate::index::key::{encode_value, prefix_successor};
use crate::sql::types::ColumnReader;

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

struct RunCursor {
    source: RunCursorSource,
    /// Persistent batch and keys for a RAM run, or the currently loaded disk block.
    current_batch: Option<ExecBatch>,
    current_keys: Option<Arc<EncodedKeys>>,
    /// Current row index within `current_batch`, or the batch length at RAM EOF.
    row_idx: usize,
    /// Also held by the block's Arrow buffers while output assembly references them.
    block_reservation: Option<Arc<MemoryReservation>>,
}

enum RunCursorSource {
    InMemory,
    OnDisk {
        reader: Arc<RunFileReader>,
        next_block_idx: usize,
    },
}

impl RunCursor {
    fn from_source(
        src: MergeRunSource,
        initial_seek: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
        reservation: &MemoryReservation,
    ) -> Result<Self> {
        match src {
            MergeRunSource::InMemory { batch, keys } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RunCursorSource::InMemory,
                        current_batch: None,
                        current_keys: None,
                        row_idx: 0,
                        block_reservation: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "MergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                let row_idx = initial_seek.map_or(0, |target| binary_search_keys(&keys, target));
                Ok(Self {
                    source: RunCursorSource::InMemory,
                    current_batch: Some(batch),
                    current_keys: Some(Arc::new(keys)),
                    row_idx,
                    block_reservation: None,
                })
            }
            MergeRunSource::InMemoryShared { batch, keys, owner } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RunCursorSource::InMemory,
                        current_batch: None,
                        current_keys: None,
                        row_idx: 0,
                        block_reservation: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "MergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                let row_idx = initial_seek.map_or(0, |target| binary_search_keys(&keys, target));
                Ok(Self {
                    source: RunCursorSource::InMemory,
                    current_batch: Some(batch),
                    current_keys: Some(keys),
                    row_idx,
                    block_reservation: Some(owner),
                })
            }
            MergeRunSource::OnDisk(reader) => {
                let mut cur = Self {
                    source: RunCursorSource::OnDisk {
                        reader,
                        next_block_idx: 0,
                    },
                    current_batch: None,
                    current_keys: None,
                    row_idx: 0,
                    block_reservation: None,
                };
                if let Some(target) = initial_seek {
                    cur.seek(target, upper_bound, reservation)?;
                } else {
                    cur.load_next_block(upper_bound, reservation)?;
                }
                Ok(cur)
            }
        }
    }

    #[inline]
    fn heap_item(&self, run_idx: usize, upper_bound: Option<&[u8]>) -> Option<HeapItem> {
        let keys = self.current_keys.as_ref()?;
        if self.row_idx >= keys.len() {
            return None;
        }
        if let Some(hi) = upper_bound
            && keys.key_at(self.row_idx) >= hi
        {
            return None;
        }
        Some(HeapItem {
            keys: Arc::clone(keys),
            run_idx,
            row_idx: self.row_idx,
            _block_reservation: self.block_reservation.clone(),
        })
    }

    #[inline]
    fn current_weight(&self) -> i64 {
        let Some(b) = &self.current_batch else {
            return 0;
        };
        match b.weights_slice() {
            Some(ws) => ws[self.row_idx],
            None => 1,
        }
    }

    fn clear_disk_block(&mut self) {
        self.current_batch = None;
        self.current_keys = None;
        self.block_reservation = None;
        self.row_idx = 0;
    }

    fn exhaust_disk(&mut self) {
        self.clear_disk_block();
        if let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
        } = &mut self.source
        {
            *next_block_idx = reader.block_count();
        }
    }

    fn next_disk_block_reaches_bound(&self, upper_bound: Option<&[u8]>) -> bool {
        let Some(hi) = upper_bound else {
            return false;
        };
        let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
        } = &self.source
        else {
            return false;
        };
        reader.fences_retained()
            && reader
                .index_entries()
                .get(*next_block_idx)
                .is_some_and(|entry| entry.min_key.as_slice() >= hi)
    }

    fn load_next_block(
        &mut self,
        upper_bound: Option<&[u8]>,
        reservation: &MemoryReservation,
    ) -> Result<bool> {
        self.clear_disk_block();
        let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
        } = &mut self.source
        else {
            return Ok(false);
        };

        let idx = *next_block_idx;
        if idx >= reader.block_count() {
            return Ok(false);
        }
        if let Some(hi) = upper_bound
            && reader.fences_retained()
            && reader.index_entries()[idx].min_key.as_slice() >= hi
        {
            *next_block_idx = reader.block_count();
            return Ok(false);
        }
        let DecodedRunBlock {
            batch,
            keys,
            reservation: charge,
        } = reader.read_block_reserved(idx, reservation.sibling("merge_disk_block"))?;
        let keys = keys.ok_or_else(|| Error::SpillCorrupt {
            path: reader.path().to_path_buf(),
            reason: format!("sorted merge block {idx} missing encoded keys"),
        })?;
        let charge = Arc::new(charge);
        self.current_batch = Some(batch.attach_shared_reservation(Arc::clone(&charge), false));
        self.current_keys = Some(Arc::new(keys));
        self.block_reservation = Some(charge);
        *next_block_idx += 1;
        Ok(true)
    }

    /// Position this cursor at the first row whose encoded key is `>= target_key` (and `< upper_bound`).
    fn seek(
        &mut self,
        target_key: &[u8],
        upper_bound: Option<&[u8]>,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        if let Some(hi) = upper_bound
            && target_key >= hi
        {
            match &mut self.source {
                RunCursorSource::InMemory => {
                    if let Some(keys) = &self.current_keys {
                        self.row_idx = keys.len();
                    }
                }
                RunCursorSource::OnDisk { .. } => self.exhaust_disk(),
            }
            return Ok(());
        }
        match &mut self.source {
            RunCursorSource::InMemory => {
                if let Some(keys) = &self.current_keys {
                    self.row_idx = binary_search_keys(keys, target_key);
                }
                Ok(())
            }
            RunCursorSource::OnDisk {
                reader,
                next_block_idx,
            } => {
                if let Some(block_idx) = reader.seek_block(target_key) {
                    *next_block_idx = block_idx;
                    while self.load_next_block(upper_bound, reservation)? {
                        if let Some(keys) = &self.current_keys {
                            let pos = binary_search_keys(keys, target_key);
                            if pos < keys.len() {
                                if let Some(hi) = upper_bound
                                    && keys.key_at(pos) >= hi
                                {
                                    self.exhaust_disk();
                                } else {
                                    self.row_idx = pos;
                                }
                                return Ok(());
                            }
                        }
                    }
                } else {
                    self.exhaust_disk();
                }
                Ok(())
            }
        }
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

/// Min-heap item ordered by `(key, run_idx, row_idx)` for deterministic stability across runs.
struct HeapItem {
    keys: Arc<EncodedKeys>,
    run_idx: usize,
    row_idx: usize,
    _block_reservation: Option<Arc<MemoryReservation>>,
}

impl HeapItem {
    fn key(&self) -> &[u8] {
        self.keys.key_at(self.row_idx)
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem {}

impl Ord for HeapItem {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed for `BinaryHeap` (max-heap -> min-heap).
        other
            .key()
            .cmp(self.key())
            .then_with(|| other.run_idx.cmp(&self.run_idx))
            .then_with(|| other.row_idx.cmp(&self.row_idx))
    }
}

impl PartialOrd for HeapItem {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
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
    weight: i64,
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
    heap: BinaryHeap<HeapItem>,
    reservation: MemoryReservation,
    pending_run: Option<usize>,
    output_limit: usize,
    /// Whether any input run carries explicit Z-set weights (`weights = Some`).
    preserve_weights: bool,
    /// Optional exclusive upper key bound (e.g., `prefix_successor(prefix)`).
    upper_bound: Option<Box<[u8]>>,
    zset_group: Option<Box<ZSetGroup>>,
    spine_pending: Option<Box<PendingSpineKey>>,
}

impl MergeCursor {
    pub(crate) fn run_overhead_bytes(run_count: usize) -> usize {
        run_count.saturating_mul(size_of::<RunCursor>() + size_of::<HeapItem>())
    }

    pub fn new(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::new_bounded(
            schema,
            sources,
            mode,
            target_batch_size,
            None,
            None,
            reservation,
        )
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
            reservation,
        )
    }

    fn new_bounded(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        initial_seek: Option<&[u8]>,
        upper_bound: Option<Box<[u8]>>,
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
        reservation.try_grow(Self::run_overhead_bytes(run_count).saturating_add(bound_bytes))?;
        let mut runs = Vec::with_capacity(run_count);
        let mut heap = BinaryHeap::with_capacity(run_count);
        for (run_idx, src) in sources.into_iter().enumerate() {
            let cur =
                RunCursor::from_source(src, initial_seek, upper_bound.as_deref(), &reservation)?;
            if let Some(item) = cur.heap_item(run_idx, upper_bound.as_deref()) {
                heap.push(item);
            }
            runs.push(cur);
        }

        Ok(Self {
            schema,
            mode,
            target_batch_size,
            runs,
            heap,
            reservation,
            pending_run: None,
            output_limit: usize::MAX,
            preserve_weights,
            upper_bound,
            zset_group: None,
            spine_pending: None,
        })
    }

    /// Limit output batch memory used during consolidation or raw sorting.
    pub(crate) fn set_output_limit(&mut self, output_limit: usize) {
        self.output_limit = output_limit;
    }

    /// Reposition all input runs to the first entry with `encoded_key >= target_key` (unbounded).
    pub fn seek(&mut self, target_key: &[u8]) -> Result<()> {
        self.upper_bound = None;
        self.zset_group = None;
        self.spine_pending = None;
        self.seek_runs(target_key, &mut || Ok(()))
    }

    /// Reposition all input runs to keys starting with `prefix` (`[prefix, prefix_successor(prefix))`).
    pub fn seek_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        let upper = prefix_successor(prefix).map(Vec::into_boxed_slice);
        if let Some(ref b) = upper {
            self.reservation.try_grow(b.len())?;
        }
        self.upper_bound = upper;
        self.zset_group = None;
        self.spine_pending = None;
        self.seek_runs(prefix, &mut || Ok(()))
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
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        self.clear_position();
        let upper = self.upper_bound.as_deref();
        for (run_idx, cur) in self.runs.iter_mut().enumerate() {
            check_cancelled()?;
            cur.seek(target_key, upper, &self.reservation)?;
            if let Some(item) = cur.heap_item(run_idx, upper) {
                self.heap.push(item);
            }
        }
        Ok(())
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
            MergeMode::ZSetConsolidate => self.next_batch_consolidate(|| {
                if cancelled.load(AtomicOrdering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            }),
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            } => self.next_batch_spine_consolidate(split_overflow_pieces, || {
                if cancelled.load(AtomicOrdering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            }),
        }
    }

    pub(crate) fn next_raw_batch_headroom(&self) -> usize {
        let loaded_row = self
            .heap
            .peek()
            .map(|item| self.raw_gather_row_bytes(item, false));
        if let Some(run_idx) = self.pending_run
            && let RunCursorSource::OnDisk {
                reader,
                next_block_idx,
            } = &self.runs[run_idx].source
            && let Some(entry) = reader.index_entries().get(*next_block_idx)
        {
            // Either the replacement block or the smallest already loaded head can supply
            // the first output row after the refill.
            let pending_row = reader
                .block_gather_row_bound(entry)
                .saturating_add(RAW_GATHER_ROW_OVERHEAD);
            let gather = self
                .raw_gather_metadata_bytes()
                .saturating_add(pending_row.max(loaded_row.unwrap_or_default()));
            return reader.retained_block_headroom(entry, gather);
        }
        loaded_row.map_or(0, |row| {
            self.raw_gather_metadata_bytes().saturating_add(row)
        })
    }

    pub(crate) fn next_payload_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<ExecBatch>> {
        match self.mode {
            MergeMode::RawSort => self
                .next_batch_raw(cancelled, None)
                .map(|opt| opt.map(|(b, _)| b)),
            _ => self.next_batch(cancelled).map(|opt| opt.map(|(b, _)| b)),
        }
    }

    fn advance_run(&mut self, run_idx: usize) -> bool {
        let upper = self.upper_bound.as_deref();
        let cur = &mut self.runs[run_idx];
        cur.row_idx += 1;
        if let Some(hi) = upper
            && let Some(keys) = &cur.current_keys
            && cur.row_idx < keys.len()
            && keys.key_at(cur.row_idx) >= hi
        {
            if matches!(cur.source, RunCursorSource::OnDisk { .. }) {
                cur.exhaust_disk();
            } else {
                cur.row_idx = keys.len();
            }
            return false;
        }
        let exhausted_block = matches!(cur.source, RunCursorSource::OnDisk { .. })
            && cur
                .current_batch
                .as_ref()
                .is_none_or(|b| cur.row_idx >= b.num_rows());
        if exhausted_block {
            if cur.next_disk_block_reaches_bound(upper) {
                cur.exhaust_disk();
                return false;
            }
            cur.clear_disk_block();
            self.pending_run = Some(run_idx);
            return true;
        }
        if let Some(item) = cur.heap_item(run_idx, upper) {
            self.heap.push(item);
        }
        false
    }

    fn load_pending_run(&mut self, cancelled: &AtomicBool) -> Result<()> {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        self.refill_pending_run()
    }

    fn refill_pending_run(&mut self) -> Result<()> {
        if let Some(run_idx) = self.pending_run {
            let upper = self.upper_bound.as_deref();
            let cur = &mut self.runs[run_idx];
            cur.load_next_block(upper, &self.reservation)?;
            if let Some(item) = cur.heap_item(run_idx, upper) {
                self.heap.push(item);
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
        // Keep the blocks referenced by picks alive until gather completes.
        let num_runs = self.runs.len();
        let mut output_memory = self.reservation.sibling("merge_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut out_weights: Vec<i64> = Vec::new();

        while picks.len() < self.target_batch_size {
            if picks.len() & 1023 == 0 && cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let Some(item) = self.heap.pop() else {
                break;
            };
            let r = item.run_idx;
            let row = item.row_idx;
            let rb = &self.runs[r]
                .current_batch
                .as_ref()
                .expect("heap item references loaded run batch")
                .batch;
            let row_bytes = self.raw_gather_row_bytes(&item, out_keys.is_some());
            if !picks.is_empty()
                && output_memory.reserved().saturating_add(row_bytes) > output_limit
            {
                self.heap.push(item);
                break;
            }
            if let Err(error) = output_memory.try_grow(row_bytes) {
                self.heap.push(item);
                if picks.is_empty() {
                    return Err(error);
                }
                break;
            }
            let slot = match active_slot[r] {
                Some(s) => s,
                None => {
                    let s = batches.len();
                    batches.push(rb.clone());
                    active_slot[r] = Some(s);
                    s
                }
            };
            if self.preserve_weights {
                out_weights.push(self.runs[r].current_weight());
            }
            picks.push((slot, row));
            if let Some(keys) = &mut out_keys {
                keys.push_key(item.key())?;
            }

            if self.advance_run(r) {
                // Finish this output before loading the replacement for its exhausted block.
                break;
            }
        }

        if picks.is_empty() {
            return Ok(None);
        }
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let eb = if self.preserve_weights {
            ExecBatch::with_weights(rb, Int64Array::from(out_weights))?
        } else {
            ExecBatch::new(rb)
        };
        drop(picks);
        drop(batches);
        drop(active_slot);
        let batch_bytes = exec_batch_memory_bytes(&eb);
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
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

    fn raw_gather_row_bytes(&self, item: &HeapItem, keyed: bool) -> usize {
        let batch = self.runs[item.run_idx]
            .current_batch
            .as_ref()
            .expect("heap item references loaded run batch");
        let key_bytes = if keyed {
            item.key().len().saturating_mul(2)
        } else {
            0
        };
        spill_gather_row_bytes(&batch.batch, item.row_idx)
            .saturating_add(RAW_GATHER_ROW_OVERHEAD)
            .saturating_add(key_bytes)
    }

    fn next_batch_spine_consolidate(
        &mut self,
        split_overflow_pieces: bool,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let result = self.assemble_spine_batch(split_overflow_pieces, &mut check_cancelled);
        if result.is_err() {
            self.spine_pending = None;
            self.clear_position();
        }
        result
    }

    fn assemble_spine_batch(
        &mut self,
        split_overflow_pieces: bool,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        check_cancelled()?;
        if self.spine_pending.is_none() {
            self.refill_pending_run()?;
            if self.heap.is_empty() {
                return Ok(None);
            }
        }
        let mut output_memory = self.reservation.sibling("merge_spine_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut weights: Vec<i64> = Vec::new();
        let mut keys = EncodedKeys::new();

        while batches.len() < self.target_batch_size {
            check_cancelled()?;
            let mut pending = match self.spine_pending.take() {
                Some(pending) => pending,
                None => {
                    if let Err(err) = self.refill_pending_run() {
                        if matches!(err, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                            break;
                        }
                        return Err(err);
                    }
                    let Some(item) = self.heap.peek() else {
                        break;
                    };
                    let emit_row_bytes = self.raw_gather_row_bytes(item, true).saturating_add(256);
                    let key_len = item.key().len();
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(emit_row_bytes)
                            > self.output_limit
                            || keys.bytes.len().saturating_add(key_len) > u32::MAX as usize)
                    {
                        break;
                    }
                    let src_batch = &self.runs[item.run_idx]
                        .current_batch
                        .as_ref()
                        .expect("heap item references loaded run batch")
                        .batch;
                    let gather_bytes = self
                        .raw_gather_metadata_bytes()
                        .saturating_add(emit_row_bytes)
                        .saturating_add(view_selection_scratch(src_batch));
                    let mut key_mem = self.reservation.sibling("merge_spine_key");
                    let admit_bytes = key_len
                        .saturating_add(size_of::<PendingSpineKey>())
                        .saturating_add(gather_bytes);
                    if let Err(err) = key_mem.try_grow(admit_bytes) {
                        if matches!(err, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                            break;
                        }
                        return Err(err);
                    }
                    let rep_batch = gather_interleaved(
                        &self.schema,
                        std::slice::from_ref(src_batch),
                        &[(0, item.row_idx)],
                    )?;
                    let key: Box<[u8]> = item.key().into();
                    let first_w = i128::from(self.runs[item.run_idx].current_weight());
                    let r = self.heap.pop().unwrap().run_idx;
                    self.advance_run(r);
                    let rep_live = key
                        .len()
                        .saturating_add(size_of::<PendingSpineKey>())
                        .saturating_add(record_batch_memory_bytes(&rep_batch))
                        .saturating_add(
                            rep_batch
                                .num_columns()
                                .saturating_mul(size_of::<Arc<dyn Array>>()),
                        );
                    key_mem.resize(rep_live)?;
                    Box::new(PendingSpineKey {
                        key,
                        rep_batch,
                        acc: first_w,
                        sum_complete: false,
                        memory: key_mem,
                    })
                }
            };

            let mut paused_on_mem = false;
            while !pending.sum_complete {
                check_cancelled()?;
                if let Err(err) = self.refill_pending_run() {
                    if matches!(err, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                        paused_on_mem = true;
                        break;
                    }
                    return Err(err);
                }
                let matches = self
                    .heap
                    .peek()
                    .is_some_and(|item| item.key() == pending.key.as_ref());
                if !matches {
                    pending.sum_complete = true;
                    break;
                }
                let item = self.heap.pop().unwrap();
                let w = i128::from(self.runs[item.run_idx].current_weight());
                pending.acc = pending.acc.checked_add(w).ok_or_else(|| {
                    Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                })?;
                let r = item.run_idx;
                drop(item);
                self.advance_run(r);
            }
            if paused_on_mem {
                self.spine_pending = Some(pending);
                break;
            }
            if pending.acc == 0 {
                continue;
            }
            if !split_overflow_pieces {
                let w = i64::try_from(pending.acc).map_err(|_| {
                    Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                })?;
                let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                    .saturating_add(pending.key.len())
                    .saturating_add(64);
                let total_row_bytes = gather_copy_bytes.saturating_add(pending.memory.reserved());
                if !batches.is_empty()
                    && (output_memory.reserved().saturating_add(total_row_bytes)
                        > self.output_limit
                        || keys.bytes.len().saturating_add(pending.key.len()) > u32::MAX as usize)
                {
                    self.spine_pending = Some(pending);
                    break;
                }
                if let Err(err) = output_memory.try_grow(gather_copy_bytes) {
                    if matches!(err, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                        self.spine_pending = Some(pending);
                        break;
                    }
                    return Err(err);
                }
                keys.push_key(&pending.key)?;
                picks.push((batches.len(), 0));
                batches.push(pending.rep_batch);
                weights.push(w);
                output_memory.absorb(&mut pending.memory);
            } else {
                let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                    .saturating_add(pending.key.len())
                    .saturating_add(64);
                while pending.acc != 0 && batches.len() < self.target_batch_size {
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(gather_copy_bytes)
                            > self.output_limit
                            || keys.bytes.len().saturating_add(pending.key.len())
                                > u32::MAX as usize)
                    {
                        break;
                    }
                    if let Err(err) = output_memory.try_grow(gather_copy_bytes) {
                        if matches!(err, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                            break;
                        }
                        return Err(err);
                    }
                    let piece = if pending.acc > i128::from(i64::MAX) {
                        i64::MAX
                    } else if pending.acc < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        pending.acc as i64
                    };
                    pending.acc -= i128::from(piece);
                    keys.push_key(&pending.key)?;
                    picks.push((batches.len(), 0));
                    batches.push(pending.rep_batch.clone());
                    weights.push(piece);
                }
                if pending.acc != 0 {
                    self.spine_pending = Some(pending);
                    break;
                }
                output_memory.absorb(&mut pending.memory);
            }
        }

        if batches.is_empty() {
            return Ok(None);
        }
        check_cancelled()?;
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        drop(picks);
        drop(batches);
        let batch_bytes = exec_batch_memory_bytes(&batch);
        let keys_bytes = keys.memory_bytes();
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = output_memory.try_split_off(keys_bytes, "merge_spine_output_keys");
        Ok(Some((
            batch.attach_reservation(output_memory),
            OwnedEncodedKeys::with_reservation(keys, keys_res),
        )))
    }

    fn next_batch_consolidate(
        &mut self,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let result = self.assemble_zset_batch(&mut check_cancelled);
        if result.is_err() {
            self.zset_group = None;
            self.clear_position();
        }
        result
    }

    fn assemble_zset_batch(
        &mut self,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        check_cancelled()?;
        self.refill_pending_run()?;
        if self.zset_group.is_none() && self.heap.is_empty() {
            return Ok(None);
        }
        let mut output_memory = self.reservation.sibling("merge_zset_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut batches = Vec::new();
        let mut picks = Vec::new();
        let mut weights = Vec::new();
        let mut keys = EncodedKeys::new();

        while batches.len() < self.target_batch_size {
            check_cancelled()?;
            let mut group = match self.zset_group.take() {
                Some(group) => group,
                None => {
                    let Some(item) = self.heap.peek() else { break };
                    let mut key_memory = self.reservation.sibling("merge_zset_key");
                    let group_bytes = size_of::<ZSetGroup>().saturating_add(item.key().len());
                    if let Err(error) = key_memory.try_grow(group_bytes) {
                        if batches.is_empty() {
                            return Err(error);
                        }
                        break;
                    }
                    Box::new(ZSetGroup {
                        key: item.key().into(),
                        _key_memory: key_memory,
                        next_window_start: Some(0),
                        window: None,
                        rewind: false,
                    })
                }
            };
            if group.window.is_none()
                && let Err(error) = self.prepare_zset_window(&mut group, check_cancelled)
            {
                if matches!(error, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                    // Finish the admitted output. Revisit this key without the previous batch's
                    // allocations when the consumer asks for more rows.
                    self.clear_position();
                    self.zset_group = Some(group);
                    break;
                }
                return Err(error);
            }
            let window = group.window.as_mut().expect("prepared Z-set window");
            if let Some(row) = window.rows.last() {
                if row.weight != 0
                    && !batches.is_empty()
                    && (output_memory.reserved().saturating_add(row.bytes) > self.output_limit
                        || keys.bytes.len().saturating_add(group.key.len()) > u32::MAX as usize)
                {
                    self.zset_group = Some(group);
                    break;
                }
                let row = window.rows.pop().unwrap();
                if row.weight == 0 {
                    drop(row.batch);
                    window.memory.shrink(row.bytes);
                } else {
                    output_memory.absorb(&mut window.memory.split_off(row.bytes));
                    keys.push_key(&group.key)?;
                    picks.push((batches.len(), 0));
                    batches.push(row.batch);
                    weights.push(row.weight);
                }
            }
            if window.rows.is_empty() {
                group.window = None;
            }
            if group.next_window_start.is_some() || group.window.is_some() {
                self.zset_group = Some(group);
            }
        }
        if batches.is_empty() {
            return Ok(None);
        }
        check_cancelled()?;
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        drop(picks);
        drop(batches);
        let batch_bytes = exec_batch_memory_bytes(&batch);
        let keys_bytes = keys.memory_bytes();
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = output_memory.try_split_off(keys_bytes, "merge_zset_output_keys");
        Ok(Some((
            batch.attach_reservation(output_memory),
            OwnedEncodedKeys::with_reservation(keys, keys_res),
        )))
    }

    fn prepare_zset_window(
        &mut self,
        group: &mut ZSetGroup,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut candidate_limit = usize::MAX;
        loop {
            if group.rewind {
                self.seek_runs(&group.key, check_cancelled)?;
            }
            group.rewind = true;
            let mut candidates = ZSetCandidates {
                index: HashMap::new(),
                window: ZSetWindow {
                    rows: Vec::new(),
                    memory: self.reservation.sibling("merge_zset_window"),
                },
            };
            match self.scan_zset_window(group, &mut candidates, candidate_limit, check_cancelled) {
                Ok(next) => {
                    group.window = Some(candidates.finish()?);
                    group.next_window_start = next;
                    return Ok(());
                }
                // A later block or payload can need more scratch than the heads used to choose
                // this window. Release all candidates before replaying a smaller window.
                Err(Error::MemoryLimitExceeded { .. }) if candidates.window.rows.len() > 1 => {
                    candidate_limit = candidates.window.rows.len() / 2;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn scan_zset_window(
        &mut self,
        group: &ZSetGroup,
        candidates: &mut ZSetCandidates,
        candidate_limit: usize,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<usize>> {
        let start = group.next_window_start.expect("unfinished Z-set group");
        let mut singleton_error = None;
        let boundary =
            self.scan_zset_group(&group.key, 0, check_cancelled, |cursor, item, pos| {
                if pos < start {
                    return Ok(true);
                }
                if let Some(error) = singleton_error.take() {
                    return Err(error);
                }
                let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                let identity = match cursor.zset_identity(item, &mut scratch) {
                    Ok(identity) => identity,
                    Err(error @ Error::Unsupported(_)) if pos == 0 => {
                        // An isolated key can pass through any Arrow payload supported by
                        // gathering. Require identity encoding only if another row shares it.
                        singleton_error = Some(error);
                        if cursor.runs[item.run_idx].current_weight() == 0 {
                            return Ok(true);
                        }
                        return cursor.admit_zset_candidate(candidates, None, item, true);
                    }
                    Err(error) => return Err(error),
                };
                if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                    if start == 0 {
                        let weight = cursor.runs[item.run_idx].current_weight();
                        add_zset_weight(&mut candidates.window.rows[idx].weight, weight)?;
                    }
                    return Ok(true);
                }
                if candidates.window.rows.len() == candidate_limit {
                    return Ok(false);
                }
                cursor.admit_zset_candidate(candidates, Some(identity), item, start == 0)
            })?;

        // The normal case reduces each group in one pass. A group that exceeds the budget
        // uses contiguous windows of input ordinals. Replay skips identities already seen
        // before the current window and sums selected identities through the end of the key.
        // This takes extra passes only for hot keys and preserves first-seen order and the
        // original order of every payload's checked additions.
        let reduction_start = if start == 0 {
            boundary
        } else {
            self.seek_runs(&group.key, check_cancelled)?;
            Some(0)
        };
        if let Some(reduction_start) = reduction_start {
            self.scan_zset_group(
                &group.key,
                reduction_start,
                check_cancelled,
                |cursor, item, pos| {
                    if !candidates.index.is_empty() {
                        let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                        let identity = cursor.zset_identity(item, &mut scratch)?;
                        if pos < start {
                            candidates.index.remove(identity.as_slice());
                        } else if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                            let weight = cursor.runs[item.run_idx].current_weight();
                            add_zset_weight(&mut candidates.window.rows[idx].weight, weight)?;
                        }
                    }
                    Ok(true)
                },
            )?;
        }
        Ok(boundary)
    }

    fn scan_zset_group(
        &mut self,
        key: &[u8],
        mut ordinal: usize,
        check_cancelled: &mut impl FnMut() -> Result<()>,
        mut visit: impl FnMut(&Self, &HeapItem, usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        loop {
            check_cancelled()?;
            self.refill_pending_run()?;
            let Some(item) = self.heap.peek().filter(|item| item.key() == key) else {
                return Ok(None);
            };
            if !visit(self, item, ordinal)? {
                return Ok(Some(ordinal));
            }
            // Drop this item's Arc before advancing, so a refill can use the retired block's
            // reservation. Candidate representatives own independent Arrow buffers.
            let run_idx = self.heap.pop().unwrap().run_idx;
            self.advance_run(run_idx);
            ordinal += 1;
        }
    }

    fn zset_identity(&self, item: &HeapItem, scratch: &mut MemoryReservation) -> Result<Vec<u8>> {
        let batch = &self.runs[item.run_idx]
            .current_batch
            .as_ref()
            .unwrap()
            .batch;
        let row_bytes = spill_gather_row_bytes(batch, item.row_idx);
        // Byte escaping can double the encoded width. ColumnReader temporarily owns at most
        // one additional variable-width value while encoding it.
        scratch.try_grow(row_bytes.saturating_mul(3))?;
        let mut identity = Vec::with_capacity(row_bytes.saturating_mul(2));
        encode_row_payload(batch, item.row_idx, &mut identity)?;
        Ok(identity)
    }

    fn admit_zset_candidate(
        &self,
        candidates: &mut ZSetCandidates,
        identity: Option<Vec<u8>>,
        item: &HeapItem,
        accumulate: bool,
    ) -> Result<bool> {
        let batch = &self.runs[item.run_idx]
            .current_batch
            .as_ref()
            .unwrap()
            .batch;
        // Cover table and row-vector growth, including the old allocations during a resize.
        let entry_bytes = 4 * (size_of::<(Box<[u8]>, usize)>() + size_of::<ZSetRow>() + 1);
        let entry_bytes = entry_bytes.saturating_add(identity.as_ref().map_or(0, Vec::len));
        // For a passthrough column that can exceed the standard per-row bound, use its
        // whole-array size as a conservative bound before asking Arrow to gather the row.
        let passthrough_bytes = if identity.is_none() {
            batch.columns().iter().fold(0usize, |bytes, column| {
                if column
                    .data_type()
                    .primitive_width()
                    .is_none_or(|width| width > 32)
                    && ColumnReader::from_array(column.as_ref()).is_err()
                {
                    bytes.saturating_add(column.get_array_memory_size())
                } else {
                    bytes
                }
            })
        } else {
            0
        };
        let output_bytes = self
            .raw_gather_row_bytes(item, true)
            .saturating_add(256)
            .saturating_add(passthrough_bytes);
        let gather_bytes = self
            .raw_gather_metadata_bytes()
            .saturating_add(output_bytes)
            .saturating_add(view_selection_scratch(batch));
        let memory = &mut candidates.window.memory;
        let before = memory.reserved();
        if let Err(error) = memory.try_grow(
            entry_bytes
                .saturating_add(output_bytes)
                .saturating_add(gather_bytes),
        ) {
            if candidates.window.rows.is_empty() {
                return Err(error);
            }
            return Ok(false);
        }
        let compact = gather_interleaved(
            &self.schema,
            std::slice::from_ref(batch),
            &[(0, item.row_idx)],
        )?;
        let bytes = record_batch_memory_bytes(&compact)
            .saturating_add(
                compact
                    .num_columns()
                    .saturating_mul(size_of::<Arc<dyn Array>>()),
            )
            .saturating_add(output_bytes);
        memory.resize(before.saturating_add(entry_bytes).saturating_add(bytes))?;
        let weight = if accumulate {
            self.runs[item.run_idx].current_weight()
        } else {
            0
        };
        if let Some(identity) = identity {
            candidates
                .index
                .insert(identity.into_boxed_slice(), candidates.window.rows.len());
        }
        candidates.window.rows.push(ZSetRow {
            batch: compact,
            weight,
            bytes,
        });
        Ok(true)
    }
}

fn add_zset_weight(total: &mut i64, weight: i64) -> Result<()> {
    *total = total.checked_add(weight).ok_or_else(|| {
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

fn encode_row_payload(batch: &RecordBatch, row: usize, out: &mut Vec<u8>) -> Result<()> {
    for col in batch.columns() {
        let reader = ColumnReader::from_array(col.as_ref())?;
        encode_value(&reader.get(row), out);
    }
    Ok(())
}

/// Interleave rows `(batch_idx, row_idx)` from `batches` into a single compact `RecordBatch`.
fn gather_interleaved(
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
        let arr = interleave(&col_refs, picks)?;
        cols.push(arr);
    }
    let rb = RecordBatch::try_new(Arc::clone(schema), cols)?;
    compact_owned_byte_view_record_batch(rb)
}

/// Multi-pass fan-in reduction: repeatedly merges groups of at most `max_fanin` sorted runs
/// into new sorted `.run` files (dropping consumed child runs immediately) until
/// `runs.len() <= max_fanin`.
#[allow(clippy::too_many_arguments)]
pub fn reduce_sorted_runs(
    mut runs: Vec<Arc<RunFileReader>>,
    schema: &SchemaRef,
    sort_dirs: &[SortKeyDir],
    mode: MergeMode,
    max_fanin: usize,
    target_batch_size: usize,
    query_id: u64,
    memory: &Arc<MemoryManager>,
    spill: &Arc<SpillManager>,
    stats: &AtomicExecutionStats,
    cancelled: &AtomicBool,
) -> Result<Vec<Arc<RunFileReader>>> {
    let fanin = max_fanin.clamp(2, 64);
    let read_budget = |run: &RunFileReader| {
        run.max_retained_block_read_bytes()
            .saturating_add(MergeCursor::run_overhead_bytes(1))
            .saturating_add(size_of::<MergeRunSource>())
    };
    while runs.len() > 1 {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let total_read: usize = runs
            .iter()
            .map(|run| read_budget(run))
            .fold(0, usize::saturating_add);
        if runs.len() <= fanin && total_read <= memory.available_bytes() / 2 {
            break;
        }
        let mut next_level = Vec::with_capacity(runs.len().div_ceil(fanin));
        let previous_count = runs.len();
        let mut iter = runs.into_iter().peekable();
        while let Some(first) = iter.next() {
            let available = memory.available_bytes();
            let mut chunk_read = read_budget(&first);
            let mut chunk = vec![first];
            while let Some(next) = iter.peek() {
                let with_next = chunk_read.saturating_add(read_budget(next));
                if (chunk.len() == fanin || with_next > available / 2)
                    && (chunk.len() != 1 || with_next > available || previous_count == 2)
                {
                    break;
                }
                chunk_read = with_next;
                chunk.push(iter.next().unwrap());
            }
            if chunk.len() == 1 {
                next_level.push(chunk.pop().unwrap());
                continue;
            }
            let has_weights = matches!(
                mode,
                MergeMode::ZSetConsolidate | MergeMode::SpineConsolidate { .. }
            ) || chunk.iter().any(|r| r.has_weights());
            let sources: Vec<MergeRunSource> =
                chunk.into_iter().map(MergeRunSource::OnDisk).collect();
            let reservation = memory.reserve(
                "merge_reduce",
                Some(Arc::clone(stats.query_memory_account())),
            );
            let mut cursor = MergeCursor::new(
                Arc::clone(schema),
                sources,
                mode,
                target_batch_size,
                reservation,
            )?;
            let opts = RunWriteOptions::sorted(sort_dirs.to_vec(), has_weights);
            let mut writer = RunFileWriter::create_budgeted_spill(
                spill,
                query_id,
                Arc::clone(schema),
                opts,
                stats,
                memory.reserve(
                    "merge_run_index",
                    Some(Arc::clone(stats.query_memory_account())),
                ),
            )?;
            loop {
                // Finish reading the next head before budgeting the encoder and gather. Their
                // scratch space cannot overlap this positional read.
                cursor.load_pending_run(cancelled)?;
                let available = memory.available_bytes();
                let mut writer_headroom = memory.reserve(
                    "merge_write_headroom",
                    Some(Arc::clone(stats.query_memory_account())),
                );
                writer_headroom.try_grow((available / 4).min(memory.limit_bytes() / 16))?;
                cursor.output_limit = available / 2;
                let Some((batch, keys)) = cursor.next_batch(cancelled)? else {
                    break;
                };
                writer.with_workspace(&mut writer_headroom, |w| {
                    w.append_bounded(&batch, Some(&keys), stats)
                })?;
            }
            // Drop cursor (and its consumed child `Arc<RunFileReader>`s) before moving to next chunk.
            drop(cursor);
            let merged = writer.finish(Some(stats))?;
            if merged.row_count() > 0 {
                next_level.push(merged);
            }
        }
        if next_level.len() == previous_count {
            // A final reader can use the remaining hard budget without an output writer.
            if previous_count <= fanin && total_read <= memory.available_bytes() {
                return Ok(next_level);
            }
            return Err(Error::MemoryLimitExceeded {
                requested: memory.used_bytes().saturating_add(total_read),
                limit: memory.limit_bytes(),
            });
        }
        runs = next_level;
    }
    Ok(runs)
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringViewArray, UInt32Array};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::index::key::encode_sort_key_column;

    fn make_sorted_batch(
        schema: &SchemaRef,
        ids: &[i64],
        vals: &[&str],
        weights: Option<&[i64]>,
    ) -> (ExecBatch, EncodedKeys) {
        let rb = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringViewArray::from(vals.to_vec())),
            ],
        )
        .unwrap();
        let eb = match weights {
            Some(ws) => ExecBatch::with_weights(rb, Int64Array::from(ws.to_vec())).unwrap(),
            None => ExecBatch::new(rb),
        };
        let mut row_keys = vec![Vec::new(); ids.len()];
        encode_sort_key_column(eb.batch.column(0).as_ref(), true, false, &mut row_keys).unwrap();
        (eb, EncodedKeys::from_row_keys(&row_keys).unwrap())
    }

    fn make_sorted_run(
        mgr: &Arc<SpillManager>,
        stats: &AtomicExecutionStats,
        schema: &SchemaRef,
        ids: &[i64],
        vals: &[&str],
        weights: Option<&[i64]>,
    ) -> Arc<RunFileReader> {
        let (eb, keys) = make_sorted_batch(schema, ids, vals, weights);
        let opts = RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            weights.is_some(),
        );
        let mut w = RunFileWriter::create_spill(mgr, 1, Arc::clone(schema), opts, stats).unwrap();
        w.append_block(&eb, Some(&keys), Some(stats)).unwrap();
        w.finish(Some(stats)).unwrap()
    }

    #[test]
    fn merge_refuses_a_disk_block_under_competing_reservation() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(8 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let payload = "x".repeat(1024);
        let reader = make_sorted_run(
            &spill,
            &stats,
            &schema,
            &[1, 2],
            &[&payload, &payload],
            None,
        );
        let mut competing = mem.reserve("test_competing", None);
        competing.try_grow(6 * 1024).unwrap();
        assert!(matches!(
            MergeCursor::new(
                schema,
                vec![MergeRunSource::OnDisk(reader)],
                MergeMode::RawSort,
                16,
                mem.reserve("test_merge", None),
            ),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 6 * 1024);
    }

    #[test]
    fn raw_merge_releases_an_exhausted_block_before_loading_its_replacement() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                false,
            ),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        for ids in [[1, 2], [3, 4]] {
            let (batch, keys) = make_sorted_batch(&schema, &ids, &["a", "b"], None);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())],
            MergeMode::RawSort,
            16,
            memory.reserve("test_merge", None),
        )
        .unwrap();
        for values in [[1, 2], [3, 4]] {
            let (batch, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
            let actual = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(actual.values().as_ref(), values.as_slice());
            assert!(cursor.runs[0].current_batch.is_none());
            assert_eq!(cursor.pending_run, Some(0));
        }
        assert!(cursor.next_batch(&cancelled).unwrap().is_none());
        drop(cursor);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn raw_merge_emits_a_batch_when_only_its_admitted_headroom_is_free() {
        let memory = Arc::new(MemoryManager::new(32 * 1024, 0.75));
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(
            (0..6)
                .map(|column| Field::new(format!("c{column}"), ArrowDataType::Int64, false))
                .collect::<Vec<_>>(),
        ));
        let batch = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                (0..6)
                    .map(|_| Arc::new(Int64Array::from(vec![1, 2, 3])) as _)
                    .collect(),
            )
            .unwrap(),
        );
        let keys = EncodedKeys::from_row_keys(&[vec![1], vec![2], vec![3]]).unwrap();
        let mut reservation = memory.reserve("test_merge", None);
        reservation
            .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
            .unwrap();
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::InMemory { batch, keys }],
            MergeMode::RawSort,
            3,
            reservation,
        )
        .unwrap();
        let mut competing = memory.reserve("test_competing", None);
        competing
            .try_grow(memory.available_bytes() - cursor.next_raw_batch_headroom())
            .unwrap();
        for expected in [1, 2, 3] {
            let batch = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
            let values = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values.values().as_ref(), &[expected]);
        }
        assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
        drop(competing);
        drop(cursor);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn raw_merge_admits_a_pending_block_and_its_first_output_row() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let payload = "x".repeat(4096);
        for loaded_run_wins in [false, true] {
            let mut writer = RunFileWriter::create_spill(
                &spill,
                1,
                Arc::clone(&schema),
                RunWriteOptions::sorted(
                    vec![SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    }],
                    false,
                ),
                &stats,
            )
            .unwrap();
            let replacement = if loaded_run_wins {
                (3, "third")
            } else {
                (2, payload.as_str())
            };
            for (id, value) in [(1, "first"), replacement] {
                let (batch, keys) = make_sorted_batch(&schema, &[id], &[value], None);
                writer
                    .append_block(&batch, Some(&keys), Some(&stats))
                    .unwrap();
            }
            let mut sources = vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())];
            if loaded_run_wins {
                sources.push(MergeRunSource::OnDisk(make_sorted_run(
                    &spill,
                    &stats,
                    &schema,
                    &[2],
                    &[&payload],
                    None,
                )));
            }
            let mut cursor = MergeCursor::new(
                Arc::clone(&schema),
                sources,
                MergeMode::RawSort,
                16,
                memory.reserve("test_merge", None),
            )
            .unwrap();
            let first = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
            assert_eq!(first.num_rows(), 1);
            assert_eq!(cursor.pending_run, Some(0));

            let mut competing = memory.reserve("test_competing", None);
            competing
                .try_grow(memory.available_bytes() - cursor.next_raw_batch_headroom())
                .unwrap();
            let second = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
            let values = second
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(values.len(), 1);
            assert_eq!(values.value(0), payload);
            drop(competing);
            if loaded_run_wins {
                let third = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
                assert_eq!(third.num_rows(), 1);
            }
            assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
        }
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn merge_cursor_raw_sort_and_seek() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        let r1 = make_sorted_run(&mgr, &stats, &schema, &[1, 4, 7], &["a", "d", "g"], None);
        let r2 = make_sorted_run(&mgr, &stats, &schema, &[2, 4, 9], &["b", "d2", "i"], None);
        let r3 = make_sorted_run(&mgr, &stats, &schema, &[3, 5], &["c", "e"], None);

        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![
                MergeRunSource::OnDisk(Arc::clone(&r1)),
                MergeRunSource::OnDisk(Arc::clone(&r2)),
                MergeRunSource::OnDisk(Arc::clone(&r3)),
            ],
            MergeMode::RawSort,
            3,
            mem.reserve("test", None),
        )
        .unwrap();

        let mut got = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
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
            for i in 0..eb.num_rows() {
                got.push((ks.value(i), vs.value(i).to_string()));
            }
        }
        assert_eq!(
            got,
            vec![
                (1, "a".into()),
                (2, "b".into()),
                (3, "c".into()),
                (4, "d".into()),
                (4, "d2".into()),
                (5, "e".into()),
                (7, "g".into()),
                (9, "i".into()),
            ]
        );

        // Test seek(>= 5).
        let mut target_key = vec![Vec::new(); 1];
        encode_sort_key_column(&Int64Array::from(vec![5i64]), true, false, &mut target_key)
            .unwrap();
        cursor.seek(&target_key[0]).unwrap();
        let mut after_seek = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
            let ks = eb
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..eb.num_rows() {
                after_seek.push(ks.value(i));
            }
        }
        assert_eq!(after_seek, vec![5, 7, 9]);
    }

    #[test]
    fn merge_cursor_rewinds_mixed_sources_after_exhaustion_and_seek_past_end() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let disk = make_sorted_run(
            &mgr,
            &stats,
            &schema,
            &[2, 3, 6],
            &["disk", "shared", "disk"],
            Some(&[4, 5, 6]),
        );
        let mut target_keys = vec![Vec::new(); 3];
        encode_sort_key_column(
            &Int64Array::from(vec![1, 3, 7]),
            true,
            false,
            &mut target_keys,
        )
        .unwrap();
        let raw_rows = [
            (1, "ram", 1),
            (2, "disk", 4),
            (3, "shared", 2),
            (3, "shared", 5),
            (5, "ram", 3),
            (6, "disk", 6),
        ];
        let consolidated_rows = [
            (1, "ram", 1),
            (2, "disk", 4),
            (3, "shared", 7),
            (5, "ram", 3),
            (6, "disk", 6),
        ];
        let drain = |cursor: &mut MergeCursor| {
            let mut rows = Vec::new();
            while let Some((batch, _)) = cursor.next_batch(&cancelled).unwrap() {
                let keys = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let values = batch
                    .batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let weights = batch.weights_slice().unwrap();
                rows.extend(
                    weights
                        .iter()
                        .enumerate()
                        .map(|(i, &weight)| (keys.value(i), values.value(i).to_owned(), weight)),
                );
            }
            rows
        };

        for (mode, rows) in [
            (MergeMode::RawSort, raw_rows.as_slice()),
            (MergeMode::ZSetConsolidate, consolidated_rows.as_slice()),
        ] {
            let expected: Vec<_> = rows
                .iter()
                .map(|&(key, value, weight)| (key, value.to_owned(), weight))
                .collect();
            let (batch, keys) = make_sorted_batch(
                &schema,
                &[1, 3, 5],
                &["ram", "shared", "ram"],
                Some(&[1, 2, 3]),
            );
            let ram_bytes = exec_batch_memory_bytes(&batch) + keys.memory_bytes();
            let mut reservation = mem.reserve("test_rewind", None);
            reservation.try_grow(ram_bytes).unwrap();
            let mut cursor = MergeCursor::new(
                Arc::clone(&schema),
                vec![
                    MergeRunSource::InMemory { batch, keys },
                    MergeRunSource::OnDisk(Arc::clone(&disk)),
                ],
                mode,
                2,
                reservation,
            )
            .unwrap();

            let retained_bytes = ram_bytes + MergeCursor::run_overhead_bytes(2);
            cursor.seek(&target_keys[2]).unwrap();
            assert!(cursor.next_batch(&cancelled).unwrap().is_none());
            assert_eq!(mem.used_bytes(), retained_bytes);

            cursor.seek(&target_keys[0]).unwrap();
            assert_eq!(drain(&mut cursor), expected);
            assert_eq!(mem.used_bytes(), retained_bytes);

            cursor.seek(&target_keys[1]).unwrap();
            assert_eq!(drain(&mut cursor), expected[2..]);
            assert_eq!(mem.used_bytes(), retained_bytes);

            drop(cursor);
            assert_eq!(mem.used_bytes(), 0);
        }
    }

    #[test]
    fn merge_cursor_zset_consolidate_cancels_zero_weights() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        let r1 = make_sorted_run(
            &mgr,
            &stats,
            &schema,
            &[1, 2, 3],
            &["a", "b", "c"],
            Some(&[1, 2, 1]),
        );
        let r2 = make_sorted_run(
            &mgr,
            &stats,
            &schema,
            &[1, 2, 3],
            &["a", "b", "x"],
            Some(&[-1, 3, -1]),
        );

        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(r1), MergeRunSource::OnDisk(r2)],
            MergeMode::ZSetConsolidate,
            16,
            mem.reserve("test_zset", None),
        )
        .unwrap();

        let mut got = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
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
                got.push((ks.value(i), vs.value(i).to_string(), w));
            }
        }
        // (1, "a") cancelled (1 + -1 = 0); (2, "b") summed to 5; (3, "c") and (3, "x") kept separately.
        assert_eq!(
            got,
            vec![(2, "b".into(), 5), (3, "c".into(), 1), (3, "x".into(), -1),]
        );
    }

    #[test]
    fn zset_merge_bounds_batches_with_distinct_payloads_under_one_key() {
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let (batch, keys) = make_sorted_batch(
            &schema,
            &[0; 7],
            &[
                "third", "second", "cancel", "first", "second", "cancel", "fourth",
            ],
            Some(&[3, -2, 1, 2, -3, -1, 4]),
        );
        let mut reservation = memory.reserve("test_zset", None);
        reservation
            .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
            .unwrap();
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::InMemory { batch, keys }],
            MergeMode::ZSetConsolidate,
            2,
            reservation,
        )
        .unwrap();

        let read = |cursor: &mut MergeCursor| {
            let (batch, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(keys.len(), 2);
            assert_eq!(keys.key_at(0), keys.key_at(1));
            let values = batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let weights = batch.weights_slice().unwrap();
            [0, 1].map(|i| (values.value(i).to_owned(), weights[i]))
        };

        assert_eq!(
            read(&mut cursor),
            [("third".into(), 3), ("second".into(), -5)]
        );
        cursor.seek(&[]).unwrap();
        assert_eq!(
            read(&mut cursor),
            [("third".into(), 3), ("second".into(), -5)]
        );
        assert_eq!(
            read(&mut cursor),
            [("first".into(), 2), ("fourth".into(), 4)]
        );
        assert!(cursor.next_batch(&cancelled).unwrap().is_none());
        drop(cursor);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn zset_merge_releases_disk_blocks_from_canceled_groups() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(96 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                true,
            ),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let value = "x".repeat(2048);
        for key in 0..96 {
            let (batch, keys) =
                make_sorted_batch(&schema, &[key; 2], &[value.as_str(); 2], Some(&[1, -1]));
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        let reader = writer.finish(Some(&stats)).unwrap();
        let index_bytes = memory.used_bytes();
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::OnDisk(reader)],
            MergeMode::ZSetConsolidate,
            8,
            memory.reserve("test_zset", None),
        )
        .unwrap();
        assert!(
            cursor
                .next_batch(&AtomicBool::new(false))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            memory.used_bytes(),
            index_bytes + MergeCursor::run_overhead_bytes(1)
        );
        drop(cursor);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn zset_merge_replays_a_hot_disk_key_under_the_cap_in_first_seen_order() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(96 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                true,
            ),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let values: Vec<String> = (0..128)
            .rev()
            .map(|i| format!("{i:03}-{}", "x".repeat(512)))
            .collect();
        for repeat in [false, true] {
            for block in (0..values.len()).step_by(8) {
                let rows = std::array::from_fn::<_, 8, _>(|i| {
                    let idx = block + i;
                    if repeat { values.len() - 1 - idx } else { idx }
                });
                let payloads = rows.map(|idx| values[idx].as_str());
                let weights = rows.map(|idx| if repeat { [-2, -5, 1][idx % 3] } else { 2 });
                let (batch, keys) = make_sorted_batch(&schema, &[0; 8], &payloads, Some(&weights));
                writer
                    .append_block(&batch, Some(&keys), Some(&stats))
                    .unwrap();
            }
        }
        let (after, after_key) = make_sorted_batch(&schema, &[1], &["after"], Some(&[7]));
        writer
            .append_block(&after, Some(&after_key), Some(&stats))
            .unwrap();
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())],
            MergeMode::ZSetConsolidate,
            3,
            memory.reserve("test_zset", None),
        )
        .unwrap();
        let hot_key = cursor.heap.peek().unwrap().key().to_vec();
        let mut actual = Vec::new();
        let mut saw_replay = false;
        while let Some((batch, keys)) = cursor.next_batch(&cancelled).unwrap() {
            assert!(batch.num_rows() <= 3);
            assert_eq!(batch.num_rows(), keys.len());
            saw_replay |= cursor
                .zset_group
                .as_ref()
                .is_some_and(|group| group.next_window_start.is_some());
            let values = batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let weights = batch.weights_slice().unwrap();
            for (i, &weight) in weights.iter().enumerate() {
                let value = values.value(i);
                let expected_key = if value == "after" {
                    after_key.key_at(0)
                } else {
                    hot_key.as_slice()
                };
                assert_eq!(keys.key_at(i), expected_key);
                actual.push((value.to_owned(), weight));
            }
        }
        let mut expected: Vec<_> = values
            .into_iter()
            .enumerate()
            .filter_map(|(i, value)| {
                let weight = [0, -3, 3][i % 3];
                (weight != 0).then_some((value, weight))
            })
            .collect();
        expected.push(("after".to_owned(), 7));
        assert!(saw_replay);
        assert_eq!(actual, expected);
        assert!(cursor.zset_group.is_none());

        cursor.seek(&hot_key).unwrap();
        assert!(cursor.next_batch(&cancelled).unwrap().is_some());
        assert!(
            cursor
                .zset_group
                .as_ref()
                .unwrap()
                .next_window_start
                .is_some()
        );
        cursor.seek(after_key.key_at(0)).unwrap();
        let (batch, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
        assert_eq!(batch.weights_slice().unwrap(), &[7]);
        assert_eq!(keys, after_key);
        drop(batch);
        assert!(keys.reserved_bytes() > 0);
        drop(keys);
        assert!(cursor.next_batch(&cancelled).unwrap().is_none());

        cursor.seek(&[]).unwrap();
        let (output, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
        assert!(cursor.zset_group.is_some());
        // An early drop retires the disk source and pending window, while the returned
        // batch remains charged for as long as its buffers are owned by the consumer.
        drop(cursor);
        assert_eq!(spill.active_file_count(), 0);
        assert!(memory.used_bytes() > 0);
        drop(output);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn zset_merge_checks_cancellation_while_consuming_one_key() {
        let memory = Arc::new(MemoryManager::new(128 * 1024, 0.75));
        let spill = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let reader = make_sorted_run(&spill, &stats, &schema, &[0; 256], &["same"; 256], None);
        let mut cursor = MergeCursor::new(
            schema,
            vec![MergeRunSource::OnDisk(reader)],
            MergeMode::ZSetConsolidate,
            3,
            memory.reserve("test_zset", None),
        )
        .unwrap();
        // Inject cancellation at a poll after scanning started, without a timing race.
        let mut polls = 0;
        assert!(matches!(
            cursor.next_batch_consolidate(|| {
                polls += 1;
                if polls == 64 {
                    Err(Error::Cancelled)
                } else {
                    Ok(())
                }
            }),
            Err(Error::Cancelled)
        ));
        assert!(cursor.zset_group.is_none());
        assert!(cursor.heap.is_empty());
        assert!(cursor.pending_run.is_none());
        assert_eq!(memory.used_bytes(), MergeCursor::run_overhead_bytes(1));
        cursor.seek(&[]).unwrap();
        let (batch, _) = cursor.next_batch(&AtomicBool::new(false)).unwrap().unwrap();
        assert_eq!(batch.weights_slice().unwrap(), &[256]);
    }

    #[test]
    fn zset_merge_checks_intermediate_weights_in_run_order() {
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let mut reservation = memory.reserve("test_zset", None);
        let runs = [&[i64::MAX][..], &[1, -1]]
            .into_iter()
            .map(|weights| {
                let (batch, keys) = make_sorted_batch(
                    &schema,
                    &[0; 2][..weights.len()],
                    &["same"; 2][..weights.len()],
                    Some(weights),
                );
                reservation
                    .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
                    .unwrap();
                MergeRunSource::InMemory { batch, keys }
            })
            .collect();
        let mut cursor =
            MergeCursor::new(schema, runs, MergeMode::ZSetConsolidate, 1, reservation).unwrap();
        assert!(
            matches!(cursor.next_batch(&AtomicBool::new(false)), Err(Error::SqlExec(message)) if message.contains("Z-set weight overflow"))
        );
        assert!(cursor.zset_group.is_none());
    }

    #[test]
    fn zset_merge_passes_through_singletons_without_payload_encoding() {
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::UInt32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(UInt32Array::from(vec![10, 20, 30]))],
        )
        .unwrap();
        let batch = ExecBatch::with_weights(batch, Int64Array::from(vec![1, 0, -2])).unwrap();
        let cursor_for = |bytes: [Vec<u8>; 3]| {
            let keys = EncodedKeys::from_row_keys(&bytes).unwrap();
            let mut reservation = memory.reserve("test_zset", None);
            reservation
                .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
                .unwrap();
            MergeCursor::new(
                Arc::clone(&schema),
                vec![MergeRunSource::InMemory {
                    batch: batch.clone(),
                    keys,
                }],
                MergeMode::ZSetConsolidate,
                16,
                reservation,
            )
            .unwrap()
        };

        let cancelled = AtomicBool::new(false);
        let mut singletons = cursor_for([vec![1], vec![2], vec![3]]);
        let (output, keys) = singletons.next_batch(&cancelled).unwrap().unwrap();
        assert_eq!(keys.bytes, [1, 3]);
        assert_eq!(output.weights_slice().unwrap(), &[1, -2]);
        let values = output
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(values.values().as_ref(), &[10, 30]);
        assert!(singletons.next_batch(&cancelled).unwrap().is_none());

        let mut repeated_key = cursor_for([vec![1], vec![1], vec![3]]);
        assert!(matches!(
            repeated_key.next_batch(&cancelled),
            Err(Error::Unsupported(message)) if message.contains("UInt32")
        ));
    }

    #[test]
    fn reduce_sorted_runs_multi_pass_fanin_2_unlinks_intermediate_files() {
        const RUN_COUNT: i64 = 27;
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        let mut runs = Vec::new();
        for i in (0..RUN_COUNT).rev() {
            runs.push(make_sorted_run(
                &mgr,
                &stats,
                &schema,
                &[i * 2, i * 2 + 1],
                &["a", "b"],
                None,
            ));
        }
        assert_eq!(mgr.active_file_count(), RUN_COUNT as usize);
        let reduced = reduce_sorted_runs(
            runs,
            &schema,
            &[SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            MergeMode::RawSort,
            2,
            16,
            1,
            &mem,
            &mgr,
            &stats,
            &cancelled,
        )
        .unwrap();
        assert!(reduced.len() <= 2);
        assert_eq!(mgr.active_file_count(), reduced.len());

        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            reduced.into_iter().map(MergeRunSource::OnDisk).collect(),
            MergeMode::RawSort,
            100,
            mem.reserve("final", None),
        )
        .unwrap();
        let mut all = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
            let ks = eb
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            all.extend(ks.values().iter().copied());
        }
        assert_eq!(all, (0..2 * RUN_COUNT).collect::<Vec<_>>());
        drop(cursor);
        assert_eq!(mgr.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn spine_consolidate_splits_intermediate_pieces_and_cancels_across_runs() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        // Two runs whose sum for key 1 exceeds i64::MAX (`i64::MAX + 5`), plus key 2 cancelling.
        let r1 = make_sorted_run(
            &mgr,
            &stats,
            &schema,
            &[1, 2],
            &["x", "y"],
            Some(&[i64::MAX, 10]),
        );
        let r2 = make_sorted_run(&mgr, &stats, &schema, &[1, 2], &["x", "y"], Some(&[5, -10]));
        let r3 = make_sorted_run(&mgr, &stats, &schema, &[1], &["x"], Some(&[-12]));

        // Intermediate merge with `split_overflow_pieces = true` succeeds and emits signed pieces
        // `[i64::MAX, 5]` for key 1 while dropping cancelled key 2.
        let mut mid = MergeCursor::new(
            Arc::clone(&schema),
            vec![
                MergeRunSource::OnDisk(Arc::clone(&r1)),
                MergeRunSource::OnDisk(Arc::clone(&r2)),
            ],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: true,
            },
            1, // small batch size to test piece continuation across batches
            mem.reserve("mid", None),
        )
        .unwrap();
        let mut mid_writer = RunFileWriter::create_spine(
            &mgr,
            1,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                true,
            ),
            mem.reserve("mid_writer", None),
        )
        .unwrap();
        let mut mid_weights = Vec::new();
        while let Some((eb, keys)) = mid.next_batch(&cancelled).unwrap() {
            mid_weights.extend_from_slice(eb.weights_slice().unwrap());
            mid_writer.append_block(&eb, Some(&keys), None).unwrap();
        }
        assert_eq!(mid_weights, vec![i64::MAX, 5]);
        drop(mid);
        let mid_run = mid_writer.finish(None).unwrap();

        // Final merge with `r3` (-12) cancels back into valid i64 (`i64::MAX - 7`).
        let mut final_cur = MergeCursor::new(
            Arc::clone(&schema),
            vec![
                MergeRunSource::OnDisk(Arc::clone(&mid_run)),
                MergeRunSource::OnDisk(Arc::clone(&r3)),
            ],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("final", None),
        )
        .unwrap();
        let (eb, _) = final_cur.next_batch(&cancelled).unwrap().unwrap();
        assert_eq!(eb.num_rows(), 1);
        assert_eq!(eb.weights_slice().unwrap(), &[i64::MAX - 7]);
        drop(eb);
        assert!(final_cur.next_batch(&cancelled).unwrap().is_none());

        // Without r3, final merge (`split_overflow_pieces = false`) reports overflow cleanly.
        let mut overflow_cur = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(mid_run)],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("overflow", None),
        )
        .unwrap();
        assert!(matches!(
            overflow_cur.next_batch(&cancelled),
            Err(Error::SqlExec(msg)) if msg.contains("Z-set weight overflow")
        ));

        drop((final_cur, overflow_cur, r1, r2, r3));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mgr.active_file_count(), 0);
    }

    #[test]
    fn prefix_bounded_merge_skips_disk_blocks_at_or_past_exclusive_bound() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        // Build a 3-block disk run: block 0 has prefix 1, block 1 has prefix 2, block 2 has prefix 3.
        let make_block = |prefix_val: i64, suffix_vals: &[&str], ws: &[i64]| {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![prefix_val; suffix_vals.len()])),
                    Arc::new(StringViewArray::from(suffix_vals.to_vec())),
                ],
            )
            .unwrap();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(ws.to_vec())).unwrap();
            let mut row_keys = vec![Vec::new(); suffix_vals.len()];
            encode_sort_key_column(eb.batch.column(0).as_ref(), true, false, &mut row_keys)
                .unwrap();
            encode_sort_key_column(eb.batch.column(1).as_ref(), true, false, &mut row_keys)
                .unwrap();
            (eb, EncodedKeys::from_row_keys(&row_keys).unwrap())
        };

        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![
                    SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    },
                    SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    },
                ],
                true,
            ),
            &stats,
        )
        .unwrap();
        for (p, vs, ws) in [
            (1i64, &["a", "b"][..], &[1i64, 1][..]),
            (2i64, &["c", "d"][..], &[2i64, 3][..]),
            (3i64, &["e", "f"][..], &[4i64, 5][..]),
        ] {
            let (eb, keys) = make_block(p, vs, ws);
            writer.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
        }
        let disk_run = writer.finish(Some(&stats)).unwrap();

        // Corrupt block 0 and block 2 on disk! If prefix seek for prefix=2 ever reads block 0
        // or block 2, `read_block` will fail with `SpillCorrupt`.
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(disk_run.path())
                .unwrap();
            for b_idx in [0usize, 2usize] {
                let entry = &disk_run.index_entries()[b_idx];
                f.seek(SeekFrom::Start(entry.file_offset + 12)).unwrap();
                f.write_all(&[0xFF, 0xFF, 0xFF, 0xFF]).unwrap();
            }
        }

        // Also mix an in-memory run with prefix 1, 2 (cancelling "c"), and 3.
        let (ram_b1, ram_k1) = make_block(1, &["a"], &[10]);
        let (ram_b2, ram_k2) = make_block(2, &["c", "d"], &[-2, 1]);
        let (ram_b3, ram_k3) = make_block(3, &["e"], &[10]);
        let ram_rb = arrow_select::concat::concat_batches(
            &schema,
            [&ram_b1.batch, &ram_b2.batch, &ram_b3.batch],
        )
        .unwrap();
        let ram_eb =
            ExecBatch::with_weights(ram_rb, Int64Array::from(vec![10, -2, 1, 10])).unwrap();
        let mut ram_keys = EncodedKeys::new();
        for k in [&ram_k1, &ram_k2, &ram_k3] {
            for r in 0..k.len() {
                ram_keys.push_key(k.key_at(r)).unwrap();
            }
        }

        let mut prefix_2 = vec![Vec::new(); 1];
        encode_sort_key_column(&Int64Array::from(vec![2i64]), true, false, &mut prefix_2).unwrap();

        let mut cursor = MergeCursor::new_for_prefix(
            Arc::clone(&schema),
            vec![
                MergeRunSource::OnDisk(Arc::clone(&disk_run)),
                MergeRunSource::InMemory {
                    batch: ram_eb,
                    keys: ram_keys,
                },
            ],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            &prefix_2[0],
            mem.reserve("prefix_scan", None),
        )
        .unwrap();

        // Must decode ONLY block 1 (never touching corrupted blocks 0 or 2), cancel (2,"c"),
        // and emit only (2,"d") with weight 3 + 1 = 4!
        let mut got = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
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
                got.push((ks.value(i), vs.value(i).to_owned(), w));
            }
        }
        assert_eq!(got, vec![(2, "d".to_string(), 4)]);

        drop((cursor, disk_run));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mgr.active_file_count(), 0);
    }

    #[test]
    fn owned_encoded_keys_tracks_key_charge_independently_of_exec_batch() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let long = "K".repeat(512);
        let reader = make_sorted_run(
            &spill,
            &stats,
            &schema,
            &[1, 2, 3, 4],
            &[&long, &long, &long, &long],
            Some(&[1, 1, 1, 1]),
        );

        // Case 1: drop `ExecBatch` first (DistinctPrefixIter pattern) -> `OwnedEncodedKeys` keeps
        // its key bytes charged until dropped.
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(Arc::clone(&reader))],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("test_merge_keys", None),
        )
        .unwrap();
        let (eb, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
        drop(cursor);
        let key_charge = keys.reserved_bytes();
        assert!(key_charge > 0);
        drop(eb);
        assert_eq!(mem.used_bytes(), key_charge);
        drop(keys);
        assert_eq!(mem.used_bytes(), 0);

        // Case 2: drop `OwnedEncodedKeys` first -> key bytes release immediately while `eb` stays
        // charged until dropped.
        let mut cursor2 = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(reader)],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("test_merge_batch", None),
        )
        .unwrap();
        let (eb2, keys2) = cursor2.next_batch(&cancelled).unwrap().unwrap();
        drop(cursor2);
        let both_used = mem.used_bytes();
        let key_charge2 = keys2.reserved_bytes();
        drop(keys2);
        assert_eq!(mem.used_bytes(), both_used - key_charge2);
        assert!(mem.used_bytes() > 0);
        drop(eb2);
        assert_eq!(mem.used_bytes(), 0);
    }
}
