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
use arrow_select::concat::concat;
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
    spill_gather_row_bytes, spill_schema_bytes, spill_write_row_headroom,
};
use crate::exec::spill::workspace::{SpillWorkspace, admission_scope};
use crate::index::key::{
    TAG_NON_NULL, TAG_NULL, encode_ordered_bytes, encode_value, prefix_successor,
};
use crate::sql::types::ColumnReader;
use crate::types::{DataType, Value};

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

/// Hoisted per-batch typed Arrow column reader avoiding repeated dynamic downcasts and
/// `Value::VarChar` / `Value::VarBytes` heap allocations while encoding row payloads.
enum OwnedColumnReader {
    Bool(BooleanArray),
    Int32(Int32Array),
    Int64(Int64Array),
    UInt64(UInt64Array),
    Float32(Float32Array),
    Float64(Float64Array),
    Timestamp(TimestampMicrosecondArray),
    VarChar(StringViewArray),
    VarBytes(BinaryViewArray),
}

impl OwnedColumnReader {
    fn from_batch(batch: &RecordBatch) -> Result<Vec<Self>> {
        let mut out = Vec::with_capacity(batch.num_columns());
        for col in batch.columns() {
            let reader = match DataType::from_arrow_type(col.data_type()) {
                Some(DataType::Bool) => Self::Bool(
                    col.as_any()
                        .downcast_ref::<BooleanArray>()
                        .expect("BooleanArray")
                        .clone(),
                ),
                Some(DataType::Int32) => Self::Int32(
                    col.as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("Int32Array")
                        .clone(),
                ),
                Some(DataType::Int64) => Self::Int64(
                    col.as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64Array")
                        .clone(),
                ),
                Some(DataType::UInt64) => Self::UInt64(
                    col.as_any()
                        .downcast_ref::<UInt64Array>()
                        .expect("UInt64Array")
                        .clone(),
                ),
                Some(DataType::Float32) => Self::Float32(
                    col.as_any()
                        .downcast_ref::<Float32Array>()
                        .expect("Float32Array")
                        .clone(),
                ),
                Some(DataType::Float64) => Self::Float64(
                    col.as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("Float64Array")
                        .clone(),
                ),
                Some(DataType::Timestamp) => Self::Timestamp(
                    col.as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .expect("TimestampMicrosecondArray")
                        .clone(),
                ),
                Some(DataType::VarChar) => Self::VarChar(
                    col.as_any()
                        .downcast_ref::<StringViewArray>()
                        .expect("StringViewArray")
                        .clone(),
                ),
                Some(DataType::VarBytes) => Self::VarBytes(
                    col.as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .expect("BinaryViewArray")
                        .clone(),
                ),
                None => {
                    return Err(Error::Unsupported(format!(
                        "unsupported Arrow column type in SQL scan: {}",
                        col.data_type()
                    )));
                }
            };
            out.push(reader);
        }
        Ok(out)
    }

    #[inline]
    fn encode_at(&self, row: usize, out: &mut Vec<u8>) {
        match self {
            Self::Bool(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Bool(a.value(row)), out);
                }
            }
            Self::Int32(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Int32(a.value(row)), out);
                }
            }
            Self::Int64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Int64(a.value(row)), out);
                }
            }
            Self::UInt64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::UInt64(a.value(row)), out);
                }
            }
            Self::Float32(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Float32(a.value(row)), out);
                }
            }
            Self::Float64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Float64(a.value(row)), out);
                }
            }
            Self::Timestamp(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Timestamp(a.value(row)), out);
                }
            }
            Self::VarChar(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    out.push(TAG_NON_NULL);
                    encode_ordered_bytes(a.value(row).as_bytes(), out);
                }
            }
            Self::VarBytes(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    out.push(TAG_NON_NULL);
                    encode_ordered_bytes(a.value(row), out);
                }
            }
        }
    }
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
    /// Lazily constructed per-batch typed column readers for `ZSetConsolidate`.
    row_readers: Option<std::result::Result<Vec<OwnedColumnReader>, String>>,
}

enum RunCursorSource {
    InMemory,
    OnDisk {
        reader: Arc<RunFileReader>,
        next_block_idx: usize,
        loaded_block_idx: Option<usize>,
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
                        row_readers: None,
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
                    row_readers: None,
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
                        row_readers: None,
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
                    row_readers: None,
                })
            }
            MergeRunSource::OnDisk(reader) => {
                let mut cur = Self {
                    source: RunCursorSource::OnDisk {
                        reader,
                        next_block_idx: 0,
                        loaded_block_idx: None,
                    },
                    current_batch: None,
                    current_keys: None,
                    row_idx: 0,
                    block_reservation: None,
                    row_readers: None,
                };
                if let Some(target) = initial_seek {
                    cur.seek(target, upper_bound, None, reservation, 0)?;
                } else {
                    cur.load_next_block(upper_bound, reservation)?;
                }
                Ok(cur)
            }
        }
    }

    #[inline]
    fn has_active_row(&self, upper_bound: Option<&[u8]>) -> bool {
        let Some(keys) = self.current_keys.as_ref() else {
            return false;
        };
        if self.row_idx >= keys.len() {
            return false;
        }
        if let Some(hi) = upper_bound
            && keys.key_at(self.row_idx) >= hi
        {
            return false;
        }
        true
    }

    #[inline]
    fn current_key(&self) -> &[u8] {
        self.current_keys
            .as_ref()
            .expect("active heap run has loaded keys")
            .key_at(self.row_idx)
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
        self.row_readers = None;
        self.row_idx = 0;
        if let RunCursorSource::OnDisk {
            loaded_block_idx, ..
        } = &mut self.source
        {
            *loaded_block_idx = None;
        }
    }

    /// Charge of the decoded block this cursor can read again. Zero for an in-memory run, whose
    /// rows exist only here.
    fn disk_block_bytes(&self) -> usize {
        match (&self.source, &self.block_reservation) {
            (RunCursorSource::OnDisk { .. }, Some(charge)) => charge.reserved(),
            _ => 0,
        }
    }

    /// Leave this run without an active row. A decoded block of at most `park_bytes` stays
    /// loaded: sorted lookups often skip a run and then return to the same block.
    fn exhaust_disk(&mut self, park_bytes: usize) {
        let bytes = self.disk_block_bytes();
        match &self.current_keys {
            Some(keys) if bytes > 0 && bytes <= park_bytes => self.row_idx = keys.len(),
            _ => self.clear_disk_block(),
        }
        if let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
            ..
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
            ..
        } = &self.source
        else {
            return false;
        };
        reader.block_min_key_ge(*next_block_idx, hi)
    }

    /// True if this on-disk run has a remaining block that could legally repeat `key` (only
    /// possible when the run contains split pieces and the next block's minimum key is not
    /// strictly greater than `key`).
    #[inline]
    fn next_disk_block_may_repeat_key(&self, key: &[u8]) -> bool {
        match &self.source {
            RunCursorSource::InMemory => false,
            RunCursorSource::OnDisk {
                reader,
                next_block_idx,
                ..
            } => {
                *next_block_idx < reader.block_count()
                    && reader.has_split_pieces()
                    && !reader.block_min_key_gt(*next_block_idx, key)
            }
        }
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
            loaded_block_idx,
        } = &mut self.source
        else {
            return Ok(false);
        };

        let idx = *next_block_idx;
        if idx >= reader.block_count() {
            return Ok(false);
        }
        if let Some(hi) = upper_bound
            && reader.block_min_key_ge(idx, hi)
        {
            *next_block_idx = reader.block_count();
            return Ok(false);
        }
        let DecodedRunBlock {
            batch,
            keys,
            reservation: charge,
        } = reader.read_merge_head(idx, reservation.sibling("merge_disk_block"))?;
        let keys = keys.ok_or_else(|| Error::SpillCorrupt {
            path: reader.path().to_path_buf(),
            reason: format!("sorted merge block {idx} missing encoded keys"),
        })?;
        #[cfg(test)]
        crate::exec::profile::event("merge_block_load", charge.reserved());
        let charge = Arc::new(charge);
        self.current_batch = Some(batch.attach_shared_reservation(Arc::clone(&charge), false));
        self.current_keys = Some(Arc::new(keys));
        self.block_reservation = Some(charge);
        *loaded_block_idx = Some(idx);
        *next_block_idx = idx + 1;
        Ok(true)
    }

    fn encode_current_row_payload(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if self.row_readers.is_none() {
            let batch = &self.current_batch.as_ref().unwrap().batch;
            let built = match OwnedColumnReader::from_batch(batch) {
                Ok(readers) => Ok(readers),
                Err(Error::Unsupported(msg)) => Err(msg),
                Err(e) => return Err(e),
            };
            self.row_readers = Some(built);
        }
        match self.row_readers.as_ref().unwrap() {
            Ok(readers) => {
                for reader in readers {
                    reader.encode_at(self.row_idx, out);
                }
                Ok(())
            }
            Err(msg) => Err(Error::Unsupported(msg.clone())),
        }
    }

    /// Position this cursor at the first row whose encoded key is `>= target_key` (and `< upper_bound`).
    fn seek(
        &mut self,
        target_key: &[u8],
        upper_bound: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        reservation: &MemoryReservation,
        park_bytes: usize,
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
                RunCursorSource::OnDisk { .. } => self.exhaust_disk(park_bytes),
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
                loaded_block_idx,
            } => {
                if let Some(pfx) = bloom_prefix
                    && !reader.may_contain_prefix(pfx)
                {
                    self.exhaust_disk(park_bytes);
                    return Ok(());
                }
                if let Some(block_idx) = reader.seek_block(target_key)? {
                    // Reuse the already-decoded block when consecutive sorted seeks land on it.
                    if *loaded_block_idx == Some(block_idx)
                        && let Some(keys) = &self.current_keys
                    {
                        let pos = binary_search_keys(keys, target_key);
                        if pos < keys.len() {
                            if let Some(hi) = upper_bound
                                && keys.key_at(pos) >= hi
                            {
                                self.exhaust_disk(park_bytes);
                            } else {
                                self.row_idx = pos;
                                *next_block_idx = block_idx + 1;
                            }
                            return Ok(());
                        }
                        *next_block_idx = block_idx + 1;
                    } else {
                        *next_block_idx = block_idx;
                    }
                    while self.load_next_block(upper_bound, reservation)? {
                        if let Some(keys) = &self.current_keys {
                            let pos = binary_search_keys(keys, target_key);
                            if pos < keys.len() {
                                if let Some(hi) = upper_bound
                                    && keys.key_at(pos) >= hi
                                {
                                    self.exhaust_disk(park_bytes);
                                } else {
                                    self.row_idx = pos;
                                }
                                return Ok(());
                            }
                        }
                    }
                } else {
                    self.exhaust_disk(park_bytes);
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

/// Index-based min-heap over active run cursors ordered by `(current_key, run_idx)`.
///
/// Stores only `run_idx: usize` (zero `Arc::clone` / atomic refcount churn per row).
struct RunMinHeap {
    entries: Vec<usize>,
}

impl RunMinHeap {
    fn with_capacity(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    fn clear(&mut self) {
        self.entries.clear();
    }

    #[inline]
    fn peek(&self) -> Option<usize> {
        self.entries.first().copied()
    }

    #[inline]
    fn less(runs: &[RunCursor], a: usize, b: usize) -> bool {
        match runs[a].current_key().cmp(runs[b].current_key()) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => a < b,
        }
    }

    #[inline]
    fn push(&mut self, run_idx: usize, runs: &[RunCursor]) {
        let mut idx = self.entries.len();
        self.entries.push(run_idx);
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if Self::less(runs, self.entries[idx], self.entries[parent]) {
                self.entries.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn sift_down(&mut self, mut idx: usize, runs: &[RunCursor]) {
        let len = self.entries.len();
        loop {
            let left = idx * 2 + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let smallest =
                if right < len && Self::less(runs, self.entries[right], self.entries[left]) {
                    right
                } else {
                    left
                };
            if Self::less(runs, self.entries[smallest], self.entries[idx]) {
                self.entries.swap(idx, smallest);
                idx = smallest;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn pop(&mut self, runs: &[RunCursor]) -> Option<usize> {
        if self.entries.is_empty() {
            return None;
        }
        let top = self.entries.swap_remove(0);
        if !self.entries.is_empty() {
            self.sift_down(0, runs);
        }
        Some(top)
    }

    /// Re-establish heap order after advancing the root run in place without pop+push.
    #[inline]
    fn replace_top(&mut self, runs: &[RunCursor]) {
        debug_assert!(!self.entries.is_empty());
        self.sift_down(0, runs);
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

    /// Fund a raw sort consumer before loading its first head. The refill and first
    /// output remain protected across pulls.
    pub(crate) fn new_raw_disk(
        schema: SchemaRef,
        readers: &[Arc<RunFileReader>],
        target_batch_size: usize,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let _scope = admission_scope("merge", "raw_open");
        let budget = MergePassBudget::for_readers(readers);
        let mut workspace = SpillWorkspace::new(&reservation, "merge_raw_workspace");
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
        let mut bound_reservation = reservation.sibling("merge_upper_bound");
        bound_reservation.try_grow(bound_bytes)?;
        reservation.try_grow(Self::run_overhead_bytes(run_count))?;
        let mut runs = Vec::with_capacity(run_count);
        let mut heap = RunMinHeap::with_capacity(run_count);
        for (run_idx, src) in sources.into_iter().enumerate() {
            let cur =
                RunCursor::from_source(src, initial_seek, upper_bound.as_deref(), &reservation)?;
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
        self.seek_runs(target_key, None, &mut || Ok(()))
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
        self.seek_runs(prefix, Some(prefix), &mut || Ok(()))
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
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        self.heap.clear();
        self.pending_run = None;
        let upper = self.upper_bound.as_deref();
        // Blocks kept for later lookups use at most about a quarter of the memory that is free
        // without them.
        let park_bytes = match bloom_prefix {
            Some(_) => {
                let kept: usize = (self.runs.iter()).map(RunCursor::disk_block_bytes).sum();
                let free = self.reservation.available_bytes().saturating_add(kept);
                (free / 4).saturating_sub(kept)
            }
            None => 0,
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
                    let excluded = upper.is_some_and(|hi| target_key >= hi)
                        || bloom_prefix.is_some_and(|pfx| !reader.may_contain_prefix(pfx));
                    loaded_block_idx.is_some()
                        && (excluded || *loaded_block_idx == reader.seek_block(target_key)?)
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

    pub(crate) fn next_raw_batch_headroom(&self) -> usize {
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
            && let Some(row_bound) = reader.block_gather_row_bound_at(*next_block_idx)
        {
            // Either the replacement block or the smallest already loaded head can supply
            // the first output row after the refill.
            let pending_row = row_bound.saturating_add(RAW_GATHER_ROW_OVERHEAD);
            let gather = self
                .raw_gather_metadata_bytes()
                .saturating_add(pending_row.max(loaded_row.unwrap_or_default()));
            return reader
                .retained_block_headroom_at(*next_block_idx, gather)
                .unwrap_or(0);
        }
        loaded_row.map_or(0, |row| {
            self.raw_gather_metadata_bytes().saturating_add(row)
        })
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
            crate::cdc::codec::note_scan_output_key_built();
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

    fn next_batch_spine_consolidate_keyed(
        &mut self,
        split_overflow_pieces: bool,
        check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let mut keys = EncodedKeys::new();
        let Some((batch, keys_res)) = self.next_batch_spine_consolidate(
            split_overflow_pieces,
            Some(&mut keys),
            check_cancelled,
        )?
        else {
            return Ok(None);
        };
        let owned_keys = match keys_res {
            Some(res) => OwnedEncodedKeys::with_reservation(keys, res),
            None => OwnedEncodedKeys::new(keys),
        };
        Ok(Some((batch, owned_keys)))
    }

    fn next_batch_spine_consolidate(
        &mut self,
        split_overflow_pieces: bool,
        out_keys: Option<&mut EncodedKeys>,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        let result =
            self.assemble_spine_batch(split_overflow_pieces, out_keys, &mut check_cancelled);
        if result.is_err() {
            self.spine_pending = None;
            self.clear_position();
        }
        result
    }

    fn materialize_pending_spine_key(
        &self,
        src_batch: &RecordBatch,
        src_row: usize,
        key: &[u8],
        acc: i128,
        sum_complete: bool,
        mut key_mem: MemoryReservation,
    ) -> Result<Box<PendingSpineKey>> {
        let gather_bytes = self
            .raw_gather_metadata_bytes()
            .saturating_add(spill_gather_row_bytes(src_batch, src_row))
            .saturating_add(RAW_GATHER_ROW_OVERHEAD)
            .saturating_add(view_selection_scratch(src_batch));
        let admit_bytes = key
            .len()
            .saturating_add(size_of::<PendingSpineKey>())
            .saturating_add(gather_bytes);
        if admit_bytes > key_mem.reserved() {
            key_mem.try_grow(admit_bytes - key_mem.reserved())?;
        }
        let rep_batch = gather_interleaved(
            &self.schema,
            std::slice::from_ref(src_batch),
            &[(0, src_row)],
        )?;
        let key_box: Box<[u8]> = key.into();
        let rep_live = key_box
            .len()
            .saturating_add(size_of::<PendingSpineKey>())
            .saturating_add(record_batch_memory_bytes(&rep_batch))
            .saturating_add(
                rep_batch
                    .num_columns()
                    .saturating_mul(size_of::<Arc<dyn Array>>()),
            );
        key_mem.resize(rep_live)?;
        Ok(Box::new(PendingSpineKey {
            key: key_box,
            rep_batch,
            acc,
            sum_complete,
            memory: key_mem,
        }))
    }

    fn assemble_spine_batch(
        &mut self,
        split_overflow_pieces: bool,
        mut out_keys: Option<&mut EncodedKeys>,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        check_cancelled()?;
        if self.spine_pending.is_none() {
            self.refill_pending_run()?;
            if self.heap.is_empty() {
                return Ok(None);
            }
        }
        let num_runs = self.runs.len();
        let mut output_memory = self.reservation.sibling("merge_spine_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut src_batches: Vec<RecordBatch> = Vec::new();
        let mut src_charges: Vec<Option<Arc<MemoryReservation>>> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut done_chunks: Vec<RecordBatch> = Vec::new();
        let mut done_chunk_bytes: usize = 0;
        let mut weights: Vec<i64> = Vec::new();

        let schema = Arc::clone(&self.schema);
        let flush_picks_to_chunks = |picks: &mut Vec<(usize, usize)>,
                                     src_batches: &mut Vec<RecordBatch>,
                                     src_charges: &mut Vec<Option<Arc<MemoryReservation>>>,
                                     active_slot: &mut [Option<usize>],
                                     done_chunks: &mut Vec<RecordBatch>,
                                     done_chunk_bytes: &mut usize,
                                     weights: &[i64],
                                     out_keys: &Option<&mut EncodedKeys>,
                                     output_memory: &mut MemoryReservation|
         -> Result<()> {
            if picks.is_empty() {
                src_batches.clear();
                src_charges.clear();
                active_slot.fill(None);
                return Ok(());
            }
            let chunk = gather_interleaved(&schema, src_batches, picks)?;
            *done_chunk_bytes = done_chunk_bytes.saturating_add(record_batch_memory_bytes(&chunk));
            done_chunks.push(chunk);
            picks.clear();
            src_batches.clear();
            src_charges.clear();
            active_slot.fill(None);
            let live_keys = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
            let live_weights = weights.len().saturating_mul(size_of::<i64>());
            let target_res = (*done_chunk_bytes)
                .saturating_add(live_keys)
                .saturating_add(live_weights)
                .saturating_add(256);
            if output_memory.reserved() > target_res {
                output_memory.shrink(output_memory.reserved() - target_res);
            }
            Ok(())
        };

        'outer: while weights.len() < self.target_batch_size {
            check_cancelled()?;
            let have_rows = !weights.is_empty();

            // Slow path: continue a pending key carried across a batch or disk-block boundary.
            if let Some(mut pending) = self.spine_pending.take() {
                let mut paused_on_mem = false;
                while !pending.sum_complete {
                    check_cancelled()?;
                    if let Some(pr) = self.pending_run {
                        if !picks.is_empty() && active_slot[pr].is_some() {
                            flush_picks_to_chunks(
                                &mut picks,
                                &mut src_batches,
                                &mut src_charges,
                                &mut active_slot,
                                &mut done_chunks,
                                &mut done_chunk_bytes,
                                &weights,
                                &out_keys,
                                &mut output_memory,
                            )?;
                        }
                        match self.refill_pending_run() {
                            Ok(()) => active_slot[pr] = None,
                            Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => {
                                paused_on_mem = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    let matches = self
                        .heap
                        .peek()
                        .is_some_and(|r| self.runs[r].current_key() == pending.key.as_ref());
                    if !matches {
                        pending.sum_complete = true;
                        break;
                    }
                    let r = self.heap.peek().unwrap();
                    let w = i128::from(self.runs[r].current_weight());
                    pending.acc = pending.acc.checked_add(w).ok_or_else(|| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    self.advance_heap_top();
                }
                if paused_on_mem {
                    self.spine_pending = Some(pending);
                    break;
                }
                if pending.acc == 0 {
                    self.skipped_cancelled_keys += 1;
                    continue;
                }
                let key_len = if out_keys.is_some() {
                    pending.key.len()
                } else {
                    0
                };
                if !split_overflow_pieces {
                    let w = i64::try_from(pending.acc).map_err(|_| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                        .saturating_add(key_len)
                        .saturating_add(64);
                    let total_row_bytes =
                        gather_copy_bytes.saturating_add(pending.memory.reserved());
                    if have_rows
                        && (output_memory.reserved().saturating_add(total_row_bytes)
                            > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(pending.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.spine_pending = Some(pending);
                        break;
                    }
                    let grown = if have_rows {
                        output_memory.try_grow_optional(gather_copy_bytes)
                    } else {
                        output_memory.try_grow(gather_copy_bytes)
                    };
                    if let Err(err) = grown {
                        if matches!(err, Error::MemoryLimitExceeded { .. }) && have_rows {
                            self.spine_pending = Some(pending);
                            break;
                        }
                        return Err(err);
                    }
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(&pending.key)?;
                    }
                    let slot = src_batches.len();
                    src_batches.push(pending.rep_batch);
                    src_charges.push(None);
                    picks.push((slot, 0));
                    weights.push(w);
                    output_memory.absorb(&mut pending.memory);
                } else {
                    let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                        .saturating_add(key_len)
                        .saturating_add(64);
                    let slot = src_batches.len();
                    let mut pushed_slot = false;
                    while pending.acc != 0 && weights.len() < self.target_batch_size {
                        if !weights.is_empty()
                            && (output_memory.reserved().saturating_add(gather_copy_bytes)
                                > self.output_limit
                                || out_keys.as_ref().is_some_and(|k| {
                                    k.bytes.len().saturating_add(pending.key.len())
                                        > u32::MAX as usize
                                }))
                        {
                            break;
                        }
                        let grown = if weights.is_empty() {
                            output_memory.try_grow(gather_copy_bytes)
                        } else {
                            output_memory.try_grow_optional(gather_copy_bytes)
                        };
                        if let Err(err) = grown {
                            if matches!(err, Error::MemoryLimitExceeded { .. })
                                && !weights.is_empty()
                            {
                                break;
                            }
                            return Err(err);
                        }
                        if !pushed_slot {
                            src_batches.push(pending.rep_batch.clone());
                            src_charges.push(None);
                            pushed_slot = true;
                        }
                        let piece = if pending.acc > i128::from(i64::MAX) {
                            i64::MAX
                        } else if pending.acc < i128::from(i64::MIN) {
                            i64::MIN
                        } else {
                            pending.acc as i64
                        };
                        pending.acc -= i128::from(piece);
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&pending.key)?;
                        }
                        picks.push((slot, 0));
                        weights.push(piece);
                    }
                    if pending.acc != 0 {
                        self.spine_pending = Some(pending);
                        break;
                    }
                    output_memory.absorb(&mut pending.memory);
                }
                continue;
            }

            // Fast path: single-pass gather referencing source blocks directly (zero per-key
            // `interleave`, zero per-key `.gc()`, zero allocations for cancelled keys).
            if let Some(pr) = self.pending_run {
                if !picks.is_empty() && active_slot[pr].is_some() {
                    if output_memory.reserved() >= self.output_limit / 2 {
                        break;
                    }
                    flush_picks_to_chunks(
                        &mut picks,
                        &mut src_batches,
                        &mut src_charges,
                        &mut active_slot,
                        &mut done_chunks,
                        &mut done_chunk_bytes,
                        &weights,
                        &out_keys,
                        &mut output_memory,
                    )?;
                }
                match self.refill_pending_run() {
                    Ok(()) => active_slot[pr] = None,
                    Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => break,
                    Err(err) => return Err(err),
                }
            }
            let Some(top_run) = self.heap.peek() else {
                break;
            };
            let rep_row = self.runs[top_run].row_idx;
            let key_len = self.runs[top_run].current_key().len();
            let row_payload_bytes = spill_gather_row_bytes(
                &self.runs[top_run]
                    .current_batch
                    .as_ref()
                    .expect("heap item references loaded run batch")
                    .batch,
                rep_row,
            );
            let emit_row_bytes = row_payload_bytes
                .saturating_add(if out_keys.is_some() { key_len + 4 } else { 0 })
                .saturating_add(RAW_GATHER_ROW_OVERHEAD);
            if have_rows
                && (output_memory.reserved().saturating_add(emit_row_bytes) > self.output_limit
                    || out_keys
                        .as_ref()
                        .is_some_and(|k| k.bytes.len().saturating_add(key_len) > u32::MAX as usize))
            {
                break;
            }
            let grown = if have_rows {
                output_memory.try_grow_optional(emit_row_bytes)
            } else {
                output_memory.try_grow(emit_row_bytes)
            };
            if let Err(err) = grown {
                if matches!(err, Error::MemoryLimitExceeded { .. }) && have_rows {
                    break;
                }
                return Err(err);
            }

            let rep_keys = Arc::clone(self.runs[top_run].current_keys.as_ref().unwrap());
            let rep_batch = self.runs[top_run]
                .current_batch
                .as_ref()
                .unwrap()
                .batch
                .clone();
            let rep_charge = self.runs[top_run].block_reservation.clone();
            let rep_key: &[u8] = rep_keys.key_at(rep_row);
            let mut acc = i128::from(self.runs[top_run].current_weight());
            self.advance_heap_top();

            let mut exhausted_after_emit = false;
            loop {
                while let Some(r) = self.heap.peek() {
                    if self.runs[r].current_key() != rep_key {
                        break;
                    }
                    // If one run already hit end-of-block, do not overwrite `self.pending_run`
                    // before handling it.
                    if self.pending_run.is_some() && self.is_on_disk_block_tail(r) {
                        break;
                    }
                    let w = i128::from(self.runs[r].current_weight());
                    acc = acc.checked_add(w).ok_or_else(|| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    self.advance_heap_top();
                }
                let Some(pr) = self.pending_run else {
                    break;
                };
                // If `pr` cannot repeat `rep_key` in its next disk block (standard consolidated
                // run without split pieces across the boundary) and no other run in the heap
                // still holds `rep_key`, `rep_key` is already complete!
                let heap_still_matches = self
                    .heap
                    .peek()
                    .is_some_and(|r| self.runs[r].current_key() == rep_key);
                if !heap_still_matches && !self.runs[pr].next_disk_block_may_repeat_key(rep_key) {
                    exhausted_after_emit = true;
                    break;
                }
                // Otherwise a split-piece key or simultaneous block tail needs `pr` refilled.
                if pr != top_run && active_slot[pr].is_none() {
                    match self.refill_pending_run() {
                        Ok(()) => continue,
                        Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => {}
                        Err(err) => return Err(err),
                    }
                }
                let key_mem = output_memory.try_split_off(emit_row_bytes, "merge_spine_key");
                let pending = self.materialize_pending_spine_key(
                    &rep_batch, rep_row, rep_key, acc, false, key_mem,
                )?;
                drop((rep_batch, rep_keys, rep_charge));
                self.spine_pending = Some(pending);
                if !weights.is_empty() {
                    break 'outer;
                }
                continue 'outer;
            }

            if acc == 0 {
                self.skipped_cancelled_keys += 1;
                output_memory.shrink(emit_row_bytes);
                continue;
            }

            let slot = match active_slot[top_run] {
                Some(s) => s,
                None => {
                    let s = src_batches.len();
                    src_batches.push(rep_batch.clone());
                    src_charges.push(rep_charge.clone());
                    active_slot[top_run] = Some(s);
                    s
                }
            };

            if !split_overflow_pieces {
                let w = i64::try_from(acc).map_err(|_| {
                    Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                })?;
                if let Some(keys) = &mut out_keys {
                    keys.push_key(rep_key)?;
                }
                picks.push((slot, rep_row));
                weights.push(w);
            } else if let Ok(w) = i64::try_from(acc) {
                if let Some(keys) = &mut out_keys {
                    keys.push_key(rep_key)?;
                }
                picks.push((slot, rep_row));
                weights.push(w);
            } else {
                // Rare: `|acc| > i64::MAX` split across signed `i64` pieces referencing `(slot, rep_row)`.
                let mut first_piece = true;
                while acc != 0 && weights.len() < self.target_batch_size {
                    if !first_piece {
                        if output_memory.reserved().saturating_add(emit_row_bytes)
                            > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(rep_key.len()) > u32::MAX as usize
                            })
                        {
                            break;
                        }
                        // Optional: this branch only runs once rows are collected.
                        if let Err(err) = output_memory.try_grow_optional(emit_row_bytes) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) {
                                break;
                            }
                            return Err(err);
                        }
                    }
                    first_piece = false;
                    let piece = if acc > i128::from(i64::MAX) {
                        i64::MAX
                    } else if acc < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        acc as i64
                    };
                    acc -= i128::from(piece);
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(rep_key)?;
                    }
                    picks.push((slot, rep_row));
                    weights.push(piece);
                }
                if acc != 0 {
                    let key_mem = self.reservation.sibling("merge_spine_key");
                    let pending = self.materialize_pending_spine_key(
                        &rep_batch, rep_row, rep_key, acc, true, key_mem,
                    )?;
                    self.spine_pending = Some(pending);
                    break;
                }
            }
            if exhausted_after_emit && output_memory.reserved() >= self.output_limit / 2 {
                break;
            }
        }

        if weights.is_empty() {
            return Ok(None);
        }
        check_cancelled()?;
        let rb = if done_chunks.is_empty() {
            let gathered = gather_interleaved(&self.schema, &src_batches, &picks)?;
            drop(picks);
            drop(src_batches);
            drop(src_charges);
            drop(active_slot);
            gathered
        } else {
            if !picks.is_empty() {
                done_chunks.push(gather_interleaved(&self.schema, &src_batches, &picks)?);
            }
            drop(picks);
            drop(src_batches);
            drop(src_charges);
            drop(active_slot);
            if done_chunks.len() == 1 {
                done_chunks.pop().unwrap()
            } else if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), weights.len())?
            } else {
                let c = arrow_select::concat::concat_batches(&self.schema, &done_chunks)?;
                compact_owned_byte_view_record_batch(c)?
            }
        };
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        let batch_bytes = exec_batch_memory_bytes(&batch);
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
        if out_keys.as_deref().is_some_and(|k| !k.is_empty()) {
            crate::cdc::codec::note_scan_output_key_built();
        }
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = out_keys
            .is_some()
            .then(|| output_memory.try_split_off(keys_bytes, "merge_spine_output_keys"));
        Ok(Some((batch.attach_reservation(output_memory), keys_res)))
    }

    fn next_batch_consolidate_keyed(
        &mut self,
        check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let mut keys = EncodedKeys::new();
        let Some((batch, keys_res)) =
            self.next_batch_consolidate(Some(&mut keys), check_cancelled)?
        else {
            return Ok(None);
        };
        let owned_keys = match keys_res {
            Some(res) => OwnedEncodedKeys::with_reservation(keys, res),
            None => OwnedEncodedKeys::new(keys),
        };
        Ok(Some((batch, owned_keys)))
    }

    fn next_batch_consolidate(
        &mut self,
        out_keys: Option<&mut EncodedKeys>,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        let result = self.assemble_zset_batch(out_keys, &mut check_cancelled);
        if result.is_err() {
            self.zset_group = None;
            self.clear_position();
        }
        result
    }

    fn assemble_zset_batch(
        &mut self,
        mut out_keys: Option<&mut EncodedKeys>,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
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

        while batches.len() < self.target_batch_size {
            check_cancelled()?;
            let mut group = match self.zset_group.take() {
                Some(group) => group,
                None => {
                    let Some(r) = self.heap.peek() else { break };
                    let key_bytes = self.runs[r].current_key();
                    let mut key_memory = self.reservation.sibling("merge_zset_key");
                    let group_bytes = size_of::<ZSetGroup>().saturating_add(key_bytes.len());
                    if let Err(error) = key_memory.try_grow(group_bytes) {
                        if batches.is_empty() {
                            return Err(error);
                        }
                        break;
                    }
                    Box::new(ZSetGroup {
                        key: key_bytes.into(),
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
            if let Some(row) = window.rows.last_mut() {
                if row.weight == 0 {
                    let row = window.rows.pop().unwrap();
                    drop(row.batch);
                    window.memory.shrink(row.bytes);
                } else if !self.split_zset_overflow {
                    let w = i64::try_from(row.weight).map_err(|_| {
                        Error::SqlExec(
                            "Z-set weight overflow during MergeCursor consolidation".into(),
                        )
                    })?;
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(row.bytes) > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(group.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.zset_group = Some(group);
                        break;
                    }
                    let row = window.rows.pop().unwrap();
                    output_memory.absorb(&mut window.memory.split_off(row.bytes));
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(&group.key)?;
                    }
                    picks.push((batches.len(), 0));
                    batches.push(row.batch);
                    weights.push(w);
                } else {
                    // Intermediate `reduce_sorted_runs` split emission for `ZSetConsolidate`.
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(row.bytes) > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(group.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.zset_group = Some(group);
                        break;
                    }
                    let piece = if row.weight > i128::from(i64::MAX) {
                        i64::MAX
                    } else if row.weight < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        row.weight as i64
                    };
                    row.weight -= i128::from(piece);
                    if row.weight == 0 {
                        let row = window.rows.pop().unwrap();
                        output_memory.absorb(&mut window.memory.split_off(row.bytes));
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&group.key)?;
                        }
                        picks.push((batches.len(), 0));
                        batches.push(row.batch);
                        weights.push(piece);
                    } else {
                        let grown = if batches.is_empty() {
                            output_memory.try_grow(row.bytes)
                        } else {
                            output_memory.try_grow_optional(row.bytes)
                        };
                        if let Err(err) = grown {
                            row.weight += i128::from(piece);
                            if matches!(err, Error::MemoryLimitExceeded { .. })
                                && !batches.is_empty()
                            {
                                self.zset_group = Some(group);
                                break;
                            }
                            return Err(err);
                        }
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&group.key)?;
                        }
                        picks.push((batches.len(), 0));
                        batches.push(row.batch.clone());
                        weights.push(piece);
                    }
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
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
        if out_keys.as_deref().is_some_and(|k| !k.is_empty()) {
            crate::cdc::codec::note_scan_output_key_built();
        }
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = out_keys
            .is_some()
            .then(|| output_memory.try_split_off(keys_bytes, "merge_zset_output_keys"));
        Ok(Some((batch.attach_reservation(output_memory), keys_res)))
    }

    fn prepare_zset_window(
        &mut self,
        group: &mut ZSetGroup,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut candidate_limit = usize::MAX;
        loop {
            if group.rewind {
                self.seek_runs(&group.key, None, check_cancelled)?;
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
            self.scan_zset_group(&group.key, 0, check_cancelled, |cursor, run_idx, pos| {
                if pos < start {
                    return Ok(true);
                }
                if let Some(error) = singleton_error.take() {
                    return Err(error);
                }
                let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                let identity = match cursor.zset_identity(run_idx, &mut scratch) {
                    Ok(identity) => identity,
                    Err(error @ Error::Unsupported(_)) if pos == 0 => {
                        // An isolated key can pass through any Arrow payload supported by
                        // gathering. Require identity encoding only if another row shares it.
                        singleton_error = Some(error);
                        if cursor.runs[run_idx].current_weight() == 0 {
                            return Ok(true);
                        }
                        return cursor.admit_zset_candidate(candidates, None, run_idx, true);
                    }
                    Err(error) => return Err(error),
                };
                if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                    if start == 0 {
                        let weight = cursor.runs[run_idx].current_weight();
                        add_zset_weight(&mut candidates.window.rows[idx].weight, weight)?;
                    }
                    return Ok(true);
                }
                if candidates.window.rows.len() == candidate_limit {
                    return Ok(false);
                }
                cursor.admit_zset_candidate(candidates, Some(identity), run_idx, start == 0)
            })?;

        // The normal case reduces each group in one pass. A group that exceeds the budget
        // uses contiguous windows of input ordinals. Replay skips identities already seen
        // before the current window and sums selected identities through the end of the key.
        // This takes extra passes only for hot keys and preserves first-seen order.
        let reduction_start = if start == 0 {
            boundary
        } else {
            self.seek_runs(&group.key, None, check_cancelled)?;
            Some(0)
        };
        if let Some(reduction_start) = reduction_start {
            self.scan_zset_group(
                &group.key,
                reduction_start,
                check_cancelled,
                |cursor, run_idx, pos| {
                    if !candidates.index.is_empty() {
                        let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                        let identity = cursor.zset_identity(run_idx, &mut scratch)?;
                        if pos < start {
                            candidates.index.remove(identity.as_slice());
                        } else if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                            let weight = cursor.runs[run_idx].current_weight();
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
        mut visit: impl FnMut(&mut Self, usize, usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        loop {
            check_cancelled()?;
            self.refill_pending_run()?;
            let Some(run_idx) = self
                .heap
                .peek()
                .filter(|&r| self.runs[r].current_key() == key)
            else {
                return Ok(None);
            };
            if !visit(self, run_idx, ordinal)? {
                return Ok(Some(ordinal));
            }
            self.advance_heap_top();
            ordinal += 1;
        }
    }

    fn zset_identity(
        &mut self,
        run_idx: usize,
        scratch: &mut MemoryReservation,
    ) -> Result<Vec<u8>> {
        let row_idx = self.runs[run_idx].row_idx;
        let row_bytes = {
            let batch = &self.runs[run_idx].current_batch.as_ref().unwrap().batch;
            spill_gather_row_bytes(batch, row_idx)
        };
        // Byte escaping can double the encoded width.
        scratch.try_grow(row_bytes.saturating_mul(3))?;
        let mut identity = Vec::with_capacity(row_bytes.saturating_mul(2));
        self.runs[run_idx].encode_current_row_payload(&mut identity)?;
        Ok(identity)
    }

    fn admit_zset_candidate(
        &self,
        candidates: &mut ZSetCandidates,
        identity: Option<Vec<u8>>,
        run_idx: usize,
        accumulate: bool,
    ) -> Result<bool> {
        let row_idx = self.runs[run_idx].row_idx;
        let batch = &self.runs[run_idx].current_batch.as_ref().unwrap().batch;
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
            .raw_gather_row_bytes_for(run_idx, row_idx, true)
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
        let compact =
            gather_interleaved(&self.schema, std::slice::from_ref(batch), &[(0, row_idx)])?;
        let bytes = record_batch_memory_bytes(&compact)
            .saturating_add(
                compact
                    .num_columns()
                    .saturating_mul(size_of::<Arc<dyn Array>>()),
            )
            .saturating_add(output_bytes);
        memory.resize(before.saturating_add(entry_bytes).saturating_add(bytes))?;
        let weight = if accumulate {
            i128::from(self.runs[run_idx].current_weight())
        } else {
            0i128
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

/// Rows below which a range copy saves nothing over `interleave`.
const MIN_RANGE_WINNERS: usize = 64;
/// Ranges a gather may copy. It also bounds the slices and buffer lists that `concat` holds.
const MAX_WINNER_RANGES: usize = 8;

/// Split `picks` into `(batch, start, len)` ranges when a few long ranges cover them, as when
/// runs barely overlap or one run is left. The rows are then copied as blocks. The output is
/// still owned, so a decoded block is never kept alive by a slice of it.
fn contiguous_winners(picks: &[(usize, usize)]) -> Option<Vec<(usize, usize, usize)>> {
    #[cfg(test)]
    if crate::exec::profile::reference() {
        return None;
    }
    if picks.len() < MIN_RANGE_WINNERS {
        return None;
    }
    let mut ranges: Vec<(usize, usize, usize)> = Vec::with_capacity(MAX_WINNER_RANGES);
    for &(batch, row) in picks {
        if let Some((b, start, len)) = ranges.last_mut()
            && *b == batch
            && *start + *len == row
        {
            *len += 1;
        } else if ranges.len() == MAX_WINNER_RANGES {
            return None;
        } else {
            ranges.push((batch, row, 1));
        }
    }
    Some(ranges)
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
    if let Some(ranges) = contiguous_winners(picks) {
        #[cfg(test)]
        crate::exec::profile::event("merge_ranges", picks.len());
        // `concat` of one array returns a slice of it, which would keep the decoded block alive
        // after its charge is gone.
        if let [(b, start, len)] = ranges[..] {
            let rows = ExecBatch::new(batches[b].clone()).detach_rows_direct(start, len)?;
            let cols = rows.batch.columns().to_vec();
            return Ok(RecordBatch::try_new(Arc::clone(schema), cols)?);
        }
        for c in 0..num_cols {
            let parts = ranges
                .iter()
                .map(|&(b, start, len)| batches[b].column(c).slice(start, len))
                .collect::<Vec<_>>();
            let parts = parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
            cols.push(concat(&parts)?);
        }
        let rb = RecordBatch::try_new(Arc::clone(schema), cols)?;
        return compact_owned_byte_view_record_batch(rb);
    }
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

/// Mandatory admissions inside a merge. Optional rows and index growth are admitted
/// against unprotected bytes by their existing callers.
const MERGE_PASS_LABELS: &[&str] = &[
    "merge_reduce",
    "spool_sorted_merge",
    "sort_validate_merge",
    "merge_sources",
    "merge_disk_block",
    "merge_output",
    "merge_spine_output",
    "merge_spine_key",
    "merge_zset_output",
    "merge_zset_key",
    "merge_zset_window",
    "merge_zset_identity",
    "merge_run_index",
    "spill_encode",
    "spill_write_slice",
    "spill_index_entry",
    "spill_index_paging",
    "spill_schema",
];

#[derive(Clone, Copy, Default)]
struct MergePassBudget {
    runs: usize,
    heads: usize,
    io: usize,
    row: usize,
    key: usize,
    weighted: bool,
}

impl MergePassBudget {
    fn for_readers(readers: &[Arc<RunFileReader>]) -> Self {
        let mut budget = Self::default();
        for reader in readers {
            budget.include(reader);
        }
        budget
    }

    fn include(&mut self, run: &RunFileReader) {
        let (row, key) = run.merge_row_bounds();
        self.runs += 1;
        self.heads = self.heads.saturating_add(run.max_decoded_block_bytes());
        self.io = self.io.max(run.max_block_bytes());
        self.row = self.row.max(row);
        self.key = self.key.max(key);
        self.weighted |= run.has_weights();
    }

    fn required(self, schema: &SchemaRef, keyed: bool, write: bool) -> usize {
        let gather = schema
            .fields()
            .len()
            .saturating_mul(384)
            .saturating_add(self.runs.saturating_mul(128))
            .saturating_add(384)
            .saturating_add(self.row)
            .saturating_add(if keyed { self.key.saturating_mul(2) } else { 0 });
        let writer = if write {
            spill_write_row_headroom(schema.fields().len(), self.row.saturating_add(self.key))
                .saturating_add(self.key.saturating_mul(3))
                .saturating_add(spill_schema_bytes(schema))
                .saturating_add(2048)
        } else {
            0
        };
        self.heads
            .saturating_add(MergeCursor::run_overhead_bytes(self.runs))
            .saturating_add(self.runs.saturating_mul(size_of::<MergeRunSource>()))
            .saturating_add(self.io.max(gather.saturating_add(writer)))
    }
}

/// Points in [`reduce_sorted_runs`] where a test can change memory pressure and
/// observe fan-in selection.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MergeGroupEvent {
    /// A reduction pass starts with `runs` inputs, before the final-read check.
    PassStart { pass: usize, runs: usize },
    /// Fan-in selection for one intermediate group is about to begin.
    GroupStart { pass: usize, group: usize },
    /// `runs` inputs were selected and their workspace is funded; the drain follows.
    GroupSelected {
        pass: usize,
        group: usize,
        runs: usize,
    },
}

#[cfg(test)]
type MergeGroupHook = Box<dyn FnMut(MergeGroupEvent)>;

#[cfg(test)]
thread_local! {
    static MERGE_GROUP_HOOK: std::cell::RefCell<Option<MergeGroupHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn observe_merge_groups<T>(
    hook: impl FnMut(MergeGroupEvent) + 'static,
    run: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<MergeGroupHook>);

    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            MERGE_GROUP_HOOK.with(|slot| *slot.borrow_mut() = previous);
        }
    }

    let previous = MERGE_GROUP_HOOK.with(|slot| slot.borrow_mut().replace(Box::new(hook)));
    let _restore = Restore(previous);
    run()
}

#[cfg(test)]
fn merge_group_hook(event: MergeGroupEvent) {
    MERGE_GROUP_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook(event);
        }
    });
}

/// Report a fan-in selection point to the test hook. Compiles to nothing outside tests.
macro_rules! merge_group_event {
    ($event:expr) => {
        #[cfg(test)]
        merge_group_hook($event);
    };
}

fn merge_refusal(reservation: &MemoryReservation, bytes: usize) -> Error {
    Error::MemoryLimitExceeded {
        requested: reservation.manager().used_bytes().saturating_add(bytes),
        limit: reservation.limit_bytes(),
    }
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
    let _scope = admission_scope("merge", "reduce");
    let template = memory.reserve(
        "merge_reduce",
        Some(Arc::clone(stats.query_memory_account())),
    );
    let pass_mode = match mode {
        MergeMode::SpineConsolidate { .. } => MergeMode::SpineConsolidate {
            split_overflow_pieces: true,
        },
        other => other,
    };
    let mut _pass = 0usize;
    while runs.len() > 1 {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        merge_group_event!(MergeGroupEvent::PassStart {
            pass: _pass,
            runs: runs.len(),
        });
        // Verify the minimum final read budget by admission before returning a group for the
        // downstream cursor. The raw spool acquires its own credit before opening the heads.
        if runs.len() <= fanin {
            let budget = MergePassBudget::for_readers(&runs);
            let mut final_read = SpillWorkspace::new(&template, "merge_final_read");
            let required = budget.required(schema, mode != MergeMode::RawSort, false);
            // The final consumer needs space for its own state alongside the merge.
            // Admit both shares for a larger final group. With only two runs, allow the
            // minimum read footprint if the downstream share cannot fit.
            if final_read.ensure(required.saturating_mul(2))?
                || (runs.len() == 2 && final_read.ensure(required)?)
            {
                break;
            }
        }
        let mut next_level = Vec::with_capacity(runs.len().div_ceil(fanin));
        let mut iter = runs.into_iter().peekable();
        let mut _group = 0usize;
        while let Some(first) = iter.next() {
            if iter.peek().is_none() {
                next_level.push(first);
                break;
            }
            if cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            merge_group_event!(MergeGroupEvent::GroupStart {
                pass: _pass,
                group: _group,
            });
            let mut workspace = SpillWorkspace::new(&template, "merge_pass_workspace");
            let mut budget = MergePassBudget::default();
            budget.include(&first);
            let mut chunk = vec![first];
            while chunk.len() < fanin {
                let Some(next) = iter.peek() else { break };
                let mut candidate = budget;
                candidate.include(next);
                let required = candidate.required(schema, true, true);
                // Keep an ordinary batch budget next to a larger merge. A greedy group
                // can fit its heads and still leave room only for singleton blocks, whose
                // persistent index would choke the next group. Verify the extra room
                // with a real reservation, then leave it free for the optional rows.
                let mut batch_budget = template.sibling("merge_pass_batch_budget");
                if chunk.len() > 1 && batch_budget.try_grow_optional(required).is_err() {
                    break;
                }
                if !workspace.ensure(required)? {
                    if chunk.len() == 1 {
                        return Err(merge_refusal(&template, workspace.shortfall(required)));
                    }
                    break;
                }
                chunk.push(iter.next().unwrap());
                budget = candidate;
            }
            merge_group_event!(MergeGroupEvent::GroupSelected {
                pass: _pass,
                group: _group,
                runs: chunk.len(),
            });
            _group += 1;
            let merged = workspace.drain_for(MERGE_PASS_LABELS, || {
                let sources = chunk.into_iter().map(MergeRunSource::OnDisk).collect();
                let mut cursor = MergeCursor::new(
                    Arc::clone(schema),
                    sources,
                    pass_mode,
                    target_batch_size,
                    template.sibling("merge_reduce"),
                )?;
                // Intermediate consolidations can split i128 totals. Downstream runs may
                // contain canceling weights for the same key.
                cursor.split_zset_overflow = matches!(mode, MergeMode::ZSetConsolidate);
                let weighted = budget.weighted || mode != MergeMode::RawSort;
                let mut writer = RunFileWriter::create_budgeted_spill(
                    spill,
                    query_id,
                    Arc::clone(schema),
                    RunWriteOptions::sorted(sort_dirs.to_vec(), weighted),
                    stats,
                    template.sibling("merge_run_index"),
                )?;
                loop {
                    cursor.load_pending_run(cancelled)?;
                    let available = memory.available_bytes();
                    cursor.set_output_limit(available / 3);
                    let Some((batch, keys)) = cursor.next_batch(cancelled)? else {
                        break;
                    };
                    writer.append_bounded(&batch, Some(&keys), stats)?;
                }
                drop(cursor);
                writer.finish(Some(stats))
            })?;
            if merged.row_count() > 0 {
                next_level.push(merged);
            }
        }
        runs = next_level;
        _pass += 1;
    }
    Ok(runs)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use arrow_array::{Int64Array, StringViewArray, UInt32Array};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::index::key::encode_sort_key_column;

    /// Block copies of contiguous winners equal the row-by-row gather, at both range limits, and
    /// keep no decoded block alive.
    #[test]
    fn contiguous_winners_match_interleaved_rows() {
        let batch = |base: i64| {
            let text =
                |i: i64| (i % 4 != 0).then(|| format!("{i}-{}", "t".repeat(i as usize % 40)));
            let keys = Int64Array::from_iter((0..200).map(|i| (i % 3 != 0).then_some(base + i)));
            let texts = StringViewArray::from_iter((0..200).map(|i| text(base + i)));
            RecordBatch::try_from_iter_with_nullable([
                ("k", Arc::new(keys) as Arc<dyn Array>, true),
                ("s", Arc::new(texts) as Arc<dyn Array>, true),
            ])
            .unwrap()
        };
        let batches = [batch(0), batch(1_000)];
        let schema = batches[0].schema();
        let picks = |ranges: &[(usize, usize, usize)]| -> Vec<(usize, usize)> {
            let rows = |&(b, start, len): &(usize, usize, usize)| {
                (start..start + len).map(move |row| (b, row))
            };
            ranges.iter().flat_map(rows).collect()
        };
        let spread = |n: usize| (0..n).map(|i| (i % 2, i * 11 + 1, 9)).collect::<Vec<_>>();
        for (ranges, blocks) in [
            (vec![(0, 0, 200)], true),
            (vec![(1, 17, 64)], true),
            (vec![(0, 3, 63)], false),
            (vec![(0, 190, 10), (1, 0, 150), (0, 0, 5)], true),
            (spread(8), true),
            (spread(9), false),
        ] {
            let picks = picks(&ranges);
            let found = contiguous_winners(&picks);
            assert_eq!(found, blocks.then(|| ranges.clone()), "{ranges:?}");
            let got = gather_interleaved(&schema, &batches, &picks).unwrap();
            let (want, _) = crate::exec::profile::measure(true, || {
                gather_interleaved(&schema, &batches, &picks).unwrap()
            });
            assert_eq!(got, want, "{ranges:?}");
            let values = |b: &RecordBatch| b.column(0).to_data().buffers()[0].as_ptr();
            assert!(batches.iter().all(|b| {
                let block = values(b) as usize;
                !(block..block + 1_600).contains(&(values(&got) as usize))
            }));
            let texts = got.column(1).as_any().downcast_ref::<StringViewArray>();
            assert!(
                texts.unwrap().data_buffers().len() <= 1,
                "payload is compacted"
            );
        }
    }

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

    /// A1.3.4 matrix: merge every pair of input kinds, and all seven together, as a raw sort
    /// that carries signed weights. The kinds are fresh, charged, pinned, sparse (a slice whose
    /// views address a larger buffer), foreign (charged to another manager), shared (an owner
    /// kept by the cursor) and on-disk. With every byte claimed the first output is refused;
    /// after that, before each output a competitor claims every byte except the cursor's
    /// admitted headroom. Output order, payloads and signed weights are exact, every output is
    /// charged to the query's manager while the foreign charge is untouched, and memory and
    /// files return to zero.
    #[test]
    fn merge_input_kind_cross_product_is_exact_under_a_competitor() {
        #[derive(Clone, Copy, Debug)]
        enum Kind {
            Fresh,
            Charged,
            Pinned,
            Sparse,
            Foreign,
            Shared,
            Disk,
        }
        const KINDS: [Kind; 7] = [
            Kind::Fresh,
            Kind::Charged,
            Kind::Pinned,
            Kind::Sparse,
            Kind::Foreign,
            Kind::Shared,
            Kind::Disk,
        ];
        const ROWS: i64 = 6;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let value = |id: i64| format!("{id:04}{}", "v".repeat(200));
        let weight = |id: i64| if id % 2 == 0 { id + 1 } else { -(id + 1) };
        let mut combos: Vec<Vec<Kind>> = Vec::new();
        for (i, a) in KINDS.iter().enumerate() {
            for b in &KINDS[i..] {
                combos.push(vec![*a, *b]);
            }
        }
        combos.push(KINDS.to_vec());
        let mut merges = 0;
        // `next_raw_batch_headroom` describes raw output only. Z-set consolidation of disk
        // runs is funded by `reduce_sorted_runs` and covered by its own tests.
        for mode in [MergeMode::RawSort] {
            for kinds in &combos {
                let spill = Arc::new(SpillManager::ephemeral());
                let memory = Arc::new(MemoryManager::new(256 * 1024, 0.75));
                let foreign = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let runs = kinds.len() as i64;
                let mut reservation = memory.reserve("test_merge", None);
                let mut sources = Vec::new();
                for (run, kind) in kinds.iter().enumerate() {
                    // Keys interleave across every run.
                    let ids: Vec<i64> = (0..ROWS).map(|row| row * runs + run as i64).collect();
                    let values: Vec<String> = ids.iter().map(|&id| value(id)).collect();
                    let vals: Vec<&str> = values.iter().map(String::as_str).collect();
                    let weights: Vec<i64> = ids.iter().map(|&id| weight(id)).collect();
                    let (batch, keys) = make_sorted_batch(&schema, &ids, &vals, Some(&weights));
                    let charge = |mgr: &Arc<MemoryManager>, batch: &ExecBatch| {
                        let mut res = mgr.reserve("test_input", None);
                        res.try_grow(exec_batch_memory_bytes(batch)).unwrap();
                        res
                    };
                    reservation.try_grow(keys.memory_bytes()).unwrap();
                    sources.push(match kind {
                        Kind::Fresh => {
                            reservation
                                .try_grow(exec_batch_memory_bytes(&batch))
                                .unwrap();
                            MergeRunSource::InMemory { batch, keys }
                        }
                        Kind::Charged => {
                            let res = charge(&memory, &batch);
                            MergeRunSource::InMemory {
                                batch: batch.attach_reservation(res),
                                keys,
                            }
                        }
                        Kind::Pinned => {
                            let res = Arc::new(charge(&memory, &batch));
                            MergeRunSource::InMemory {
                                batch: batch.into_pinned_external(res),
                                keys,
                            }
                        }
                        Kind::Sparse => {
                            // The same sorted rows followed by wide rows the slice cuts off.
                            let mut wide_ids = ids.clone();
                            wide_ids.extend((0..12).map(|extra| 1_000_000 + extra));
                            let mut wide_values = values.clone();
                            wide_values.extend((0..12).map(|_| "w".repeat(2_000)));
                            let wide_vals: Vec<&str> =
                                wide_values.iter().map(String::as_str).collect();
                            let mut wide_weights = weights.clone();
                            wide_weights.extend(std::iter::repeat_n(1, 12));
                            let (wide, _) = make_sorted_batch(
                                &schema,
                                &wide_ids,
                                &wide_vals,
                                Some(&wide_weights),
                            );
                            let res = charge(&memory, &wide);
                            let sliced = wide.attach_reservation(res).slice(0, ROWS as usize);
                            MergeRunSource::InMemory {
                                batch: sliced,
                                keys,
                            }
                        }
                        Kind::Foreign => {
                            let res = charge(&foreign, &batch);
                            MergeRunSource::InMemory {
                                batch: batch.attach_reservation(res),
                                keys,
                            }
                        }
                        Kind::Shared => {
                            let owner = Arc::new(charge(&memory, &batch));
                            MergeRunSource::InMemoryShared {
                                batch,
                                keys: Arc::new(keys),
                                owner,
                            }
                        }
                        Kind::Disk => {
                            reservation.shrink(keys.memory_bytes());
                            MergeRunSource::OnDisk(make_sorted_run(
                                &spill,
                                &stats,
                                &schema,
                                &ids,
                                &vals,
                                Some(&weights),
                            ))
                        }
                    });
                }
                let foreign_charge = foreign.used_bytes();
                let mut cursor =
                    MergeCursor::new(Arc::clone(&schema), sources, mode, 4, reservation).unwrap();
                let mut competing = memory.reserve("test_competing", None);
                // With every byte claimed the first output is refused, and the retry below
                // still produces every row exactly once.
                competing.try_grow(memory.available_bytes()).unwrap();
                assert!(memory.reserve("one_more_byte", None).try_grow(1).is_err());
                assert!(
                    matches!(
                        cursor.next_payload_batch(&cancelled),
                        Err(Error::MemoryLimitExceeded { .. })
                    ),
                    "{kinds:?}"
                );
                let mut actual = Vec::new();
                loop {
                    competing.release_all();
                    let headroom = cursor.next_raw_batch_headroom();
                    competing
                        .try_grow(memory.available_bytes().saturating_sub(headroom))
                        .unwrap();
                    assert_eq!(memory.available_bytes(), headroom, "{kinds:?}");
                    let next = cursor.next_payload_batch(&cancelled);
                    let Some(batch) = next.unwrap_or_else(|error| {
                        panic!("{kinds:?} after {} rows: {error}", actual.len())
                    }) else {
                        break;
                    };
                    assert!(batch.is_charged_or_pinned(), "{mode:?} {kinds:?}");
                    assert_eq!(foreign.used_bytes(), foreign_charge, "{kinds:?}");
                    batch.append_rows(&mut actual).unwrap();
                    let weights = batch.weights.as_ref().expect("weights are preserved");
                    let start = actual.len() - batch.num_rows();
                    for (offset, row) in actual[start..].iter_mut().enumerate() {
                        row.push(Value::Int64(weights.value(offset)));
                    }
                }
                let expected: Vec<Vec<Value>> = (0..ROWS * runs)
                    .map(|id| {
                        vec![
                            Value::Int64(id),
                            Value::VarChar(value(id)),
                            Value::Int64(weight(id)),
                        ]
                    })
                    .collect();
                assert!(actual == expected, "{mode:?} {kinds:?}");
                drop((cursor, competing));
                assert_eq!(memory.used_bytes(), 0, "{mode:?} {kinds:?}");
                assert_eq!(foreign.used_bytes(), 0, "{mode:?} {kinds:?}");
                assert_eq!(spill.active_file_count(), 0, "{mode:?} {kinds:?}");
                merges += 1;
            }
        }
        assert_eq!(merges, 28 + 1);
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

    /// Probe 2(d)(i): paused before the raw gather, the source blocks are still charged; dropping
    /// the cursor while paused-then-resumed output is held returns memory and files to baseline.
    #[test]
    fn raw_merge_paused_before_gather_keeps_source_blocks_charged() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(256 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let long = "v".repeat(256);
        let mut readers = Vec::new();
        for ids in [[1, 3], [2, 4]] {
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
            let (batch, keys) =
                make_sorted_batch(&schema, &ids, &[long.as_str(), long.as_str()], None);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
            readers.push(MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap()));
        }
        let mut cursor = MergeCursor::new(
            schema,
            readers,
            MergeMode::RawSort,
            16,
            memory.reserve("test_merge", None),
        )
        .unwrap();
        let paused_used = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (hook_memory, hook_used) = (Arc::clone(&memory), Arc::clone(&paused_used));
        cursor.set_test_before_raw_gather_hook(Box::new(move || {
            hook_used.fetch_max(
                hook_memory.used_bytes(),
                std::sync::atomic::Ordering::SeqCst,
            );
        }));
        let (first, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
        // Both decoded source blocks (each holding two 256-byte strings) were charged at the pause.
        assert!(paused_used.load(std::sync::atomic::Ordering::SeqCst) >= 4 * 256);
        assert!(first.is_charged_or_pinned());
        drop(cursor);
        assert!(memory.used_bytes() > 0, "held output keeps its charge");
        drop(first);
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
        let hot_key = cursor.runs[cursor.heap.peek().unwrap()]
            .current_key()
            .to_vec();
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
            cursor.next_batch_consolidate_keyed(|| {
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
    fn zset_merge_accumulates_in_i128_and_narrows_at_final_emission() {
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let build_runs = |weight_sets: &[&[i64]], reservation: &mut MemoryReservation| {
            weight_sets
                .iter()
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
                .collect::<Vec<_>>()
        };

        // Order-independent exact i128 consolidation: `i64::MAX + 1 - 1 = i64::MAX` succeeds!
        let mut res_ok = memory.reserve("test_zset_ok", None);
        let runs_ok = build_runs(&[&[i64::MAX], &[1, -1]], &mut res_ok);
        let mut cursor_ok = MergeCursor::new(
            Arc::clone(&schema),
            runs_ok,
            MergeMode::ZSetConsolidate,
            1,
            res_ok,
        )
        .unwrap();
        let (eb, _) = cursor_ok
            .next_batch(&AtomicBool::new(false))
            .unwrap()
            .unwrap();
        assert_eq!(eb.weights_slice().unwrap(), &[i64::MAX]);
        drop(eb);
        assert!(
            cursor_ok
                .next_batch(&AtomicBool::new(false))
                .unwrap()
                .is_none()
        );
        drop(cursor_ok);

        // True overflow (`i64::MAX + 1`) still fails cleanly at final emission.
        let mut res_err = memory.reserve("test_zset_err", None);
        let runs_err = build_runs(&[&[i64::MAX], &[1]], &mut res_err);
        let mut cursor_err =
            MergeCursor::new(schema, runs_err, MergeMode::ZSetConsolidate, 1, res_err).unwrap();
        assert!(
            matches!(cursor_err.next_batch(&AtomicBool::new(false)), Err(Error::SqlExec(message)) if message.contains("Z-set weight overflow"))
        );
        assert!(cursor_err.zset_group.is_none());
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
    fn raw_merge_keeps_two_heads_and_each_refill_funded_under_a_competitor() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(128 * 1024, 1.0));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let width = "x".repeat(4096);
        for funded in [false, true] {
            let readers: Vec<_> = (0..2)
                .map(|parity| {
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
                    for id in (parity..8).step_by(2) {
                        let (batch, keys) =
                            make_sorted_batch(&schema, &[id], &[&width], Some(&[id - 5]));
                        writer.append_block(&batch, Some(&keys), None).unwrap();
                    }
                    writer.finish(None).unwrap()
                })
                .collect();
            let mut competitor = memory.reserve("competitor", None);
            if !funded {
                competitor.try_grow(memory.available_bytes()).unwrap();
            }
            let cursor = MergeCursor::new_raw_disk(
                Arc::clone(&schema),
                &readers,
                64,
                memory.reserve("spool_sorted_merge", None),
            );
            if funded {
                let mut cursor = cursor.unwrap();
                competitor.try_grow(memory.available_bytes()).unwrap();
                assert!(competitor.try_grow(1).is_err());
                let mut rows = Vec::new();
                while let Some(batch) = cursor.next_payload_batch(&cancelled).unwrap() {
                    let ids = batch
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    rows.extend(
                        ids.values()
                            .iter()
                            .copied()
                            .zip(batch.weights_slice().unwrap().iter().copied()),
                    );
                }
                assert_eq!(rows, (0..8).map(|id| (id, id - 5)).collect::<Vec<_>>());
            } else {
                assert!(matches!(cursor, Err(Error::MemoryLimitExceeded { .. })));
                assert!(readers.iter().all(|reader| reader.blocks_decoded() == 0));
            }
            drop((readers, competitor));
            assert_eq!(memory.used_bytes(), 0);
            assert_eq!(spill.active_file_count(), 0);
        }
    }

    #[test]
    fn intermediate_merge_write_error_removes_the_partial_run() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(128 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let dirs = [SortKeyDir {
            asc: true,
            nulls_first: false,
        }];
        let runs = (0..3)
            .map(|start| {
                make_sorted_run(
                    &spill,
                    &stats,
                    &schema,
                    &[start, start + 3],
                    &["a", "b"],
                    Some(&[1, -2]),
                )
            })
            .collect();
        let before = stats.snapshot().bytes_spilled;
        let result = crate::exec::spill::run_file::fail_run_write_after(1, || {
            reduce_sorted_runs(
                runs,
                &schema,
                &dirs,
                MergeMode::RawSort,
                2,
                1,
                1,
                &memory,
                &spill,
                &stats,
                &cancelled,
            )
        });
        let error = result.unwrap_err();
        assert!(
            error.to_string().contains("injected run write failure"),
            "{error}"
        );
        assert!(stats.snapshot().bytes_spilled > before);
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn intermediate_fanin_shrinks_as_a_competitor_grows_between_groups() {
        const RUNS: i64 = 16;
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(1024 * 1024, 1.0));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let dirs = [SortKeyDir {
            asc: true,
            nulls_first: false,
        }];
        let width = "w".repeat(1024);
        // Every run has the same shape, so a group's requirement depends only on its size.
        // Weights are signed and distinct, and keys interleave across all runs.
        let runs: Vec<_> = (0..RUNS)
            .map(|run| {
                make_sorted_run(
                    &spill,
                    &stats,
                    &schema,
                    &[run, run + RUNS],
                    &[&width, &width],
                    Some(&[run - 7, -(run + 1)]),
                )
            })
            .collect();
        let required =
            |n: usize| MergePassBudget::for_readers(&runs[..n]).required(&schema, true, true);
        let (two, three) = (required(2), required(3));
        assert!(2 * three < 2 * required(4) && two < 2 * three);
        assert!(required(8) * 2 < memory.available_bytes());

        // Leave free exactly the bytes for a three-way group, then for a two-way group.
        // A group of three or more holds its workspace and an equal batch allowance at
        // once. The minimum two-way group needs only its workspace.
        let competitor = Rc::new(RefCell::new(memory.reserve("competitor", None)));
        let selected = Rc::new(RefCell::new(Vec::new()));
        let hook = {
            let (competitor, selected, memory) = (
                Rc::clone(&competitor),
                Rc::clone(&selected),
                Arc::clone(&memory),
            );
            move |event| match event {
                MergeGroupEvent::PassStart { pass: 1, .. } => {
                    competitor.borrow_mut().release_all();
                }
                MergeGroupEvent::GroupStart { pass: 0, group } if group > 0 => {
                    let free = if group == 1 { 2 * three } else { two };
                    let mut competitor = competitor.borrow_mut();
                    competitor.release_all();
                    competitor
                        .try_grow(memory.available_bytes() - free)
                        .unwrap();
                    assert_eq!(memory.available_bytes(), free);
                }
                MergeGroupEvent::GroupSelected { pass: 0, runs, .. } => {
                    // The workspace covers the group. Claim every remaining byte so the
                    // drain proceeds only on protected bytes, and one more byte is refused.
                    let mut competitor = competitor.borrow_mut();
                    competitor.try_grow(memory.available_bytes()).unwrap();
                    assert!(competitor.try_grow(1).is_err());
                    selected.borrow_mut().push(runs);
                }
                _ => {}
            }
        };
        let reduced = observe_merge_groups(hook, || {
            reduce_sorted_runs(
                runs,
                &schema,
                &dirs,
                MergeMode::RawSort,
                8,
                64,
                1,
                &memory,
                &spill,
                &stats,
                &cancelled,
            )
        })
        .unwrap();
        // 16 runs: an unconstrained group of eight, then three, then two-way passes,
        // and one run carried unchanged to the next level.
        assert_eq!(*selected.borrow(), [8, 3, 2, 2]);
        assert_eq!(reduced.len(), 5);
        assert_eq!(spill.active_file_count(), reduced.len());

        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            reduced.into_iter().map(MergeRunSource::OnDisk).collect(),
            MergeMode::RawSort,
            100,
            memory.reserve("final", None),
        )
        .unwrap();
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
            for row in 0..batch.batch.num_rows() {
                assert_eq!(values.value(row), width);
                rows.push((keys.value(row), batch.weights_slice().unwrap()[row]));
            }
        }
        let expected: Vec<_> = (0..RUNS)
            .map(|key| (key, key - 7))
            .chain((0..RUNS).map(|run| (run + RUNS, -(run + 1))))
            .collect();
        assert_eq!(rows, expected);
        drop((cursor, competitor));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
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
                let entry = disk_run.block_index_entry(b_idx).unwrap().unwrap();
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

    #[test]
    fn f018_alternating_seek_prefix_and_seek_keeps_reservation_flat() {
        let spill = Arc::new(SpillManager::ephemeral());
        // Tight cap: 1,000 leaked 64-byte bounds would overflow if `seek_prefix` leaked charges.
        let mem = Arc::new(MemoryManager::new(48 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));
        let r1 = make_sorted_run(
            &spill,
            &stats,
            &schema,
            &[1, 3, 5, 7],
            &["a", "c", "e", "g"],
            Some(&[1, 1, 1, 1]),
        );
        let r2 = make_sorted_run(
            &spill,
            &stats,
            &schema,
            &[2, 4, 6, 8],
            &["b", "d", "f", "h"],
            Some(&[1, 1, 1, 1]),
        );

        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(r1), MergeRunSource::OnDisk(r2)],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("f018_cursor", None),
        )
        .unwrap();

        let pfx_short = vec![0x01u8; 16];
        let pfx_long = vec![0x01u8; 64];

        // Prime one cycle so disk blocks are in steady state.
        cursor.seek_prefix(&pfx_long).unwrap();
        cursor.seek(&[]).unwrap();
        let baseline_used = mem.used_bytes();
        let baseline_cursor_res = cursor.reservation.reserved();
        let baseline_bound_res = cursor.bound_reservation.reserved();
        assert_eq!(baseline_bound_res, 0);

        for i in 0..1_000usize {
            let pfx = if i % 2 == 0 { &pfx_long } else { &pfx_short };
            cursor.seek_prefix(pfx).unwrap();
            assert_eq!(cursor.bound_reservation.reserved(), pfx.len());
            cursor.seek(&[]).unwrap();
            assert_eq!(cursor.bound_reservation.reserved(), 0);
            assert_eq!(cursor.reservation.reserved(), baseline_cursor_res);
        }
        assert_eq!(mem.used_bytes(), baseline_used);
        drop(cursor);
        assert_eq!(mem.used_bytes(), 0);
    }

    /// Sorted lookups over runs that each hold every fourth key decode each block once. Under a
    /// limit with no room for kept blocks, every lookup still succeeds.
    #[test]
    fn sorted_lookups_keep_the_blocks_of_skipped_runs() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("val", ArrowDataType::Utf8View, false),
        ]));
        let lookups = |limit: usize| {
            let spill = Arc::new(SpillManager::ephemeral());
            let stats = AtomicExecutionStats::default();
            let mem = Arc::new(MemoryManager::new(limit, 0.75));
            let mut block_bytes = 0;
            let runs: Vec<_> = (0..4i64)
                .map(|run| {
                    let ids: Vec<i64> = (0..100).map(|i| i * 4 + run).collect();
                    let vals = vec!["x"; ids.len()];
                    let reader = make_sorted_run(&spill, &stats, &schema, &ids, &vals, None);
                    assert_eq!(reader.block_count(), 1);
                    block_bytes = block_bytes.max(reader.max_retained_block_read_bytes());
                    MergeRunSource::OnDisk(reader)
                })
                .collect();
            let mode = MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            };
            let res = mem.reserve("lookup_cursor", None);
            let mut cursor = MergeCursor::new(Arc::clone(&schema), runs, mode, 16, res).unwrap();
            let cancelled = AtomicBool::new(false);
            let (_, profile) = crate::exec::profile::measure(false, || {
                for id in 0..400i64 {
                    let (_, keys) = make_sorted_batch(&schema, &[id], &["x"], None);
                    cursor.seek_prefix(keys.key_at(0)).unwrap();
                    let found = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
                    let ids = found.batch.column(0).as_any().downcast_ref::<Int64Array>();
                    assert_eq!(ids.unwrap().values().as_ref(), &[id]);
                }
            });
            drop(cursor);
            assert_eq!(mem.used_bytes(), 0);
            let loads = profile.calls.get("merge_block_load").copied();
            (loads.unwrap_or(0), block_bytes)
        };
        // Opening the cursor loads the first block of every run.
        let (loads, block_bytes) = lookups(64 * 1024 * 1024);
        assert_eq!(loads, 0);
        let (loads, _) = lookups(block_bytes * 5);
        assert!(loads >= 100, "{loads} block loads");
    }

    /// A refused block read releases the blocks kept for later lookups and tries once more. The
    /// rows of a shared in-memory run exist only in the cursor, so they must survive that.
    #[test]
    fn refused_lookup_releases_kept_blocks_but_no_in_memory_run() {
        use crate::exec::spill::memory::{record_admission_sites, refuse_nth_admission};
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("val", ArrowDataType::Utf8View, false),
        ]));
        let spill = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let mem = Arc::new(MemoryManager::new(64 * 1024 * 1024, 0.75));
        let batch_of = |run: i64, rows: std::ops::Range<i64>| {
            let ids: Vec<i64> = rows.map(|i| i * 3 + run).collect();
            make_sorted_batch(&schema, &ids, &vec!["x"; ids.len()], None)
        };
        // Run 0 is on disk in two blocks, run 1 on disk in one, and run 2 in memory. Reading the
        // second block of run 0 finds the block of run 1 kept.
        let open = || {
            let mut runs: Vec<_> = (0..2)
                .map(|run| {
                    let key = SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    };
                    let opts = RunWriteOptions::sorted(vec![key], false);
                    let schema = Arc::clone(&schema);
                    let mut w =
                        RunFileWriter::create_spill(&spill, 1, schema, opts, &stats).unwrap();
                    let rows_per_block = if run == 0 { 50 } else { 100 };
                    for from in (0..100).step_by(rows_per_block) {
                        let rows = from..from + rows_per_block as i64;
                        let (batch, keys) = batch_of(run, rows);
                        w.append_block(&batch, Some(&keys), None).unwrap();
                    }
                    MergeRunSource::OnDisk(w.finish(None).unwrap())
                })
                .collect();
            let (batch, keys) = batch_of(2, 0..100);
            let mut owner = mem.reserve("shared_run", None);
            owner.try_grow(1024).unwrap();
            runs.push(MergeRunSource::InMemoryShared {
                batch,
                keys: Arc::new(keys),
                owner: Arc::new(owner),
            });
            let mode = MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            };
            let res = mem.reserve("lookup_cursor", None);
            MergeCursor::new(Arc::clone(&schema), runs, mode, 16, res).unwrap()
        };
        let cancelled = AtomicBool::new(false);
        let lookups = |mut cursor: MergeCursor| {
            for id in 0..300i64 {
                let (_, keys) = make_sorted_batch(&schema, &[id], &["x"], None);
                cursor.seek_prefix(keys.key_at(0)).unwrap();
                let found = cursor.next_payload_batch(&cancelled).unwrap();
                let found = found.unwrap_or_else(|| panic!("row {id} is missing"));
                let ids = found.batch.column(0).as_any().downcast_ref::<Int64Array>();
                assert_eq!(ids.unwrap().values().as_ref(), &[id]);
            }
        };
        let cursor = open();
        let ((), sites) = record_admission_sites(|| lookups(cursor));
        let reads: Vec<usize> = (0..sites.len())
            .filter(|&nth| sites[nth].label == "merge_disk_block")
            .collect();
        assert_eq!(reads.len(), 1, "the second block of run 0");
        let cursor = open();
        let ((), fired) = refuse_nth_admission(reads[0], || lookups(cursor));
        assert_eq!(fired, Some("merge_disk_block"));
        assert_eq!(mem.used_bytes(), 0);
    }

    /// A1.2.3 minimum two-way merge: with every free byte claimed by a competitor after the
    /// pass starts, a protected workspace sized for one block refill still carries the merge
    /// through every block boundary of both runs, emitting each row exactly once in order. The
    /// same merge without the workspace (negative control) is refused at its first refill.
    #[test]
    fn two_way_disk_merge_progresses_from_its_protected_refill_workspace() {
        use crate::exec::spill::workspace::{AdmissionOutcome, SpillWorkspace};
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("val", ArrowDataType::Utf8View, false),
        ]));
        for protected in [true, false] {
            let spill = Arc::new(SpillManager::ephemeral());
            let stats = AtomicExecutionStats::default();
            let memory = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
            let pad = "m".repeat(200);
            let mut readers = Vec::new();
            for parity in 0..2i64 {
                let opts = RunWriteOptions::sorted(
                    vec![SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    }],
                    false,
                );
                let mut w =
                    RunFileWriter::create_spill(&spill, 1, Arc::clone(&schema), opts, &stats)
                        .unwrap();
                for block in 0..5i64 {
                    let ids: Vec<i64> = (0..8).map(|i| (block * 8 + i) * 2 + parity).collect();
                    let vals: Vec<&str> = ids.iter().map(|_| pad.as_str()).collect();
                    let (eb, keys) = make_sorted_batch(&schema, &ids, &vals, None);
                    w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
                }
                readers.push(w.finish(Some(&stats)).unwrap());
            }
            let max_block = readers
                .iter()
                .map(|r| r.max_retained_block_read_bytes())
                .max()
                .unwrap();
            let template = memory.reserve("test_merge", None);
            let mut workspace = SpillWorkspace::new(&template, "test_refill");
            if protected {
                // One refill plus the mandatory first output row and its wrappers.
                assert!(workspace.ensure(max_block * 2 + 4096).unwrap());
            }
            let mut cursor = MergeCursor::new(
                Arc::clone(&schema),
                readers
                    .iter()
                    .map(|r| MergeRunSource::OnDisk(Arc::clone(r)))
                    .collect(),
                MergeMode::RawSort,
                4,
                template.sibling("test_cursor"),
            )
            .unwrap();
            let mut competing = memory.reserve("test_competing", None);
            competing.try_grow(memory.available_bytes()).unwrap();
            let cancelled = AtomicBool::new(false);
            let mut ids = Vec::new();
            let labels: &[&str] = &["merge_disk_block", "merge_output"];
            let result = workspace.drain_for(labels, || {
                while let Some(batch) = cursor.next_payload_batch(&cancelled)? {
                    let col = batch
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    ids.extend(col.values().iter().copied());
                }
                Ok::<_, Error>(())
            });
            if protected {
                if let Err(err) = result {
                    let trace = memory.admission_trace();
                    panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(4)..]);
                }
                assert_eq!(ids, (0..80).collect::<Vec<_>>());
                assert!(memory.peak_bytes() <= memory.limit_bytes());
                assert!(memory.admission_outcome_count(AdmissionOutcome::Loaned) >= 10);
            } else {
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "{result:?}"
                );
            }
            drop((cursor, competing, workspace, template));
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}
