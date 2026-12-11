//! Reusable k-way streaming `MergeCursor` over any mix of in-memory sorted runs and
//! on-disk `.run` / `.spine` files, supporting both `RawSort` (OLAP) and `ZSetConsolidate`
//! (DBSP / `Distinct`) modes plus `O(log B)` `seek` and multi-pass fan-in reduction.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_select::interleave::interleave;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{MemoryManager, MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::run_file::{
    DecodedRunBlock, RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir,
    batch_reservation_overhead, retain_shared_batch_reservation, spill_gather_row_bytes,
};
use crate::index::key::encode_value;
use crate::sql::types::ColumnReader;

const RAW_GATHER_ROW_OVERHEAD: usize = 64;

/// Merging semantics of [`MergeCursor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMode {
    /// Emit every row in sorted encoded-key order (OLAP external sort, window, SMJ).
    RawSort,
    /// Sum `i64` weights of adjacent equal `(key, payload)` rows (`checked_add`), dropping
    /// entries whose net weight reaches `0` (DBSP compaction/reads and Z-set `Distinct`).
    ZSetConsolidate,
}

/// One sorted input stream fed into [`MergeCursor`].
#[derive(Debug, Clone)]
pub enum MergeRunSource {
    InMemory { batch: ExecBatch, keys: EncodedKeys },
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
    fn from_source(src: MergeRunSource, reservation: &MemoryReservation) -> Result<Self> {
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
                Ok(Self {
                    source: RunCursorSource::InMemory,
                    current_batch: Some(batch),
                    current_keys: Some(Arc::new(keys)),
                    row_idx: 0,
                    block_reservation: None,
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
                cur.load_next_block(reservation)?;
                Ok(cur)
            }
        }
    }

    #[inline]
    fn heap_item(&self, run_idx: usize) -> Option<HeapItem> {
        let keys = self.current_keys.as_ref()?;
        (self.row_idx < keys.len()).then(|| HeapItem {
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

    fn load_next_block(&mut self, reservation: &MemoryReservation) -> Result<bool> {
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
        let DecodedRunBlock {
            batch,
            keys,
            reservation: mut charge,
        } = reader.read_block_reserved(idx, reservation.sibling("merge_disk_block"))?;
        let keys = keys.ok_or_else(|| Error::SpillCorrupt {
            path: reader.path().to_path_buf(),
            reason: format!("sorted merge block {idx} missing encoded keys"),
        })?;
        charge.try_grow(batch_reservation_overhead(
            batch.num_columns(),
            batch.weights.is_some(),
        ))?;
        let charge = Arc::new(charge);
        self.current_batch = Some(retain_shared_batch_reservation(batch, Arc::clone(&charge))?);
        self.current_keys = Some(Arc::new(keys));
        self.block_reservation = Some(charge);
        *next_block_idx += 1;
        Ok(true)
    }

    /// Position this cursor at the first row whose encoded key is `>= target_key`.
    fn seek(&mut self, target_key: &[u8], reservation: &MemoryReservation) -> Result<()> {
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
                    if self.load_next_block(reservation)?
                        && let Some(keys) = &self.current_keys
                    {
                        let pos = binary_search_keys(keys, target_key);
                        if pos < keys.len() {
                            self.row_idx = pos;
                            return Ok(());
                        }
                        // Target falls between this block's max_key and the next block.
                        self.load_next_block(reservation)?;
                    }
                } else {
                    *next_block_idx = reader.block_count();
                    self.load_next_block(reservation)?;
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
}

impl MergeCursor {
    fn run_overhead_bytes(run_count: usize) -> usize {
        run_count.saturating_mul(size_of::<RunCursor>() + size_of::<HeapItem>())
    }

    pub fn new(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        target_batch_size: usize,
        mut reservation: MemoryReservation,
    ) -> Result<Self> {
        let target_batch_size = target_batch_size.max(1);
        let preserve_weights = mode == MergeMode::ZSetConsolidate
            || sources.iter().any(|s| match s {
                MergeRunSource::InMemory { batch, .. } => batch.weights.is_some(),
                MergeRunSource::OnDisk(r) => r.has_weights(),
            });

        let run_count = sources.len();
        let mut source_memory = reservation.sibling("merge_sources");
        source_memory.try_grow(
            sources
                .capacity()
                .saturating_mul(size_of::<MergeRunSource>()),
        )?;
        reservation.try_grow(Self::run_overhead_bytes(run_count))?;
        let mut runs = Vec::with_capacity(run_count);
        let mut heap = BinaryHeap::with_capacity(run_count);
        for (run_idx, src) in sources.into_iter().enumerate() {
            let cur = RunCursor::from_source(src, &reservation)?;
            if let Some(item) = cur.heap_item(run_idx) {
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
        })
    }

    /// Reposition all input runs to the first entry with `encoded_key >= target_key`.
    pub fn seek(&mut self, target_key: &[u8]) -> Result<()> {
        self.heap.clear();
        self.pending_run = None;
        for cur in &mut self.runs {
            if matches!(cur.source, RunCursorSource::OnDisk { .. }) {
                cur.clear_disk_block();
            }
        }
        for (run_idx, cur) in self.runs.iter_mut().enumerate() {
            cur.seek(target_key, &self.reservation)?;
            if let Some(item) = cur.heap_item(run_idx) {
                self.heap.push(item);
            }
        }
        Ok(())
    }

    /// Pull the next merged `(ExecBatch, EncodedKeys)` batch (up to `target_batch_size` rows),
    /// returning `Ok(None)` when all runs are exhausted.
    pub fn next_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        match self.mode {
            MergeMode::RawSort => {
                let mut keys = EncodedKeys::new();
                Ok(self
                    .next_batch_raw(cancelled, Some(&mut keys))?
                    .map(|batch| (batch, keys)))
            }
            MergeMode::ZSetConsolidate => self.next_batch_consolidate(cancelled),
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
        debug_assert_eq!(self.mode, MergeMode::RawSort);
        self.next_batch_raw(cancelled, None)
    }

    fn advance_run(&mut self, run_idx: usize, defer_block_read: bool) -> Result<bool> {
        let cur = &mut self.runs[run_idx];
        cur.row_idx += 1;
        let exhausted_block = matches!(cur.source, RunCursorSource::OnDisk { .. })
            && cur
                .current_batch
                .as_ref()
                .is_none_or(|b| cur.row_idx >= b.num_rows());
        if exhausted_block {
            if defer_block_read {
                cur.clear_disk_block();
                self.pending_run = Some(run_idx);
                return Ok(true);
            }
            cur.load_next_block(&self.reservation)?;
        }
        if let Some(item) = cur.heap_item(run_idx) {
            self.heap.push(item);
        }
        Ok(exhausted_block)
    }

    fn load_pending_run(&mut self, cancelled: &AtomicBool) -> Result<()> {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        if let Some(run_idx) = self.pending_run {
            let cur = &mut self.runs[run_idx];
            cur.load_next_block(&self.reservation)?;
            if let Some(item) = cur.heap_item(run_idx) {
                self.heap.push(item);
            }
            self.pending_run = None;
        }
        Ok(())
    }

    fn next_batch_raw(
        &mut self,
        cancelled: &AtomicBool,
        mut out_keys: Option<&mut EncodedKeys>,
    ) -> Result<Option<ExecBatch>> {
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

            if self.advance_run(r, true)? {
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
        let retained_bytes = exec_batch_memory_bytes(&eb)
            .saturating_add(out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes))
            .saturating_add(self.raw_wrap_bytes());
        output_memory.resize(retained_bytes)?;
        Ok(Some(retain_shared_batch_reservation(
            eb,
            Arc::new(output_memory),
        )?))
    }

    fn raw_gather_metadata_bytes(&self) -> usize {
        // Admit the wrappers before advancing the cursor, even when grow stops collection early.
        self.schema
            .fields()
            .len()
            .saturating_mul(384)
            .saturating_add(self.runs.len().saturating_mul(64))
            .saturating_add(256)
            .saturating_add(self.raw_wrap_bytes())
    }

    fn raw_wrap_bytes(&self) -> usize {
        batch_reservation_overhead(self.schema.fields().len(), self.preserve_weights)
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

    fn next_batch_consolidate(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let num_runs = self.runs.len();
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::with_capacity(self.target_batch_size.min(4096));
        let mut out_keys = EncodedKeys::with_capacity(self.target_batch_size.min(4096), 0);
        let mut out_weights: Vec<i64> = Vec::with_capacity(self.target_batch_size.min(4096));

        let mut iter_count = 0usize;
        while picks.len() < self.target_batch_size {
            if iter_count & 1023 == 0 && cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            iter_count += 1;

            let Some(first) = self.heap.pop() else {
                break;
            };
            let group_key = first.key();
            // Collect all entries sharing `group_key`.
            let mut group: Vec<(usize, usize, i64)> = Vec::new();
            let push_entry = |cursor: &mut Self,
                              item_run: usize,
                              item_row: usize,
                              active_slot: &mut [Option<usize>],
                              batches: &mut Vec<RecordBatch>,
                              group: &mut Vec<(usize, usize, i64)>|
             -> Result<()> {
                let slot = match active_slot[item_run] {
                    Some(s) => s,
                    None => {
                        let rb = cursor.runs[item_run]
                            .current_batch
                            .as_ref()
                            .expect("heap item references loaded run batch")
                            .batch
                            .clone();
                        let s = batches.len();
                        batches.push(rb);
                        active_slot[item_run] = Some(s);
                        s
                    }
                };
                let w = cursor.runs[item_run].current_weight();
                group.push((slot, item_row, w));
                if cursor.advance_run(item_run, false)? {
                    active_slot[item_run] = None;
                }
                Ok(())
            };

            push_entry(
                self,
                first.run_idx,
                first.row_idx,
                &mut active_slot,
                &mut batches,
                &mut group,
            )?;

            while let Some(next_peek) = self.heap.peek() {
                if next_peek.key() != group_key {
                    break;
                }
                let next_item = self.heap.pop().unwrap();
                push_entry(
                    self,
                    next_item.run_idx,
                    next_item.row_idx,
                    &mut active_slot,
                    &mut batches,
                    &mut group,
                )?;
            }

            if group.len() == 1 {
                let (slot, row, w) = group[0];
                if w != 0 {
                    picks.push((slot, row));
                    out_keys.push_key(group_key)?;
                    out_weights.push(w);
                }
            } else {
                // Consolidate equal full-row payloads sharing `group_key`.
                // Fast path for identical rows (common when key == full row); exact subgrouping
                // when `group_key` is a prefix key with differing payload columns (Phase 5 Spines).
                let mut consolidated: Vec<(Vec<u8>, usize, usize, i64)> = Vec::new();
                let mut row_buf = Vec::new();
                for (slot, row, w) in group {
                    row_buf.clear();
                    encode_row_payload(&batches[slot], row, &mut row_buf)?;
                    if let Some(existing) = consolidated.iter_mut().find(|e| e.0 == row_buf) {
                        existing.3 = existing.3.checked_add(w).ok_or_else(|| {
                            Error::SqlExec(
                                "Z-set weight overflow during MergeCursor consolidation".into(),
                            )
                        })?;
                    } else {
                        consolidated.push((row_buf.clone(), slot, row, w));
                    }
                }
                for (_, slot, row, net_w) in consolidated {
                    if net_w != 0 {
                        picks.push((slot, row));
                        out_keys.push_key(group_key)?;
                        out_weights.push(net_w);
                    }
                }
            }

            if !picks.is_empty() && batches.len() >= num_runs.saturating_add(8) {
                break;
            }
        }

        if picks.is_empty() {
            return Ok(None);
        }
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let eb = ExecBatch::with_weights(rb, Int64Array::from(out_weights))?;
        Ok(Some((eb, out_keys)))
    }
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
            let has_weights =
                mode == MergeMode::ZSetConsolidate || chunk.iter().any(|r| r.has_weights());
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
                let output = cursor.next_batch(cancelled)?;
                drop(writer_headroom);
                let Some((batch, keys)) = output else {
                    break;
                };
                writer.append_bounded(&batch, Some(&keys), stats)?;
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
    use arrow_array::{Int64Array, StringViewArray};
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
    fn reduce_sorted_runs_multi_pass_fanin_2_unlinks_intermediate_files() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, false),
        ]));

        let mut runs = Vec::new();
        for i in (0..15i64).rev() {
            runs.push(make_sorted_run(
                &mgr,
                &stats,
                &schema,
                &[i * 2, i * 2 + 1],
                &["a", "b"],
                None,
            ));
        }
        assert_eq!(mgr.active_file_count(), 15);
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
        assert_eq!(all, (0..30i64).collect::<Vec<_>>());
        drop(cursor);
        assert_eq!(mgr.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }
}
