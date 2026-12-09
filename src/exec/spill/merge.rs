//! Reusable k-way streaming `MergeCursor` over any mix of in-memory sorted runs and
//! on-disk `.run` / `.spine` files, supporting both `RawSort` (OLAP) and `ZSetConsolidate`
//! (DBSP / `Distinct`) modes plus `O(log B)` `seek` and multi-pass fan-in reduction.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_select::interleave::interleave;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, compact_sparse_byte_view_record_batch, zero_col_record_batch};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{MemoryManager, MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::run_file::{RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir};
use crate::index::key::encode_value;
use crate::sql::types::ColumnReader;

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
    /// Current loaded batch & keys (None once exhausted).
    current_batch: Option<ExecBatch>,
    current_keys: Option<EncodedKeys>,
    /// Current row index within `current_batch`.
    row_idx: usize,
    /// Bytes currently attributed to `MergeCursor::reservation` for this run's loaded block.
    loaded_bytes: usize,
}

enum RunCursorSource {
    InMemoryConsumed,
    OnDisk {
        reader: Arc<RunFileReader>,
        next_block_idx: usize,
    },
}

impl RunCursor {
    fn from_source(src: MergeRunSource, reservation: &mut MemoryReservation) -> Result<Self> {
        match src {
            MergeRunSource::InMemory { batch, keys } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RunCursorSource::InMemoryConsumed,
                        current_batch: None,
                        current_keys: None,
                        row_idx: 0,
                        loaded_bytes: 0,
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
                    source: RunCursorSource::InMemoryConsumed,
                    current_batch: Some(batch),
                    current_keys: Some(keys),
                    row_idx: 0,
                    loaded_bytes: 0,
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
                    loaded_bytes: 0,
                };
                cur.load_next_block(reservation)?;
                Ok(cur)
            }
        }
    }

    #[inline]
    fn current_key(&self) -> Option<&[u8]> {
        let keys = self.current_keys.as_ref()?;
        (self.row_idx < keys.len()).then(|| keys.key_at(self.row_idx))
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

    fn load_next_block(&mut self, reservation: &mut MemoryReservation) -> Result<bool> {
        // Release previous block's reservation first.
        if self.loaded_bytes > 0 {
            reservation.shrink(self.loaded_bytes);
            self.loaded_bytes = 0;
        }
        self.current_batch = None;
        self.current_keys = None;
        self.row_idx = 0;

        let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
        } = &mut self.source
        else {
            return Ok(false);
        };

        while *next_block_idx < reader.block_count() {
            let idx = *next_block_idx;
            *next_block_idx += 1;
            let (batch, keys_opt) = reader.read_block(idx)?;
            if batch.is_empty() {
                continue;
            }
            let keys = keys_opt.ok_or_else(|| Error::SpillCorrupt {
                path: reader.path().to_path_buf(),
                reason: format!("sorted merge block {idx} missing encoded keys"),
            })?;
            let bytes = exec_batch_memory_bytes(&batch).saturating_add(keys.memory_bytes());
            // Best-effort soft tracking: if a single run's block slightly pushes over limit
            // during merge, still track what fits without aborting unless genuinely impossible.
            if reservation.try_grow(bytes).is_ok() {
                self.loaded_bytes = bytes;
            }
            self.current_batch = Some(batch);
            self.current_keys = Some(keys);
            self.row_idx = 0;
            return Ok(true);
        }
        Ok(false)
    }

    /// Position this cursor at the first row whose encoded key is `>= target_key`.
    fn seek(&mut self, target_key: &[u8], reservation: &mut MemoryReservation) -> Result<()> {
        match &mut self.source {
            RunCursorSource::InMemoryConsumed => {
                if let Some(keys) = &self.current_keys {
                    let pos = binary_search_keys(keys, target_key);
                    if pos >= keys.len() {
                        self.current_batch = None;
                        self.current_keys = None;
                        self.row_idx = 0;
                    } else {
                        self.row_idx = pos;
                    }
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
#[derive(Eq, PartialEq)]
struct HeapItem {
    key: Vec<u8>,
    run_idx: usize,
    row_idx: usize,
}

impl Ord for HeapItem {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed for `BinaryHeap` (max-heap -> min-heap).
        other
            .key
            .cmp(&self.key)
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
    /// Whether any input run carries explicit Z-set weights (`weights = Some`).
    preserve_weights: bool,
}

impl MergeCursor {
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

        let mut runs = Vec::with_capacity(sources.len());
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (run_idx, src) in sources.into_iter().enumerate() {
            let cur = RunCursor::from_source(src, &mut reservation)?;
            if let Some(k) = cur.current_key() {
                heap.push(HeapItem {
                    key: k.to_vec(),
                    run_idx,
                    row_idx: cur.row_idx,
                });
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
            preserve_weights,
        })
    }

    /// Reposition all input runs to the first entry with `encoded_key >= target_key`.
    pub fn seek(&mut self, target_key: &[u8]) -> Result<()> {
        self.heap.clear();
        for (run_idx, cur) in self.runs.iter_mut().enumerate() {
            cur.seek(target_key, &mut self.reservation)?;
            if let Some(k) = cur.current_key() {
                self.heap.push(HeapItem {
                    key: k.to_vec(),
                    run_idx,
                    row_idx: cur.row_idx,
                });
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
            MergeMode::RawSort => self.next_batch_raw(cancelled),
            MergeMode::ZSetConsolidate => self.next_batch_consolidate(cancelled),
        }
    }

    fn advance_run(&mut self, run_idx: usize) -> Result<Option<RecordBatch>> {
        let cur = &mut self.runs[run_idx];
        cur.row_idx += 1;
        let exhausted_block = cur
            .current_batch
            .as_ref()
            .is_none_or(|b| cur.row_idx >= b.num_rows());
        let retired = if exhausted_block {
            let old = cur.current_batch.take().map(|eb| eb.batch);
            cur.load_next_block(&mut self.reservation)?;
            old
        } else {
            None
        };
        if let Some(k) = cur.current_key() {
            self.heap.push(HeapItem {
                key: k.to_vec(),
                run_idx,
                row_idx: cur.row_idx,
            });
        }
        Ok(retired)
    }

    fn next_batch_raw(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        if self.heap.is_empty() {
            return Ok(None);
        }
        // Maintain a staging list of `RecordBatch`es referenced by `picks`.
        // Slots `0..runs.len()` hold each run's current batch at the moment it was first picked;
        // if a run crosses a block boundary mid-batch, its previous batch is parked in `extra_batches`.
        let num_runs = self.runs.len();
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::with_capacity(self.target_batch_size.min(4096));
        let mut out_keys = EncodedKeys::with_capacity(self.target_batch_size.min(4096), 0);
        let mut out_weights: Vec<i64> = if self.preserve_weights {
            Vec::with_capacity(self.target_batch_size.min(4096))
        } else {
            Vec::new()
        };

        while picks.len() < self.target_batch_size {
            if picks.len() & 1023 == 0 && cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let Some(item) = self.heap.pop() else {
                break;
            };
            let r = item.run_idx;
            let row = item.row_idx;
            let slot = match active_slot[r] {
                Some(s) => s,
                None => {
                    let rb = self.runs[r]
                        .current_batch
                        .as_ref()
                        .expect("heap item references loaded run batch")
                        .batch
                        .clone();
                    let s = batches.len();
                    batches.push(rb);
                    active_slot[r] = Some(s);
                    s
                }
            };
            if self.preserve_weights {
                out_weights.push(self.runs[r].current_weight());
            }
            picks.push((slot, row));
            out_keys.push_key(&item.key)?;

            let retired = self.advance_run(r)?;
            if retired.is_some() {
                // Next pick from run `r` comes from a brand-new block, so clear `active_slot[r]`.
                active_slot[r] = None;
                // Bound number of retired batches pinned during one output batch.
                if batches.len() >= num_runs.saturating_add(8) {
                    break;
                }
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
        Ok(Some((eb, out_keys)))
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
            let group_key = first.key;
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
                let retired = cursor.advance_run(item_run)?;
                if retired.is_some() {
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
                if next_peek.key != group_key {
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
                    out_keys.push_key(&group_key)?;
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
                        out_keys.push_key(&group_key)?;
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
    compact_sparse_byte_view_record_batch(rb)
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
    let fanin = max_fanin.max(2);
    while runs.len() > fanin {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let mut next_level = Vec::with_capacity(runs.len().div_ceil(fanin));
        let mut iter = runs.into_iter();
        loop {
            let mut chunk = Vec::with_capacity(fanin);
            for _ in 0..fanin {
                match iter.next() {
                    Some(r) => chunk.push(r),
                    None => break,
                }
            }
            if chunk.is_empty() {
                break;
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
            let mut writer =
                RunFileWriter::create_spill(spill, query_id, Arc::clone(schema), opts, stats)?;
            while let Some((batch, keys)) = cursor.next_batch(cancelled)? {
                writer.append_block(&batch, Some(&keys), Some(stats))?;
            }
            // Drop cursor (and its consumed child `Arc<RunFileReader>`s) before moving to next chunk.
            drop(cursor);
            let merged = writer.finish(Some(stats))?;
            if merged.row_count() > 0 {
                next_level.push(merged);
            }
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

    fn make_sorted_run(
        mgr: &Arc<SpillManager>,
        stats: &AtomicExecutionStats,
        schema: &SchemaRef,
        ids: &[i64],
        vals: &[&str],
        weights: Option<&[i64]>,
    ) -> Arc<RunFileReader> {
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
        let keys = EncodedKeys::from_row_keys(&row_keys).unwrap();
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
