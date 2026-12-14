//! Spine-backed incremental DBSP operators (`Distinct`, `Join`, `GroupBy`, `Window`, `TopK`)
//! and bounded-memory delta consolidation helpers.

pub mod agg;
pub mod distinct;
pub mod join;
pub mod topk;
pub mod window;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::take::take_record_batch;

use crate::error::{Error, Result};
use crate::exec::ExecutionConfig;
use crate::exec::batch::{
    ExecBatch, arrow_type_to_fdb, compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::{
    ColumnarSpine, MemoryManager, MemoryReservation, MergeCursor, MergeMode, MergeRunSource,
    ReservationKind, SpillManager, SpineBacking, SpineKeySpec, SpineRun, SpineSnapshot,
    logical_record_batch_bytes, record_batch_memory_bytes,
};
use crate::exec::vec_expr::ColumnarValue;

/// Factory creating [`ColumnarSpine`]s and bounded temporary [`DeltaConsolidator`]s with
/// shared memory/spill management and global compaction telemetry.
#[derive(Clone)]
pub struct SpineFactory {
    pub memory: Arc<MemoryManager>,
    pub spill: Arc<SpillManager>,
    /// Optional durable checkpoint directory root (Phase 6 hook; `None` in Phase 5).
    pub dir_root: Option<PathBuf>,
    pub mem_budget_bytes: usize,
    pub target_batch_size: usize,
    pub global_compactions: Option<Arc<AtomicU64>>,
    next_dir_spine_idx: Arc<AtomicU64>,
}

impl SpineFactory {
    pub fn ephemeral(
        memory: Arc<MemoryManager>,
        spill: Arc<SpillManager>,
        mem_budget_bytes: usize,
        target_batch_size: usize,
        global_compactions: Option<Arc<AtomicU64>>,
    ) -> Self {
        Self {
            memory,
            spill,
            dir_root: None,
            mem_budget_bytes: mem_budget_bytes.max(1),
            target_batch_size: target_batch_size.max(1),
            global_compactions,
            next_dir_spine_idx: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Create a persistent/stateful [`ColumnarSpine`] owned by an operator.
    pub fn create_spine(&self, schema: SchemaRef, key_spec: SpineKeySpec) -> ColumnarSpine {
        let backing = match &self.dir_root {
            Some(root) => {
                let idx = self.next_dir_spine_idx.fetch_add(1, Ordering::Relaxed);
                SpineBacking::Directory {
                    dir: root.join(format!("spine_{idx}")),
                    next_run_id: Arc::new(AtomicU64::new(1)),
                }
            }
            None => SpineBacking::ephemeral(Arc::clone(&self.spill)),
        };
        ColumnarSpine::new(
            schema,
            key_spec,
            self.mem_budget_bytes,
            Arc::clone(&self.memory),
            backing,
            self.target_batch_size,
            self.global_compactions.clone(),
        )
    }

    /// Create a temporary ephemeral [`DeltaConsolidator`] for intermediate or output deltas.
    pub fn create_temp_consolidator(&self, schema: SchemaRef) -> DeltaConsolidator {
        DeltaConsolidator::new(schema, self)
    }

    /// Construct an empty [`SpineSnapshot`] sharing this factory's memory manager & batch size.
    pub fn empty_snapshot(&self, schema: SchemaRef) -> SpineSnapshot {
        SpineSnapshot::empty(schema, Arc::clone(&self.memory), self.target_batch_size)
    }

    /// Build an [`ExecutionConfig`] matching this factory's memory/batch settings for shared
    /// pipeline spill evaluators (`WindowPartition`).
    pub fn exec_config(&self) -> ExecutionConfig {
        let limit = self.memory.limit_bytes();
        let trigger = self.memory.spill_trigger_bytes();
        let ratio = (trigger as f64 / limit.max(1) as f64).clamp(0.01, 1.0);
        ExecutionConfig {
            memory_limit_bytes: limit,
            spill_trigger_ratio: ratio,
            spill_dir: None,
            worker_threads: 1,
            target_batch_size: self.target_batch_size,
            target_batch_bytes: crate::exec::DEFAULT_TARGET_BATCH_BYTES.min(limit.max(1)),
            cursor_chunk_leaves: 64,
            spine_mem_budget_bytes: self.mem_budget_bytes,
        }
    }
}

/// Bounded-memory, spill-capable full-row Z-set delta consolidator.
///
/// Accumulates signed batches in `i128`, cancels opposing weights, discards zero-weight rows,
/// validates final `i64` output weights, and produces a replayable [`SpineSnapshot`] (in-memory
/// when small, spill-backed when oversized).
pub struct DeltaConsolidator {
    spine: ColumnarSpine,
    schema: SchemaRef,
    memory: Arc<MemoryManager>,
    spill: Arc<SpillManager>,
    mem_budget_bytes: usize,
    target_batch_size: usize,
    pushed_any: bool,
    total_abs_weight: u128,
}

impl DeltaConsolidator {
    pub fn new(schema: SchemaRef, factory: &SpineFactory) -> Self {
        let backing = SpineBacking::ephemeral(Arc::clone(&factory.spill));
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            factory.mem_budget_bytes,
            Arc::clone(&factory.memory),
            backing,
            factory.target_batch_size,
            None,
        );
        spine.set_enable_bloom(false);
        Self {
            spine,
            schema,
            memory: Arc::clone(&factory.memory),
            spill: Arc::clone(&factory.spill),
            mem_budget_bytes: factory.mem_budget_bytes,
            target_batch_size: factory.target_batch_size,
            pushed_any: false,
            total_abs_weight: 0,
        }
    }

    /// Push a weighted `ExecBatch` into the consolidator (spilling automatically if large).
    pub fn push_batch(&mut self, batch: &ExecBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.pushed_any = true;
        if let Some(ws) = batch.weights_slice() {
            for &w in ws {
                self.total_abs_weight = self
                    .total_abs_weight
                    .saturating_add(u128::from(w.unsigned_abs()));
            }
        } else {
            self.total_abs_weight = self
                .total_abs_weight
                .saturating_add(batch.num_rows() as u128);
        }
        self.spine.insert_delta(batch)
    }

    /// Push a single weighted `ExecBatch` whose rows already have validated `i128` weights
    /// (splitting any `i128` outside `i64` into signed `i64` pieces so intermediate terms
    /// cancel cleanly in `finish`).
    pub fn push_wide_weighted_batch(&mut self, rb: RecordBatch, weights: &[i128]) -> Result<()> {
        let n = rb.num_rows();
        if n == 0 {
            return Ok(());
        }
        debug_assert_eq!(n, weights.len());
        let mut fast_all_fit = true;
        for &w in weights {
            if w != 0 && i64::try_from(w).is_err() {
                fast_all_fit = false;
                break;
            }
        }
        if fast_all_fit {
            let ws: Vec<i64> = weights.iter().map(|&w| w as i64).collect();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
            return self.push_batch(&eb);
        }
        let byte_cap = (self.memory.limit_bytes() / 16).clamp(16 * 1024, 256 * 1024);
        let mut indices: Vec<u32> = Vec::with_capacity(n.min(self.target_batch_size));
        let mut out_ws: Vec<i64> = Vec::with_capacity(n.min(self.target_batch_size));
        let mut acc_bytes = 0usize;
        for (row, &w) in weights.iter().enumerate() {
            let row_bytes = spill_gather_row_bytes(&rb, row).saturating_add(8);
            let mut rem = w;
            while rem != 0 {
                if !indices.is_empty()
                    && (indices.len() >= self.target_batch_size
                        || acc_bytes.saturating_add(row_bytes) > byte_cap)
                {
                    let mut work_res = self.memory.reserve_with_kind(
                        "consolidator_wide_split",
                        ReservationKind::Spine,
                        None,
                    );
                    let _ = work_res.try_grow(acc_bytes.saturating_add(indices.len() * 12));
                    let sub_rb = take_rows_compact(&self.schema, &rb, &indices)?;
                    let eb = ExecBatch::with_weights(
                        sub_rb,
                        Int64Array::from(std::mem::take(&mut out_ws)),
                    )?;
                    self.push_batch(&eb)?;
                    drop(eb);
                    drop(work_res);
                    indices.clear();
                    acc_bytes = 0;
                }
                let piece = if rem > i128::from(i64::MAX) {
                    i64::MAX
                } else if rem < i128::from(i64::MIN) {
                    i64::MIN
                } else {
                    rem as i64
                };
                rem -= i128::from(piece);
                indices.push(row as u32);
                out_ws.push(piece);
                acc_bytes = acc_bytes.saturating_add(row_bytes);
            }
        }
        if !indices.is_empty() {
            let mut work_res = self.memory.reserve_with_kind(
                "consolidator_wide_split",
                ReservationKind::Spine,
                None,
            );
            let _ = work_res.try_grow(acc_bytes.saturating_add(indices.len() * 12));
            let sub_rb = take_rows_compact(&self.schema, &rb, &indices)?;
            let eb = ExecBatch::with_weights(sub_rb, Int64Array::from(out_ws))?;
            self.push_batch(&eb)?;
            drop(eb);
            drop(work_res);
        }
        Ok(())
    }

    /// Finalize consolidation: eliminate zero-weight rows, validate final `i64` weights, and
    /// return an immutable, constant-time cloneable [`SpineSnapshot`].
    pub fn finish(self) -> Result<SpineSnapshot> {
        if !self.pushed_any {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        let snap = self.spine.snapshot();
        if snap.is_physically_empty() {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        // Fast path: a single run (in-memory or on-disk) when total absolute weight <= i64::MAX
        // is guaranteed already consolidated, zero-weight eliminated, and free of split pieces.
        if snap.run_count() == 1 && self.total_abs_weight <= i64::MAX as u128 {
            return Ok(snap);
        }
        if snap.run_count() == 1
            && let SpineRun::InMemory(mem) = &snap.runs()[0]
        {
            let keys = mem.keys();
            let all_distinct = (1..keys.len()).all(|i| keys.key_at(i - 1) != keys.key_at(i));
            if all_distinct {
                return Ok(snap);
            }
        }

        // If any run has already spilled to disk (or memory pressure is active), delegate to
        // `ColumnarSpine::compact_into_single_disk_run(false)` which performs multi-pass fan-in
        // reduction and releases intermediate runs as each pass completes.
        let has_disk_runs = snap.runs().iter().any(|r| matches!(r, SpineRun::OnDisk(_)));
        if has_disk_runs || self.memory.should_spill() {
            drop(snap);
            return match self.spine.compact_into_single_disk_run(false)? {
                Some(reader) => Ok(SpineSnapshot::from_runs(
                    self.schema,
                    vec![SpineRun::OnDisk(reader)],
                    self.memory,
                    self.target_batch_size,
                )),
                None => Ok(SpineSnapshot::empty(
                    self.schema,
                    self.memory,
                    self.target_batch_size,
                )),
            };
        }

        // All-in-memory small delta consolidation path.
        let sources: Vec<MergeRunSource> = snap
            .runs()
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        let cancelled = AtomicBool::new(false);
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("delta_consolidate_merge", ReservationKind::Spine, None),
        )?;

        let mut ram_batches: Vec<ExecBatch> = Vec::new();
        let mut ram_bytes = 0usize;
        let max_block = (self.memory.limit_bytes() / 16).clamp(32 * 1024, 256 * 1024);
        cursor.set_output_limit(max_block);
        let mut fell_back_to_disk = false;
        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            if eb.is_empty() {
                continue;
            }
            let added = crate::exec::spill::exec_batch_memory_bytes(&eb)
                .saturating_add(keys.memory_bytes());
            if ram_bytes.saturating_add(added) > self.mem_budget_bytes || self.memory.should_spill()
            {
                fell_back_to_disk = true;
                break;
            }
            ram_bytes = ram_bytes.saturating_add(added);
            ram_batches.push(eb);
        }
        drop(cursor);
        if fell_back_to_disk {
            drop(ram_batches);
            drop(snap);
            return match self.spine.compact_into_single_disk_run(false)? {
                Some(reader) => Ok(SpineSnapshot::from_runs(
                    self.schema,
                    vec![SpineRun::OnDisk(reader)],
                    self.memory,
                    self.target_batch_size,
                )),
                None => Ok(SpineSnapshot::empty(
                    self.schema,
                    self.memory,
                    self.target_batch_size,
                )),
            };
        }
        drop(snap);
        drop(self.spine);

        if ram_batches.is_empty() {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }

        // Pack `ram_batches` into one `MemSpineRun` via a fresh temporary spine (already sorted
        // and consolidated, so 1 single run).
        let combined = if ram_batches.len() == 1 {
            ram_batches.pop().unwrap()
        } else {
            let rbs: Vec<RecordBatch> = ram_batches.iter().map(|b| b.batch.clone()).collect();
            let mut ws = Vec::new();
            for b in &ram_batches {
                ws.extend_from_slice(b.weights_slice().unwrap());
            }
            let rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), ws.len())?
            } else {
                let c = arrow_select::concat::concat_batches(&self.schema, &rbs)?;
                compact_owned_byte_view_record_batch(c)?
            };
            ExecBatch::with_weights(rb, Int64Array::from(ws))?
        };
        let mut final_spine = ColumnarSpine::new(
            Arc::clone(&self.schema),
            SpineKeySpec::FullRow,
            self.mem_budget_bytes,
            Arc::clone(&self.memory),
            SpineBacking::ephemeral(Arc::clone(&self.spill)),
            self.target_batch_size,
            None,
        );
        final_spine.set_enable_bloom(false);
        final_spine.insert_delta(&combined)?;
        Ok(final_spine.snapshot())
    }
}

/// Gather `indices` from `batch` and compact byte-view buffers (handling 0-column schemas cleanly).
pub(crate) fn take_rows_compact(
    schema: &SchemaRef,
    batch: &RecordBatch,
    indices: &[u32],
) -> Result<RecordBatch> {
    if indices.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(schema), indices.len());
    }
    let idx_arr = UInt32Array::from(indices.to_vec());
    let taken = take_record_batch(batch, &idx_arr)?;
    compact_owned_byte_view_record_batch(taken)
}

/// Align a `RecordBatch` to `target_schema` (matching exact field names, nullability, and
/// coercing column types when `UnionAll` branches differ in type, e.g. `Int32` vs `Int64`).
pub(crate) fn align_batch_schema(
    batch: RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if target_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(target_schema), n);
    }
    if batch.schema() == *target_schema {
        return Ok(batch);
    }
    if batch.num_columns() != target_schema.fields().len() {
        return Err(Error::InvalidSchema(format!(
            "cannot align batch with {} columns to target schema with {} columns",
            batch.num_columns(),
            target_schema.fields().len()
        )));
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for (col, field) in batch.columns().iter().zip(target_schema.fields().iter()) {
        if col.data_type() == field.data_type() {
            cols.push(Arc::clone(col));
        } else {
            let dt = arrow_type_to_fdb(field.data_type())?;
            let coerced = ColumnarValue::Array(Arc::clone(col)).into_array(n, dt)?;
            cols.push(coerced);
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(target_schema), cols)?)
}

/// Attach a uniform constant `weight` to an unweighted `ExecBatch`.
pub(crate) fn with_uniform_weight(batch: RecordBatch, weight: i64) -> Result<ExecBatch> {
    let n = batch.num_rows();
    let weights = Int64Array::from(vec![weight; n]);
    ExecBatch::with_weights(batch, weights)
}

/// Stateful chunked positive-weight expander: expands rows with `weight > 0` into unweighted
/// `ExecBatch`es bounded by both `chunk_size` rows and `max_chunk_bytes` (with pre-admission of
/// gathered copies into `MemoryManager` so wide rows with high multiplicity cannot bypass the cap).
pub(crate) struct PositiveWeightExpander {
    batch: Option<ExecBatch>,
    schema: SchemaRef,
    row_idx: usize,
    remaining_for_row: u64,
    chunk_size: usize,
    max_chunk_bytes: usize,
    res_template: MemoryReservation,
    all_unit_weights: bool,
}

impl PositiveWeightExpander {
    pub(crate) fn new(
        batch: ExecBatch,
        chunk_size: usize,
        max_chunk_bytes: usize,
        res_template: MemoryReservation,
    ) -> Self {
        let schema = batch.schema();
        let all_unit_weights = batch
            .weights_slice()
            .is_none_or(|ws| ws.iter().all(|&w| w == 1));
        let mut exp = Self {
            batch: Some(batch),
            schema,
            row_idx: 0,
            remaining_for_row: 0,
            chunk_size: chunk_size.max(1),
            max_chunk_bytes: max_chunk_bytes.max(1),
            res_template,
            all_unit_weights,
        };
        exp.advance_to_next_positive();
        exp
    }

    fn advance_to_next_positive(&mut self) {
        let Some(batch) = self.batch.as_ref() else {
            self.remaining_for_row = 0;
            return;
        };
        let n = batch.num_rows();
        let ws = batch.weights_slice();
        while self.row_idx < n {
            let w = ws.map_or(1i64, |s| s[self.row_idx]);
            if w > 0 {
                self.remaining_for_row = w as u64;
                return;
            }
            self.row_idx += 1;
        }
        self.remaining_for_row = 0;
    }

    /// Return the next unweighted chunk (bounded by `chunk_size` rows and `max_chunk_bytes`), or
    /// `Ok(None)` when done.
    pub(crate) fn next_chunk(&mut self) -> Result<Option<ExecBatch>> {
        let n = match self.batch.as_ref() {
            Some(b) => b.num_rows(),
            None => return Ok(None),
        };
        if self.row_idx >= n {
            self.batch = None;
            return Ok(None);
        }

        // Fast path: all weights == 1 -> emit zero-copy slices preserving `BatchOwnership`.
        if self.all_unit_weights {
            let rb = &self.batch.as_ref().unwrap().batch;
            if self.row_idx == 0
                && n <= self.chunk_size
                && logical_record_batch_bytes(rb) <= self.max_chunk_bytes
            {
                let eb = self.batch.take().unwrap();
                self.row_idx = n;
                self.remaining_for_row = 0;
                return Ok(Some(ExecBatch::from_parts(eb.batch, None, eb.ownership)));
            }
            let start = self.row_idx;
            let mut len = 0usize;
            let mut acc_bytes = 0usize;
            while start + len < n && len < self.chunk_size {
                let row_bytes = spill_gather_row_bytes(rb, start + len).max(8);
                if len > 0 && acc_bytes.saturating_add(row_bytes) > self.max_chunk_bytes {
                    break;
                }
                acc_bytes = acc_bytes.saturating_add(row_bytes);
                len += 1;
            }
            let end = start + len;
            self.row_idx = end;
            if end >= n {
                let eb = self.batch.take().unwrap();
                self.remaining_for_row = 0;
                let sliced = eb.slice_owned(start, len);
                return Ok(Some(ExecBatch::from_parts(
                    sliced.batch,
                    None,
                    sliced.ownership,
                )));
            }
            self.remaining_for_row = 1;
            let sliced = self.batch.as_ref().unwrap().slice(start, len);
            return Ok(Some(ExecBatch::from_parts(
                sliced.batch,
                None,
                sliced.ownership,
            )));
        }

        let avail = self.res_template.available_bytes();
        let byte_cap = self.max_chunk_bytes.min(avail.saturating_div(2).max(1));
        let mut indices: Vec<u32> = Vec::with_capacity(self.chunk_size.min(4096));
        let mut acc_bytes = 0usize;
        while self.row_idx < n && indices.len() < self.chunk_size {
            let row_bytes =
                spill_gather_row_bytes(&self.batch.as_ref().unwrap().batch, self.row_idx).max(8);
            if !indices.is_empty() && acc_bytes.saturating_add(row_bytes) > byte_cap {
                break;
            }
            let max_by_rows = self.chunk_size - indices.len();
            let max_by_bytes = (byte_cap.saturating_sub(acc_bytes) / row_bytes)
                .max(usize::from(indices.is_empty()));
            let take = (max_by_rows.min(max_by_bytes) as u64).min(self.remaining_for_row);
            if take == 0 {
                break;
            }
            for _ in 0..take {
                indices.push(self.row_idx as u32);
            }
            acc_bytes = acc_bytes.saturating_add((take as usize).saturating_mul(row_bytes));
            self.remaining_for_row -= take;
            if self.remaining_for_row == 0 {
                self.row_idx += 1;
                self.advance_to_next_positive();
            }
        }
        if indices.is_empty() {
            self.batch = None;
            return Ok(None);
        }
        let est = acc_bytes
            .saturating_add(indices.len().saturating_mul(4))
            .max(64);
        let mut chunk_res = self.res_template.sibling("positive_weight_expander");
        chunk_res.try_grow(est)?;
        let rb = take_rows_compact(&self.schema, &self.batch.as_ref().unwrap().batch, &indices)?;
        if self.row_idx >= n {
            // Drop input batch early so its reservation is released before any alignment growth.
            self.batch = None;
        }
        let actual = record_batch_memory_bytes(&rb);
        chunk_res.resize(actual)?;
        Ok(Some(ExecBatch::new(rb).attach_reservation(chunk_res)))
    }
}

/// Extract column values at `row` from a `RecordBatch`.
pub(crate) fn extract_row_values(
    batch: &RecordBatch,
    row: usize,
) -> Result<Vec<crate::types::Value>> {
    let mut out = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        out.push(crate::exec::batch::extract_value_at(col.as_ref(), row)?);
    }
    Ok(out)
}
