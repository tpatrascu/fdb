//! Vectorized `SortSink` (full in-memory sort) and O(k) `TopKSink` (bounded per-worker
//! binary max-heap with periodic compaction), using `src/index/key.rs` order-preserving keys.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, zero_col_record_batch};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::{checked_row_count_u32, concat_exec_batches};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeMode, RunFileReader, RunFileWriter, RunWriteOptions,
    SortKeyDir, exec_batch_memory_bytes, reduce_sorted_runs,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::expr::sql_compare;
use crate::types::{DataType, Value};

/// Stable, fallible merge sort that propagates the first comparator error immediately without
/// violating `Ord` or invoking `slice::sort_by`.
pub(crate) fn try_sort_by<T: Copy, F>(slice: &mut [T], mut cmp: F) -> Result<()>
where
    F: FnMut(T, T) -> Result<Ordering>,
{
    if slice.len() <= 1 {
        return Ok(());
    }
    let mut scratch = slice.to_vec();
    merge_sort_rec(&mut scratch, slice, &mut cmp)
}

fn merge_sort_rec<T: Copy, F>(src: &mut [T], dst: &mut [T], cmp: &mut F) -> Result<()>
where
    F: FnMut(T, T) -> Result<Ordering>,
{
    let len = src.len();
    if len <= 1 {
        return Ok(());
    }
    let mid = len / 2;
    let (src_left, src_right) = src.split_at_mut(mid);
    let (dst_left, dst_right) = dst.split_at_mut(mid);
    merge_sort_rec(dst_left, src_left, cmp)?;
    merge_sort_rec(dst_right, src_right, cmp)?;

    let mut i = 0;
    let mut j = 0;
    let mut k = 0;
    while i < src_left.len() && j < src_right.len() {
        if cmp(src_left[i], src_right[j])? != Ordering::Greater {
            dst[k] = src_left[i];
            i += 1;
        } else {
            dst[k] = src_right[j];
            j += 1;
        }
        k += 1;
    }
    if i < src_left.len() {
        dst[k..].copy_from_slice(&src_left[i..]);
    } else if j < src_right.len() {
        dst[k..].copy_from_slice(&src_right[j..]);
    }
    Ok(())
}

/// Compiled sort key specification for `SortSink`, `TopKSink`, and `WindowSink`.
#[derive(Debug, Clone)]
pub struct SortKeySpec {
    pub expr: VecExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

/// Evaluate sort keys and sort row indices `0..batch.num_rows()` stably.
///
/// Uses order-preserving encoded byte keys when all sort columns are uniform Arrow arrays/scalars
/// (fast path), falling back to `sql_compare` when any sort column is `ColumnarValue::Dynamic`.
pub(crate) fn sort_batch_indices(
    batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
) -> Result<Vec<u32>> {
    let n = batch.num_rows();
    let n_u32 = checked_row_count_u32(n, "sort")?;
    let mut indices: Vec<u32> = (0..n_u32).collect();
    if n == 0 || order_by.is_empty() {
        return Ok(indices);
    }
    if n == 1 {
        for ob in order_by {
            ob.expr.eval(batch, params)?;
        }
        return Ok(indices);
    }

    let mut evaled = Vec::with_capacity(order_by.len());
    let mut has_dynamic = false;
    for ob in order_by {
        let cv = ob.expr.eval(batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        evaled.push(cv);
    }

    if !has_dynamic {
        let mut row_keys = vec![Vec::with_capacity(order_by.len().saturating_mul(10)); n];
        for (cv, ob) in evaled.iter().zip(order_by.iter()) {
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
        }
        indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
        return Ok(indices);
    }

    // Rare fallback when a sort key is `ColumnarValue::Dynamic` (mixed-type CASE).
    try_sort_by(&mut indices, |a, b| {
        for (cv, ob) in evaled.iter().zip(order_by.iter()) {
            let va = cv.value_at(a as usize)?;
            let vb = cv.value_at(b as usize)?;
            let ord = compare_sort_values(&va, &vb, ob.asc, ob.nulls_first)?;
            if ord != Ordering::Equal {
                return Ok(ord);
            }
        }
        Ok(Ordering::Equal)
    })?;
    Ok(indices)
}

#[inline]
pub(crate) fn compare_sort_values(
    va: &Value,
    vb: &Value,
    asc: bool,
    nulls_first: bool,
) -> Result<Ordering> {
    Ok(match (va, vb) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, Value::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ => match sql_compare(va, vb)? {
            Some(o) => {
                if asc {
                    o
                } else {
                    o.reverse()
                }
            }
            None => Ordering::Equal,
        },
    })
}

fn gather_sorted_batches(
    full_batch: &ExecBatch,
    schema: &SchemaRef,
    indices: &[u32],
    chunk_size: usize,
) -> Result<Vec<ExecBatch>> {
    if indices.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(indices.len().div_ceil(chunk_size));
    for slice in indices.chunks(chunk_size) {
        let batch = if schema.fields().is_empty() && full_batch.weights.is_none() {
            ExecBatch::new(zero_col_record_batch(Arc::clone(schema), slice.len())?)
        } else {
            let idx_arr = UInt32Array::from(slice.to_vec());
            full_batch.take(&idx_arr)?
        };
        out.push(if indices.len() < full_batch.num_rows() {
            batch.compact_sparse_views()?
        } else {
            batch
        });
    }
    Ok(out)
}

// =========================================================================
// External Sort Spill Helpers (Shared by SortSink, TopKSink & WindowSink)
// =========================================================================

pub(crate) fn sort_key_dirs(order_by: &[SortKeySpec]) -> Vec<SortKeyDir> {
    order_by
        .iter()
        .map(|ob| SortKeyDir {
            asc: ob.asc,
            nulls_first: ob.nulls_first,
        })
        .collect()
}

/// Evaluate `order_by` into flat packed keys (`Ok(Some(keys))`) or `Ok(None)` if any sort key
/// produced `ColumnarValue::Dynamic` (heterogeneous types requiring `sql_compare` fallback).
pub(crate) fn try_encode_sort_keys(
    batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
) -> Result<Option<Vec<Vec<u8>>>> {
    let n = batch.num_rows();
    let mut evaled = Vec::with_capacity(order_by.len());
    for ob in order_by {
        let cv = ob.expr.eval(batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            return Ok(None);
        }
        evaled.push(cv);
    }
    let mut row_keys = vec![Vec::with_capacity(order_by.len().saturating_mul(10)); n];
    for (cv, ob) in evaled.iter().zip(order_by.iter()) {
        encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
    }
    Ok(Some(row_keys))
}

/// Sort `batches` by `order_by` and flush them into a single sorted `.run` spill file.
///
/// Returns `Ok(None)` if `order_by` contains a `ColumnarValue::Dynamic` key that cannot be
/// byte-encoded across runs.
fn flush_sorted_run(
    schema: &SchemaRef,
    order_by: &[SortKeySpec],
    batches: &[ExecBatch],
    ctx: &ExecContext<'_>,
) -> Result<Option<Arc<RunFileReader>>> {
    if batches.is_empty() {
        return Ok(None);
    }
    let full = concat_exec_batches(schema, batches)?;
    let n = full.num_rows();
    if n == 0 {
        return Ok(None);
    }
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let chunk = ctx.target_batch_size();
    let has_weights = full.weights.is_some();

    if order_by.is_empty() {
        let opts = RunWriteOptions::unsorted(has_weights);
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            Arc::clone(schema),
            opts,
            ctx.stats,
            ctx.reserve_memory("sort_run_index"),
        )?;
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            let slice = full.slice(offset, len).compact_sparse_views()?;
            writer.append_bounded(&slice, None, ctx.stats)?;
            offset += len;
        }
        return Ok(Some(writer.finish(Some(ctx.stats))?));
    }

    let Some(row_keys) = try_encode_sort_keys(&full.batch, order_by, ctx.params)? else {
        return Ok(None);
    };
    let n_u32 = checked_row_count_u32(n, "external sort flush")?;
    let mut indices: Vec<u32> = (0..n_u32).collect();
    indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let opts = RunWriteOptions::sorted(sort_key_dirs(order_by), has_weights);
    let mut writer = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(schema),
        opts,
        ctx.stats,
        ctx.reserve_memory("sort_run_index"),
    )?;

    for slice in indices.chunks(chunk) {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let batch = if schema.fields().is_empty() && !has_weights {
            ExecBatch::new(zero_col_record_batch(Arc::clone(schema), slice.len())?)
        } else {
            let idx_arr = UInt32Array::from(slice.to_vec());
            full.take(&idx_arr)?.compact_sparse_views()?
        };
        let mut packed_keys = EncodedKeys::with_capacity(slice.len(), slice.len().saturating_mul(12));
        for &idx in slice {
            packed_keys.push_key(&row_keys[idx as usize])?;
        }
        writer.append_bounded(&batch, Some(&packed_keys), ctx.stats)?;
    }
    Ok(Some(writer.finish(Some(ctx.stats))?))
}

/// Bound the size of new runs once the operator has already switched to external sort.
#[inline]
pub(crate) fn external_sort_run_flush_threshold(ctx: &ExecContext<'_>) -> usize {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let workers = ctx.worker_threads().max(1);
    (trigger / workers.saturating_mul(3)).max(32 * 1024)
}

/// Estimate hard-limit headroom for concatenating, sorting and gathering staged batches.
#[inline]
pub(crate) fn sort_workspace_exceeds_headroom(ctx: &ExecContext<'_>, staged_bytes: usize) -> bool {
    staged_bytes.saturating_mul(2) > ctx.memory_manager().available_bytes()
}

// =========================================================================
// SortSink (Unbounded ORDER BY with External Merge Sort Spill)
// =========================================================================

pub struct SortLocal {
    batches: Vec<ExecBatch>,
    reservation: MemoryReservation,
    spilled_runs: Vec<Arc<RunFileReader>>,
    observed_types: Vec<Option<DataType>>,
    has_dynamic: bool,
}

struct SortShared {
    staged: Vec<ExecBatch>,
    reservation: Option<MemoryReservation>,
    spilled_runs: Vec<Arc<RunFileReader>>,
    has_dynamic: bool,
}

impl SortShared {
    fn new() -> Self {
        Self {
            staged: Vec::new(),
            reservation: None,
            spilled_runs: Vec::new(),
            has_dynamic: false,
        }
    }

    fn clear(&mut self) {
        self.staged.clear();
        self.spilled_runs.clear();
        if let Some(r) = self.reservation.as_mut() {
            r.release_all();
        }
    }
}

/// Vectorized full-sort pipeline breaker with external merge sort spill writing sorted chunks
/// (or a lazy k-way `SortedMerge`) into a [`SpoolBuffer`].
pub struct SortSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    shared: Mutex<SortShared>,
    output: Arc<SpoolBuffer>,
}

impl SortSink {
    pub fn new(schema: SchemaRef, order_by: Vec<SortKeySpec>, output: Arc<SpoolBuffer>) -> Self {
        Self {
            schema,
            order_by,
            shared: Mutex::new(SortShared::new()),
            output,
        }
    }
}

impl PipelineSink for SortSink {
    type LocalState = SortLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(SortLocal {
            batches: Vec::new(),
            reservation: ctx.reserve_memory("sort_local"),
            spilled_runs: Vec::new(),
            observed_types: vec![None; self.order_by.len()],
            has_dynamic: false,
        })
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.is_empty() {
            return Ok(true);
        }
        checked_row_count_u32(batch.num_rows(), "sort")?;
        let batch = batch.compact_sparse_views()?;
        if !local.has_dynamic {
            for (idx, ob) in self.order_by.iter().enumerate() {
                if let Some(dt) = ob.expr.inferred_type() {
                    match local.observed_types[idx] {
                        None => local.observed_types[idx] = Some(dt),
                        Some(prev) if prev != dt => local.has_dynamic = true,
                        Some(_) => {}
                    }
                }
            }
        }
        let bytes = exec_batch_memory_bytes(&batch);
        let admission = local.reservation.try_grow(bytes);
        let staged_bytes = local.reservation.reserved();
        let must_flush = !matches!(admission, Ok(MemoryPressure::Ok))
            || sort_workspace_exceeds_headroom(ctx, staged_bytes)
            || (!local.spilled_runs.is_empty()
                && staged_bytes >= external_sort_run_flush_threshold(ctx));

        if must_flush && local.batches.is_empty() && !local.has_dynamic {
            // A single large batch can otherwise consume another worker's spill I/O headroom.
            local.reservation.release_all();
            if let Some(run) = flush_sorted_run(
                &self.schema,
                &self.order_by,
                std::slice::from_ref(&batch),
                ctx,
            )? {
                local.spilled_runs.push(run);
                return Ok(true);
            }
            local.has_dynamic = true;
            local.reservation.try_grow(bytes)?;
        } else if must_flush && !local.has_dynamic {
            let to_flush = std::mem::take(&mut local.batches);
            local.reservation.release_all();
            if let Some(run) = flush_sorted_run(&self.schema, &self.order_by, &to_flush, ctx)? {
                local.spilled_runs.push(run);
            } else {
                // Rare `ColumnarValue::Dynamic` sort key: cannot byte-encode across runs.
                local.has_dynamic = true;
                let kept_bytes: usize = to_flush.iter().map(exec_batch_memory_bytes).sum();
                local.reservation.try_grow(kept_bytes)?;
                local.batches = to_flush;
            }
            let admission = local.reservation.try_grow(bytes);
            if !local.has_dynamic
                && (bytes >= external_sort_run_flush_threshold(ctx)
                    || sort_workspace_exceeds_headroom(ctx, bytes)
                    || !matches!(admission, Ok(MemoryPressure::Ok)))
            {
                if admission.is_ok() {
                    local.reservation.shrink(bytes);
                }
                if let Some(run) = flush_sorted_run(
                    &self.schema,
                    &self.order_by,
                    std::slice::from_ref(&batch),
                    ctx,
                )? {
                    local.spilled_runs.push(run);
                    return Ok(true);
                }
                local.has_dynamic = true;
                local.reservation.try_grow(bytes)?;
            } else {
                admission?;
            }
        } else {
            admission?;
        }

        local.batches.push(batch);
        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.shared.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        let mut shared = self.shared.lock().unwrap();
        shared.spilled_runs.extend(local.spilled_runs);
        if local.has_dynamic {
            shared.has_dynamic = true;
        }
        if local.batches.is_empty() {
            local.reservation.release_all();
            return Ok(());
        }

        let already_spilled = !shared.spilled_runs.is_empty();
        let combined_bytes = shared
            .reservation
            .as_ref()
            .map_or(0, MemoryReservation::reserved)
            .saturating_add(local.reservation.reserved());
        let need_spill = !shared.has_dynamic
            && (already_spilled
                || sort_workspace_exceeds_headroom(ctx, combined_bytes)
                || ctx.memory_manager().should_spill());

        if need_spill {
            let local_batches = std::mem::take(&mut local.batches);
            let local_bytes = local.reservation.reserved();
            local.reservation.release_all();
            if let Some(run) =
                flush_sorted_run(&self.schema, &self.order_by, &local_batches, ctx)?
            {
                shared.spilled_runs.push(run);
                return Ok(());
            }
            shared.has_dynamic = true;
            local.reservation.try_grow(local_bytes)?;
            local.batches = local_batches;
        }

        let res = shared
            .reservation
            .get_or_insert_with(|| ctx.reserve_memory("sort_shared"));
        res.absorb(&mut local.reservation);
        shared.staged.extend(local.batches);
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut shared = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, SortShared::new())
        };
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        if shared.staged.is_empty() && shared.spilled_runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Check if in-memory sort needs to spill before allocating `concat + keys + gather`.
        let staged_bytes = shared
            .reservation
            .as_ref()
            .map_or(0, MemoryReservation::reserved);
        if shared.spilled_runs.is_empty()
            && !shared.has_dynamic
            && (ctx.memory_manager().should_spill()
                || sort_workspace_exceeds_headroom(ctx, staged_bytes))
        {
            if let Some(res) = shared.reservation.as_mut() {
                res.release_all();
            }
            if let Some(run) = flush_sorted_run(&self.schema, &self.order_by, &shared.staged, ctx)?
            {
                shared.staged.clear();
                shared.spilled_runs.push(run);
            } else if let Some(res) = shared.reservation.as_mut() {
                res.try_grow(staged_bytes)?;
            }
        }

        if !shared.spilled_runs.is_empty() {
            // Flush any trailing staged batches into one final sorted run.
            if !shared.staged.is_empty() {
                let trailing = std::mem::take(&mut shared.staged);
                if let Some(r) = shared.reservation.as_mut() {
                    r.release_all();
                }
                if let Some(run) = flush_sorted_run(&self.schema, &self.order_by, &trailing, ctx)? {
                    shared.spilled_runs.push(run);
                }
            }
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if self.order_by.is_empty() {
                self.output.seal_spilled_runs(shared.spilled_runs);
                return Ok(());
            }
            let dirs = sort_key_dirs(&self.order_by);
            let reduced = reduce_sorted_runs(
                shared.spilled_runs,
                &self.schema,
                &dirs,
                MergeMode::RawSort,
                64,
                ctx.target_batch_size(),
                ctx.query_id(),
                ctx.memory_manager(),
                ctx.spill_manager(),
                ctx.stats,
                ctx.cancelled,
            )?;
            self.output
                .seal_sorted_merge(Arc::clone(&self.schema), reduced, 0, None);
            return Ok(());
        }

        // Pure in-memory fast path.
        let full = concat_exec_batches(&self.schema, &shared.staged)?;
        shared.staged.clear();
        if let Some(r) = shared.reservation.as_mut() {
            r.release_all();
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let indices = sort_batch_indices(&full.batch, &self.order_by, ctx.params)?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let batches =
            gather_sorted_batches(&full, &self.schema, &indices, ctx.target_batch_size())?;
        drop(full);
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        self.output.push_batches_checked(batches, ctx)?;
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

// =========================================================================
// TopKSink (O(k) Bounded Max-Heap with External Sort Fallback)
// =========================================================================

#[derive(Clone, Eq, PartialEq)]
struct TopKEntry {
    key: Vec<u8>,
    batch_idx: u32,
    row_idx: u32,
}

impl Ord for TopKEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on `key`: worst (largest) entry sits at `heap.peek()` for O(1) rejection.
        self.key
            .cmp(&other.key)
            .then_with(|| self.batch_idx.cmp(&other.batch_idx))
            .then_with(|| self.row_idx.cmp(&other.row_idx))
    }
}

impl PartialOrd for TopKEntry {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[inline]
fn concrete_non_null_type(cv: &ColumnarValue) -> Option<DataType> {
    match cv {
        ColumnarValue::Array(arr) if arr.null_count() == arr.len() => None,
        _ => cv.data_type(),
    }
}

pub struct TopKLocal {
    batches: Vec<ExecBatch>,
    retained_rows: usize,
    heap: BinaryHeap<TopKEntry>,
    /// First non-null concrete `DataType` observed per sort key column.
    /// Any subsequent batch yielding a different non-null concrete type triggers `fallback_dynamic`.
    observed_types: Vec<Option<DataType>>,
    /// Set if any sort key returned `ColumnarValue::Dynamic` or changed concrete type across
    /// batches (falls back to full sort over surviving prefix + remaining batches).
    fallback_dynamic: bool,
    /// Memory reservation tracking retained batches and heap entries.
    reservation: MemoryReservation,
    /// When `true`, `k + offset` exceeded the memory budget so this worker switched to external
    /// sorted-run spilling.
    spilled_mode: bool,
    spilled_runs: Vec<Arc<RunFileReader>>,
}

impl TopKLocal {
    fn new(_cap: usize, num_keys: usize, reservation: MemoryReservation) -> Self {
        Self {
            batches: Vec::new(),
            retained_rows: 0,
            heap: BinaryHeap::new(),
            observed_types: vec![None; num_keys],
            fallback_dynamic: false,
            reservation,
            spilled_mode: false,
            spilled_runs: Vec::new(),
        }
    }

    fn estimated_bytes(&self) -> usize {
        let batch_bytes: usize = self.batches.iter().map(exec_batch_memory_bytes).sum();
        let heap_bytes = self.heap.len().saturating_mul(48);
        batch_bytes.saturating_add(heap_bytes)
    }

    /// Compact dead rows out of `self.batches` so retained memory stays strictly O(k).
    fn compact(&mut self, schema: &SchemaRef) -> Result<()> {
        if self.heap.is_empty() {
            self.batches.clear();
            self.retained_rows = 0;
            self.reservation.release_all();
            return Ok(());
        }
        let entries: Vec<TopKEntry> = self.heap.drain().collect();
        checked_row_count_u32(entries.len(), "top-k compact")?;
        let compacted = gather_entries_into_batch(schema, &self.batches, &entries)?;
        self.batches.clear();
        self.retained_rows = compacted.num_rows();
        self.batches.push(compacted);
        for (new_row, mut entry) in entries.into_iter().enumerate() {
            entry.batch_idx = 0;
            entry.row_idx = checked_row_count_u32(new_row, "top-k compact")?;
            self.heap.push(entry);
        }
        let _ = self.reservation.resize(self.estimated_bytes());
        Ok(())
    }

    /// Drain current heap entries into a sorted `.run` file and switch to external sort spilling.
    fn switch_to_spilled_mode(
        &mut self,
        schema: &SchemaRef,
        order_by: &[SortKeySpec],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if !self.heap.is_empty() {
            let entries: Vec<TopKEntry> = self.heap.drain().collect();
            let gathered = gather_entries_into_batch(schema, &self.batches, &entries)?;
            self.batches.clear();
            self.retained_rows = 0;
            self.reservation.release_all();
            if let Some(run) =
                flush_sorted_run(schema, order_by, std::slice::from_ref(&gathered), ctx)?
            {
                self.spilled_runs.push(run);
            } else {
                self.fallback_dynamic = true;
                self.batches.push(gathered);
                return Ok(());
            }
        } else {
            self.batches.clear();
            self.retained_rows = 0;
            self.reservation.release_all();
        }
        self.spilled_mode = true;
        Ok(())
    }

    /// Preserve the surviving heap entries from any prior homogeneous prefix and switch to
    /// full-sort fallback for the current and all subsequent batches.
    fn switch_to_fallback(&mut self, schema: &SchemaRef) -> Result<()> {
        if self.heap.is_empty() {
            self.batches.clear();
            self.retained_rows = 0;
        } else {
            let entries: Vec<TopKEntry> = self.heap.drain().collect();
            let compacted = gather_entries_into_batch(schema, &self.batches, &entries)?;
            self.batches.clear();
            self.retained_rows = compacted.num_rows();
            self.batches.push(compacted);
        }
        self.fallback_dynamic = true;
        Ok(())
    }

    fn into_surviving_batch(
        mut self,
        schema: &SchemaRef,
    ) -> Result<(Option<ExecBatch>, Vec<Arc<RunFileReader>>, bool)> {
        self.reservation.release_all();
        let runs = std::mem::take(&mut self.spilled_runs);
        let dyn_flag = self.fallback_dynamic;
        if self.spilled_mode || self.fallback_dynamic {
            if self.batches.is_empty() {
                return Ok((None, runs, dyn_flag));
            }
            return Ok((Some(concat_exec_batches(schema, &self.batches)?), runs, dyn_flag));
        }
        if self.heap.is_empty() {
            return Ok((None, runs, dyn_flag));
        }
        let entries: Vec<TopKEntry> = self.heap.into_vec();
        Ok((
            Some(gather_entries_into_batch(schema, &self.batches, &entries)?),
            runs,
            dyn_flag,
        ))
    }
}

fn gather_entries_into_batch(
    schema: &SchemaRef,
    batches: &[ExecBatch],
    entries: &[TopKEntry],
) -> Result<ExecBatch> {
    if entries.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() && batches.iter().all(|b| b.weights.is_none()) {
        return Ok(ExecBatch::new(zero_col_record_batch(
            Arc::clone(schema),
            entries.len(),
        )?));
    }
    if batches.len() == 1 {
        let idx = UInt32Array::from(entries.iter().map(|e| e.row_idx).collect::<Vec<_>>());
        let taken = batches[0].take(&idx)?;
        let rb = if taken.batch.schema_ref() == schema {
            taken.batch
        } else if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), taken.num_rows())?
        } else {
            RecordBatch::try_new(Arc::clone(schema), taken.batch.columns().to_vec())?
        };
        return ExecBatch {
            batch: rb,
            weights: taken.weights,
        }
        .compact_sparse_views();
    }
    // Group rows by batch index (preserving `entries` order via a single concat + take).
    let mut offsets = Vec::with_capacity(batches.len());
    let mut total = 0u32;
    for b in batches {
        offsets.push(total);
        let rows_u32 = checked_row_count_u32(b.num_rows(), "top-k gather")?;
        total = total.checked_add(rows_u32).ok_or_else(|| {
            Error::SqlExec("top-k gather: combined row count exceeds u32::MAX".into())
        })?;
    }
    let full = concat_exec_batches(schema, batches)?;
    let mut global_idx = Vec::with_capacity(entries.len());
    for e in entries {
        let base = *offsets.get(e.batch_idx as usize).ok_or_else(|| {
            Error::SqlExec(format!(
                "top-k gather: batch index {} out of bounds",
                e.batch_idx
            ))
        })?;
        let idx = base
            .checked_add(e.row_idx)
            .ok_or_else(|| Error::SqlExec("top-k gather: global row index overflow".into()))?;
        global_idx.push(idx);
    }
    let idx_arr = UInt32Array::from(global_idx);
    full.take(&idx_arr)?.compact_sparse_views()
}

struct TopKShared {
    staged: Vec<ExecBatch>,
    spilled_runs: Vec<Arc<RunFileReader>>,
    has_dynamic: bool,
}

impl TopKShared {
    fn new() -> Self {
        Self {
            staged: Vec::new(),
            spilled_runs: Vec::new(),
            has_dynamic: false,
        }
    }
}

/// Fused `ORDER BY ... LIMIT k [OFFSET o]` breaker keeping strictly O(k + o) surviving rows
/// per worker via a bounded binary max-heap, falling back cleanly to external merge sort if
/// `k + o` itself exceeds the memory budget.
pub struct TopKSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    heap_cap: usize,
    shared: Mutex<TopKShared>,
    output: Arc<SpoolBuffer>,
}

impl TopKSink {
    pub fn new(
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        offset: usize,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        let heap_cap = if limit == 0 {
            0
        } else {
            offset.saturating_add(limit)
        };
        Self {
            schema,
            order_by,
            limit,
            offset,
            heap_cap,
            shared: Mutex::new(TopKShared::new()),
            output,
        }
    }
}

impl PipelineSink for TopKSink {
    type LocalState = TopKLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(TopKLocal::new(
            self.heap_cap,
            self.order_by.len(),
            ctx.reserve_memory("topk_local"),
        ))
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.limit == 0 {
            return Ok(false);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        let n_u32 = checked_row_count_u32(n, "top-k consume")?;

        // Spilled external-sort mode (when `k + offset` itself exceeded memory budget).
        if local.spilled_mode {
            let batch = batch.compact_sparse_views()?;
            let bytes = exec_batch_memory_bytes(&batch);
            let flush_thresh = external_sort_run_flush_threshold(ctx);
            let admit = |reservation: &mut MemoryReservation| {
                if reservation.reserved().saturating_add(bytes) >= flush_thresh {
                    return false;
                }
                match reservation.try_grow(bytes) {
                    Ok(MemoryPressure::Ok) => true,
                    Ok(MemoryPressure::ShouldSpill) => {
                        reservation.shrink(bytes);
                        false
                    }
                    Err(_) => false,
                }
            };
            if admit(&mut local.reservation) {
                local.batches.push(batch);
                return Ok(true);
            }
            if !local.batches.is_empty() {
                let to_flush = std::mem::take(&mut local.batches);
                local.reservation.release_all();
                if let Some(run) = flush_sorted_run(&self.schema, &self.order_by, &to_flush, ctx)? {
                    local.spilled_runs.push(run);
                } else {
                    local.fallback_dynamic = true;
                    local.spilled_mode = false;
                    local.batches = to_flush;
                    local.batches.push(batch);
                    return Ok(true);
                }
                if admit(&mut local.reservation) {
                    local.batches.push(batch);
                    return Ok(true);
                }
            }
            if let Some(run) = flush_sorted_run(
                &self.schema,
                &self.order_by,
                std::slice::from_ref(&batch),
                ctx,
            )? {
                local.spilled_runs.push(run);
                return Ok(true);
            }
            local.reservation.try_grow(bytes)?;
            local.fallback_dynamic = true;
            local.spilled_mode = false;
            local.batches.push(batch);
            return Ok(true);
        }

        if local.fallback_dynamic || self.heap_cap == usize::MAX {
            local.fallback_dynamic = true;
            local.batches.push(batch.compact_sparse_views()?);
            return Ok(true);
        }

        let mut evaled = Vec::with_capacity(self.order_by.len());
        let mut needs_fallback = false;
        for (col_idx, ob) in self.order_by.iter().enumerate() {
            let cv = ob.expr.eval(&batch.batch, ctx.params)?;
            if matches!(cv, ColumnarValue::Dynamic(_)) {
                needs_fallback = true;
                break;
            }
            if let Some(dt) = concrete_non_null_type(&cv) {
                match local.observed_types[col_idx] {
                    None => local.observed_types[col_idx] = Some(dt),
                    Some(prev) if prev != dt => {
                        needs_fallback = true;
                        break;
                    }
                    Some(_) => {}
                }
            }
            evaled.push(cv);
        }

        if needs_fallback {
            local.switch_to_fallback(&self.schema)?;
            local.batches.push(batch.compact_sparse_views()?);
            return Ok(true);
        }

        let batch_idx = u32::try_from(local.batches.len()).map_err(|_| {
            Error::SqlExec("top-k consume: staged batch count exceeds u32::MAX".into())
        })?;
        let mut row_keys = vec![Vec::with_capacity(self.order_by.len().saturating_mul(10)); n];
        for (cv, ob) in evaled.iter().zip(self.order_by.iter()) {
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
        }

        let mut accepted_any = false;
        for (row_idx, key) in (0..n_u32).zip(row_keys) {
            if local.heap.len() < self.heap_cap {
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
                accepted_any = true;
            } else if let Some(worst) = local.heap.peek()
                && key < worst.key
            {
                local.heap.pop();
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
                accepted_any = true;
            }
        }

        if accepted_any {
            local.batches.push(batch.compact_sparse_views()?);
            local.retained_rows = local.retained_rows.saturating_add(n);
            let est = local.estimated_bytes();
            let compact_threshold = self.heap_cap.saturating_mul(4).max(4096);
            let mem_pressure = match local.reservation.resize(est) {
                Ok(MemoryPressure::Ok) => sort_workspace_exceeds_headroom(ctx, est),
                Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
            };
            if local.retained_rows > compact_threshold || mem_pressure {
                local.compact(&self.schema)?;
                // Recheck the surviving heap against global pressure and hard-limit headroom.
                let after = local.estimated_bytes();
                if !matches!(local.reservation.resize(after), Ok(MemoryPressure::Ok))
                    || sort_workspace_exceeds_headroom(ctx, after)
                {
                    local.switch_to_spilled_mode(&self.schema, &self.order_by, ctx)?;
                }
            }
        }

        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            let mut sh = self.shared.lock().unwrap();
            sh.staged.clear();
            sh.spilled_runs.clear();
            return Err(Error::Cancelled);
        }
        let (surviving_opt, runs, is_dyn) = local.into_surviving_batch(&self.schema)?;
        if ctx.is_cancelled() {
            let mut sh = self.shared.lock().unwrap();
            sh.staged.clear();
            sh.spilled_runs.clear();
            return Err(Error::Cancelled);
        }
        let mut sh = self.shared.lock().unwrap();
        sh.spilled_runs.extend(runs);
        if is_dyn {
            sh.has_dynamic = true;
        }
        if let Some(surviving) = surviving_opt {
            if !sh.spilled_runs.is_empty() && !sh.has_dynamic {
                if let Some(run) = flush_sorted_run(
                    &self.schema,
                    &self.order_by,
                    std::slice::from_ref(&surviving),
                    ctx,
                )? {
                    sh.spilled_runs.push(run);
                    return Ok(());
                }
                sh.has_dynamic = true;
            }
            sh.staged.push(surviving);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut sh = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, TopKShared::new())
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.limit == 0 {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        if sh.staged.is_empty() && sh.spilled_runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        if !sh.spilled_runs.is_empty() {
            if !sh.staged.is_empty() {
                if let Some(run) = flush_sorted_run(&self.schema, &self.order_by, &sh.staged, ctx)? {
                    sh.spilled_runs.push(run);
                }
                sh.staged.clear();
            }
            if self.order_by.is_empty() {
                // Unordered LIMIT/OFFSET over spilled runs: stream via a bounded slice.
                let mut skipped = 0usize;
                let mut taken = 0usize;
                for r in &sh.spilled_runs {
                    for b in 0..r.block_count() {
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        if taken >= self.limit {
                            break;
                        }
                        let (mut eb, _) = r.read_block(b)?;
                        let n = eb.num_rows();
                        if skipped + n <= self.offset {
                            skipped += n;
                            continue;
                        }
                        if skipped < self.offset {
                            let s = self.offset - skipped;
                            skipped = self.offset;
                            eb = eb.slice(s, n - s).compact_sparse_views()?;
                        }
                        let rem = self.limit - taken;
                        if eb.num_rows() > rem {
                            eb = eb.slice(0, rem).compact_sparse_views()?;
                        }
                        taken += eb.num_rows();
                        self.output.push_batch_checked(eb, ctx)?;
                    }
                }
                self.output.seal_checked(ctx)?;
                return Ok(());
            }
            let dirs = sort_key_dirs(&self.order_by);
            let reduced = reduce_sorted_runs(
                sh.spilled_runs,
                &self.schema,
                &dirs,
                MergeMode::RawSort,
                64,
                ctx.target_batch_size(),
                ctx.query_id(),
                ctx.memory_manager(),
                ctx.spill_manager(),
                ctx.stats,
                ctx.cancelled,
            )?;
            self.output.seal_sorted_merge(
                Arc::clone(&self.schema),
                reduced,
                self.offset,
                Some(self.limit),
            );
            return Ok(());
        }

        let full = concat_exec_batches(&self.schema, &sh.staged)?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let indices = sort_batch_indices(&full.batch, &self.order_by, ctx.params)?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.offset >= indices.len() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        let end = self.offset.saturating_add(self.limit).min(indices.len());
        let final_indices = &indices[self.offset..end];
        let batches =
            gather_sorted_batches(&full, &self.schema, final_indices, ctx.target_batch_size())?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        self.output.push_batches_checked(batches, ctx)?;
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::pipeline::{Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BoundExpr;
    use crate::types::DataType;

    #[test]
    fn serial_sort_and_topk_stay_in_memory_with_many_configured_workers() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rows: Vec<_> = (0..10_000).rev().map(|k| vec![Value::Int64(k)]).collect();
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
        let order_by = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let config = ExecutionConfig {
            worker_threads: crate::exec::MAX_WORKER_THREADS,
            memory_limit_bytes: 2 * 1024 * 1024,
            ..ExecutionConfig::default()
        };
        let cancelled = AtomicBool::new(false);
        for topk in [false, true] {
            let stats = AtomicExecutionStats::default();
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let sink = if topk {
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(&schema),
                    order_by.clone(),
                    5_000,
                    10,
                    Arc::clone(&output),
                ))
            } else {
                crate::exec::pipeline::BoxedSink::new(SortSink::new(
                    Arc::clone(&schema),
                    order_by.clone(),
                    Arc::clone(&output),
                ))
            };
            let plan = Pipeline::new(
                "serial sort",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                ])),
                vec![],
                sink,
            )
            .with_serial(true);
            assert_eq!(plan.effective_workers(&ctx), 1);
            execute_pipeline(&plan, &ctx).unwrap();
            assert_eq!(stats.snapshot().spill_files_created, 0, "topk={topk}");

            let mut actual = Vec::new();
            for batch in output.batches() {
                batch.append_rows(&mut actual).unwrap();
            }
            let expected = if topk { 10..5_010 } else { 0..10_000 };
            assert_eq!(
                actual,
                expected.map(|k| vec![Value::Int64(k)]).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn sort_and_topk_parallel_handle_desc_nulls_first_and_total_cmp_floats() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Float64, true),
            ("id", DataType::Int64, false),
        ]);
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Float64(0.0), Value::Int64(1)],
                    vec![Value::Null, Value::Int64(2)],
                    vec![Value::Float64(-0.0), Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Float64(neg_nan), Value::Int64(4)],
                    vec![Value::Float64(f64::NAN), Value::Int64(5)],
                    vec![Value::Float64(1.0), Value::Int64(6)],
                ],
            )
            .unwrap(),
        );

        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "k".into(),
                data_type: DataType::Float64,
            }),
            asc: false,
            nulls_first: true,
        }];

        let cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // Full SortSink: NULLS FIRST, then DESC: NULL(2), +NaN(5), 1.0(6), +0.0(1), -0.0(3), -NaN(4)
        let sort_out = Arc::new(SpoolBuffer::new());
        let p_sort = Pipeline::new(
            "sort",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b1.clone(),
                b2.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                Arc::clone(&sort_out),
            )),
        );
        execute_pipeline(&p_sort, &ctx).unwrap();
        let mut sorted_ids = Vec::new();
        for b in sort_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            sorted_ids.extend(rows.into_iter().map(|r| match r[1] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            }));
        }
        assert_eq!(sorted_ids, vec![2, 5, 6, 1, 3, 4]);

        // TopKSink (LIMIT 3 OFFSET 1) -> [5, 6, 1]
        let topk_out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob,
                3,
                1,
                Arc::clone(&topk_out),
            )),
        );
        execute_pipeline(&p_topk, &ctx).unwrap();
        let mut topk_ids = Vec::new();
        for b in topk_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            topk_ids.extend(rows.into_iter().map(|r| match r[1] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            }));
        }
        assert_eq!(topk_ids, vec![5, 6, 1]);
    }

    #[test]
    fn topk_compacts_over_large_input_stream() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let mut batches = Vec::new();
        for chunk in 0..20 {
            let rows: Vec<Vec<Value>> = (0..500)
                .map(|j| vec![Value::Int64(10_000 - (chunk * 500 + j))])
                .collect();
            batches.push(ExecBatch::new(
                rows_to_record_batch(&schema, &rows).unwrap(),
            ));
        }
        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            }),
            asc: true,
            nulls_first: false,
        }];
        let out = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "topk_compact",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                schema,
                ob,
                5,
                2,
                Arc::clone(&out),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut vals = Vec::new();
        for b in out.batches() {
            b.append_rows(&mut vals).unwrap();
        }
        assert_eq!(
            vals,
            vec![
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(5)],
                vec![Value::Int64(6)],
                vec![Value::Int64(7)],
            ]
        );
    }

    #[test]
    fn topk_local_allocates_heap_lazily() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let local = TopKLocal::new(100_000, 1, ctx.reserve_memory("test"));
        assert_eq!(local.heap.capacity(), 0);
    }

    #[test]
    fn try_sort_by_is_stable_and_propagates_first_error() {
        let mut items: Vec<(i32, usize)> = (0..64).map(|i| ((i % 7) as i32, i)).collect();
        try_sort_by(&mut items, |a, b| Ok(a.0.cmp(&b.0))).unwrap();
        for w in items.windows(2) {
            assert!(w[0].0 <= w[1].0);
            if w[0].0 == w[1].0 {
                assert!(w[0].1 < w[1].1, "try_sort_by must preserve equal-key order");
            }
        }

        let mut fail_items: Vec<usize> = (0..64).collect();
        let mut calls_after_err = 0usize;
        let mut errored = false;
        let err = try_sort_by(&mut fail_items, |a, b| {
            if errored {
                calls_after_err += 1;
            }
            if (a + b) % 5 == 0 {
                errored = true;
                return Err(crate::error::Error::SqlExec("incomparable".into()));
            }
            Ok(a.cmp(&b))
        })
        .unwrap_err();
        assert!(matches!(err, crate::error::Error::SqlExec(_)));
        assert_eq!(calls_after_err, 0);
    }

    #[test]
    fn topk_cross_batch_heterogeneous_coalesce_and_case_match_sort() {
        use crate::sql::expr::{BinaryOp, ScalarFunc};

        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let run_both = |schema: &SchemaRef,
                        batches: Vec<ExecBatch>,
                        ob: Vec<SortKeySpec>,
                        limit: usize| {
            let sort_out = Arc::new(SpoolBuffer::new());
            let p_sort = Pipeline::new(
                "sort_ref",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(SortSink::new(
                    Arc::clone(schema),
                    ob.clone(),
                    Arc::clone(&sort_out),
                )),
            );
            execute_pipeline(&p_sort, &ctx).unwrap();
            let mut sort_rows = Vec::new();
            for b in sort_out.batches() {
                b.append_rows(&mut sort_rows).unwrap();
            }
            sort_rows.truncate(limit);

            let topk_out = Arc::new(SpoolBuffer::new());
            let p_topk = Pipeline::new(
                "topk_test",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(schema),
                    ob,
                    limit,
                    0,
                    Arc::clone(&topk_out),
                )),
            );
            execute_pipeline(&p_topk, &ctx).unwrap();
            let mut topk_rows = Vec::new();
            for b in topk_out.batches() {
                b.append_rows(&mut topk_rows).unwrap();
            }
            (sort_rows, topk_rows)
        };

        // 1. COALESCE(int32_col, 100_i64): batch 0 is Array(Int32), batch 1 is Scalar(Int64(100)).
        let coalesce_schema = arrow_schema_from_types(&[
            ("k", DataType::Int32, true),
            ("id", DataType::Int64, false),
        ]);
        let cb0 = ExecBatch::new(
            rows_to_record_batch(
                &coalesce_schema,
                &[
                    vec![Value::Int32(5), Value::Int64(1)],
                    vec![Value::Int32(200), Value::Int64(2)],
                    vec![Value::Int32(10), Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let cb1 = ExecBatch::new(
            rows_to_record_batch(
                &coalesce_schema,
                &[
                    vec![Value::Null, Value::Int64(4)],
                    vec![Value::Null, Value::Int64(5)],
                ],
            )
            .unwrap(),
        );
        let coalesce_ob = vec![
            SortKeySpec {
                expr: VecExpr::ScalarFunc {
                    func: ScalarFunc::Coalesce,
                    args: vec![
                        VecExpr::Column {
                            index: 0,
                            name: "k".into(),
                            data_type: DataType::Int32,
                        },
                        VecExpr::Literal(Value::Int64(100)),
                    ],
                },
                asc: true,
                nulls_first: false,
            },
            SortKeySpec {
                expr: VecExpr::Column {
                    index: 1,
                    name: "id".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            },
        ];
        let (sort_rows, topk_rows) = run_both(&coalesce_schema, vec![cb0, cb1], coalesce_ob, 2);
        assert_eq!(topk_rows, sort_rows);
        assert_eq!(
            topk_rows,
            vec![
                vec![Value::Int32(5), Value::Int64(1)],
                vec![Value::Int32(10), Value::Int64(3)],
            ]
        );

        // 2. CASE WHEN b THEN Int64(-100) ELSE UInt64(5) END across homogeneous-per-batch inputs.
        let case_schema = arrow_schema_from_types(&[
            ("b", DataType::Bool, false),
            ("id", DataType::Int64, false),
        ]);
        let kb0 = ExecBatch::new(
            rows_to_record_batch(
                &case_schema,
                &[
                    vec![Value::Bool(true), Value::Int64(1)],
                    vec![Value::Bool(true), Value::Int64(2)],
                ],
            )
            .unwrap(),
        );
        let kb1 = ExecBatch::new(
            rows_to_record_batch(
                &case_schema,
                &[
                    vec![Value::Bool(false), Value::Int64(3)],
                    vec![Value::Bool(false), Value::Int64(4)],
                ],
            )
            .unwrap(),
        );
        let case_ob = vec![
            SortKeySpec {
                expr: VecExpr::Case {
                    operand: None,
                    when_then: vec![(
                        VecExpr::Column {
                            index: 0,
                            name: "b".into(),
                            data_type: DataType::Bool,
                        },
                        VecExpr::Literal(Value::Int64(-100)),
                    )],
                    else_expr: Some(Box::new(VecExpr::Literal(Value::UInt64(5)))),
                },
                asc: true,
                nulls_first: false,
            },
            SortKeySpec {
                expr: VecExpr::Column {
                    index: 1,
                    name: "id".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            },
        ];
        let (sort_rows, topk_rows) = run_both(&case_schema, vec![kb0, kb1], case_ob, 2);
        assert_eq!(topk_rows, sort_rows);
        assert_eq!(
            topk_rows,
            vec![
                vec![Value::Bool(true), Value::Int64(1)],
                vec![Value::Bool(true), Value::Int64(2)],
            ]
        );

        // 3. All-null batch followed by concrete Int32 batch, then concrete Int64 batch.
        let staged_schema = arrow_schema_from_types(&[
            ("tag", DataType::Int32, false),
            ("v32", DataType::Int32, true),
            ("v64", DataType::Int64, true),
            ("id", DataType::Int64, false),
        ]);
        let sb0 = ExecBatch::new(
            rows_to_record_batch(
                &staged_schema,
                &[
                    vec![Value::Int32(0), Value::Null, Value::Null, Value::Int64(1)],
                    vec![Value::Int32(0), Value::Null, Value::Null, Value::Int64(2)],
                ],
            )
            .unwrap(),
        );
        let sb1 = ExecBatch::new(
            rows_to_record_batch(
                &staged_schema,
                &[
                    vec![
                        Value::Int32(1),
                        Value::Int32(5),
                        Value::Null,
                        Value::Int64(3),
                    ],
                    vec![
                        Value::Int32(1),
                        Value::Int32(500),
                        Value::Null,
                        Value::Int64(4),
                    ],
                ],
            )
            .unwrap(),
        );
        let sb2 = ExecBatch::new(
            rows_to_record_batch(
                &staged_schema,
                &[
                    vec![
                        Value::Int32(2),
                        Value::Null,
                        Value::Int64(100),
                        Value::Int64(5),
                    ],
                    vec![
                        Value::Int32(2),
                        Value::Null,
                        Value::Int64(200),
                        Value::Int64(6),
                    ],
                ],
            )
            .unwrap(),
        );
        let tag_col = VecExpr::Column {
            index: 0,
            name: "tag".into(),
            data_type: DataType::Int32,
        };
        let staged_expr = VecExpr::Case {
            operand: None,
            when_then: vec![
                (
                    VecExpr::Binary {
                        left: Box::new(tag_col.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(VecExpr::Literal(Value::Int32(0))),
                    },
                    VecExpr::Literal(Value::Null),
                ),
                (
                    VecExpr::Binary {
                        left: Box::new(tag_col),
                        op: BinaryOp::Eq,
                        right: Box::new(VecExpr::Literal(Value::Int32(1))),
                    },
                    VecExpr::Column {
                        index: 1,
                        name: "v32".into(),
                        data_type: DataType::Int32,
                    },
                ),
            ],
            else_expr: Some(Box::new(VecExpr::Column {
                index: 2,
                name: "v64".into(),
                data_type: DataType::Int64,
            })),
        };
        let staged_ob = vec![
            SortKeySpec {
                expr: staged_expr,
                asc: true,
                nulls_first: false,
            },
            SortKeySpec {
                expr: VecExpr::Column {
                    index: 3,
                    name: "id".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            },
        ];
        let (sort_rows, topk_rows) = run_both(&staged_schema, vec![sb0, sb1, sb2], staged_ob, 2);
        assert_eq!(topk_rows, sort_rows);
        assert_eq!(topk_rows[0][3], Value::Int64(3));
        assert_eq!(topk_rows[1][3], Value::Int64(5));
    }

    #[test]
    fn sort_and_topk_dynamic_mixed_types_return_sql_exec_error_without_panic() {
        let schema = arrow_schema_from_types(&[
            ("flag", DataType::Bool, false),
            ("n", DataType::Int64, false),
            ("s", DataType::VarChar, false),
        ]);
        let rows: Vec<Vec<Value>> = (0..64)
            .map(|i| {
                vec![
                    Value::Bool(i % 2 == 0),
                    Value::Int64(64 - i),
                    Value::VarChar(format!("s{i:02}")),
                ]
            })
            .collect();
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());

        let ob = vec![SortKeySpec {
            expr: VecExpr::Case {
                operand: None,
                when_then: vec![(
                    VecExpr::Column {
                        index: 0,
                        name: "flag".into(),
                        data_type: DataType::Bool,
                    },
                    VecExpr::Column {
                        index: 1,
                        name: "n".into(),
                        data_type: DataType::Int64,
                    },
                )],
                else_expr: Some(Box::new(VecExpr::Column {
                    index: 2,
                    name: "s".into(),
                    data_type: DataType::VarChar,
                })),
            },
            asc: true,
            nulls_first: false,
        }];

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let sort_out = Arc::new(SpoolBuffer::new());
        let p_sort = Pipeline::new(
            "sort_dyn_err",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                sort_out,
            )),
        );
        let sort_err = execute_pipeline(&p_sort, &ctx).unwrap_err();
        assert!(
            matches!(sort_err, crate::error::Error::SqlExec(_)),
            "expected SqlExec error from SortSink, got {sort_err:?}"
        );

        let topk_out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk_dyn_err",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(schema, ob, 10, 0, topk_out)),
        );
        let topk_err = execute_pipeline(&p_topk, &ctx).unwrap_err();
        assert!(
            matches!(topk_err, crate::error::Error::SqlExec(_)),
            "expected SqlExec error from TopKSink, got {topk_err:?}"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn sort_and_topk_reject_zero_col_batch_exceeding_u32_max_without_allocating() {
        let schema = arrow_schema_from_types(&[]);
        let huge_rows = (u32::MAX as usize) + 1;
        let huge = zero_col_record_batch(Arc::clone(&schema), huge_rows).unwrap();

        let sort_err = sort_batch_indices(&huge, &[], &[]).unwrap_err();
        assert!(
            matches!(sort_err, Error::SqlExec(_)),
            "expected SqlExec error from sort_batch_indices, got {sort_err:?}"
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk_u32_overflow",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(huge),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(schema, vec![], 5, 0, out)),
        );
        let topk_err = execute_pipeline(&p_topk, &ctx).unwrap_err();
        assert!(
            matches!(topk_err, Error::SqlExec(_)),
            "expected SqlExec error from TopKSink, got {topk_err:?}"
        );
    }

    #[test]
    fn sort_and_topk_sinks_respect_cancellation() {
        use std::sync::atomic::Ordering as AtomicOrdering;

        struct CancelAfterOneOp {
            fired: AtomicBool,
        }
        impl crate::exec::pipeline::VectorizedOp for CancelAfterOneOp {
            type LocalState = ();
            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }
            fn process(
                &self,
                batch: ExecBatch,
                _local: &mut (),
                ctx: &ExecContext<'_>,
                emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
            ) -> Result<bool> {
                if !self.fired.swap(true, AtomicOrdering::Relaxed) {
                    ctx.cancel();
                }
                emit(batch)
            }
        }

        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let batch = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(3)], vec![Value::Int64(1)]]).unwrap(),
        );
        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            }),
            asc: true,
            nulls_first: false,
        }];

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

        // 1. SortSink direct consume / combine / finalize + mid-run cancellation
        {
            let out = Arc::new(SpoolBuffer::new());
            let sink = SortSink::new(Arc::clone(&schema), ob.clone(), Arc::clone(&out));
            let mut local = sink.init_local(&live_ctx).unwrap();
            assert!(matches!(
                sink.consume(batch.clone(), &mut local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
            assert!(matches!(
                sink.combine(local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert!(sink.shared.lock().unwrap().staged.is_empty());

            let mut local2 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
            sink.combine(local2, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(sink.shared.lock().unwrap().staged.is_empty());
            assert!(out.batches().is_empty());

            let mid_out = Arc::new(SpoolBuffer::new());
            let mid_flag = AtomicBool::new(false);
            let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
            let p = Pipeline::new(
                "sort_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(SortSink::new(
                    Arc::clone(&schema),
                    ob.clone(),
                    Arc::clone(&mid_out),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p, &mid_ctx),
                Err(Error::Cancelled)
            ));
            assert!(mid_out.batches().is_empty());
        }

        // 2. TopKSink direct consume / combine / finalize + mid-run cancellation
        {
            let out = Arc::new(SpoolBuffer::new());
            let sink = TopKSink::new(Arc::clone(&schema), ob.clone(), 2, 0, Arc::clone(&out));
            let mut local = sink.init_local(&live_ctx).unwrap();
            assert!(matches!(
                sink.consume(batch.clone(), &mut local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
            assert!(matches!(
                sink.combine(local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert!(sink.shared.lock().unwrap().staged.is_empty());

            let mut local2 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
            sink.combine(local2, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(sink.shared.lock().unwrap().staged.is_empty());
            assert!(out.batches().is_empty());

            let mid_out = Arc::new(SpoolBuffer::new());
            let mid_flag = AtomicBool::new(false);
            let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
            let p = Pipeline::new(
                "topk_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch,
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    schema,
                    ob,
                    2,
                    0,
                    Arc::clone(&mid_out),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p, &mid_ctx),
                Err(Error::Cancelled)
            ));
            assert!(mid_out.batches().is_empty());
        }
    }

    #[test]
    fn sort_and_topk_preserve_zset_weights_lockstep_including_mixed_streams() {
        use arrow_array::Int64Array;

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("id", DataType::Int64, false),
        ]);
        // Weighted batch with negative and multiplicity weights (unsorted keys).
        let b_weighted = ExecBatch::with_weights(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Int64(30), Value::Int64(1)],
                    vec![Value::Int64(10), Value::Int64(2)],
                    vec![Value::Int64(50), Value::Int64(3)],
                    vec![Value::Int64(20), Value::Int64(4)],
                ],
            )
            .unwrap(),
            Int64Array::from(vec![-3i64, 5, 2, -1]),
        )
        .unwrap();
        // Unweighted batch mixed into the same stream (must promote to +1).
        let b_unweighted = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Int64(40), Value::Int64(5)],
                    vec![Value::Int64(15), Value::Int64(6)],
                ],
            )
            .unwrap(),
        );

        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }),
            asc: true,
            nulls_first: false,
        }];

        // Expected sorted order by k ASC:
        // (10, id=2, w=5), (15, id=6, w=1), (20, id=4, w=-1),
        // (30, id=1, w=-3), (40, id=5, w=1), (50, id=3, w=2)
        let expected_full = vec![
            (10i64, 2i64, 5i64),
            (15, 6, 1),
            (20, 4, -1),
            (30, 1, -3),
            (40, 5, 1),
            (50, 3, 2),
        ];

        for workers in [1usize, 4] {
            let cfg = ExecutionConfig {
                worker_threads: workers,
                target_batch_size: 2,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

            // 1. SortSink across mixed weighted + unweighted batches
            let sort_out = Arc::new(SpoolBuffer::new());
            let p_sort = Pipeline::new(
                "sort_weighted",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    b_weighted.clone(),
                    b_unweighted.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(SortSink::new(
                    Arc::clone(&schema),
                    ob.clone(),
                    Arc::clone(&sort_out),
                )),
            );
            execute_pipeline(&p_sort, &ctx).unwrap();
            let mut got_sort = Vec::new();
            for b in sort_out.batches() {
                let ws = b.weights_slice().expect("SortSink must preserve weights");
                let mut rows = Vec::new();
                b.append_rows(&mut rows).unwrap();
                assert_eq!(rows.len(), ws.len());
                for (row, &w) in rows.into_iter().zip(ws.iter()) {
                    let Value::Int64(k) = row[0] else {
                        unreachable!()
                    };
                    let Value::Int64(id) = row[1] else {
                        unreachable!()
                    };
                    got_sort.push((k, id, w));
                }
            }
            assert_eq!(got_sort, expected_full);

            // 2. TopKSink (LIMIT 3 OFFSET 1) across mixed weighted + unweighted batches
            let topk_out = Arc::new(SpoolBuffer::new());
            let p_topk = Pipeline::new(
                "topk_weighted",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    b_weighted.clone(),
                    b_unweighted.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(&schema),
                    ob.clone(),
                    3,
                    1,
                    Arc::clone(&topk_out),
                )),
            );
            execute_pipeline(&p_topk, &ctx).unwrap();
            let mut got_topk = Vec::new();
            for b in topk_out.batches() {
                let ws = b.weights_slice().expect("TopKSink must preserve weights");
                let mut rows = Vec::new();
                b.append_rows(&mut rows).unwrap();
                assert_eq!(rows.len(), ws.len());
                for (row, &w) in rows.into_iter().zip(ws.iter()) {
                    let Value::Int64(k) = row[0] else {
                        unreachable!()
                    };
                    let Value::Int64(id) = row[1] else {
                        unreachable!()
                    };
                    got_topk.push((k, id, w));
                }
            }
            assert_eq!(got_topk, expected_full[1..4]);

            // 3. Single weighted batch through TopKSink (exercises batches.len() == 1 path)
            let topk_single_out = Arc::new(SpoolBuffer::new());
            let p_topk_single = Pipeline::new(
                "topk_weighted_single",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    b_weighted.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(&schema),
                    ob.clone(),
                    2,
                    1,
                    Arc::clone(&topk_single_out),
                )),
            );
            execute_pipeline(&p_topk_single, &ctx).unwrap();
            let mut got_single = Vec::new();
            for b in topk_single_out.batches() {
                let ws = b.weights_slice().expect("TopKSink must preserve weights");
                let mut rows = Vec::new();
                b.append_rows(&mut rows).unwrap();
                for (row, &w) in rows.into_iter().zip(ws.iter()) {
                    let Value::Int64(k) = row[0] else {
                        unreachable!()
                    };
                    let Value::Int64(id) = row[1] else {
                        unreachable!()
                    };
                    got_single.push((k, id, w));
                }
            }
            assert_eq!(got_single, vec![(20, 4, -1), (30, 1, -3)]);
        }

        // 4. Unweighted inputs stay unweighted (`weights: None`, zero overhead).
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let unweighted_out = Arc::new(SpoolBuffer::new());
        let p_unw = Pipeline::new(
            "sort_unweighted",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_unweighted])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob,
                Arc::clone(&unweighted_out),
            )),
        );
        execute_pipeline(&p_unw, &ctx).unwrap();
        for b in unweighted_out.batches() {
            assert!(b.weights.is_none());
        }
    }

    #[test]
    fn sort_sink_evaluates_fallible_order_by_on_single_row() {
        use crate::sql::expr::BinaryOp;

        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(0)]]).unwrap());
        let div_expr = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Int64(1))),
            op: BinaryOp::Div,
            right: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "x".into(),
                data_type: DataType::Int64,
            }),
        });
        let ob = vec![SortKeySpec {
            expr: div_expr,
            asc: true,
            nulls_first: false,
        }];
        let out = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "sort_single_row_fallible",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(schema, ob, out)),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
    }

    #[test]
    fn topk_limit_zero_with_large_offset_has_zero_heap_cap_and_emits_empty() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let batch = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
        );
        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "x".into(),
                data_type: DataType::Int64,
            }),
            asc: true,
            nulls_first: false,
        }];
        let out = Arc::new(SpoolBuffer::new());
        let sink = TopKSink::new(schema, ob, 0, 100_000, Arc::clone(&out));
        assert_eq!(sink.heap_cap, 0);

        let p = Pipeline::new(
            "topk_limit_zero",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(sink),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();
        assert!(out.batches().is_empty());
    }

    #[test]
    fn topk_single_thread_compacts_utf8view_buffers_to_o_k_over_reverse_stream() {
        use arrow_array::builder::StringViewBuilder;
        use arrow_array::{Int64Array, StringViewArray};

        fn retained_string_view_bytes(batches: &[ExecBatch]) -> usize {
            batches
                .iter()
                .map(|b| {
                    let arr = b
                        .batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    arr.data_buffers()
                        .iter()
                        .map(|buf| {
                            buf.capacity()
                                .max(buf.ptr_offset().saturating_add(buf.len()))
                        })
                        .sum::<usize>()
                })
                .sum()
        }

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);

        // 20 batches x 1,000 rows of 256-byte Utf8View strings in strictly descending key order
        // (20_000 down to 1). Every batch improves the heap and `retained_rows` crosses 4096
        // four times, deterministically invoking `TopKLocal::compact()` >= 4 times.
        let mut batches = Vec::with_capacity(20);
        for chunk in 0..20usize {
            let mut keys = Vec::with_capacity(1_000);
            let mut sv = StringViewBuilder::with_capacity(1_000);
            for j in 0..1_000usize {
                let key = (20_000 - (chunk * 1_000 + j)) as i64;
                let s = format!("row_{key:05}_{:x<246}", "");
                debug_assert_eq!(s.len(), 256);
                keys.push(key);
                sv.append_value(&s);
            }
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(keys)), Arc::new(sv.finish())],
            )
            .unwrap();
            batches.push(ExecBatch::new(rb));
        }
        let total_input_bytes = retained_string_view_bytes(&batches);
        assert!(
            total_input_bytes >= 20 * 1_000 * 256,
            "expected >= 5 MiB input Utf8View buffers, got {total_input_bytes}"
        );

        let ob = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let out = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "topk_compact_utf8view_f007",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob,
                5,
                0,
                Arc::clone(&out),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let retained = retained_string_view_bytes(out.batches());
        assert!(
            retained <= 8 * 1024,
            "expected TopK compacted Utf8View buffers <= 8 KiB (O(k)), got {retained} bytes"
        );

        let mut rows = Vec::new();
        for b in out.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        let expected: Vec<Vec<Value>> = (1..=5i64)
            .map(|k| {
                vec![
                    Value::Int64(k),
                    Value::VarChar(format!("row_{k:05}_{:x<246}", "")),
                ]
            })
            .collect();
        assert_eq!(rows, expected);
    }

    #[test]
    fn sort_and_topk_multi_col_offset_past_end_chunked_and_zero_col() {
        let cfg_chunk3 = ExecutionConfig {
            worker_threads: 1,
            target_batch_size: 3,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg_chunk3, &stats, &cancelled);

        // 1. Multi-column sort `(k1 ASC NULLS FIRST, k2 DESC NULLS LAST)` with chunked output (target_batch_size = 3)
        let schema = arrow_schema_from_types(&[
            ("k1", DataType::Int64, true),
            ("k2", DataType::VarChar, true),
            ("id", DataType::Int64, false),
        ]);
        let input_rows = vec![
            vec![Value::Int64(2), Value::VarChar("a".into()), Value::Int64(1)],
            vec![Value::Null, Value::VarChar("a".into()), Value::Int64(2)],
            vec![Value::Int64(1), Value::Null, Value::Int64(3)],
            vec![Value::Int64(1), Value::VarChar("b".into()), Value::Int64(4)],
            vec![Value::Null, Value::Null, Value::Int64(5)],
            vec![Value::Int64(1), Value::VarChar("a".into()), Value::Int64(6)],
            vec![Value::Null, Value::VarChar("z".into()), Value::Int64(7)],
            vec![Value::Int64(2), Value::Null, Value::Int64(8)],
            vec![Value::Int64(2), Value::VarChar("c".into()), Value::Int64(9)],
            vec![
                Value::Int64(1),
                Value::VarChar("c".into()),
                Value::Int64(10),
            ],
        ];
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &input_rows).unwrap());
        let ob = vec![
            SortKeySpec {
                expr: VecExpr::Column {
                    index: 0,
                    name: "k1".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: true,
            },
            SortKeySpec {
                expr: VecExpr::Column {
                    index: 1,
                    name: "k2".into(),
                    data_type: DataType::VarChar,
                },
                asc: false,
                nulls_first: false,
            },
        ];

        // Expected order by `(k1 ASC NULLS FIRST, k2 DESC NULLS LAST)`:
        // (NULL, "z", 7), (NULL, "a", 2), (NULL, NULL, 5),
        // (1, "c", 10), (1, "b", 4), (1, "a", 6), (1, NULL, 3),
        // (2, "c", 9), (2, "a", 1), (2, NULL, 8)
        let expected_ids = vec![7i64, 2, 5, 10, 4, 6, 3, 9, 1, 8];

        // SortSink with target_batch_size = 3 -> chunks of [3, 3, 3, 1]
        let sort_out = Arc::new(SpoolBuffer::new());
        let p_sort = Pipeline::new(
            "sort_multi_col_chunk3",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                Arc::clone(&sort_out),
            )),
        );
        execute_pipeline(&p_sort, &ctx).unwrap();
        let chunk_lens: Vec<usize> = sort_out.batches().iter().map(ExecBatch::num_rows).collect();
        assert_eq!(chunk_lens, vec![3, 3, 3, 1]);
        let mut got_ids = Vec::new();
        for b in sort_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            got_ids.extend(rows.into_iter().map(|r| match r[2] {
                Value::Int64(id) => id,
                _ => unreachable!(),
            }));
        }
        assert_eq!(got_ids, expected_ids);

        // TopKSink (limit = 7, offset = 1) with target_batch_size = 3 -> chunks of [3, 3, 1]
        let topk_out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk_multi_col_chunk3",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob.clone(),
                7,
                1,
                Arc::clone(&topk_out),
            )),
        );
        execute_pipeline(&p_topk, &ctx).unwrap();
        let topk_lens: Vec<usize> = topk_out.batches().iter().map(ExecBatch::num_rows).collect();
        assert_eq!(topk_lens, vec![3, 3, 1]);
        let mut topk_ids = Vec::new();
        for b in topk_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            topk_ids.extend(rows.into_iter().map(|r| match r[2] {
                Value::Int64(id) => id,
                _ => unreachable!(),
            }));
        }
        assert_eq!(topk_ids, expected_ids[1..8]);

        // 2. TopKSink with offset >= N -> empty output (both offset == N and offset > N)
        for offset in [10usize, 50] {
            let empty_out = Arc::new(SpoolBuffer::new());
            let p_off = Pipeline::new(
                "topk_offset_ge_n",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(&schema),
                    ob.clone(),
                    5,
                    offset,
                    Arc::clone(&empty_out),
                )),
            );
            execute_pipeline(&p_off, &ctx).unwrap();
            assert!(
                empty_out.batches().is_empty(),
                "expected empty output for offset={offset} >= N=10"
            );
        }

        // 3. 0-column SortSink and TopKSink (including chunking and offset >= N)
        let zero_schema = arrow_schema_from_types(&[]);
        let zb1 = ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 4).unwrap());
        let zb2 = ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 3).unwrap());

        let z_sort_out = Arc::new(SpoolBuffer::new());
        let p_zsort = Pipeline::new(
            "zero_col_sort",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                zb1.clone(),
                zb2.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&zero_schema),
                vec![],
                Arc::clone(&z_sort_out),
            )),
        );
        execute_pipeline(&p_zsort, &ctx).unwrap();
        let z_sort_lens: Vec<usize> = z_sort_out
            .batches()
            .iter()
            .map(ExecBatch::num_rows)
            .collect();
        assert_eq!(z_sort_lens, vec![3, 3, 1]);
        assert!(z_sort_out.batches().iter().all(|b| b.num_columns() == 0));

        let z_topk_out = Arc::new(SpoolBuffer::new());
        let p_ztopk = Pipeline::new(
            "zero_col_topk",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                zb1.clone(),
                zb2.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&zero_schema),
                vec![],
                4,
                2,
                Arc::clone(&z_topk_out),
            )),
        );
        execute_pipeline(&p_ztopk, &ctx).unwrap();
        let z_topk_lens: Vec<usize> = z_topk_out
            .batches()
            .iter()
            .map(ExecBatch::num_rows)
            .collect();
        assert_eq!(z_topk_lens, vec![3, 1]);
        assert!(z_topk_out.batches().iter().all(|b| b.num_columns() == 0));

        let z_empty_out = Arc::new(SpoolBuffer::new());
        let p_zempty = Pipeline::new(
            "zero_col_topk_empty",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![zb1, zb2])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                zero_schema,
                vec![],
                4,
                7,
                Arc::clone(&z_empty_out),
            )),
        );
        execute_pipeline(&p_zempty, &ctx).unwrap();
        assert!(z_empty_out.batches().is_empty());
    }
}
