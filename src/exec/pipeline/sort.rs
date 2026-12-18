//! Vectorized `SortSink` (full in-memory sort) and O(k) `TopKSink` (bounded per-worker
//! binary max-heap with periodic compaction), using `src/index/key.rs` order-preserving keys.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, LockResult, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use arrow_array::{Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray, UInt32Array};
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use arrow_select::interleave::interleave;

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, compact_owned_byte_view_record_batch,
    zero_col_record_batch,
};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::{checked_row_count_u32, concat_exec_batches};
use crate::exec::pipeline::pressure::{
    ReliefRegistry, admit_with_relief, wait_for_independent_release,
};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::run_file::{
    RUN_FIXED_BYTES, max_view_row_payload_bytes, spill_gather_max_row_bytes,
    spill_gather_row_bytes, spill_schema_bytes,
};
#[cfg(test)]
use crate::exec::spill::workspace::AdmissionOutcome;
use crate::exec::spill::workspace::SpillWorkspace;
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, MergeMode, RunFileReader, RunFileWriter,
    RunWriteOptions, SortKeyDir, exec_batch_memory_bytes, logical_exec_batch_bytes,
    reduce_sorted_runs,
};
use crate::exec::vec_expr::{ColumnarValue, SortKeyType, VecExpr};
use crate::index::key::{TAG_NON_NULL, encode_value_ordered};
use crate::sql::expr::sql_compare;
use crate::sql::types::{SqlNumber, value_data_type};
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
    mut memory: Option<&mut MemoryReservation>,
) -> Result<Vec<u32>> {
    let n = batch.num_rows();
    let n_u32 = checked_row_count_u32(n, "sort")?;
    if let Some(memory) = memory.as_deref_mut() {
        memory.try_grow(n.saturating_mul(2 * size_of::<u32>()))?;
    }
    let mut indices: Vec<u32> = (0..n_u32).collect();
    if n == 0 || order_by.is_empty() {
        return Ok(indices);
    }
    if n == 1 {
        for ob in order_by {
            ob.expr.eval_non_empty(batch, params)?;
        }
        return Ok(indices);
    }

    let mut evaled = Vec::with_capacity(order_by.len());
    let mut has_dynamic = false;
    for ob in order_by {
        let cv = ob.expr.eval_non_empty(batch, params)?;
        if let Some(memory) = memory.as_deref_mut() {
            memory.try_grow(owned_column_bytes(&cv, batch))?;
        }
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        evaled.push(cv);
    }

    if !has_dynamic {
        let mut row_keys = empty_row_keys(n, memory.as_deref_mut())?;
        for (cv, ob) in evaled.iter().zip(order_by.iter()) {
            let scratch = prepare_key_column(cv, &mut row_keys, memory.as_deref_mut())?;
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
            if let Some(memory) = memory.as_deref_mut() {
                memory.shrink(scratch);
            }
        }
        indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
        return Ok(indices);
    }

    // Rare fallback when a sort key is `ColumnarValue::Dynamic` (mixed-type CASE).
    if let Some(memory) = memory {
        let max_payload = evaled
            .iter()
            .flat_map(|column| (0..n).map(move |row| cloned_value_heap_bytes(column, row)))
            .max()
            .unwrap_or_default();
        memory.try_grow(max_payload.saturating_mul(2))?;
    }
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

fn prepare_ram_sort(
    schema: &SchemaRef,
    staged: &[StagedBatch],
    order_by: &[SortKeySpec],
    offset: usize,
    limit: usize,
    ctx: &ExecContext<'_>,
) -> Result<Vec<ExecBatch>> {
    let mut memory = ctx.reserve_memory("sort_in_memory");
    let total_staged = staged_total_bytes(staged);
    memory.try_grow(total_staged)?;
    let full = concat_staged_batches(schema, staged)?;
    let mut key_memory = ctx.reserve_memory("sort_in_memory_keys");
    let indices = sort_batch_indices(&full.batch, order_by, ctx.params, Some(&mut key_memory))?;
    key_memory.resize(indices.capacity().saturating_mul(size_of::<u32>()))?;
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let offset = offset.min(indices.len());
    let end = offset.saturating_add(limit).min(indices.len());
    let selected = &indices[offset..end];
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let chunk_rows = ctx.target_batch_size().max(1);
    let byte_budget = ctx.op_context().chunk_budget_bytes(4);
    let sizer = BatchRowSizer::from_exec_batch(&full);

    // Partition `selected` by both row count and actual per-row byte width.
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while pos < selected.len() {
        let mut len = 0usize;
        let mut acc = 0usize;
        while pos + len < selected.len() && len < chunk_rows {
            let rb = sizer.row_bytes(selected[pos + len] as usize);
            if len > 0 && acc.saturating_add(rb) > byte_budget {
                break;
            }
            acc = acc.saturating_add(rb);
            len += 1;
        }
        spans.push((pos, pos + len.max(1)));
        pos += len.max(1);
    }

    let gather_total = spans.iter().fold(0usize, |total, &(s, e)| {
        total.saturating_add(gather_bytes(&full, selected[s..e].iter().copied()))
    });
    memory.try_grow(gather_total)?;

    let multi_chunk = spans.len() > 1;
    let mut raw_batches = Vec::with_capacity(spans.len());
    for &(s, e) in &spans {
        let slice = &selected[s..e];
        let batch = if schema.fields().is_empty() && full.weights.is_none() {
            ExecBatch::new(zero_col_record_batch(Arc::clone(schema), slice.len())?)
        } else {
            let idx_arr = UInt32Array::from(slice.to_vec());
            if multi_chunk {
                full.take_detached(&idx_arr)?
            } else {
                let taken = full.take(&idx_arr)?;
                if selected.len() < full.num_rows() {
                    taken.compact_sparse_views()?
                } else {
                    taken
                }
            }
        };
        raw_batches.push(batch);
    }
    drop(full);
    drop(key_memory);
    let total_out = batch_bytes(&raw_batches);
    memory.resize(total_out)?;

    let mut charged = Vec::with_capacity(raw_batches.len());
    let last_idx = raw_batches.len().saturating_sub(1);
    for (idx, b) in raw_batches.into_iter().enumerate() {
        let res = if idx == last_idx {
            let mut r = memory.sibling("sort_ram_output");
            r.absorb(&mut memory);
            r
        } else {
            memory.try_split_off(exec_batch_memory_bytes(&b), "sort_ram_output")
        };
        charged.push(b.attach_reservation(res));
    }
    Ok(charged)
}

// =========================================================================
// External Sort Spill Helpers (Shared by SortSink, TopKSink & WindowSink)
// =========================================================================

/// A float in total order plus the exact residual for integers rounded to that
/// float. Rounding is monotone. Integers and equal floats share the same key,
/// and the residual distinguishes neighboring integers above 2^53.
fn encode_number(number: SqlNumber, asc: bool, out: &mut Vec<u8>) {
    let (base, residual) = match number {
        SqlNumber::Integer(n) => {
            let rounded = n as f64;
            // SqlNumber integers lie in [i64::MIN, u64::MAX]. Rounding in
            // that range loses at most 1024, which fits in an i16.
            (rounded, (n - rounded as i128) as i16)
        }
        SqlNumber::Float(bits) => (f64::from_bits(bits), 0),
    };
    encode_value_ordered(&Value::Float64(base), asc, false, out);
    let ordered = (residual as u16) ^ 0x8000;
    out.extend_from_slice(&(if asc { ordered } else { !ordered }).to_be_bytes());
}

fn append_value_keys(
    values: &ColumnarValue,
    row_keys: &mut [Vec<u8>],
    mut append: impl FnMut(&Value, &mut Vec<u8>),
) -> Result<()> {
    match values {
        ColumnarValue::Scalar(value) => {
            let mut key = Vec::new();
            append(value, &mut key);
            for row_key in row_keys {
                row_key.extend_from_slice(&key);
            }
        }
        ColumnarValue::Dynamic(values) => {
            if values.len() != row_keys.len() {
                return Err(Error::SqlExec(format!(
                    "sort expression returned {} keys for {} rows",
                    values.len(),
                    row_keys.len(),
                )));
            }
            for (value, key) in values.iter().zip(row_keys) {
                append(value, key);
            }
        }
        ColumnarValue::Array(_) => {
            for (idx, key) in row_keys.iter_mut().enumerate() {
                append(&values.value_at(idx)?, key);
            }
        }
    }
    Ok(())
}

fn is_numeric(ty: DataType) -> bool {
    matches!(
        ty,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

fn order_family(ty: DataType) -> DataType {
    if is_numeric(ty) { DataType::Int64 } else { ty }
}

fn append_order_column(
    values: &ColumnarValue,
    spec: &SortKeySpec,
    key_type: SortKeyType,
    row_keys: &mut [Vec<u8>],
) -> Result<()> {
    let unknown = matches!(key_type, SortKeyType::Unknown);
    let fixed = matches!(key_type, SortKeyType::Fixed(_) | SortKeyType::Null);
    if !unknown
        && !matches!(values, ColumnarValue::Dynamic(_))
        && (fixed || !values.data_type().is_some_and(is_numeric))
    {
        return encode_columnar_sort_key(values, spec.asc, spec.nulls_first, row_keys);
    }
    append_value_keys(values, row_keys, |value, key| {
        if unknown && let Some(ty) = value_data_type(value) {
            // Family order is used only to cluster otherwise incomparable
            // values for validation after merging all runs.
            key.push(TAG_NON_NULL);
            key.push(order_family(ty) as u8);
        }
        if !fixed && let Some(number) = SqlNumber::from_value(value) {
            encode_number(number, spec.asc, key);
        } else {
            encode_value_ordered(value, spec.asc, spec.nulls_first, key);
        }
    })
}

fn append_partition_columns(
    batch: &RecordBatch,
    partition_by: &[VecExpr],
    params: &[Value],
    row_keys: &mut [Vec<u8>],
    mut memory: Option<&mut MemoryReservation>,
) -> Result<()> {
    for expr in partition_by {
        let values = expr.eval_non_empty(batch, params)?;
        let eval_bytes = owned_column_bytes(&values, batch);
        if let Some(memory) = memory.as_deref_mut() {
            memory.try_grow(eval_bytes)?;
        }
        let scratch = prepare_key_column(&values, row_keys, memory.as_deref_mut())?;
        match expr.sort_key_type(params) {
            SortKeyType::Fixed(_) | SortKeyType::Null => {
                if matches!(values, ColumnarValue::Dynamic(_)) {
                    append_value_keys(&values, row_keys, |value, key| {
                        encode_value_ordered(value, true, true, key);
                    })?;
                } else {
                    encode_columnar_sort_key(&values, true, true, row_keys)?;
                }
            }
            SortKeyType::LosslessNumeric(_) => {
                append_value_keys(&values, row_keys, |value, key| {
                    if let Some(number) = SqlNumber::from_value(value) {
                        encode_number(number, true, key);
                    } else {
                        encode_value_ordered(value, true, true, key);
                    }
                })?;
            }
            SortKeyType::Numeric | SortKeyType::Unknown => {
                // Preserve OrdValue's type-sensitive partition identity, including
                // when this expression is concrete in the current batch.
                append_value_keys(&values, row_keys, |value, key| {
                    if let Some(ty) = value_data_type(value) {
                        key.push(TAG_NON_NULL);
                        key.push(ty as u8);
                    }
                    encode_value_ordered(value, true, true, key);
                })?;
            }
        }
        drop(values);
        if let Some(memory) = memory.as_deref_mut() {
            memory.shrink(eval_bytes.saturating_add(scratch));
        }
    }
    Ok(())
}

pub(crate) fn encode_partition_keys(
    batch: &RecordBatch,
    partition_by: &[VecExpr],
    params: &[Value],
    mut memory: Option<&mut MemoryReservation>,
) -> Result<Vec<Vec<u8>>> {
    let mut keys = empty_row_keys(batch.num_rows(), memory.as_deref_mut())?;
    append_partition_columns(batch, partition_by, params, &mut keys, memory)?;
    Ok(keys)
}

fn empty_row_keys(rows: usize, memory: Option<&mut MemoryReservation>) -> Result<Vec<Vec<u8>>> {
    if let Some(memory) = memory {
        memory.try_grow(rows.saturating_mul(size_of::<Vec<u8>>()))?;
    }
    Ok(vec![Vec::new(); rows])
}

pub(crate) fn prepare_key_column(
    column: &ColumnarValue,
    keys: &mut [Vec<u8>],
    memory: Option<&mut MemoryReservation>,
) -> Result<usize> {
    let Some(memory) = memory else { return Ok(0) };
    let mut scratch = 0usize;
    let mut retained_growth = 0usize;
    let mut peak_growth = 0usize;
    // Admit the whole column once. While growing a key its old allocation can coexist
    // with its replacement, but there is only one reallocation in flight.
    for (row, key) in keys.iter().enumerate() {
        let payload = cloned_value_heap_bytes(column, row);
        let component = payload.saturating_mul(2).saturating_add(13);
        scratch = scratch.max(component.saturating_add(payload));
        let needed = key.len().saturating_add(component);
        let old_capacity = key.capacity();
        if needed > old_capacity {
            peak_growth = peak_growth.max(retained_growth.saturating_add(needed));
            retained_growth = retained_growth.saturating_add(needed - old_capacity);
        }
    }
    let peak = peak_growth.max(retained_growth.saturating_add(scratch));
    memory.try_grow(peak)?;
    for (row, key) in keys.iter_mut().enumerate() {
        let component = cloned_value_heap_bytes(column, row)
            .saturating_mul(2)
            .saturating_add(13);
        key.reserve_exact(component);
    }
    memory.shrink(peak.saturating_sub(retained_growth.saturating_add(scratch)));
    Ok(scratch)
}

pub(crate) fn encode_order_keys(
    batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
    mut memory: Option<&mut MemoryReservation>,
) -> Result<Vec<Vec<u8>>> {
    let mut keys = empty_row_keys(batch.num_rows(), memory.as_deref_mut())?;
    for ob in order_by {
        append_budgeted_order_column(ob, batch, params, &mut keys, memory.as_deref_mut(), None)?;
    }
    Ok(keys)
}

fn append_budgeted_order_column(
    spec: &SortKeySpec,
    batch: &RecordBatch,
    params: &[Value],
    keys: &mut [Vec<u8>],
    mut memory: Option<&mut MemoryReservation>,
    families: Option<(&Mutex<SpillKeyFamilies>, usize)>,
) -> Result<()> {
    let values = spec.expr.eval_non_empty(batch, params)?;
    let eval_bytes = owned_column_bytes(&values, batch);
    if let Some(memory) = memory.as_deref_mut() {
        memory.try_grow(eval_bytes)?;
    }
    let scratch = prepare_key_column(&values, keys, memory.as_deref_mut())?;
    let key_type = spec.expr.sort_key_type(params);
    if matches!(key_type, SortKeyType::Unknown)
        && let Some((families, idx)) = families
    {
        families.lock().unwrap().observe(&values, idx);
    }
    append_order_column(&values, spec, key_type, keys)?;
    drop(values);
    if let Some(memory) = memory {
        memory.shrink(eval_bytes.saturating_add(scratch));
    }
    Ok(())
}

/// Observe successful runtime families across all workers and runs. A mixed
/// column needs validation only within equal prefixes of the final sort order.
pub(crate) struct SpillKeyFamilies {
    seen: Vec<Option<DataType>>,
    mixed: bool,
}

impl SpillKeyFamilies {
    pub(crate) fn new(columns: usize) -> Self {
        Self {
            seen: vec![None; columns],
            mixed: false,
        }
    }

    fn observe(&mut self, values: &ColumnarValue, idx: usize) {
        let mut observe = |ty: DataType| {
            let family = order_family(ty);
            if let Some(first) = self.seen[idx] {
                self.mixed |= first != family;
            } else {
                self.seen[idx] = Some(family);
            }
        };
        match values {
            ColumnarValue::Dynamic(values) => {
                for ty in values.iter().filter_map(value_data_type) {
                    observe(ty);
                }
            }
            ColumnarValue::Array(arr) if arr.null_count() == arr.len() => {}
            _ => {
                if let Some(ty) = values.data_type() {
                    observe(ty);
                }
            }
        }
    }
}

pub(crate) struct SortRunKeys<'a> {
    pub(crate) partition_by: &'a [VecExpr],
    pub(crate) order_by: &'a [SortKeySpec],
    pub(crate) order_families: &'a Mutex<SpillKeyFamilies>,
}

impl SortRunKeys<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        self.partition_by.is_empty() && self.order_by.is_empty()
    }

    pub(crate) fn dirs(&self) -> Vec<SortKeyDir> {
        self.partition_by
            .iter()
            .map(|_| SortKeyDir {
                asc: true,
                nulls_first: true,
            })
            .chain(self.order_by.iter().map(|ob| SortKeyDir {
                asc: ob.asc,
                nulls_first: ob.nulls_first,
            }))
            .collect()
    }

    fn encode(
        &self,
        batch: &RecordBatch,
        params: &[Value],
        memory: &mut MemoryReservation,
    ) -> Result<Vec<Vec<u8>>> {
        let mut keys = empty_row_keys(batch.num_rows(), Some(memory))?;
        append_partition_columns(batch, self.partition_by, params, &mut keys, Some(memory))?;
        for (idx, spec) in self.order_by.iter().enumerate() {
            append_budgeted_order_column(
                spec,
                batch,
                params,
                &mut keys,
                Some(memory),
                Some((self.order_families, idx)),
            )?;
        }
        Ok(keys)
    }

    pub(crate) fn validator(&self, ctx: &ExecContext<'_>) -> Result<Option<SortKeyValidator>> {
        if self.order_families.lock().unwrap().mixed {
            let reservation = ctx.reserve_memory("sort_validate_keys");
            Ok(Some(SortKeyValidator::new(
                self.order_by.len(),
                reservation,
            )?))
        } else {
            Ok(None)
        }
    }

    fn validate_runs(
        &self,
        schema: &SchemaRef,
        runs: &[Arc<RunFileReader>],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let Some(mut validator) = self.validator(ctx)? else {
            return Ok(());
        };
        let mut cursor = MergeCursor::new_raw_disk(
            Arc::clone(schema),
            runs,
            ctx.target_batch_size(),
            ctx.reserve_memory("sort_validate_merge"),
            None,
        )?;
        // Validate the entire input before a lazy consumer starts or applies a LIMIT.
        while let Some(batch) = cursor.next_payload_batch(ctx.cancelled)? {
            validator.validate(&batch.batch, self.order_by, None, ctx)?;
        }
        Ok(())
    }
}

pub(crate) struct SortKeyValidator {
    previous_partition: Vec<u8>,
    previous_values: Vec<Value>,
    previous_value_bytes: usize,
    values: Vec<Value>,
    reservation: MemoryReservation,
}

impl SortKeyValidator {
    fn new(columns: usize, mut reservation: MemoryReservation) -> Result<Self> {
        reservation.try_grow(columns.saturating_mul(2 * size_of::<Value>()))?;
        Ok(Self {
            previous_partition: Vec::new(),
            previous_values: Vec::with_capacity(columns),
            previous_value_bytes: 0,
            values: Vec::with_capacity(columns),
            reservation,
        })
    }

    pub(crate) fn validate(
        &mut self,
        batch: &RecordBatch,
        order_by: &[SortKeySpec],
        partition_keys: Option<&[Vec<u8>]>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let mut evaled = Vec::with_capacity(order_by.len());
        for spec in order_by {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            evaled.push(spec.expr.eval_non_empty(batch, ctx.params)?);
        }
        for idx in 0..batch.num_rows() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let partition_key = partition_keys.map_or(&[][..], |keys| keys[idx].as_slice());
            let value_bytes = evaled.iter().fold(0usize, |total, col| {
                total.saturating_add(cloned_value_heap_bytes(col, idx))
            });
            self.reservation.try_grow(value_bytes)?;
            for col in &evaled {
                self.values.push(col.value_at(idx)?);
            }
            if self.previous_partition.as_slice() == partition_key {
                // In the byte sort each prefix is contiguous, and each family forms a
                // contiguous group within that prefix. An incompatible boundary appears
                // between adjacent rows, even if they came from different runs.
                for (col_idx, (lhs, rhs)) in
                    self.previous_values.iter().zip(&self.values).enumerate()
                {
                    if let (Some(a), Some(b)) = (value_data_type(lhs), value_data_type(rhs))
                        && order_family(a) != order_family(b)
                    {
                        return Err(Error::SqlExec(format!(
                            "spilled ORDER BY key {} has incompatible types {a:?} and {b:?} within an equal sort prefix; cast them to a common type",
                            col_idx + 1,
                        )));
                    }
                    let spec = &order_by[col_idx];
                    if compare_sort_values(lhs, rhs, spec.asc, spec.nulls_first)? != Ordering::Equal
                    {
                        break;
                    }
                }
            }
            if self.previous_partition.as_slice() != partition_key {
                self.previous_partition.clear();
                if partition_key.len() > self.previous_partition.capacity() {
                    self.reservation
                        .try_grow(partition_key.len() - self.previous_partition.capacity())?;
                    self.previous_partition.reserve_exact(partition_key.len());
                }
                self.previous_partition.extend_from_slice(partition_key);
            }
            self.previous_values.clear();
            self.reservation.shrink(self.previous_value_bytes);
            self.previous_value_bytes = value_bytes;
            std::mem::swap(&mut self.previous_values, &mut self.values);
        }
        Ok(())
    }
}

pub(crate) fn owned_column_bytes(column: &ColumnarValue, input: &RecordBatch) -> usize {
    match column {
        ColumnarValue::Scalar(value) => value_heap_bytes(value),
        ColumnarValue::Dynamic(values) => values.iter().fold(
            values.capacity().saturating_mul(size_of::<Value>()),
            |total, value| total.saturating_add(value_heap_bytes(value)),
        ),
        ColumnarValue::Array(array) => {
            if input
                .columns()
                .iter()
                .any(|source| Arc::ptr_eq(source, array))
            {
                0
            } else {
                array.get_array_memory_size()
            }
        }
    }
}

fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(text) => text.capacity(),
        Value::VarBytes(bytes) => bytes.capacity(),
        _ => 0,
    }
}

pub(crate) fn cloned_value_heap_bytes(column: &ColumnarValue, idx: usize) -> usize {
    match column {
        ColumnarValue::Scalar(value) => value_heap_bytes(value),
        ColumnarValue::Dynamic(values) => values.get(idx).map_or(0, value_heap_bytes),
        ColumnarValue::Array(array) if idx < array.len() && !array.is_null(idx) => {
            let array = array.as_any();
            if let Some(text) = array.downcast_ref::<StringViewArray>() {
                text.value(idx).len()
            } else if let Some(bytes) = array.downcast_ref::<BinaryViewArray>() {
                bytes.value(idx).len()
            } else {
                0
            }
        }
        ColumnarValue::Array(_) => 0,
    }
}

/// Sort `batches` and write a run. Only empty input produces no run.
fn flush_sorted_run(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batches: &[ExecBatch],
    ctx: &ExecContext<'_>,
) -> Result<Option<Arc<RunFileReader>>> {
    if batches.is_empty() {
        return Ok(None);
    }
    let mut workspace = ctx.reserve_memory("sort_run_workspace");
    if batches.len() > 1 {
        workspace.try_grow(batch_bytes(batches))?;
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

    let mut metadata = ctx.reserve_memory("sort_run_index");
    metadata.try_grow(RUN_FIXED_BYTES)?;
    if keys.is_empty() {
        let opts = RunWriteOptions::unsorted(has_weights);
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            Arc::clone(schema),
            opts,
            ctx.stats,
            metadata,
        )?;
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            let slice = full.slice(offset, len);
            writer.append_bounded(&slice, None, ctx.stats)?;
            offset += len;
        }
        return Ok(Some(writer.finish(Some(ctx.stats))?));
    }

    let mut key_memory = ctx.reserve_memory("sort_run_keys");
    let row_keys = keys.encode(&full.batch, ctx.params, &mut key_memory)?;
    let n_u32 = checked_row_count_u32(n, "external sort flush")?;
    workspace.try_grow(n.saturating_mul(2 * size_of::<u32>()))?;
    let mut indices: Vec<u32> = (0..n_u32).collect();
    indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let opts = RunWriteOptions::sorted(keys.dirs(), has_weights);
    let mut writer = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(schema),
        opts,
        ctx.stats,
        metadata,
    )?;

    let mut offset = 0;
    while offset < indices.len() {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let block_target = (workspace.limit_bytes() / 8)
            .min(workspace.available_bytes() / 3)
            .max(1);
        let mut len = 0;
        let mut block_bytes = 0usize;
        for &idx in indices[offset..].iter().take(chunk) {
            let row_bytes = spill_gather_row_bytes(&full.batch, idx as usize)
                .saturating_add(row_keys[idx as usize].len())
                .saturating_add(size_of::<u32>());
            if len > 0 && block_bytes.saturating_add(row_bytes) > block_target {
                break;
            }
            block_bytes = block_bytes.saturating_add(row_bytes);
            len += 1;
        }
        loop {
            let slice = &indices[offset..offset + len];
            let result = (|| {
                let mut gather = ctx.reserve_memory("sort_run_gather");
                let key_bytes = slice.iter().fold(0usize, |total, &idx| {
                    total.saturating_add(row_keys[idx as usize].len())
                });
                gather.try_grow(
                    gather_bytes(&full, slice.iter().copied())
                        .saturating_add(key_bytes)
                        .saturating_add(
                            slice
                                .len()
                                .saturating_add(1)
                                .saturating_mul(size_of::<u32>()),
                        ),
                )?;
                let batch = if schema.fields().is_empty() && !has_weights {
                    ExecBatch::new(zero_col_record_batch(Arc::clone(schema), slice.len())?)
                } else {
                    full.take(&UInt32Array::from(slice.to_vec()))?
                };
                let mut packed_keys = EncodedKeys::with_capacity(slice.len(), key_bytes);
                for &idx in slice {
                    packed_keys.push_key(&row_keys[idx as usize])?;
                }
                writer.append_block(&batch, Some(&packed_keys), Some(ctx.stats))
            })();
            match result {
                Ok(()) => break,
                Err(Error::MemoryLimitExceeded { .. }) if len > 1 => len = len.div_ceil(2),
                Err(error) => return Err(error),
            }
        }
        offset += len;
    }
    Ok(Some(writer.finish(Some(ctx.stats))?))
}

fn gather_bytes(batch: &ExecBatch, indices: impl IntoIterator<Item = u32>) -> usize {
    let per_row = size_of::<u32>() + usize::from(batch.weights.is_some()) * size_of::<i64>();
    let metadata = batch
        .num_columns()
        .saturating_add(usize::from(batch.weights.is_some()))
        .saturating_mul(384);
    indices.into_iter().fold(metadata, |total, index| {
        total
            .saturating_add(spill_gather_row_bytes(&batch.batch, index as usize))
            .saturating_add(per_row)
    })
}

pub(crate) fn batch_bytes(batches: &[ExecBatch]) -> usize {
    batches.iter().fold(0usize, |total, batch| {
        total.saturating_add(exec_batch_memory_bytes(batch))
    })
}

pub(crate) fn staged_total_bytes(staged: &[StagedBatch]) -> usize {
    staged
        .iter()
        .fold(0usize, |total, b| total.saturating_add(b.reserved_bytes()))
}

pub(crate) fn concat_staged_batches(
    schema: &SchemaRef,
    staged: &[StagedBatch],
) -> Result<ExecBatch> {
    let raw: Vec<ExecBatch> = staged.iter().map(|s| s.batch().clone()).collect();
    concat_exec_batches(schema, &raw)
}

/// Keep the sorted run list bounded during ingestion. Reduce in original
/// run order so equal-key ties remain stable. The reducer admits the two-way
/// merge including writer and index space before fetching either head.
/// Unsorted streams instead retain append order and never enter a key merge.
///
/// The bound is housekeeping, so a refused merge must not fail a sort that can still finish:
/// the original runs stay in place, and the next attempt waits for a few more of them. Past
/// four times the threshold the refusal is final.
fn reduce_live_runs(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let cap = (ctx.memory_manager().limit_bytes() / (16 * RUN_FIXED_BYTES)).clamp(4, 64);
    let overflow = runs.len().checked_sub(cap);
    let due = overflow.is_some_and(|over| over >= 3 * cap || over.is_multiple_of(cap / 4));
    if !due || keys.is_empty() {
        return Ok(());
    }
    match reduce_sorted_runs(
        runs.clone(),
        schema,
        &keys.dirs(),
        MergeMode::RawSort,
        cap / 2,
        ctx.target_batch_size(),
        ctx.query_id(),
        ctx.memory_manager(),
        ctx.spill_manager(),
        ctx.stats,
        ctx.cancelled,
    ) {
        Ok(reduced) => *runs = reduced,
        Err(Error::MemoryLimitExceeded { .. }) if runs.len() < 4 * cap => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

fn flush_staged_runs_or_split(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    mut staged: Vec<StagedBatch>,
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    if staged.is_empty() {
        return Ok(());
    }
    if staged.len() > 1 {
        // Concatenate up front and retire the staged originals (and their exact reservations)
        // before sorting, avoiding overlap between staged originals and encoded keys.
        let total_bytes = staged_total_bytes(&staged);
        let mut concat_res = ctx.reserve_memory("sort_run_concat");
        let full = match concat_res.try_grow(total_bytes) {
            Ok(_) => concat_staged_batches(schema, &staged).and_then(|full| {
                concat_res.resize(exec_batch_memory_bytes(&full))?;
                Ok(full)
            }),
            Err(error) => Err(error),
        };
        match full {
            Ok(full) => {
                drop(staged);
                staged = vec![StagedBatch::from_parts(full, concat_res)];
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                drop(concat_res);
                let right = staged.split_off(staged.len() / 2);
                flush_staged_runs_or_split(schema, keys, staged, runs, ctx)?;
                return flush_staged_runs_or_split(schema, keys, right, runs, ctx);
            }
            Err(error) => {
                drop(concat_res);
                drop(staged);
                return Err(error);
            }
        }
    }
    let raw: Vec<ExecBatch> = staged.iter().map(|s| s.batch().clone()).collect();
    match flush_sorted_run(schema, keys, &raw, ctx) {
        Ok(run) => {
            runs.extend(run);
            drop(raw);
            drop(staged);
            reduce_live_runs(schema, keys, runs, ctx)
        }
        Err(Error::MemoryLimitExceeded { .. }) if staged.len() > 1 => {
            drop(raw);
            let right = staged.split_off(staged.len() / 2);
            flush_staged_runs_or_split(schema, keys, staged, runs, ctx)?;
            flush_staged_runs_or_split(schema, keys, right, runs, ctx)
        }
        Err(Error::MemoryLimitExceeded { .. }) if staged[0].num_rows() > 1 => {
            drop(raw);
            let one = staged.pop().unwrap();
            let batch = one.batch();
            let half = batch.num_rows() / 2;
            let result = flush_run_or_split(schema, keys, &[batch.slice(0, half)], runs, ctx)
                .and_then(|()| {
                    flush_run_or_split(
                        schema,
                        keys,
                        &[batch.slice(half, batch.num_rows() - half)],
                        runs,
                        ctx,
                    )
                });
            drop(one);
            result
        }
        Err(error) => {
            drop(raw);
            drop(staged);
            Err(error)
        }
    }
}

fn flush_run_or_split(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batches: &[ExecBatch],
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    match flush_sorted_run(schema, keys, batches, ctx) {
        Ok(run) => {
            runs.extend(run);
            reduce_live_runs(schema, keys, runs, ctx)?;
        }
        Err(Error::MemoryLimitExceeded { .. }) if batches.len() > 1 => {
            let (left, right) = batches.split_at(batches.len() / 2);
            flush_run_or_split(schema, keys, left, runs, ctx)?;
            flush_run_or_split(schema, keys, right, runs, ctx)?;
        }
        Err(Error::MemoryLimitExceeded { .. }) if batches[0].num_rows() > 1 => {
            let batch = &batches[0];
            let half = batch.num_rows() / 2;
            flush_run_or_split(schema, keys, &[batch.slice(0, half)], runs, ctx)?;
            flush_run_or_split(
                schema,
                keys,
                &[batch.slice(half, batch.num_rows() - half)],
                runs,
                ctx,
            )?;
        }
        Err(error) => return Err(error),
    }
    Ok(())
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
/// Scratch a flush needs to make progress: the flush halves its input on refusal, so covering
/// one gathered row with its keys, encoding, and a new run's schema is enough.
///
/// Measured peaks for a one-row flush (A1.2.3) are about `2 x row` with a narrow key and
/// `8 x row` when the key is as wide as the row: the gather and block encoding scale with the
/// row, while the encoded key, the writer's min/max fences, the previous maximum and the index
/// entry scale with the key. The bound is `3 x row + 8 x key`, where `key` is the widest
/// sort-key payload when every key is a column reference, and the whole row otherwise.
fn sort_single_row_flush_headroom(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batch: &ExecBatch,
) -> usize {
    let max_row = spill_gather_max_row_bytes(&batch.batch);
    let key_columns: Option<Vec<usize>> = keys
        .partition_by
        .iter()
        .chain(keys.order_by.iter().map(|spec| &spec.expr))
        .map(|expr| match expr {
            VecExpr::Column { index, .. } if *index < batch.num_columns() => Some(*index),
            _ => None,
        })
        .collect();
    // Per key column: 10 bytes of framing, plus its fixed width, or (byte views) one null
    // marker byte and the largest per-row sum of view payloads, found in one pass.
    let max_key = match key_columns {
        Some(_) if batch.num_rows() == 0 => 0,
        Some(columns) => columns
            .iter()
            .fold(0usize, |total, &column| {
                let width = match batch.batch.column(column).data_type() {
                    ArrowDataType::Utf8View | ArrowDataType::BinaryView => 1,
                    data_type => data_type.primitive_width().unwrap_or(16),
                };
                total.saturating_add(width).saturating_add(10)
            })
            .saturating_add(max_view_row_payload_bytes(&batch.batch, Some(&columns))),
        None => max_row,
    };
    max_row
        .saturating_mul(3)
        .saturating_add(max_key.saturating_mul(8))
        .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(1024))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(RUN_FIXED_BYTES)
        .saturating_add(1024)
}

pub(crate) fn sort_workspace_exceeds_headroom(ctx: &ExecContext<'_>, staged_bytes: usize) -> bool {
    staged_bytes.saturating_mul(2) > ctx.memory_manager().available_bytes()
}

/// Serializes run flushes across a sort sink's workers (writers) against concurrent staging
/// (readers), and records workers that hold an admitted pending batch while waiting to flush.
///
/// A worker whose strict direct-flush admission is refused while another worker holds such a
/// charged pending batch yields the gate and waits for that worker's flush to release memory,
/// instead of failing (or proceeding uncharged).
///
/// The gate also owns the sink's protected flush workspace (A1.2.3): enough admitted scratch
/// for a flush to make progress on one gathered row of the widest batch seen. Every flush runs
/// inside [`SpillGate::drain`], so concat, key encoding, gather, writer startup and index growth
/// borrow protected bytes when free memory is gone; the recursive split shrinks each request
/// until it fits. The workspace is funded before a batch is retained.
#[derive(Default)]
pub(crate) struct SpillGate {
    lock: RwLock<()>,
    /// Workers holding an admitted batch while waiting for the write gate. Incremented under the
    /// read gate, so a writer observing `0` knows no admitted batch is waiting to be flushed.
    pending_charged: AtomicUsize,
    completed_pending: AtomicUsize,
    workspace: Mutex<Option<SpillWorkspace>>,
}

impl std::fmt::Debug for SpillGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillGate")
            .field("pending_charged", &self.pending_charged)
            .finish_non_exhaustive()
    }
}

impl SpillGate {
    /// Fund the flush workspace for `batch` before it is retained. Refusal changes nothing and
    /// returns `Ok(false)`.
    pub(crate) fn fund(
        &self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let required = sort_single_row_flush_headroom(schema, keys, batch);
        let mut guard = self.workspace.lock().unwrap();
        let workspace = guard.get_or_insert_with(|| {
            SpillWorkspace::new(
                &ctx.reserve_memory("sort_flush_workspace"),
                "sort_flush_workspace",
            )
        });
        let target = required.max(workspace.required_bytes());
        if workspace.protected_bytes() >= target {
            return Ok(true);
        }
        workspace.ensure(target)
    }

    /// Run `flush` with the protected workspace lent to its refused admissions, then
    /// re-admit any persistent charge that borrowed from it.
    pub(crate) fn drain<T>(&self, flush: impl FnOnce() -> T) -> T {
        let _scope = crate::exec::spill::workspace::admission_scope("sort", "flush");
        let mut guard = self.workspace.lock().unwrap();
        match guard.as_mut() {
            Some(workspace) => {
                let result = workspace.drain(flush);
                // A failed restore is reported by the next `fund`.
                let _ = workspace.restore();
                result
            }
            None => flush(),
        }
    }

    #[cfg(test)]
    pub(crate) fn protected_bytes(&self) -> usize {
        self.workspace
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, SpillWorkspace::protected_bytes)
    }

    /// Release the protected workspace (after the last flush).
    pub(crate) fn release(&self) {
        *self.workspace.lock().unwrap() = None;
    }

    /// Fund the workspace for `batch`, first spilling `local`'s staged batches when they hold
    /// the memory it needs. Fails with the hard limit when even that is not enough.
    fn fund_or_relieve(
        &self,
        local: &mut SortLocal,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        // Another worker may be mid-flush with its input admitted: taking the write gate waits
        // for that flush to finish and release its charge (no timed retry).
        drop(self.write().unwrap());
        if self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        if local.relieve(schema, keys, self, ctx)? > 0 && self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        let mgr = ctx.memory_manager();
        let need = sort_single_row_flush_headroom(schema, keys, batch);
        admit_with_relief(ctx, "sort_flush_workspace", need, || {
            if self.fund(schema, keys, batch, ctx)? {
                Ok(())
            } else {
                Err(Error::MemoryLimitExceeded {
                    requested: mgr.used_bytes().saturating_add(need),
                    limit: mgr.limit_bytes(),
                })
            }
        })
    }

    pub(crate) fn read(&self) -> LockResult<RwLockReadGuard<'_, ()>> {
        self.lock.read()
    }

    pub(crate) fn write(&self) -> LockResult<RwLockWriteGuard<'_, ()>> {
        self.lock.write()
    }

    fn admit_direct<'a>(
        &'a self,
        res: &mut MemoryReservation,
        bytes: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<RwLockWriteGuard<'a, ()>> {
        admit_with_relief(ctx, res.label(), bytes, || {
            loop {
                let guard = self.write().unwrap();
                match res.try_grow(bytes) {
                    Ok(_) => return Ok(guard),
                    Err(error @ Error::MemoryLimitExceeded { .. }) => {
                        let generation = self.completed_pending.load(AtomicOrdering::Acquire);
                        let pending = self.pending_charged.load(AtomicOrdering::Acquire);
                        drop(guard);
                        if pending == 0 {
                            return Err(error);
                        }
                        // Those workers hold independently admitted input. Give them the gate
                        // and let a completed flush signal when they release it.
                        wait_for_independent_release(ctx, || {
                            self.completed_pending.load(AtomicOrdering::Acquire) == generation
                        })?;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
    }
}

/// RAII registration of a charged pending batch waiting on [`SpillGate::write`].
struct PendingChargedGuard<'a> {
    gate: &'a SpillGate,
    relief: &'a ReliefRegistry,
}

impl<'a> PendingChargedGuard<'a> {
    /// Register while the caller holds the read gate.
    fn register(gate: &'a SpillGate, ctx: &'a ExecContext<'_>) -> Self {
        let relief = ctx.relief_registry();
        gate.pending_charged.fetch_add(1, AtomicOrdering::AcqRel);
        Self { gate, relief }
    }
}

impl Drop for PendingChargedGuard<'_> {
    fn drop(&mut self) {
        self.gate
            .pending_charged
            .fetch_sub(1, AtomicOrdering::AcqRel);
        self.gate
            .completed_pending
            .fetch_add(1, AtomicOrdering::Release);
        self.relief.wake();
    }
}

// =========================================================================
// SortSink (Unbounded ORDER BY with External Merge Sort Spill)
// =========================================================================

pub struct SortLocal {
    pub(crate) batches: Vec<StagedBatch>,
    pub(crate) staged_bytes: usize,
    /// Template reservation for per-batch staging (and heap charge in `TopKLocal`).
    pub(crate) reservation: MemoryReservation,
    pub(crate) spilled_runs: Vec<Arc<RunFileReader>>,
}

impl SortLocal {
    pub(crate) fn new(reservation: MemoryReservation) -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
            reservation,
            spilled_runs: Vec::new(),
        }
    }

    pub(crate) fn consume(
        &mut self,
        mut batch: ExecBatch,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        spill_gate: &SpillGate,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        // Transactional staging: exclusive producer charges (`Charged`) transfer into
        // `StagedBatch` with zero copy, dense `Uncharged` batches admit with zero copy, and
        // refusal returns the untouched original input. Every staged batch retains its exact
        // charge across spill handoff (`F-005`).
        // Mandatory: protect the flush scratch for `batch` before retaining it.
        spill_gate.fund_or_relieve(self, schema, keys, &batch, ctx)?;
        let threshold = external_sort_run_flush_threshold(ctx);
        let est_bytes = logical_exec_batch_bytes(&batch);
        let skip_stage = !self.spilled_runs.is_empty()
            && self.staged_bytes.saturating_add(est_bytes) >= threshold;
        let mut pending_guard = None;
        if !skip_stage {
            let _stage = spill_gate.read().unwrap();
            let cap = if !self.spilled_runs.is_empty() {
                Some(threshold.saturating_sub(1))
            } else {
                Some(ctx.memory_manager().spill_trigger_bytes())
            };
            match StagedBatch::prepare(batch, &self.reservation, self.staged_bytes, cap)? {
                PrepareStage::Ready { staged, pressure } => {
                    let next_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
                    let must_flush = pressure != MemoryPressure::Ok
                        || sort_workspace_exceeds_headroom(ctx, next_bytes);
                    if !must_flush {
                        self.staged_bytes = next_bytes;
                        self.batches.push(staged);
                        return Ok(());
                    }
                    // Preserve the admitted charge while earlier batches flush to disk, and
                    // register it (under the read gate) so a refused direct flush waits for us.
                    batch = staged.into_charged_batch();
                    pending_guard = Some(PendingChargedGuard::register(spill_gate, ctx));
                }
                PrepareStage::NeedCapacity {
                    batch: returned, ..
                } => {
                    batch = returned;
                }
            }
        }

        let mut flush_guard = spill_gate.write().unwrap();
        if !self.batches.is_empty() {
            let staged = std::mem::take(&mut self.batches);
            self.staged_bytes = 0;
            spill_gate.drain(|| {
                flush_staged_runs_or_split(schema, keys, staged, &mut self.spilled_runs, ctx)
            })?;
        }

        if logical_exec_batch_bytes(&batch) < threshold {
            match StagedBatch::prepare(
                batch,
                &self.reservation,
                0,
                Some(threshold.saturating_sub(1)),
            )? {
                PrepareStage::Ready { staged, pressure } => {
                    let next_bytes = staged.reserved_bytes();
                    if pending_guard.is_none()
                        && pressure == MemoryPressure::Ok
                        && !sort_workspace_exceeds_headroom(ctx, next_bytes)
                    {
                        self.staged_bytes = next_bytes;
                        self.batches.push(staged);
                        return Ok(());
                    }
                    batch = staged.into_charged_batch();
                }
                PrepareStage::NeedCapacity {
                    batch: returned, ..
                } => {
                    batch = returned;
                }
            }
        }

        // Direct-flush path: borrow `batch` with zero extra copy. If `batch` is still
        // uncharged, strictly admit its full live footprint before flushing (`F-005`). The
        // flush scratch is already protected by the gate's workspace, which stays
        // protected through the flush (no release-before-flush gap). If already charged
        // or pinned, its bytes are already accounted in `MemoryManager`.
        let direct_res = if !batch.is_charged_or_pinned() {
            let bytes = exec_batch_memory_bytes(&batch);
            let mut res = ctx.reserve_memory("sort_direct_flush");
            if let Err(error) = res.try_grow(bytes) {
                if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                    return Err(error);
                }
                // Yield the write gate before requesting relief. Workers with charged input
                // already at the gate can flush independently, even while inside consume.
                debug_assert!(pending_guard.is_none());
                drop(flush_guard);
                let _scope = crate::exec::spill::workspace::admission_scope("sort", "direct_flush");
                flush_guard = spill_gate.admit_direct(&mut res, bytes, ctx)?;
            }
            Some(res)
        } else {
            None
        };
        let result = spill_gate.drain(|| {
            flush_run_or_split(
                schema,
                keys,
                std::slice::from_ref(&batch),
                &mut self.spilled_runs,
                ctx,
            )
        });
        drop(batch);
        drop(direct_res);
        drop(flush_guard);
        drop(pending_guard);
        result
    }
}

impl SortLocal {
    /// Spill every staged batch of this worker to sorted runs (same-worker pressure relief).
    /// Returns the staged bytes released.
    pub(crate) fn relieve(
        &mut self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        spill_gate: &SpillGate,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        if self.batches.is_empty() {
            return Ok(0);
        }
        let _flush = spill_gate.write().unwrap();
        let released = self.staged_bytes;
        let staged = std::mem::take(&mut self.batches);
        self.staged_bytes = 0;
        spill_gate.drain(|| {
            flush_staged_runs_or_split(schema, keys, staged, &mut self.spilled_runs, ctx)
        })?;
        Ok(released)
    }
}

pub(crate) struct SortShared {
    pub(crate) staged: Vec<StagedBatch>,
    pub(crate) staged_bytes: usize,
    pub(crate) spilled_runs: Vec<Arc<RunFileReader>>,
}

impl SortShared {
    pub(crate) fn new() -> Self {
        Self {
            staged: Vec::new(),
            staged_bytes: 0,
            spilled_runs: Vec::new(),
        }
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::new();
    }

    pub(crate) fn combine(
        &mut self,
        local: SortLocal,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        spill_gate: &SpillGate,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.spilled_runs.extend(local.spilled_runs);
        reduce_live_runs(schema, keys, &mut self.spilled_runs, ctx)?;
        if local.batches.is_empty() {
            return Ok(());
        }

        let combined_bytes = self.staged_bytes.saturating_add(local.staged_bytes);
        if !self.spilled_runs.is_empty()
            || sort_workspace_exceeds_headroom(ctx, combined_bytes)
            || ctx.memory_manager().should_spill()
        {
            let _flush = spill_gate.write().unwrap();
            return spill_gate.drain(|| {
                if !self.staged.is_empty() && self.staged_bytes >= local.staged_bytes {
                    self.flush(schema, keys, ctx)?;
                }
                flush_staged_runs_or_split(
                    schema,
                    keys,
                    local.batches,
                    &mut self.spilled_runs,
                    ctx,
                )?;
                if !self.staged.is_empty() {
                    self.flush(schema, keys, ctx)?;
                }
                Ok(())
            });
        }

        self.staged_bytes = combined_bytes;
        self.staged.extend(local.batches);
        Ok(())
    }

    pub(crate) fn staged_bytes(&self) -> usize {
        self.staged_bytes
    }

    pub(crate) fn flush_if_needed(
        &mut self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if !self.staged.is_empty()
            && (!self.spilled_runs.is_empty()
                || ctx.memory_manager().should_spill()
                || sort_workspace_exceeds_headroom(ctx, self.staged_bytes()))
        {
            self.flush(schema, keys, ctx)?;
        }
        Ok(())
    }

    pub(crate) fn flush(
        &mut self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let staged = std::mem::take(&mut self.staged);
        self.staged_bytes = 0;
        flush_staged_runs_or_split(schema, keys, staged, &mut self.spilled_runs, ctx)
    }
}

/// Vectorized full-sort pipeline breaker with external merge sort spill writing sorted chunks
/// (or a lazy k-way `SortedMerge`) into a [`SpoolBuffer`].
pub struct SortSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    order_families: Mutex<SpillKeyFamilies>,
    spill_gate: SpillGate,
    shared: Mutex<SortShared>,
    output: Arc<SpoolBuffer>,
}

impl SortSink {
    pub fn new(schema: SchemaRef, order_by: Vec<SortKeySpec>, output: Arc<SpoolBuffer>) -> Self {
        Self {
            schema,
            order_families: Mutex::new(SpillKeyFamilies::new(order_by.len())),
            order_by,
            spill_gate: SpillGate::default(),
            shared: Mutex::new(SortShared::new()),
            output,
        }
    }

    fn keys(&self) -> SortRunKeys<'_> {
        SortRunKeys {
            partition_by: &[],
            order_by: &self.order_by,
            order_families: &self.order_families,
        }
    }
}

impl PipelineSink for SortSink {
    type LocalState = SortLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(SortLocal::new(ctx.reserve_memory("sort_local")))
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
        if !batch.is_empty() {
            checked_row_count_u32(batch.num_rows(), "sort")?;
            local.consume(batch, &self.schema, &self.keys(), &self.spill_gate, ctx)?;
        }
        Ok(true)
    }

    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        local.staged_bytes
    }

    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        local.relieve(&self.schema, &self.keys(), &self.spill_gate, ctx)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let mut shared = self.shared.lock().unwrap();
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        shared.combine(local, &self.schema, &self.keys(), &self.spill_gate, ctx)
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
            self.spill_gate.release();
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        let keys = self.keys();
        self.spill_gate
            .drain(|| shared.flush_if_needed(&self.schema, &keys, ctx))?;
        if shared.spilled_runs.is_empty() {
            match prepare_ram_sort(
                &self.schema,
                &shared.staged,
                &self.order_by,
                0,
                usize::MAX,
                ctx,
            ) {
                Ok(charged) => {
                    shared.clear();
                    self.spill_gate.release();
                    self.output.push_batches_checked(charged, ctx)?;
                    return self.output.seal_checked(ctx);
                }
                Err(Error::MemoryLimitExceeded { .. }) => self
                    .spill_gate
                    .drain(|| shared.flush(&self.schema, &keys, ctx))?,
                Err(error) => return Err(error),
            }
        }
        // Every run is written: the merge funds its own refills.
        self.spill_gate.release();
        if !shared.spilled_runs.is_empty() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if self.order_by.is_empty() {
                return self
                    .output
                    .seal_spilled_runs_checked(shared.spilled_runs, ctx);
            }
            let dirs = keys.dirs();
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
            keys.validate_runs(&self.schema, &reduced, ctx)?;
            self.output
                .seal_sorted_merge(Arc::clone(&self.schema), reduced, 0, None);
            return Ok(());
        }

        self.output.seal_checked(ctx)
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

pub struct TopKLocal {
    sort: SortLocal,
    retained_rows: usize,
    heap: BinaryHeap<TopKEntry>,
    /// Full sorted runs are used when the heap exceeds the budget, or when
    /// pruning would require comparing potentially incompatible key families.
    full_sort: bool,
}

impl TopKLocal {
    fn new(reservation: MemoryReservation, full_sort: bool) -> Self {
        Self {
            sort: SortLocal::new(reservation),
            retained_rows: 0,
            heap: BinaryHeap::new(),
            full_sort,
        }
    }

    fn heap_bytes(&self) -> usize {
        self.heap.iter().fold(
            self.heap.capacity().saturating_mul(size_of::<TopKEntry>()),
            |bytes, entry| bytes.saturating_add(entry.key.capacity()),
        )
    }

    fn estimated_bytes(&self) -> usize {
        self.sort.staged_bytes.saturating_add(self.heap_bytes())
    }

    fn admit_gather(&self, ctx: &ExecContext<'_>) -> Result<MemoryReservation> {
        let mut memory = ctx.reserve_memory("topk_gather");
        let selected = self.heap.iter().fold(0usize, |total, entry| {
            let batch = self.sort.batches[entry.batch_idx as usize].batch();
            total.saturating_add(
                spill_gather_row_bytes(&batch.batch, entry.row_idx as usize)
                    .saturating_add(size_of::<i64>()),
            )
        });
        let metadata = self.sort.batches.first().map_or(0, |staged| {
            let batch = staged.batch();
            batch
                .num_columns()
                .saturating_add(usize::from(batch.weights.is_some()))
                // One array, and each input's reference and buffer list during `interleave`.
                .saturating_mul(384 + 64 * self.sort.batches.len())
        });
        let _phase = crate::exec::spill::workspace::phase_scope("gather_survivors");
        memory.try_grow_optional(
            selected.saturating_add(metadata).saturating_add(
                self.heap
                    .len()
                    .saturating_mul(size_of::<TopKEntry>() + size_of::<(usize, usize)>()),
            ),
        )?;
        Ok(memory)
    }

    /// Compact dead rows out of `self.sort.batches` so retained memory stays strictly O(k).
    fn compact(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        let mut workspace = self.admit_gather(ctx)?;
        let mut entries: Vec<TopKEntry> = self.heap.drain().collect();
        // Keep equal-key entries in input order after renumbering their row indices.
        entries.sort_unstable_by_key(|entry| (entry.batch_idx, entry.row_idx));
        checked_row_count_u32(entries.len(), "top-k compact")?;
        let compacted = gather_entries_into_batch(schema, &self.sort.batches, &entries)?;
        self.sort.batches.clear();
        self.sort.staged_bytes = 0;
        self.retained_rows = compacted.num_rows();
        if self.retained_rows > 0 {
            let live = exec_batch_memory_bytes(&compacted);
            workspace.resize(live)?;
            let staged = StagedBatch::from_parts(compacted, workspace);
            self.sort.staged_bytes = staged.reserved_bytes();
            self.sort.batches.push(staged);
        } else {
            drop(workspace);
        }
        for (new_row, mut entry) in entries.into_iter().enumerate() {
            entry.batch_idx = 0;
            entry.row_idx = checked_row_count_u32(new_row, "top-k compact")?;
            self.heap.push(entry);
        }
        self.sort.reservation.resize(self.heap_bytes())?;
        Ok(())
    }

    fn gather_survivors(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        if self.heap.is_empty() {
            return Ok(());
        }
        let mut workspace = self.admit_gather(ctx)?;
        let mut entries: Vec<TopKEntry> = self.heap.drain().collect();
        entries.sort_unstable_by_key(|entry| (entry.batch_idx, entry.row_idx));
        let gathered = gather_entries_into_batch(schema, &self.sort.batches, &entries)?;
        self.sort.batches.clear();
        self.sort.staged_bytes = 0;
        self.retained_rows = 0;
        drop(entries);
        self.heap = BinaryHeap::new();
        self.sort.reservation.release_all();
        if !gathered.is_empty() {
            let live = exec_batch_memory_bytes(&gathered);
            workspace.resize(live)?;
            let staged = StagedBatch::from_parts(gathered, workspace);
            self.sort.staged_bytes = staged.reserved_bytes();
            self.sort.batches.push(staged);
        }
        Ok(())
    }

    fn switch_to_spilled_mode(
        &mut self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        spill_gate: &SpillGate,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let _flush = spill_gate.write().unwrap();
        debug_assert!(
            self.sort.batches.is_empty() || spill_gate.workspace.lock().unwrap().is_some()
        );
        // Previously discarded rows already had at least K better rows. Dead rows
        // still present in retained batches can safely re-enter the external sort.
        self.heap = BinaryHeap::new();
        self.sort.reservation.release_all();
        let staged = std::mem::take(&mut self.sort.batches);
        self.sort.staged_bytes = 0;
        spill_gate.drain(|| {
            flush_staged_runs_or_split(schema, keys, staged, &mut self.sort.spilled_runs, ctx)
        })?;
        self.retained_rows = 0;
        self.full_sort = true;
        Ok(())
    }
}

fn gather_entries_into_batch(
    schema: &SchemaRef,
    batches: &[StagedBatch],
    entries: &[TopKEntry],
) -> Result<ExecBatch> {
    if entries.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() && batches.iter().all(|b| b.batch().weights.is_none()) {
        return Ok(ExecBatch::new(zero_col_record_batch(
            Arc::clone(schema),
            entries.len(),
        )?));
    }
    if batches.len() == 1 {
        let idx = UInt32Array::from(entries.iter().map(|e| e.row_idx).collect::<Vec<_>>());
        let taken = batches[0].batch().take(&idx)?;
        let rb = if taken.batch.schema_ref() == schema {
            taken.batch
        } else if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), taken.num_rows())?
        } else {
            RecordBatch::try_new(Arc::clone(schema), taken.batch.columns().to_vec())?
        };
        return ExecBatch::from_parts(rb, taken.weights, taken.ownership).compact_sparse_views();
    }
    // Copy only the survivors. Concatenating first would copy every dead row as well.
    let picks = entries
        .iter()
        .map(|entry| (entry.batch_idx as usize, entry.row_idx as usize))
        .collect::<Vec<_>>();
    let gather = |arrays: Vec<&dyn Array>| interleave(&arrays, &picks);
    let columns = (0..schema.fields().len())
        .map(|column| {
            gather(
                batches
                    .iter()
                    .map(|b| b.batch().batch.column(column).as_ref())
                    .collect(),
            )
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let rb = if columns.is_empty() {
        zero_col_record_batch(Arc::clone(schema), picks.len())?
    } else {
        RecordBatch::try_new(Arc::clone(schema), columns)?
    };
    let weights = if batches.iter().any(|b| b.batch().weights.is_some()) {
        Some(Int64Array::from_iter_values(picks.iter().map(
            |&(batch, row)| {
                let weights = batches[batch].batch().weights.as_ref();
                weights.map_or(1, |weights| weights.value(row))
            },
        )))
    } else {
        None
    };
    // `interleave` points views at the input payload, whose charge ends with `batches`.
    // Detach the survivors however dense they are.
    let rb = compact_owned_byte_view_record_batch(rb)?;
    match weights {
        Some(weights) => ExecBatch::with_weights(rb, weights),
        None => Ok(ExecBatch::new(rb)),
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
    order_families: Mutex<SpillKeyFamilies>,
    spill_gate: SpillGate,
    shared: Mutex<SortShared>,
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
            order_families: Mutex::new(SpillKeyFamilies::new(order_by.len())),
            order_by,
            limit,
            offset,
            heap_cap,
            spill_gate: SpillGate::default(),
            shared: Mutex::new(SortShared::new()),
            output,
        }
    }

    /// Switch using the workspace already held for retained rows, then hand the still
    /// untouched candidate batch to the normal sort path exactly once.
    fn consume_external(
        &self,
        batch: ExecBatch,
        local: &mut TopKLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let keys = self.keys();
        if !local.full_sort {
            if local.sort.batches.is_empty() {
                self.spill_gate.fund_or_relieve(
                    &mut local.sort,
                    &self.schema,
                    &keys,
                    &batch,
                    ctx,
                )?;
            }
            local.switch_to_spilled_mode(&self.schema, &keys, &self.spill_gate, ctx)?;
        }
        local
            .sort
            .consume(batch, &self.schema, &keys, &self.spill_gate, ctx)?;
        Ok(true)
    }

    fn keys(&self) -> SortRunKeys<'_> {
        SortRunKeys {
            partition_by: &[],
            order_by: &self.order_by,
            order_families: &self.order_families,
        }
    }
}

impl PipelineSink for TopKSink {
    type LocalState = TopKLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let full_sort = self
            .order_by
            .iter()
            .any(|spec| matches!(spec.expr.sort_key_type(ctx.params), SortKeyType::Unknown));
        Ok(TopKLocal::new(ctx.reserve_memory("topk_local"), full_sort))
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let _scope = crate::exec::spill::workspace::admission_scope("topk", "candidate");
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

        if local.full_sort {
            return self.consume_external(batch, local, ctx);
        }

        let stage = self.spill_gate.read().unwrap();
        let batch_idx = u32::try_from(local.sort.batches.len()).map_err(|_| {
            Error::SqlExec("top-k consume: staged batch count exceeds u32::MAX".into())
        })?;
        let mut key_memory = ctx.reserve_memory("topk_candidate_keys");
        let row_keys = match encode_order_keys(
            &batch.batch,
            &self.order_by,
            ctx.params,
            Some(&mut key_memory),
        ) {
            Ok(keys) => keys,
            Err(Error::MemoryLimitExceeded { .. }) => {
                drop(key_memory);
                drop(stage);
                return self.consume_external(batch, local, ctx);
            }
            Err(error) => return Err(error),
        };
        if local.heap.len() == self.heap_cap
            && let Some(worst) = local.heap.peek()
            && row_keys.iter().all(|key| key >= &worst.key)
        {
            return Ok(true);
        }
        drop(stage);
        let keys = self.keys();
        // Candidate scratch is admitted above and a losing batch retains nothing. From
        // here on fund the drain before taking ownership of the batch or growing the heap.
        if !self.spill_gate.fund(&self.schema, &keys, &batch, ctx)? {
            drop(row_keys);
            drop(key_memory);
            return self.consume_external(batch, local, ctx);
        }
        let stage = self.spill_gate.read().unwrap();
        let needed = self.heap_cap.min(local.heap.len().saturating_add(n));
        let old_capacity = local.heap.capacity();
        let grows_heap = needed > old_capacity;
        let heap_growth = if grows_heap {
            needed.saturating_mul(size_of::<TopKEntry>())
        } else {
            0
        };
        let (staged_batch, pressure) = match StagedBatch::prepare(
            batch,
            &local.sort.reservation,
            local.sort.staged_bytes,
            None,
        )? {
            PrepareStage::Ready {
                staged,
                pressure: stage_pressure,
            } => match local.sort.reservation.try_grow(heap_growth) {
                Ok(grow_pressure) => {
                    let pressure = if stage_pressure == MemoryPressure::ShouldSpill
                        || grow_pressure == MemoryPressure::ShouldSpill
                    {
                        MemoryPressure::ShouldSpill
                    } else {
                        MemoryPressure::Ok
                    };
                    (staged, pressure)
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    let restored = staged.into_charged_batch();
                    drop(row_keys);
                    drop(key_memory);
                    drop(stage);
                    return self.consume_external(restored, local, ctx);
                }
                Err(error) => return Err(error),
            },
            PrepareStage::NeedCapacity {
                batch: returned, ..
            } => {
                drop(row_keys);
                drop(key_memory);
                drop(stage);
                return self.consume_external(returned, local, ctx);
            }
        };
        if grows_heap {
            local.heap.reserve_exact(needed - local.heap.len());
            local
                .sort
                .reservation
                .shrink(old_capacity.saturating_mul(size_of::<TopKEntry>()));
        }
        for (row_idx, key) in (0..n_u32).zip(row_keys) {
            if local.heap.len() < self.heap_cap {
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
            } else if let Some(worst) = local.heap.peek()
                && key < worst.key
            {
                local.heap.pop();
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
            }
        }

        local.sort.staged_bytes = local
            .sort
            .staged_bytes
            .saturating_add(staged_batch.reserved_bytes());
        local.sort.batches.push(staged_batch);
        local.retained_rows = local.retained_rows.saturating_add(n);
        local.sort.reservation.absorb(&mut key_memory);
        local.sort.reservation.resize(local.heap_bytes())?;
        let est = local.estimated_bytes();
        let compact_threshold = self.heap_cap.saturating_mul(4).max(4096);
        let needs_spill = if local.retained_rows > compact_threshold
            || pressure == MemoryPressure::ShouldSpill
            || sort_workspace_exceeds_headroom(ctx, est)
        {
            match local.compact(&self.schema, ctx) {
                Ok(())
                    if !ctx.memory_manager().should_spill()
                        && !sort_workspace_exceeds_headroom(ctx, local.estimated_bytes()) =>
                {
                    false
                }
                Ok(()) | Err(Error::MemoryLimitExceeded { .. }) => true,
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        drop(stage);
        if needs_spill {
            local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
        }

        Ok(true)
    }

    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        local
            .sort
            .staged_bytes
            .saturating_add(local.sort.reservation.reserved())
    }

    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let released = self.relievable_bytes(local);
        if released > 0 {
            local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
        }
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.shared.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        match local.gather_survivors(&self.schema, ctx) {
            Ok(()) => {}
            Err(Error::MemoryLimitExceeded { .. }) => {
                local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
            }
            Err(error) => return Err(error),
        }
        let mut shared = self.shared.lock().unwrap();
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        shared.combine(
            local.sort,
            &self.schema,
            &self.keys(),
            &self.spill_gate,
            ctx,
        )
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut sh = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, SortShared::new())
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

        self.spill_gate
            .drain(|| sh.flush_if_needed(&self.schema, &self.keys(), ctx))?;
        if sh.spilled_runs.is_empty() {
            match prepare_ram_sort(
                &self.schema,
                &sh.staged,
                &self.order_by,
                self.offset,
                self.limit,
                ctx,
            ) {
                Ok(charged) => {
                    sh.clear();
                    self.spill_gate.release();
                    self.output.push_batches_checked(charged, ctx)?;
                    return self.output.seal_checked(ctx);
                }
                Err(Error::MemoryLimitExceeded { .. }) => self
                    .spill_gate
                    .drain(|| sh.flush(&self.schema, &self.keys(), ctx))?,
                Err(error) => return Err(error),
            }
        }
        self.spill_gate.release();
        if !sh.spilled_runs.is_empty() {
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
                        let mut eb =
                            super::pressure::read_block_with_relief(r, b, "topk_run_read", ctx)?;
                        let n = eb.num_rows();
                        if skipped + n <= self.offset {
                            skipped += n;
                            continue;
                        }
                        if skipped < self.offset {
                            let s = self.offset - skipped;
                            skipped = self.offset;
                            eb = eb.slice_owned(s, n - s).compact_sparse_views()?;
                        }
                        let rem = self.limit - taken;
                        if eb.num_rows() > rem {
                            eb = eb.slice_owned(0, rem).compact_sparse_views()?;
                        }
                        taken += eb.num_rows();
                        self.output.push_batch_checked(eb, ctx)?;
                    }
                }
                self.output.seal_checked(ctx)?;
                return Ok(());
            }
            let keys = self.keys();
            let dirs = keys.dirs();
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
            keys.validate_runs(&self.schema, &reduced, ctx)?;
            self.output.seal_sorted_merge(
                Arc::clone(&self.schema),
                reduced,
                self.offset,
                Some(self.limit),
            );
            return Ok(());
        }

        self.output.seal_checked(ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::pipeline::window::{VecWindowFunc, WindowSink};
    use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::binder::{
        WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind,
    };
    use crate::sql::expr::BoundExpr;
    use crate::types::DataType;

    fn late_dynamic_key() -> (SchemaRef, SortKeySpec, Vec<ExecBatch>) {
        let schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("use_int", DataType::Bool, false),
            ("int_key", DataType::Int64, false),
            ("float_key", DataType::Float64, true),
            ("pad", DataType::VarChar, false),
        ]);
        let batches: Vec<_> = (0..6)
            .map(|batch| {
                let len = if batch == 5 { 31 } else { 128 };
                let rows: Vec<_> = (0..len)
                    .map(|row| {
                        let id = (batch * 128 + row) as i64;
                        let use_int = batch < 4 || (batch == 5 && row % 2 == 0);
                        let int_key = if batch < 4 {
                            (1i64 << 53) + id % 9
                        } else {
                            -id
                        };
                        let float_key = match id % 9 {
                            0 => Value::Null,
                            1 => Value::Float64(-0.0),
                            2 => Value::Float64(0.0),
                            3 => Value::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
                            4 => Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001)),
                            5 => Value::Float64((1u64 << 53) as f64),
                            _ => Value::Float64((id % 9 - 4) as f64),
                        };
                        vec![
                            Value::Int64(id),
                            Value::Bool(use_int),
                            Value::Int64(int_key),
                            float_key,
                            Value::VarChar(format!("p{id:04}_{}", "x".repeat(800))),
                        ]
                    })
                    .collect();
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
            })
            .collect();
        let col = |index, name: &str, data_type| VecExpr::Column {
            index,
            name: name.into(),
            data_type,
        };
        let key = SortKeySpec {
            expr: VecExpr::Case {
                operand: None,
                when_then: vec![(
                    col(1, "use_int", DataType::Bool),
                    col(2, "int_key", DataType::Int64),
                )],
                else_expr: Some(Box::new(col(3, "float_key", DataType::Float64))),
            },
            asc: true,
            nulls_first: false,
        };
        assert!(matches!(
            key.expr.eval(&batches.last().unwrap().batch, &[]).unwrap(),
            ColumnarValue::Dynamic(_)
        ));
        (schema, key, batches)
    }

    fn execute_sort_fixture<S: PipelineSink>(
        sink: S,
        out: Arc<SpoolBuffer>,
        batches: &[ExecBatch],
        spill: bool,
    ) -> Vec<Vec<Value>> {
        let cfg = sort_fixture_config(spill);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let mut local = sink.init_local(&ctx).unwrap();
        let (tail, prefix) = batches.split_last().unwrap();
        for batch in prefix {
            assert!(sink.consume(batch.clone(), &mut local, &ctx).unwrap());
        }
        assert_eq!(stats.snapshot().bytes_spilled > 0, spill, "prefix spill");
        assert!(sink.consume(tail.clone(), &mut local, &ctx).unwrap());
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        drop(sink);
        let mut rows = Vec::new();
        let source = SpoolSource::new_ordered(out);
        let mut local = source.init_local(&ctx).unwrap();
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            batch.append_rows(&mut rows).unwrap();
        }
        drop(local);
        drop(source);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
        rows
    }

    fn sort_fixture_config(spill: bool) -> ExecutionConfig {
        ExecutionConfig {
            memory_limit_bytes: if spill { 384 * 1024 } else { 64 * 1024 * 1024 },
            spill_trigger_ratio: 0.7,
            target_batch_size: 24,
            worker_threads: 1,
            ..ExecutionConfig::default()
        }
    }

    /// A gather over several batches copies the survivors' payload only, keeps their order,
    /// nulls and weights, and leaves no view pointing into a staged batch.
    #[test]
    fn topk_gather_copies_only_the_surviving_rows() {
        use crate::exec::profile::measure;
        let schema = crate::exec::batch::arrow_schema_from_types(&[
            ("id", crate::types::DataType::Int64, true),
            ("pad", crate::types::DataType::VarChar, true),
        ]);
        let cfg = crate::exec::ExecutionConfig::default();
        let stats = crate::exec::AtomicExecutionStats::default();
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let pad = |batch: i64, row: i64| format!("{batch}-{row}-{}", "p".repeat(1_000));
        let batches: Vec<StagedBatch> = (0..4i64)
            .map(|b| {
                let rb = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter(
                            (0..50).map(|r| (r != 7).then_some(b * 100 + r)),
                        )),
                        Arc::new(StringViewArray::from_iter(
                            (0..50).map(|r| (r != 7).then(|| pad(b, r))),
                        )),
                    ],
                )
                .unwrap();
                let batch = if b == 2 {
                    ExecBatch::with_weights(rb, Int64Array::from_iter_values(1..=50)).unwrap()
                } else {
                    ExecBatch::new(rb)
                };
                let mut memory = ctx.reserve_memory("test_topk_batch");
                memory.try_grow(exec_batch_memory_bytes(&batch)).unwrap();
                StagedBatch::from_parts(batch, memory)
            })
            .collect();
        let picks = [(0u32, 3u32), (0, 7), (2, 0), (2, 49), (3, 12)];
        let entries: Vec<TopKEntry> = picks
            .iter()
            .map(|&(batch_idx, row_idx)| TopKEntry {
                key: Vec::new(),
                batch_idx,
                row_idx,
            })
            .collect();
        let (gathered, profile) = measure(false, || {
            gather_entries_into_batch(&schema, &batches, &entries).unwrap()
        });
        let payload: usize = [(0, 3), (2, 0), (2, 49), (3, 12)]
            .iter()
            .map(|&(b, r)| pad(b, r).len())
            .sum();
        assert_eq!(profile.bytes["view_detach"], payload);
        drop(batches);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        let mut rows = Vec::new();
        gathered.append_rows(&mut rows).unwrap();
        let expected: Vec<Vec<Value>> = picks
            .iter()
            .map(|&(b, r)| {
                if r == 7 {
                    return vec![Value::Null, Value::Null];
                }
                let (b, r) = (i64::from(b), i64::from(r));
                vec![Value::Int64(b * 100 + r), Value::VarChar(pad(b, r))]
            })
            .collect();
        assert_eq!(rows, expected);
        assert_eq!(gathered.weights.unwrap().values(), &[1, 1, 1, 50, 1]);
        let views = gathered
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>();
        let held: usize = views.unwrap().data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(held, payload);
    }

    #[test]
    fn external_sort_keeps_late_dynamic_numeric_rows() {
        let (schema, key, batches) = late_dynamic_key();
        let run = |spill| {
            let out = Arc::new(SpoolBuffer::new());
            let sink = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
            execute_sort_fixture(sink, out, &batches, spill)
                .into_iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>()
        };
        let expected = run(false);
        let actual = run(true);
        assert_eq!(actual.len(), 671);
        assert_eq!(actual, expected);
    }

    #[test]
    fn external_topk_keeps_late_dynamic_numeric_rows_and_applies_offset() {
        let (schema, key, batches) = late_dynamic_key();
        let out = Arc::new(SpoolBuffer::new());
        let full = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
        let expected = execute_sort_fixture(full, out, &batches, false);
        for spill in [false, true] {
            let out = Arc::new(SpoolBuffer::new());
            let sink = TopKSink::new(
                Arc::clone(&schema),
                vec![key.clone()],
                520,
                17,
                Arc::clone(&out),
            );
            let rows = execute_sort_fixture(sink, out, &batches, spill);
            assert_eq!(rows.len(), 520);
            for (row, want) in rows.iter().zip(&expected[17..537]) {
                assert_eq!(row[0], want[0]);
            }
        }
    }

    #[test]
    fn heterogeneous_timestamp_and_text_order_uses_sql_comparison_in_ram() {
        let (schema, mut key, batches) = late_dynamic_key();
        let VecExpr::Case {
            when_then,
            else_expr,
            ..
        } = &mut key.expr
        else {
            unreachable!();
        };
        when_then[0].1 = VecExpr::Literal(Value::Timestamp(1));
        *else_expr = Some(Box::new(VecExpr::Literal(Value::VarChar("0".into()))));

        let out = Arc::new(SpoolBuffer::new());
        let sort = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
        let expected = execute_sort_fixture(sort, out, &batches, false);
        assert_eq!(expected[0][0], Value::Int64(512));

        let out = Arc::new(SpoolBuffer::new());
        let topk = TopKSink::new(schema, vec![key], 8, 2, Arc::clone(&out));
        let actual = execute_sort_fixture(topk, out, &batches, false);
        assert_eq!(actual.len(), 8);
        for (row, want) in actual.iter().zip(&expected[2..10]) {
            assert_eq!(row[0], want[0]);
        }
    }

    fn late_text_sort_key() -> (SchemaRef, SortKeySpec, Vec<ExecBatch>) {
        let (schema, mut key, batches) = late_dynamic_key();
        let VecExpr::Case { else_expr, .. } = &mut key.expr else {
            unreachable!();
        };
        *else_expr = Some(Box::new(VecExpr::Literal(Value::VarChar("other".into()))));
        (schema, key, batches)
    }

    fn assert_incompatible_spilled_keys<S: PipelineSink>(sink: S, batches: &[ExecBatch]) {
        let cfg = sort_fixture_config(true);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let mut local = sink.init_local(&ctx).unwrap();
        for batch in &batches[..4] {
            assert!(sink.consume(batch.clone(), &mut local, &ctx).unwrap());
        }
        assert!(stats.snapshot().bytes_spilled > 0);
        // Compare unlike families from homogeneous input batches as they meet in the merge.
        assert!(sink.consume(batches[4].clone(), &mut local, &ctx).unwrap());
        sink.combine(local, &ctx).unwrap();
        let error = sink.finalize(&ctx).unwrap_err();
        assert!(matches!(error, Error::SqlExec(msg) if msg.contains("incompatible types")));
        drop(sink);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn external_sort_rejects_incompatible_families_across_homogeneous_runs() {
        let (schema, key, batches) = late_text_sort_key();
        let out = Arc::new(SpoolBuffer::new());
        assert_incompatible_spilled_keys(SortSink::new(schema, vec![key], out), &batches);
    }

    #[test]
    fn external_topk_validates_incompatible_families_beyond_the_limit() {
        let (schema, key, batches) = late_text_sort_key();
        let prefix = SortKeySpec {
            expr: VecExpr::Binary {
                left: Box::new(VecExpr::Column {
                    index: 0,
                    name: "id".into(),
                    data_type: DataType::Int64,
                }),
                op: crate::sql::expr::BinaryOp::Gt,
                right: Box::new(VecExpr::Literal(Value::Int64(500))),
            },
            asc: true,
            nulls_first: false,
        };
        let out = Arc::new(SpoolBuffer::new());
        assert_incompatible_spilled_keys(
            TopKSink::new(schema, vec![prefix, key], 1, 0, out),
            &batches,
        );
    }

    #[test]
    fn external_sort_and_topk_accept_different_families_under_distinct_prefixes() {
        let (schema, key, batches) = late_text_sort_key();
        let prefix = SortKeySpec {
            expr: VecExpr::Column {
                index: 1,
                name: "use_int".into(),
                data_type: DataType::Bool,
            },
            asc: true,
            nulls_first: false,
        };
        let order_by = vec![prefix, key];
        let run = |spill| {
            let out = Arc::new(SpoolBuffer::new());
            let sink = SortSink::new(Arc::clone(&schema), order_by.clone(), Arc::clone(&out));
            execute_sort_fixture(sink, out, &batches, spill)
                .into_iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>()
        };
        let expected = run(false);
        assert_eq!(run(true), expected);
        let out = Arc::new(SpoolBuffer::new());
        let sink = TopKSink::new(schema, order_by, 80, 5, Arc::clone(&out));
        let ids = execute_sort_fixture(sink, out, &batches, true)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>();
        assert_eq!(ids, expected[5..85]);
    }

    fn late_dynamic_window_ranks(
        partition_by: Vec<VecExpr>,
        (schema, key, batches): (SchemaRef, SortKeySpec, Vec<ExecBatch>),
    ) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
        let out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("use_int", DataType::Bool, false),
            ("int_key", DataType::Int64, false),
            ("float_key", DataType::Float64, true),
            ("pad", DataType::VarChar, false),
            ("rank", DataType::Int64, false),
            ("dense_rank", DataType::Int64, false),
        ]);
        let run = |spill| {
            let out = Arc::new(SpoolBuffer::new());
            let funcs =
                [WindowFuncKind::Rank, WindowFuncKind::DenseRank].map(|func| VecWindowFunc {
                    func,
                    args: Vec::new(),
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                });
            let sink = WindowSink::new(
                Arc::clone(&schema),
                Arc::clone(&out_schema),
                partition_by.clone(),
                vec![key.clone()],
                funcs.into(),
                Arc::clone(&out),
            );
            execute_sort_fixture(sink, out, &batches, spill)
                .into_iter()
                .map(|row| vec![row[0].clone(), row[5].clone(), row[6].clone()])
                .collect()
        };
        (run(false), run(true))
    }

    #[test]
    fn external_window_keeps_late_dynamic_numeric_rows_and_peer_ranks() {
        let (expected, actual) = late_dynamic_window_ranks(vec![], late_dynamic_key());
        assert_eq!(actual.len(), 671);
        assert_eq!(actual, expected);
    }

    #[test]
    fn external_window_preserves_dynamic_and_losslessly_widened_partitions() {
        let partition = |first, second| VecExpr::Case {
            operand: None,
            when_then: vec![(
                VecExpr::Column {
                    index: 1,
                    name: "use_int".into(),
                    data_type: DataType::Bool,
                },
                VecExpr::Literal(first),
            )],
            else_expr: Some(Box::new(VecExpr::Literal(second))),
        };
        let (ram, spill) = late_dynamic_window_ranks(
            vec![partition(Value::Int64(1), Value::Float64(1.0))],
            late_dynamic_key(),
        );
        assert_eq!(spill, ram);
        for id in [516, 670] {
            let row = spill.iter().find(|row| row[0] == Value::Int64(id)).unwrap();
            assert_eq!(row[1], Value::Int64(1), "partition rank for {id}");
        }

        let (unpartitioned, _) = late_dynamic_window_ranks(vec![], late_dynamic_key());
        let (ram, spill) = late_dynamic_window_ranks(
            vec![partition(Value::Int32(1), Value::Int64(1))],
            late_dynamic_key(),
        );
        assert_eq!(spill, ram);
        assert_eq!(spill, unpartitioned);
    }

    #[test]
    fn external_window_accepts_different_order_families_in_distinct_partitions() {
        let partition = VecExpr::Column {
            index: 1,
            name: "use_int".into(),
            data_type: DataType::Bool,
        };
        let (ram, spill) = late_dynamic_window_ranks(vec![partition], late_text_sort_key());
        assert_eq!(spill.len(), 671);
        assert_eq!(spill, ram);
    }

    #[test]
    fn numeric_sort_key_bytes_match_sql_comparison() {
        let values = [
            Value::Null,
            Value::Float32(f32::from_bits(0xff80_0001)),
            Value::Float32(f32::from_bits(0x7fc0_0001)),
            Value::Float64(f64::from_bits(0xfff0_0000_0100_0001)),
            Value::Float64(f64::from_bits(0x7ff8_0000_0100_0001)),
            Value::Float32(f32::NEG_INFINITY),
            Value::Float64(f64::INFINITY),
            Value::Float32(-0.0),
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float32(0.0),
            Value::Int32(0),
            Value::Int32(-1),
            Value::Float32(0.25),
            Value::Float64(-0.25),
            Value::Int64(i64::MIN),
            Value::Int64(i64::MIN + 1),
            Value::Float64(i64::MIN as f64),
            Value::Int64(i64::MAX),
            Value::UInt64(1u64 << 63),
            Value::Float64((1u64 << 63) as f64),
            Value::Int64((1i64 << 53) + 1),
            Value::UInt64(1u64 << 53),
            Value::Float64((1u64 << 53) as f64),
            Value::Float64(((1u64 << 53) + 2) as f64),
            Value::UInt64(u64::MAX - 1),
            Value::UInt64(u64::MAX),
            Value::Float64(u64::MAX as f64),
        ];
        let cv = ColumnarValue::Dynamic(values.to_vec());
        for asc in [true, false] {
            for nulls_first in [true, false] {
                let spec = SortKeySpec {
                    expr: VecExpr::Literal(Value::Null),
                    asc,
                    nulls_first,
                };
                let mut keys = empty_row_keys(values.len(), None).unwrap();
                append_order_column(&cv, &spec, SortKeyType::Numeric, &mut keys).unwrap();
                for (a, va) in values.iter().enumerate() {
                    for (b, vb) in values.iter().enumerate() {
                        assert_eq!(
                            keys[a].cmp(&keys[b]),
                            compare_sort_values(va, vb, asc, nulls_first).unwrap(),
                            "mismatch for {va:?} and {vb:?}"
                        );
                    }
                }
            }
        }
    }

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
        let local = TopKLocal::new(ctx.reserve_memory("test"), false);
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

        let sort_err = sort_batch_indices(&huge, &[], &[], None).unwrap_err();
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

    /// An unordered top-k replays spilled runs through `topk_run_read`, which no SQL plan
    /// reaches. Refuse the read at its first, second, middle and last block, with and without
    /// an OFFSET. Each run returns the same rows or a clean refusal.
    #[test]
    fn unordered_topk_replay_reads_are_exact_or_refused_cleanly() {
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_labelled};
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("pad", DataType::VarChar, false),
        ]);
        let cfg = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            worker_threads: 1,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        for (limit, offset) in [(900, 0), (700, 150)] {
            let run = || {
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let batches = (0..1_000i64)
                    .collect::<Vec<_>>()
                    .chunks(50)
                    .map(|ids| {
                        let rows: Vec<Vec<Value>> = ids
                            .iter()
                            .map(|id| vec![Value::Int64(*id), Value::VarChar("p".repeat(400))])
                            .collect();
                        ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                    })
                    .collect();
                let out = Arc::new(SpoolBuffer::new());
                let pipe = Pipeline::new(
                    "unordered_topk",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                        Arc::clone(&schema),
                        vec![],
                        limit,
                        offset,
                        Arc::clone(&out),
                    )),
                );
                let result = execute_pipeline(&pipe, &ctx).and_then(|()| {
                    let source = SpoolSource::new_ordered(Arc::clone(&out));
                    let mut local = source.init_local(&ctx)?;
                    let mut ids = Vec::new();
                    while let Some(batch) = source.next_batch(&mut local, &ctx)? {
                        let mut rows = Vec::new();
                        batch.append_rows(&mut rows)?;
                        ids.extend(rows.into_iter().map(|row| row[0].clone()));
                    }
                    Ok(ids)
                });
                drop((pipe, out));
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                result
            };
            let (expected, labels) = record_admission_labels(run);
            let expected = expected.unwrap();
            assert_eq!(expected.len(), limit);
            let reads = labels.iter().filter(|&&l| l == "topk_run_read").count();
            assert!(reads > 2, "{labels:?}");
            let mut positions = vec![0, 1, reads / 2, reads - 1];
            positions.dedup();
            for nth in positions {
                let (result, fired) = refuse_nth_labelled("topk_run_read", nth, run);
                assert!(fired, "read {nth}/{reads}");
                match result {
                    Ok(ids) => assert_eq!(ids, expected, "read {nth}"),
                    Err(Error::MemoryLimitExceeded { .. }) => {}
                    Err(error) => panic!("read {nth}: {error}"),
                }
            }
        }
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

    #[test]
    fn cancellation_wakes_sort_admission_waiting_for_a_charged_flush() {
        use crate::exec::pipeline::pressure;

        let config = ExecutionConfig {
            memory_limit_bytes: 4096,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let gate = SpillGate::default();
        let read = gate.read().unwrap();
        let pending = PendingChargedGuard::register(&gate, &ctx);
        drop(read);
        let mut charged = ctx.reserve_memory("pending_input");
        charged.try_grow(charged.available_bytes()).unwrap();
        std::thread::scope(|scope| {
            let worker = ctx.relief_registry().register(0);
            let ctx = &ctx;
            let gate = &gate;
            let request = scope.spawn(move || {
                let mut reserve = ctx.reserve_memory("sort_direct_flush");
                pressure::with_worker(Some(&worker), || {
                    assert!(matches!(
                        gate.admit_direct(&mut reserve, 1, ctx),
                        Err(Error::Cancelled)
                    ));
                });
            });
            ctx.relief_registry().wait_for_waiting_worker(0);
            ctx.cancel();
            request.join().unwrap();
            assert_eq!(gate.pending_charged.load(AtomicOrdering::Acquire), 1);
        });
        drop((pending, charged));
        assert_eq!(gate.pending_charged.load(AtomicOrdering::Acquire), 0);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn refused_candidate_key_column_allocates_nothing() {
        let config = ExecutionConfig {
            memory_limit_bytes: 4096,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let values = ColumnarValue::Scalar(Value::VarChar("x".repeat(128)));
        let mut keys = vec![Vec::new(); 2];
        let mut budget = ctx.reserve_memory("topk_candidate_keys");
        let mut competitor = ctx.memory_manager().reserve("competitor", None);
        competitor.try_grow(competitor.available_bytes()).unwrap();

        let allocations = crate::test_alloc::AllocScope::start();
        let result = prepare_key_column(&values, &mut keys, Some(&mut budget));
        let metrics = allocations.snapshot();
        drop(allocations);

        assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
        assert_eq!(metrics.alloc_count, 0, "{metrics:?}");
        assert!(keys.iter().all(Vec::is_empty));
        drop((competitor, budget));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn topk_spills_funded_input_once_when_candidates_or_combine_cannot_grow() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        // Each physical input owns enough payload to pay the index entries of its run
        // after the first drain. Keep the same competitor for the second funded drain.
        let payload = "overlap".repeat(256);
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            spill_trigger_ratio: 1.0,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let keys = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let batches: Vec<_> = [[5, 1, 4, 3, 1], [6, 2, 4, 0, 3]]
            .into_iter()
            .map(|ids| {
                let rows: Vec<_> = ids
                    .into_iter()
                    .map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())])
                    .collect();
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
            })
            .collect();

        for boundary in ["unfunded", "first", "later", "combine", "finalize", "ram"] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let sink = TopKSink::new(Arc::clone(&schema), keys.clone(), 5, 2, Arc::clone(&output));
            let mut local = sink.init_local(&ctx).unwrap();
            let mut held = ctx.memory_manager().reserve("topk_competitor", None);
            if boundary == "unfunded" {
                held.try_grow(held.available_bytes()).unwrap();
                assert!(matches!(
                    sink.consume(batches[0].clone(), &mut local, &ctx),
                    Err(Error::MemoryLimitExceeded { .. })
                ));
                assert!(local.heap.is_empty() && local.sort.batches.is_empty());
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                continue;
            }

            // The producer owns the batch charge before the competitor takes free memory.
            let charged = |batch: &ExecBatch| {
                let mut producer = ctx.reserve_memory("topk_producer");
                producer.try_grow(exec_batch_memory_bytes(batch)).unwrap();
                batch.clone().attach_reservation(producer)
            };
            let first = charged(&batches[0]);
            let later = charged(&batches[1]);
            assert!(
                sink.spill_gate
                    .fund(&schema, &sink.keys(), &first, &ctx)
                    .unwrap()
            );
            if boundary == "first" {
                held.try_grow(held.available_bytes()).unwrap();
                assert!(held.try_grow(1).is_err());
            }
            sink.consume(first, &mut local, &ctx).unwrap();
            if boundary == "later" {
                held.try_grow(held.available_bytes()).unwrap();
                assert!(held.try_grow(1).is_err());
            }
            sink.consume(later, &mut local, &ctx)
                .unwrap_or_else(|error| {
                    panic!(
                        "{boundary}: {error}; {:?}",
                        ctx.memory_manager().admission_trace()
                    )
                });
            if matches!(boundary, "first" | "later") {
                assert!(local.full_sort);
                held.release_all();
            }
            if boundary == "combine" {
                held.try_grow(held.available_bytes()).unwrap();
                assert!(held.try_grow(1).is_err());
            }
            sink.combine(local, &ctx).unwrap();
            held.release_all();
            if boundary == "finalize" {
                held.try_grow(held.available_bytes()).unwrap();
                assert!(held.try_grow(1).is_err());
            }
            // Finalize releases the candidate workspace on its way to sealing the lazy merge.
            sink.finalize(&ctx).unwrap();
            held.release_all();
            assert_eq!(output.is_spilled(), boundary != "ram", "{boundary}");
            let source = SpoolSource::new_ordered(output);
            let mut reader = source.init_local(&ctx).unwrap();
            let mut got = Vec::new();
            while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
                batch.append_rows(&mut got).unwrap();
            }
            assert_eq!(
                got,
                [1, 2, 3, 3, 4].map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())]),
                "{boundary}"
            );
            drop((reader, source, sink));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn topk_charges_owned_long_keys_for_retained_rows() {
        let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
        let rows: Vec<_> = (0..4)
            .map(|i| vec![Value::VarChar(format!("{i}{}", "x".repeat(4096)))])
            .collect();
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
        let retained_bytes = exec_batch_memory_bytes(&batch);
        let config = ExecutionConfig {
            memory_limit_bytes: 512 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let sink = TopKSink::new(
            schema,
            vec![SortKeySpec {
                expr: VecExpr::Column {
                    index: 0,
                    name: "k".into(),
                    data_type: DataType::VarChar,
                },
                asc: true,
                nulls_first: false,
            }],
            2,
            0,
            Arc::new(SpoolBuffer::new()),
        );
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(batch, &mut local, &ctx).unwrap();
        assert_eq!(local.heap.len(), 2);
        let key_bytes = local
            .heap
            .iter()
            .map(|entry| entry.key.capacity())
            .sum::<usize>();
        assert!(key_bytes >= 8192);
        let actual_retained_bytes = staged_total_bytes(&local.sort.batches);
        assert!(actual_retained_bytes <= retained_bytes);
        assert!(actual_retained_bytes >= 16_384);
        assert!(ctx.memory_manager().used_bytes() >= actual_retained_bytes + key_bytes);
        drop((local, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn sort_parallel_workers_flush_large_batches_under_tight_budget() {
        let schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("pad", DataType::VarChar, false),
        ]);
        let pad = "P".repeat(3_000);
        let batch_rows = 64usize;
        let num_batches = 12usize;
        let total_rows = batch_rows * num_batches;
        let mut batches = Vec::with_capacity(num_batches);
        for b in 0..num_batches {
            let mut rows = Vec::with_capacity(batch_rows);
            for i in 0..batch_rows {
                let idx = b * batch_rows + i;
                let id = ((idx * 37) % total_rows) as i64;
                rows.push(vec![
                    Value::Int64(id),
                    Value::VarChar(format!("{id:04}_{pad}")),
                ]);
            }
            // Right-size the builder's over-allocated buffers so each batch's real Arrow
            // footprint matches its logical size (strict direct-flush admission charges it).
            batches.push(
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                    .detach_fully()
                    .unwrap(),
            );
        }
        // Each batch is ~194 KiB (~76% of the 256 KiB cap), forcing concurrent worker spills.
        let one = exec_batch_memory_bytes(&batches[0]);
        assert!(one > 180 * 1024, "{one}");
        assert!(one < 200 * 1024, "{one}");

        let config = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            spill_trigger_ratio: 0.75,
            worker_threads: 4,
            target_batch_size: batch_rows,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let out = Arc::new(SpoolBuffer::new());
        let pipeline = Pipeline::new(
            "parallel_tight_sort",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                vec![SortKeySpec {
                    expr: VecExpr::Column {
                        index: 0,
                        name: "id".into(),
                        data_type: DataType::Int64,
                    },
                    asc: true,
                    nulls_first: false,
                }],
                Arc::clone(&out),
            )),
        );
        assert!(pipeline.effective_workers(&ctx) >= 2);
        if let Err(err) = execute_pipeline(&pipeline, &ctx) {
            let trace = ctx.memory_manager().admission_trace();
            panic!("{err:?}\n{:#?}", &trace[trace.len().saturating_sub(12)..]);
        }

        let source = SpoolSource::new_ordered(Arc::clone(&out));
        let mut src_local = source.init_local(&ctx).unwrap();
        let mut ids = Vec::with_capacity(total_rows);
        while let Some(batch) = source.next_batch(&mut src_local, &ctx).unwrap() {
            let col = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            ids.extend(col.values().iter().copied());
        }
        drop(src_local);
        drop(source);
        drop(out);
        drop(pipeline);

        assert_eq!(ids, (0..total_rows as i64).collect::<Vec<_>>());
        assert!(ctx.memory_manager().peak_bytes() <= config.memory_limit_bytes);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn sort_flush_retires_split_batches_before_flushing_remainder() {
        let schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("pad", DataType::VarChar, false),
        ]);
        let pad = "Q".repeat(2_000);
        let make_batch = |base: i64, rows: usize| {
            let data: Vec<_> = (0..rows)
                .map(|i| {
                    let id = base + (rows - 1 - i) as i64;
                    vec![Value::Int64(id), Value::VarChar(format!("{id:04}_{pad}"))]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&schema, &data).unwrap())
        };

        let config = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            spill_trigger_ratio: 0.75,
            worker_threads: 1,
            target_batch_size: 32,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let order_by = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };

        let batches: Vec<_> = (0..4).map(|i| make_batch(i * 16, 16)).collect();
        let one_batch = exec_batch_memory_bytes(&batches[0]);
        let template = ctx.reserve_memory("test_staged");
        let staged: Vec<StagedBatch> = batches
            .into_iter()
            .map(|b| StagedBatch::prepare_strict(b, &template).unwrap().0)
            .collect();
        // Leave enough room to flush a single batch, but not enough to concatenate two.
        let mut competing = ctx.reserve_memory("test_competing");
        let leave = one_batch.saturating_add(16 * 1024);
        let hold = ctx.memory_manager().available_bytes().saturating_sub(leave);
        competing.try_grow(hold).unwrap();

        let mut runs = Vec::new();
        flush_staged_runs_or_split(&schema, &keys, staged, &mut runs, &ctx).unwrap();
        assert!(runs.len() >= 2);
        let total_rows: u64 = runs.iter().map(|r| r.row_count()).sum();
        assert_eq!(total_rows, 64);

        drop(runs);
        drop(competing);
        drop(template);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    fn retained_staging_fixture(
        memory_limit_bytes: usize,
    ) -> (
        Vec<SortKeySpec>,
        SchemaRef,
        impl Fn(i64, usize) -> ExecBatch,
        ExecutionConfig,
    ) {
        let schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("pad", DataType::VarChar, false),
        ]);
        let pad = "R".repeat(2_000);
        let batch_schema = Arc::clone(&schema);
        let make_batch = move |base: i64, rows: usize| {
            let data: Vec<_> = (0..rows)
                .map(|i| {
                    let id = base + (rows - 1 - i) as i64;
                    vec![Value::Int64(id), Value::VarChar(format!("{id:04}_{pad}"))]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&batch_schema, &data).unwrap())
        };
        let order_by = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let config = ExecutionConfig {
            memory_limit_bytes,
            spill_trigger_ratio: 0.75,
            worker_threads: 1,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        (order_by, schema, make_batch, config)
    }

    #[test]
    fn sort_local_staging_releases_the_producer_charge_of_retained_input() {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let spill_gate = SpillGate::default();
        let mut local = SortLocal::new(ctx.reserve_memory("test_local"));

        for i in 0..4 {
            // A spilled spool block: its buffers keep the reader's charge alive.
            let batch = make_batch(i * 16, 16);
            let mut producer = ctx.reserve_memory("test_spool_read_block");
            producer.try_grow(exec_batch_memory_bytes(&batch)).unwrap();
            let retained =
                crate::exec::spill::run_file::retain_batch_reservation(batch, producer).unwrap();
            local
                .consume(retained, &schema, &keys, &spill_gate, &ctx)
                .unwrap();
        }
        assert_eq!(
            local.batches.len(),
            4,
            "the input must be staged, not spilled"
        );
        assert!(local.spilled_runs.is_empty());
        // Staged rows are charged once, by the sink.
        assert_eq!(local.staged_bytes, staged_total_bytes(&local.batches));
        // Besides the staged rows, only the gate's protected flush workspace is charged.
        assert_eq!(
            ctx.memory_manager().used_bytes(),
            local.staged_bytes + spill_gate.protected_bytes(),
            "staged batches must not keep their producer's charge alive"
        );
        drop(local);
        spill_gate.release();
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn sort_flush_retires_staged_originals_before_encoding_keys() {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(512 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };

        let template = ctx.reserve_memory("test_staged");
        let mut staged_batches = Vec::new();
        for i in 0..4 {
            let (s, _) = StagedBatch::prepare_strict(make_batch(i * 16, 16), &template).unwrap();
            staged_batches.push(s);
        }
        let staged_bytes = staged_total_bytes(&staged_batches);
        // Room for the concatenated copy plus a little slack, but not for the copy, the staged
        // originals and the encoded keys at once (the slack is what another worker's bounded
        // in-flight read would need).
        let mut competing = ctx.reserve_memory("test_competing");
        let leave = staged_bytes.saturating_add(4 * 1024);
        let hold = ctx.memory_manager().available_bytes().saturating_sub(leave);
        competing.try_grow(hold).unwrap();

        let mut runs = Vec::new();
        flush_staged_runs_or_split(&schema, &keys, staged_batches, &mut runs, &ctx).unwrap();
        assert_eq!(
            runs.len(),
            1,
            "the flush must fit in one run once the staged originals are retired"
        );
        assert_eq!(runs[0].row_count(), 64);

        drop(runs);
        drop(competing);
        drop(template);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn all_retaining_sinks_absorb_sole_owner_charged_batches_zero_copy_without_double_count() {
        use crate::exec::pipeline::agg::DistinctSink;
        use crate::exec::pipeline::join::{
            HashJoinBuildSink, HashJoinState, NestedLoopJoinBuildSink, NestedLoopJoinState,
        };
        use crate::exec::pipeline::spool::CteSpoolSink;
        use crate::exec::pipeline::window::WindowPartition;
        use arrow_array::StringViewArray;

        let payload_ptr = |batch: &ExecBatch| -> *const u8 {
            batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .data_buffers()[0]
                .as_ptr()
        };

        // 1. SortLocal: zero-copy absorption of sole-owner Charged batches AND zero-copy staging of
        //    uncharged PAX-like batches, with zero peak double-count.
        {
            let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let families = Mutex::new(SpillKeyFamilies::new(1));
            let keys = SortRunKeys {
                partition_by: &[],
                order_by: &order_by,
                order_families: &families,
            };
            let spill_gate = SpillGate::default();
            let mut local = SortLocal::new(ctx.reserve_memory("sort_local"));
            let mut ptrs = Vec::new();
            let mut total_bytes = 0usize;
            crate::exec::batch::reset_stage_detach_count();
            for i in 0..3 {
                let raw = make_batch(i * 16, 16).compact_sparse_views().unwrap();
                let b = exec_batch_memory_bytes(&raw);
                ptrs.push(payload_ptr(&raw));
                total_bytes += b;
                let input = if i < 2 {
                    let mut prod = ctx.reserve_memory("producer");
                    prod.try_grow(b).unwrap();
                    crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap()
                } else {
                    raw
                };
                local
                    .consume(input, &schema, &keys, &spill_gate, &ctx)
                    .unwrap();
            }
            assert_eq!(local.batches.len(), 3);
            // Independent of pointer identity: no batch copy was recorded on this thread.
            assert_eq!(crate::exec::batch::total_batch_copy_count(), 0);
            assert_eq!(crate::exec::batch::total_batch_copied_bytes(), 0);
            for (staged, expected_ptr) in local.batches.iter().zip(ptrs) {
                assert_eq!(
                    payload_ptr(staged.batch()),
                    expected_ptr,
                    "SortLocal must not copy sole-owner Charged or dense Uncharged batches"
                );
            }
            // The gate's flush workspace is funded once, before the first batch is retained.
            let workspace = spill_gate.protected_bytes();
            assert!(workspace > 0);
            assert_eq!(ctx.memory_manager().used_bytes(), total_bytes + workspace);
            assert_eq!(ctx.memory_manager().peak_bytes(), total_bytes + workspace);
            drop(local);
            spill_gate.release();
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 2. TopKSink: absorbs sole-owner Charged batch without double-counting.
        {
            let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let b = exec_batch_memory_bytes(&raw);
            let ptr = payload_ptr(&raw);
            let mut prod = ctx.reserve_memory("topk_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let sink = TopKSink::new(schema, order_by, 8, 0, Arc::new(SpoolBuffer::new()));
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(charged, &mut local, &ctx).unwrap();
            assert_eq!(payload_ptr(local.sort.batches[0].batch()), ptr);
            let workspace = sink.spill_gate.protected_bytes();
            assert!(workspace > 0);
            assert!(
                ctx.memory_manager().peak_bytes() < b + b / 2 + workspace,
                "TopK peak {} must not double-count input {b}",
                ctx.memory_manager().peak_bytes()
            );
            drop((local, sink));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 3. WindowPartition: absorbs sole-owner Charged batch with zero copy and zero double-count.
        {
            let (_, _, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let b = exec_batch_memory_bytes(&raw);
            // The partition funds its spill workspace before staging; the batch itself is
            // absorbed without a second charge.
            let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
                &raw,
                ctx.memory_manager().limit_bytes(),
            );
            let mut prod = ctx.reserve_memory("win_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let mut part = WindowPartition::new(&ctx);
            part.push(charged, &ctx).unwrap();
            assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
            assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
            drop(part);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 4. HashJoinBuildSink: absorbs sole-owner Charged batch without double-counting.
        {
            let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let workspace = crate::exec::pipeline::join::grace_write_bytes(
                &raw.batch,
                1,
                crate::exec::spill::choose_partition_count(
                    ctx.memory_manager().spill_trigger_bytes(),
                ),
            );
            let b = exec_batch_memory_bytes(&raw);
            let mut prod = ctx.reserve_memory("hj_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "id".into(),
                    data_type: DataType::Int64,
                }],
                vec![false],
            ));
            let sink = HashJoinBuildSink::new(state);
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(charged, &mut local, &ctx).unwrap();
            assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
            assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
            // Build batches are staged in the shared join state, which the sink owns.
            drop(local);
            drop(sink);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 5. NestedLoopJoinBuildSink: absorbs sole-owner Charged batch without double-counting.
        {
            let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
                &raw,
                ctx.memory_manager().limit_bytes(),
            );
            let b = exec_batch_memory_bytes(&raw);
            let mut prod = ctx.reserve_memory("nlj_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let state = Arc::new(NestedLoopJoinState::new(schema));
            let sink = NestedLoopJoinBuildSink::new(state);
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(charged, &mut local, &ctx).unwrap();
            assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
            assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
            drop((local, sink));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 6. CteSpoolSink: absorbs sole-owner Charged batch through consume + combine + finalize
        //    with zero double-counting.
        {
            let (_, _, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let b = exec_batch_memory_bytes(&raw);
            // The spool admits its write workspace before staging and releases it at seal.
            let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
                &raw,
                ctx.memory_manager().limit_bytes(),
            );
            let mut prod = ctx.reserve_memory("cte_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let buf = Arc::new(SpoolBuffer::new());
            let sink = CteSpoolSink::new(Arc::clone(&buf));
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(charged, &mut local, &ctx).unwrap();
            sink.combine(local, &ctx).unwrap();
            sink.finalize(&ctx).unwrap();
            assert_eq!(ctx.memory_manager().used_bytes(), b);
            assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
            drop(sink);
            drop(buf);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }

        // 7. DistinctSink: absorbs sole-owner Charged batch without double-counting.
        {
            let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let raw = make_batch(0, 16).compact_sparse_views().unwrap();
            let original = payload_ptr(&raw);
            let b = exec_batch_memory_bytes(&raw);
            let mut prod = ctx.reserve_memory("distinct_prod");
            prod.try_grow(b).unwrap();
            let charged =
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
            let sink = DistinctSink::new(schema, Arc::new(SpoolBuffer::new()));
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(charged, &mut local, &ctx).unwrap();
            // The input stays zero-copy while the separately admitted key plan is transient.
            assert!(local.retains_payload_at(original));
            drop(local);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }
    }

    /// A1.2.3 checkpoint: pause after the flush workspace is funded, let a competitor claim
    /// every free byte, then flush the staged batches. The protected workspace carries the
    /// flush through recursive splits; the same flush without it (withheld-reservation
    /// negative control) fails. Output order matches a RAM sort.
    #[test]
    /// A1.2 §4.1 items 3 and 5: a second drain under the same competitor finds a whole
    /// workspace; cancellation and an injected writer failure at the flush boundary publish no
    /// run, leave no spill file, restore the workspace and clean up to zero after owners drop.
    fn sort_flush_drains_twice_and_cleans_up_after_cancellation_or_writer_failure() {
        enum Case {
            SecondDrain,
            Cancelled,
            WriterFailure,
        }
        for case in [Case::SecondDrain, Case::Cancelled, Case::WriterFailure] {
            let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let spill_dir = std::env::temp_dir().join(format!(
                "fdb_sort_flush_fault_{}_{}",
                std::process::id(),
                matches!(case, Case::WriterFailure) as u8
            ));
            let _ = std::fs::remove_dir_all(&spill_dir);
            std::fs::create_dir_all(&spill_dir).unwrap();
            let spill =
                Arc::new(crate::exec::spill::SpillManager::open(spill_dir.clone(), false).unwrap());
            let ctx = ExecContext::for_test_with_spill(
                &[],
                &config,
                &stats,
                &cancelled,
                Arc::new(crate::exec::spill::MemoryManager::from_config(&config)),
                Arc::clone(&spill),
            );
            let families = Mutex::new(SpillKeyFamilies::new(1));
            let keys = SortRunKeys {
                partition_by: &[],
                order_by: &order_by,
                order_families: &families,
            };
            let spill_gate = SpillGate::default();
            let mut local = SortLocal::new(ctx.reserve_memory("test_local"));
            for i in 0..4 {
                local
                    .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                    .unwrap();
            }
            let mem = Arc::clone(ctx.memory_manager());
            let protected = spill_gate.protected_bytes();
            assert!(protected > 0);
            let mut competing = ctx.reserve_memory("test_competing");
            competing.try_grow(mem.available_bytes()).unwrap();
            assert!(
                competing.try_grow(1).is_err(),
                "one further byte must be refused"
            );
            match case {
                Case::SecondDrain => {
                    assert!(local.relieve(&schema, &keys, &spill_gate, &ctx).unwrap() > 0);
                    // Under full pressure the concat is refused and the flush splits.
                    let first_runs = local.spilled_runs.len();
                    assert!(first_runs >= 1 && local.batches.is_empty());
                    // The competitor takes the bytes the first drain released, too.
                    competing.try_grow(mem.available_bytes()).unwrap();
                    drop(competing);
                    for i in 4..8 {
                        local
                            .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                            .unwrap();
                    }
                    let mut competing = ctx.reserve_memory("test_competing_again");
                    competing.try_grow(mem.available_bytes()).unwrap();
                    assert!(spill_gate.protected_bytes() >= protected);
                    assert!(local.relieve(&schema, &keys, &spill_gate, &ctx).unwrap() > 0);
                    assert!(local.spilled_runs.len() > first_runs && local.batches.is_empty());
                    assert!(mem.peak_bytes() <= mem.limit_bytes());
                    drop(competing);
                    let mut ids = Vec::new();
                    for run in &local.spilled_runs {
                        for block in 0..run.block_count() {
                            let (batch, _) = run.read_block(block).unwrap();
                            let col = batch
                                .batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap();
                            ids.extend(col.values().iter().copied());
                        }
                    }
                    ids.sort_unstable();
                    assert_eq!(ids, (0..128).collect::<Vec<_>>(), "no loss or duplication");
                }
                Case::Cancelled => {
                    cancelled.store(true, AtomicOrdering::Release);
                    let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
                    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
                    assert!(local.spilled_runs.is_empty(), "no run is published");
                    assert_eq!(spill_gate.protected_bytes(), protected);
                    drop(competing);
                }
                Case::WriterFailure => {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o500))
                        .unwrap();
                    if std::fs::File::create(spill_dir.join("probe")).is_ok() {
                        // Running with privileges that bypass directory permissions.
                        std::fs::set_permissions(
                            &spill_dir,
                            std::fs::Permissions::from_mode(0o700),
                        )
                        .unwrap();
                        drop((local, competing));
                        continue;
                    }
                    let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
                    std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o700))
                        .unwrap();
                    assert!(matches!(result, Err(Error::Io(_))), "{result:?}");
                    assert!(local.spilled_runs.is_empty(), "no run is published");
                    assert_eq!(spill_gate.protected_bytes(), protected);
                    drop(competing);
                }
            }
            drop(local);
            spill_gate.release();
            assert_eq!(mem.used_bytes(), 0);
            assert_eq!(spill.active_file_count(), 0);
            let leftovers: Vec<_> = std::fs::read_dir(&spill_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name())
                .filter(|n| n.to_string_lossy().ends_with(".run"))
                .collect();
            assert!(leftovers.is_empty(), "{leftovers:?}");
            drop(spill);
            let _ = std::fs::remove_dir_all(&spill_dir);
        }
    }

    #[test]
    fn tiny_sorted_runs_bound_descriptors_before_final_merge() {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let mut runs = Vec::new();
        for i in 0..192 {
            flush_run_or_split(&schema, &keys, &[make_batch(i, 1)], &mut runs, &ctx).unwrap();
            assert!(runs.len() < 64);
            assert!(ctx.memory_manager().used_bytes() >= runs.len() * RUN_FIXED_BYTES);
        }
        assert_eq!(runs.iter().map(|r| r.row_count()).sum::<u64>(), 192);
        drop(runs);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    /// Bounding the live runs is optional. While a competitor refuses the merge, every run
    /// stays in place, and the next attempt after the release reduces them.
    #[test]
    fn a_refused_live_reduction_keeps_every_run_and_retries_later() {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let mut runs = Vec::new();
        let flush = |i: i64, runs: &mut Vec<_>| {
            flush_run_or_split(&schema, &keys, &[make_batch(i, 1)], runs, &ctx).unwrap();
        };
        while runs.len() < 63 {
            flush(runs.len() as i64, &mut runs);
        }
        let total = |runs: &[Arc<RunFileReader>]| runs.iter().map(|r| r.row_count()).sum::<u64>();
        // The 64th run is due for a merge. Take every free byte as the merge starts.
        let mem = Arc::clone(ctx.memory_manager());
        let mut last = Vec::new();
        assert!(
            flush_sorted_run(&schema, &keys, &[make_batch(63, 1)], &ctx)
                .map(|run| last.extend(run))
                .is_ok()
        );
        runs.append(&mut last);
        let mut competitor = mem.reserve("competitor", None);
        competitor.try_grow(mem.available_bytes()).unwrap();
        let files = ctx.spill_manager().active_file_count();
        reduce_live_runs(&schema, &keys, &mut runs, &ctx).unwrap();
        assert_eq!((runs.len(), total(&runs)), (64, 64));
        assert_eq!(ctx.spill_manager().active_file_count(), files);
        drop(competitor);
        for i in 64..80 {
            flush(i, &mut runs);
        }
        assert!(runs.len() <= 64, "{} runs after the release", runs.len());
        assert_eq!(total(&runs), 80);
        // Past four times the threshold the refusal surfaces, still without losing a run.
        let mut many: Vec<_> = runs.iter().cycle().take(256).cloned().collect();
        let mut competitor = mem.reserve("competitor", None);
        competitor.try_grow(mem.available_bytes()).unwrap();
        let result = reduce_live_runs(&schema, &keys, &mut many, &ctx);
        assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
        assert_eq!(many.len(), 256);
        drop((many, competitor, runs));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn sort_flush_completes_from_its_protected_workspace_when_memory_is_taken() {
        for protected in [true, false] {
            let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let families = Mutex::new(SpillKeyFamilies::new(1));
            let keys = SortRunKeys {
                partition_by: &[],
                order_by: &order_by,
                order_families: &families,
            };
            let spill_gate = SpillGate::default();
            let mut local = SortLocal::new(ctx.reserve_memory("test_local"));
            for i in 0..4 {
                local
                    .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                    .unwrap();
            }
            assert_eq!(local.batches.len(), 4);
            if !protected {
                spill_gate.release();
            }
            let mem = Arc::clone(ctx.memory_manager());
            let mut competing = ctx.reserve_memory("test_competing");
            competing.try_grow(mem.available_bytes()).unwrap();
            assert_eq!(mem.available_bytes(), 0);
            let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
            if !protected {
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "the control must need fresh scratch: {result:?}"
                );
                drop((local, competing));
                assert_eq!(mem.used_bytes(), 0);
                continue;
            }
            assert!(result.unwrap() > 0);
            assert!(local.batches.is_empty() && !local.spilled_runs.is_empty());
            assert!(mem.peak_bytes() <= mem.limit_bytes());
            assert!(mem.admission_outcome_count(AdmissionOutcome::Loaned) > 0);
            // The workspace is whole again once the flush returns its loans.
            assert!(spill_gate.protected_bytes() > 0);
            drop(competing);
            let mut ids = Vec::new();
            for run in &local.spilled_runs {
                for block in 0..run.block_count() {
                    let (batch, _) = run.read_block(block).unwrap();
                    let col = batch
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap();
                    ids.extend(col.values().iter().copied());
                }
            }
            ids.sort_unstable();
            assert_eq!(ids, (0..64).collect::<Vec<_>>());
            drop(local);
            spill_gate.release();
            assert_eq!(mem.used_bytes(), 0);
        }
    }

    /// Ownership of an input batch when it reaches a sort or top-k sink.
    #[derive(Clone, Copy, Debug)]
    enum Ownership {
        Fresh,
        Charged,
        Shared,
        Partial,
        Pinned,
        Sparse,
        Foreign,
    }

    const OWNERSHIPS: [Ownership; 7] = [
        Ownership::Fresh,
        Ownership::Charged,
        Ownership::Shared,
        Ownership::Partial,
        Ownership::Pinned,
        Ownership::Sparse,
        Ownership::Foreign,
    ];

    /// Give `rows` the requested ownership. A shared batch keeps its producer's clone in
    /// `kept`; a sparse batch is a slice of a charged batch with wider rows cut off.
    fn owned_sort_input(
        kind: Ownership,
        schema: &SchemaRef,
        rows: &[Vec<Value>],
        ctx: &ExecContext<'_>,
        foreign: &Arc<crate::exec::spill::MemoryManager>,
        kept: &mut Vec<ExecBatch>,
    ) -> ExecBatch {
        let batch = ExecBatch::new(rows_to_record_batch(schema, rows).unwrap());
        let producer = |mgr: &Arc<crate::exec::spill::MemoryManager>, batch: &ExecBatch| {
            let mut res = mgr.reserve("test_producer", None);
            res.try_grow(exec_batch_memory_bytes(batch)).unwrap();
            res
        };
        let local = ctx.memory_manager();
        match kind {
            Ownership::Fresh => batch,
            Ownership::Charged => {
                let res = producer(local, &batch);
                batch.attach_reservation(res)
            }
            Ownership::Shared => {
                let res = producer(local, &batch);
                let batch = batch.attach_reservation(res);
                kept.push(batch.clone());
                batch
            }
            Ownership::Partial => {
                let res = Arc::new(producer(local, &batch));
                batch.attach_shared_reservation(res, true)
            }
            Ownership::Pinned => {
                let res = Arc::new(producer(local, &batch));
                batch.into_pinned_external(res)
            }
            Ownership::Sparse => {
                let mut wide = rows.to_vec();
                wide.extend((0..8).map(|extra| {
                    vec![
                        Value::Int64(1_000 + extra),
                        Value::VarChar("w".repeat(3_000)),
                    ]
                }));
                let wide = ExecBatch::new(rows_to_record_batch(schema, &wide).unwrap());
                let res = producer(local, &wide);
                wide.attach_reservation(res).slice(0, rows.len())
            }
            Ownership::Foreign => {
                let res = producer(foreign, &batch);
                batch.attach_reservation(res)
            }
        }
    }

    type SortInput<'a> = Box<dyn FnOnce() -> ExecBatch + 'a>;

    /// Drive `sink` through consume, combine and finalize. `inputs` lists `(worker, input)` in
    /// consume order; each input closure runs just before its batch is consumed. At `boundary`
    /// a competitor claims every free byte (and one more byte is refused) until the next
    /// transfer: before the first batch (after funding it), before a later batch, before
    /// combine or before finalize; `ram` adds no competitor.
    fn drive_sort_sink<S: PipelineSink>(
        sink: &S,
        fund: &dyn Fn(&ExecBatch) -> bool,
        output: Arc<SpoolBuffer>,
        inputs: Vec<(usize, SortInput<'_>)>,
        workers: usize,
        boundary: &str,
        ctx: &ExecContext<'_>,
    ) -> std::result::Result<Vec<Vec<Value>>, String> {
        let refused = |step: &str, error: Error| {
            let trace = ctx.memory_manager().admission_trace();
            let terminal = trace
                .iter()
                .rev()
                .find(|event| event.outcome == AdmissionOutcome::Terminal)
                .map(|event| (event.label, event.cause));
            format!("{step}: {error}; terminal {terminal:?}")
        };
        let mut locals: Vec<_> = (0..workers)
            .map(|_| sink.init_local(ctx).unwrap())
            .collect();
        let mut held = ctx.memory_manager().reserve("test_competitor", None);
        let claim = |held: &mut MemoryReservation| {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(held.try_grow(1).is_err());
        };
        for (position, (worker, input)) in inputs.into_iter().enumerate() {
            let batch = input();
            if position == 0 && boundary == "first" {
                assert!(fund(&batch));
                claim(&mut held);
            }
            if position == 1 && boundary == "later" {
                claim(&mut held);
            }
            sink.consume(batch, &mut locals[worker], ctx)
                .map_err(|error| refused(&format!("consume {position}"), error))?;
        }
        held.release_all();
        if boundary == "combine" {
            claim(&mut held);
        }
        for local in locals {
            sink.combine(local, ctx)
                .map_err(|error| refused("combine", error))?;
        }
        held.release_all();
        if boundary == "finalize" {
            claim(&mut held);
        }
        sink.finalize(ctx)
            .map_err(|error| refused("finalize", error))?;
        held.release_all();
        let source = SpoolSource::new_ordered(output);
        let mut reader = source.init_local(ctx).unwrap();
        let mut got = Vec::new();
        while let Some(batch) = source.next_batch(&mut reader, ctx).unwrap() {
            batch.append_rows(&mut got).unwrap();
        }
        Ok(got)
    }

    /// The SQL contract for `ORDER BY k` with `OFFSET`/`LIMIT` over tied keys: the key sequence
    /// equals the reference, and the rows are input rows (payloads still paired with their key)
    /// with no row repeated more often than in the input. A full sort returns every input row.
    fn assert_valid_sorted_window(
        got: &[Vec<Value>],
        input: &[Vec<Value>],
        offset: usize,
        limit: Option<usize>,
        context: &str,
    ) {
        let key = |row: &Vec<Value>| match row[0] {
            Value::Int64(key) => key,
            _ => unreachable!(),
        };
        let mut sorted = input.to_vec();
        sorted.sort_by_key(key);
        let end = limit.map_or(sorted.len(), |limit| (offset + limit).min(sorted.len()));
        let expected: Vec<i64> = sorted[offset.min(end)..end].iter().map(key).collect();
        assert_eq!(
            got.iter().map(key).collect::<Vec<_>>(),
            expected,
            "{context}"
        );
        let mut available: Vec<String> = input.iter().map(|row| format!("{row:?}")).collect();
        for row in got {
            let row = format!("{row:?}");
            let found = available
                .iter()
                .position(|candidate| *candidate == row)
                .unwrap_or_else(|| panic!("{context}: {row} is not an unused input row"));
            available.swap_remove(found);
        }
    }

    /// A1.3.2 matrix: every input ownership reaches a sort and a top-k sink at every transfer,
    /// with one or two workers. The kinds are fresh, sole-owner charged, shared (the producer
    /// keeps a clone), partial (a derived slice of a shared charge), pinned, sparse and charged
    /// to a foreign manager. A competitor claims every byte at each boundary as in
    /// `topk_spills_funded_input_once_when_candidates_or_combine_cannot_grow`. Output is the
    /// exact sorted window, except where the transfer must admit bytes the query cannot provide,
    /// which ends in a `HardLimit` refusal. Every charge returns to zero on both managers, and
    /// no file remains.
    #[test]
    fn sort_and_topk_accept_every_input_ownership_at_every_transfer() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        let keys = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            spill_trigger_ratio: 1.0,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let pad = "overlap".repeat(256);
        let rows: Vec<Vec<Vec<Value>>> = [[5, 1, 4, 3, 1], [6, 2, 4, 0, 3]]
            .into_iter()
            .enumerate()
            .map(|(batch, ids)| {
                ids.into_iter()
                    .enumerate()
                    .map(|(row, id)| {
                        vec![
                            Value::Int64(id),
                            Value::VarChar(format!("{batch}.{row}.{pad}")),
                        ]
                    })
                    .collect()
            })
            .collect();
        let input: Vec<Vec<Value>> = rows.concat();
        let mut cases = 0;
        let mut failures = Vec::new();
        for topk in [false, true] {
            for kind in OWNERSHIPS {
                for boundary in ["ram", "first", "later", "combine", "finalize"] {
                    for workers in [1, 2] {
                        let context = format!("topk={topk} {kind:?} {boundary} workers={workers}");
                        let stats = AtomicExecutionStats::default();
                        let cancelled = AtomicBool::new(false);
                        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                        let foreign =
                            Arc::new(crate::exec::spill::MemoryManager::new(1024 * 1024, 0.75));
                        let output = Arc::new(SpoolBuffer::new());
                        // Producers charge their batches before any competitor arrives.
                        let mut kept = Vec::new();
                        let inputs: Vec<(usize, SortInput<'_>)> = rows
                            .iter()
                            .enumerate()
                            .map(|(index, rows)| {
                                let batch = owned_sort_input(
                                    kind, &schema, rows, &ctx, &foreign, &mut kept,
                                );
                                let input: SortInput<'_> = Box::new(move || batch);
                                (index % workers, input)
                            })
                            .collect();
                        let got = if topk {
                            let sink = TopKSink::new(
                                Arc::clone(&schema),
                                keys.clone(),
                                5,
                                2,
                                Arc::clone(&output),
                            );
                            let fund = |batch: &ExecBatch| {
                                sink.spill_gate
                                    .fund(&schema, &sink.keys(), batch, &ctx)
                                    .unwrap()
                            };
                            drive_sort_sink(&sink, &fund, output, inputs, workers, boundary, &ctx)
                        } else {
                            let sink = SortSink::new(
                                Arc::clone(&schema),
                                keys.clone(),
                                Arc::clone(&output),
                            );
                            let fund = |batch: &ExecBatch| {
                                sink.spill_gate
                                    .fund(&schema, &sink.keys(), batch, &ctx)
                                    .unwrap()
                            };
                            drive_sort_sink(&sink, &fund, output, inputs, workers, boundary, &ctx)
                        };
                        let limit = topk.then_some(5);
                        let offset = if topk { 2 } else { 0 };
                        // A competitor (another query) that never releases makes a transfer fail
                        // only when it must admit bytes nothing of this query can provide: an
                        // uncharged input is charged in full before it is retained or flushed
                        // (`F-005`), and after the first funded flush has spent the workspace on
                        // its run index, input whose charge belongs to someone else cannot pay for
                        // the next run.
                        let hard_limit = matches!(
                            (kind, boundary),
                            (Ownership::Fresh, "first" | "later")
                                | (Ownership::Shared | Ownership::Foreign, "first")
                        );
                        match got {
                            Ok(got) if !hard_limit => {
                                assert_valid_sorted_window(&got, &input, offset, limit, &context)
                            }
                            Err(error)
                                if hard_limit
                                    && error.contains("execution memory limit exceeded")
                                    && error.contains("HardLimit") => {}
                            Ok(_) => failures.push(format!("{context}: expected the hard limit")),
                            Err(error) => failures.push(format!("{context}: {error}")),
                        }
                        drop(kept);
                        assert_eq!(ctx.memory_manager().used_bytes(), 0, "{context}");
                        assert_eq!(foreign.used_bytes(), 0, "{context}");
                        assert_eq!(ctx.spill_manager().active_file_count(), 0, "{context}");
                        cases += 1;
                    }
                }
            }
        }
        assert_eq!(cases, 2 * 7 * 5 * 2);
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// A1.3.2 ties under changed worker order. Four batches over a five-key domain give every
    /// key many rows with distinct payloads. Each of the 24 batch orders is consumed by one, two
    /// or four workers, in memory and spilled, by a full sort and by top-k windows whose `OFFSET`
    /// and `LIMIT` cut through tie groups. Which tied rows survive may change with the order;
    /// each result has the reference key sequence, and every row is an unused input row with
    /// its own payload.
    #[test]
    fn sort_and_topk_tie_payloads_are_valid_under_every_worker_order() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        let keys = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let pad = "t".repeat(700);
        let batches: Vec<Vec<Vec<Value>>> = (0..4)
            .map(|batch| {
                (0..8)
                    .map(|row| {
                        vec![
                            Value::Int64((batch * 3 + row * 7) % 5),
                            Value::VarChar(format!("{batch}.{row}.{pad}")),
                        ]
                    })
                    .collect()
            })
            .collect();
        let input: Vec<Vec<Value>> = batches.concat();
        // The check accepts a valid order and rejects a payload moved to another key or a
        // repeated row.
        let mut valid = input.clone();
        valid.sort_by_key(|row| format!("{:?}", row[0]));
        assert_valid_sorted_window(&valid, &input, 0, None, "valid");
        let mut moved = valid.clone();
        let last = moved.len() - 1;
        let payload = moved[0][1].clone();
        moved[0][1] = moved[last][1].clone();
        moved[last][1] = payload;
        let mut repeated = valid.clone();
        repeated[1] = repeated[0].clone();
        for corrupt in [moved, repeated] {
            assert!(
                std::panic::catch_unwind(|| {
                    assert_valid_sorted_window(&corrupt, &input, 0, None, "corrupt")
                })
                .is_err()
            );
        }
        let mut orders = vec![vec![0usize, 1, 2, 3]];
        // Every permutation of the four batches (Heap's algorithm).
        let mut order = orders[0].clone();
        let mut counters = [0usize; 4];
        let mut i = 1;
        while i < 4 {
            if counters[i] < i {
                let swap = if i % 2 == 0 { 0 } else { counters[i] };
                order.swap(swap, i);
                orders.push(order.clone());
                counters[i] += 1;
                i = 1;
            } else {
                counters[i] = 0;
                i += 1;
            }
        }
        assert_eq!(orders.len(), 24);
        let windows: [(usize, Option<usize>); 3] = [(0, None), (3, Some(7)), (13, Some(1))];
        let mut runs = 0;
        for spill in [false, true] {
            let config = ExecutionConfig {
                memory_limit_bytes: if spill { 40 * 1024 } else { 16 * 1024 * 1024 },
                spill_trigger_ratio: 0.75,
                target_batch_size: 8,
                ..ExecutionConfig::default()
            };
            for (offset, limit) in windows {
                for workers in [1, 2, 4] {
                    for order in &orders {
                        let context =
                            format!("spill={spill} window={offset}+{limit:?} {workers} {order:?}");
                        let stats = AtomicExecutionStats::default();
                        let cancelled = AtomicBool::new(false);
                        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                        let foreign = Arc::new(crate::exec::spill::MemoryManager::new(1024, 0.75));
                        let output = Arc::new(SpoolBuffer::new());
                        let inputs: Vec<(usize, SortInput<'_>)> = order
                            .iter()
                            .enumerate()
                            .map(|(position, &batch)| {
                                let (schema, ctx, foreign) = (&schema, &ctx, &foreign);
                                let rows = &batches[batch];
                                let input: SortInput<'_> = Box::new(move || {
                                    owned_sort_input(
                                        Ownership::Charged,
                                        schema,
                                        rows,
                                        ctx,
                                        foreign,
                                        &mut Vec::new(),
                                    )
                                });
                                (position % workers, input)
                            })
                            .collect();
                        let got = match limit {
                            Some(limit) => {
                                let sink = TopKSink::new(
                                    Arc::clone(&schema),
                                    keys.clone(),
                                    limit,
                                    offset,
                                    Arc::clone(&output),
                                );
                                drive_sort_sink(
                                    &sink,
                                    &|_| true,
                                    output,
                                    inputs,
                                    workers,
                                    "ram",
                                    &ctx,
                                )
                            }
                            None => {
                                let sink = SortSink::new(
                                    Arc::clone(&schema),
                                    keys.clone(),
                                    Arc::clone(&output),
                                );
                                drive_sort_sink(
                                    &sink,
                                    &|_| true,
                                    output,
                                    inputs,
                                    workers,
                                    "ram",
                                    &ctx,
                                )
                            }
                        }
                        .unwrap_or_else(|error| panic!("{context}: {error}"));
                        assert_valid_sorted_window(&got, &input, offset, limit, &context);
                        // Top-k may fall back to a spilled full sort under the small limit.
                        let spilled = stats.snapshot().bytes_spilled > 0;
                        assert!(spill || !spilled, "{context}");
                        assert!(spilled || !spill || limit.is_some(), "{context}");
                        assert_eq!(ctx.memory_manager().used_bytes(), 0, "{context}");
                        assert_eq!(ctx.spill_manager().active_file_count(), 0, "{context}");
                        runs += 1;
                    }
                }
            }
        }
        assert_eq!(runs, 2 * 3 * 3 * 24);
    }

    /// A1.3.1: the sort write gate held through long physical I/O. Worker A spills its staged
    /// batches under the gate and stalls inside its first block write. Worker B, refused by a
    /// competitor, posts a relief request; worker C holds staged batches, and its relief needs
    /// the gate. The gate stays held for the whole stall, and B is not answered during it. Once
    /// A's write completes, C flushes and releases, B is admitted, and the sort output is
    /// exact. In the cancelled variant, cancellation during the stall wakes B with
    /// `Cancelled` before A's write resumes, and nothing remains.
    #[test]
    fn sort_gate_held_through_long_physical_io_keeps_relief_and_cancellation_live() {
        use std::sync::mpsc;

        use crate::exec::pipeline::pressure::{request_relief, with_relief, with_worker};
        use crate::exec::spill::run_file::pause_run_writes;

        let schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("pad", DataType::VarChar, false),
        ]);
        let keys = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        let pad = "g".repeat(1024);
        let rows = |first: i64| -> Vec<Vec<Value>> {
            (first..first + 16)
                .map(|id| {
                    vec![
                        Value::Int64((id * 37) % 64),
                        Value::VarChar(format!("{id}{pad}")),
                    ]
                })
                .collect()
        };
        for cancel in [false, true] {
            let config = ExecutionConfig {
                memory_limit_bytes: 1024 * 1024,
                spill_trigger_ratio: 0.75,
                worker_threads: 3,
                target_batch_size: 16,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let manager = Arc::clone(ctx.memory_manager());
            let output = Arc::new(SpoolBuffer::new());
            let sink = SortSink::new(Arc::clone(&schema), keys.clone(), Arc::clone(&output));
            let mut input = Vec::new();
            let mut stage = |first: i64| {
                let mut local = sink.init_local(&ctx).unwrap();
                for first in [first, first + 16] {
                    let rows = rows(first);
                    let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
                    sink.consume(batch, &mut local, &ctx).unwrap();
                    input.extend(rows);
                }
                assert!(local.spilled_runs.is_empty());
                local
            };
            let (local_a, local_c) = (stage(0), stage(32));
            let (staged_a, staged_c) = (
                sink.relievable_bytes(&local_a),
                sink.relievable_bytes(&local_c),
            );
            assert!(staged_a > 0 && staged_c > 0);
            let mut competitor = ctx.reserve_memory("test_competitor");
            competitor.try_grow(manager.available_bytes()).unwrap();
            assert!(competitor.try_grow(1).is_err());
            // B fits only after both A's and C's staged batches are on disk.
            let wanted = staged_a + staged_c / 2;

            // Every worker is registered before any request can be posted.
            let registry = ctx.relief_registry();
            let (worker_a, worker_b, worker_c) = (
                registry.register(0),
                registry.register(1),
                registry.register(2),
            );
            worker_a.publish(staged_a);
            worker_c.publish(staged_c);
            let (paused_tx, paused) = mpsc::channel::<()>();
            let (resume, resume_rx) = mpsc::channel::<()>();
            let resume_rx = Arc::new(Mutex::new(resume_rx));
            let paused_tx = Mutex::new(paused_tx);
            let entered = AtomicBool::new(false);
            let b_done = AtomicBool::new(false);
            let (local_a, local_c, admitted) = std::thread::scope(|scope| {
                let (sink, ctx, entered, b_done) = (&sink, &ctx, &entered, &b_done);
                let a = scope.spawn(move || {
                    let worker = worker_a;
                    let mut local = local_a;
                    let stalled = Arc::new(AtomicBool::new(false));
                    let pause = {
                        let paused_tx = paused_tx.lock().unwrap().clone();
                        let resume_rx = Arc::clone(&resume_rx);
                        move || {
                            if !stalled.swap(true, AtomicOrdering::AcqRel) {
                                paused_tx.send(()).unwrap();
                                resume_rx.lock().unwrap().recv().unwrap();
                            }
                        }
                    };
                    let released = with_worker(Some(&worker), || {
                        pause_run_writes(pause, || sink.relieve_pressure(&mut local, ctx))
                    });
                    worker.publish(sink.relievable_bytes(&local));
                    // A answers the request after its flush, as `run_worker` does after consume.
                    let nothing = || Ok(0);
                    with_worker(Some(&worker), || {
                        with_relief(&nothing, || worker.acknowledge(ctx))
                    })
                    .unwrap_or_else(|error| assert!(cancel, "{error}"));
                    (local, released)
                });
                paused.recv().unwrap();
                // A holds the gate for the whole stalled write.
                assert!(sink.spill_gate.lock.try_write().is_err());
                let c = scope.spawn(move || {
                    let worker = worker_c;
                    let local = std::cell::RefCell::new(local_c);
                    let relief = || {
                        let mut local = local.borrow_mut();
                        let released = sink.relieve_pressure(&mut local, ctx)?;
                        worker.publish(sink.relievable_bytes(&local));
                        Ok(released)
                    };
                    registry.wait_for_posted_request();
                    entered.store(true, AtomicOrdering::Release);
                    let acknowledged = with_worker(Some(&worker), || {
                        with_relief(&relief, || worker.acknowledge(ctx))
                    });
                    drop(worker);
                    (local.into_inner(), acknowledged)
                });
                let b_thread = scope.spawn(move || {
                    let worker = worker_b;
                    let mut reservation = ctx.reserve_memory("test_requester");
                    let nothing = || Ok(0);
                    let admitted = with_worker(Some(&worker), || {
                        with_relief(&nothing, || request_relief(&mut reservation, wanted, ctx))
                    })
                    .map(|()| reservation.reserved());
                    b_done.store(true, AtomicOrdering::Release);
                    (admitted, reservation)
                });
                registry.wait_for_posted_request();
                while !entered.load(AtomicOrdering::Acquire) {
                    std::thread::yield_now();
                }
                assert!(sink.spill_gate.lock.try_write().is_err());
                assert!(!b_done.load(AtomicOrdering::Acquire));
                let b = if cancel {
                    // Cancellation reaches the requester while A's write is still stalled.
                    ctx.cancel();
                    let b = b_thread.join().unwrap();
                    assert!(sink.spill_gate.lock.try_write().is_err());
                    Ok(b)
                } else {
                    Err(b_thread)
                };
                resume.send(()).unwrap();
                let (local_a, released_a) = a.join().unwrap();
                let (local_c, acknowledged) = c.join().unwrap();
                if cancel {
                    // The resumed flush and C's relief observe the cancellation.
                    assert!(matches!(released_a, Ok(_) | Err(Error::Cancelled)));
                    assert!(matches!(acknowledged, Ok(()) | Err(Error::Cancelled)));
                } else {
                    assert_eq!(released_a.unwrap(), staged_a);
                    acknowledged.unwrap();
                }
                let (admitted, reservation) = b.unwrap_or_else(|thread| thread.join().unwrap());
                drop(reservation);
                (local_a, local_c, admitted)
            });
            if cancel {
                assert!(matches!(admitted, Err(Error::Cancelled)), "{admitted:?}");
                drop((local_a, local_c));
            } else {
                // C released its staged batches on B's request, after A's stalled write. B
                // was admitted once that release arrived, whether or not A had answered yet.
                assert_eq!(sink.relievable_bytes(&local_c), 0);
                assert_eq!(admitted.unwrap(), wanted);
                let trace = manager.admission_trace();
                assert!(trace.iter().any(|event| event.label == "worker_relief"
                    && event.requested == staged_c
                    && event.outcome == AdmissionOutcome::FallbackSucceeded));
                assert!(trace.iter().any(|event| event.label == "test_requester"
                    && event.outcome == AdmissionOutcome::FallbackSucceeded
                    && event.relief_acknowledged >= 1));
                drop(competitor);
                sink.combine(local_a, &ctx).unwrap();
                sink.combine(local_c, &ctx).unwrap();
                sink.finalize(&ctx).unwrap();
                let source = SpoolSource::new(Arc::clone(&output));
                let mut local = source.init_local(&ctx).unwrap();
                let mut got = Vec::new();
                while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                    batch.append_rows(&mut got).unwrap();
                }
                drop(local);
                drop(source);
                assert_valid_sorted_window(&got, &input, 0, None, "gate");
                assert!(stats.snapshot().bytes_spilled > 0);
                drop(sink);
                drop(output);
                assert_eq!(manager.used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                continue;
            }
            drop(competitor);
            drop(sink);
            drop(output);
            assert_eq!(manager.used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }
}
