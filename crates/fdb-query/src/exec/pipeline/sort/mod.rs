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

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, compact_owned_byte_view_record_batch,
    zero_col_record_batch,
};
use crate::exec::block::EncodedKeys;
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
    match ty {
        ty if is_numeric(ty) => DataType::Int64,
        DataType::List { elem, depth } if elem.is_numeric() => DataType::List {
            elem: crate::types::ScalarType::Int64,
            depth,
        },
        ty => ty,
    }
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
            order_family(ty).encode(key);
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
                        ty.encode(key);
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
    pub(crate) tie_rows: bool,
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
        if self.tie_rows {
            let bytes = crate::exec::spill::record_batch_memory_bytes(batch)
                .saturating_mul(3)
                .saturating_add(batch.num_rows() * 48);
            memory.try_grow(bytes)?;
            for (key, tie) in keys
                .iter_mut()
                .zip(crate::index::key::encode_row_key_columns(batch)?)
            {
                key.extend(tie);
            }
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
            tie_rows: false,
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

mod flush;
pub(crate) use flush::*;
mod topk;
pub use topk::*;
#[cfg(test)]
mod tests;
