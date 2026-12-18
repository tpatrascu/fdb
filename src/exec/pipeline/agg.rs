//! Vectorized `HashAggregateSink` (columnar SoA accumulators, ungrouped fast path, parallel
//! thread-local pre-aggregation + `combine`) and unified Z-set `DistinctSink` (covering both
//! `SELECT DISTINCT` and `EXCEPT` via `ExecBatch.weights`).

mod distinct_keys;
mod exact_float_sum;
mod wide_sum;

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::take;
use distinct_keys::{
    DistinctAggregateKeys, columnar_is_valid, columnar_payload_bytes, encode_distinct_key,
};
use exact_float_sum::ExactFloatSum;
pub(crate) use exact_float_sum::{CANONICAL_NAN_BITS, RetractableFloatSum};

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchOwnership, BatchRowSizer, ExecBatch, compact_owned_byte_view_record_batch,
    compact_sparse_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::group_index::{BatchKeys, GroupIndex, KeyKind, KeyRef, id_capacity};
use crate::exec::pipeline::join::{checked_row_count_u32, concat_record_batches};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::memory::ReservationKind;
use crate::exec::spill::run_file::{
    BlockIndexEntry, DecodedRunBlock, RunFileReader, spill_gather_max_row_bytes,
    spill_gather_row_bytes, spill_schema_bytes, spill_write_row_headroom,
};
use crate::exec::spill::workspace::{AdmissionOutcome, RefusalCause, SpillWorkspace};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, PartitionHasher, RadixPartitionWriter,
    choose_partition_count, exec_batch_memory_bytes, record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
#[cfg(test)]
use crate::index::key::encode_row_key_columns;
use crate::index::key::{
    encode_sort_key_column, encode_value_ordered, encoded_sort_key_column_total_bytes,
};
use crate::sql::binder::AggKind;
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, Value, read_slice, read_u32};

/// Vectorized aggregate specification for `HashAggregateSink`.
#[derive(Debug, Clone)]
pub struct VecAggSpec {
    pub kind: AggKind,
    pub arg: Option<VecExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

impl VecAggSpec {
    fn needs_distinct_set(&self) -> bool {
        self.distinct && matches!(self.kind, AggKind::Count | AggKind::Sum | AggKind::Avg)
    }
}

// Keep byte-view builder slack proportional to the payload when a replay partition
// holds only a few values. A single value can still occupy a larger buffer.
fn aggregate_view_block_size(lengths: impl Iterator<Item = usize>) -> u32 {
    lengths
        .filter(|&len| len > 12)
        .fold(0usize, usize::saturating_add)
        .clamp(1, 8192) as u32
}

/// Columnar SoA group-key storage for one `GROUP BY` column.
/// Build an Arrow array from groups `[start..end)` of a `GroupKeyCol` / `ExtremeCol` by
/// reference (bounded spill conversion keeps the table intact).
macro_rules! range_option_array {
    ($col:expr, $start:expr, $end:expr) => {{
        let (start, end) = ($start, $end);
        let array: ArrayRef = match $col {
            Self::Bool(v) => Arc::new(BooleanArray::from(v[start..end].to_vec())),
            Self::Int32(v) => Arc::new(Int32Array::from(v[start..end].to_vec())),
            Self::Int64(v) => Arc::new(Int64Array::from(v[start..end].to_vec())),
            Self::UInt64(v) => Arc::new(UInt64Array::from(v[start..end].to_vec())),
            Self::Float32(v) => Arc::new(Float32Array::from(v[start..end].to_vec())),
            Self::Float64(v) => Arc::new(Float64Array::from(v[start..end].to_vec())),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v[start..end].to_vec())),
            Self::VarChar(v) => {
                let values = &v[start..end];
                let block_size =
                    aggregate_view_block_size(values.iter().flatten().map(String::len));
                let mut b = StringViewBuilder::with_capacity(values.len())
                    .with_fixed_block_size(block_size);
                for opt in values {
                    match opt {
                        Some(s) => b.append_value(s),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Self::VarBytes(v) => {
                let values = &v[start..end];
                let block_size = aggregate_view_block_size(values.iter().flatten().map(Vec::len));
                let mut b = BinaryViewBuilder::with_capacity(values.len())
                    .with_fixed_block_size(block_size);
                for opt in values {
                    match opt {
                        Some(bytes) => b.append_value(bytes),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        };
        array
    }};
}

/// Heap payload bytes (string / byte capacities) of groups `[start..end)`.
macro_rules! range_payload_bytes {
    ($col:expr, $start:expr, $end:expr) => {{
        let (start, end) = ($start, $end);
        match $col {
            Self::VarChar(v) => v[start..end]
                .iter()
                .flatten()
                .fold(0usize, |total, s| total.saturating_add(s.capacity())),
            Self::VarBytes(v) => v[start..end]
                .iter()
                .flatten()
                .fold(0usize, |total, b| total.saturating_add(b.capacity())),
            _ => 0,
        }
    }};
}

enum GroupKeyCol {
    Bool(Vec<Option<bool>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    UInt64(Vec<Option<u64>>),
    Float32(Vec<Option<f32>>),
    Float64(Vec<Option<f64>>),
    Timestamp(Vec<Option<i64>>),
    VarChar(Vec<Option<String>>),
    VarBytes(Vec<Option<Vec<u8>>>),
}

impl GroupKeyCol {
    fn new(dt: DataType) -> Self {
        match dt {
            DataType::Bool => Self::Bool(Vec::new()),
            DataType::Int32 => Self::Int32(Vec::new()),
            DataType::Int64 => Self::Int64(Vec::new()),
            DataType::UInt64 => Self::UInt64(Vec::new()),
            DataType::Float32 => Self::Float32(Vec::new()),
            DataType::Float64 => Self::Float64(Vec::new()),
            DataType::Timestamp => Self::Timestamp(Vec::new()),
            DataType::VarChar => Self::VarChar(Vec::new()),
            DataType::VarBytes => Self::VarBytes(Vec::new()),
        }
    }

    /// Append `v`. Returns the heap bytes it keeps.
    fn push_value(&mut self, v: Value) -> Result<usize> {
        let payload = match &v {
            Value::VarChar(text) => text.capacity(),
            Value::VarBytes(bytes) => bytes.capacity(),
            _ => 0,
        };
        match (self, v) {
            (Self::Bool(vec), Value::Null) => vec.push(None),
            (Self::Bool(vec), Value::Bool(x)) => vec.push(Some(x)),
            (Self::Int32(vec), Value::Null) => vec.push(None),
            (Self::Int32(vec), Value::Int32(x)) => vec.push(Some(x)),
            (Self::Int64(vec), Value::Null) => vec.push(None),
            (Self::Int64(vec), Value::Int64(x)) => vec.push(Some(x)),
            (Self::UInt64(vec), Value::Null) => vec.push(None),
            (Self::UInt64(vec), Value::UInt64(x)) => vec.push(Some(x)),
            (Self::Float32(vec), Value::Null) => vec.push(None),
            (Self::Float32(vec), Value::Float32(x)) => vec.push(Some(x)),
            (Self::Float64(vec), Value::Null) => vec.push(None),
            (Self::Float64(vec), Value::Float64(x)) => vec.push(Some(x)),
            (Self::Timestamp(vec), Value::Null) => vec.push(None),
            (Self::Timestamp(vec), Value::Timestamp(x)) => vec.push(Some(x)),
            (Self::VarChar(vec), Value::Null) => vec.push(None),
            (Self::VarChar(vec), Value::VarChar(x)) => vec.push(Some(x)),
            (Self::VarBytes(vec), Value::Null) => vec.push(None),
            (Self::VarBytes(vec), Value::VarBytes(x)) => vec.push(Some(x)),
            (col, other) => {
                let dt = col.data_type();
                let coerced = coerce_value(other, dt)?;
                return col.push_value(coerced);
            }
        }
        Ok(payload)
    }

    fn data_type(&self) -> DataType {
        match self {
            Self::Bool(_) => DataType::Bool,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::UInt64(_) => DataType::UInt64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::VarChar(_) => DataType::VarChar,
            Self::VarBytes(_) => DataType::VarBytes,
        }
    }

    /// Move slot `src_gid` of `src` to the end. Returns the heap bytes that moved with it.
    fn push_from(&mut self, src: &mut GroupKeyCol, src_gid: usize) -> usize {
        match (self, src) {
            (Self::Bool(d), Self::Bool(s)) => d.push(s[src_gid]),
            (Self::Int32(d), Self::Int32(s)) => d.push(s[src_gid]),
            (Self::Int64(d), Self::Int64(s)) => d.push(s[src_gid]),
            (Self::UInt64(d), Self::UInt64(s)) => d.push(s[src_gid]),
            (Self::Float32(d), Self::Float32(s)) => d.push(s[src_gid]),
            (Self::Float64(d), Self::Float64(s)) => d.push(s[src_gid]),
            (Self::Timestamp(d), Self::Timestamp(s)) => d.push(s[src_gid]),
            (Self::VarChar(d), Self::VarChar(s)) => {
                let text = s[src_gid].take();
                let payload = text.as_ref().map_or(0, String::capacity);
                d.push(text);
                return payload;
            }
            (Self::VarBytes(d), Self::VarBytes(s)) => {
                let bytes = s[src_gid].take();
                let payload = bytes.as_ref().map_or(0, Vec::capacity);
                d.push(bytes);
                return payload;
            }
            _ => unreachable!("mismatched GroupKeyCol variants"),
        }
        0
    }

    fn arrow_array_range(&self, start: usize, end: usize) -> ArrayRef {
        range_option_array!(self, start, end)
    }

    fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        range_payload_bytes!(self, start, end)
    }

    fn into_arrow_array(self) -> ArrayRef {
        match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v)),
            Self::Int32(v) => Arc::new(Int32Array::from(v)),
            Self::Int64(v) => Arc::new(Int64Array::from(v)),
            Self::UInt64(v) => Arc::new(UInt64Array::from(v)),
            Self::Float32(v) => Arc::new(Float32Array::from(v)),
            Self::Float64(v) => Arc::new(Float64Array::from(v)),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v)),
            Self::VarChar(v) => {
                let block_size = aggregate_view_block_size(v.iter().flatten().map(String::len));
                let mut b =
                    StringViewBuilder::with_capacity(v.len()).with_fixed_block_size(block_size);
                for opt in v {
                    match opt {
                        Some(s) => b.append_value(s),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Self::VarBytes(v) => {
                let block_size = aggregate_view_block_size(v.iter().flatten().map(Vec::len));
                let mut b =
                    BinaryViewBuilder::with_capacity(v.len()).with_fixed_block_size(block_size);
                for opt in v {
                    match opt {
                        Some(bytes) => b.append_value(bytes),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        }
    }
}

/// Columnar typed `MIN` / `MAX` accumulator state (zero `Value` boxing for primitive types).
enum ExtremeCol {
    Bool(Vec<Option<bool>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    UInt64(Vec<Option<u64>>),
    Float32(Vec<Option<f32>>),
    Float64(Vec<Option<f64>>),
    Timestamp(Vec<Option<i64>>),
    VarChar(Vec<Option<String>>),
    VarBytes(Vec<Option<Vec<u8>>>),
}

impl ExtremeCol {
    fn new(dt: DataType) -> Self {
        match dt {
            DataType::Bool => Self::Bool(Vec::new()),
            DataType::Int32 => Self::Int32(Vec::new()),
            DataType::Int64 => Self::Int64(Vec::new()),
            DataType::UInt64 => Self::UInt64(Vec::new()),
            DataType::Float32 => Self::Float32(Vec::new()),
            DataType::Float64 => Self::Float64(Vec::new()),
            DataType::Timestamp => Self::Timestamp(Vec::new()),
            DataType::VarChar => Self::VarChar(Vec::new()),
            DataType::VarBytes => Self::VarBytes(Vec::new()),
        }
    }

    fn data_type(&self) -> DataType {
        match self {
            Self::Bool(_) => DataType::Bool,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::UInt64(_) => DataType::UInt64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::VarChar(_) => DataType::VarChar,
            Self::VarBytes(_) => DataType::VarBytes,
        }
    }

    fn push_empty(&mut self) {
        match self {
            Self::Bool(v) => v.push(None),
            Self::Int32(v) => v.push(None),
            Self::Int64(v) => v.push(None),
            Self::UInt64(v) => v.push(None),
            Self::Float32(v) => v.push(None),
            Self::Float64(v) => v.push(None),
            Self::Timestamp(v) => v.push(None),
            Self::VarChar(v) => v.push(None),
            Self::VarBytes(v) => v.push(None),
        }
    }

    /// Fold a whole array into group 0 with the Arrow MIN/MAX kernels, which copy only the
    /// winner. Returns `false` when the array does not have the accumulator's type.
    fn update_single(&mut self, arr: &dyn Array, is_min: bool) -> bool {
        use arrow_arith::aggregate as kernel;
        let want = if is_min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        macro_rules! fold_fixed {
            ($vec:expr, $arr_ty:ty, $cmp:ident) => {{
                let Some(a) = arr.as_any().downcast_ref::<$arr_ty>() else {
                    return false;
                };
                if let Some(v) = if is_min {
                    kernel::min(a)
                } else {
                    kernel::max(a)
                } && $vec[0].is_none_or(|cur| v.$cmp(&cur) == want)
                {
                    $vec[0] = Some(v);
                }
            }};
        }
        macro_rules! fold_view {
            ($vec:expr, $arr_ty:ty, $min:ident, $max:ident) => {{
                let Some(a) = arr.as_any().downcast_ref::<$arr_ty>() else {
                    return false;
                };
                if let Some(v) = if is_min {
                    kernel::$min(a)
                } else {
                    kernel::$max(a)
                } && $vec[0].as_deref().is_none_or(|cur| v.cmp(cur) == want)
                {
                    $vec[0] = Some(v.to_owned());
                }
            }};
        }
        match self {
            Self::Bool(vec) => {
                let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() else {
                    return false;
                };
                let v = if is_min {
                    kernel::min_boolean(a)
                } else {
                    kernel::max_boolean(a)
                };
                if let Some(v) = v
                    && vec[0].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    vec[0] = Some(v);
                }
            }
            Self::Int32(vec) => fold_fixed!(vec, Int32Array, cmp),
            Self::Int64(vec) => fold_fixed!(vec, Int64Array, cmp),
            Self::UInt64(vec) => fold_fixed!(vec, UInt64Array, cmp),
            Self::Timestamp(vec) => fold_fixed!(vec, TimestampMicrosecondArray, cmp),
            Self::Float32(vec) => fold_fixed!(vec, Float32Array, total_cmp),
            Self::Float64(vec) => fold_fixed!(vec, Float64Array, total_cmp),
            Self::VarChar(vec) => {
                fold_view!(vec, StringViewArray, min_string_view, max_string_view)
            }
            Self::VarBytes(vec) => {
                fold_view!(vec, BinaryViewArray, min_binary_view, max_binary_view)
            }
        }
        true
    }

    fn update_from_array(&mut self, arr: &dyn Array, gids: &[usize], is_min: bool) {
        let want = if is_min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        macro_rules! update_ord {
            ($vec:expr, $arr_ty:ty) => {{
                let a = arr.as_any().downcast_ref::<$arr_ty>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = vals[i];
                    let slot = &mut $vec[gid];
                    if slot.is_none_or(|cur| v.cmp(&cur) == want) {
                        *slot = Some(v);
                    }
                }
            }};
        }
        match self {
            Self::Bool(vec) => {
                let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = a.value(i);
                    let slot = &mut vec[gid];
                    if slot.is_none_or(|cur| v.cmp(&cur) == want) {
                        *slot = Some(v);
                    }
                }
            }
            Self::Int32(vec) => update_ord!(vec, Int32Array),
            Self::Int64(vec) => update_ord!(vec, Int64Array),
            Self::UInt64(vec) => update_ord!(vec, UInt64Array),
            Self::Timestamp(vec) => update_ord!(vec, TimestampMicrosecondArray),
            Self::Float32(vec) => {
                let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = vals[i];
                    let slot = &mut vec[gid];
                    if slot.is_none_or(|cur| v.total_cmp(&cur) == want) {
                        *slot = Some(v);
                    }
                }
            }
            Self::Float64(vec) => {
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = vals[i];
                    let slot = &mut vec[gid];
                    if slot.is_none_or(|cur| v.total_cmp(&cur) == want) {
                        *slot = Some(v);
                    }
                }
            }
            Self::VarChar(vec) => {
                let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = a.value(i);
                    let slot = &mut vec[gid];
                    if slot.as_deref().is_none_or(|cur| v.cmp(cur) == want) {
                        *slot = Some(v.to_string());
                    }
                }
            }
            Self::VarBytes(vec) => {
                let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    let v = a.value(i);
                    let slot = &mut vec[gid];
                    if slot.as_deref().is_none_or(|cur| v.cmp(cur) == want) {
                        *slot = Some(v.to_vec());
                    }
                }
            }
        }
    }

    fn merge_slot(&mut self, dst_gid: usize, src: &mut ExtremeCol, src_gid: usize, is_min: bool) {
        let want = if is_min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        match (self, src) {
            (Self::Bool(d), Self::Bool(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::Int32(d), Self::Int32(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::Int64(d), Self::Int64(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::UInt64(d), Self::UInt64(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::Timestamp(d), Self::Timestamp(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::Float32(d), Self::Float32(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.total_cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::Float64(d), Self::Float64(s)) => {
                if let Some(v) = s[src_gid]
                    && d[dst_gid].is_none_or(|cur| v.total_cmp(&cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::VarChar(d), Self::VarChar(s)) => {
                if let Some(v) = s[src_gid].take()
                    && d[dst_gid]
                        .as_deref()
                        .is_none_or(|cur| v.as_str().cmp(cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            (Self::VarBytes(d), Self::VarBytes(s)) => {
                if let Some(v) = s[src_gid].take()
                    && d[dst_gid]
                        .as_deref()
                        .is_none_or(|cur| v.as_slice().cmp(cur) == want)
                {
                    d[dst_gid] = Some(v);
                }
            }
            _ => unreachable!("mismatched ExtremeCol types"),
        }
    }

    fn arrow_array_range(&self, start: usize, end: usize) -> ArrayRef {
        range_option_array!(self, start, end)
    }

    fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        range_payload_bytes!(self, start, end)
    }

    fn into_arrow_array(self) -> ArrayRef {
        match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v)),
            Self::Int32(v) => Arc::new(Int32Array::from(v)),
            Self::Int64(v) => Arc::new(Int64Array::from(v)),
            Self::UInt64(v) => Arc::new(UInt64Array::from(v)),
            Self::Float32(v) => Arc::new(Float32Array::from(v)),
            Self::Float64(v) => Arc::new(Float64Array::from(v)),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v)),
            Self::VarChar(v) => {
                let block_size = aggregate_view_block_size(v.iter().flatten().map(String::len));
                let mut b =
                    StringViewBuilder::with_capacity(v.len()).with_fixed_block_size(block_size);
                for opt in v {
                    match opt {
                        Some(s) => b.append_value(s),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Self::VarBytes(v) => {
                let block_size = aggregate_view_block_size(v.iter().flatten().map(Vec::len));
                let mut b =
                    BinaryViewBuilder::with_capacity(v.len()).with_fixed_block_size(block_size);
                for opt in v {
                    match opt {
                        Some(bytes) => b.append_value(bytes),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        }
    }
}

/// Columnar SoA accumulator for one aggregate expression across all groups `0..num_groups`.
enum ColAggAcc {
    CountStar(Vec<i64>),
    Count(Vec<i64>),
    SumI64 {
        sums: Vec<i128>,
        seen: Vec<bool>,
    },
    SumU64 {
        sums: Vec<u64>,
        seen: Vec<bool>,
    },
    SumF64(Vec<Option<Box<ExactFloatSum>>>),
    Avg {
        int_sums: Vec<i128>,
        float_sums: Vec<Option<Box<ExactFloatSum>>>,
        counts: Vec<u64>,
    },
    Min(ExtremeCol),
    Max(ExtremeCol),
}

fn merge_float_sum(dst: &mut Option<Box<ExactFloatSum>>, src: &mut Option<Box<ExactFloatSum>>) {
    if let Some(dst) = dst {
        if let Some(src) = src {
            dst.merge(src);
        }
    } else {
        *dst = src.take();
    }
}

fn accumulate_avg_value(
    value: Value,
    int_sum: &mut i128,
    mut add_float: impl FnMut(f64),
) -> Result<bool> {
    match value {
        Value::Null => return Ok(false),
        Value::Int32(x) => *int_sum += i128::from(x),
        Value::Int64(x) => *int_sum += i128::from(x),
        Value::UInt64(x) => *int_sum += i128::from(x),
        other => {
            let Value::Float64(x) = coerce_value(other, DataType::Float64)? else {
                unreachable!()
            };
            add_float(x);
        }
    }
    Ok(true)
}

fn finish_avg(int_sum: i128, float_sum: f64, count: u64) -> f64 {
    // Keep the canonical NaN bits from ExactFloatSum instead of passing them
    // through floating arithmetic, where the NaN encoding is unspecified.
    if float_sum.is_nan() {
        return float_sum;
    }
    (int_sum as f64 + float_sum) / count as f64
}

fn distinct_ordered_key_bytes(group_bytes: usize, columns: usize) -> usize {
    group_bytes
        .saturating_mul(2)
        .saturating_add(columns.saturating_mul(10))
}

fn ordered_view_bytes(value: &[u8]) -> usize {
    value
        .len()
        .saturating_add(value.iter().filter(|&&byte| byte == 0).count())
        .saturating_add(3)
}

fn partial_materialization_bytes(
    columns: usize,
    rows: usize,
    payload: usize,
    include_column_overhead: bool,
) -> usize {
    let columns_bytes = if include_column_overhead { 384 } else { 0 };
    columns
        .saturating_mul(rows.saturating_mul(40).saturating_add(columns_bytes))
        .saturating_add(payload.saturating_mul(2))
}

impl ColAggAcc {
    fn new(spec: &VecAggSpec) -> Self {
        match spec.kind {
            AggKind::CountStar => Self::CountStar(Vec::new()),
            AggKind::Count => Self::Count(Vec::new()),
            AggKind::Sum => match spec.output_type {
                DataType::Float64 | DataType::Float32 => Self::SumF64(Vec::new()),
                DataType::UInt64 => Self::SumU64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
                _ => Self::SumI64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
            },
            AggKind::Avg => Self::Avg {
                int_sums: Vec::new(),
                float_sums: Vec::new(),
                counts: Vec::new(),
            },
            AggKind::Min => Self::Min(ExtremeCol::new(spec.output_type)),
            AggKind::Max => Self::Max(ExtremeCol::new(spec.output_type)),
        }
    }

    fn push_empty_group(&mut self) {
        match self {
            Self::CountStar(v) | Self::Count(v) => v.push(0),
            Self::SumI64 { sums, seen } => {
                sums.push(0);
                seen.push(false);
            }
            Self::SumU64 { sums, seen } => {
                sums.push(0);
                seen.push(false);
            }
            Self::SumF64(sums) => sums.push(None),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                int_sums.push(0);
                float_sums.push(None);
                counts.push(0);
            }
            Self::Min(e) | Self::Max(e) => e.push_empty(),
        }
    }

    fn add_distinct_argument(&mut self, gid: usize, value: Value) -> Result<()> {
        match (self, value) {
            (Self::Count(counts), _) => {
                counts[gid] = counts[gid]
                    .checked_add(1)
                    .ok_or_else(|| Error::SqlExec("COUNT(DISTINCT) overflow".into()))?;
            }
            (Self::SumI64 { sums, seen }, Value::Int64(value)) => {
                sums[gid] = sums[gid]
                    .checked_add(i128::from(value))
                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                seen[gid] = true;
            }
            (Self::SumU64 { sums, seen }, Value::UInt64(value)) => {
                sums[gid] = sums[gid]
                    .checked_add(value)
                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                seen[gid] = true;
            }
            (Self::SumF64(sums), Value::Float64(value)) => {
                sums[gid].get_or_insert_with(Box::default).add(value);
            }
            (
                Self::Avg {
                    int_sums,
                    float_sums,
                    counts,
                },
                value,
            ) => {
                accumulate_avg_value(value, &mut int_sums[gid], |value| {
                    float_sums[gid].get_or_insert_with(Box::default).add(value);
                })?;
                counts[gid] += 1;
            }
            _ => {
                return Err(Error::InvalidSchema(
                    "invalid DISTINCT aggregate value type".into(),
                ));
            }
        }
        Ok(())
    }

    /// Fold `n_rows` rows into the only group without per-row group ids. Returns `false`, having
    /// changed nothing, for an argument the grouped loop must handle.
    ///
    /// COUNT reads the validity bitmap. MIN and MAX run the Arrow kernels, whose float order is
    /// the total order the grouped loop uses. SUM and AVG keep the wide, checked partials of
    /// [`wide_sum`]: Arrow's integer sums either wrap or reject a partial past 64 bits that the
    /// final value does not exceed.
    fn update_ungrouped(&mut self, arg: &Option<ColumnarValue>, n_rows: usize) -> Result<bool> {
        #[cfg(test)]
        if crate::exec::profile::reference() {
            return Ok(false);
        }
        if let Self::CountStar(counts) = self {
            counts[0] += n_rows as i64;
            return Ok(true);
        }
        let Some(ColumnarValue::Array(arr)) = arg else {
            return Ok(false);
        };
        if arr.len() != n_rows {
            return Ok(false);
        }
        let valid = n_rows - arr.logical_null_count();
        match self {
            Self::CountStar(_) => unreachable!("handled above"),
            Self::Count(counts) => counts[0] += valid as i64,
            Self::SumI64 { sums, seen } => {
                let Some(a) = arr.as_any().downcast_ref::<Int64Array>() else {
                    return Ok(false);
                };
                if valid > 0 {
                    sums[0] = sums[0]
                        .checked_add(wide_sum::i64s(a.values(), a.nulls()))
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    seen[0] = true;
                }
            }
            Self::SumU64 { sums, seen } => {
                let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() else {
                    return Ok(false);
                };
                if valid > 0 {
                    sums[0] = u64::try_from(wide_sum::u64s(a.values(), a.nulls()))
                        .ok()
                        .and_then(|sum| sums[0].checked_add(sum))
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    seen[0] = true;
                }
            }
            Self::SumF64(sums) => {
                let Some(a) = arr.as_any().downcast_ref::<Float64Array>() else {
                    return Ok(false);
                };
                if valid > 0 {
                    let sum = sums[0].get_or_insert_with(Box::default);
                    a.iter().flatten().for_each(|v| sum.add(v));
                }
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let any = arr.as_any();
                if let Some(a) = any.downcast_ref::<Int64Array>() {
                    int_sums[0] += wide_sum::i64s(a.values(), a.nulls());
                } else if let Some(a) = any.downcast_ref::<Int32Array>() {
                    int_sums[0] += wide_sum::i32s(a.values(), a.nulls());
                } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
                    // A batch holds far fewer than 2^63 values, so the sum fits an `i128`.
                    int_sums[0] += wide_sum::u64s(a.values(), a.nulls()) as i128;
                } else if let Some(a) = any.downcast_ref::<Float64Array>() {
                    if valid > 0 {
                        let sum = float_sums[0].get_or_insert_with(Box::default);
                        a.iter().flatten().for_each(|v| sum.add(v));
                    }
                } else {
                    return Ok(false);
                }
                counts[0] += valid as u64;
            }
            Self::Min(ext) => return Ok(ext.update_single(arr.as_ref(), true)),
            Self::Max(ext) => return Ok(ext.update_single(arr.as_ref(), false)),
        }
        Ok(true)
    }

    fn update_batch(
        &mut self,
        arg_val: Option<ColumnarValue>,
        gids: &[usize],
        n_rows: usize,
    ) -> Result<()> {
        match self {
            Self::CountStar(counts) => {
                for &gid in gids {
                    counts[gid] += 1;
                }
            }
            Self::Count(counts) => {
                let cv = arg_val
                    .ok_or_else(|| Error::InvalidSchema("COUNT requires an argument".into()))?;
                match cv {
                    ColumnarValue::Scalar(Value::Null) => {}
                    ColumnarValue::Scalar(_) => {
                        for &gid in gids {
                            counts[gid] += 1;
                        }
                    }
                    ColumnarValue::Array(arr) => {
                        if arr.null_count() == 0 {
                            for &gid in gids {
                                counts[gid] += 1;
                            }
                        } else if arr.null_count() < n_rows {
                            for (i, &gid) in gids.iter().enumerate() {
                                if !arr.is_null(i) {
                                    counts[gid] += 1;
                                }
                            }
                        }
                    }
                    ColumnarValue::Dynamic(vals) => {
                        for (i, &gid) in gids.iter().enumerate() {
                            if !matches!(vals[i], Value::Null) {
                                counts[gid] += 1;
                            }
                        }
                    }
                }
            }
            Self::SumI64 { sums, seen } => {
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("SUM requires an argument".into()))?
                    .into_array(n_rows, DataType::Int64)?;
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] = sums[gid]
                        .checked_add(i128::from(vals[i]))
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumU64 { sums, seen } => {
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("SUM requires an argument".into()))?
                    .into_array(n_rows, DataType::UInt64)?;
                let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] = sums[gid]
                        .checked_add(vals[i])
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumF64(sums) => {
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("SUM requires an argument".into()))?
                    .into_array(n_rows, DataType::Float64)?;
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid].get_or_insert_with(Box::default).add(vals[i]);
                }
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let cv = arg_val
                    .ok_or_else(|| Error::InvalidSchema("AVG requires an argument".into()))?;
                match cv {
                    ColumnarValue::Array(arr) => match arr.data_type() {
                        arrow_schema::DataType::Int32 => {
                            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    int_sums[gid] += i128::from(vals[i]);
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::Int64 => {
                            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    int_sums[gid] += i128::from(vals[i]);
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::UInt64 => {
                            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    int_sums[gid] += i128::from(vals[i]);
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::Float32 => {
                            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    float_sums[gid]
                                        .get_or_insert_with(Box::default)
                                        .add(f64::from(vals[i]));
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::Float64 => {
                            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    float_sums[gid]
                                        .get_or_insert_with(Box::default)
                                        .add(vals[i]);
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::Null => {}
                        _ => {
                            let f64_arr =
                                ColumnarValue::Array(arr).into_array(n_rows, DataType::Float64)?;
                            let a = f64_arr.as_any().downcast_ref::<Float64Array>().unwrap();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    float_sums[gid]
                                        .get_or_insert_with(Box::default)
                                        .add(a.value(i));
                                    counts[gid] += 1;
                                }
                            }
                        }
                    },
                    other => {
                        for (i, &gid) in gids.iter().enumerate() {
                            let present = accumulate_avg_value(
                                other.value_at(i)?,
                                &mut int_sums[gid],
                                |x| {
                                    float_sums[gid].get_or_insert_with(Box::default).add(x);
                                },
                            )?;
                            if present {
                                counts[gid] += 1;
                            }
                        }
                    }
                }
            }
            Self::Min(ext) => {
                let dt = ext.data_type();
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("MIN requires an argument".into()))?
                    .into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, true);
            }
            Self::Max(ext) => {
                let dt = ext.data_type();
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("MAX requires an argument".into()))?
                    .into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, false);
            }
        }
        Ok(())
    }

    fn merge_group(&mut self, dst_gid: usize, src: &mut ColAggAcc, src_gid: usize) -> Result<()> {
        match (self, src) {
            (Self::CountStar(d), Self::CountStar(s)) | (Self::Count(d), Self::Count(s)) => {
                d[dst_gid] += s[src_gid];
            }
            (
                Self::SumI64 {
                    sums: ds,
                    seen: dseen,
                },
                Self::SumI64 {
                    sums: ss,
                    seen: sseen,
                },
            ) => {
                if sseen[src_gid] {
                    ds[dst_gid] = ds[dst_gid]
                        .checked_add(ss[src_gid])
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    dseen[dst_gid] = true;
                }
            }
            (
                Self::SumU64 {
                    sums: ds,
                    seen: dseen,
                },
                Self::SumU64 {
                    sums: ss,
                    seen: sseen,
                },
            ) => {
                if sseen[src_gid] {
                    ds[dst_gid] = ds[dst_gid]
                        .checked_add(ss[src_gid])
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    dseen[dst_gid] = true;
                }
            }
            (Self::SumF64(d), Self::SumF64(s)) => {
                merge_float_sum(&mut d[dst_gid], &mut s[src_gid]);
            }
            (
                Self::Avg {
                    int_sums: di,
                    float_sums: df,
                    counts: dc,
                },
                Self::Avg {
                    int_sums: si,
                    float_sums: sf,
                    counts: sc,
                },
            ) => {
                di[dst_gid] += si[src_gid];
                merge_float_sum(&mut df[dst_gid], &mut sf[src_gid]);
                dc[dst_gid] += sc[src_gid];
            }
            (Self::Min(d), Self::Min(s)) => d.merge_slot(dst_gid, s, src_gid, true),
            (Self::Max(d), Self::Max(s)) => d.merge_slot(dst_gid, s, src_gid, false),
            _ => unreachable!("mismatched ColAggAcc variants"),
        }
        Ok(())
    }

    fn into_arrow_array(self) -> Result<ArrayRef> {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                Ok(Arc::new(Int64Array::new(ScalarBuffer::from(v), None)))
            }
            Self::SumI64 { sums, seen } => {
                let mut out = Vec::with_capacity(sums.len());
                for (s, &has) in sums.into_iter().zip(seen.iter()) {
                    if has {
                        out.push(
                            i64::try_from(s)
                                .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?,
                        );
                    } else {
                        out.push(0);
                    }
                }
                let nulls = build_seen_nulls(&seen);
                Ok(Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls)))
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(sums), nulls)))
            }
            Self::SumF64(sums) => {
                let values = sums.into_iter().map(|sum| sum.map(|sum| sum.round()));
                Ok(Arc::new(Float64Array::from_iter(values)))
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let values = counts.into_iter().zip(int_sums).zip(float_sums).map(
                    |((count, int_sum), float_sum)| {
                        (count != 0).then(|| {
                            finish_avg(int_sum, float_sum.map_or(0.0, |sum| sum.round()), count)
                        })
                    },
                );
                Ok(Arc::new(Float64Array::from_iter(values)))
            }
            Self::Min(e) | Self::Max(e) => Ok(e.into_arrow_array()),
        }
    }
}

fn build_seen_nulls(seen: &[bool]) -> Option<NullBuffer> {
    if seen.iter().all(|&s| s) {
        return None;
    }
    let mut b = BooleanBufferBuilder::new(seen.len());
    for &s in seen {
        b.append(s);
    }
    Some(NullBuffer::new(b.finish()))
}

const MAX_AGG_SPILL_DEPTH: u32 = 4;
const AGG_SPILL_CANCEL_ROWS: usize = 1024;
/// Base DISTINCT progress credit funded at `init_local` (hash buckets, accumulator slots, key
/// framing and the radix writer's first entry): `limit / 64`, clamped to 2–16 KiB. A batch
/// whose widest row needs more (`4 x row + 1 KiB`) tops it up first. Measured single-row
/// admissions in the A1.2.4 stress failures were 0.8–1.7 KiB.
fn distinct_progress_base_bytes(ctx: &ExecContext<'_>) -> usize {
    (ctx.memory_manager().limit_bytes() / 64).clamp(2 * 1024, 16 * 1024)
}

fn init_distinct_progress(
    template: &MemoryReservation,
    label: &'static str,
    minimum: usize,
    ctx: &ExecContext<'_>,
) -> Result<SpillWorkspace> {
    let _phase = crate::exec::spill::workspace::phase_scope("distinct_progress_init");
    let mut progress = SpillWorkspace::new(template, label);
    let base = distinct_progress_base_bytes(ctx).max(minimum);
    if !progress.ensure(base)? {
        return Err(distinct_progress_refusal(label, base, ctx));
    }
    Ok(progress)
}

fn distinct_progress_refusal(label: &'static str, bytes: usize, ctx: &ExecContext<'_>) -> Error {
    let manager = ctx.memory_manager();
    manager.trace().record(
        label,
        ReservationKind::Olap,
        bytes,
        manager.used_bytes(),
        manager.limit_bytes(),
        manager.limit_bytes(),
        AdmissionOutcome::Terminal,
        RefusalCause::HardLimit,
    );
    Error::MemoryLimitExceeded {
        requested: manager.used_bytes().saturating_add(bytes),
        limit: manager.limit_bytes(),
    }
}

/// Keep whichever credit protects more bytes. Dropping the other releases it.
fn keep_larger_progress(slot: &mut Option<SpillWorkspace>, progress: Option<SpillWorkspace>) {
    if let Some(progress) = progress
        && slot
            .as_ref()
            .is_none_or(|held| held.required_bytes() < progress.required_bytes())
    {
        *slot = Some(progress);
    }
}

fn use_distinct_progress<T>(
    progress: &mut SpillWorkspace,
    label: &'static str,
    ctx: &ExecContext<'_>,
    step: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let manager = ctx.memory_manager();
    let loaned = manager.admission_outcome_count(AdmissionOutcome::Loaned);
    let result = progress.drain(step);
    if result.is_ok() && manager.admission_outcome_count(AdmissionOutcome::Loaned) > loaned {
        manager.trace().record(
            label,
            ReservationKind::Olap,
            0,
            manager.used_bytes(),
            manager.limit_bytes(),
            manager.limit_bytes(),
            AdmissionOutcome::FallbackSucceeded,
            RefusalCause::HardLimit,
        );
    }
    let _ = progress.restore();
    result
}

const AGG_REPLAY_ROWS: usize = 64;
/// Most rows [`DistinctSink`] admits, or gathers for a drain, in one step. Bytes bound both first.
const DISTINCT_STEP_ROWS: usize = 4096;

fn check_aggregate_spill_cancellation(ctx: &ExecContext<'_>) -> Result<()> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(())
}

fn aggregate_spill_blocks<'a>(
    reader: &'a RunFileReader,
    start: usize,
    ctx: &'a ExecContext<'_>,
) -> impl Iterator<Item = Result<DecodedRunBlock>> + 'a {
    (start..reader.block_count()).map(move |block| {
        check_aggregate_spill_cancellation(ctx)?;
        reader.read_block_reserved(block, ctx.reserve_memory("aggregate_spill_read"))
    })
}

fn write_aggregate_spill_batch(
    writer: &mut RadixPartitionWriter,
    batch: &ExecBatch,
    partition_ids: &[u16],
    ctx: &ExecContext<'_>,
) -> Result<()> {
    check_aggregate_spill_cancellation(ctx)?;
    writer.write_batch_by_partitions(batch, partition_ids, ctx.stats)
}

fn spill_view_value(column: &dyn Array, row: usize) -> &[u8] {
    if column.is_null(row) {
        &[]
    } else if let Some(column) = column.as_any().downcast_ref::<StringViewArray>() {
        column.value(row).as_bytes()
    } else if let Some(column) = column.as_any().downcast_ref::<BinaryViewArray>() {
        column.value(row)
    } else {
        &[]
    }
}

/// Keys of the first `key_columns` columns and the scratch that covers them.
fn replay_row_keys(
    batch: &RecordBatch,
    key_columns: usize,
    kind: KeyKind,
    ctx: &ExecContext<'_>,
) -> Result<(BatchKeys, MemoryReservation)> {
    let columns = &batch.columns()[..key_columns];
    let rows = batch.num_rows();
    // Row offsets and cursors of the flat encoding, planning set entries and row ids.
    let mut workspace = ctx.reserve_memory("aggregate_replay_keys");
    workspace.try_grow(rows.saturating_mul(96))?;
    if kind == KeyKind::Bytes {
        let mut bytes = 0usize;
        for column in columns {
            bytes = bytes.saturating_add(encoded_sort_key_column_total_bytes(
                column.as_ref(),
                0,
                rows,
            )?);
        }
        workspace.try_grow(bytes)?;
        check_aggregate_spill_cancellation(ctx)?;
    }
    Ok((BatchKeys::new(kind, columns, rows)?, workspace))
}

fn aggregate_replay_chunks(
    batch: &ExecBatch,
    ctx: &ExecContext<'_>,
    mut apply: impl FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let mut start = 0;
    let mut chunk = AGG_REPLAY_ROWS;
    while start < batch.num_rows() {
        check_aggregate_spill_cancellation(ctx)?;
        let rows = chunk.min(batch.num_rows() - start);
        match apply(batch.slice(start, rows)) {
            Ok(()) => start += rows,
            Err(Error::MemoryLimitExceeded { .. }) if rows > 1 => chunk = rows.div_ceil(2),
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum AggregateSpillKey {
    Columns(usize),
    EncodedValue,
}

#[derive(Clone, Copy)]
enum AggregateSpillDepth {
    Radix(u32),
    SingleKey,
}

impl AggregateSpillDepth {
    fn can_split_radix(self) -> bool {
        matches!(self, Self::Radix(depth) if depth < MAX_AGG_SPILL_DEPTH)
    }
}

type AggregateSpillPartition = (AggregateSpillDepth, Arc<RunFileReader>);

enum AggregateReplay {
    Complete,
    Split(Option<Error>),
}

fn replay_aggregate_partition(
    reader: &RunFileReader,
    depth: AggregateSpillDepth,
    ctx: &ExecContext<'_>,
    mut apply: impl FnMut(&ExecBatch) -> Result<(usize, usize)>,
) -> Result<AggregateReplay> {
    let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "replay");
    let _partition = crate::exec::spill::workspace::partition_scope(
        reader.row_count(),
        match depth {
            AggregateSpillDepth::Radix(depth) => depth,
            AggregateSpillDepth::SingleKey => u32::MAX,
        },
    );
    let target = ctx.memory_manager().spill_trigger_bytes() / 2;
    for (block, decoded) in aggregate_spill_blocks(reader, 0, ctx).enumerate() {
        let result = decoded.and_then(|decoded| apply(&decoded.batch));
        match result {
            Ok((entries, reserved)) => {
                if depth.can_split_radix()
                    && entries > 1
                    && block + 1 < reader.block_count()
                    && (reserved >= target || ctx.memory_manager().should_spill())
                {
                    return Ok(AggregateReplay::Split(None));
                }
            }
            Err(error @ Error::MemoryLimitExceeded { .. }) => {
                return Ok(AggregateReplay::Split(Some(error)));
            }
            Err(error) => return Err(error),
        }
    }
    Ok(AggregateReplay::Complete)
}

/// Bytes a replay split needs to make progress: read its largest block, keep that block's
/// partition ids, route one row (its key, and the pivot at the depth cap), and gather and
/// write that row into a newly opened child partition.
fn aggregate_split_bytes(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    partitions: usize,
) -> Result<usize> {
    let mut rows = 0;
    let mut row = 0;
    for block in 0..reader.block_count() {
        rows = rows.max(reader.block_row_count(block)?.unwrap_or_default() as usize);
        row = row.max(reader.block_gather_row_bound_at(block)?.unwrap_or_default());
    }
    let row = row.saturating_add(8);
    let key_columns = match key_kind {
        AggregateSpillKey::Columns(columns) => columns,
        AggregateSpillKey::EncodedValue => 1,
    };
    // `replay_row_keys` charges 96 bytes per row, 10 per key column, and at most twice the
    // payload once zero bytes are escaped.
    let key = key_columns
        .saturating_mul(10)
        .saturating_add(row.saturating_mul(2))
        .saturating_add(96);
    let columns = schema.fields().len();
    Ok(reader
        .max_block_read_bytes()
        .saturating_add(rows.saturating_mul(size_of::<u16>()))
        .saturating_add(key.saturating_mul(2))
        .saturating_add(row)
        .saturating_add(spill_write_row_headroom(columns, row))
        .saturating_add(columns.saturating_add(1).saturating_mul(384))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(
            partitions.saturating_mul(size_of::<BlockIndexEntry>() + size_of::<Vec<u32>>() + 16),
        )
        .saturating_add(1024))
}

/// Points in a replay split where a test can change memory pressure.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitPoint {
    /// The replay table is dropped and its charge funds the split; nothing is read yet.
    Funded,
}

#[cfg(test)]
type SplitHook = Box<dyn FnMut(SplitPoint)>;

#[cfg(test)]
std::thread_local! {
    static SPLIT_HOOK: std::cell::RefCell<Option<SplitHook>> =
        const { std::cell::RefCell::new(None) };
    /// Negative control: release the replay table's charge and fund nothing.
    static WITHHOLD_SPLIT_FUNDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Split a replay partition into children, funded by `table_memory`: the charge of the replay
/// table that has just been dropped. The charge moves into the split's workspace with no global
/// churn, so a competitor cannot claim it between the drop and the first read.
#[allow(clippy::too_many_arguments)]
fn aggregate_spill_children(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    hasher: PartitionHasher,
    depth: AggregateSpillDepth,
    admission_error: Option<Error>,
    mut table_memory: MemoryReservation,
    ctx: &ExecContext<'_>,
) -> Result<Vec<AggregateSpillPartition>> {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let (radix, partitions, next_depth) = match depth {
        AggregateSpillDepth::Radix(d) if depth.can_split_radix() => (
            Some(hasher.next_depth(d + 1)),
            choose_partition_count(trigger),
            AggregateSpillDepth::Radix(d + 1),
        ),
        AggregateSpillDepth::Radix(_) => (None, 2, depth),
        AggregateSpillDepth::SingleKey => {
            return Err(admission_error.expect("single-key replay failed admission"));
        }
    };
    let _phase = crate::exec::spill::workspace::phase_scope("replay_split");
    let required = aggregate_split_bytes(reader, schema, key_kind, partitions)?;
    let mut workspace = SpillWorkspace::new(&table_memory, "aggregate_split_workspace");
    #[cfg(test)]
    let required = if WITHHOLD_SPLIT_FUNDING.with(std::cell::Cell::get) {
        0
    } else {
        required
    };
    // Short of the bound, the funded bytes still protect the split: every admission inside it
    // tries free memory first and borrows from the workspace only when refused.
    workspace.fund_from(&mut table_memory, required)?;
    drop(table_memory);
    #[cfg(test)]
    SPLIT_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook(SplitPoint::Funded);
        }
    });
    let children = workspace.drain(|| {
        split_aggregate_partition(
            reader,
            schema,
            key_kind,
            radix,
            partitions,
            next_depth,
            admission_error,
            ctx,
        )
    });
    // Child readers may still hold bytes lent for their indexes; they repay the manager.
    workspace.release();
    children
}

#[allow(clippy::too_many_arguments)]
fn split_aggregate_partition(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    radix: Option<PartitionHasher>,
    partitions: usize,
    next_depth: AggregateSpillDepth,
    admission_error: Option<Error>,
    ctx: &ExecContext<'_>,
) -> Result<Vec<AggregateSpillPartition>> {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let mut pivot = None::<Vec<u8>>;
    let mut pivot_memory = ctx.reserve_memory("aggregate_replay_pivot");
    let mut saw_other_key = false;
    let mut writer = RadixPartitionWriter::new(
        Arc::clone(schema),
        reader.has_weights(),
        partitions,
        ctx.query_id(),
        Arc::clone(ctx.spill_manager()),
        ctx.reserve_memory("aggregate_subpartition"),
        trigger / 2,
    )
    .with_compact_index();
    // Restart at block zero. The discarded table may contain only part of the block that
    // failed admission, and every original contribution must reach exactly one child.
    for decoded in aggregate_spill_blocks(reader, 0, ctx) {
        let decoded = decoded?;
        let mut ids = ctx.reserve_memory("aggregate_replay_partition_ids");
        ids.try_grow(decoded.batch.num_rows().saturating_mul(size_of::<u16>()))?;
        let mut pids = Vec::with_capacity(decoded.batch.num_rows());
        aggregate_replay_chunks(&decoded.batch, ctx, |chunk| {
            let mut route = |key: &[u8]| -> Result<u16> {
                if let Some(radix) = radix {
                    return Ok(radix.partition_of(key, partitions) as u16);
                }
                // At the radix cap, isolate the first key. A remaining partition has
                // strictly fewer keys, and an isolated key is never repartitioned again.
                if let Some(pivot) = &pivot {
                    let other_key = pivot.as_slice() != key;
                    saw_other_key |= other_key;
                    Ok(u16::from(other_key))
                } else {
                    pivot_memory.try_grow(key.len())?;
                    pivot = Some(key.to_vec());
                    Ok(0)
                }
            };
            match key_kind {
                AggregateSpillKey::Columns(columns) => {
                    let (keys, _workspace) =
                        replay_row_keys(&chunk.batch, columns, KeyKind::Bytes, ctx)?;
                    for row in 0..keys.len() {
                        let KeyRef::Bytes(key) = keys.key(row) else {
                            unreachable!("partition routing encodes its keys")
                        };
                        pids.push(route(key)?);
                    }
                }
                AggregateSpillKey::EncodedValue => {
                    let values = chunk
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .unwrap();
                    for row in 0..chunk.num_rows() {
                        pids.push(route(values.value(row))?);
                    }
                }
            }
            Ok(())
        })?;
        write_aggregate_spill_batch(&mut writer, &decoded.batch, &pids, ctx)?;
    }
    if radix.is_none() && !saw_other_key {
        return Err(admission_error.expect("depth-cap replay failed admission"));
    }
    drop(pivot);
    drop(pivot_memory);
    check_aggregate_spill_cancellation(ctx)?;
    let children = writer.finish(ctx.stats)?;
    Ok(children
        .into_iter()
        .enumerate()
        .rev()
        .filter_map(|(id, child)| {
            child.map(|reader| {
                let depth = if radix.is_none() && id == 0 {
                    AggregateSpillDepth::SingleKey
                } else {
                    next_depth
                };
                (depth, reader)
            })
        })
        .collect())
}

fn build_partial_agg_schema(group_types: &[DataType], aggs: &[VecAggSpec]) -> SchemaRef {
    let mut fields = Vec::with_capacity(group_types.len() + aggs.len() * 4);
    for (i, dt) in group_types.iter().enumerate() {
        fields.push(Field::new(format!("g{i}"), dt.to_arrow_type(), true));
    }
    for (i, spec) in aggs.iter().enumerate() {
        match spec.kind {
            AggKind::CountStar | AggKind::Count => {
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::Int64.to_arrow_type(),
                    false,
                ));
            }
            AggKind::Sum => match spec.output_type {
                DataType::Int32 | DataType::Int64 => {
                    fields.push(Field::new(
                        format!("a{i}_shi"),
                        DataType::Int64.to_arrow_type(),
                        true,
                    ));
                    fields.push(Field::new(
                        format!("a{i}_slo"),
                        DataType::UInt64.to_arrow_type(),
                        false,
                    ));
                }
                DataType::UInt64 => {
                    fields.push(Field::new(
                        format!("a{i}_su64"),
                        DataType::UInt64.to_arrow_type(),
                        true,
                    ));
                }
                DataType::Float32 | DataType::Float64 => {
                    fields.push(Field::new(
                        format!("a{i}_sf64"),
                        DataType::VarBytes.to_arrow_type(),
                        true,
                    ));
                }
                other => {
                    fields.push(Field::new(format!("a{i}_s"), other.to_arrow_type(), true));
                }
            },
            AggKind::Avg => {
                fields.push(Field::new(
                    format!("a{i}_ihi"),
                    DataType::Int64.to_arrow_type(),
                    false,
                ));
                fields.push(Field::new(
                    format!("a{i}_ilo"),
                    DataType::UInt64.to_arrow_type(),
                    false,
                ));
                fields.push(Field::new(
                    format!("a{i}_f"),
                    DataType::VarBytes.to_arrow_type(),
                    true,
                ));
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::UInt64.to_arrow_type(),
                    false,
                ));
            }
            AggKind::Min | AggKind::Max => {
                fields.push(Field::new(
                    format!("a{i}_ext"),
                    spec.output_type.to_arrow_type(),
                    true,
                ));
            }
        }
    }
    Arc::new(Schema::new(fields))
}

impl GroupKeyCol {
    /// Slot bytes. [`HashAggTable::group_payload`] covers the strings.
    fn fixed_memory_bytes(&self) -> usize {
        match self {
            Self::Bool(v) => v.capacity().saturating_mul(2),
            Self::Int32(v) => v.capacity().saturating_mul(8),
            Self::Float32(v) => v.capacity().saturating_mul(8),
            Self::Int64(v) | Self::Timestamp(v) => v.capacity().saturating_mul(16),
            Self::UInt64(v) => v.capacity().saturating_mul(16),
            Self::Float64(v) => v.capacity().saturating_mul(16),
            Self::VarChar(v) => v.capacity().saturating_mul(24),
            Self::VarBytes(v) => v.capacity().saturating_mul(24),
        }
    }
}

impl ExtremeCol {
    fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::Bool(v) => v.capacity().saturating_mul(2),
            Self::Int32(v) => v.capacity().saturating_mul(8),
            Self::Float32(v) => v.capacity().saturating_mul(8),
            Self::Int64(v) | Self::Timestamp(v) => v.capacity().saturating_mul(16),
            Self::UInt64(v) => v.capacity().saturating_mul(16),
            Self::Float64(v) => v.capacity().saturating_mul(16),
            Self::VarChar(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter()
                    .map(|o| o.as_ref().map_or(0, String::capacity))
                    .sum::<usize>(),
            ),
            Self::VarBytes(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter()
                    .map(|o| o.as_ref().map_or(0, Vec::capacity))
                    .sum::<usize>(),
            ),
        }
    }
}

fn float_sum_partials(sums: &[Option<Box<ExactFloatSum>>]) -> ArrayRef {
    let block_size =
        aggregate_view_block_size(sums.iter().flatten().map(|_| size_of::<ExactFloatSum>()));
    let mut builder =
        BinaryViewBuilder::with_capacity(sums.len()).with_fixed_block_size(block_size);
    let mut buf = Vec::new();
    for sum in sums {
        if let Some(sum) = sum {
            sum.encode(&mut buf);
            builder.append_value(&buf);
        } else {
            builder.append_null();
        }
    }
    Arc::new(builder.finish())
}

fn merge_float_sum_partials(
    sums: &mut [Option<Box<ExactFloatSum>>],
    array: &dyn Array,
    gids: &[usize],
) -> Result<()> {
    let array = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    for (row, &gid) in gids.iter().enumerate() {
        if array.is_valid(row) {
            let incoming = ExactFloatSum::decode(array.value(row))?;
            if let Some(sum) = &mut sums[gid] {
                sum.merge(&incoming);
            } else {
                sums[gid] = Some(Box::new(incoming));
            }
        }
    }
    Ok(())
}

impl ColAggAcc {
    fn replay_payload_bytes(&self) -> usize {
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => sums
                .iter()
                .flatten()
                .count()
                .saturating_mul(size_of::<ExactFloatSum>()),
            Self::Min(ExtremeCol::VarChar(values)) | Self::Max(ExtremeCol::VarChar(values)) => {
                values.iter().flatten().fold(0usize, |total, value| {
                    total.saturating_add(value.capacity())
                })
            }
            Self::Min(ExtremeCol::VarBytes(values)) | Self::Max(ExtremeCol::VarBytes(values)) => {
                values.iter().flatten().fold(0usize, |total, value| {
                    total.saturating_add(value.capacity())
                })
            }
            _ => 0,
        }
    }

    fn incoming_partial_payload_bytes(
        &self,
        batch: &RecordBatch,
        col: &mut usize,
        row_keys: &BatchKeys,
        group_of: impl Fn(KeyRef<'_>) -> Option<usize>,
    ) -> Result<usize> {
        let start = *col;
        *col += match self {
            Self::SumI64 { .. } => 2,
            Self::Avg { .. } => 4,
            _ => 1,
        };
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => {
                let offset = if matches!(self, Self::Avg { .. }) {
                    2
                } else {
                    0
                };
                let partials = batch.column(start + offset);
                if partials.null_count() == partials.len() {
                    return Ok(0);
                }
                let needs_payload = row_keys.new_keys(
                    |key| group_of(key).is_some_and(|gid| sums[gid].is_some()),
                    |row| partials.is_valid(row),
                );
                Ok(needs_payload
                    .count()
                    .saturating_mul(size_of::<ExactFloatSum>()))
            }
            Self::Min(_) | Self::Max(_) => Ok((0..batch.num_rows()).fold(0usize, |total, row| {
                total.saturating_add(spill_view_value(batch.column(start).as_ref(), row).len())
            })),
            _ => Ok(0),
        }
    }

    fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::CountStar(v) | Self::Count(v) => v.capacity().saturating_mul(8),
            Self::SumI64 { sums, seen } => sums
                .capacity()
                .saturating_mul(16)
                .saturating_add(seen.capacity()),
            Self::SumU64 { sums, seen } => sums
                .capacity()
                .saturating_mul(8)
                .saturating_add(seen.capacity()),
            Self::SumF64(sums) => sums
                .capacity()
                .saturating_mul(size_of::<Option<Box<ExactFloatSum>>>())
                .saturating_add(self.replay_payload_bytes()),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => int_sums
                .capacity()
                .saturating_mul(16)
                .saturating_add(
                    float_sums
                        .capacity()
                        .saturating_mul(size_of::<Option<Box<ExactFloatSum>>>()),
                )
                .saturating_add(counts.capacity().saturating_mul(8))
                .saturating_add(self.replay_payload_bytes()),
            Self::Min(e) | Self::Max(e) => e.estimated_memory_bytes(),
        }
    }

    /// Append partial arrays for groups `[start..end)` by reference (bounded spill conversion).
    fn append_partial_arrays_range(&self, start: usize, end: usize, out: &mut Vec<ArrayRef>) {
        let split_i128 = |sums: &[i128]| {
            let mut his = Vec::with_capacity(sums.len());
            let mut los = Vec::with_capacity(sums.len());
            for &s in sums {
                his.push((s >> 64) as i64);
                los.push(s as u64);
            }
            (his, los)
        };
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                out.push(Arc::new(Int64Array::from(v[start..end].to_vec())));
            }
            Self::SumI64 { sums, seen } => {
                let seen = &seen[start..end];
                let (mut his, mut los) = split_i128(&sums[start..end]);
                for (row, &has) in seen.iter().enumerate() {
                    if !has {
                        his[row] = 0;
                        los[row] = 0;
                    }
                }
                let nulls = build_seen_nulls(seen);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), nulls)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen[start..end]);
                out.push(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(sums[start..end].to_vec()),
                    nulls,
                )));
            }
            Self::SumF64(sums) => out.push(float_sum_partials(&sums[start..end])),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let (his, los) = split_i128(&int_sums[start..end]);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), None)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
                out.push(float_sum_partials(&float_sums[start..end]));
                out.push(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(counts[start..end].to_vec()),
                    None,
                )));
            }
            Self::Min(e) | Self::Max(e) => out.push(e.arrow_array_range(start, end)),
        }
    }

    /// Heap payload bytes of groups `[start..end)` (see [`Self::replay_payload_bytes`]).
    fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => sums[start..end]
                .iter()
                .flatten()
                .count()
                .saturating_mul(size_of::<ExactFloatSum>()),
            Self::Min(e) | Self::Max(e) => e.payload_bytes_range(start, end),
            _ => 0,
        }
    }

    fn append_partial_arrays(self, out: &mut Vec<ArrayRef>) {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(v), None)));
            }
            Self::SumI64 { sums, seen } => {
                let n = sums.len();
                let mut his = Vec::with_capacity(n);
                let mut los = Vec::with_capacity(n);
                for (s, &has) in sums.into_iter().zip(seen.iter()) {
                    if has {
                        his.push((s >> 64) as i64);
                        los.push(s as u64);
                    } else {
                        his.push(0);
                        los.push(0);
                    }
                }
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), nulls)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(sums), nulls)));
            }
            Self::SumF64(sums) => out.push(float_sum_partials(&sums)),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let mut his = Vec::with_capacity(int_sums.len());
                let mut los = Vec::with_capacity(int_sums.len());
                for s in int_sums {
                    his.push((s >> 64) as i64);
                    los.push(s as u64);
                }
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), None)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
                out.push(float_sum_partials(&float_sums));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(counts), None)));
            }
            Self::Min(e) | Self::Max(e) => {
                out.push(e.into_arrow_array());
            }
        }
    }

    fn merge_partial_columns(
        &mut self,
        batch: &RecordBatch,
        col_cursor: &mut usize,
        gids: &[usize],
    ) -> Result<()> {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                *col_cursor += 1;
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    v[gid] += vals[i];
                }
            }
            Self::SumI64 { sums, seen } => {
                let hi = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let lo = batch
                    .column(*col_cursor + 1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 2;
                let hi_vals = hi.values();
                let lo_vals = lo.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if hi.is_null(i) {
                        continue;
                    }
                    let partial = ((hi_vals[i] as i128) << 64) | (lo_vals[i] as i128);
                    sums[gid] = sums[gid]
                        .checked_add(partial)
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumU64 { sums, seen } => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 1;
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] = sums[gid]
                        .checked_add(vals[i])
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumF64(sums) => {
                merge_float_sum_partials(sums, batch.column(*col_cursor).as_ref(), gids)?;
                *col_cursor += 1;
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let hi = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let lo = batch
                    .column(*col_cursor + 1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let f = batch.column(*col_cursor + 2);
                let c = batch
                    .column(*col_cursor + 3)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 4;
                let hi_v = hi.values();
                let lo_v = lo.values();
                let c_v = c.values();
                merge_float_sum_partials(float_sums, f.as_ref(), gids)?;
                for (i, &gid) in gids.iter().enumerate() {
                    let isum = ((hi_v[i] as i128) << 64) | (lo_v[i] as i128);
                    int_sums[gid] += isum;
                    counts[gid] += c_v[i];
                }
            }
            Self::Min(ext) => {
                let a = batch.column(*col_cursor);
                *col_cursor += 1;
                ext.update_from_array(a.as_ref(), gids, true);
            }
            Self::Max(ext) => {
                let a = batch.column(*col_cursor);
                *col_cursor += 1;
                ext.update_from_array(a.as_ref(), gids, false);
            }
        }
        Ok(())
    }
}

/// Per-worker / global columnar hash-aggregate table.
pub struct HashAggTable {
    /// Group ids by key. Empty for an aggregate without GROUP BY, whose only group is 0.
    index: GroupIndex,
    group_cols: Vec<GroupKeyCol>,
    /// Heap bytes of the strings in `group_cols`.
    group_payload: usize,
    accs: Vec<ColAggAcc>,
    num_groups: usize,
    distinct: DistinctAggregateKeys,
    needs_distinct_group_presence: bool,
}

struct DistinctReductionMemory<'a> {
    table: &'a mut MemoryReservation,
    key: &'a mut MemoryReservation,
    partial_columns: usize,
}

impl HashAggTable {
    fn new(group_types: &[DataType], aggs: &[VecAggSpec]) -> Self {
        Self {
            index: GroupIndex::new(KeyKind::for_types(group_types)),
            group_payload: 0,
            group_cols: group_types.iter().map(|&dt| GroupKeyCol::new(dt)).collect(),
            accs: aggs.iter().map(ColAggAcc::new).collect(),
            num_groups: 0,
            distinct: DistinctAggregateKeys::default(),
            needs_distinct_group_presence: false,
        }
    }

    fn estimated_memory_bytes(&self) -> usize {
        let columns = self
            .group_cols
            .iter()
            .map(GroupKeyCol::fixed_memory_bytes)
            .chain(self.accs.iter().map(ColAggAcc::estimated_memory_bytes))
            .fold(0usize, usize::saturating_add);
        self.index
            .memory_bytes()
            .saturating_add(self.group_payload)
            .saturating_add(columns)
    }

    /// The group of `key`, if it has one.
    fn group_of(&self, key: KeyRef<'_>) -> Option<usize> {
        if self.group_cols.is_empty() {
            (self.num_groups != 0).then_some(0)
        } else {
            self.index.get(key)
        }
    }

    /// Group id of every row of `keys`, adding the missing groups with the values of `columns`.
    /// The caller has admitted the growth, or charges the table afterwards.
    fn assign_groups(&mut self, columns: &[ArrayRef], keys: &BatchKeys) -> Result<Vec<usize>> {
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            return Ok(vec![0; keys.len()]);
        }
        let readers = columns
            .iter()
            .map(|column| ColumnReader::from_array(column.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let Self {
            index,
            group_cols,
            group_payload,
            accs,
            ..
        } = self;
        let mut gids = Vec::with_capacity(keys.len());
        index.assign(keys, &mut gids, |row| {
            for (column, reader) in group_cols.iter_mut().zip(&readers) {
                *group_payload += column.push_value(reader.get(row))?;
            }
            for acc in accs.iter_mut() {
                acc.push_empty_group();
            }
            Ok(())
        })?;
        self.num_groups = self.index.len();
        Ok(gids)
    }

    fn ensure_ungrouped_slot(&mut self) {
        if self.num_groups == 0 {
            for acc in &mut self.accs {
                acc.push_empty_group();
            }
            self.num_groups = 1;
        }
    }

    fn into_partial_batch(self, partial_schema: &SchemaRef) -> Result<ExecBatch> {
        let HashAggTable {
            index,
            group_cols,
            accs,
            num_groups,
            distinct,
            ..
        } = self;
        debug_assert!(distinct.is_empty());
        drop(index);
        let rb = if partial_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(partial_schema), num_groups)?
        } else {
            let mut cols = Vec::with_capacity(partial_schema.fields().len());
            for gcol in group_cols {
                cols.push(gcol.into_arrow_array());
            }
            for acc in accs {
                acc.append_partial_arrays(&mut cols);
            }
            RecordBatch::try_new(Arc::clone(partial_schema), cols)?
        };
        Ok(ExecBatch::new(rb))
    }

    fn merge_partial_batch(
        &mut self,
        batch: &RecordBatch,
        res: &mut MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let g = self.group_cols.len();
        let (row_keys, workspace) = replay_row_keys(batch, g, self.index.kind(), ctx)?;
        let mut col = g;
        let payload = self.accs.iter().try_fold(0usize, |total, acc| {
            Ok::<_, Error>(total.saturating_add(acc.incoming_partial_payload_bytes(
                batch,
                &mut col,
                &row_keys,
                |key| self.group_of(key),
            )?))
        })?;
        self.admit_groups(&batch.columns()[..g], &row_keys, payload, res)?;
        let gids = self.assign_groups(&batch.columns()[..g], &row_keys)?;
        drop((row_keys, workspace));
        let mut col_cursor = g;
        for acc in &mut self.accs {
            acc.merge_partial_columns(batch, &mut col_cursor, &gids)?;
        }
        let live = self.replay_live_bytes();
        debug_assert!(live <= res.reserved());
        res.shrink(res.reserved().saturating_sub(live));
        Ok(())
    }

    fn update_distinct_query(
        &mut self,
        groups: &RecordBatch,
        args: &mut [Option<ColumnarValue>],
        aggs: &[VecAggSpec],
        res: &mut MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = groups.num_rows();
        let (keys, scratch) =
            replay_row_keys(groups, groups.num_columns(), self.index.kind(), ctx)?;
        let mut payload = 0usize;
        for ((acc, spec), arg) in self.accs.iter().zip(aggs).zip(args.iter()) {
            if spec.needs_distinct_set() {
                continue;
            }
            match (acc, arg) {
                (
                    ColAggAcc::SumF64(sums)
                    | ColAggAcc::Avg {
                        float_sums: sums, ..
                    },
                    Some(arg),
                ) => {
                    if spec.kind == AggKind::Avg
                        && matches!(
                            arg.data_type(),
                            Some(DataType::Int32 | DataType::Int64 | DataType::UInt64)
                        )
                    {
                        continue;
                    }
                    let new = keys
                        .new_keys(
                            |key| self.group_of(key).is_some_and(|gid| sums[gid].is_some()),
                            |row| columnar_is_valid(arg, row),
                        )
                        .count();
                    payload =
                        payload.saturating_add(new.saturating_mul(size_of::<ExactFloatSum>()));
                }
                (ColAggAcc::Min(_) | ColAggAcc::Max(_), Some(arg)) => {
                    for row in 0..n {
                        payload = payload.saturating_add(columnar_payload_bytes(arg, row));
                    }
                }
                _ => {}
            }
        }
        self.admit_groups(groups.columns(), &keys, payload, res)?;
        let gids = self.assign_groups(groups.columns(), &keys)?;
        drop((keys, scratch));
        if !self.needs_distinct_group_presence && aggs.iter().all(VecAggSpec::needs_distinct_set) {
            self.needs_distinct_group_presence = (0..n).any(|row| {
                args.iter()
                    .flatten()
                    .all(|arg| !columnar_is_valid(arg, row))
            });
        }
        for ((acc, spec), arg) in self.accs.iter_mut().zip(aggs).zip(args) {
            if !spec.needs_distinct_set() {
                acc.update_batch(arg.take(), &gids, n)?;
            }
        }
        let live = self.replay_live_bytes();
        debug_assert!(live <= res.reserved());
        res.shrink(res.reserved().saturating_sub(live));
        Ok(())
    }

    fn reduce_distinct_key(
        &mut self,
        key: &[u8],
        admission: Option<DistinctReductionMemory<'_>>,
    ) -> Result<()> {
        let mut data = key;
        let group_bytes = read_u32(&mut data)? as usize;
        let mut encoded_group = read_slice(&mut data, group_bytes)?;
        let mut group = Vec::with_capacity(self.group_cols.len());
        for _ in &self.group_cols {
            group.push(Value::decode(&mut encoded_group)?);
        }
        if !encoded_group.is_empty() {
            return Err(Error::InvalidSchema(
                "invalid DISTINCT aggregate group key".into(),
            ));
        }
        let ordered_bytes = group.iter().fold(0usize, |bytes, value| {
            let width = match value {
                Value::VarChar(value) => ordered_view_bytes(value.as_bytes()),
                Value::VarBytes(value) => ordered_view_bytes(value),
                _ => 9,
            };
            bytes.saturating_add(width)
        });
        let mut ordered = Vec::with_capacity(ordered_bytes);
        for value in &group {
            encode_value_ordered(value, true, false, &mut ordered);
        }
        let index = read_u32(&mut data)? as usize;
        let Some(acc) = self.accs.get(index) else {
            return Err(Error::InvalidSchema(
                "DISTINCT aggregate index is out of bounds".into(),
            ));
        };
        // COUNT only needs the identity of the value. In particular, a wide
        // byte-view argument need not be decoded into another owned buffer.
        let value = if matches!(acc, ColAggAcc::Count(_)) {
            Value::Null
        } else {
            let value = Value::decode(&mut data)?;
            if !data.is_empty() || matches!(value, Value::Null) {
                return Err(Error::InvalidSchema(
                    "invalid DISTINCT aggregate argument".into(),
                ));
            }
            value
        };
        let key = match (self.index.kind(), group.as_slice()) {
            (KeyKind::Fixed, [value]) => KeyRef::from_value(value)?,
            _ => KeyRef::Bytes(&ordered),
        };
        let gid = self.group_of(key);
        let needs_float = match acc {
            ColAggAcc::SumF64(sums) => gid.is_none_or(|gid| sums[gid].is_none()),
            ColAggAcc::Avg { float_sums, .. } => {
                !matches!(value, Value::Int32(_) | Value::Int64(_) | Value::UInt64(_))
                    && gid.is_none_or(|gid| float_sums[gid].is_none())
            }
            _ => false,
        };
        if let Some(DistinctReductionMemory {
            table: res,
            key: scratch,
            partial_columns,
        }) = admission
        {
            let float_bytes = if needs_float {
                size_of::<ExactFloatSum>()
            } else {
                0
            };
            let mut growth = float_bytes;
            let mut retire = 0;
            let mut moved = 0;
            let mut group_payload = 0usize;
            if gid.is_none() {
                let fixed = self.replay_fixed_bytes(self.num_groups);
                let next = self.replay_fixed_bytes(self.num_groups + 1);
                if next > fixed {
                    growth = growth.saturating_add(next);
                    retire = fixed;
                }
                // The decoded group becomes owned table data. The arena copies its key.
                group_payload = group.iter().fold(0usize, |bytes, value| {
                    bytes.saturating_add(distinct_keys::value_payload_bytes(value))
                });
                moved = group_payload;
                growth =
                    growth.saturating_add(self.index.arena_growth(key.byte_len(), key.byte_len()));
            }
            // Leave enough memory to materialize the reduced table even if
            // the next unique key is rejected at the hard limit.
            growth = growth.saturating_add(partial_materialization_bytes(
                partial_columns,
                usize::from(gid.is_none()),
                group_payload.saturating_add(float_bytes),
                self.num_groups == 0,
            ));
            res.try_grow(growth)?;
            res.absorb(&mut scratch.split_off(moved));
            let gid = match gid {
                Some(gid) => gid,
                None => {
                    if !self.group_cols.is_empty() {
                        self.index.reserve(1, key.byte_len(), key.byte_len())?;
                        self.index.insert(key)?;
                    }
                    self.push_distinct_group(group)?
                }
            };
            self.accs[index].add_distinct_argument(gid, value)?;
            res.shrink(retire);
            return Ok(());
        }
        let gid =
            gid.ok_or_else(|| Error::InvalidSchema("DISTINCT aggregate group is missing".into()))?;
        self.accs[index].add_distinct_argument(gid, value)
    }

    fn push_distinct_group(&mut self, values: Vec<Value>) -> Result<usize> {
        let gid = self.num_groups;
        self.num_groups += 1;
        for (column, value) in self.group_cols.iter_mut().zip(values) {
            self.group_payload += column.push_value(value)?;
        }
        for acc in &mut self.accs {
            acc.push_empty_group();
        }
        Ok(gid)
    }

    /// Admit the growth of adding the missing groups of `row_keys`, then size the index for it.
    fn admit_groups(
        &mut self,
        columns: &[ArrayRef],
        row_keys: &BatchKeys,
        payload: usize,
        res: &mut MemoryReservation,
    ) -> Result<()> {
        let mut new_groups = 0usize;
        let mut key_bytes = 0usize;
        let mut widest = 0usize;
        let mut group_bytes = 0usize;
        for (row, key) in row_keys.new_keys(|key| self.group_of(key).is_some(), |_| true) {
            new_groups += 1;
            key_bytes = key_bytes.saturating_add(key.byte_len());
            widest = widest.max(key.byte_len());
            group_bytes = columns.iter().fold(group_bytes, |total, col| {
                total.saturating_add(spill_view_value(col.as_ref(), row).len())
            });
        }
        let fixed = self.replay_fixed_bytes(self.num_groups);
        let next_fixed = self.replay_fixed_bytes(self.num_groups.saturating_add(new_groups));
        // Keep room for the previous allocation during a geometric resize.
        let fixed_growth = if next_fixed > fixed { next_fixed } else { 0 };
        res.try_grow(
            fixed_growth
                .saturating_add(self.index.arena_growth(key_bytes, widest))
                .saturating_add(group_bytes)
                .saturating_add(payload),
        )?;
        if new_groups > 0 && !self.group_cols.is_empty() {
            self.index.reserve(new_groups, key_bytes, widest)?;
        }
        Ok(())
    }

    fn replay_fixed_bytes(&self, groups: usize) -> usize {
        // The index, and one slot in each group/aggregate column. 48 bytes covers each
        // aggregate's fixed slot, including the optional float-sum pointer and the
        // integer/count columns of AVG. The float-sum allocation is charged as replay payload.
        let per_group = self
            .group_cols
            .len()
            .saturating_mul(24)
            .saturating_add(self.accs.len().saturating_mul(48));
        self.index
            .fixed_bytes(groups)
            .saturating_add(id_capacity(groups).saturating_mul(per_group))
    }

    /// Variable-length payload bytes of ordinary partials for groups `[start..end)`.
    fn partial_payload_bytes_range(&self, start: usize, end: usize) -> usize {
        let groups = self.group_cols.iter().fold(0usize, |total, col| {
            total.saturating_add(col.payload_bytes_range(start, end))
        });
        self.accs.iter().fold(groups, |total, acc| {
            total.saturating_add(acc.payload_bytes_range(start, end))
        })
    }

    /// Materialize ordinary partials for groups `[start..end)` by reference, leaving the table
    /// intact.
    fn partial_batch_range(
        &self,
        partial_schema: &SchemaRef,
        start: usize,
        end: usize,
    ) -> Result<ExecBatch> {
        debug_assert!(self.distinct.is_empty());
        let rb = if partial_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(partial_schema), end - start)?
        } else {
            let mut cols = Vec::with_capacity(partial_schema.fields().len());
            for gcol in &self.group_cols {
                cols.push(gcol.arrow_array_range(start, end));
            }
            for acc in &self.accs {
                acc.append_partial_arrays_range(start, end, &mut cols);
            }
            RecordBatch::try_new(Arc::clone(partial_schema), cols)?
        };
        Ok(ExecBatch::new(rb))
    }

    fn replay_live_bytes(&self) -> usize {
        self.accs.iter().fold(
            self.replay_fixed_bytes(self.num_groups)
                .saturating_add(self.index.arena_bytes())
                .saturating_add(self.group_payload),
            |total, acc| total.saturating_add(acc.replay_payload_bytes()),
        )
    }

    fn admit_replay_output(&self, res: &mut MemoryReservation) -> Result<usize> {
        let columns = self.group_cols.len().saturating_add(self.accs.len()).max(1);
        let mut payload = self.group_payload;
        let mut float_scratch = 0;
        for acc in &self.accs {
            match acc {
                ColAggAcc::Min(_) | ColAggAcc::Max(_) => {
                    payload = payload.saturating_add(acc.replay_payload_bytes());
                }
                ColAggAcc::SumF64(sums)
                | ColAggAcc::Avg {
                    float_sums: sums, ..
                } if sums.iter().any(Option::is_some) => {
                    float_scratch = float_scratch.max(size_of::<ExactFloatSum>());
                }
                _ => {}
            }
        }
        let output = columns
            .saturating_mul(384usize.saturating_add(self.num_groups.saturating_mul(64)))
            .saturating_add(payload.saturating_mul(3))
            .saturating_add(float_scratch);
        // Conversion discards the canonical keys before allocating Arrow arrays.
        res.try_grow(output.saturating_sub(self.index.arena_bytes()))?;
        Ok(output)
    }

    fn finalize_to_spool(
        self,
        output_schema: &SchemaRef,
        output: &SpoolBuffer,
        mut replay_memory: Option<(&mut MemoryReservation, usize)>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if self.num_groups == 0 {
            return Ok(());
        }
        let HashAggTable {
            index,
            group_cols,
            accs,
            num_groups,
            distinct,
            ..
        } = self;
        debug_assert!(distinct.is_empty());
        drop(index);
        let mut output_memory = replay_memory
            .as_mut()
            .map(|(res, bytes)| res.split_off(*bytes));

        let full_batch = if output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(output_schema), num_groups)?
        } else {
            let mut cols = Vec::with_capacity(group_cols.len() + accs.len());
            for gcol in group_cols {
                cols.push(gcol.into_arrow_array());
            }
            for acc in accs {
                cols.push(acc.into_arrow_array()?);
            }
            RecordBatch::try_new(Arc::clone(output_schema), cols)?
        };

        if let Some((res, _)) = replay_memory {
            res.release_all();
        }
        if let Some(res) = &mut output_memory {
            let live = record_batch_memory_bytes(&full_batch);
            // Resize `output_memory` to the exact materialized output footprint without ever
            // releasing live coverage on failure (`F-009`).
            res.resize(live)?;
        }

        let chunk = ctx.target_batch_size().max(1);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let total_rows = full_batch.num_rows();
        if total_rows <= chunk && record_batch_memory_bytes(&full_batch) <= byte_budget {
            let mut eb = ExecBatch::new(full_batch);
            if let Some(res) = output_memory {
                eb = eb.attach_reservation(res);
            }
            output.push_batch_checked(eb, ctx)?;
            return Ok(());
        }
        let full_eb = ExecBatch::new(full_batch);
        let sizer = BatchRowSizer::from_exec_batch(&full_eb);
        let mut offset = 0usize;
        while offset < total_rows {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (mut len, _) = sizer.next_chunk(offset, chunk, byte_budget);
            len = len.max(1);
            // Pre-admit each detached chunk before allocating its buffers (`F-009`).
            let (detached, chunk_res) = loop {
                let peak = full_eb.exact_detached_peak_bytes(offset, len);
                let mut res = ctx.reserve_memory("hash_agg_output_chunk");
                match res.try_grow(peak) {
                    Ok(_) => {
                        let d = full_eb.detach_rows(offset, len)?;
                        res.resize(exec_batch_memory_bytes(&d))?;
                        break (d, res);
                    }
                    Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                        len = (len / 2).max(1);
                    }
                    Err(err) => return Err(err),
                }
            };
            output.push_batch_checked(detached.attach_reservation(chunk_res), ctx)?;
            offset += len;
        }
        drop(full_eb);
        drop(output_memory);
        Ok(())
    }

    fn merge_from(&mut self, other: HashAggTable, ctx: &ExecContext<'_>) -> Result<()> {
        if other.num_groups == 0 {
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.num_groups == 0 {
            *self = other;
            return Ok(());
        }
        let HashAggTable {
            mut index,
            mut group_cols,
            mut accs,
            num_groups,
            distinct,
            needs_distinct_group_presence,
            ..
        } = other;
        self.needs_distinct_group_presence |= needs_distinct_group_presence;
        self.distinct.merge_admitted(distinct, ctx)?;
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(0, src_acc, 0)?;
            }
            return Ok(());
        }
        debug_assert_eq!(index.len(), num_groups);
        index.release_slots();
        for src_gid in 0..num_groups {
            if src_gid & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (dst_gid, new) = self.index.insert(index.key(src_gid))?;
            if new {
                self.num_groups += 1;
                for (dst_col, src_col) in self.group_cols.iter_mut().zip(group_cols.iter_mut()) {
                    self.group_payload += dst_col.push_from(src_col, src_gid);
                }
                for acc in &mut self.accs {
                    acc.push_empty_group();
                }
            }
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(dst_gid, src_acc, src_gid)?;
            }
        }
        Ok(())
    }
}

fn aggregate_distinct_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "val",
        DataType::VarBytes.to_arrow_type(),
        false,
    )]))
}

pub struct HashAggLocal {
    table: HashAggTable,
    reservation: MemoryReservation,
    /// This worker's protected progress credit for DISTINCT aggregation (A1.2.4): enough for a
    /// single-row update and its drain. It is funded before the worker retains state and spent
    /// only when a single row is refused after the local state has been drained, so another
    /// worker holding the memory cannot starve this one. `None` until the first batch.
    progress: Option<SpillWorkspace>,
}

/// Vectorized `HashAggregate` pipeline breaker with radix-partitioned partial-aggregate spill,
/// writing its finalized output into a [`SpoolBuffer`].
pub struct HashAggregateSink {
    group_by: Vec<VecExpr>,
    group_types: Vec<DataType>,
    aggs: Vec<VecAggSpec>,
    output_schema: SchemaRef,
    group_schema: SchemaRef,
    partial_schema: SchemaRef,
    hasher: PartitionHasher,
    spilled: AtomicBool,
    partitioner: Mutex<Option<RadixPartitionWriter>>,
    distinct_schema: SchemaRef,
    distinct_part: Mutex<Option<RadixPartitionWriter>>,
    global: Mutex<(HashAggTable, Option<MemoryReservation>)>,
    output: Arc<SpoolBuffer>,
}

#[cfg(test)]
std::thread_local! {
    static TEST_BEFORE_AGG_SPILL_CONVERT_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn set_test_before_agg_spill_convert_hook(hook: Option<Box<dyn FnMut()>>) {
    TEST_BEFORE_AGG_SPILL_CONVERT_HOOK.with(|slot| {
        *slot.borrow_mut() = hook;
    });
}

/// Largest range a drain converts without admitting memory for its scatter.
const MIN_ADMITTED_SCATTER_ROWS: usize = 256;

/// Bytes that let a radix writer gather and stage all `rows` of a `batch_bytes` batch: one copy
/// of the rows, the array headers of every partition, and the routing indices of one step.
fn scatter_workspace_bytes(batch_bytes: usize, rows: usize, partitions: usize) -> usize {
    batch_bytes
        .saturating_add(partitions.saturating_mul(2048))
        .saturating_add(rows.min(4096).saturating_mul(40))
}

impl HashAggregateSink {
    pub fn new(
        group_by: Vec<VecExpr>,
        group_types: Vec<DataType>,
        aggs: Vec<VecAggSpec>,
        output_schema: SchemaRef,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        let global = HashAggTable::new(&group_types, &aggs);
        let partial_schema = build_partial_agg_schema(&group_types, &aggs);
        let group_schema = Arc::new(Schema::new(
            partial_schema.fields()[..group_types.len()].to_vec(),
        ));
        Self {
            group_by,
            group_types,
            aggs,
            output_schema,
            group_schema,
            partial_schema,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            distinct_schema: aggregate_distinct_schema(),
            distinct_part: Mutex::new(None),
            global: Mutex::new((global, None)),
            output,
        }
    }

    fn spill_table_to_partitioner(
        &self,
        table: HashAggTable,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.write_ordinary_partials(table, memory, ctx)
    }

    /// Convert an ordinary (non-DISTINCT) group table into partial rows and scatter them into
    /// the radix partitioner while `memory` keeps every live table buffer charged (`F-009`).
    ///
    /// The whole table is converted at once when `table + partial materialization` fits (after
    /// flushing staged writer blocks); otherwise it is split into group ranges, pre-admitting
    /// each split's new vectors, and each range converts and writes under its own admitted
    /// workspace. Refusal of a single group's conversion is a hard `MemoryLimitExceeded`.
    fn write_ordinary_partials(
        &self,
        mut table: HashAggTable,
        mut memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if table.num_groups == 0 {
            return Ok(());
        }
        check_aggregate_spill_cancellation(ctx)?;
        #[cfg(test)]
        TEST_BEFORE_AGG_SPILL_CONVERT_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook();
            }
        });
        let mut guard = self.partitioner.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let pw = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.partial_schema),
                false,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_agg_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
            .with_compact_index()
        });
        // Only routing reads the keys. Route every group first, then free the whole index: it
        // becomes the workspace that conversion and the writer need when no other memory is
        // free. Two bytes per group replace its slots, so the charge covers both (`F-009`).
        table.index.release_slots();
        let part_ids = self.partition_ids(pw, &table);
        table.index = GroupIndex::new(table.index.kind());
        let ids_bytes = part_ids.capacity().saturating_mul(size_of::<u16>());
        let _ids_memory = memory.split_off(ids_bytes.min(memory.reserved()));
        let live = table.estimated_memory_bytes();

        let columns = self.partial_schema.fields().len();
        let n = table.num_groups;
        let materialize = partial_materialization_bytes(
            columns,
            n,
            table.partial_payload_bytes_range(0, n),
            true,
        );
        // The charge of the dropped index pays for the conversion first. Returning it to the
        // manager before asking again would let competing workers take it, and leave this drain
        // converting tiny ranges into tiny blocks.
        let needed = live.saturating_add(materialize);
        memory.shrink(memory.reserved().saturating_sub(needed));
        let missing = needed.saturating_sub(memory.reserved());
        let mut admitted = memory.try_grow(missing);
        if matches!(admitted, Err(Error::MemoryLimitExceeded { .. })) {
            pw.flush_all_staged(ctx.stats)?;
            admitted = memory.try_grow(missing);
            if matches!(admitted, Err(Error::MemoryLimitExceeded { .. })) {
                // This is the only nested spill lock. The DISTINCT write
                // path releases its lock before writing ordinary partials.
                if let Some(writer) = self.distinct_part.lock().unwrap().as_mut() {
                    check_aggregate_spill_cancellation(ctx)?;
                    writer.flush_all_staged(ctx.stats)?;
                }
                admitted = memory.try_grow(missing);
            }
        }
        match admitted {
            Ok(_) => {
                // Whole-table conversion moves accumulator vectors into Arrow buffers.
                let partial_batch = table.into_partial_batch(&self.partial_schema)?;
                self.scatter_partials(pw, partial_batch, &part_ids, memory, ctx)?;
            }
            Err(Error::MemoryLimitExceeded { .. }) if n > 1 => {
                // Bounded fallback: convert group ranges by reference while `memory` keeps the
                // intact table charged, so the extra peak is one admitted range (`F-009`). What
                // the index left is lent to the ranges and their writes when they are refused.
                let spare = memory.reserved().saturating_sub(live);
                let mut workspace = SpillWorkspace::new(&memory, "hash_agg_spill_workspace");
                workspace.fund_from(&mut memory, spare)?;
                let mut offset = 0usize;
                let mut chunk = n / 2;
                workspace.drain(|| -> Result<()> {
                    while offset < n {
                        check_aggregate_spill_cancellation(ctx)?;
                        let end = offset.saturating_add(chunk).min(n);
                        let range_bytes = partial_materialization_bytes(
                            columns,
                            end - offset,
                            table.partial_payload_bytes_range(offset, end),
                            true,
                        );
                        // A range also needs room for its scatter, or the writer falls back to
                        // single rows. Only a small range may go without.
                        let rows = end - offset;
                        let scatter_bytes = match rows > MIN_ADMITTED_SCATTER_ROWS {
                            true => scatter_workspace_bytes(range_bytes, rows, pw.num_partitions()),
                            false => 0,
                        };
                        let mut range_res = memory.sibling("hash_agg_spill_range");
                        match range_res.try_grow(range_bytes.saturating_add(scatter_bytes)) {
                            Ok(_) => {
                                let partial_batch =
                                    table.partial_batch_range(&self.partial_schema, offset, end)?;
                                let ids = &part_ids[offset..end];
                                self.scatter_partials(pw, partial_batch, ids, range_res, ctx)?;
                                offset = end;
                            }
                            // Earlier ranges may hold the memory as staged rows.
                            Err(Error::MemoryLimitExceeded { .. })
                                if pw.flush_all_staged(ctx.stats)? => {}
                            Err(Error::MemoryLimitExceeded { .. }) if end - offset > 1 => {
                                chunk = ((end - offset) / 2).max(1);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Ok(())
                })?;
                workspace.release();
                drop(table);
                drop(memory);
            }
            Err(error) => return Err(error),
        }
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }

    /// Partition of every group of `table`.
    fn partition_ids(&self, pw: &RadixPartitionWriter, table: &HashAggTable) -> Vec<u16> {
        let p_count = pw.num_partitions();
        let Some(&key_type) = self.group_types.first() else {
            return vec![self.hasher.partition_of(&[], p_count) as u16; table.num_groups];
        };
        let mut typed = Vec::with_capacity(9);
        (0..table.num_groups)
            .map(|gid| {
                let key = table.index.key(gid);
                let bytes = key.canonical(key_type, &mut typed);
                self.hasher.partition_of(bytes, p_count) as u16
            })
            .collect()
    }

    /// Scatter materialized partials into the radix writer. `res` covers `partial_batch`
    /// and any retired table bytes, and the caller charges `part_ids`; spare coverage up to the writer's scratch need
    /// is lent to the writer and the rest returns to the manager first.
    fn scatter_partials(
        &self,
        pw: &mut RadixPartitionWriter,
        partial_batch: ExecBatch,
        part_ids: &[u16],
        mut res: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let live = exec_batch_memory_bytes(&partial_batch);
        debug_assert!(live <= res.reserved());
        let max_row = (0..partial_batch.num_rows())
            .map(|row| spill_gather_row_bytes(&partial_batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or_default();
        let write_bytes = spill_write_row_headroom(partial_batch.num_columns(), max_row)
            .max(spill_schema_bytes(&self.partial_schema));
        let rows = partial_batch.num_rows();
        let index_bytes = rows.saturating_mul(size_of::<BlockIndexEntry>());
        // Writing one row comes first. Then lend retired table capacity to the scatter, so that
        // it can stage whole partitions while competing workers hold the rest. Index entries for
        // blocks of single rows come last, because a funded scatter writes few blocks.
        let spare = res.reserved().saturating_sub(live);
        let mut workspace = res.split_off(spare.min(write_bytes));
        let spare = spare - workspace.reserved();
        let gather = scatter_workspace_bytes(live, rows, pw.num_partitions()).min(spare);
        let mut lent = SpillWorkspace::new(&res, "hash_agg_scatter");
        lent.fund_from(&mut res, gather)?;
        workspace.absorb(&mut res.split_off((spare - gather).min(index_bytes)));
        res.shrink(res.reserved().saturating_sub(live));
        lent.drain(|| {
            pw.write_batch_by_partitions_with_workspace(
                &partial_batch,
                part_ids,
                ctx.stats,
                workspace,
            )
        })?;
        lent.release();
        drop(partial_batch);
        drop(res);
        Ok(())
    }

    fn has_distinct_keys(&self) -> bool {
        self.aggs.iter().any(VecAggSpec::needs_distinct_set)
    }

    /// Whether spilling `local` would release its charge. A global aggregate without
    /// DISTINCT keeps one group that the partitioner cannot take.
    fn relievable(&self, local: &HashAggLocal) -> bool {
        local.table.num_groups != 0 && (!self.group_by.is_empty() || self.has_distinct_keys())
    }

    fn spill_distinct_keys(
        &self,
        keys: DistinctAggregateKeys,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut guard = self.distinct_part.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let writer = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.distinct_schema),
                false,
                choose_partition_count(budget),
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_agg_distinct_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
            .with_compact_index()
        });
        keys.spill(writer, &self.distinct_schema, self.hasher, ctx)?;
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }

    fn spill_distinct_local(
        &self,
        mut table: HashAggTable,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let keys = std::mem::take(&mut table.distinct);
        if !table.needs_distinct_group_presence
            && self.aggs.iter().all(VecAggSpec::needs_distinct_set)
        {
            // These groups are established by their distinct contributions.
            // Retire the neutral table before the argument stream allocates.
            drop(table);
            drop(memory);
            return self.spill_distinct_keys(keys, ctx);
        }
        self.spill_distinct_keys(keys, ctx)?;
        self.write_ordinary_partials(table, memory, ctx)
    }

    /// Spill this worker's table on its protected progress credit. Every
    /// mandatory drain can start at the hard limit, so its first key chunk
    /// must not depend on free memory.
    fn drain_distinct_local(&self, local: &mut HashAggLocal, ctx: &ExecContext<'_>) -> Result<()> {
        Self::with_distinct_progress(local, ctx, |local| {
            let table = std::mem::replace(
                &mut local.table,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let memory =
                std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
            self.spill_distinct_local(table, memory, ctx)
        })
    }

    /// Fund this worker's DISTINCT progress credit for `batch` before retaining anything from
    /// it: a single-row update (group key, accumulators, the encoded DISTINCT key and bucket
    /// growth) plus the radix write that drains it. When the local table holds the memory, it
    /// is drained first. Refusal after that is terminal and nothing from `batch` is retained.
    fn fund_distinct_progress(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let max_row = spill_gather_max_row_bytes(&batch.batch);
        let required = max_row
            .saturating_mul(4)
            .saturating_add(1024)
            .max(distinct_progress_base_bytes(ctx));
        let progress = local.progress.get_or_insert_with(|| {
            SpillWorkspace::new(&local.reservation, "hash_agg_distinct_progress")
        });
        let target = required.max(progress.required_bytes());
        if progress.protected_bytes() >= target || progress.ensure(target)? {
            return Ok(());
        }
        if local.table.num_groups != 0 {
            self.drain_distinct_local(local, ctx)?;
            if local.progress.as_mut().unwrap().ensure(target)? {
                return Ok(());
            }
        }
        Err(distinct_progress_refusal(
            "hash_agg_distinct_progress",
            target,
            ctx,
        ))
    }

    /// Run `step` with this worker's progress credit lent to its refused admissions, then
    /// restore the credit from free memory where possible (a debt still held is repaid when the
    /// local state drains).
    fn with_distinct_progress<T>(
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
        step: impl FnOnce(&mut HashAggLocal) -> Result<T>,
    ) -> Result<T> {
        let Some(mut progress) = local.progress.take() else {
            return step(local);
        };
        let result =
            use_distinct_progress(&mut progress, "hash_agg_distinct_progress", ctx, || {
                step(local)
            });
        local.progress = Some(progress);
        result
    }

    fn consume_distinct_batch(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "distinct_consume");
        self.fund_distinct_progress(batch, local, ctx)?;
        let mut start = 0;
        let mut chunk = AGG_REPLAY_ROWS;
        // Set once a single row has been refused with nothing left to drain locally: the next
        // attempt of that row runs on the protected progress credit.
        let mut protected_retry = false;
        while start < batch.num_rows() {
            check_aggregate_spill_cancellation(ctx)?;
            let rows = chunk.min(batch.num_rows() - start);
            let input = batch.batch.slice(start, rows);
            let group_columns = self
                .group_by
                .iter()
                .zip(&self.group_types)
                .map(|(expr, &ty)| expr.eval(&input, ctx.params)?.into_array(rows, ty))
                .collect::<Result<Vec<_>>>()?;
            let groups = if group_columns.is_empty() {
                zero_col_record_batch(Arc::clone(&self.group_schema), rows)?
            } else {
                RecordBatch::try_new(Arc::clone(&self.group_schema), group_columns)?
            };
            let mut args = self
                .aggs
                .iter()
                .map(|spec| -> Result<_> {
                    let Some(expr) = &spec.arg else {
                        return Ok(None);
                    };
                    let arg = expr.eval(&input, ctx.params)?;
                    let arg = if (spec.distinct && spec.kind == AggKind::Sum)
                        || matches!(spec.kind, AggKind::Min | AggKind::Max)
                    {
                        ColumnarValue::Array(arg.into_array(rows, spec.output_type)?)
                    } else {
                        arg
                    };
                    Ok(Some(arg))
                })
                .collect::<Result<Vec<_>>>()?;
            let mut update = |local: &mut HashAggLocal| {
                local.table.update_distinct_query(
                    &groups,
                    &mut args,
                    &self.aggs,
                    &mut local.reservation,
                    ctx,
                )
            };
            let updated = if protected_retry {
                Self::with_distinct_progress(local, ctx, update)
            } else {
                update(local)
            };
            if let Err(error) = updated {
                if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                    return Err(error);
                }
                if local.table.num_groups != 0 {
                    self.drain_distinct_local(local, ctx)?;
                } else if rows > 1 {
                    chunk = rows.div_ceil(2);
                } else if !protected_retry {
                    protected_retry = true;
                } else {
                    return Err(error);
                }
                continue;
            }
            protected_retry = false;
            for (index, arg) in args.iter().enumerate() {
                let Some(arg) = arg else {
                    continue;
                };
                debug_assert!(self.aggs[index].needs_distinct_set());
                let index = u32::try_from(index)
                    .map_err(|_| Error::Unsupported("too many DISTINCT aggregates".into()))?;
                for row in 0..rows {
                    if !columnar_is_valid(arg, row) {
                        continue;
                    }
                    let insert = |local: &mut HashAggLocal| {
                        let (key, memory) =
                            encode_distinct_key(groups.columns(), arg, index, row, ctx)?;
                        local.table.distinct.insert_owned(key, memory, ctx)
                    };
                    match insert(local) {
                        Ok(true) => {}
                        Ok(false) | Err(Error::MemoryLimitExceeded { .. }) => {
                            // Drain, then insert the singleton on the protected credit: the
                            // first key of an empty set must not depend on free memory.
                            let inserted = Self::with_distinct_progress(local, ctx, |local| {
                                self.drain_distinct_local(local, ctx)?;
                                insert(local)
                            })?;
                            debug_assert!(inserted, "an empty DISTINCT set accepts the first key");
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            start += rows;
            let manager = ctx.memory_manager();
            if manager.should_spill() {
                self.drain_distinct_local(local, ctx)?;
            }
        }
        Ok(())
    }

    fn combine_distinct_local(&self, mut local: HashAggLocal, ctx: &ExecContext<'_>) -> Result<()> {
        if self.spilled.load(AtomicOrdering::Acquire) {
            return self.spill_distinct_local(local.table, local.reservation, ctx);
        }
        let mut guard = self.global.lock().unwrap();
        let (table, global_memory) = &mut *guard;
        if ctx.is_cancelled() {
            *table = HashAggTable::new(&self.group_types, &self.aggs);
            global_memory.take();
            return Err(Error::Cancelled);
        }
        let memory = global_memory.get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
        let scratch = if table.num_groups == 0 || local.table.num_groups == 0 {
            0
        } else {
            // Both inputs remain alive through a potential vector/hash resize.
            table
                .replay_fixed_bytes(table.num_groups.saturating_add(local.table.num_groups))
                .saturating_add(table.index.arena_merge_growth(&local.table.index))
        };
        let already_reserved = memory.reserved();
        let admitted = !ctx.memory_manager().should_spill()
            && memory.try_grow(scratch).is_ok()
            && table.distinct.admit_merge(&local.table.distinct).is_ok();
        if !admitted {
            memory.resize(already_reserved)?;
            let drained =
                std::mem::replace(table, HashAggTable::new(&self.group_types, &self.aggs));
            let memory = global_memory.take().unwrap();
            drop(guard);
            self.spill_distinct_local(drained, memory, ctx)?;
            return self.spill_distinct_local(local.table, local.reservation, ctx);
        }
        let result = table.merge_from(local.table, ctx);
        if result.is_err() {
            *table = HashAggTable::new(&self.group_types, &self.aggs);
            global_memory.take();
            return result;
        }
        memory.absorb(&mut local.reservation);
        let live = table.replay_live_bytes();
        debug_assert!(live <= memory.reserved());
        memory.shrink(memory.reserved().saturating_sub(live));
        Ok(())
    }

    fn distinct_reduction_scratch(&self, key: &[u8]) -> Result<usize> {
        let mut data = key;
        let group_bytes = read_u32(&mut data)? as usize;
        read_slice(&mut data, group_bytes)?;
        let index = read_u32(&mut data)? as usize;
        let spec = self
            .aggs
            .get(index)
            .filter(|spec| spec.needs_distinct_set())
            .ok_or_else(|| Error::InvalidSchema("invalid DISTINCT aggregate index".into()))?;
        Ok(
            distinct_ordered_key_bytes(group_bytes, self.group_types.len())
                .saturating_add(group_bytes)
                .saturating_add(self.group_types.len().saturating_mul(size_of::<Value>()))
                .saturating_add(if spec.kind == AggKind::Count {
                    0
                } else {
                    data.len()
                }),
        )
    }

    fn admit_in_memory_distinct_reduction(
        &self,
        table: &HashAggTable,
        ctx: &ExecContext<'_>,
    ) -> Result<MemoryReservation> {
        let mut scratch = 0;
        for (i, key) in table.distinct.iter().enumerate() {
            if i.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                check_aggregate_spill_cancellation(ctx)?;
            }
            scratch = scratch.max(self.distinct_reduction_scratch(key)?);
        }
        let float_specs = self
            .aggs
            .iter()
            .filter(|spec| spec.needs_distinct_set() && spec.output_type == DataType::Float64)
            .count();
        let float_bytes = float_specs
            .saturating_mul(table.num_groups)
            .saturating_mul(size_of::<ExactFloatSum>());
        let mut memory = ctx.reserve_memory("hash_agg_distinct_reduce");
        memory.try_grow(scratch.saturating_add(float_bytes))?;
        Ok(memory)
    }

    fn replay_distinct_keys(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let writer = self.distinct_part.lock().unwrap().take();
        let Some(writer) = writer else {
            return Ok(());
        };
        check_aggregate_spill_cancellation(ctx)?;
        let mut stack: Vec<_> = writer
            .finish(ctx.stats)?
            .into_iter()
            .flatten()
            .rev()
            .map(|reader| (AggregateSpillDepth::Radix(0), reader))
            .collect();
        while let Some((depth, reader)) = stack.pop() {
            check_aggregate_spill_cancellation(ctx)?;
            // Ordinary partials from the previous distinct partition must not
            // compete with the next partition's disk reads and dedup table.
            if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
                writer.flush_all_staged(ctx.stats)?;
            }
            let mut keys = DistinctAggregateKeys::default();
            let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                let values = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                for row in 0..values.len() {
                    if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                        check_aggregate_spill_cancellation(ctx)?;
                    }
                    keys.insert(values.value(row), ctx)?;
                }
                Ok((keys.len(), keys.reserved()))
            })?;
            if let AggregateReplay::Split(error) = replay {
                let table_memory = keys.into_memory(ctx);
                stack.extend(aggregate_spill_children(
                    &reader,
                    &self.distinct_schema,
                    AggregateSpillKey::EncodedValue,
                    self.hasher,
                    depth,
                    error,
                    table_memory,
                    ctx,
                )?);
                continue;
            }
            drop(reader);
            self.reduce_spilled_distinct_keys(keys, ctx)?;
        }
        Ok(())
    }

    fn reduce_spilled_distinct_keys(
        &self,
        keys: DistinctAggregateKeys,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let (keys, mut key_memory) = keys.into_keys(ctx);
        let mut table = HashAggTable::new(&self.group_types, &self.aggs);
        let mut memory = ctx.reserve_memory("hash_agg_distinct_reduce");
        let partial_columns = self.partial_schema.fields().len();
        for (index, key) in keys.enumerate() {
            if index.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                check_aggregate_spill_cancellation(ctx)?;
            }
            let bytes = self.distinct_reduction_scratch(&key)?;
            let mut scratch = ctx.reserve_memory("hash_agg_distinct_reduce_key");
            let apply = |table: &mut HashAggTable,
                         memory: &mut MemoryReservation,
                         scratch: &mut MemoryReservation| {
                scratch.resize(bytes)?;
                table.reduce_distinct_key(
                    &key,
                    Some(DistinctReductionMemory {
                        table: memory,
                        key: scratch,
                        partial_columns,
                    }),
                )
            };
            if let Err(error) = apply(&mut table, &mut memory, &mut scratch) {
                if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                    return Err(error);
                }
                scratch.release_all();
                if table.num_groups > 0 {
                    self.write_ordinary_partials(table, memory, ctx)?;
                    table = HashAggTable::new(&self.group_types, &self.aggs);
                    memory = ctx.reserve_memory("hash_agg_distinct_reduce");
                }
                if let Err(error) = apply(&mut table, &mut memory, &mut scratch) {
                    if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                        return Err(error);
                    }
                    scratch.release_all();
                    check_aggregate_spill_cancellation(ctx)?;
                    if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
                        writer.flush_all_staged(ctx.stats)?;
                    }
                    apply(&mut table, &mut memory, &mut scratch)?;
                }
            }
            let bytes = key.capacity();
            drop(key);
            key_memory.shrink(bytes);
            drop(scratch);
            let manager = ctx.memory_manager();
            if memory.reserved() >= manager.spill_trigger_bytes() / 4 {
                self.write_ordinary_partials(table, memory, ctx)?;
                table = HashAggTable::new(&self.group_types, &self.aggs);
                memory = ctx.reserve_memory("hash_agg_distinct_reduce");
            }
        }
        drop(key_memory);
        self.write_ordinary_partials(table, memory, ctx)
    }

    fn validate_config(&self) -> Result<()> {
        if self.group_by.len() != self.group_types.len() {
            return Err(Error::InvalidSchema(format!(
                "HashAggregateSink group_by count ({}) does not match group_types count ({})",
                self.group_by.len(),
                self.group_types.len()
            )));
        }
        let expected_fields = self.group_by.len() + self.aggs.len();
        if self.output_schema.fields().len() != expected_fields {
            return Err(Error::InvalidSchema(format!(
                "HashAggregateSink output_schema has {} fields, expected {} ({} group_by + {} aggs)",
                self.output_schema.fields().len(),
                expected_fields,
                self.group_by.len(),
                self.aggs.len()
            )));
        }
        for (idx, spec) in self.aggs.iter().enumerate() {
            if spec.kind != AggKind::CountStar && spec.arg.is_none() {
                return Err(Error::InvalidSchema(format!(
                    "HashAggregateSink aggregate {idx} ({:?}) requires an argument expression",
                    spec.kind
                )));
            }
            let valid_output_type = match spec.kind {
                AggKind::CountStar | AggKind::Count => spec.output_type == DataType::Int64,
                AggKind::Sum => matches!(
                    spec.output_type,
                    DataType::Int64 | DataType::UInt64 | DataType::Float64
                ),
                AggKind::Avg => spec.output_type == DataType::Float64,
                AggKind::Min | AggKind::Max => true,
            };
            if !valid_output_type {
                return Err(Error::InvalidSchema(format!(
                    "HashAggregateSink aggregate {idx} ({:?}) has unsupported output_type {:?}",
                    spec.kind, spec.output_type
                )));
            }
        }
        Ok(())
    }
}

impl HashAggregateSink {
    /// Aggregate one byte-bounded slice of an ordinary (non-DISTINCT) input batch, then spill
    /// the local table if it no longer fits (`F-009`).
    fn consume_ordinary_chunk(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = batch.num_rows();
        let gids: Vec<usize> = if self.group_by.is_empty() {
            local.table.ensure_ungrouped_slot();
            Vec::new()
        } else {
            let columns = self
                .group_by
                .iter()
                .zip(&self.group_types)
                .map(|(expr, &ty)| expr.eval(&batch.batch, ctx.params)?.into_array(n, ty))
                .collect::<Result<Vec<_>>>()?;
            let keys = BatchKeys::new(local.table.index.kind(), &columns, n)?;
            local.table.assign_groups(&columns, &keys)?
        };

        for (spec, acc) in self.aggs.iter().zip(local.table.accs.iter_mut()) {
            let arg_val = match &spec.arg {
                Some(expr) => Some(expr.eval(&batch.batch, ctx.params)?),
                None => None,
            };
            if !self.group_by.is_empty() || !acc.update_ungrouped(&arg_val, n)? {
                let zeros;
                let gids = if self.group_by.is_empty() {
                    zeros = vec![0usize; n];
                    &zeros
                } else {
                    &gids
                };
                acc.update_batch(arg_val, gids, n)?;
            }
        }

        // Check memory pressure and flush partial aggregates to radix partitions if needed,
        // keeping `local.reservation` alive across conversion (`F-009`).
        let est = local.table.estimated_memory_bytes();
        let over_budget = match local.reservation.resize(est) {
            Ok(MemoryPressure::Ok) => {
                !self.group_by.is_empty() && est > local.reservation.available_bytes()
            }
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget {
            if !self.group_by.is_empty() && local.table.num_groups > 0 {
                let drained = std::mem::replace(
                    &mut local.table,
                    HashAggTable::new(&self.group_types, &self.aggs),
                );
                let drained_res =
                    std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
                self.spill_table_to_partitioner(drained, drained_res, ctx)?;
            } else if local.reservation.resize(est).is_err() {
                return Err(Error::MemoryLimitExceeded {
                    requested: est,
                    limit: ctx.memory_manager().limit_bytes(),
                });
            }
        }

        Ok(())
    }
}

impl PipelineSink for HashAggregateSink {
    type LocalState = HashAggLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_config()?;
        let reservation = ctx.reserve_memory("hash_agg_local");
        // Fund the DISTINCT progress credit before any worker retains state, so a worker
        // that starts late cannot find every byte already held by its siblings.
        let progress = if self.has_distinct_keys() {
            Some(init_distinct_progress(
                &reservation,
                "hash_agg_distinct_progress",
                0,
                ctx,
            )?)
        } else {
            None
        };
        Ok(HashAggLocal {
            table: HashAggTable::new(&self.group_types, &self.aggs),
            reservation,
            progress,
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
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashAggregateSink does not support weighted Z-set batches".into(),
            ));
        }
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "consume");
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }

        if self.has_distinct_keys() {
            self.consume_distinct_batch(&batch, local, ctx)?;
            return Ok(true);
        }

        // Group state can grow by a multiple of the input (e.g. MIN and MAX each copy a string),
        // so a wide batch is aggregated in byte-bounded slices: no worker's table can jump far
        // past the spill trigger between checks and leave no headroom to convert it (`F-009`).
        let budget = ctx.op_context().chunk_budget_bytes(32);
        let sizer = BatchRowSizer::from_exec_batch(&batch);
        let mut offset = 0usize;
        while offset < n {
            let (rows, _) = sizer.next_chunk(offset, n, budget);
            if rows == n {
                self.consume_ordinary_chunk(&batch, local, ctx)?;
            } else {
                self.consume_ordinary_chunk(&batch.slice(offset, rows), local, ctx)?;
            }
            offset += rows;
        }
        Ok(true)
    }

    /// The local table's charge, when spilling it releases that charge: any grouped table,
    /// and a global aggregate's DISTINCT keys.
    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        if self.relievable(local) {
            local.reservation.reserved()
        } else {
            0
        }
    }

    /// Spill this worker's table to the shared partitioner, as `consume` does when its own
    /// growth is refused, so another operator or worker of this query can admit its batch.
    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        if !self.relievable(local) {
            return Ok(0);
        }
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "relief");
        let released = local.reservation.reserved();
        if self.has_distinct_keys() {
            self.drain_distinct_local(local, ctx)?;
        } else {
            let drained = std::mem::replace(
                &mut local.table,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let drained_res =
                std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
            self.spill_table_to_partitioner(drained, drained_res, ctx)?;
        }
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        if ctx.is_cancelled() {
            let mut g = self.global.lock().unwrap();
            g.0 = HashAggTable::new(&self.group_types, &self.aggs);
            g.1.take();
            return Err(Error::Cancelled);
        }
        if self.has_distinct_keys() {
            return self.combine_distinct_local(local, ctx);
        }
        if !self.group_by.is_empty() && self.spilled.load(AtomicOrdering::Acquire) {
            self.spill_table_to_partitioner(local.table, local.reservation, ctx)?;
            return Ok(());
        }

        let mut global_guard = self.global.lock().unwrap();
        if ctx.is_cancelled() {
            global_guard.0 = HashAggTable::new(&self.group_types, &self.aggs);
            global_guard.1.take();
            return Err(Error::Cancelled);
        }
        if let Err(err) = global_guard.0.merge_from(local.table, ctx) {
            if matches!(err, Error::Cancelled) {
                global_guard.0 = HashAggTable::new(&self.group_types, &self.aggs);
                global_guard.1.take();
            }
            return Err(err);
        }

        let est = global_guard.0.estimated_memory_bytes();
        let res = global_guard
            .1
            .get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
        // Transfer local reservation into global atomically before resizing (`F-009`).
        res.absorb(&mut local.reservation);
        let over_budget = match res.resize(est) {
            // Leave room under the hard cap to materialize the output alongside this table.
            Ok(MemoryPressure::Ok) => est > res.available_bytes(),
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget && !self.group_by.is_empty() && global_guard.0.num_groups > 0 {
            let drained = std::mem::replace(
                &mut global_guard.0,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let drained_res = global_guard
                .1
                .take()
                .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
            drop(global_guard);
            self.spill_table_to_partitioner(drained, drained_res, ctx)?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        let (mut global, mut global_res) = {
            let mut guard = self.global.lock().unwrap();
            std::mem::replace(
                &mut *guard,
                (HashAggTable::new(&self.group_types, &self.aggs), None),
            )
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.has_distinct_keys() && !self.spilled.load(AtomicOrdering::Acquire) {
            match self.admit_in_memory_distinct_reduction(&global, ctx) {
                Ok(mut reduction_memory) => {
                    let keys = std::mem::take(&mut global.distinct);
                    let (keys, mut key_memory) = keys.into_keys(ctx);
                    for (index, key) in keys.enumerate() {
                        if index.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                            check_aggregate_spill_cancellation(ctx)?;
                        }
                        global.reduce_distinct_key(&key, None)?;
                        let bytes = key.capacity();
                        drop(key);
                        key_memory.shrink(bytes);
                    }
                    drop(key_memory);
                    if global.num_groups != 0 {
                        let memory =
                            global_res.get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
                        memory.absorb(&mut reduction_memory);
                        memory.resize(global.replay_live_bytes())?;
                        match global.admit_replay_output(memory) {
                            Ok(bytes) => {
                                global.finalize_to_spool(
                                    &self.output_schema,
                                    &self.output,
                                    Some((memory, bytes)),
                                    ctx,
                                )?;
                                return self.output.seal_checked(ctx);
                            }
                            Err(Error::MemoryLimitExceeded { .. }) => {
                                // Keys have been deduplicated across all workers. The
                                // populated subtotal columns can now spill together.
                                self.write_ordinary_partials(
                                    std::mem::replace(
                                        &mut global,
                                        HashAggTable::new(&self.group_types, &self.aggs),
                                    ),
                                    global_res
                                        .take()
                                        .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global")),
                                    ctx,
                                )?;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    self.spill_distinct_local(
                        std::mem::replace(
                            &mut global,
                            HashAggTable::new(&self.group_types, &self.aggs),
                        ),
                        global_res
                            .take()
                            .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global")),
                        ctx,
                    )?;
                }
                Err(error) => return Err(error),
            }
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            if self.has_distinct_keys() {
                let memory = global_res
                    .take()
                    .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
                self.spill_distinct_local(global, memory, ctx)?;
                self.replay_distinct_keys(ctx)?;
                if !self.group_by.is_empty() {
                    self.output.spill_output();
                }
            } else {
                let memory = global_res
                    .take()
                    .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
                self.spill_table_to_partitioner(global, memory, ctx)?;
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let mut stack: Vec<_> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (AggregateSpillDepth::Radix(0), r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                check_aggregate_spill_cancellation(ctx)?;
                let mut table = HashAggTable::new(&self.group_types, &self.aggs);
                let mut res = ctx.reserve_memory("hash_agg_part_merge");
                let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                    aggregate_replay_chunks(batch, ctx, |chunk| {
                        table.merge_partial_batch(&chunk.batch, &mut res, ctx)
                    })?;
                    Ok((table.num_groups, res.reserved()))
                })?;
                let error = match replay {
                    AggregateReplay::Split(error) => error,
                    AggregateReplay::Complete => match table.admit_replay_output(&mut res) {
                        Ok(bytes) => {
                            drop(reader);
                            table.finalize_to_spool(
                                &self.output_schema,
                                &self.output,
                                Some((&mut res, bytes)),
                                ctx,
                            )?;
                            continue;
                        }
                        Err(error) => Some(error),
                    },
                };
                drop(table);
                stack.extend(aggregate_spill_children(
                    &reader,
                    &self.partial_schema,
                    AggregateSpillKey::Columns(self.group_types.len()),
                    self.hasher,
                    depth,
                    error,
                    res,
                    ctx,
                )?);
            }

            check_aggregate_spill_cancellation(ctx)?;
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Pure in-memory fast path.
        // Ungrouped aggregate on empty input must still produce 1 row (e.g. COUNT(*) = 0).
        if self.group_by.is_empty() && global.num_groups == 0 {
            global.ensure_ungrouped_slot();
        }
        if global.num_groups == 0 {
            drop(global_res);
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        let handoff = global_res.as_mut().map(|r| {
            let bytes = r.reserved();
            (r, bytes)
        });
        global.finalize_to_spool(&self.output_schema, &self.output, handoff, ctx)?;
        drop(global_res);
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

// =========================================================================
// Unified Z-Set DistinctSink (Covers both SELECT DISTINCT and EXCEPT)
// =========================================================================

pub struct DistinctLocal {
    /// A key's id is its row position across `kept_batches`.
    index: GroupIndex,
    /// Net weight by id.
    weights: Vec<i128>,
    kept_batches: Vec<RecordBatch>,
    kept_bytes: usize,
    reservation: Option<MemoryReservation>,
    progress: Option<SpillWorkspace>,
}

impl DistinctLocal {
    fn new(kind: KeyKind, reservation: Option<MemoryReservation>) -> Self {
        Self {
            index: GroupIndex::new(kind),
            weights: Vec::new(),
            kept_batches: Vec::new(),
            kept_bytes: 0,
            reservation,
            progress: None,
        }
    }

    #[cfg(test)]
    pub(super) fn retains_payload_at(&self, original: *const u8) -> bool {
        self.kept_batches.iter().any(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .data_buffers()[0]
                .as_ptr()
                == original
        })
    }

    fn estimated_memory_bytes(&self) -> usize {
        self.kept_bytes
            .saturating_add(self.index.memory_bytes())
            .saturating_add(self.weights.capacity().saturating_mul(size_of::<i128>()))
    }

    /// Index, weight and batch-list slots for `rows` distinct rows.
    fn fixed_bytes(&self, rows: usize) -> usize {
        self.index.fixed_bytes(rows).saturating_add(
            id_capacity(rows).saturating_mul(size_of::<i128>() + size_of::<RecordBatch>()),
        )
    }

    fn replay_batch(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        self.apply_batch(&mut Some(batch.clone()), ctx)
    }

    /// The full input stays in the slot on refusal. Unique, solely owned input can move
    /// into the table after admission without gathering a second copy of its payload.
    fn apply_batch(&mut self, input: &mut Option<ExecBatch>, ctx: &ExecContext<'_>) -> Result<()> {
        let batch = input.as_ref().expect("DISTINCT input");
        let _phase = crate::exec::spill::workspace::phase_scope("distinct_admit");
        checked_row_count_u32(batch.num_rows(), "distinct consume")?;
        let (keys, workspace) =
            replay_row_keys(&batch.batch, batch.num_columns(), self.index.kind(), ctx)?;
        let weights = batch.weights_slice();
        let mut count = 0usize;
        let mut key_bytes = 0usize;
        let mut widest = 0usize;
        let mut gather_bytes = 0usize;
        for (row, key) in keys.new_keys(
            |key| self.index.get(key).is_some(),
            |row| weights.is_none_or(|weights| weights[row] != 0),
        ) {
            count += 1;
            key_bytes = key_bytes.saturating_add(key.byte_len());
            widest = widest.max(key.byte_len());
            gather_bytes = gather_bytes.saturating_add(spill_gather_row_bytes(&batch.batch, row));
        }
        let reservation = self.reservation.as_ref().expect("DISTINCT reservation");
        let zero_copy = count == batch.num_rows()
            && batch.weights.is_none()
            && matches!(&batch.ownership, BatchOwnership::Charged(owner)
                if Arc::strong_count(owner) == 1
                   && Arc::ptr_eq(owner.manager(), reservation.manager()));
        if zero_copy {
            gather_bytes = 0;
        }
        if count > 0 && !zero_copy {
            // take() allocates descriptors and validity, then view compaction copies payload.
            gather_bytes = gather_bytes
                .saturating_mul(2)
                .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(384));
        }
        let fixed = self.fixed_bytes(self.index.len());
        let next_fixed = self.fixed_bytes(self.index.len().saturating_add(count));
        // The previous allocation stays live through a geometric resize.
        let (fixed_growth, old_allocations) = if next_fixed > fixed {
            (next_fixed, fixed)
        } else {
            (0, 0)
        };
        self.reservation
            .as_mut()
            .expect("DISTINCT replay reservation")
            .try_grow(
                fixed_growth
                    .saturating_add(self.index.arena_growth(key_bytes, widest))
                    .saturating_add(gather_bytes),
            )?;
        if count > 0 {
            self.index.reserve(count, key_bytes, widest)?;
        }

        let rows = self.update_weights(batch, &keys)?;
        drop((keys, workspace));
        debug_assert_eq!(rows.len(), count);
        if !rows.is_empty() {
            let kept = if zero_copy {
                let mut owned = input.take().unwrap();
                let mut charge = owned
                    .take_exclusive_reservation()
                    .expect("sole DISTINCT owner");
                self.reservation.as_mut().unwrap().absorb(&mut charge);
                owned.batch
            } else if batch.num_columns() == 0 {
                zero_col_record_batch(batch.schema(), rows.len())?
            } else {
                let indices = UInt32Array::from(rows);
                compact_owned_byte_view_record_batch(take::take_record_batch(
                    &batch.batch,
                    &indices,
                )?)?
            };
            let live = record_batch_memory_bytes(&kept);
            debug_assert!(zero_copy || live <= gather_bytes);
            self.keep_batch(kept);
            self.reservation
                .as_mut()
                .unwrap()
                .shrink(old_allocations.saturating_add(gather_bytes.saturating_sub(live)));
        }
        Ok(())
    }

    fn keep_batch(&mut self, batch: RecordBatch) {
        self.kept_bytes = self
            .kept_bytes
            .saturating_add(record_batch_memory_bytes(&batch));
        self.kept_batches.push(batch);
    }

    /// Add one batch's weights. Returns the rows whose keys are new.
    fn update_weights(&mut self, batch: &ExecBatch, keys: &BatchKeys) -> Result<Vec<u32>> {
        let weights = batch.weights_slice();
        let mut new_rows = Vec::new();
        for row in 0..keys.len() {
            let weight = weights.map_or(1i64, |weights| weights[row]);
            if weight != 0 && self.add_weight(keys.key(row), i128::from(weight))? {
                new_rows.push(checked_row_count_u32(row, "distinct consume row")?);
            }
        }
        Ok(new_rows)
    }

    /// Add `weight` to `key`. Returns whether the key is new.
    fn add_weight(&mut self, key: KeyRef<'_>, weight: i128) -> Result<bool> {
        let (id, new) = self.index.insert(key)?;
        if new {
            self.weights.push(weight);
        } else {
            self.weights[id] = self.weights[id]
                .checked_add(weight)
                .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
        }
        Ok(new)
    }

    fn spill_weights(
        self,
        writer: &mut RadixPartitionWriter,
        key_type: Option<DataType>,
        hasher: PartitionHasher,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let DistinctLocal {
            mut index,
            weights,
            kept_batches,
            mut reservation,
            ..
        } = self;
        let mut retire = |bytes: usize| {
            if let Some(res) = reservation.as_mut() {
                res.shrink(bytes);
            }
        };
        retire(index.release_slots());
        let mut id = 0;
        let mut typed = Vec::with_capacity(9);
        let key_type = key_type.unwrap_or(DataType::VarBytes);
        let partitions = writer.num_partitions();
        let mut wrote = false;
        for batch in kept_batches {
            let mut chunk = DistinctWeightChunk::new(ctx);
            for row in 0..batch.num_rows() {
                if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                    check_aggregate_spill_cancellation(ctx)?;
                }
                let mut weight = weights[id];
                let key = index.key(id);
                let pid = hasher.partition_of(key.canonical(key_type, &mut typed), partitions);
                let pid = pid as u16;
                id += 1;
                retire(index.release_keys_before(id));
                let width = distinct_row_workspace(&batch, row);
                while weight != 0 {
                    if chunk.rows.should_flush(width, ctx) {
                        chunk.write(&batch, writer, ctx)?;
                        wrote = true;
                    }
                    if chunk.rows.reserve(&batch, width).is_err() {
                        if !chunk.rows.is_empty() {
                            chunk.write(&batch, writer, ctx)?;
                            wrote = true;
                        }
                        // Other workers may have used free memory since the last scatter.
                        // Retire this writer's staged inputs before rejecting a spill row.
                        check_aggregate_spill_cancellation(ctx)?;
                        writer.flush_all_staged(ctx.stats)?;
                        chunk.rows.reserve(&batch, width)?;
                    }
                    let piece = weight.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                    weight -= i128::from(piece);
                    chunk.rows.push(row)?;
                    chunk.weights.push(piece);
                    chunk.partitions.push(pid);
                }
            }
            if !chunk.rows.is_empty() {
                chunk.write(&batch, writer, ctx)?;
                wrote = true;
            }
            let bytes = record_batch_memory_bytes(&batch);
            drop(batch);
            retire(bytes);
        }
        Ok(wrote)
    }

    fn emit_positive_to_spool(
        self,
        schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let DistinctLocal {
            index,
            weights,
            kept_batches,
            mut reservation,
            ..
        } = self;
        let mut retire = |bytes: usize| {
            if let Some(res) = reservation.as_mut() {
                res.shrink(bytes);
            }
        };
        // Emission reads rows and weights only.
        let bytes = index.memory_bytes();
        drop(index);
        retire(bytes);
        let mut weights = weights.iter();
        for batch in kept_batches {
            let mut chunk = DistinctRowChunk::new(ctx);
            for row in 0..batch.num_rows() {
                if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                    check_aggregate_spill_cancellation(ctx)?;
                }
                if *weights.next().expect("DISTINCT weights follow the rows") > 0 {
                    let width = distinct_row_workspace(&batch, row);
                    if chunk.should_flush(width, ctx) {
                        chunk.emit(&batch, schema, output, ctx)?;
                    }
                    if let Err(error) = chunk.reserve(&batch, width) {
                        if chunk.rows.is_empty() {
                            return Err(error);
                        }
                        chunk.emit(&batch, schema, output, ctx)?;
                        chunk.reserve(&batch, width)?;
                    }
                    chunk.push(row)?;
                }
            }
            if !chunk.rows.is_empty() {
                chunk.emit(&batch, schema, output, ctx)?;
            }
            let bytes = record_batch_memory_bytes(&batch);
            drop(batch);
            retire(bytes);
        }
        Ok(())
    }
}

fn distinct_row_workspace(batch: &RecordBatch, row: usize) -> usize {
    spill_gather_row_bytes(batch, row)
        .saturating_mul(2)
        .saturating_add(32)
}

struct DistinctRowChunk {
    rows: Vec<u32>,
    memory: MemoryReservation,
}

impl DistinctRowChunk {
    fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            rows: Vec::new(),
            memory: ctx.reserve_memory("distinct_gather"),
        }
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn push(&mut self, row: usize) -> Result<()> {
        self.rows
            .push(checked_row_count_u32(row, "DISTINCT stored row")?);
        Ok(())
    }

    fn should_flush(&self, width: usize, ctx: &ExecContext<'_>) -> bool {
        !self.rows.is_empty()
            && (self.rows.len() >= ctx.target_batch_size().min(DISTINCT_STEP_ROWS)
                || self.memory.reserved().saturating_add(width) > self.memory.limit_bytes() / 32)
    }

    fn reserve(&mut self, batch: &RecordBatch, width: usize) -> Result<()> {
        let overhead = if self.rows.is_empty() {
            batch.num_columns().saturating_add(1).saturating_mul(384)
        } else {
            0
        };
        self.memory.try_grow(width.saturating_add(overhead))?;
        Ok(())
    }

    fn take(&mut self, source: &RecordBatch) -> Result<RecordBatch> {
        let rows = UInt32Array::from(std::mem::take(&mut self.rows));
        if source.num_columns() == 0 {
            zero_col_record_batch(source.schema(), rows.len())
        } else {
            compact_owned_byte_view_record_batch(take::take_record_batch(source, &rows)?)
        }
    }

    fn emit(
        &mut self,
        source: &RecordBatch,
        schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let batch = self.take(source)?;
        let batch = if batch.schema_ref() == schema {
            batch
        } else if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), batch.num_rows())?
        } else {
            let (_, columns, _) = batch.into_parts();
            RecordBatch::try_new(Arc::clone(schema), columns)?
        };
        let live = record_batch_memory_bytes(&batch);
        let batch_res = self.memory.try_split_off(live, "distinct_emit_batch");
        self.memory.release_all();
        // Attach the batch's exact reservation so `SpoolBuffer` absorbs it with zero double-count
        // (`F-012`).
        output.push_batch_checked(ExecBatch::new(batch).attach_reservation(batch_res), ctx)?;
        Ok(())
    }
}

struct DistinctWeightChunk {
    rows: DistinctRowChunk,
    weights: Vec<i64>,
    partitions: Vec<u16>,
}

impl DistinctWeightChunk {
    fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            rows: DistinctRowChunk::new(ctx),
            weights: Vec::new(),
            partitions: Vec::new(),
        }
    }

    fn write(
        &mut self,
        source: &RecordBatch,
        writer: &mut RadixPartitionWriter,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let weights = Int64Array::from(std::mem::take(&mut self.weights));
        let batch = ExecBatch::with_weights(self.rows.take(source)?, weights)?;
        let partitions = std::mem::take(&mut self.partitions);
        let live = exec_batch_memory_bytes(&batch)
            .saturating_add(partitions.capacity().saturating_mul(size_of::<u16>()));
        let spare = self.rows.memory.reserved().saturating_sub(live);
        let max_row = (0..batch.num_rows())
            .map(|row| spill_gather_row_bytes(&batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or(0);
        let headroom = spill_write_row_headroom(batch.num_columns(), max_row)
            .max(spill_schema_bytes(batch.batch.schema_ref()));
        // The gather's temporary indexes and buffers are gone. Reuse their charge
        // for the writer's indivisible-row workspace and release the rest.
        let workspace = self.rows.memory.split_off(spare.min(headroom));
        self.rows.memory.shrink(spare - workspace.reserved());
        writer.write_batch_by_partitions_with_workspace(
            &batch,
            &partitions,
            ctx.stats,
            workspace,
        )?;
        drop((batch, partitions));
        self.rows.memory.release_all();
        Ok(())
    }
}

/// Unified Z-set `Distinct` pipeline breaker with radix-partitioned Z-set spill:
/// - Unweighted inputs (`weights = None`) contribute `+1` per row (`SELECT DISTINCT`).
/// - Weighted inputs (`weights = Some(w)`, e.g., from `NegateOp`) contribute `w[i]` (`EXCEPT`).
/// - Emits every unique row whose consolidated net weight is `> 0` once into `output`.
pub struct DistinctSink {
    schema: SchemaRef,
    /// The only column's type, for a typed index to encode partition keys.
    key_type: Option<DataType>,
    key_kind: KeyKind,
    hasher: PartitionHasher,
    spilled: AtomicBool,
    partitioner: Mutex<Option<RadixPartitionWriter>>,
    global: Mutex<DistinctLocal>,
    output: Arc<SpoolBuffer>,
}

impl DistinctSink {
    pub fn new(schema: SchemaRef, output: Arc<SpoolBuffer>) -> Self {
        let key_type = match schema.fields().as_ref() {
            [field] => DataType::from_arrow_type(field.data_type()),
            _ => None,
        };
        let key_kind = KeyKind::for_types(key_type.as_slice());
        Self {
            schema,
            key_type,
            key_kind,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            global: Mutex::new(DistinctLocal::new(key_kind, None)),
            output,
        }
    }

    fn empty_table(&self, reservation: Option<MemoryReservation>) -> DistinctLocal {
        DistinctLocal::new(self.key_kind, reservation)
    }

    fn row_progress(&self, row_bytes: usize) -> usize {
        row_bytes
            .saturating_mul(7)
            .saturating_add(
                self.schema
                    .fields()
                    .len()
                    .saturating_add(1)
                    .saturating_mul(384),
            )
            .saturating_add(2048)
    }

    /// Radix staging can still own a loan from the previous drain. Flush
    /// that staging before rejecting the next row, even on an empty local.
    fn restore_progress(
        &self,
        progress: &mut SpillWorkspace,
        target: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if progress.ensure(target)? {
            return Ok(());
        }
        check_aggregate_spill_cancellation(ctx)?;
        if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
            writer.flush_all_staged(ctx.stats)?;
        }
        let missing = progress.shortfall(target);
        super::pressure::admit_with_relief(ctx, "set_distinct_progress", missing, || {
            if progress.ensure(target)? {
                Ok(())
            } else {
                let manager = ctx.memory_manager();
                Err(Error::MemoryLimitExceeded {
                    requested: manager
                        .used_bytes()
                        .saturating_add(progress.shortfall(target)),
                    limit: manager.limit_bytes(),
                })
            }
        })
    }

    fn drain_local(&self, local: &mut DistinctLocal, ctx: &ExecContext<'_>) -> Result<()> {
        let mut progress = local.progress.take().expect("set worker credit");
        let drained = std::mem::replace(
            local,
            self.empty_table(Some(ctx.reserve_memory("distinct_local"))),
        );
        let result = self.spill_local_to_partitioner(drained, Some(&mut progress), ctx);
        local.progress = Some(progress);
        result
    }

    /// Spill `local` on `progress`. The caller keeps the credit for later drains.
    fn spill_local_to_partitioner(
        &self,
        local: DistinctLocal,
        progress: Option<&mut SpillWorkspace>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        match progress {
            Some(progress) => use_distinct_progress(progress, "set_distinct_progress", ctx, || {
                self.write_partitioned(local, ctx)
            }),
            None => self.write_partitioned(local, ctx),
        }
    }

    /// A finished worker hands its credit to the global table. Finalize spends
    /// the largest one to spill that table and emit every replayed partition.
    fn retain_progress(&self, progress: Option<SpillWorkspace>) {
        keep_larger_progress(&mut self.global.lock().unwrap().progress, progress);
    }

    fn write_partitioned(&self, local: DistinctLocal, ctx: &ExecContext<'_>) -> Result<()> {
        let mut guard = self.partitioner.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let pw = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.schema),
                true,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("distinct_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
        });
        if local.spill_weights(pw, self.key_type, self.hasher, ctx)? {
            self.spilled.store(true, AtomicOrdering::Release);
        }
        Ok(())
    }
}

impl PipelineSink for DistinctSink {
    type LocalState = DistinctLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let reservation = ctx.reserve_memory("distinct_local");
        // The set writer needs more than the hash aggregate on the first
        // row. Fund fixed framing plus a bounded byte-view allowance before
        // workers start reading. Wider rows can request sibling relief.
        let columns = self.schema.fields();
        let variable = columns.iter().any(|f| {
            matches!(
                f.data_type(),
                arrow_schema::DataType::Utf8View | arrow_schema::DataType::BinaryView
            )
        });
        let base = crate::exec::spill::run_file::spill_gather_row_base_bytes(columns.len());
        let minimum = self.row_progress(base.saturating_add(if variable { 256 } else { 0 }));
        let progress = init_distinct_progress(&reservation, "set_distinct_progress", minimum, ctx)?;
        let mut local = self.empty_table(Some(reservation));
        local.progress = Some(progress);
        Ok(local)
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "consume");
        check_aggregate_spill_cancellation(ctx)?;
        if batch.is_empty() {
            return Ok(true);
        }
        // The high-water mark may include a wider previous batch or
        // startup headroom still lent to the radix writer's index. Only
        // this batch's drain credit is mandatory. Restore surplus lazily.
        let target = self
            .row_progress(spill_gather_max_row_bytes(&batch.batch))
            .max(distinct_progress_base_bytes(ctx));
        if !local.progress.as_mut().unwrap().ensure(target)? {
            if !local.index.is_empty() {
                self.drain_local(local, ctx)?;
            }
            self.restore_progress(local.progress.as_mut().unwrap(), target, ctx)?;
        }

        let n = batch.num_rows();
        let mut original = Some(batch);
        let mut start = 0;
        let mut chunk = AGG_REPLAY_ROWS;
        while start < n {
            check_aggregate_spill_cancellation(ctx)?;
            let rows = chunk.min(n - start);
            let mut input = if rows == n {
                original.take()
            } else {
                Some(original.as_ref().unwrap().slice(start, rows))
            };
            match local.apply_batch(&mut input, ctx) {
                Ok(()) => {}
                Err(Error::MemoryLimitExceeded { .. }) if rows > 1 => {
                    // Safe to retry: replay admits the keys and new rows before changing weights.
                    if rows == n {
                        original = input;
                    }
                    chunk = rows.div_ceil(2);
                    continue;
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    if !local.index.is_empty() {
                        self.drain_local(local, ctx)?;
                        if rows == n {
                            original = input;
                        }
                        continue;
                    }
                    self.restore_progress(local.progress.as_mut().unwrap(), target, ctx)?;
                    let mut progress = local.progress.take().unwrap();
                    let admitted =
                        use_distinct_progress(&mut progress, "set_distinct_progress", ctx, || {
                            local.apply_batch(&mut input, ctx)
                        });
                    local.progress = Some(progress);
                    if let Err(Error::MemoryLimitExceeded { .. }) = admitted {
                        return Err(distinct_progress_refusal(
                            "set_distinct_progress",
                            target,
                            ctx,
                        ));
                    }
                    admitted?;
                    // Return the singleton loan to the credit before accepting more input.
                    self.drain_local(local, ctx)?;
                }
                Err(err) => return Err(err),
            }
            start += rows;
            // Every step keeps its new rows as one batch, and a drain routes batch by batch, so
            // small steps end as small spill blocks. Grow back after a refusal.
            if rows == chunk {
                chunk = (chunk * 2).min(DISTINCT_STEP_ROWS);
            }
            if !local.index.is_empty() && ctx.memory_manager().should_spill() {
                self.drain_local(local, ctx)?;
            }
        }
        Ok(true)
    }

    /// This worker's retained rows and keys; the protected progress credit is not relievable.
    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        if local.index.is_empty() {
            0
        } else {
            local
                .reservation
                .as_ref()
                .map_or(0, MemoryReservation::reserved)
        }
    }

    /// Spill this worker's rows to the shared partitioner on its protected credit, as `consume`
    /// does when its own admission is refused.
    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let released = self.relievable_bytes(local);
        if released == 0 {
            return Ok(0);
        }
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "relief");
        self.drain_local(local, ctx)?;
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "combine");
        if ctx.is_cancelled() {
            *self.global.lock().unwrap() = self.empty_table(None);
            return Err(Error::Cancelled);
        }
        if local.index.is_empty() {
            self.retain_progress(local.progress.take());
            return Ok(());
        }
        if self.spilled.load(AtomicOrdering::Acquire) {
            self.drain_local(&mut local, ctx)?;
            self.retain_progress(local.progress.take());
            return Ok(());
        }

        let mut global = self.global.lock().unwrap();
        let mut concat_res = ctx.reserve_memory("distinct_combine_concat");
        let local_bytes = local.estimated_memory_bytes();
        let table_growth = global
            .fixed_bytes(global.index.len().saturating_add(local.index.len()))
            .saturating_add(global.index.arena_merge_growth(&local.index));
        let gather = local.kept_bytes.saturating_mul(2).saturating_add(
            self.schema
                .fields()
                .len()
                .saturating_add(1)
                .saturating_mul(384),
        );
        let required = local_bytes
            .saturating_add(table_growth)
            .saturating_add(gather)
            .saturating_add(local.index.len().saturating_mul(size_of::<u32>()));
        if !matches!(concat_res.try_grow(required), Ok(MemoryPressure::Ok)) {
            drop(concat_res);
            drop(global);
            self.drain_local(&mut local, ctx)?;
            self.retain_progress(local.progress.take());
            return Ok(());
        }
        let DistinctLocal {
            index: mut local_index,
            weights: local_weights,
            kept_batches: local_kept_batches,
            reservation: mut local_res,
            progress,
            ..
        } = local;
        keep_larger_progress(&mut global.progress, progress);
        let local_rb = concat_record_batches(&self.schema, &local_kept_batches)?;
        drop(local_kept_batches);
        if let Some(res) = local_res.as_mut() {
            res.absorb(&mut concat_res);
        }
        checked_row_count_u32(local_rb.num_rows(), "distinct combine")?;

        if ctx.is_cancelled() {
            *global = self.empty_table(None);
            return Err(Error::Cancelled);
        }
        let mut new_indices: Vec<u32> = Vec::new();

        local_index.release_slots();
        for (row, weight) in local_weights.into_iter().enumerate() {
            if row & 1023 == 0 && ctx.is_cancelled() {
                *global = self.empty_table(None);
                return Err(Error::Cancelled);
            }
            if weight != 0 && global.add_weight(local_index.key(row), weight)? {
                new_indices.push(checked_row_count_u32(row, "distinct combine local row")?);
            }
        }
        drop(local_index);

        if !new_indices.is_empty() {
            let unique_rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), new_indices.len())?
            } else if new_indices.len() == local_rb.num_rows() {
                compact_sparse_byte_view_record_batch(local_rb)?
            } else {
                let idx_arr = UInt32Array::from(new_indices);
                compact_sparse_byte_view_record_batch(take::take_record_batch(
                    &local_rb, &idx_arr,
                )?)?
            };
            if ctx.is_cancelled() {
                *global = self.empty_table(None);
                return Err(Error::Cancelled);
            }
            global.kept_bytes = global
                .kept_bytes
                .saturating_add(record_batch_memory_bytes(&unique_rb));
            global.kept_batches.push(unique_rb);
        }

        let est = global.estimated_memory_bytes();
        let kept_bytes = global.kept_bytes;
        let res = global
            .reservation
            .get_or_insert_with(|| ctx.reserve_memory("distinct_global"));
        if let Some(mut lr) = local_res.take() {
            res.absorb(&mut lr);
        }
        res.absorb(&mut concat_res);
        let over_budget = match res.resize(est) {
            // Leave room under the hard cap to gather the surviving rows.
            Ok(MemoryPressure::Ok) => kept_bytes > res.available_bytes(),
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget && !global.index.is_empty() {
            let mut drained = std::mem::replace(&mut *global, self.empty_table(None));
            drop(global);
            let mut progress = drained.progress.take();
            let spilled = self.spill_local_to_partitioner(drained, progress.as_mut(), ctx);
            self.retain_progress(progress);
            spilled?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let global = {
            let mut guard = self.global.lock().unwrap();
            std::mem::replace(&mut *guard, self.empty_table(None))
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            // Keep completed spill output off the memory budget of downstream set
            // breakers, whose replay reads and radix indexes can still need that space.
            self.output.spill_output();
            // Workers handed their credits to the global table. Keep one until the
            // last replayed partition reaches the spool.
            let mut global = global;
            let mut progress = global.progress.take();
            if !global.index.is_empty() {
                self.spill_local_to_partitioner(global, progress.as_mut(), ctx)?;
            } else {
                drop(global);
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let mut stack: Vec<_> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (AggregateSpillDepth::Radix(0), r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                check_aggregate_spill_cancellation(ctx)?;
                let mut part_tbl =
                    self.empty_table(Some(ctx.reserve_memory("distinct_part_merge")));
                let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                    aggregate_replay_chunks(batch, ctx, |chunk| {
                        part_tbl.replay_batch(&chunk, ctx)
                    })?;
                    Ok((
                        part_tbl.index.len(),
                        part_tbl.reservation.as_ref().unwrap().reserved(),
                    ))
                })?;
                if let AggregateReplay::Split(error) = replay {
                    let table_memory = part_tbl
                        .reservation
                        .take()
                        .unwrap_or_else(|| ctx.reserve_memory("distinct_part_merge"));
                    drop(part_tbl);
                    stack.extend(aggregate_spill_children(
                        &reader,
                        &self.schema,
                        AggregateSpillKey::Columns(self.schema.fields().len()),
                        self.hasher,
                        depth,
                        error,
                        table_memory,
                        ctx,
                    )?);
                    continue;
                }

                drop(reader);
                match progress.as_mut() {
                    Some(progress) => {
                        use_distinct_progress(progress, "set_distinct_progress", ctx, || {
                            part_tbl.emit_positive_to_spool(&self.schema, &self.output, ctx)
                        })?
                    }
                    None => part_tbl.emit_positive_to_spool(&self.schema, &self.output, ctx)?,
                }
            }
            drop(progress);

            check_aggregate_spill_cancellation(ctx)?;
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Keep the combine credit until the last retained row can be handed to the spool.
        let mut global = global;
        if let Some(mut progress) = global.progress.take() {
            use_distinct_progress(&mut progress, "set_distinct_progress", ctx, || {
                global.emit_positive_to_spool(&self.schema, &self.output, ctx)
            })?;
        } else {
            global.emit_positive_to_spool(&self.schema, &self.output, ctx)?;
        }
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

/// Encode a `ColumnarValue` into `row_keys` (used by `Sort`, `TopK`, and `Window`).
pub(crate) fn encode_columnar_sort_key(
    cv: &ColumnarValue,
    asc: bool,
    nulls_first: bool,
    row_keys: &mut [Vec<u8>],
) -> Result<()> {
    match cv {
        ColumnarValue::Array(arr) => {
            encode_sort_key_column(arr.as_ref(), asc, nulls_first, row_keys)
        }
        ColumnarValue::Scalar(v) => {
            let mut single = Vec::new();
            encode_value_ordered(v, asc, nulls_first, &mut single);
            for k in row_keys.iter_mut() {
                k.extend_from_slice(&single);
            }
            Ok(())
        }
        ColumnarValue::Dynamic(_) => Err(Error::Unsupported(
            "encode_columnar_sort_key does not support Dynamic values; use comparison fallback"
                .into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use std::collections::HashMap;

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::types::OrdValue;

    /// The array kernels of a global aggregate return what the per-row loop returns, for every
    /// type, validity shape, float special value and integer extreme.
    #[test]
    fn ungrouped_kernels_match_the_grouped_loop() {
        let n = 300usize;
        let null = |i: usize, every: usize| every != 0 && i.is_multiple_of(every);
        let mut outcomes = 0;
        for every in [0usize, 1, 3] {
            let opt = |i: usize| !null(i, every);
            let floats = [
                f64::NAN,
                -f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.0,
                1e308,
                -1e308,
                5e-324,
            ];
            let arrays: Vec<(DataType, ArrayRef)> = vec![
                (
                    DataType::Bool,
                    Arc::new(BooleanArray::from_iter(
                        (0..n).map(|i| opt(i).then_some(i % 2 == 0)),
                    )),
                ),
                (
                    DataType::Int32,
                    Arc::new(Int32Array::from_iter(
                        (0..n).map(|i| opt(i).then_some([i32::MIN, i32::MAX, 7][i % 3])),
                    )),
                ),
                (
                    DataType::Int64,
                    Arc::new(Int64Array::from_iter((0..n).map(|i| {
                        opt(i).then_some([i64::MAX, i64::MAX, i64::MIN, -1][i % 4])
                    }))),
                ),
                (
                    DataType::UInt64,
                    Arc::new(UInt64Array::from_iter(
                        (0..n).map(|i| opt(i).then_some(i as u64 + 3)),
                    )),
                ),
                (
                    DataType::UInt64,
                    Arc::new(UInt64Array::from_iter(
                        (0..n).map(|i| opt(i).then_some(u64::MAX - i as u64)),
                    )),
                ),
                (
                    DataType::Float32,
                    Arc::new(Float32Array::from_iter(
                        (0..n).map(|i| opt(i).then_some(floats[i % floats.len()] as f32)),
                    )),
                ),
                (
                    DataType::Float64,
                    Arc::new(Float64Array::from_iter(
                        (0..n).map(|i| opt(i).then_some(floats[i % floats.len()])),
                    )),
                ),
                (
                    DataType::Float64,
                    Arc::new(Float64Array::from_iter(
                        (0..n).map(|i| opt(i).then_some(floats[4 + i % 5])),
                    )),
                ),
                (
                    DataType::Timestamp,
                    Arc::new(TimestampMicrosecondArray::from_iter(
                        (0..n).map(|i| opt(i).then_some(1_000 - i as i64)),
                    )),
                ),
                (
                    DataType::VarChar,
                    Arc::new(StringViewArray::from_iter((0..n).map(|i| {
                        opt(i).then(|| format!("{}-{}", i * 7 % 31, "é".repeat(i % 20)))
                    }))),
                ),
                (
                    DataType::VarBytes,
                    Arc::new(BinaryViewArray::from_iter(
                        (0..n).map(|i| opt(i).then(|| vec![(i * 5 % 251) as u8; i % 20])),
                    )),
                ),
            ];
            for (ty, array) in arrays {
                for kind in [
                    AggKind::CountStar,
                    AggKind::Count,
                    AggKind::Sum,
                    AggKind::Avg,
                    AggKind::Min,
                    AggKind::Max,
                ] {
                    let numeric = !matches!(
                        ty,
                        DataType::Bool
                            | DataType::Timestamp
                            | DataType::VarChar
                            | DataType::VarBytes
                    );
                    if matches!(kind, AggKind::Sum | AggKind::Avg) && !numeric {
                        continue;
                    }
                    let output_type = match kind {
                        AggKind::CountStar | AggKind::Count => DataType::Int64,
                        AggKind::Avg => DataType::Float64,
                        AggKind::Sum => match ty {
                            DataType::Int32 | DataType::Int64 => DataType::Int64,
                            DataType::UInt64 => DataType::UInt64,
                            _ => DataType::Float64,
                        },
                        _ => ty,
                    };
                    let spec = VecAggSpec {
                        kind,
                        arg: None,
                        distinct: false,
                        output_type,
                    };
                    let run = |kernel: bool| -> Result<RecordBatch> {
                        let mut table = HashAggTable::new(&[], std::slice::from_ref(&spec));
                        table.ensure_ungrouped_slot();
                        for (offset, len) in [(0, 64), (64, 1), (65, 235)] {
                            let arg = Some(ColumnarValue::Array(array.slice(offset, len)));
                            let acc = &mut table.accs[0];
                            if !kernel || !acc.update_ungrouped(&arg, len)? {
                                acc.update_batch(arg, &vec![0; len], len)?;
                            }
                        }
                        let schema = build_partial_agg_schema(&[], std::slice::from_ref(&spec));
                        Ok(table.into_partial_batch(&schema)?.batch)
                    };
                    let case = format!("{kind:?}({ty:?}) null every {every}");
                    match (run(false), run(true)) {
                        (Ok(want), Ok(got)) => {
                            // Partial state holds exact sums and raw float bits.
                            for (want, got) in want.columns().iter().zip(got.columns()) {
                                assert_eq!(want.to_data(), got.to_data(), "{case}");
                            }
                            outcomes += 1;
                        }
                        (Err(want), Err(got)) => {
                            assert_eq!(want.to_string(), got.to_string(), "{case}");
                            outcomes += 1;
                        }
                        (want, got) => panic!("{case}: {want:?} vs {got:?}"),
                    }
                }
            }
        }
        assert_eq!(outcomes, 3 * (11 * 4 + 7 * 2));
    }

    /// A1.2.4: a worker whose sibling holds every free byte before its first batch still makes
    /// progress on its funded DISTINCT credit, one protected singleton at a time, and the result
    /// is exact. Withholding the credit (negative control) reproduces the stress failure: a
    /// single-row update refused with nothing left to drain locally.
    #[test]
    fn distinct_worker_progresses_on_its_credit_when_a_sibling_holds_all_memory() {
        for protected in [true, false] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 256 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let input_schema = arrow_schema_from_types(&[
                ("g", DataType::Int64, false),
                ("v", DataType::Int64, false),
            ]);
            let column = |index: usize, name: &str| {
                VecExpr::from_bound(&BoundExpr::ColumnRef {
                    index,
                    name: name.into(),
                    data_type: DataType::Int64,
                })
            };
            let mut sink = HashAggregateSink::new(
                vec![column(0, "g")],
                vec![DataType::Int64],
                vec![VecAggSpec {
                    kind: AggKind::Count,
                    arg: Some(column(1, "v")),
                    distinct: true,
                    output_type: DataType::Int64,
                }],
                arrow_schema_from_types(&[
                    ("g", DataType::Int64, false),
                    ("n", DataType::Int64, false),
                ]),
                Arc::clone(&output),
            );
            sink.hasher = PartitionHasher::from_seed(41);
            let mut local = sink.init_local(&ctx).unwrap();
            if !protected {
                local.progress = None;
            }
            let mem = Arc::clone(ctx.memory_manager());
            let mut sibling = ctx.reserve_memory("test_sibling_worker");
            sibling.try_grow(mem.available_bytes()).unwrap();
            let rows = 96i64;
            let batch = RecordBatch::try_new(
                Arc::clone(&input_schema),
                vec![
                    Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 4))),
                    Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 24))),
                ],
            )
            .unwrap();
            let result = sink.consume(ExecBatch::new(batch), &mut local, &ctx);
            if !protected {
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "{result:?}"
                );
                drop((local, sibling, sink, output));
                assert_eq!(mem.used_bytes(), 0);
                continue;
            }
            if let Err(err) = result {
                let trace = mem.admission_trace();
                panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(6)..]);
            }
            assert!(sink.spilled.load(AtomicOrdering::Acquire));
            assert!(mem.admission_outcome_count(AdmissionOutcome::FallbackSucceeded) > 0);
            assert!(mem.peak_bytes() <= mem.limit_bytes());
            drop(sibling);
            sink.combine(local, &ctx).unwrap();
            sink.finalize(&ctx).unwrap();
            let source = SpoolSource::new(output);
            let mut input = source.init_local(&ctx).unwrap();
            let mut out = Vec::new();
            while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
                batch.append_rows(&mut out).unwrap();
            }
            out.sort_by_key(|row| match row[0] {
                Value::Int64(g) => g,
                _ => unreachable!(),
            });
            // Group g holds v in {g, g + 4, ..., g + 20}: six distinct values each.
            assert_eq!(
                out,
                (0..4)
                    .map(|g| vec![Value::Int64(g), Value::Int64(6)])
                    .collect::<Vec<_>>()
            );
            drop((input, source, sink));
            assert_eq!(mem.used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn mixed_distinct_first_chunk_requires_the_worker_loan() {
        for with_credit in [false, true] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 256 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let input_schema = arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("v", DataType::Int64, false),
            ]);
            let column = |index: usize, name: &str, data_type| {
                VecExpr::from_bound(&BoundExpr::ColumnRef {
                    index,
                    name: name.into(),
                    data_type,
                })
            };
            let mut sink = HashAggregateSink::new(
                vec![column(0, "g", DataType::VarChar)],
                vec![DataType::VarChar],
                vec![
                    VecAggSpec {
                        kind: AggKind::Count,
                        arg: Some(column(1, "v", DataType::Int64)),
                        distinct: true,
                        output_type: DataType::Int64,
                    },
                    VecAggSpec {
                        kind: AggKind::Count,
                        arg: Some(column(1, "v", DataType::Int64)),
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ],
                arrow_schema_from_types(&[
                    ("g", DataType::VarChar, false),
                    ("n", DataType::Int64, false),
                    ("total", DataType::Int64, false),
                ]),
                Arc::clone(&output),
            );
            sink.hasher = PartitionHasher::from_seed(41);
            let group = |i: i64| format!("g{:02}_{}", i % 8, "k".repeat(96));
            let mut local = sink.init_local(&ctx).unwrap();
            let rows = 64i64;
            let batch = RecordBatch::try_new(
                Arc::clone(&input_schema),
                vec![
                    Arc::new(StringViewArray::from_iter_values((0..rows).map(group))),
                    Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 16))),
                ],
            )
            .unwrap();
            sink.consume(ExecBatch::new(batch), &mut local, &ctx)
                .unwrap();
            assert!(!sink.spilled.load(AtomicOrdering::Acquire));
            assert!(local.table.num_groups > 0);
            // A sibling takes every free byte. Relief must still drain this
            // worker, from its first key chunk through the radix writer setup.
            let mem = Arc::clone(ctx.memory_manager());
            // A previous writer still holds the first-key credit. Keep its charge
            // live, and withhold the worker loan in the negative control only.
            let prior = local.table.distinct.take_drain_credit();
            let withheld = if with_credit {
                None
            } else {
                local.progress.take()
            };
            let barrier = std::sync::Barrier::new(2);
            let result = std::thread::scope(|scope| {
                let competitor = scope.spawn(|| {
                    let mut sibling = ctx.reserve_memory("test_sibling_worker");
                    sibling.try_grow(mem.available_bytes()).unwrap();
                    barrier.wait();
                    barrier.wait();
                    drop(sibling);
                });
                barrier.wait();
                let result = sink.relieve_pressure(&mut local, &ctx);
                barrier.wait();
                competitor.join().unwrap();
                result
            });
            drop((prior, withheld));
            assert!(
                mem.admission_trace()
                    .iter()
                    .any(|e| e.label == "hash_agg_distinct_drain"
                        && e.outcome
                            == if with_credit {
                                AdmissionOutcome::Loaned
                            } else {
                                AdmissionOutcome::Refused
                            })
            );
            if !with_credit {
                assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
                drop((local, output, sink));
                assert_eq!(mem.used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                continue;
            }
            result.unwrap();
            assert!(mem.peak_bytes() <= mem.limit_bytes());
            sink.combine(local, &ctx).unwrap();
            sink.finalize(&ctx).unwrap();
            let source = SpoolSource::new(output);
            let mut input = source.init_local(&ctx).unwrap();
            let mut out = Vec::new();
            while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
                batch.append_rows(&mut out).unwrap();
            }
            out.sort_by(|a, b| format!("{:?}", a[0]).cmp(&format!("{:?}", b[0])));
            // Group i % 8 sees v in {i % 16}: two distinct values each.
            let expected: Vec<_> = (0..8)
                .map(|g| vec![Value::VarChar(group(g)), Value::Int64(2), Value::Int64(8)])
                .collect();
            assert_eq!(out, expected);
            drop((input, source, sink));
            assert_eq!(mem.used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn distinct_aggregate_relief_at_the_hard_limit_drains_on_the_worker_credit() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let input_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("v", DataType::Int64, false),
        ]);
        let column = |index: usize, name: &str, data_type| {
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index,
                name: name.into(),
                data_type,
            })
        };
        let mut sink = HashAggregateSink::new(
            vec![column(0, "g", DataType::VarChar)],
            vec![DataType::VarChar],
            vec![VecAggSpec {
                kind: AggKind::Count,
                arg: Some(column(1, "v", DataType::Int64)),
                distinct: true,
                output_type: DataType::Int64,
            }],
            arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("n", DataType::Int64, false),
            ]),
            Arc::clone(&output),
        );
        sink.hasher = PartitionHasher::from_seed(41);
        let group = |i: i64| format!("g{:02}_{}", i % 8, "k".repeat(96));
        let mut local = sink.init_local(&ctx).unwrap();
        let rows = 64i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(StringViewArray::from_iter_values((0..rows).map(group))),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 16))),
            ],
        )
        .unwrap();
        sink.consume(ExecBatch::new(batch), &mut local, &ctx)
            .unwrap();
        assert!(!sink.spilled.load(AtomicOrdering::Acquire));
        assert!(local.table.num_groups > 0);
        // A sibling takes every free byte. Relief must still drain this
        // worker, from its first key chunk through the radix writer setup.
        let mem = Arc::clone(ctx.memory_manager());
        let mut sibling = ctx.reserve_memory("test_sibling_worker");
        sibling.try_grow(mem.available_bytes()).unwrap();
        if let Err(err) = sink.relieve_pressure(&mut local, &ctx) {
            let trace = mem.admission_trace();
            panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(6)..]);
        }
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        assert!(mem.admission_trace().iter().any(|e| {
            e.label == "hash_agg_distinct_progress"
                && e.outcome == AdmissionOutcome::FallbackSucceeded
        }));
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        drop(sibling);
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        let source = SpoolSource::new(output);
        let mut input = source.init_local(&ctx).unwrap();
        let mut out = Vec::new();
        while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
            batch.append_rows(&mut out).unwrap();
        }
        out.sort_by(|a, b| format!("{:?}", a[0]).cmp(&format!("{:?}", b[0])));
        // Group i % 8 sees v in {i % 16}: two distinct values each.
        let expected: Vec<_> = (0..8)
            .map(|g| vec![Value::VarChar(group(g)), Value::Int64(2)])
            .collect();
        assert_eq!(out, expected);
        drop((input, source, sink));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn distinct_aggregates_spill_when_worker_merge_cannot_admit_growth() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            spill_trigger_ratio: 1.0,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let input_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type: DataType::Int64,
        });
        let mut sink = HashAggregateSink::new(
            vec![],
            vec![],
            vec![
                VecAggSpec {
                    kind: AggKind::Count,
                    arg: Some(arg),
                    distinct: true,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::CountStar,
                    arg: None,
                    distinct: false,
                    output_type: DataType::Int64,
                },
            ],
            arrow_schema_from_types(&[
                ("n", DataType::Int64, false),
                ("total", DataType::Int64, false),
            ]),
            Arc::clone(&output),
        );
        sink.hasher = PartitionHasher::from_seed(23);
        let worker = |start: i64| {
            let mut local = sink.init_local(&ctx).unwrap();
            let batch = RecordBatch::try_new(
                Arc::clone(&input_schema),
                vec![Arc::new(Int64Array::from_iter_values(start..start + 850))],
            )
            .unwrap();
            sink.consume(ExecBatch::new(batch), &mut local, &ctx)
                .unwrap();
            assert_eq!(local.table.distinct.len(), 850);
            assert!(!sink.spilled.load(AtomicOrdering::Acquire));
            local
        };
        sink.combine(worker(0), &ctx).unwrap();
        let local = worker(425);
        let mut pressure = ctx.reserve_memory("test_distinct_combine_pressure");
        pressure.try_grow(32 * 1024).unwrap();
        assert!(!ctx.memory_manager().should_spill());
        sink.combine(local, &ctx).unwrap();
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        drop(pressure);
        sink.finalize(&ctx).unwrap();
        assert!(stats.snapshot().bytes_spilled > 0);
        assert!(stats.snapshot().peak_memory_bytes <= cfg.memory_limit_bytes as u64);
        let source = SpoolSource::new(output);
        let mut input = source.init_local(&ctx).unwrap();
        let batch = source.next_batch(&mut input, &ctx).unwrap().unwrap();
        let mut rows = Vec::new();
        batch.append_rows(&mut rows).unwrap();
        assert_eq!(rows, vec![vec![Value::Int64(1275), Value::Int64(1700)]]);
        assert!(source.next_batch(&mut input, &ctx).unwrap().is_none());
        // Spool reads keep each batch's owner (F-012): the result stays charged until dropped.
        assert!(batch.is_charged_or_pinned());
        drop(batch);
        drop(input);
        drop(source);
        drop(sink);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
    use crate::exec::pipeline::spool::{NegateOp, SpoolSource};
    use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BoundExpr;

    #[test]
    fn distinct_aggregates_spill_hot_groups_and_mixed_ungrouped_specs() {
        let input_schema =
            arrow_schema_from_types(&[("g", DataType::Int64, true), ("v", DataType::Int64, true)]);
        let group = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::Int64,
        });
        let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "v".into(),
            data_type: DataType::Int64,
        });
        for grouped in [false, true] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 256 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let mut fields = Vec::new();
            if grouped {
                fields.push(("g", DataType::Int64, true));
            }
            fields.extend([
                ("n", DataType::Int64, false),
                ("s", DataType::Int64, true),
                ("a", DataType::Float64, true),
                ("total", DataType::Int64, false),
                ("ordinary_sum", DataType::Int64, true),
            ]);
            let mut sink = HashAggregateSink::new(
                if grouped { vec![group.clone()] } else { vec![] },
                if grouped {
                    vec![DataType::Int64]
                } else {
                    vec![]
                },
                [
                    (AggKind::Count, DataType::Int64, true),
                    (AggKind::Sum, DataType::Int64, true),
                    (AggKind::Avg, DataType::Float64, true),
                    (AggKind::CountStar, DataType::Int64, false),
                    (AggKind::Sum, DataType::Int64, false),
                ]
                .into_iter()
                .map(|(kind, output_type, distinct)| VecAggSpec {
                    kind,
                    arg: (kind != AggKind::CountStar).then(|| arg.clone()),
                    distinct,
                    output_type,
                })
                .collect(),
                arrow_schema_from_types(&fields),
                Arc::clone(&output),
            );
            sink.hasher = PartitionHasher::from_seed(23);
            if !grouped {
                let empty_output = Arc::new(SpoolBuffer::new());
                let empty_sink = HashAggregateSink::new(
                    vec![],
                    vec![],
                    sink.aggs.clone(),
                    Arc::clone(&sink.output_schema),
                    Arc::clone(&empty_output),
                );
                empty_sink.finalize(&ctx).unwrap();
                let source = SpoolSource::new(empty_output);
                let mut input = source.init_local(&ctx).unwrap();
                let mut rows = Vec::new();
                source
                    .next_batch(&mut input, &ctx)
                    .unwrap()
                    .unwrap()
                    .append_rows(&mut rows)
                    .unwrap();
                assert_eq!(
                    rows,
                    vec![vec![
                        Value::Int64(0),
                        Value::Null,
                        Value::Null,
                        Value::Int64(0),
                        Value::Null
                    ]],
                );
                assert!(source.next_batch(&mut input, &ctx).unwrap().is_none());
            }
            const N: i64 = 6_000;
            let null_row = ExecBatch::new(
                rows_to_record_batch(&input_schema, &[vec![Value::Null, Value::Null]]).unwrap(),
            );
            for worker in 0..2 {
                let mut local = sink.init_local(&ctx).unwrap();
                if worker == 0 {
                    sink.consume(null_row.clone(), &mut local, &ctx).unwrap();
                }
                for start in (0..N).step_by(128) {
                    let rows = (start..(start + 128).min(N))
                        .map(|v| vec![Value::Int64(7), Value::Int64(v)])
                        .collect::<Vec<_>>();
                    let batch = ExecBatch::new(rows_to_record_batch(&input_schema, &rows).unwrap());
                    sink.consume(batch, &mut local, &ctx).unwrap();
                }
                sink.combine(local, &ctx).unwrap();
            }
            sink.finalize(&ctx).unwrap();
            assert!(stats.snapshot().bytes_spilled > 0);
            assert!(stats.snapshot().peak_memory_bytes <= cfg.memory_limit_bytes as u64);
            let source = SpoolSource::new(output);
            let mut input = source.init_local(&ctx).unwrap();
            let mut actual = Vec::new();
            while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
                batch.append_rows(&mut actual).unwrap();
            }
            let mut hot = vec![
                Value::Int64(N),
                Value::Int64(N * (N - 1) / 2),
                Value::Float64((N - 1) as f64 / 2.0),
                Value::Int64(2 * N + i64::from(!grouped)),
                Value::Int64(N * (N - 1)),
            ];
            let expected = if grouped {
                hot.insert(0, Value::Int64(7));
                actual.sort_by_key(|row| row[0].as_ord());
                vec![
                    vec![
                        Value::Null,
                        Value::Int64(0),
                        Value::Null,
                        Value::Null,
                        Value::Int64(1),
                        Value::Null,
                    ],
                    hot,
                ]
            } else {
                vec![hot]
            };
            assert_eq!(actual, expected);
            drop(input);
            drop(source);
            drop(sink);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    /// `F-009`: when the whole group table cannot be converted to partials at once, the spill
    /// converts admitted group ranges instead and the final result is unchanged.
    #[test]
    fn grouped_spill_converts_group_ranges_when_whole_table_is_refused() {
        let schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("v", DataType::Int64, false),
        ]);
        let groups = 2048i64;
        let input = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..groups)),
                    Arc::new(Int64Array::from_iter_values((0..groups).map(|g| g * 3))),
                ],
            )
            .unwrap(),
        );
        let col = |index: usize, name: &str| {
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index,
                name: name.into(),
                data_type: DataType::Int64,
            })
        };
        let output_schema =
            arrow_schema_from_types(&[("g", DataType::Int64, false), ("s", DataType::Int64, true)]);
        let cfg = ExecutionConfig {
            memory_limit_bytes: 4 * 1024 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![col(0, "g")],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col(1, "v")),
                distinct: false,
                output_type: DataType::Int64,
            }],
            Arc::clone(&output_schema),
            Arc::clone(&output),
        );
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(input, &mut local, &ctx).unwrap();
        let HashAggLocal {
            mut table,
            mut reservation,
            ..
        } = local;
        assert_eq!(table.num_groups, groups as usize);
        // Start from the state the spill converts: no key map, exact live charge.
        table.index.release_slots();
        reservation.resize(table.estimated_memory_bytes()).unwrap();
        let n = table.num_groups;
        let whole = partial_materialization_bytes(
            sink.partial_schema.fields().len(),
            n,
            table.partial_payload_bytes_range(0, n),
            true,
        );
        let mut held = ctx.reserve_memory("competing");
        let manager = ctx.memory_manager();
        held.try_grow(manager.limit_bytes() - manager.used_bytes() - whole * 3 / 4)
            .unwrap();
        assert!(reservation.available_bytes() < whole);

        // Probe 2(d)(iii): paused before conversion, the table is still charged, so a competing
        // reservation can take at most what is left beside it.
        let table_charge = reservation.reserved();
        let charged_floor = held.reserved() + table_charge;
        assert!(table_charge > 0);
        let paused = Arc::new(AtomicBool::new(false));
        let (hook_mgr, hook_paused) = (Arc::clone(ctx.memory_manager()), Arc::clone(&paused));
        set_test_before_agg_spill_convert_hook(Some(Box::new(move || {
            assert!(hook_mgr.used_bytes() >= charged_floor);
            let mut competing = hook_mgr.reserve("paused_competitor", None);
            assert!(
                competing
                    .try_grow(hook_mgr.limit_bytes() - charged_floor + 1)
                    .is_err()
            );
            hook_paused.store(true, AtomicOrdering::Release);
        })));
        let written = sink.write_ordinary_partials(table, reservation, &ctx);
        set_test_before_agg_spill_convert_hook(None);
        written.unwrap();
        assert!(paused.load(AtomicOrdering::Acquire));
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        drop(held);
        sink.finalize(&ctx).unwrap();

        let source = SpoolSource::new(output);
        let mut local = source.init_local(&ctx).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            let g = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let s = batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            actual.extend((0..batch.num_rows()).map(|row| (g.value(row), s.value(row))));
        }
        actual.sort_unstable();
        let expected: Vec<_> = (0..groups).map(|g| (g, g * 3)).collect();
        assert_eq!(actual, expected);
    }

    /// A1.3.1: a worker's grouped table answers another worker's relief request. Without a
    /// relief hook the aggregate published no estimate and was acknowledged with zero, so a
    /// refused projection upstream of `GROUP BY` failed with `NoRelief` while the sibling's
    /// table held the memory.
    #[test]
    fn grouped_table_relieves_a_sibling_workers_refused_admission() {
        use crate::exec::pipeline::pressure::{request_relief, with_relief, with_worker};

        let schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("v", DataType::Int64, false),
        ]);
        let groups = 2048i64;
        let input = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..groups)),
                    Arc::new(Int64Array::from_iter_values((0..groups).map(|g| g * 3))),
                ],
            )
            .unwrap(),
        );
        let col = |index: usize, name: &str| {
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index,
                name: name.into(),
                data_type: DataType::Int64,
            })
        };
        let output_schema =
            arrow_schema_from_types(&[("g", DataType::Int64, false), ("s", DataType::Int64, true)]);
        let cfg = ExecutionConfig {
            memory_limit_bytes: 4 * 1024 * 1024,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![col(0, "g")],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col(1, "v")),
                distinct: false,
                output_type: DataType::Int64,
            }],
            Arc::clone(&output_schema),
            Arc::clone(&output),
        );
        let mut holder = sink.init_local(&ctx).unwrap();
        sink.consume(input, &mut holder, &ctx).unwrap();
        let table_charge = sink.relievable_bytes(&holder);
        assert!(table_charge > 0);
        assert_eq!(table_charge, holder.reservation.reserved());

        // Everything else is taken, so the requester's batch fits only once the table spills.
        let manager = ctx.memory_manager();
        let mut competing = ctx.reserve_memory("competing");
        competing
            .try_grow(manager.limit_bytes() - manager.used_bytes())
            .unwrap();
        let wanted = table_charge / 2;
        let registry = ctx.relief_registry();
        let requester = registry.register(0);
        let responder = registry.register(1);
        responder.publish(sink.relievable_bytes(&holder));
        let done = AtomicBool::new(false);
        let (admitted, holder) = std::thread::scope(|scope| {
            let (sink, ctx, done) = (&sink, &ctx, &done);
            // The sibling acknowledges between batches, as `run_worker` does after `consume`.
            let sibling = scope.spawn(move || {
                let holder = std::cell::RefCell::new(holder);
                let relief = || {
                    let mut local = holder.borrow_mut();
                    let released = sink.relieve_pressure(&mut local, ctx)?;
                    responder.publish(sink.relievable_bytes(&local));
                    Ok(released)
                };
                with_worker(Some(&responder), || {
                    with_relief(&relief, || {
                        while !done.load(AtomicOrdering::Acquire) {
                            responder.acknowledge(ctx).unwrap();
                            std::thread::yield_now();
                        }
                    })
                });
                drop(responder);
                holder.into_inner()
            });
            let mut batch = ctx.reserve_memory("project_output");
            let admitted =
                with_worker(Some(&requester), || request_relief(&mut batch, wanted, ctx))
                    .map(|()| batch.reserved());
            done.store(true, AtomicOrdering::Release);
            (admitted, sibling.join().unwrap())
        });
        drop(requester);
        assert_eq!(admitted.unwrap(), wanted);
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        assert_eq!(holder.table.num_groups, 0);
        assert_eq!(sink.relievable_bytes(&holder), 0);
        let trace = manager.admission_trace();
        assert!(trace.iter().any(|event| {
            event.label == "worker_relief"
                && event.requested == table_charge
                && event.outcome == AdmissionOutcome::FallbackSucceeded
        }));
        assert!(trace.iter().any(|event| {
            event.label == "project_output"
                && event.outcome == AdmissionOutcome::FallbackSucceeded
                && event.relief_acknowledged == 1
        }));

        drop(competing);
        sink.combine(holder, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        let source = SpoolSource::new(output);
        let mut local = source.init_local(&ctx).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            let g = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let s = batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            actual.extend((0..batch.num_rows()).map(|row| (g.value(row), s.value(row))));
        }
        actual.sort_unstable();
        let expected: Vec<_> = (0..groups).map(|g| (g, g * 3)).collect();
        assert_eq!(actual, expected);
        drop((local, source, sink));
        assert_eq!(manager.used_bytes(), 0);
    }

    #[test]
    fn grouped_float_aggregates_match_across_spill_partials() {
        let schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("v", DataType::Float64, true),
        ]);
        let batch = |values: &[(i64, Option<f64>)]| {
            ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter_values(values.iter().map(|(g, _)| *g))),
                        Arc::new(Float64Array::from_iter(values.iter().map(|(_, v)| *v))),
                    ],
                )
                .unwrap(),
            )
        };
        let tiny = f64::from_bits(1);
        let canonical_nan = f64::from_bits(0x7ff8_0000_0000_0000);
        let batches = [
            batch(&[
                (0, Some(1e20)),
                (1, Some(-1e20)),
                (2, Some(-0.0)),
                (3, Some(f64::INFINITY)),
                (4, Some(f64::from_bits(0xfff8_0000_0000_0001))),
                (5, None),
                (6, Some(f64::INFINITY)),
                (7, Some(f64::NEG_INFINITY)),
                (8, Some(-tiny)),
                (9, Some(f64::MAX)),
            ]),
            batch(&[
                (0, Some(-1e20)),
                (0, Some(1.0)),
                (1, Some(1e20)),
                (1, Some(tiny)),
                (2, Some(0.0)),
                (3, Some(f64::NEG_INFINITY)),
                (4, Some(2.0)),
                (5, None),
                (6, Some(-4.0)),
                (7, Some(4.0)),
                (8, Some(0.0)),
                (8, Some(0.0)),
                (9, Some(f64::MAX)),
            ]),
            batch(&[(0, Some(1.0))]),
        ];
        let group = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::Int64,
        });
        let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "v".into(),
            data_type: DataType::Float64,
        });
        let output_schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("s", DataType::Float64, true),
            ("a", DataType::Float64, true),
        ]);

        for distinct in [false, true] {
            for spill in [true, false] {
                let cfg = ExecutionConfig {
                    memory_limit_bytes: 256 * 1024,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let output = Arc::new(SpoolBuffer::new());
                let mut sink = HashAggregateSink::new(
                    vec![group.clone()],
                    vec![DataType::Int64],
                    [AggKind::Sum, AggKind::Avg]
                        .into_iter()
                        .map(|kind| VecAggSpec {
                            kind,
                            arg: Some(arg.clone()),
                            distinct,
                            output_type: DataType::Float64,
                        })
                        .collect(),
                    Arc::clone(&output_schema),
                    Arc::clone(&output),
                );
                sink.hasher = PartitionHasher::from_seed(23);
                let mut held = ctx.reserve_memory("test_grouped_float_spill_pressure");
                if spill {
                    held.try_grow(ctx.memory_manager().spill_trigger_bytes())
                        .unwrap();
                }
                let mut local = sink.init_local(&ctx).unwrap();
                for input in &batches {
                    sink.consume(input.clone(), &mut local, &ctx).unwrap();
                }
                drop(held);
                sink.combine(local, &ctx).unwrap();
                assert_eq!(sink.spilled.load(AtomicOrdering::Acquire), spill);
                sink.finalize(&ctx).unwrap();
                assert_eq!(stats.snapshot().bytes_spilled > 0, spill);

                let source = SpoolSource::new(output);
                let mut local = source.init_local(&ctx).unwrap();
                let mut actual = Vec::new();
                while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                    let g = batch
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let s = batch
                        .batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();
                    let a = batch
                        .batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();
                    for row in 0..batch.num_rows() {
                        let bits = |col: &Float64Array| {
                            col.is_valid(row).then(|| col.value(row).to_bits())
                        };
                        actual.push((g.value(row), bits(s), bits(a)));
                    }
                }
                actual.sort_unstable_by_key(|row| row.0);
                let (sum, avg) = if distinct {
                    (1.0, 1.0 / 3.0)
                } else {
                    (2.0, 0.5)
                };
                let max_terms = if distinct { f64::MAX } else { f64::INFINITY };
                let expected = [
                    (0, Some(sum), Some(avg)),
                    (1, Some(tiny), Some(0.0)),
                    (2, Some(0.0), Some(0.0)),
                    (3, Some(canonical_nan), Some(canonical_nan)),
                    (4, Some(canonical_nan), Some(canonical_nan)),
                    (5, None, None),
                    (6, Some(f64::INFINITY), Some(f64::INFINITY)),
                    (7, Some(f64::NEG_INFINITY), Some(f64::NEG_INFINITY)),
                    (8, Some(-tiny), Some(-0.0)),
                    (9, Some(max_terms), Some(max_terms)),
                ]
                .map(|(g, s, a)| (g, s.map(f64::to_bits), a.map(f64::to_bits)));
                assert_eq!(actual, expected, "distinct={distinct}, spill={spill}");
            }
        }
    }

    #[test]
    fn ungrouped_float_aggregates_match_across_local_and_distinct_spill_routes() {
        for data_type in [DataType::Float32, DataType::Float64] {
            let schema = arrow_schema_from_types(&[("v", data_type, true)]);
            let batch = |values: Vec<Option<f64>>| {
                let array: ArrayRef = match data_type {
                    DataType::Float32 => Arc::new(Float32Array::from_iter(
                        values.into_iter().map(|v| v.map(|v| v as f32)),
                    )),
                    _ => Arc::new(Float64Array::from(values)),
                };
                ExecBatch::new(RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap())
            };
            let batches = [
                batch(vec![Some(1e20)]),
                batch(vec![Some(-1e20), Some(1.0), Some(1.0), None]),
                batch(vec![Some(-0.0), Some(0.0)]),
            ];
            let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type,
            });
            let output_schema = arrow_schema_from_types(&[("out", DataType::Float64, true)]);

            for (distinct, split, seed) in [
                (false, false, None),
                (false, true, None),
                (true, false, None),
                (true, true, Some(23)),
                (true, true, Some(113)),
            ] {
                let spill = seed.is_some();
                for kind in [AggKind::Sum, AggKind::Avg] {
                    let cfg = ExecutionConfig {
                        memory_limit_bytes: 256 * 1024,
                        ..ExecutionConfig::default()
                    };
                    let stats = AtomicExecutionStats::default();
                    let cancelled = AtomicBool::new(false);
                    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                    let output = Arc::new(SpoolBuffer::new());
                    let mut sink = HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![VecAggSpec {
                            kind,
                            arg: Some(arg.clone()),
                            distinct,
                            output_type: DataType::Float64,
                        }],
                        Arc::clone(&output_schema),
                        Arc::clone(&output),
                    );
                    let mut held = ctx.reserve_memory("test_ungrouped_float_spill_pressure");
                    if let Some(seed) = seed {
                        sink.hasher = PartitionHasher::from_seed(seed);
                        held.try_grow(ctx.memory_manager().spill_trigger_bytes())
                            .unwrap();
                    }
                    let mut local = sink.init_local(&ctx).unwrap();
                    for input in &batches {
                        sink.consume(input.clone(), &mut local, &ctx).unwrap();
                        if split {
                            sink.combine(local, &ctx).unwrap();
                            local = sink.init_local(&ctx).unwrap();
                        }
                    }
                    drop(held);
                    sink.combine(local, &ctx).unwrap();
                    assert_eq!(sink.spilled.load(AtomicOrdering::Acquire), spill);
                    sink.finalize(&ctx).unwrap();
                    assert_eq!(stats.snapshot().bytes_spilled > 0, spill);

                    let source = SpoolSource::new(output);
                    let mut local = source.init_local(&ctx).unwrap();
                    let batch = source.next_batch(&mut local, &ctx).unwrap().unwrap();
                    let out = batch
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();
                    let (sum, count) = if distinct { (1.0_f64, 5.0) } else { (2.0, 6.0) };
                    let expected = if kind == AggKind::Sum {
                        sum
                    } else {
                        sum / count
                    };
                    assert_eq!(out.len(), 1);
                    assert!(out.is_valid(0));
                    assert_eq!(
                        out.value(0).to_bits(),
                        expected.to_bits(),
                        "{data_type:?} {kind:?}, distinct={distinct}, split={split}, seed={seed:?}",
                    );
                }
            }
        }
    }

    #[test]
    fn avg_keeps_integer_only_groups_compact_and_rounds_mixed_subtotals_separately() {
        let spec = VecAggSpec {
            kind: AggKind::Avg,
            arg: None,
            distinct: false,
            output_type: DataType::Float64,
        };
        let mut acc = ColAggAcc::new(&spec);
        acc.push_empty_group();
        acc.push_empty_group();
        let integers = ColumnarValue::Dynamic(vec![
            Value::Int64(i64::MAX),
            Value::Int64(1 - i64::MAX),
            Value::Null,
            Value::UInt64((1 << 53) + 1),
        ]);
        acc.update_batch(Some(integers), &[0, 0, 0, 1], 4).unwrap();
        assert_eq!(acc.replay_payload_bytes(), 0);
        acc.update_batch(
            Some(ColumnarValue::Scalar(Value::Float64(
                -((1_u64 << 53) as f64),
            ))),
            &[1],
            1,
        )
        .unwrap();
        assert_eq!(acc.replay_payload_bytes(), size_of::<ExactFloatSum>());
        let mut partials = Vec::new();
        acc.append_partial_arrays(&mut partials);
        let schema = build_partial_agg_schema(&[], std::slice::from_ref(&spec));
        let batch = RecordBatch::try_new(schema, partials).unwrap();
        let mut merged = ColAggAcc::new(&spec);
        merged.push_empty_group();
        merged.push_empty_group();
        let mut col = 0;
        merged
            .merge_partial_columns(&batch, &mut col, &[0, 1])
            .unwrap();
        assert_eq!(col, batch.num_columns());
        let output = merged.into_arrow_array().unwrap();
        let values = output.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(values.values().as_ref(), &[0.5, 0.0]);
        assert_eq!(values.value(1).to_bits(), 0.0_f64.to_bits());
    }

    fn test_aggregate_spill_writer(
        schema: &SchemaRef,
        weighted: bool,
        ctx: &ExecContext<'_>,
    ) -> RadixPartitionWriter {
        RadixPartitionWriter::new(
            Arc::clone(schema),
            weighted,
            2,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("test_aggregate_spill"),
            1,
        )
    }

    #[test]
    fn grouped_replay_repartitions_the_rejected_final_block_once() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 27 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let types = [DataType::VarChar];
        let aggs = [VecAggSpec {
            kind: AggKind::CountStar,
            arg: None,
            distinct: false,
            output_type: DataType::Int64,
        }];
        let schema = build_partial_agg_schema(&types, &aggs);
        let hasher = PartitionHasher::from_seed(23);
        let child_hasher = hasher.next_depth(1);
        let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
        let child_partition = |key: &str| {
            let mut encoded = Vec::new();
            encode_value_ordered(&Value::VarChar(key.into()), true, false, &mut encoded);
            child_hasher.partition_of(&encoded, partitions)
        };
        let suffix = "x".repeat(4_500);
        let first = format!("first-{suffix}");
        let second = (0..64)
            .map(|n| format!("{n}-{suffix}"))
            .find(|key| child_partition(key) != child_partition(&first))
            .unwrap();
        let partial = |keys: &[&str], counts: Vec<i64>| {
            ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(StringViewArray::from_iter_values(keys.iter().copied())),
                        Arc::new(Int64Array::from(counts)),
                    ],
                )
                .unwrap(),
            )
        };
        let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
        writer
            .push_partition_batch(0, partial(&[&first], vec![3]), &stats)
            .unwrap();
        writer
            .push_partition_batch(0, partial(&[&first, &second], vec![5, 7]), &stats)
            .unwrap();
        let reader = writer
            .finish(&stats)
            .unwrap()
            .into_iter()
            .flatten()
            .next()
            .unwrap();
        let _ = &reader;
        assert_eq!(reader.block_count(), 3);

        let depth = AggregateSpillDepth::Radix(0);
        let mut partial_table = HashAggTable::new(&types, &aggs);
        let mut res = ctx.reserve_memory("test_partial_groups");
        let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
            aggregate_replay_chunks(batch, &ctx, |chunk| {
                partial_table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
            })?;
            Ok((partial_table.num_groups, res.reserved()))
        })
        .unwrap();
        let AggregateReplay::Split(Some(error @ Error::MemoryLimitExceeded { .. })) = replay else {
            panic!("the final block must require hard-cap repartitioning");
        };
        assert_eq!(partial_table.num_groups, 1);
        assert!(matches!(&partial_table.accs[0], ColAggAcc::CountStar(counts) if counts == &[8]));
        assert!(res.reserved() >= 2 * first.len());
        drop(partial_table);

        let children = aggregate_spill_children(
            &reader,
            &schema,
            AggregateSpillKey::Columns(1),
            hasher,
            depth,
            Some(error),
            res,
            &ctx,
        )
        .unwrap();
        drop(reader);
        assert_eq!(children.len(), 2);
        let mut results = HashMap::new();
        for (depth, reader) in children {
            let mut table = HashAggTable::new(&types, &aggs);
            let mut res = ctx.reserve_memory("test_repartition_groups");
            let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
                aggregate_replay_chunks(batch, &ctx, |chunk| {
                    table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
                })?;
                Ok((table.num_groups, res.reserved()))
            })
            .unwrap();
            assert!(matches!(replay, AggregateReplay::Complete));
            let GroupKeyCol::VarChar(keys) = table.group_cols.pop().unwrap() else {
                unreachable!()
            };
            let ColAggAcc::CountStar(counts) = table.accs.pop().unwrap() else {
                unreachable!()
            };
            for (key, count) in keys.into_iter().zip(counts) {
                assert!(results.insert(key.unwrap(), count).is_none());
            }
        }
        assert_eq!(results, HashMap::from([(first, 8), (second, 7)]));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    /// The replay split is funded by the replay table it replaces: its charge moves into the
    /// split's workspace before the table drops, topped up with free memory. A competitor then
    /// claims every byte left, and
    /// a further one-byte admission is refused. The split still reads, routes and writes every
    /// contribution exactly once. The negative control releases the table's charge instead, and
    /// the split's first read is refused as before, leaving no memory or file behind.
    fn replay_split_is_funded_by_the_dropped_table_under_a_competitor() {
        for withhold in [false, true] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 27 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let types = [DataType::VarChar];
            let aggs = [VecAggSpec {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            }];
            let schema = build_partial_agg_schema(&types, &aggs);
            let hasher = PartitionHasher::from_seed(23);
            let child_hasher = hasher.next_depth(1);
            let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
            let child_partition = |key: &str| {
                let mut encoded = Vec::new();
                encode_value_ordered(&Value::VarChar(key.into()), true, false, &mut encoded);
                child_hasher.partition_of(&encoded, partitions)
            };
            let suffix = "x".repeat(4_500);
            let first = format!("first-{suffix}");
            let second = (0..64)
                .map(|n| format!("{n}-{suffix}"))
                .find(|key| child_partition(key) != child_partition(&first))
                .unwrap();
            let partial = |keys: &[&str], counts: Vec<i64>| {
                ExecBatch::new(
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(StringViewArray::from_iter_values(keys.iter().copied())),
                            Arc::new(Int64Array::from(counts)),
                        ],
                    )
                    .unwrap(),
                )
            };
            let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
            writer
                .push_partition_batch(0, partial(&[&first], vec![3]), &stats)
                .unwrap();
            writer
                .push_partition_batch(0, partial(&[&first, &second], vec![5, 7]), &stats)
                .unwrap();
            let reader = writer
                .finish(&stats)
                .unwrap()
                .into_iter()
                .flatten()
                .next()
                .unwrap();
            let _ = &reader;
            assert_eq!(reader.block_count(), 3);

            let depth = AggregateSpillDepth::Radix(0);
            let mut partial_table = HashAggTable::new(&types, &aggs);
            let mut res = ctx.reserve_memory("test_partial_groups");
            let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
                aggregate_replay_chunks(batch, &ctx, |chunk| {
                    partial_table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
                })?;
                Ok((partial_table.num_groups, res.reserved()))
            })
            .unwrap();
            let AggregateReplay::Split(Some(error @ Error::MemoryLimitExceeded { .. })) = replay
            else {
                panic!("the final block must require hard-cap repartitioning");
            };
            assert_eq!(partial_table.num_groups, 1);
            assert!(
                matches!(&partial_table.accs[0], ColAggAcc::CountStar(counts) if counts == &[8])
            );
            assert!(res.reserved() >= 2 * first.len());
            drop(partial_table);

            let competitor = std::rc::Rc::new(std::cell::RefCell::new(None));
            let (hook_mgr, hook_competitor) = (
                Arc::clone(ctx.memory_manager()),
                std::rc::Rc::clone(&competitor),
            );
            SPLIT_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move |point| {
                    assert_eq!(point, SplitPoint::Funded);
                    let mut held = hook_mgr.reserve("split_competitor", None);
                    held.try_grow(hook_mgr.limit_bytes() - hook_mgr.used_bytes())
                        .unwrap();
                    assert!(hook_mgr.reserve("one_more_byte", None).try_grow(1).is_err());
                    *hook_competitor.borrow_mut() = Some(held);
                }));
            });
            WITHHOLD_SPLIT_FUNDING.with(|flag| flag.set(withhold));
            let split = aggregate_spill_children(
                &reader,
                &schema,
                AggregateSpillKey::Columns(1),
                hasher,
                depth,
                Some(error),
                res,
                &ctx,
            );
            WITHHOLD_SPLIT_FUNDING.with(|flag| flag.set(false));
            SPLIT_HOOK.with(|slot| slot.borrow_mut().take());
            let held = competitor
                .borrow_mut()
                .take()
                .expect("the split reached its funded point");
            drop(held);
            if withhold {
                assert!(matches!(split, Err(Error::MemoryLimitExceeded { .. })));
                drop(reader);
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                continue;
            }
            let children = split.unwrap();
            drop(reader);
            assert_eq!(children.len(), 2);
            let mut results = HashMap::new();
            for (depth, reader) in children {
                let mut table = HashAggTable::new(&types, &aggs);
                let mut res = ctx.reserve_memory("test_repartition_groups");
                let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
                    aggregate_replay_chunks(batch, &ctx, |chunk| {
                        table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
                    })?;
                    Ok((table.num_groups, res.reserved()))
                })
                .unwrap();
                assert!(matches!(replay, AggregateReplay::Complete));
                let GroupKeyCol::VarChar(keys) = table.group_cols.pop().unwrap() else {
                    unreachable!()
                };
                let ColAggAcc::CountStar(counts) = table.accs.pop().unwrap() else {
                    unreachable!()
                };
                for (key, count) in keys.into_iter().zip(counts) {
                    assert!(results.insert(key.unwrap(), count).is_none());
                }
            }
            assert_eq!(results, HashMap::from([(first, 8), (second, 7)]));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn distinct_replay_rejects_wide_keys_before_changing_existing_weights() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 16 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
        let old = "a".repeat(2_000);
        let new = "b".repeat(2_000);
        let batch = |keys: &[&str], weights| {
            ExecBatch::with_weights(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(StringViewArray::from_iter_values(
                        keys.iter().copied(),
                    ))],
                )
                .unwrap(),
                Int64Array::from(weights),
            )
            .unwrap()
        };
        let mut table = DistinctLocal::new(
            KeyKind::Bytes,
            Some(ctx.reserve_memory("test_distinct_replay")),
        );
        table
            .replay_batch(&batch(&[&old], vec![1_i64]), &ctx)
            .unwrap();
        assert!(table.reservation.as_ref().unwrap().reserved() >= 2 * old.len());
        let mut held = ctx.reserve_memory("test_replay_budget");
        held.try_grow(3_000).unwrap();
        assert!(matches!(
            table.replay_batch(&batch(&[&old, &new], vec![-1, 1]), &ctx),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(table.index.len(), 1);
        assert_eq!(table.weights, [1]);
        drop(table);
        drop(held);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn aggregate_depth_cap_isolates_a_key_and_stops_on_an_indivisible_partition() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = aggregate_distinct_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(BinaryViewArray::from_iter_values([
                b"a", b"b", b"a",
            ]))],
        )
        .unwrap();
        let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
        writer
            .push_partition_batch(0, ExecBatch::new(batch), &stats)
            .unwrap();
        let reader = writer
            .finish(&stats)
            .unwrap()
            .into_iter()
            .flatten()
            .next()
            .unwrap();
        let _ = &reader;
        let cap = AggregateSpillDepth::Radix(MAX_AGG_SPILL_DEPTH);
        let error = || {
            Some(Error::MemoryLimitExceeded {
                requested: 2,
                limit: 1,
            })
        };
        let hasher = PartitionHasher::from_seed(23);
        let children = aggregate_spill_children(
            &reader,
            &schema,
            AggregateSpillKey::EncodedValue,
            hasher,
            cap,
            error(),
            ctx.reserve_memory("test_replay_table"),
            &ctx,
        )
        .unwrap();
        drop(reader);
        assert_eq!(children.len(), 2);
        assert!(matches!(children[1].0, AggregateSpillDepth::SingleKey));
        assert_eq!(children[1].1.row_count(), 2);
        assert!(matches!(
            children[0].0,
            AggregateSpillDepth::Radix(MAX_AGG_SPILL_DEPTH)
        ));
        assert_eq!(children[0].1.row_count(), 1);
        for (depth, child) in children {
            assert!(matches!(
                aggregate_spill_children(
                    &child,
                    &schema,
                    AggregateSpillKey::EncodedValue,
                    hasher,
                    depth,
                    error(),
                    ctx.reserve_memory("test_replay_table"),
                    &ctx
                ),
                Err(Error::MemoryLimitExceeded {
                    requested: 2,
                    limit: 1
                })
            ));
        }
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn set_worker_funds_byte_view_rows_before_the_first_pull_and_reuses_the_credit() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            spill_trigger_ratio: 1.0,
            worker_threads: 2,
            ..Default::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[
            ("grp", DataType::VarChar, true),
            ("tag", DataType::Int32, true),
        ]);
        let rb = rows_to_record_batch(
            &schema,
            &[vec![Value::VarChar("a".repeat(168)), Value::Int32(1)]],
        )
        .unwrap();
        let sink = DistinctSink::new(schema, Arc::new(SpoolBuffer::new()));
        let mut local = sink.init_local(&ctx).unwrap();
        let mut competitor = ctx.reserve_memory("competing_worker");
        competitor.try_grow(competitor.available_bytes()).unwrap();
        for sign in [1, -1] {
            let input = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![sign])).unwrap();
            sink.consume(input, &mut local, &ctx).unwrap_or_else(|e| {
                panic!(
                    "sign {sign}: {e}; {:?}",
                    ctx.memory_manager().admission_trace()
                )
            });
        }
        drop((competitor, local, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn spilled_set_finalize_emits_each_partition_on_a_retained_worker_credit() {
        use crate::exec::pipeline::PipelineSource;
        use crate::exec::pipeline::spool::SpoolSource;
        use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};

        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let batch = |keys: std::ops::Range<i64>, weight: i64| {
            let n = keys.end - keys.start;
            ExecBatch::with_weights(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from_iter_values(keys))],
                )
                .unwrap(),
                Int64Array::from(vec![weight; n as usize]),
            )
            .unwrap()
        };
        // Both workers spill before combine. Finalize then replays partitions
        // and emits each through a fresh row-gather reservation.
        let consumed = |ctx: &ExecContext<'_>, sink: &DistinctSink| {
            let mut locals = [sink.init_local(ctx).unwrap(), sink.init_local(ctx).unwrap()];
            sink.consume(batch(0..40, 1), &mut locals[0], ctx).unwrap();
            sink.consume(batch(20..60, -1), &mut locals[1], ctx)
                .unwrap();
            for local in &mut locals {
                sink.drain_local(local, ctx).unwrap();
            }
            assert!(sink.spilled.load(AtomicOrdering::Acquire));
            for local in locals {
                sink.combine(local, ctx).unwrap();
            }
            assert!(sink.global.lock().unwrap().progress.is_some());
        };
        let fresh = |ctx: &ExecContext<'_>| {
            let output = Arc::new(SpoolBuffer::new());
            let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            sink.hasher = PartitionHasher::from_seed(0x5e7);
            consumed(ctx, &sink);
            (sink, output)
        };
        let first_gather = {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let (sink, _output) = fresh(&ctx);
            let (result, labels) = record_admission_labels(|| sink.finalize(&ctx));
            result.unwrap();
            labels
                .iter()
                .position(|label| *label == "distinct_gather")
                .expect("partition emit gathers rows")
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let (sink, output) = fresh(&ctx);
        let (result, fired) = refuse_nth_admission(first_gather, || sink.finalize(&ctx));
        assert_eq!(fired, Some("distinct_gather"));
        result.unwrap_or_else(|e| panic!("{e}; {:?}", ctx.memory_manager().admission_trace()));
        assert!(
            ctx.memory_manager()
                .admission_trace()
                .iter()
                .any(|e| { e.label == "distinct_gather" && e.outcome == AdmissionOutcome::Loaned })
        );
        let source = SpoolSource::new_ordered(Arc::clone(&output));
        let mut reader = source.init_local(&ctx).unwrap();
        let mut got = Vec::new();
        while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
            batch.append_rows(&mut got).unwrap();
        }
        got.sort_by_key(|row| match row[0] {
            Value::Int64(key) => key,
            _ => unreachable!(),
        });
        let expected: Vec<_> = (0..20).map(|key| vec![Value::Int64(key)]).collect();
        assert_eq!(got, expected);
        drop((reader, source, sink, output));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn set_worker_uses_funded_progress_for_a_single_row_after_refusal() {
        use crate::exec::pipeline::PipelineSource;
        use crate::exec::pipeline::spool::SpoolSource;

        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            spill_trigger_ratio: 1.0,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        for funded in [true, false] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            let mut local = sink.init_local(&ctx).unwrap();
            // A zero-weight row funds the same payload width without adding any set state.
            let zero = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![0])).unwrap();
            sink.consume(zero, &mut local, &ctx).unwrap();
            assert!(local.index.is_empty());
            if !funded {
                local.progress = Some(SpillWorkspace::new(
                    local.reservation.as_ref().unwrap(),
                    "withheld_set_credit",
                ));
            }
            let mut competitor = ctx.memory_manager().reserve("competitor", None);
            competitor.try_grow(competitor.available_bytes()).unwrap();
            assert!(competitor.try_grow(1).is_err());
            let signed = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![-3])).unwrap();
            let result = sink.consume(signed, &mut local, &ctx);
            drop(competitor);
            if funded {
                result.unwrap_or_else(|error| {
                    panic!("{error}; {:?}", ctx.memory_manager().admission_trace())
                });
                assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
                    e.label == "set_distinct_progress"
                        && e.outcome == AdmissionOutcome::FallbackSucceeded
                }));
                // A duplicate retry would make the final net weight negative.
                let signed =
                    ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![4])).unwrap();
                sink.consume(signed, &mut local, &ctx).unwrap();
                sink.combine(local, &ctx).unwrap();
                sink.finalize(&ctx).unwrap();
                let source = SpoolSource::new_ordered(output);
                let mut reader = source.init_local(&ctx).unwrap();
                let mut got = Vec::new();
                while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
                    batch.append_rows(&mut got).unwrap();
                }
                assert_eq!(got, [vec![Value::Int64(1)]]);
            } else {
                assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
                assert!(local.index.is_empty());
                drop((local, output));
            }
            drop(sink);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    /// Each contribution is applied exactly once when any single admission of a two-worker
    /// set operation is refused, in memory and with spilled partitions. A refusal that ends
    /// the query leaves the output unpublished.
    #[test]
    fn set_operator_refusal_at_each_admission_applies_every_contribution_once() {
        use std::collections::BTreeMap;

        use crate::exec::pipeline::PipelineSource;
        use crate::exec::pipeline::spool::SpoolSource;
        use crate::exec::spill::memory::{
            act_at_nth_admission, record_admission_labels, refuse_nth_admission,
        };

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("v", DataType::VarChar, false),
        ]);
        let payload = |key: i64, width: usize| format!("{key:06}{}", "p".repeat(width));
        // Per key, the two workers' signed contributions. A lost or duplicated contribution
        // from either worker changes the sign of some key's net weight.
        let contributions = |key: i64| -> ([i64; 2], [i64; 1]) {
            match key % 5 {
                0 => ([1, 0], [-1]),
                1 => ([-1, 0], [1]),
                2 => ([1, 0], [1]),
                3 => ([2, 0], [-1]),
                _ => ([1, -1], [1]),
            }
        };
        for (limit, keys, width) in [(1024 * 1024, 120, 24), (128 * 1024, 700, 192)] {
            let batch = |keys: &[i64], weights: &[i64]| {
                let rows: Vec<_> = keys
                    .iter()
                    .map(|&key| vec![Value::Int64(key), Value::VarChar(payload(key, width))])
                    .collect();
                ExecBatch::with_weights(
                    rows_to_record_batch(&schema, &rows).unwrap(),
                    Int64Array::from(weights.to_vec()),
                )
                .unwrap()
            };
            let all: Vec<i64> = (0..keys).collect();
            let worker_batches = |worker: usize| -> Vec<ExecBatch> {
                let mut batches = Vec::new();
                for (round, chunk) in all.chunks(50).enumerate() {
                    for pass in 0..2 {
                        let weights: Vec<i64> = chunk
                            .iter()
                            .map(|&key| {
                                let (a, b) = contributions(key);
                                if worker == 0 {
                                    a[pass]
                                } else if pass == 0 {
                                    b[0]
                                } else {
                                    0
                                }
                            })
                            .collect();
                        // Alternate key order between rounds to vary first-seen positions.
                        let mut ordered: Vec<_> = chunk.iter().copied().zip(weights).collect();
                        if (round + worker) % 2 == 1 {
                            ordered.reverse();
                        }
                        let (k, w): (Vec<_>, Vec<_>) = ordered.into_iter().unzip();
                        batches.push(batch(&k, &w));
                    }
                }
                batches
            };
            let expected: Vec<Vec<Value>> = all
                .iter()
                .filter(|&&key| {
                    let (a, b) = contributions(key);
                    a.iter().chain(&b).sum::<i64>() > 0
                })
                .map(|&key| vec![Value::Int64(key), Value::VarChar(payload(key, width))])
                .collect();
            let cfg = ExecutionConfig {
                memory_limit_bytes: limit,
                worker_threads: 2,
                ..ExecutionConfig::default()
            };
            let run = |ctx: &ExecContext<'_>, sink: &DistinctSink| -> Result<()> {
                let mut locals = [sink.init_local(ctx)?, sink.init_local(ctx)?];
                let [a, b] = [worker_batches(0), worker_batches(1)];
                for (left, right) in a.into_iter().zip(b) {
                    sink.consume(left, &mut locals[0], ctx)?;
                    sink.consume(right, &mut locals[1], ctx)?;
                }
                let [first, second] = locals;
                sink.combine(first, ctx)?;
                sink.combine(second, ctx)?;
                sink.finalize(ctx)
            };
            let read = |ctx: &ExecContext<'_>, output: &Arc<SpoolBuffer>| {
                let source = SpoolSource::new_ordered(Arc::clone(output));
                let mut reader = source.init_local(ctx).unwrap();
                let mut got = Vec::new();
                while let Some(batch) = source.next_batch(&mut reader, ctx).unwrap() {
                    batch.append_rows(&mut got).unwrap();
                }
                got.sort_by_key(|row| match row[0] {
                    Value::Int64(key) => key,
                    _ => unreachable!(),
                });
                got
            };

            // Record the admission sequence of an unrefused run.
            let labels = {
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let output = Arc::new(SpoolBuffer::new());
                let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
                // A fixed partition hash repeats the same admission sequence in every run.
                sink.hasher = PartitionHasher::from_seed(0x5e7);
                let (result, labels) = record_admission_labels(|| run(&ctx, &sink));
                result.unwrap();
                assert_eq!(
                    sink.spilled.load(AtomicOrdering::Acquire),
                    limit < 1024 * 1024
                );
                assert_eq!(read(&ctx, &output), expected);
                labels
            };
            // Refuse the first, last and up to six evenly spaced occurrences of every label.
            let mut occurrences: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
            for (nth, label) in labels.iter().enumerate() {
                occurrences.entry(label).or_default().push(nth);
            }
            // In memory, the second worker combines into the global table. Once spilled,
            // combine drains each worker into partitions and finalize replays them.
            let required: &[&str] = if limit < 1024 * 1024 {
                &[
                    "distinct_local",
                    "set_distinct_progress",
                    "distinct_part_merge",
                ]
            } else {
                &[
                    "distinct_local",
                    "set_distinct_progress",
                    "distinct_combine_concat",
                ]
            };
            for label in required {
                assert!(
                    occurrences.contains_key(label),
                    "{label} not in {:?}",
                    occurrences.keys().collect::<Vec<_>>()
                );
            }
            let mut selected: Vec<usize> = occurrences
                .values()
                .flat_map(|positions| {
                    let last = positions.len() - 1;
                    (0..8).map(move |step| positions[step * last / 7])
                })
                .collect();
            selected.sort_unstable();
            selected.dedup();

            let mut outcomes: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
            for &nth in &selected {
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let output = Arc::new(SpoolBuffer::new());
                let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
                // A fixed partition hash repeats the same admission sequence in every run.
                sink.hasher = PartitionHasher::from_seed(0x5e7);
                let (result, fired) = refuse_nth_admission(nth, || run(&ctx, &sink));
                // The same input and configuration repeat the recorded sequence up to the
                // refusal.
                assert_eq!(fired, Some(labels[nth]), "admission {nth}");
                let label = labels[nth];
                let entry = outcomes.entry(label).or_default();
                match result {
                    Ok(()) => {
                        entry.0 += 1;
                        assert!(
                            read(&ctx, &output) == expected,
                            "refusing admission {nth} ({label}) changed the result"
                        );
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        entry.1 += 1;
                        assert!(!output.is_sealed(), "admission {nth} ({label})");
                    }
                    Err(error) => panic!("admission {nth} ({label}): {error}"),
                }
                drop((sink, output));
                assert_eq!(ctx.memory_manager().used_bytes(), 0, "admission {nth}");
                assert_eq!(
                    ctx.spill_manager().active_file_count(),
                    0,
                    "admission {nth}"
                );
            }
            // Only these admissions may end the query: the credit itself at `init_local` and
            // the output spool. Every refusal at consume, combine, the partition drain,
            // replay and the replay split (funded by the table it replaces) recovers.
            const TERMINAL: &[&str] = &[
                "set_distinct_progress",
                "sequential_spill_workspace",
                "spool_block_lookup",
            ];
            for (label, (_, terminal)) in &outcomes {
                assert!(
                    *terminal == 0 || TERMINAL.contains(label),
                    "refusing {label} ended the query: {outcomes:?}"
                );
            }
            for label in required.iter().filter(|label| !TERMINAL.contains(label)) {
                assert!(outcomes[label].0 > 0, "{label}: {outcomes:?}");
            }
            // Cancellation before each sampled admission leaves the output unpublished and
            // releases everything, unless it arrives after the last check.
            let mut cancelled_runs = 0;
            for &nth in &selected {
                let stats = AtomicExecutionStats::default();
                let cancelled = Arc::new(AtomicBool::new(false));
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let output = Arc::new(SpoolBuffer::new());
                let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
                sink.hasher = PartitionHasher::from_seed(0x5e7);
                let flag = Arc::clone(&cancelled);
                let (result, fired) = act_at_nth_admission(
                    nth,
                    move || flag.store(true, AtomicOrdering::Release),
                    || run(&ctx, &sink),
                );
                assert_eq!(fired, Some(labels[nth]), "admission {nth}");
                match result {
                    Ok(()) => {
                        // The producer finished before it observed the flag. Read what it
                        // published with the query live again.
                        cancelled.store(false, AtomicOrdering::Release);
                        assert!(read(&ctx, &output) == expected, "cancel at {nth}");
                    }
                    Err(Error::Cancelled) => {
                        cancelled_runs += 1;
                        assert!(!output.is_sealed(), "cancel at {nth}");
                    }
                    Err(error) => panic!("cancel at {nth} ({}): {error}", labels[nth]),
                }
                drop((sink, output));
                assert_eq!(ctx.memory_manager().used_bytes(), 0, "cancel at {nth}");
                assert_eq!(
                    ctx.spill_manager().active_file_count(),
                    0,
                    "cancel at {nth}"
                );
            }
            assert!(cancelled_runs * 2 > selected.len(), "{cancelled_runs}");
            eprintln!(
                "limit={limit} admissions={} outcomes={outcomes:?} cancelled={cancelled_runs}/{}",
                labels.len(),
                selected.len()
            );
        }
    }

    #[test]
    fn distinct_spill_streams_exact_signed_weight_pieces() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("key", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mut table = DistinctLocal::new(
            KeyKind::Fixed,
            Some(ctx.reserve_memory("test_distinct_spill_table")),
        );
        table.replay_batch(&ExecBatch::new(batch), &ctx).unwrap();
        let positive = i128::from(i64::MAX) * 70 + 11;
        let negative = i128::from(i64::MIN) * 72 - 13;
        table.weights = vec![positive, negative, 0];

        let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);
        assert!(
            table
                .spill_weights(
                    &mut writer,
                    Some(DataType::Int64),
                    PartitionHasher::from_seed(23),
                    &ctx,
                )
                .unwrap()
        );
        let mut pieces: HashMap<i64, Vec<i64>> = HashMap::new();
        for reader in writer.finish(&stats).unwrap().into_iter().flatten() {
            let _ = &reader;
            assert!(reader.block_count() > 1);
            for decoded in aggregate_spill_blocks(&reader, 0, &ctx) {
                let decoded = decoded.unwrap();
                let batch = &decoded.batch;
                assert!(batch.num_rows() <= cfg.target_batch_size);
                let keys = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for (&key, &weight) in keys.values().iter().zip(batch.weights_slice().unwrap()) {
                    pieces.entry(key).or_default().push(weight);
                }
            }
        }
        let mut expected_positive = vec![i64::MAX; 70];
        expected_positive.push(11);
        let mut expected_negative = vec![i64::MIN; 72];
        expected_negative.push(-13);
        assert_eq!(
            pieces,
            HashMap::from([(1, expected_positive), (2, expected_negative)])
        );
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn distinct_spill_reuses_gather_workspace_at_the_memory_limit() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 16 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
        let key = "x".repeat(128);
        let source = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringViewArray::from_iter_values([key.as_str()]))],
        )
        .unwrap();
        let mut chunk = DistinctWeightChunk::new(&ctx);
        chunk
            .rows
            .reserve(&source, distinct_row_workspace(&source, 0))
            .unwrap();
        chunk.rows.push(0).unwrap();
        chunk.weights.push(-5);
        chunk.partitions.push(0);
        let mut held = ctx.reserve_memory("test_distinct_spill_competing_reservation");
        held.try_grow(held.available_bytes() - 64).unwrap();
        let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);

        chunk.write(&source, &mut writer, &ctx).unwrap();
        drop(held);
        let reader = writer
            .finish(&stats)
            .unwrap()
            .into_iter()
            .flatten()
            .next()
            .unwrap();
        let _ = &reader;
        let decoded = aggregate_spill_blocks(&reader, 0, &ctx)
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(decoded.batch.weights_slice(), Some(&[-5][..]));
        let keys = decoded
            .batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(keys.value(0), key);
        drop((decoded, reader));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn distinct_spill_flushes_staged_rows_to_admit_the_next_gather() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 32 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
        let rows = |key: &str, count: usize| {
            let mut keys = StringViewBuilder::with_capacity(count).with_fixed_block_size(2048);
            for _ in 0..count {
                keys.append_value(key);
            }
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(keys.finish())]).unwrap()
        };
        let mut writer = RadixPartitionWriter::new(
            Arc::clone(&schema),
            true,
            2,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("test_distinct_staged_rows"),
            8 * 1024,
        );
        let staged =
            ExecBatch::with_weights(rows(&"a".repeat(128), 16), Int64Array::from(vec![3; 16]))
                .unwrap();
        writer.push_partition_batch(0, staged, &stats).unwrap();
        assert_eq!(ctx.spill_manager().active_file_count(), 0);

        let mut table = DistinctLocal::new(
            KeyKind::Bytes,
            Some(ctx.reserve_memory("test_distinct_spill_table")),
        );
        let next =
            ExecBatch::with_weights(rows(&"b".repeat(128), 1), Int64Array::from(vec![-5])).unwrap();
        table.replay_batch(&next, &ctx).unwrap();
        let size = table.estimated_memory_bytes();
        table.reservation.as_mut().unwrap().resize(size).unwrap();
        let next = &table.kept_batches[0];
        let gather = distinct_row_workspace(next, 0) + (next.num_columns() + 1) * 384;
        // The old batch may need several physical blocks and their index entries.
        // Leave that room while keeping the next gather above capacity.
        let available = 640;
        let retired_index = table.index.memory_bytes();
        assert!(available + retired_index < gather);
        let mut held = ctx.reserve_memory("test_distinct_spill_competing_reservation");
        held.try_grow(held.available_bytes() - available).unwrap();

        assert!(
            table
                .spill_weights(
                    &mut writer,
                    Some(DataType::VarChar),
                    PartitionHasher::from_seed(23),
                    &ctx,
                )
                .unwrap()
        );
        drop(held);
        let mut weights = Vec::new();
        for reader in writer.finish(&stats).unwrap().into_iter().flatten() {
            let _ = &reader;
            for decoded in aggregate_spill_blocks(&reader, 0, &ctx) {
                weights.extend_from_slice(decoded.unwrap().batch.weights_slice().unwrap());
            }
        }
        weights.sort_unstable();
        let mut expected = vec![3; 17];
        expected[0] = -5;
        assert_eq!(weights, expected);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    /// A drain under memory held by other workers still writes whole partitions. Spill blocks of
    /// a few rows cost a file open, two writes and a close each.
    #[test]
    fn spill_drains_write_large_blocks_while_competitors_hold_memory() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 8 * 1024 * 1024,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let output = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("n", DataType::Int64, false),
        ]);
        let keys = |from: i64, rows: i64| {
            let keys = Int64Array::from_iter_values(from..from + rows);
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(keys)]);
            ExecBatch::new(batch.unwrap())
        };
        // Rows and blocks of every partition.
        let written = |writer: Option<RadixPartitionWriter>| {
            let readers = writer.expect("the drain spilled").finish(&stats).unwrap();
            readers
                .iter()
                .flatten()
                .fold((0, 0), |(rows, blocks), run| {
                    let of_run: usize = aggregate_spill_blocks(run, 0, &ctx)
                        .map(|block| block.unwrap().batch.num_rows())
                        .sum();
                    (rows + of_run, blocks + run.block_count())
                })
        };
        let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());

        // 40,000 groups need more to convert than their dropped index frees.
        for free in [0, 64 * 1024, 512 * 1024] {
            let sink = HashAggregateSink::new(
                vec![VecExpr::Column {
                    index: 0,
                    name: "k".into(),
                    data_type: DataType::Int64,
                }],
                vec![DataType::Int64],
                vec![VecAggSpec {
                    kind: AggKind::CountStar,
                    arg: None,
                    distinct: false,
                    output_type: DataType::Int64,
                }],
                Arc::clone(&output),
                Arc::new(SpoolBuffer::new()),
            );
            let mut local = sink.init_local(&ctx).unwrap();
            for from in (0..40_000).step_by(4_000) {
                sink.consume(keys(from, 4_000), &mut local, &ctx).unwrap();
            }
            assert!(sink.partitioner.lock().unwrap().is_none());
            let mut held = ctx.reserve_memory("test_competitor");
            held.try_grow(held.available_bytes() - free).unwrap();
            let table = std::mem::replace(
                &mut local.table,
                HashAggTable::new(&sink.group_types, &sink.aggs),
            );
            let memory = std::mem::replace(&mut local.reservation, ctx.reserve_memory("empty"));
            // Another worker takes whatever the drain gives back.
            let done = AtomicBool::new(false);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    while !done.load(AtomicOrdering::Acquire) {
                        let returned = held.available_bytes().saturating_sub(free);
                        let _ = held.try_grow(returned);
                        std::thread::yield_now();
                    }
                });
                let spilled = sink.spill_table_to_partitioner(table, memory, &ctx);
                done.store(true, AtomicOrdering::Release);
                spilled.unwrap();
            });
            drop(held);
            let writer = sink.partitioner.lock().unwrap().take();
            let (rows, blocks) = written(writer);
            assert_eq!(rows, 40_000);
            assert!(
                blocks <= partitions * 8,
                "{blocks} blocks with {free} bytes free"
            );
        }

        let sink = DistinctSink::new(Arc::clone(&schema), Arc::new(SpoolBuffer::new()));
        let mut local = sink.init_local(&ctx).unwrap();
        for from in (0..20_000).step_by(4_000) {
            sink.consume(keys(from, 4_000), &mut local, &ctx).unwrap();
        }
        assert!(sink.partitioner.lock().unwrap().is_none());
        let mut held = ctx.reserve_memory("test_competitor");
        held.try_grow(held.available_bytes() - 1024 * 1024).unwrap();
        assert!(ctx.memory_manager().should_spill());
        sink.drain_local(&mut local, &ctx).unwrap();
        drop((held, local));
        let writer = sink.partitioner.lock().unwrap().take();
        let (rows, blocks) = written(writer);
        assert_eq!(rows, 20_000);
        assert!(blocks <= partitions * 4, "{blocks} DISTINCT blocks");
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn distinct_spill_keeps_replayed_output_on_disk() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("key", DataType::Int64, false)]);
        for (weight, expected) in [(2_i64, vec![vec![Value::Int64(8)]]), (0, vec![])] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![7, 7, 8]))],
            )
            .unwrap();
            let batch =
                ExecBatch::with_weights(batch, Int64Array::from(vec![1, -1, weight])).unwrap();
            let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);
            writer.push_partition_batch(0, batch, &stats).unwrap();
            let output = Arc::new(SpoolBuffer::new());
            let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            *sink.partitioner.lock().unwrap() = Some(writer);
            sink.spilled.store(true, AtomicOrdering::Release);

            sink.finalize(&ctx).unwrap();
            assert_eq!(output.is_spilled(), !expected.is_empty());
            let source = SpoolSource::new(output);
            let mut local = source.init_local(&ctx).unwrap();
            let mut rows = Vec::new();
            while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                assert!(batch.weights.is_none());
                batch.append_rows(&mut rows).unwrap();
            }
            assert_eq!(rows, expected);
        }
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    fn assert_aggregate_spill_copy_cancels(cancel_before_read: bool) {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let spill = ctx.spill_manager();
        let mut blocks_read = 0;
        let mut bytes_after_first_copy = 0;
        let copy = || -> Result<()> {
            // A one-byte staging cap flushes each batch before the write returns.
            let mut source = RadixPartitionWriter::new(
                Arc::clone(&schema),
                false,
                2,
                ctx.query_id(),
                Arc::clone(spill),
                ctx.reserve_memory("test_aggregate_spill_source"),
                1,
            );
            for value in 0i64..3 {
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![value]))],
                )?;
                source.push_partition_batch(0, ExecBatch::new(batch), &stats)?;
            }
            let reader = source.finish(&stats)?.into_iter().flatten().next().unwrap();
            let _ = &reader;
            assert_eq!(reader.block_count(), 3);
            assert_eq!(spill.active_file_count(), 1);

            let mut dest = RadixPartitionWriter::new(
                schema,
                false,
                2,
                ctx.query_id(),
                Arc::clone(spill),
                ctx.reserve_memory("test_aggregate_spill_destination"),
                1,
            );
            for block in aggregate_spill_blocks(&reader, 1, &ctx) {
                let batch = block?;
                blocks_read += 1;
                if blocks_read == 2 && !cancel_before_read {
                    ctx.cancel();
                }
                write_aggregate_spill_batch(&mut dest, &batch.batch, &[0], &ctx)?;
                if blocks_read == 1 {
                    bytes_after_first_copy = spill.total_bytes_spilled();
                    assert_eq!(spill.active_file_count(), 2);
                    assert!(ctx.memory_manager().used_bytes() > 0);
                    if cancel_before_read {
                        ctx.cancel();
                    }
                }
            }
            Ok(())
        };
        assert!(matches!(copy(), Err(Error::Cancelled)));
        assert_eq!(blocks_read, if cancel_before_read { 1 } else { 2 });
        assert_eq!(spill.total_bytes_spilled(), bytes_after_first_copy);
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    #[test]
    fn aggregate_spill_copy_checks_cancellation_before_next_read() {
        assert_aggregate_spill_copy_cancels(true);
    }

    #[test]
    fn aggregate_spill_copy_checks_cancellation_before_next_write() {
        assert_aggregate_spill_copy_cancels(false);
    }

    #[test]
    fn aggregate_spill_partition_ids_match_canonical_keys_across_row_chunks() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[
            ("group", DataType::VarBytes, true),
            ("value", DataType::Int64, false),
        ]);
        let rows = AGG_SPILL_CANCEL_ROWS + 3;
        let mut bytes = BinaryViewBuilder::with_capacity(rows + 1);
        for i in 0..=rows {
            if i % 3 == 0 {
                bytes.append_null();
            } else {
                bytes.append_value(i.to_le_bytes());
            }
        }
        let values = Int64Array::from_iter_values(0..=rows as i64);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(bytes.finish()), Arc::new(values)])
            .unwrap()
            .slice(1, rows);
        let hasher = PartitionHasher::from_seed(23);
        let num_partitions = 16;
        for columns in [&[0][..], &[0, 1][..]] {
            let keys = encode_row_key_columns(&batch.project(columns).unwrap()).unwrap();
            let expected: Vec<u16> = keys
                .iter()
                .map(|key| hasher.partition_of(key, num_partitions) as u16)
                .collect();
            let mut actual = Vec::new();
            aggregate_replay_chunks(&ExecBatch::new(batch.clone()), &ctx, |chunk| {
                let (keys, _workspace) =
                    replay_row_keys(&chunk.batch, columns.len(), KeyKind::Bytes, &ctx)?;
                actual.extend((0..keys.len()).map(|row| {
                    let KeyRef::Bytes(key) = keys.key(row) else {
                        panic!("generic keys are encoded")
                    };
                    hasher.partition_of(key, num_partitions) as u16
                }));
                Ok(())
            })
            .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn hash_aggregate_parallel_groups_and_empty_ungrouped_and_overflow() {
        let in_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, true),
            ("v", DataType::Int64, true),
            ("f", DataType::Float64, true),
        ]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::Float64(-0.0),
                    ],
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(20),
                        Value::Float64(0.0),
                    ],
                    vec![Value::Null, Value::Int64(5), Value::Null],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::Float64(1.5),
                    ],
                    vec![Value::Null, Value::Null, Value::Float64(2.5)],
                ],
            )
            .unwrap(),
        );

        let out_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, true),
            ("cnt_star", DataType::Int64, false),
            ("cnt_v", DataType::Int64, false),
            ("cnt_dist_v", DataType::Int64, false),
            ("sum_v", DataType::Int64, true),
            ("avg_v", DataType::Float64, true),
            ("min_f", DataType::Float64, true),
            ("max_f", DataType::Float64, true),
        ]);
        let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::VarChar,
        });
        let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "v".into(),
            data_type: DataType::Int64,
        });
        let col_f = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 2,
            name: "f".into(),
            data_type: DataType::Float64,
        });
        let specs = vec![
            VecAggSpec {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            },
            VecAggSpec {
                kind: AggKind::Count,
                arg: Some(col_v.clone()),
                distinct: false,
                output_type: DataType::Int64,
            },
            VecAggSpec {
                kind: AggKind::Count,
                arg: Some(col_v.clone()),
                distinct: true,
                output_type: DataType::Int64,
            },
            VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col_v.clone()),
                distinct: false,
                output_type: DataType::Int64,
            },
            VecAggSpec {
                kind: AggKind::Avg,
                arg: Some(col_v),
                distinct: false,
                output_type: DataType::Float64,
            },
            VecAggSpec {
                kind: AggKind::Min,
                arg: Some(col_f.clone()),
                distinct: false,
                output_type: DataType::Float64,
            },
            VecAggSpec {
                kind: AggKind::Max,
                arg: Some(col_f),
                distinct: false,
                output_type: DataType::Float64,
            },
        ];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "agg",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![col_g],
                vec![DataType::VarChar],
                specs,
                out_schema,
                Arc::clone(&out_spool),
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

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(rows.len(), 2);
        // OrdValue orders Value::Null before Value::VarChar("a")
        // Group NULL: cnt*=2, cnt_v=1, cnt_dist=1, sum=5, avg=5.0, min_f=2.5, max_f=2.5
        assert_eq!(rows[0][0], Value::Null);
        assert_eq!(rows[0][1], Value::Int64(2));
        assert_eq!(rows[0][2], Value::Int64(1));
        assert_eq!(rows[0][3], Value::Int64(1));
        assert_eq!(rows[0][4], Value::Int64(5));
        assert_eq!(rows[0][5], Value::Float64(5.0));
        assert_eq!(rows[0][6], Value::Float64(2.5));
        assert_eq!(rows[0][7], Value::Float64(2.5));
        // Group "a": cnt*=3, cnt_v=3, cnt_dist=2, sum=40, avg=40/3, min_f=-0.0, max_f=1.5
        assert_eq!(rows[1][0], Value::VarChar("a".into()));
        assert_eq!(rows[1][1], Value::Int64(3));
        assert_eq!(rows[1][2], Value::Int64(3));
        assert_eq!(rows[1][3], Value::Int64(2));
        assert_eq!(rows[1][4], Value::Int64(40));
        assert_eq!(rows[1][5], Value::Float64(40.0 / 3.0));
        assert!(matches!(rows[1][6], Value::Float64(f) if f.to_bits() == (-0.0f64).to_bits()));
        assert_eq!(rows[1][7], Value::Float64(1.5));

        // Checked SUM(INT64) overflow during combine across parallel workers
        let ovf_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let ovf_b1 = ExecBatch::new(
            rows_to_record_batch(&ovf_schema, &[vec![Value::Int64(i64::MAX)]]).unwrap(),
        );
        let ovf_b2 =
            ExecBatch::new(rows_to_record_batch(&ovf_schema, &[vec![Value::Int64(1)]]).unwrap());
        let ovf_out = Arc::new(SpoolBuffer::new());
        let p_ovf = Pipeline::new(
            "ovf_agg",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ovf_b1, ovf_b2,
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(VecExpr::from_bound(&BoundExpr::ColumnRef {
                        index: 0,
                        name: "v".into(),
                        data_type: DataType::Int64,
                    })),
                    distinct: false,
                    output_type: DataType::Int64,
                }],
                ovf_schema,
                ovf_out,
            )),
        );
        assert!(matches!(
            execute_pipeline(&p_ovf, &ctx),
            Err(Error::SqlExec(_))
        ));

        // Empty ungrouped aggregate emits 1 row: COUNT(*)=0, SUM=NULL
        let empty_out_schema = arrow_schema_from_types(&[
            ("cnt", DataType::Int64, false),
            ("s", DataType::Int64, true),
        ]);
        let empty_spool = Arc::new(SpoolBuffer::new());
        let p_empty = Pipeline::new(
            "empty_agg",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![
                    VecAggSpec {
                        kind: AggKind::CountStar,
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                    VecAggSpec {
                        kind: AggKind::Sum,
                        arg: Some(VecExpr::from_bound(&BoundExpr::ColumnRef {
                            index: 1,
                            name: "v".into(),
                            data_type: DataType::Int64,
                        })),
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ],
                empty_out_schema,
                Arc::clone(&empty_spool),
            )),
        );
        execute_pipeline(&p_empty, &ctx).unwrap();
        let mut empty_rows = Vec::new();
        for b in empty_spool.batches() {
            b.append_rows(&mut empty_rows).unwrap();
        }
        assert_eq!(empty_rows, vec![vec![Value::Int64(0), Value::Null]]);
    }

    #[test]
    fn unified_zset_distinct_handles_select_distinct_and_except() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, true)]);
        let a = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)],
                    vec![Value::Null],
                ],
            )
            .unwrap(),
        );
        let b_neg = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Int64(2)],
                    vec![Value::Int64(99)],
                    vec![Value::Null],
                ],
            )
            .unwrap(),
        );

        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // Negate B via NegateOp, then combine A (+1) and -B (-1) into DistinctSink!
        let neg_spool = Arc::new(SpoolBuffer::new());
        let p_neg = Pipeline::new(
            "neg",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_neg])),
            vec![crate::exec::pipeline::BoxedOp::new(NegateOp)],
            crate::exec::pipeline::BoxedSink::new(crate::exec::pipeline::spool::CteSpoolSink::new(
                Arc::clone(&neg_spool),
            )),
        );
        execute_pipeline(&p_neg, &ctx).unwrap();
        let mut combined_inputs = vec![a];
        combined_inputs.extend_from_slice(neg_spool.batches());

        let out_spool = Arc::new(SpoolBuffer::new());
        let p_dist = Pipeline::new(
            "except_distinct",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(combined_inputs)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                Arc::clone(&schema),
                Arc::clone(&out_spool),
            )),
        );
        execute_pipeline(&p_dist, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            assert!(b.weights.is_none());
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(rows, vec![vec![Value::Int64(1)], vec![Value::Int64(3)]]);
    }

    #[test]
    fn encode_columnar_sort_key_rejects_dynamic_values() {
        let dyn_cv = ColumnarValue::Dynamic(vec![Value::Int64(-100), Value::UInt64(5)]);
        let mut row_keys = vec![Vec::new(); 2];
        assert!(matches!(
            encode_columnar_sort_key(&dyn_cv, true, false, &mut row_keys),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn sum_i64_is_order_independent_across_parallel_morsels_and_detects_true_overflow() {
        let in_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let out_schema = arrow_schema_from_types(&[("s", DataType::Int64, true)]);
        let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type: DataType::Int64,
        });

        let cases: [([i64; 3], i64); 2] = [
            ([i64::MAX, 1, -10], i64::MAX - 9),
            ([i64::MIN + 5, -10, 30], i64::MIN + 25),
        ];
        let perms = [
            [0usize, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];

        for (vals, expected) in cases {
            for perm in perms {
                let batches: Vec<ExecBatch> = perm
                    .iter()
                    .map(|&idx| {
                        ExecBatch::new(
                            rows_to_record_batch(&in_schema, &[vec![Value::Int64(vals[idx])]])
                                .unwrap(),
                        )
                    })
                    .collect();
                for workers in [1usize, 4] {
                    let out_spool = Arc::new(SpoolBuffer::new());
                    let p = Pipeline::new(
                        "sum_i64_det",
                        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                            batches.clone(),
                        )),
                        vec![],
                        crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                            vec![],
                            vec![],
                            vec![VecAggSpec {
                                kind: AggKind::Sum,
                                arg: Some(col_v.clone()),
                                distinct: false,
                                output_type: DataType::Int64,
                            }],
                            Arc::clone(&out_schema),
                            Arc::clone(&out_spool),
                        )),
                    );
                    let cfg = ExecutionConfig {
                        worker_threads: workers,
                        ..ExecutionConfig::default()
                    };
                    let stats = AtomicExecutionStats::default();
                    let cancelled = AtomicBool::new(false);
                    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                    execute_pipeline(&p, &ctx).unwrap();
                    let mut rows = Vec::new();
                    for b in out_spool.batches() {
                        b.append_rows(&mut rows).unwrap();
                    }
                    assert_eq!(rows, vec![vec![Value::Int64(expected)]]);
                }
            }
        }

        // True overflows must still fail cleanly with SqlExec regardless of worker count.
        for ovf_vals in [[i64::MAX, i64::MAX, -1], [i64::MIN, i64::MIN, 1]] {
            let batches: Vec<ExecBatch> = ovf_vals
                .iter()
                .map(|&v| {
                    ExecBatch::new(
                        rows_to_record_batch(&in_schema, &[vec![Value::Int64(v)]]).unwrap(),
                    )
                })
                .collect();
            for workers in [1usize, 4] {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "sum_i64_true_ovf",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![VecAggSpec {
                            kind: AggKind::Sum,
                            arg: Some(col_v.clone()),
                            distinct: false,
                            output_type: DataType::Int64,
                        }],
                        Arc::clone(&out_schema),
                        out_spool,
                    )),
                );
                let cfg = ExecutionConfig {
                    worker_threads: workers,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
            }
        }
    }

    #[test]
    fn hash_aggregate_and_distinct_sinks_respect_cancellation() {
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

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

        let in_schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("v", DataType::Int64, false),
        ]);
        let batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1), Value::Int64(10)],
                    vec![Value::Int64(2), Value::Int64(20)],
                ],
            )
            .unwrap(),
        );
        let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::Int64,
        });
        let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "v".into(),
            data_type: DataType::Int64,
        });

        // 1. Ungrouped HashAggregateSink: cancelled combine/finalize must NOT emit synthetic [0, NULL]
        {
            let out_schema = arrow_schema_from_types(&[
                ("cnt", DataType::Int64, false),
                ("s", DataType::Int64, true),
            ]);
            let specs = vec![
                VecAggSpec {
                    kind: AggKind::CountStar,
                    arg: None,
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(col_v.clone()),
                    distinct: false,
                    output_type: DataType::Int64,
                },
            ];
            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = HashAggregateSink::new(
                vec![],
                vec![],
                specs.clone(),
                Arc::clone(&out_schema),
                Arc::clone(&out_spool),
            );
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
            assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);
            // Finalizing on empty global with cancelled=true must NOT fabricate [0, NULL].
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(out_spool.batches().is_empty());

            // Mid-run cancellation through execute_pipeline on ungrouped aggregate
            let mid_spool = Arc::new(SpoolBuffer::new());
            let mid_flag = AtomicBool::new(false);
            let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
            let p = Pipeline::new(
                "ungrouped_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    specs,
                    out_schema,
                    Arc::clone(&mid_spool),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p, &mid_ctx),
                Err(Error::Cancelled)
            ));
            assert!(mid_spool.batches().is_empty());
        }

        // 2. Grouped HashAggregateSink direct combine/finalize + mid-run cancellation
        {
            let out_schema = arrow_schema_from_types(&[
                ("g", DataType::Int64, false),
                ("cnt", DataType::Int64, false),
            ]);
            let specs = vec![VecAggSpec {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            }];
            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = HashAggregateSink::new(
                vec![col_g.clone()],
                vec![DataType::Int64],
                specs.clone(),
                Arc::clone(&out_schema),
                Arc::clone(&out_spool),
            );
            let mut local = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
            sink.combine(local, &live_ctx).unwrap();
            assert_eq!(sink.global.lock().unwrap().0.num_groups, 2);

            let mut local2 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
            assert!(matches!(
                sink.combine(local2, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);

            let mut local3 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local3, &live_ctx).unwrap();
            sink.combine(local3, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);
            assert!(out_spool.batches().is_empty());

            let mid_spool = Arc::new(SpoolBuffer::new());
            let mid_flag = AtomicBool::new(false);
            let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
            let p = Pipeline::new(
                "grouped_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch,
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![col_g],
                    vec![DataType::Int64],
                    specs,
                    out_schema,
                    Arc::clone(&mid_spool),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p, &mid_ctx),
                Err(Error::Cancelled)
            ));
            assert!(mid_spool.batches().is_empty());
        }

        // 3. DistinctSink with EXCEPT positive/negative batches: cancelled combine/finalize/mid-run
        //    must NOT emit uncancelled positive rows.
        {
            let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
            let pos = ExecBatch::new(
                rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]])
                    .unwrap(),
            );
            let neg = ExecBatch::with_weights(
                rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]])
                    .unwrap(),
                Int64Array::from(vec![-1i64, -1]),
            )
            .unwrap();

            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&out_spool));

            let mut local = sink.init_local(&live_ctx).unwrap();
            assert!(matches!(
                sink.consume(pos.clone(), &mut local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            sink.consume(pos.clone(), &mut local, &live_ctx).unwrap();
            sink.combine(local, &live_ctx).unwrap();

            // Negative batch arrives while cancelled: combine must clear global and error.
            let mut local_neg = sink.init_local(&live_ctx).unwrap();
            sink.consume(neg.clone(), &mut local_neg, &live_ctx)
                .unwrap();
            assert!(matches!(
                sink.combine(local_neg, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert!(sink.global.lock().unwrap().index.is_empty());

            // Positive batch combined, then cancelled before finalize: must NOT emit partial rows.
            let mut local_pos = sink.init_local(&live_ctx).unwrap();
            sink.consume(pos.clone(), &mut local_pos, &live_ctx)
                .unwrap();
            sink.combine(local_pos, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(sink.global.lock().unwrap().index.is_empty());
            assert!(out_spool.batches().is_empty());

            // Mid-run cancellation via execute_pipeline between positive and negative EXCEPT batches
            let mid_spool = Arc::new(SpoolBuffer::new());
            let mid_flag = AtomicBool::new(false);
            let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
            let p = Pipeline::new(
                "distinct_except_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![pos, neg])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                    schema,
                    Arc::clone(&mid_spool),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p, &mid_ctx),
                Err(Error::Cancelled)
            ));
            assert!(mid_spool.batches().is_empty());
        }
    }

    #[test]
    fn hash_aggregate_rejects_weighted_zset_batches() {
        let in_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let out_schema = arrow_schema_from_types(&[("cnt", DataType::Int64, false)]);
        let specs = vec![VecAggSpec {
            kind: AggKind::CountStar,
            arg: None,
            distinct: false,
            output_type: DataType::Int64,
        }];
        let weighted = ExecBatch::with_weights(
            rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap(),
            Int64Array::from(vec![-1i64]),
        )
        .unwrap();
        let empty_weighted = ExecBatch::with_weights(
            RecordBatch::new_empty(Arc::clone(&in_schema)),
            Int64Array::from(Vec::<i64>::new()),
        )
        .unwrap();

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        for batch in [weighted, empty_weighted] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = HashAggregateSink::new(
                vec![],
                vec![],
                specs.clone(),
                Arc::clone(&out_schema),
                Arc::clone(&out_spool),
            );
            let mut local = sink.init_local(&ctx).unwrap();
            assert!(matches!(
                sink.consume(batch, &mut local, &ctx),
                Err(Error::Unsupported(_))
            ));
        }
    }

    #[test]
    fn distinct_sink_i128_weights_avoid_spurious_intermediate_overflow() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let perms3 = [
            [0usize, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];

        // Case 1: [i64::MAX, 1, -1] => net weight i64::MAX > 0 (survives regardless of ordering/workers)
        // Case 2: [i64::MIN, -1, 1] => net weight i64::MIN < 0 (eliminated regardless of ordering/workers)
        for (weights, expected_survives) in [([i64::MAX, 1, -1], true), ([i64::MIN, -1, 1], false)]
        {
            for perm in perms3 {
                let ordered: Vec<i64> = perm.iter().map(|&i| weights[i]).collect();
                let multi_batches: Vec<ExecBatch> = ordered
                    .iter()
                    .map(|&w| {
                        ExecBatch::with_weights(
                            rows_to_record_batch(&schema, &[vec![Value::Int64(42)]]).unwrap(),
                            Int64Array::from(vec![w]),
                        )
                        .unwrap()
                    })
                    .collect();
                let single_batch = ExecBatch::with_weights(
                    rows_to_record_batch(
                        &schema,
                        &[
                            vec![Value::Int64(42)],
                            vec![Value::Int64(42)],
                            vec![Value::Int64(42)],
                        ],
                    )
                    .unwrap(),
                    Int64Array::from(ordered),
                )
                .unwrap();

                for batches in [multi_batches, vec![single_batch]] {
                    for workers in [1usize, 4] {
                        let out_spool = Arc::new(SpoolBuffer::new());
                        let p = Pipeline::new(
                            "distinct_i128",
                            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                                batches.clone(),
                            )),
                            vec![],
                            crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                                Arc::clone(&schema),
                                Arc::clone(&out_spool),
                            )),
                        );
                        let cfg = ExecutionConfig {
                            worker_threads: workers,
                            ..ExecutionConfig::default()
                        };
                        let stats = AtomicExecutionStats::default();
                        let cancelled = AtomicBool::new(false);
                        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                        execute_pipeline(&p, &ctx).unwrap();

                        let mut rows = Vec::new();
                        for b in out_spool.batches() {
                            assert!(b.weights.is_none());
                            b.append_rows(&mut rows).unwrap();
                        }
                        if expected_survives {
                            assert_eq!(rows, vec![vec![Value::Int64(42)]]);
                        } else {
                            assert!(rows.is_empty());
                        }
                    }
                }
            }
        }

        // Case 3: [i64::MAX, 1, -i64::MAX, -1] => net weight 0 (eliminated without overflow)
        for ordered in [
            vec![i64::MAX, 1, -i64::MAX, -1],
            vec![1, i64::MAX, -1, -i64::MAX],
            vec![-1, -i64::MAX, i64::MAX, 1],
        ] {
            let batches: Vec<ExecBatch> = ordered
                .iter()
                .map(|&w| {
                    ExecBatch::with_weights(
                        rows_to_record_batch(&schema, &[vec![Value::Int64(7)]]).unwrap(),
                        Int64Array::from(vec![w]),
                    )
                    .unwrap()
                })
                .collect();
            for workers in [1usize, 4] {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "distinct_i128_zero",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                        Arc::clone(&schema),
                        Arc::clone(&out_spool),
                    )),
                );
                let cfg = ExecutionConfig {
                    worker_threads: workers,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                execute_pipeline(&p, &ctx).unwrap();
                assert!(out_spool.batches().is_empty());
            }
        }
    }

    #[test]
    fn distinct_sink_compacts_sparse_byte_view_buffers_for_distinct_and_except() {
        fn retained_string_view_bytes(batches: &[ExecBatch]) -> usize {
            batches
                .iter()
                .map(|b| {
                    let arr = b
                        .batch
                        .column(0)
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

        let schema = arrow_schema_from_types(&[("s", DataType::VarChar, false)]);

        // 1. SELECT DISTINCT: 100 batches x 512 rows of 256-byte Utf8View strings,
        //    only 2 distinct keys (~13 MiB input payload -> <= 8 KiB retained).
        let key0 = format!("key0_{:a<251}", "");
        let key1 = format!("key1_{:b<251}", "");
        assert_eq!(key0.len(), 256);
        assert_eq!(key1.len(), 256);

        let mut distinct_batches = Vec::with_capacity(100);
        for _ in 0..100 {
            let mut builder = StringViewBuilder::with_capacity(512);
            for r in 0..512 {
                builder.append_value(if r % 2 == 0 { &key0 } else { &key1 });
            }
            let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(builder.finish())])
                .unwrap();
            distinct_batches.push(ExecBatch::new(rb));
        }
        assert!(retained_string_view_bytes(&distinct_batches[..1]) >= 512 * 256);

        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "distinct_compact_utf8view",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    distinct_batches.clone(),
                )),
                vec![],
                crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                    Arc::clone(&schema),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();

            let retained = retained_string_view_bytes(out_spool.batches());
            assert!(
                retained <= 8 * 1024,
                "expected compacted Utf8View buffers <= 8 KiB, got {retained} bytes (workers={workers})"
            );

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(
                rows,
                vec![
                    vec![Value::VarChar(key0.clone())],
                    vec![Value::VarChar(key1.clone())],
                ]
            );
        }

        // 2. EXCEPT: 512 distinct 256-byte rows reduced to 2 surviving rows via negative batches.
        let all_strings: Vec<String> = (0..512)
            .map(|i| format!("row_{i:04}_{:x<247}", ""))
            .collect();
        assert!(all_strings.iter().all(|s| s.len() == 256));

        let mut pos_builder = StringViewBuilder::with_capacity(512);
        for s in &all_strings {
            pos_builder.append_value(s);
        }
        let pos_batch = ExecBatch::new(
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(pos_builder.finish())])
                .unwrap(),
        );
        assert!(retained_string_view_bytes(std::slice::from_ref(&pos_batch)) >= 512 * 256);

        let mut neg_builder = StringViewBuilder::with_capacity(510);
        for s in &all_strings[2..] {
            neg_builder.append_value(s);
        }
        let neg_batch = ExecBatch::with_weights(
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(neg_builder.finish())])
                .unwrap(),
            Int64Array::from(vec![-1i64; 510]),
        )
        .unwrap();

        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "except_compact_utf8view",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    pos_batch.clone(),
                    neg_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                    Arc::clone(&schema),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();

            let retained = retained_string_view_bytes(out_spool.batches());
            assert!(
                retained <= 8 * 1024,
                "expected EXCEPT compacted Utf8View buffers <= 8 KiB, got {retained} bytes (workers={workers})"
            );

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(
                rows,
                vec![
                    vec![Value::VarChar(all_strings[0].clone())],
                    vec![Value::VarChar(all_strings[1].clone())],
                ]
            );
        }
    }

    #[test]
    fn finalize_releases_global_state_for_hash_aggregate_and_distinct_sinks() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. HashAggregateSink: multi-local combine (exercising DISTINCT key merge,
        //    ExtremeCol VarChar move, GroupKeyCol VarChar move) + finalize empties global.
        {
            let in_schema = arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("s", DataType::VarChar, true),
                ("v", DataType::Int64, true),
            ]);
            let out_schema = arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("cnt_dist", DataType::Int64, false),
                ("sum_v", DataType::Int64, true),
                ("avg_v", DataType::Float64, true),
                ("min_s", DataType::VarChar, true),
                ("max_s", DataType::VarChar, true),
            ]);
            let b1 = ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("g1".into()),
                            Value::VarChar("mid".into()),
                            Value::Int64(10),
                        ],
                        vec![
                            Value::VarChar("g1".into()),
                            Value::VarChar("top".into()),
                            Value::Int64(20),
                        ],
                    ],
                )
                .unwrap(),
            );
            let b2 = ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("g1".into()),
                            Value::VarChar("aaa".into()),
                            Value::Int64(30),
                        ],
                        vec![
                            Value::VarChar("g2".into()),
                            Value::VarChar("zzz".into()),
                            Value::Int64(40),
                        ],
                    ],
                )
                .unwrap(),
            );
            let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "g".into(),
                data_type: DataType::VarChar,
            });
            let col_s = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 1,
                name: "s".into(),
                data_type: DataType::VarChar,
            });
            let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 2,
                name: "v".into(),
                data_type: DataType::Int64,
            });
            let specs = vec![
                VecAggSpec {
                    kind: AggKind::Count,
                    arg: Some(col_s.clone()),
                    distinct: true,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(col_v.clone()),
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Avg,
                    arg: Some(col_v),
                    distinct: false,
                    output_type: DataType::Float64,
                },
                VecAggSpec {
                    kind: AggKind::Min,
                    arg: Some(col_s.clone()),
                    distinct: false,
                    output_type: DataType::VarChar,
                },
                VecAggSpec {
                    kind: AggKind::Max,
                    arg: Some(col_s),
                    distinct: false,
                    output_type: DataType::VarChar,
                },
            ];

            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = HashAggregateSink::new(
                vec![col_g],
                vec![DataType::VarChar],
                specs,
                out_schema,
                Arc::clone(&out_spool),
            );
            let mut local1 = sink.init_local(&ctx).unwrap();
            sink.consume(b1, &mut local1, &ctx).unwrap();
            sink.combine(local1, &ctx).unwrap();

            let mut local2 = sink.init_local(&ctx).unwrap();
            sink.consume(b2, &mut local2, &ctx).unwrap();
            sink.combine(local2, &ctx).unwrap();

            assert_eq!(sink.global.lock().unwrap().0.num_groups, 2);

            sink.finalize(&ctx).unwrap();

            let global = sink.global.lock().unwrap();
            assert_eq!(global.0.num_groups, 0);
            assert!(global.0.index.is_empty());
            drop(global);

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(
                rows,
                vec![
                    vec![
                        Value::VarChar("g1".into()),
                        Value::Int64(3),
                        Value::Int64(60),
                        Value::Float64(20.0),
                        Value::VarChar("aaa".into()),
                        Value::VarChar("top".into()),
                    ],
                    vec![
                        Value::VarChar("g2".into()),
                        Value::Int64(1),
                        Value::Int64(40),
                        Value::Float64(40.0),
                        Value::VarChar("zzz".into()),
                        Value::VarChar("zzz".into()),
                    ],
                ]
            );
        }

        // 2. DistinctSink: combine + finalize empties map, order, kept_batches, stored_rows.
        {
            let schema = arrow_schema_from_types(&[("x", DataType::VarChar, false)]);
            let b1 = ExecBatch::new(
                rows_to_record_batch(
                    &schema,
                    &[
                        vec![Value::VarChar("alpha".into())],
                        vec![Value::VarChar("beta".into())],
                    ],
                )
                .unwrap(),
            );
            let b2 = ExecBatch::new(
                rows_to_record_batch(
                    &schema,
                    &[
                        vec![Value::VarChar("beta".into())],
                        vec![Value::VarChar("gamma".into())],
                    ],
                )
                .unwrap(),
            );

            let out_spool = Arc::new(SpoolBuffer::new());
            let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&out_spool));

            let mut local1 = sink.init_local(&ctx).unwrap();
            sink.consume(b1, &mut local1, &ctx).unwrap();
            sink.combine(local1, &ctx).unwrap();

            let mut local2 = sink.init_local(&ctx).unwrap();
            sink.consume(b2, &mut local2, &ctx).unwrap();
            sink.combine(local2, &ctx).unwrap();

            {
                let global = sink.global.lock().unwrap();
                assert_eq!(global.index.len(), 3);
                assert!(!global.kept_batches.is_empty());
            }

            sink.finalize(&ctx).unwrap();

            let global = sink.global.lock().unwrap();
            assert!(global.index.is_empty());
            assert!(global.weights.is_empty());
            assert!(global.kept_batches.is_empty());
            drop(global);

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            assert_eq!(
                rows,
                vec![
                    vec![Value::VarChar("alpha".into())],
                    vec![Value::VarChar("beta".into())],
                    vec![Value::VarChar("gamma".into())],
                ]
            );
        }
    }

    #[test]
    fn sum_distinct_and_avg_distinct_single_and_parallel() {
        let in_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("i", DataType::Int64, true),
            ("u", DataType::UInt64, true),
            ("f", DataType::Float64, true),
        ]);
        // Split duplicates across multiple morsels so parallel workers must deduplicate
        // both locally and across combine().
        let morsels = vec![
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(10),
                            Value::UInt64(5),
                            Value::Float64(1.5),
                        ],
                        vec![
                            Value::VarChar("b".into()),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ],
                        vec![
                            Value::VarChar("c".into()),
                            Value::Int64(i64::MAX),
                            Value::UInt64(u64::MAX),
                            Value::Float64(1e16),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(10),
                            Value::UInt64(5),
                            Value::Float64(1.5),
                        ],
                        vec![
                            Value::VarChar("c".into()),
                            Value::Int64(i64::MAX),
                            Value::UInt64(u64::MAX),
                            Value::Float64(1.0),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(20),
                            Value::UInt64(15),
                            Value::Float64(2.5),
                        ],
                        vec![
                            Value::VarChar("b".into()),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ],
                        vec![
                            Value::VarChar("c".into()),
                            Value::Int64(1),
                            Value::Null,
                            Value::Float64(1.0),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("a".into()),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ],
                        vec![
                            Value::VarChar("c".into()),
                            Value::Int64(-10),
                            Value::Null,
                            Value::Float64(-1e16),
                        ],
                    ],
                )
                .unwrap(),
            ),
        ];

        let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::VarChar,
        });
        let col_i = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "i".into(),
            data_type: DataType::Int64,
        });
        let col_u = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 2,
            name: "u".into(),
            data_type: DataType::UInt64,
        });
        let col_f = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 3,
            name: "f".into(),
            data_type: DataType::Float64,
        });

        let grouped_out_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("sum_i", DataType::Int64, true),
            ("sum_u", DataType::UInt64, true),
            ("sum_f", DataType::Float64, true),
            ("avg_i", DataType::Float64, true),
            ("avg_u", DataType::Float64, true),
            ("avg_f", DataType::Float64, true),
        ]);
        let distinct_specs = vec![
            VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col_i.clone()),
                distinct: true,
                output_type: DataType::Int64,
            },
            VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col_u.clone()),
                distinct: true,
                output_type: DataType::UInt64,
            },
            VecAggSpec {
                kind: AggKind::Sum,
                arg: Some(col_f.clone()),
                distinct: true,
                output_type: DataType::Float64,
            },
            VecAggSpec {
                kind: AggKind::Avg,
                arg: Some(col_i.clone()),
                distinct: true,
                output_type: DataType::Float64,
            },
            VecAggSpec {
                kind: AggKind::Avg,
                arg: Some(col_u.clone()),
                distinct: true,
                output_type: DataType::Float64,
            },
            VecAggSpec {
                kind: AggKind::Avg,
                arg: Some(col_f.clone()),
                distinct: true,
                output_type: DataType::Float64,
            },
        ];

        let expected_c_sum_f = 1.0;
        let expected_c_avg_i = (i128::from(i64::MAX) - 9) as f64 / 3.0;
        let expected_c_avg_f = expected_c_sum_f / 3.0;

        for workers in [1usize, 4] {
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

            // 1. Grouped SUM(DISTINCT) and AVG(DISTINCT)
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "grouped_sum_avg_distinct",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(morsels.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![col_g.clone()],
                    vec![DataType::VarChar],
                    distinct_specs.clone(),
                    Arc::clone(&grouped_out_schema),
                    Arc::clone(&out_spool),
                )),
            );
            execute_pipeline(&p, &ctx).unwrap();

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(rows.len(), 3);
            assert_eq!(
                rows[0],
                vec![
                    Value::VarChar("a".into()),
                    Value::Int64(30),
                    Value::UInt64(20),
                    Value::Float64(4.0),
                    Value::Float64(15.0),
                    Value::Float64(10.0),
                    Value::Float64(2.0),
                ]
            );
            assert_eq!(
                rows[1],
                vec![
                    Value::VarChar("b".into()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]
            );
            assert_eq!(
                rows[2],
                vec![
                    Value::VarChar("c".into()),
                    Value::Int64(i64::MAX - 9),
                    Value::UInt64(u64::MAX),
                    Value::Float64(expected_c_sum_f),
                    Value::Float64(expected_c_avg_i),
                    Value::Float64(u64::MAX as f64),
                    Value::Float64(expected_c_avg_f),
                ]
            );

            // 2. Ungrouped SUM(DISTINCT) and AVG(DISTINCT) across multiple morsels
            let ungrouped_schema = arrow_schema_from_types(&[("v", DataType::Int64, true)]);
            let ungrouped_out_schema = arrow_schema_from_types(&[
                ("sum_v", DataType::Int64, true),
                ("avg_v", DataType::Float64, true),
            ]);
            let uv = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            });
            let ungrouped_batches = vec![
                ExecBatch::new(
                    rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(10)]]).unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(
                        &ungrouped_schema,
                        &[vec![Value::Int64(10)], vec![Value::Null]],
                    )
                    .unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(20)]]).unwrap(),
                ),
            ];
            let ungrouped_spool = Arc::new(SpoolBuffer::new());
            let p_ungrouped = Pipeline::new(
                "ungrouped_sum_avg_distinct",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    ungrouped_batches,
                )),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![
                        VecAggSpec {
                            kind: AggKind::Sum,
                            arg: Some(uv.clone()),
                            distinct: true,
                            output_type: DataType::Int64,
                        },
                        VecAggSpec {
                            kind: AggKind::Avg,
                            arg: Some(uv.clone()),
                            distinct: true,
                            output_type: DataType::Float64,
                        },
                    ],
                    Arc::clone(&ungrouped_out_schema),
                    Arc::clone(&ungrouped_spool),
                )),
            );
            execute_pipeline(&p_ungrouped, &ctx).unwrap();
            let mut urows = Vec::new();
            for b in ungrouped_spool.batches() {
                b.append_rows(&mut urows).unwrap();
            }
            assert_eq!(urows, vec![vec![Value::Int64(30), Value::Float64(15.0)]]);

            // 3. Ungrouped empty input -> 1 row of NULLs
            let empty_spool = Arc::new(SpoolBuffer::new());
            let p_empty = Pipeline::new(
                "empty_sum_avg_distinct",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![
                        VecAggSpec {
                            kind: AggKind::Sum,
                            arg: Some(uv.clone()),
                            distinct: true,
                            output_type: DataType::Int64,
                        },
                        VecAggSpec {
                            kind: AggKind::Avg,
                            arg: Some(uv.clone()),
                            distinct: true,
                            output_type: DataType::Float64,
                        },
                    ],
                    Arc::clone(&ungrouped_out_schema),
                    Arc::clone(&empty_spool),
                )),
            );
            execute_pipeline(&p_empty, &ctx).unwrap();
            let mut erows = Vec::new();
            for b in empty_spool.batches() {
                b.append_rows(&mut erows).unwrap();
            }
            assert_eq!(erows, vec![vec![Value::Null, Value::Null]]);

            // 4. True overflow on SUM(DISTINCT INT64) and SUM(DISTINCT UINT64)
            let ovf_i_batches = vec![
                ExecBatch::new(
                    rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(i64::MAX)]])
                        .unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(
                        &ungrouped_schema,
                        &[vec![Value::Int64(i64::MAX)], vec![Value::Int64(1)]],
                    )
                    .unwrap(),
                ),
            ];
            let ovf_i_out = arrow_schema_from_types(&[("s", DataType::Int64, true)]);
            let p_ovf_i = Pipeline::new(
                "sum_distinct_i64_ovf",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ovf_i_batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![VecAggSpec {
                        kind: AggKind::Sum,
                        arg: Some(uv.clone()),
                        distinct: true,
                        output_type: DataType::Int64,
                    }],
                    ovf_i_out,
                    Arc::new(SpoolBuffer::new()),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p_ovf_i, &ctx),
                Err(Error::SqlExec(_))
            ));

            let ovf_u_schema = arrow_schema_from_types(&[("u", DataType::UInt64, true)]);
            let uu = VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "u".into(),
                data_type: DataType::UInt64,
            });
            let ovf_u_batches = vec![
                ExecBatch::new(
                    rows_to_record_batch(&ovf_u_schema, &[vec![Value::UInt64(u64::MAX)]]).unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(
                        &ovf_u_schema,
                        &[vec![Value::UInt64(u64::MAX)], vec![Value::UInt64(1)]],
                    )
                    .unwrap(),
                ),
            ];
            let p_ovf_u = Pipeline::new(
                "sum_distinct_u64_ovf",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ovf_u_batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![VecAggSpec {
                        kind: AggKind::Sum,
                        arg: Some(uu),
                        distinct: true,
                        output_type: DataType::UInt64,
                    }],
                    ovf_u_schema,
                    Arc::new(SpoolBuffer::new()),
                )),
            );
            assert!(matches!(
                execute_pipeline(&p_ovf_u, &ctx),
                Err(Error::SqlExec(_))
            ));
        }
    }

    #[test]
    fn hash_aggregate_sink_validates_config_invariants() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let col_x = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "x".into(),
            data_type: DataType::Int64,
        });
        let batch =
            ExecBatch::new(rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap());

        let assert_invalid = |sink: HashAggregateSink| {
            assert!(matches!(
                sink.init_local(&ctx),
                Err(Error::InvalidSchema(_))
            ));
            assert!(matches!(sink.finalize(&ctx), Err(Error::InvalidSchema(_))));
            let empty_local = HashAggLocal {
                table: HashAggTable::new(&[], &[]),
                reservation: ctx.reserve_memory("test"),
                progress: None,
            };
            assert!(matches!(
                sink.combine(empty_local, &ctx),
                Err(Error::InvalidSchema(_))
            ));
            let p = Pipeline::new(
                "invalid_agg",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(sink),
            );
            assert!(matches!(
                execute_pipeline(&p, &ctx),
                Err(Error::InvalidSchema(_))
            ));
        };

        // 1. group_by.len() != group_types.len()
        assert_invalid(HashAggregateSink::new(
            vec![col_x.clone()],
            vec![],
            vec![],
            arrow_schema_from_types(&[("x", DataType::Int64, false)]),
            Arc::new(SpoolBuffer::new()),
        ));
        assert_invalid(HashAggregateSink::new(
            vec![],
            vec![DataType::Int64],
            vec![],
            arrow_schema_from_types(&[]),
            Arc::new(SpoolBuffer::new()),
        ));

        // 2. output_schema.fields().len() != group_by.len() + aggs.len()
        assert_invalid(HashAggregateSink::new(
            vec![col_x.clone()],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::CountStar,
                arg: None,
                distinct: false,
                output_type: DataType::Int64,
            }],
            arrow_schema_from_types(&[("x", DataType::Int64, false)]),
            Arc::new(SpoolBuffer::new()),
        ));

        // 3. Non-CountStar aggregate with arg: None
        for (kind, distinct, out_ty) in [
            (AggKind::Count, false, DataType::Int64),
            (AggKind::Count, true, DataType::Int64),
            (AggKind::Sum, false, DataType::Int64),
            (AggKind::Sum, true, DataType::Int64),
            (AggKind::Avg, false, DataType::Float64),
            (AggKind::Avg, true, DataType::Float64),
            (AggKind::Min, false, DataType::Int64),
            (AggKind::Max, false, DataType::Int64),
        ] {
            let spec = VecAggSpec {
                kind,
                arg: None,
                distinct,
                output_type: out_ty,
            };
            // Direct update_batch must also return Err(InvalidSchema), never panic.
            let mut acc = ColAggAcc::new(&spec);
            acc.push_empty_group();
            assert!(matches!(
                acc.update_batch(None, &[0], 1),
                Err(Error::InvalidSchema(_))
            ));
            assert_invalid(HashAggregateSink::new(
                vec![],
                vec![],
                vec![spec],
                arrow_schema_from_types(&[("a", out_ty, true)]),
                Arc::new(SpoolBuffer::new()),
            ));
        }

        // 4. Unsupported output_type for Sum, Avg, Count, CountStar
        for (kind, arg, bad_ty) in [
            (AggKind::Sum, Some(col_x.clone()), DataType::Int32),
            (AggKind::Sum, Some(col_x.clone()), DataType::Float32),
            (AggKind::Sum, Some(col_x.clone()), DataType::VarChar),
            (AggKind::Avg, Some(col_x.clone()), DataType::Int64),
            (AggKind::Avg, Some(col_x.clone()), DataType::Float32),
            (AggKind::Count, Some(col_x.clone()), DataType::Int32),
            (AggKind::CountStar, None, DataType::UInt64),
        ] {
            assert_invalid(HashAggregateSink::new(
                vec![],
                vec![],
                vec![VecAggSpec {
                    kind,
                    arg,
                    distinct: false,
                    output_type: bad_ty,
                }],
                arrow_schema_from_types(&[("a", bad_ty, true)]),
                Arc::new(SpoolBuffer::new()),
            ));
        }
    }

    #[test]
    fn min_max_all_9_data_types_with_total_cmp_floats_single_and_parallel() {
        let neg_nan_f32 = f32::from_bits(0xFFC0_0001);
        let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);

        let in_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("c_bool", DataType::Bool, true),
            ("c_i32", DataType::Int32, true),
            ("c_i64", DataType::Int64, true),
            ("c_u64", DataType::UInt64, true),
            ("c_f32", DataType::Float32, true),
            ("c_f64", DataType::Float64, true),
            ("c_ts", DataType::Timestamp, true),
            ("c_vc", DataType::VarChar, true),
            ("c_vb", DataType::VarBytes, true),
        ]);

        // Spread rows across 4 morsels so parallel workers execute both local updates and merge_slot.
        let morsel_rows: Vec<Vec<Vec<Value>>> = vec![
            vec![
                vec![
                    Value::VarChar("mix".into()),
                    Value::Bool(true),
                    Value::Int32(0),
                    Value::Int64(0),
                    Value::UInt64(42),
                    Value::Float32(0.0),
                    Value::Float64(0.0),
                    Value::Timestamp(0),
                    Value::VarChar("mid".into()),
                    Value::VarBytes(b"m".to_vec()),
                ],
                vec![
                    Value::VarChar("zeros".into()),
                    Value::Bool(true),
                    Value::Int32(1),
                    Value::Int64(1),
                    Value::UInt64(1),
                    Value::Float32(0.0),
                    Value::Float64(0.0),
                    Value::Timestamp(1),
                    Value::VarChar("a\0".into()),
                    Value::VarBytes(b"\x00\xff".to_vec()),
                ],
            ],
            vec![
                vec![
                    Value::VarChar("mix".into()),
                    Value::Bool(false),
                    Value::Int32(i32::MAX),
                    Value::Int64(i64::MIN),
                    Value::UInt64(u64::MAX),
                    Value::Float32(f32::NAN),
                    Value::Float64(neg_nan_f64),
                    Value::Timestamp(i64::MAX),
                    Value::VarChar("".into()),
                    Value::VarBytes(b"\xff".to_vec()),
                ],
                vec![
                    Value::VarChar("all_null".into()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
            vec![
                vec![
                    Value::VarChar("mix".into()),
                    Value::Null,
                    Value::Int32(i32::MIN),
                    Value::Int64(i64::MAX),
                    Value::UInt64(0),
                    Value::Float32(neg_nan_f32),
                    Value::Float64(f64::NAN),
                    Value::Timestamp(i64::MIN),
                    Value::VarChar("zzz".into()),
                    Value::VarBytes(b"".to_vec()),
                ],
                vec![
                    Value::VarChar("zeros".into()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Float32(-0.0),
                    Value::Float64(-0.0),
                    Value::Null,
                    Value::VarChar("a".into()),
                    Value::VarBytes(b"\x00".to_vec()),
                ],
            ],
            vec![
                vec![
                    Value::VarChar("mix".into()),
                    Value::Bool(true),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Float32(-0.0),
                    Value::Float64(-0.0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
                vec![
                    Value::VarChar("all_null".into()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
        ];
        let batches: Vec<ExecBatch> = morsel_rows
            .iter()
            .map(|rows| ExecBatch::new(rows_to_record_batch(&in_schema, rows).unwrap()))
            .collect();

        let all_types = [
            ("bool", DataType::Bool),
            ("i32", DataType::Int32),
            ("i64", DataType::Int64),
            ("u64", DataType::UInt64),
            ("f32", DataType::Float32),
            ("f64", DataType::Float64),
            ("ts", DataType::Timestamp),
            ("vc", DataType::VarChar),
            ("vb", DataType::VarBytes),
        ];

        let mut out_fields = vec![("g", DataType::VarChar, false)];
        let mut specs = Vec::with_capacity(all_types.len() * 2);
        for (i, &(label, dt)) in all_types.iter().enumerate() {
            let col_expr = VecExpr::Column {
                index: i + 1,
                name: format!("c_{label}"),
                data_type: dt,
            };
            out_fields.push((label, dt, true));
            out_fields.push((label, dt, true));
            specs.push(VecAggSpec {
                kind: AggKind::Min,
                arg: Some(col_expr.clone()),
                distinct: false,
                output_type: dt,
            });
            specs.push(VecAggSpec {
                kind: AggKind::Max,
                arg: Some(col_expr),
                distinct: false,
                output_type: dt,
            });
        }
        let out_schema = arrow_schema_from_types(&out_fields);
        let col_g = VecExpr::Column {
            index: 0,
            name: "g".into(),
            data_type: DataType::VarChar,
        };

        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "min_max_all_types",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![col_g.clone()],
                    vec![DataType::VarChar],
                    specs.clone(),
                    Arc::clone(&out_schema),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(rows.len(), 3);

            // Group 0: "all_null" -> all 18 MIN/MAX columns are NULL
            assert_eq!(rows[0][0], Value::VarChar("all_null".into()));
            for (idx, val) in rows[0][1..=18].iter().enumerate() {
                assert_eq!(*val, Value::Null, "all_null col {} (w={workers})", idx + 1);
            }

            // Group 1: "mix"
            let mix = &rows[1];
            assert_eq!(mix[0], Value::VarChar("mix".into()));
            assert_eq!(mix[1], Value::Bool(false));
            assert_eq!(mix[2], Value::Bool(true));
            assert_eq!(mix[3], Value::Int32(i32::MIN));
            assert_eq!(mix[4], Value::Int32(i32::MAX));
            assert_eq!(mix[5], Value::Int64(i64::MIN));
            assert_eq!(mix[6], Value::Int64(i64::MAX));
            assert_eq!(mix[7], Value::UInt64(0));
            assert_eq!(mix[8], Value::UInt64(u64::MAX));
            assert!(
                matches!(mix[9], Value::Float32(f) if f.to_bits() == neg_nan_f32.to_bits()),
                "expected min f32 = -NaN, got {:?}",
                mix[9]
            );
            assert!(
                matches!(mix[10], Value::Float32(f) if f.to_bits() == f32::NAN.to_bits()),
                "expected max f32 = +NaN, got {:?}",
                mix[10]
            );
            assert!(
                matches!(mix[11], Value::Float64(f) if f.to_bits() == neg_nan_f64.to_bits()),
                "expected min f64 = -NaN, got {:?}",
                mix[11]
            );
            assert!(
                matches!(mix[12], Value::Float64(f) if f.to_bits() == f64::NAN.to_bits()),
                "expected max f64 = +NaN, got {:?}",
                mix[12]
            );
            assert_eq!(mix[13], Value::Timestamp(i64::MIN));
            assert_eq!(mix[14], Value::Timestamp(i64::MAX));
            assert_eq!(mix[15], Value::VarChar("".into()));
            assert_eq!(mix[16], Value::VarChar("zzz".into()));
            assert_eq!(mix[17], Value::VarBytes(b"".to_vec()));
            assert_eq!(mix[18], Value::VarBytes(b"\xff".to_vec()));

            // Group 2: "zeros" -> specifically verifies -0.0 < +0.0 sign-bit preservation
            let zeros = &rows[2];
            assert_eq!(zeros[0], Value::VarChar("zeros".into()));
            assert!(
                matches!(zeros[9], Value::Float32(f) if f.to_bits() == (-0.0f32).to_bits()),
                "expected min f32 = -0.0, got {:?}",
                zeros[9]
            );
            assert!(
                matches!(zeros[10], Value::Float32(f) if f.to_bits() == 0.0f32.to_bits()),
                "expected max f32 = +0.0, got {:?}",
                zeros[10]
            );
            assert!(
                matches!(zeros[11], Value::Float64(f) if f.to_bits() == (-0.0f64).to_bits()),
                "expected min f64 = -0.0, got {:?}",
                zeros[11]
            );
            assert!(
                matches!(zeros[12], Value::Float64(f) if f.to_bits() == 0.0f64.to_bits()),
                "expected max f64 = +0.0, got {:?}",
                zeros[12]
            );
            assert_eq!(zeros[15], Value::VarChar("a".into()));
            assert_eq!(zeros[16], Value::VarChar("a\0".into()));
            assert_eq!(zeros[17], Value::VarBytes(b"\x00".to_vec()));
            assert_eq!(zeros[18], Value::VarBytes(b"\x00\xff".to_vec()));
        }
    }

    #[test]
    fn sum_u64_sum_f64_empty_grouped_zero_col_and_parallel_except_cancellation() {
        for workers in [1usize, 4] {
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

            // 1. SumU64 (normal) & SumF64 (normal + all-NULL group) across multiple morsels
            {
                let in_schema = arrow_schema_from_types(&[
                    ("g", DataType::VarChar, false),
                    ("u", DataType::UInt64, true),
                    ("f", DataType::Float64, true),
                ]);
                let out_schema = arrow_schema_from_types(&[
                    ("g", DataType::VarChar, false),
                    ("sum_u", DataType::UInt64, true),
                    ("sum_f", DataType::Float64, true),
                ]);
                let batches = vec![
                    ExecBatch::new(
                        rows_to_record_batch(
                            &in_schema,
                            &[
                                vec![
                                    Value::VarChar("ok".into()),
                                    Value::UInt64(u64::MAX - 15),
                                    Value::Float64(1.25),
                                ],
                                vec![Value::VarChar("nil".into()), Value::Null, Value::Null],
                            ],
                        )
                        .unwrap(),
                    ),
                    ExecBatch::new(
                        rows_to_record_batch(
                            &in_schema,
                            &[
                                vec![
                                    Value::VarChar("ok".into()),
                                    Value::UInt64(10),
                                    Value::Float64(-0.5),
                                ],
                                vec![Value::VarChar("ok".into()), Value::Null, Value::Null],
                            ],
                        )
                        .unwrap(),
                    ),
                    ExecBatch::new(
                        rows_to_record_batch(
                            &in_schema,
                            &[vec![
                                Value::VarChar("ok".into()),
                                Value::UInt64(5),
                                Value::Float64(2.75),
                            ]],
                        )
                        .unwrap(),
                    ),
                ];
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "sum_u64_f64",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![VecExpr::Column {
                            index: 0,
                            name: "g".into(),
                            data_type: DataType::VarChar,
                        }],
                        vec![DataType::VarChar],
                        vec![
                            VecAggSpec {
                                kind: AggKind::Sum,
                                arg: Some(VecExpr::Column {
                                    index: 1,
                                    name: "u".into(),
                                    data_type: DataType::UInt64,
                                }),
                                distinct: false,
                                output_type: DataType::UInt64,
                            },
                            VecAggSpec {
                                kind: AggKind::Sum,
                                arg: Some(VecExpr::Column {
                                    index: 2,
                                    name: "f".into(),
                                    data_type: DataType::Float64,
                                }),
                                distinct: false,
                                output_type: DataType::Float64,
                            },
                        ],
                        out_schema,
                        Arc::clone(&out_spool),
                    )),
                );
                execute_pipeline(&p, &ctx).unwrap();
                let mut rows = Vec::new();
                for b in out_spool.batches() {
                    b.append_rows(&mut rows).unwrap();
                }
                rows.sort_by_key(|r| OrdValue(r[0].clone()));
                assert_eq!(
                    rows,
                    vec![
                        vec![Value::VarChar("nil".into()), Value::Null, Value::Null],
                        vec![
                            Value::VarChar("ok".into()),
                            Value::UInt64(u64::MAX),
                            Value::Float64(3.5),
                        ],
                    ]
                );
            }

            // 2. SumU64 overflow (both intra-batch and cross-morsel combine) -> Err(Error::SqlExec(_))
            {
                let u_schema = arrow_schema_from_types(&[("u", DataType::UInt64, false)]);
                let col_u = VecExpr::Column {
                    index: 0,
                    name: "u".into(),
                    data_type: DataType::UInt64,
                };
                let intra = vec![ExecBatch::new(
                    rows_to_record_batch(
                        &u_schema,
                        &[vec![Value::UInt64(u64::MAX)], vec![Value::UInt64(1)]],
                    )
                    .unwrap(),
                )];
                let cross = vec![
                    ExecBatch::new(
                        rows_to_record_batch(&u_schema, &[vec![Value::UInt64(u64::MAX)]]).unwrap(),
                    ),
                    ExecBatch::new(
                        rows_to_record_batch(&u_schema, &[vec![Value::UInt64(1)]]).unwrap(),
                    ),
                ];
                for ovf_batches in [intra, cross] {
                    let p = Pipeline::new(
                        "sum_u64_ovf",
                        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                            ovf_batches,
                        )),
                        vec![],
                        crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                            vec![],
                            vec![],
                            vec![VecAggSpec {
                                kind: AggKind::Sum,
                                arg: Some(col_u.clone()),
                                distinct: false,
                                output_type: DataType::UInt64,
                            }],
                            arrow_schema_from_types(&[("s", DataType::UInt64, true)]),
                            Arc::new(SpoolBuffer::new()),
                        )),
                    );
                    assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
                }
            }

            // 3. Empty grouped aggregate emits 0 rows (unlike ungrouped which emits 1 row)
            {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "empty_grouped",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![VecExpr::Column {
                            index: 0,
                            name: "g".into(),
                            data_type: DataType::Int64,
                        }],
                        vec![DataType::Int64],
                        vec![VecAggSpec {
                            kind: AggKind::CountStar,
                            arg: None,
                            distinct: false,
                            output_type: DataType::Int64,
                        }],
                        arrow_schema_from_types(&[
                            ("g", DataType::Int64, true),
                            ("cnt", DataType::Int64, false),
                        ]),
                        Arc::clone(&out_spool),
                    )),
                );
                execute_pipeline(&p, &ctx).unwrap();
                assert!(
                    out_spool.batches().is_empty(),
                    "empty grouped aggregate must emit 0 rows"
                );
            }

            // 4. Zero-column input batches (`SELECT COUNT(*)` over 0-col input) and zero-column output
            {
                let zero_schema = arrow_schema_from_types(&[]);
                let z_batches = vec![
                    ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 3).unwrap()),
                    ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 4).unwrap()),
                ];

                // 4a. SELECT COUNT(*) over 0-column input batches -> [[7]]
                let cnt_spool = Arc::new(SpoolBuffer::new());
                let p_cnt = Pipeline::new(
                    "zero_col_count_star",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        z_batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![VecAggSpec {
                            kind: AggKind::CountStar,
                            arg: None,
                            distinct: false,
                            output_type: DataType::Int64,
                        }],
                        arrow_schema_from_types(&[("cnt", DataType::Int64, false)]),
                        Arc::clone(&cnt_spool),
                    )),
                );
                execute_pipeline(&p_cnt, &ctx).unwrap();
                let mut cnt_rows = Vec::new();
                for b in cnt_spool.batches() {
                    b.append_rows(&mut cnt_rows).unwrap();
                }
                assert_eq!(cnt_rows, vec![vec![Value::Int64(7)]]);

                // 4b. 0-column input & 0-column output ungrouped aggregate -> 1 zero-col row
                let zero_out_spool = Arc::new(SpoolBuffer::new());
                let p_zero_out = Pipeline::new(
                    "zero_col_out",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(z_batches)),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![],
                        Arc::clone(&zero_schema),
                        Arc::clone(&zero_out_spool),
                    )),
                );
                execute_pipeline(&p_zero_out, &ctx).unwrap();
                let total_rows: usize = zero_out_spool
                    .batches()
                    .iter()
                    .map(ExecBatch::num_rows)
                    .sum();
                assert_eq!(total_rows, 1);
                assert_eq!(zero_out_spool.batches()[0].num_columns(), 0);
            }
        }

        // 5. Parallel (worker_threads = 4) vs single-thread DistinctSink cross-worker EXCEPT cancellation
        {
            let schema = arrow_schema_from_types(&[
                ("k", DataType::Int64, true),
                ("s", DataType::VarChar, true),
            ]);
            // Build 16 interleaved morsels:
            // - Positive (+1) morsels cover keys 0..64 (with duplicates) plus NULL.
            // - Negative (-1) morsels cancel all keys < 32, all even keys in 32..64, NULL,
            //   and include unmatched negative keys 100..116.
            // Surviving rows must be exactly the odd keys in 32..64 (16 rows).
            let mut morsels = Vec::with_capacity(16);
            for m in 0..8i64 {
                let mut pos_rows = Vec::new();
                for j in 0..8i64 {
                    let k = m * 8 + j;
                    pos_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                    if k % 3 == 0 {
                        // Duplicate positive row within the same morsel
                        pos_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                    }
                }
                if m == 0 || m == 4 {
                    pos_rows.push(vec![Value::Null, Value::Null]);
                }
                morsels.push(ExecBatch::new(
                    rows_to_record_batch(&schema, &pos_rows).unwrap(),
                ));

                // Separate negative morsel so parallel workers process +1 and -1 in different locals.
                let mut neg_rows = Vec::new();
                for j in 0..8i64 {
                    let k = m * 8 + j;
                    if k < 32 || k % 2 == 0 {
                        neg_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                        // Extra negative weight on duplicated keys so net weight is <= 0
                        if k % 3 == 0 {
                            neg_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                        }
                    }
                }
                neg_rows.push(vec![
                    Value::Int64(100 + m),
                    Value::VarChar(format!("ghost{m}")),
                ]);
                if m == 2 || m == 6 {
                    neg_rows.push(vec![Value::Null, Value::Null]);
                }
                let neg_len = neg_rows.len();
                morsels.push(
                    ExecBatch::with_weights(
                        rows_to_record_batch(&schema, &neg_rows).unwrap(),
                        Int64Array::from(vec![-1i64; neg_len]),
                    )
                    .unwrap(),
                );
            }

            let expected: Vec<Vec<Value>> = (32..64i64)
                .filter(|k| k % 2 == 1)
                .map(|k| vec![Value::Int64(k), Value::VarChar(format!("v{k}"))])
                .collect();

            for workers in [1usize, 4] {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "parallel_except_cancel",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        morsels.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                        Arc::clone(&schema),
                        Arc::clone(&out_spool),
                    )),
                );
                let cfg = ExecutionConfig {
                    worker_threads: workers,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                execute_pipeline(&p, &ctx).unwrap();

                let mut rows = Vec::new();
                for b in out_spool.batches() {
                    assert!(b.weights.is_none());
                    b.append_rows(&mut rows).unwrap();
                }
                rows.sort_by_key(|r| OrdValue(r[0].clone()));
                assert_eq!(
                    rows, expected,
                    "EXCEPT mismatch with worker_threads={workers}"
                );
            }
        }
    }
}
