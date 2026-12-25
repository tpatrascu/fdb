//! Vectorized `HashAggregateSink` (columnar SoA accumulators, ungrouped fast path, parallel
//! thread-local pre-aggregation + `combine`) and unified Z-set `DistinctSink` (covering both
//! `SELECT DISTINCT` and `EXCEPT` via `ExecBatch.weights`).

mod bits;
mod distinct_keys;
mod exact_float_sum;
mod stat;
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
use arrow_select::filter::filter_record_batch;
use arrow_select::take;
use distinct_keys::{
    DistinctAggregateKeys, columnar_is_valid, columnar_payload_bytes, encode_distinct_key,
};
use exact_float_sum::ExactFloatSum;
pub(crate) use exact_float_sum::{CANONICAL_NAN_BITS, RetractableFloatSum};
pub(crate) use stat::RetractableMoments;

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchOwnership, BatchRowSizer, ExecBatch, compact_owned_byte_view_record_batch,
    compact_sparse_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::group_index::{BatchKeys, GroupIndex, KeyKind, KeyRef, id_capacity};
use crate::exec::pipeline::join::{checked_row_count_u32, concat_record_batches};
use crate::exec::pipeline::sort::SortKeySpec;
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
    pub args: Vec<VecExpr>,
    pub filter: Option<VecExpr>,
    pub distinct: bool,
    pub output_type: DataType,
    /// Key expression type for `ArgMin` / `ArgMax` (`None` for other aggregates).
    pub key_type: Option<DataType>,
    /// Optional `ORDER BY` clauses for `ARRAY_AGG` / `STRING_AGG`.
    pub order_by: Vec<SortKeySpec>,
}

impl VecAggSpec {
    fn needs_distinct_set(&self) -> bool {
        self.distinct
            && matches!(
                self.kind,
                AggKind::Count
                    | AggKind::Sum
                    | AggKind::Avg
                    | AggKind::BitXor
                    | AggKind::Variance { .. }
            )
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
            Self::List(dt, v) => {
                let vals: Vec<Value> = v[start..end]
                    .iter()
                    .map(|opt| opt.clone().unwrap_or(Value::Null))
                    .collect();
                crate::exec::batch::values_to_arrow_array(&vals, *dt)
                    .expect("validated List aggregate values")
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
            Self::List(_, v) => v[start..end].iter().flatten().fold(0usize, |total, val| {
                total.saturating_add(crate::types::value_heap_bytes(val))
            }),
            _ => 0,
        }
    }};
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

mod acc;
use acc::*;
mod spill;
use spill::*;
mod partials;
use partials::*;
mod hash_table;
pub use hash_table::*;
mod sink;
pub use sink::*;
mod distinct_sink;
pub use distinct_sink::*;
#[cfg(test)]
mod tests;
