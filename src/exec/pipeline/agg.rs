//! Vectorized `HashAggregateSink` (columnar SoA accumulators, ungrouped fast path, parallel
//! thread-local pre-aggregation + `combine`) and unified Z-set `DistinctSink` (covering both
//! `SELECT DISTINCT` and `EXCEPT` via `ExecBatch.weights`).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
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

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_sparse_byte_view_record_batch, zero_col_record_batch};
use crate::exec::pipeline::join::{checked_row_count_u32, concat_record_batches};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, PartitionHasher, RadixPartitionWriter, RunFileReader,
    choose_partition_count, record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{encode_row_key_columns, encode_sort_key_column, encode_value_ordered};
use crate::sql::binder::AggKind;
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, OrdValue, Value, read_i64, read_slice, read_u8, read_u32, read_u64};

/// Vectorized aggregate specification for `HashAggregateSink`.
#[derive(Debug, Clone)]
pub struct VecAggSpec {
    pub kind: AggKind,
    pub arg: Option<VecExpr>,
    pub distinct: bool,
    pub output_type: DataType,
}

/// Columnar SoA group-key storage for one `GROUP BY` column.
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

    fn push_value(&mut self, v: Value) -> Result<()> {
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
        Ok(())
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

    fn push_from(&mut self, src: &mut GroupKeyCol, src_gid: usize) {
        match (self, src) {
            (Self::Bool(d), Self::Bool(s)) => d.push(s[src_gid]),
            (Self::Int32(d), Self::Int32(s)) => d.push(s[src_gid]),
            (Self::Int64(d), Self::Int64(s)) => d.push(s[src_gid]),
            (Self::UInt64(d), Self::UInt64(s)) => d.push(s[src_gid]),
            (Self::Float32(d), Self::Float32(s)) => d.push(s[src_gid]),
            (Self::Float64(d), Self::Float64(s)) => d.push(s[src_gid]),
            (Self::Timestamp(d), Self::Timestamp(s)) => d.push(s[src_gid]),
            (Self::VarChar(d), Self::VarChar(s)) => d.push(s[src_gid].take()),
            (Self::VarBytes(d), Self::VarBytes(s)) => d.push(s[src_gid].take()),
            _ => unreachable!("mismatched GroupKeyCol variants"),
        }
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
                let mut b = StringViewBuilder::with_capacity(v.len());
                for opt in v {
                    match opt {
                        Some(s) => b.append_value(s),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Self::VarBytes(v) => {
                let mut b = BinaryViewBuilder::with_capacity(v.len());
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
                let mut b = StringViewBuilder::with_capacity(v.len());
                for opt in v {
                    match opt {
                        Some(s) => b.append_value(s),
                        None => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Self::VarBytes(v) => {
                let mut b = BinaryViewBuilder::with_capacity(v.len());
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
    CountDistinct(Vec<HashSet<OrdValue>>),
    SumI64 {
        sums: Vec<i128>,
        seen: Vec<bool>,
    },
    SumI64Distinct(Vec<HashSet<i64>>),
    SumU64 {
        sums: Vec<u64>,
        seen: Vec<bool>,
    },
    SumU64Distinct(Vec<HashSet<u64>>),
    SumF64 {
        sums: Vec<f64>,
        seen: Vec<bool>,
    },
    SumF64Distinct(Vec<HashSet<u64>>),
    Avg {
        int_sums: Vec<i128>,
        float_sums: Vec<f64>,
        counts: Vec<u64>,
    },
    AvgDistinct(Vec<HashSet<OrdValue>>),
    Min(ExtremeCol),
    Max(ExtremeCol),
}

fn merge_hash_set<T: Eq + std::hash::Hash>(dst: &mut HashSet<T>, src: &mut HashSet<T>) {
    if src.len() > dst.len() {
        std::mem::swap(dst, src);
    }
    dst.extend(src.drain());
}

impl ColAggAcc {
    fn new(spec: &VecAggSpec) -> Self {
        match spec.kind {
            AggKind::CountStar => Self::CountStar(Vec::new()),
            AggKind::Count => {
                if spec.distinct {
                    Self::CountDistinct(Vec::new())
                } else {
                    Self::Count(Vec::new())
                }
            }
            AggKind::Sum => match (spec.distinct, spec.output_type) {
                (true, DataType::Float64 | DataType::Float32) => Self::SumF64Distinct(Vec::new()),
                (true, DataType::UInt64) => Self::SumU64Distinct(Vec::new()),
                (true, _) => Self::SumI64Distinct(Vec::new()),
                (false, DataType::Float64 | DataType::Float32) => Self::SumF64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
                (false, DataType::UInt64) => Self::SumU64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
                (false, _) => Self::SumI64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
            },
            AggKind::Avg => {
                if spec.distinct {
                    Self::AvgDistinct(Vec::new())
                } else {
                    Self::Avg {
                        int_sums: Vec::new(),
                        float_sums: Vec::new(),
                        counts: Vec::new(),
                    }
                }
            }
            AggKind::Min => Self::Min(ExtremeCol::new(spec.output_type)),
            AggKind::Max => Self::Max(ExtremeCol::new(spec.output_type)),
        }
    }

    fn push_empty_group(&mut self) {
        match self {
            Self::CountStar(v) | Self::Count(v) => v.push(0),
            Self::CountDistinct(v) | Self::AvgDistinct(v) => v.push(HashSet::new()),
            Self::SumI64Distinct(v) => v.push(HashSet::new()),
            Self::SumU64Distinct(v) | Self::SumF64Distinct(v) => v.push(HashSet::new()),
            Self::SumI64 { sums, seen } => {
                sums.push(0);
                seen.push(false);
            }
            Self::SumU64 { sums, seen } => {
                sums.push(0);
                seen.push(false);
            }
            Self::SumF64 { sums, seen } => {
                sums.push(0.0);
                seen.push(false);
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                int_sums.push(0);
                float_sums.push(0.0);
                counts.push(0);
            }
            Self::Min(e) | Self::Max(e) => e.push_empty(),
        }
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
            Self::CountDistinct(sets) => {
                let cv = arg_val.ok_or_else(|| {
                    Error::InvalidSchema("COUNT(DISTINCT) requires an argument".into())
                })?;
                for (i, &gid) in gids.iter().enumerate() {
                    let v = cv.value_at(i)?;
                    if !matches!(v, Value::Null) {
                        sets[gid].insert(OrdValue(v));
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
            Self::SumI64Distinct(sets) => {
                let arr = arg_val
                    .ok_or_else(|| {
                        Error::InvalidSchema("SUM(DISTINCT) requires an argument".into())
                    })?
                    .into_array(n_rows, DataType::Int64)?;
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if !a.is_null(i) {
                        sets[gid].insert(vals[i]);
                    }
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
            Self::SumU64Distinct(sets) => {
                let arr = arg_val
                    .ok_or_else(|| {
                        Error::InvalidSchema("SUM(DISTINCT) requires an argument".into())
                    })?
                    .into_array(n_rows, DataType::UInt64)?;
                let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if !a.is_null(i) {
                        sets[gid].insert(vals[i]);
                    }
                }
            }
            Self::SumF64 { sums, seen } => {
                let arr = arg_val
                    .ok_or_else(|| Error::InvalidSchema("SUM requires an argument".into()))?
                    .into_array(n_rows, DataType::Float64)?;
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] += vals[i];
                    seen[gid] = true;
                }
            }
            Self::SumF64Distinct(sets) => {
                let arr = arg_val
                    .ok_or_else(|| {
                        Error::InvalidSchema("SUM(DISTINCT) requires an argument".into())
                    })?
                    .into_array(n_rows, DataType::Float64)?;
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if !a.is_null(i) {
                        sets[gid].insert(vals[i].to_bits());
                    }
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
                                    float_sums[gid] += f64::from(vals[i]);
                                    counts[gid] += 1;
                                }
                            }
                        }
                        arrow_schema::DataType::Float64 => {
                            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                            let vals = a.values();
                            for (i, &gid) in gids.iter().enumerate() {
                                if !a.is_null(i) {
                                    float_sums[gid] += vals[i];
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
                                    float_sums[gid] += a.value(i);
                                    counts[gid] += 1;
                                }
                            }
                        }
                    },
                    other => {
                        for (i, &gid) in gids.iter().enumerate() {
                            match other.value_at(i)? {
                                Value::Null => continue,
                                Value::Int32(x) => int_sums[gid] += i128::from(x),
                                Value::Int64(x) => int_sums[gid] += i128::from(x),
                                Value::UInt64(x) => int_sums[gid] += i128::from(x),
                                v => {
                                    let Value::Float64(x) = coerce_value(v, DataType::Float64)?
                                    else {
                                        unreachable!()
                                    };
                                    float_sums[gid] += x;
                                }
                            }
                            counts[gid] += 1;
                        }
                    }
                }
            }
            Self::AvgDistinct(sets) => {
                let cv = arg_val.ok_or_else(|| {
                    Error::InvalidSchema("AVG(DISTINCT) requires an argument".into())
                })?;
                for (i, &gid) in gids.iter().enumerate() {
                    let v = cv.value_at(i)?;
                    if !matches!(v, Value::Null) {
                        sets[gid].insert(OrdValue(v));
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
            (Self::CountDistinct(d), Self::CountDistinct(s))
            | (Self::AvgDistinct(d), Self::AvgDistinct(s)) => {
                merge_hash_set(&mut d[dst_gid], &mut s[src_gid]);
            }
            (Self::SumI64Distinct(d), Self::SumI64Distinct(s)) => {
                merge_hash_set(&mut d[dst_gid], &mut s[src_gid]);
            }
            (Self::SumU64Distinct(d), Self::SumU64Distinct(s))
            | (Self::SumF64Distinct(d), Self::SumF64Distinct(s)) => {
                merge_hash_set(&mut d[dst_gid], &mut s[src_gid]);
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
            (
                Self::SumF64 {
                    sums: ds,
                    seen: dseen,
                },
                Self::SumF64 {
                    sums: ss,
                    seen: sseen,
                },
            ) => {
                if sseen[src_gid] {
                    ds[dst_gid] += ss[src_gid];
                    dseen[dst_gid] = true;
                }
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
                df[dst_gid] += sf[src_gid];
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
            Self::CountDistinct(sets) => {
                let vals: Vec<i64> = sets.into_iter().map(|s| s.len() as i64).collect();
                Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), None)))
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
            Self::SumI64Distinct(sets) => {
                let n = sets.len();
                let mut out = Vec::with_capacity(n);
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for set in sets {
                    if set.is_empty() {
                        out.push(0);
                        valid.append(false);
                        has_null = true;
                        continue;
                    }
                    let mut sum: i128 = 0;
                    for v in set {
                        sum = sum
                            .checked_add(i128::from(v))
                            .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    }
                    out.push(
                        i64::try_from(sum)
                            .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?,
                    );
                    valid.append(true);
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Ok(Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls)))
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(sums), nulls)))
            }
            Self::SumU64Distinct(sets) => {
                let n = sets.len();
                let mut out = Vec::with_capacity(n);
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for set in sets {
                    if set.is_empty() {
                        out.push(0);
                        valid.append(false);
                        has_null = true;
                        continue;
                    }
                    let mut sum: u64 = 0;
                    for v in set {
                        sum = sum
                            .checked_add(v)
                            .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    }
                    out.push(sum);
                    valid.append(true);
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(out), nulls)))
            }
            Self::SumF64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                Ok(Arc::new(Float64Array::new(ScalarBuffer::from(sums), nulls)))
            }
            Self::SumF64Distinct(sets) => {
                let n = sets.len();
                let mut out = Vec::with_capacity(n);
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for set in sets {
                    if set.is_empty() {
                        out.push(0.0);
                        valid.append(false);
                        has_null = true;
                        continue;
                    }
                    let mut vals: Vec<f64> = set.into_iter().map(f64::from_bits).collect();
                    vals.sort_by(f64::total_cmp);
                    let sum: f64 = vals.into_iter().sum();
                    out.push(sum);
                    valid.append(true);
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Ok(Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls)))
            }
            Self::Avg {
                int_sums,
                mut float_sums,
                counts,
            } => {
                let n = counts.len();
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for i in 0..n {
                    if counts[i] == 0 {
                        float_sums[i] = 0.0;
                        valid.append(false);
                        has_null = true;
                    } else {
                        float_sums[i] = (int_sums[i] as f64 + float_sums[i]) / counts[i] as f64;
                        valid.append(true);
                    }
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Ok(Arc::new(Float64Array::new(
                    ScalarBuffer::from(float_sums),
                    nulls,
                )))
            }
            Self::AvgDistinct(sets) => {
                let n = sets.len();
                let mut out = Vec::with_capacity(n);
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for set in sets {
                    if set.is_empty() {
                        out.push(0.0);
                        valid.append(false);
                        has_null = true;
                        continue;
                    }
                    let count = set.len() as f64;
                    let mut int_sum: i128 = 0;
                    let mut float_vals: Vec<f64> = Vec::new();
                    for OrdValue(v) in set {
                        match v {
                            Value::Int32(x) => int_sum += i128::from(x),
                            Value::Int64(x) => int_sum += i128::from(x),
                            Value::UInt64(x) => int_sum += i128::from(x),
                            Value::Float32(x) => float_vals.push(f64::from(x)),
                            Value::Float64(x) => float_vals.push(x),
                            other => {
                                let Value::Float64(x) = coerce_value(other, DataType::Float64)?
                                else {
                                    unreachable!()
                                };
                                float_vals.push(x);
                            }
                        }
                    }
                    float_vals.sort_by(f64::total_cmp);
                    let float_sum: f64 = float_vals.into_iter().sum();
                    out.push((int_sum as f64 + float_sum) / count);
                    valid.append(true);
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Ok(Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls)))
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

fn encode_tagged_value(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Null => out.push(0),
        Value::Bool(b) => {
            out.push(1);
            out.push(u8::from(*b));
        }
        Value::Int32(x) => {
            out.push(2);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Int64(x) => {
            out.push(3);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::UInt64(x) => {
            out.push(4);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Float32(x) => {
            out.push(5);
            out.extend_from_slice(&x.to_bits().to_le_bytes());
        }
        Value::Float64(x) => {
            out.push(6);
            out.extend_from_slice(&x.to_bits().to_le_bytes());
        }
        Value::Timestamp(x) => {
            out.push(7);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::VarChar(s) => {
            out.push(8);
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::VarBytes(b) => {
            out.push(9);
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
    }
}

fn decode_tagged_value(input: &mut &[u8]) -> Result<Value> {
    let tag = read_u8(input)?;
    Ok(match tag {
        0 => Value::Null,
        1 => Value::Bool(read_u8(input)? != 0),
        2 => Value::Int32(read_u32(input)? as i32),
        3 => Value::Int64(read_i64(input)?),
        4 => Value::UInt64(read_u64(input)?),
        5 => Value::Float32(f32::from_bits(read_u32(input)?)),
        6 => Value::Float64(f64::from_bits(read_u64(input)?)),
        7 => Value::Timestamp(read_i64(input)?),
        8 => {
            let len = read_u32(input)? as usize;
            let bytes = read_slice(input, len)?;
            let s = std::str::from_utf8(bytes)
                .map_err(|e| Error::InvalidSchema(format!("invalid UTF-8 in partial agg: {e}")))?;
            Value::VarChar(s.to_string())
        }
        9 => {
            let len = read_u32(input)? as usize;
            Value::VarBytes(read_slice(input, len)?.to_vec())
        }
        other => {
            return Err(Error::InvalidSchema(format!(
                "unknown tagged value tag {other} in partial aggregate"
            )));
        }
    })
}

fn build_partial_agg_schema(group_types: &[DataType], aggs: &[VecAggSpec]) -> SchemaRef {
    let mut fields = Vec::with_capacity(group_types.len() + aggs.len() * 4);
    for (i, dt) in group_types.iter().enumerate() {
        fields.push(Field::new(format!("g{i}"), dt.to_arrow_type(), true));
    }
    for (i, spec) in aggs.iter().enumerate() {
        match (spec.kind, spec.distinct) {
            (AggKind::CountStar, _) | (AggKind::Count, false) => {
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::Int64.to_arrow_type(),
                    false,
                ));
            }
            (AggKind::Count, true) | (AggKind::Avg, true) | (AggKind::Sum, true) => {
                fields.push(Field::new(
                    format!("a{i}_dset"),
                    DataType::VarBytes.to_arrow_type(),
                    false,
                ));
            }
            (AggKind::Sum, false) => match spec.output_type {
                DataType::Int64 => {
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
                DataType::Float64 => {
                    fields.push(Field::new(
                        format!("a{i}_sf64"),
                        DataType::Float64.to_arrow_type(),
                        true,
                    ));
                }
                other => {
                    fields.push(Field::new(
                        format!("a{i}_s"),
                        other.to_arrow_type(),
                        true,
                    ));
                }
            },
            (AggKind::Avg, false) => {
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
                    DataType::Float64.to_arrow_type(),
                    false,
                ));
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::UInt64.to_arrow_type(),
                    false,
                ));
            }
            (AggKind::Min | AggKind::Max, _) => {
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
    fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::Bool(v) => v.capacity().saturating_mul(2),
            Self::Int32(v) => v.capacity().saturating_mul(8),
            Self::Float32(v) => v.capacity().saturating_mul(8),
            Self::Int64(v) | Self::Timestamp(v) => v.capacity().saturating_mul(16),
            Self::UInt64(v) => v.capacity().saturating_mul(16),
            Self::Float64(v) => v.capacity().saturating_mul(16),
            Self::VarChar(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter().map(|o| o.as_ref().map_or(0, String::capacity)).sum::<usize>(),
            ),
            Self::VarBytes(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter().map(|o| o.as_ref().map_or(0, Vec::capacity)).sum::<usize>(),
            ),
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
                v.iter().map(|o| o.as_ref().map_or(0, String::capacity)).sum::<usize>(),
            ),
            Self::VarBytes(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter().map(|o| o.as_ref().map_or(0, Vec::capacity)).sum::<usize>(),
            ),
        }
    }
}

fn ord_value_heap_bytes(ov: &OrdValue) -> usize {
    match &ov.0 {
        Value::VarChar(s) => 48usize.saturating_add(s.capacity()),
        Value::VarBytes(b) => 48usize.saturating_add(b.capacity()),
        _ => 48,
    }
}

impl ColAggAcc {
    fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::CountStar(v) | Self::Count(v) => v.capacity().saturating_mul(8),
            Self::CountDistinct(sets) | Self::AvgDistinct(sets) => sets
                .capacity()
                .saturating_mul(std::mem::size_of::<HashSet<OrdValue>>())
                .saturating_add(
                    sets.iter()
                        .map(|s| s.iter().map(ord_value_heap_bytes).sum::<usize>())
                        .sum::<usize>(),
                ),
            Self::SumI64 { sums, seen } => {
                sums.capacity().saturating_mul(16).saturating_add(seen.capacity())
            }
            Self::SumI64Distinct(sets) => sets
                .capacity()
                .saturating_mul(std::mem::size_of::<HashSet<i64>>())
                .saturating_add(sets.iter().map(|s| s.len().saturating_mul(16)).sum::<usize>()),
            Self::SumU64 { sums, seen } => {
                sums.capacity().saturating_mul(8).saturating_add(seen.capacity())
            }
            Self::SumF64 { sums, seen } => {
                sums.capacity().saturating_mul(8).saturating_add(seen.capacity())
            }
            Self::SumU64Distinct(sets) | Self::SumF64Distinct(sets) => sets
                .capacity()
                .saturating_mul(std::mem::size_of::<HashSet<u64>>())
                .saturating_add(sets.iter().map(|s| s.len().saturating_mul(16)).sum::<usize>()),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => int_sums
                .capacity()
                .saturating_mul(16)
                .saturating_add(float_sums.capacity().saturating_mul(8))
                .saturating_add(counts.capacity().saturating_mul(8)),
            Self::Min(e) | Self::Max(e) => e.estimated_memory_bytes(),
        }
    }

    fn append_partial_arrays(self, out: &mut Vec<ArrayRef>) {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(v), None)));
            }
            Self::CountDistinct(sets) | Self::AvgDistinct(sets) => {
                let mut b = BinaryViewBuilder::with_capacity(sets.len());
                let mut buf = Vec::new();
                for set in sets {
                    buf.clear();
                    buf.extend_from_slice(&(set.len() as u32).to_le_bytes());
                    for OrdValue(v) in set {
                        encode_tagged_value(&v, &mut buf);
                    }
                    b.append_value(&buf);
                }
                out.push(Arc::new(b.finish()));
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
            Self::SumI64Distinct(sets) => {
                let mut b = BinaryViewBuilder::with_capacity(sets.len());
                let mut buf = Vec::new();
                for set in sets {
                    buf.clear();
                    buf.extend_from_slice(&(set.len() as u32).to_le_bytes());
                    for v in set {
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    b.append_value(&buf);
                }
                out.push(Arc::new(b.finish()));
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(sums), nulls)));
            }
            Self::SumU64Distinct(sets) | Self::SumF64Distinct(sets) => {
                let mut b = BinaryViewBuilder::with_capacity(sets.len());
                let mut buf = Vec::new();
                for set in sets {
                    buf.clear();
                    buf.extend_from_slice(&(set.len() as u32).to_le_bytes());
                    for v in set {
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    b.append_value(&buf);
                }
                out.push(Arc::new(b.finish()));
            }
            Self::SumF64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(Float64Array::new(ScalarBuffer::from(sums), nulls)));
            }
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
                out.push(Arc::new(Float64Array::new(
                    ScalarBuffer::from(float_sums),
                    None,
                )));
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
            Self::CountDistinct(sets) | Self::AvgDistinct(sets) => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                *col_cursor += 1;
                for (i, &gid) in gids.iter().enumerate() {
                    let mut cur = a.value(i);
                    let cnt = read_u32(&mut cur)? as usize;
                    for _ in 0..cnt {
                        let v = decode_tagged_value(&mut cur)?;
                        sets[gid].insert(OrdValue(v));
                    }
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
            Self::SumI64Distinct(sets) => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                *col_cursor += 1;
                for (i, &gid) in gids.iter().enumerate() {
                    let mut cur = a.value(i);
                    let cnt = read_u32(&mut cur)? as usize;
                    for _ in 0..cnt {
                        sets[gid].insert(read_i64(&mut cur)?);
                    }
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
            Self::SumU64Distinct(sets) | Self::SumF64Distinct(sets) => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                *col_cursor += 1;
                for (i, &gid) in gids.iter().enumerate() {
                    let mut cur = a.value(i);
                    let cnt = read_u32(&mut cur)? as usize;
                    for _ in 0..cnt {
                        sets[gid].insert(read_u64(&mut cur)?);
                    }
                }
            }
            Self::SumF64 { sums, seen } => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                *col_cursor += 1;
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] += vals[i];
                    seen[gid] = true;
                }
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
                let f = batch
                    .column(*col_cursor + 2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let c = batch
                    .column(*col_cursor + 3)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 4;
                let hi_v = hi.values();
                let lo_v = lo.values();
                let f_v = f.values();
                let c_v = c.values();
                for (i, &gid) in gids.iter().enumerate() {
                    let isum = ((hi_v[i] as i128) << 64) | (lo_v[i] as i128);
                    int_sums[gid] += isum;
                    float_sums[gid] += f_v[i];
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
    key_map: HashMap<Vec<u8>, usize>,
    key_bytes_order: Vec<Vec<u8>>,
    group_cols: Vec<GroupKeyCol>,
    accs: Vec<ColAggAcc>,
    num_groups: usize,
}

impl HashAggTable {
    fn new(group_types: &[DataType], aggs: &[VecAggSpec]) -> Self {
        Self {
            key_map: HashMap::new(),
            key_bytes_order: Vec::new(),
            group_cols: group_types.iter().map(|&dt| GroupKeyCol::new(dt)).collect(),
            accs: aggs.iter().map(ColAggAcc::new).collect(),
            num_groups: 0,
        }
    }

    fn estimated_memory_bytes(&self) -> usize {
        let key_bytes: usize = self
            .key_bytes_order
            .iter()
            .map(|k| k.capacity().saturating_add(48))
            .sum();
        let map_bytes = self.key_map.capacity().saturating_mul(48);
        let group_bytes: usize = self
            .group_cols
            .iter()
            .map(GroupKeyCol::estimated_memory_bytes)
            .sum();
        let acc_bytes: usize = self
            .accs
            .iter()
            .map(ColAggAcc::estimated_memory_bytes)
            .sum();
        key_bytes
            .saturating_add(map_bytes)
            .saturating_add(group_bytes)
            .saturating_add(acc_bytes)
    }

    fn ensure_ungrouped_slot(&mut self) {
        if self.num_groups == 0 {
            self.key_map.insert(Vec::new(), 0);
            self.key_bytes_order.push(Vec::new());
            for acc in &mut self.accs {
                acc.push_empty_group();
            }
            self.num_groups = 1;
        }
    }

    fn into_partial_batch(self, partial_schema: &SchemaRef) -> Result<(ExecBatch, Vec<Vec<u8>>)> {
        let HashAggTable {
            key_map,
            key_bytes_order,
            group_cols,
            accs,
            num_groups,
        } = self;
        drop(key_map);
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
        Ok((ExecBatch::new(rb), key_bytes_order))
    }

    fn merge_partial_batch(
        &mut self,
        batch: &RecordBatch,
        group_types: &[DataType],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let g = group_types.len();
        let gids: Vec<usize> = if g == 0 {
            self.ensure_ungrouped_slot();
            vec![0usize; n]
        } else {
            let mut row_keys = vec![Vec::with_capacity(g * 10); n];
            let mut readers = Vec::with_capacity(g);
            for col_idx in 0..g {
                let col = batch.column(col_idx);
                encode_sort_key_column(col.as_ref(), true, false, &mut row_keys)?;
                readers.push(ColumnReader::from_array(col.as_ref())?);
            }
            let mut gids = Vec::with_capacity(n);
            for (row_idx, key) in row_keys.into_iter().enumerate() {
                if row_idx & 1023 == 0 && ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let gid = if let Some(&existing) = self.key_map.get(&key) {
                    existing
                } else {
                    let gid = self.num_groups;
                    self.num_groups += 1;
                    self.key_map.insert(key.clone(), gid);
                    self.key_bytes_order.push(key);
                    for (dst_col, reader) in self.group_cols.iter_mut().zip(&readers) {
                        dst_col.push_value(reader.get(row_idx))?;
                    }
                    for acc in &mut self.accs {
                        acc.push_empty_group();
                    }
                    gid
                };
                gids.push(gid);
            }
            gids
        };
        let mut col_cursor = g;
        for acc in &mut self.accs {
            acc.merge_partial_columns(batch, &mut col_cursor, &gids)?;
        }
        Ok(())
    }

    fn finalize_to_spool(
        self,
        output_schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if self.num_groups == 0 {
            return Ok(());
        }
        let HashAggTable {
            key_map,
            key_bytes_order,
            group_cols,
            accs,
            num_groups,
        } = self;
        drop(key_map);
        drop(key_bytes_order);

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

        let chunk = ctx.target_batch_size();
        let mut offset = 0usize;
        while offset < full_batch.num_rows() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (full_batch.num_rows() - offset).min(chunk);
            output.push_batch_checked(ExecBatch::new(full_batch.slice(offset, len)), ctx)?;
            offset += len;
        }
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
            key_map,
            key_bytes_order,
            mut group_cols,
            mut accs,
            num_groups,
        } = other;
        drop(key_map);
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(0, src_acc, 0)?;
            }
            return Ok(());
        }
        debug_assert_eq!(key_bytes_order.len(), num_groups);
        for (src_gid, key) in key_bytes_order.into_iter().enumerate() {
            if src_gid & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let dst_gid = if let Some(&gid) = self.key_map.get(&key) {
                gid
            } else {
                let gid = self.num_groups;
                self.num_groups += 1;
                self.key_map.insert(key.clone(), gid);
                self.key_bytes_order.push(key);
                for (dst_col, src_col) in self.group_cols.iter_mut().zip(group_cols.iter_mut()) {
                    dst_col.push_from(src_col, src_gid);
                }
                for acc in &mut self.accs {
                    acc.push_empty_group();
                }
                gid
            };
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(dst_gid, src_acc, src_gid)?;
            }
        }
        Ok(())
    }
}

fn agg_local_flush_threshold(ctx: &ExecContext<'_>) -> usize {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let workers = ctx.worker_threads().max(1);
    (trigger / workers.saturating_mul(2)).max(32 * 1024)
}

fn ungrouped_distinct_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "val",
        DataType::VarBytes.to_arrow_type(),
        false,
    )]))
}

pub struct HashAggLocal {
    table: HashAggTable,
    reservation: MemoryReservation,
}

/// Vectorized `HashAggregate` pipeline breaker with radix-partitioned partial-aggregate spill,
/// writing its finalized output into a [`SpoolBuffer`].
pub struct HashAggregateSink {
    group_by: Vec<VecExpr>,
    group_types: Vec<DataType>,
    aggs: Vec<VecAggSpec>,
    output_schema: SchemaRef,
    partial_schema: SchemaRef,
    hasher: PartitionHasher,
    spilled: AtomicBool,
    partitioner: Mutex<Option<RadixPartitionWriter>>,
    /// Dedicated spill path for ungrouped single-`DISTINCT` aggregates (e.g. `COUNT(DISTINCT x)`).
    ungrouped_distinct_spilled: AtomicBool,
    ungrouped_distinct_part: Mutex<Option<RadixPartitionWriter>>,
    global: Mutex<(HashAggTable, Option<MemoryReservation>)>,
    output: Arc<SpoolBuffer>,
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
        Self {
            group_by,
            group_types,
            aggs,
            output_schema,
            partial_schema,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            ungrouped_distinct_spilled: AtomicBool::new(false),
            ungrouped_distinct_part: Mutex::new(None),
            global: Mutex::new((global, None)),
            output,
        }
    }

    fn is_ungrouped_single_distinct(&self) -> bool {
        self.group_by.is_empty() && self.aggs.len() == 1 && self.aggs[0].distinct
    }

    fn spill_table_to_partitioner(
        &self,
        table: HashAggTable,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if table.num_groups == 0 {
            return Ok(());
        }
        let (partial_batch, keys) = table.into_partial_batch(&self.partial_schema)?;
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
        });
        let p_count = pw.num_partitions();
        let part_ids: Vec<u16> = keys
            .iter()
            .map(|k| self.hasher.partition_of(k, p_count) as u16)
            .collect();
        pw.write_batch_by_partitions(&partial_batch, &part_ids, ctx.stats)?;
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }

    fn spill_ungrouped_distinct_table(
        &self,
        table: &mut HashAggTable,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if table.num_groups == 0 || table.accs.is_empty() {
            return Ok(());
        }
        let mut encoded_items: Vec<Vec<u8>> = Vec::new();
        match &mut table.accs[0] {
            ColAggAcc::CountDistinct(sets) | ColAggAcc::AvgDistinct(sets) => {
                if let Some(set) = sets.get_mut(0) {
                    encoded_items.reserve(set.len());
                    for OrdValue(v) in set.drain() {
                        let mut b = Vec::new();
                        encode_tagged_value(&v, &mut b);
                        encoded_items.push(b);
                    }
                }
            }
            ColAggAcc::SumI64Distinct(sets) => {
                if let Some(set) = sets.get_mut(0) {
                    encoded_items.reserve(set.len());
                    for v in set.drain() {
                        encoded_items.push(v.to_le_bytes().to_vec());
                    }
                }
            }
            ColAggAcc::SumU64Distinct(sets) | ColAggAcc::SumF64Distinct(sets) => {
                if let Some(set) = sets.get_mut(0) {
                    encoded_items.reserve(set.len());
                    for v in set.drain() {
                        encoded_items.push(v.to_le_bytes().to_vec());
                    }
                }
            }
            _ => return Ok(()),
        }
        if encoded_items.is_empty() {
            return Ok(());
        }
        let schema = ungrouped_distinct_schema();
        let mut bb = BinaryViewBuilder::with_capacity(encoded_items.len());
        for item in &encoded_items {
            bb.append_value(item);
        }
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(bb.finish())])?;
        let eb = ExecBatch::new(rb);
        let mut guard = self.ungrouped_distinct_part.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let pw = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&schema),
                false,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_agg_udist_part"),
                budget / 2,
            )
        });
        let p_count = pw.num_partitions();
        let part_ids: Vec<u16> = encoded_items
            .iter()
            .map(|k| self.hasher.partition_of(k, p_count) as u16)
            .collect();
        pw.write_batch_by_partitions(&eb, &part_ids, ctx.stats)?;
        self.ungrouped_distinct_spilled
            .store(true, AtomicOrdering::Release);
        Ok(())
    }

    fn finalize_ungrouped_distinct_spilled(
        &self,
        mut global: HashAggTable,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.spill_ungrouped_distinct_table(&mut global, ctx)?;
        drop(global);
        let pw = self.ungrouped_distinct_part.lock().unwrap().take();
        let parts = match pw {
            Some(w) => w.finish(ctx.stats)?,
            None => Vec::new(),
        };

        let mut total_count: i64 = 0;
        let mut total_sum_i128: i128 = 0;
        let mut total_sum_u64: u64 = 0;
        let mut total_sum_f64: f64 = 0.0;
        let mut any_seen = false;
        let mut avg_int_sum: i128 = 0;
        let mut avg_float_sum: f64 = 0.0;
        let mut avg_count: u64 = 0;

        let mut stack: Vec<(u32, Arc<RunFileReader>)> = parts
            .into_iter()
            .flatten()
            .rev()
            .map(|r| (0, r))
            .collect();
        let schema = ungrouped_distinct_schema();
        let trigger = ctx.memory_manager().spill_trigger_bytes();

        while let Some((depth, reader)) = stack.pop() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            let mut res = ctx.reserve_memory("hash_agg_udist_read");
            let mut overflowed = false;
            let mut next_block = 0usize;

            while next_block < reader.block_count() {
                let (eb, _) = reader.read_block(next_block)?;
                next_block += 1;
                let arr = eb
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                for i in 0..eb.num_rows() {
                    let item = arr.value(i);
                    if !seen.contains(item) {
                        let delta = item.len().saturating_add(48);
                        seen.insert(item.to_vec());
                        if (res.try_grow(delta).is_err() || res.reserved() >= trigger / 2)
                            && depth < MAX_AGG_SPILL_DEPTH
                            && seen.len() > 1
                        {
                            overflowed = true;
                            break;
                        }
                    }
                }
                if overflowed {
                    break;
                }
            }

            if overflowed {
                let sub_hasher = self.hasher.next_depth(depth + 1);
                let sub_p = choose_partition_count(trigger);
                let mut sub_pw = RadixPartitionWriter::new(
                    Arc::clone(&schema),
                    false,
                    sub_p,
                    ctx.query_id(),
                    Arc::clone(ctx.spill_manager()),
                    ctx.reserve_memory("hash_agg_udist_sub"),
                    trigger / 2,
                );
                // Re-partition already deduplicated items plus all unread blocks (starting at
                // `next_block - 1` so items after the break point are included without loss).
                let items: Vec<Vec<u8>> = seen.drain().collect();
                drop(seen);
                res.release_all();
                let mut bb = BinaryViewBuilder::with_capacity(items.len());
                let mut pids = Vec::with_capacity(items.len());
                for it in &items {
                    bb.append_value(it);
                    pids.push(sub_hasher.partition_of(it, sub_pw.num_partitions()) as u16);
                }
                let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(bb.finish())])?;
                sub_pw.write_batch_by_partitions(&ExecBatch::new(rb), &pids, ctx.stats)?;
                drop(items);
                for b_idx in (next_block - 1)..reader.block_count() {
                    let (eb, _) = reader.read_block(b_idx)?;
                    let arr = eb
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .unwrap();
                    let pids: Vec<u16> = (0..eb.num_rows())
                        .map(|i| sub_hasher.partition_of(arr.value(i), sub_pw.num_partitions()) as u16)
                        .collect();
                    sub_pw.write_batch_by_partitions(&eb, &pids, ctx.stats)?;
                }
                drop(reader);
                let children = sub_pw.finish(ctx.stats)?;
                for ch in children.into_iter().flatten().rev() {
                    stack.push((depth + 1, ch));
                }
                continue;
            }

            // Reduce this partition's unique values.
            match (self.aggs[0].kind, self.aggs[0].output_type) {
                (AggKind::Count, _) => {
                    total_count = total_count
                        .checked_add(seen.len() as i64)
                        .ok_or_else(|| Error::SqlExec("COUNT(DISTINCT) overflow".into()))?;
                }
                (AggKind::Sum, DataType::Int64) => {
                    for b in &seen {
                        let v = i64::from_le_bytes(b.as_slice().try_into().unwrap());
                        total_sum_i128 = total_sum_i128
                            .checked_add(i128::from(v))
                            .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                        any_seen = true;
                    }
                }
                (AggKind::Sum, DataType::UInt64) => {
                    for b in &seen {
                        let v = u64::from_le_bytes(b.as_slice().try_into().unwrap());
                        total_sum_u64 = total_sum_u64
                            .checked_add(v)
                            .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                        any_seen = true;
                    }
                }
                (AggKind::Sum, DataType::Float64) => {
                    for b in &seen {
                        let bits = u64::from_le_bytes(b.as_slice().try_into().unwrap());
                        total_sum_f64 += f64::from_bits(bits);
                        any_seen = true;
                    }
                }
                (AggKind::Avg, _) => {
                    for b in &seen {
                        let mut cur = b.as_slice();
                        match decode_tagged_value(&mut cur)? {
                            Value::Int32(x) => avg_int_sum += i128::from(x),
                            Value::Int64(x) => avg_int_sum += i128::from(x),
                            Value::UInt64(x) => avg_int_sum += i128::from(x),
                            v => {
                                let Value::Float64(f) = coerce_value(v, DataType::Float64)? else {
                                    unreachable!()
                                };
                                avg_float_sum += f;
                            }
                        }
                        avg_count += 1;
                    }
                }
                _ => {}
            }
            drop(seen);
            drop(res);
            drop(reader);
        }

        let col: ArrayRef = match (self.aggs[0].kind, self.aggs[0].output_type) {
            (AggKind::Count, _) => Arc::new(Int64Array::from(vec![total_count])),
            (AggKind::Sum, DataType::Int64) => {
                if any_seen {
                    let v = i64::try_from(total_sum_i128)
                        .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    Arc::new(Int64Array::from(vec![Some(v)]))
                } else {
                    Arc::new(Int64Array::from(vec![None]))
                }
            }
            (AggKind::Sum, DataType::UInt64) => {
                Arc::new(UInt64Array::from(vec![any_seen.then_some(total_sum_u64)]))
            }
            (AggKind::Sum, DataType::Float64) => {
                Arc::new(Float64Array::from(vec![any_seen.then_some(total_sum_f64)]))
            }
            (AggKind::Avg, _) => {
                let v = (avg_count > 0)
                    .then(|| (avg_int_sum as f64 + avg_float_sum) / (avg_count as f64));
                Arc::new(Float64Array::from(vec![v]))
            }
            _ => unreachable!(),
        };
        let rb = RecordBatch::try_new(Arc::clone(&self.output_schema), vec![col])?;
        self.output.push_batch_checked(ExecBatch::new(rb), ctx)?;
        self.output.seal_checked(ctx)?;
        Ok(())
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

impl PipelineSink for HashAggregateSink {
    type LocalState = HashAggLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_config()?;
        Ok(HashAggLocal {
            table: HashAggTable::new(&self.group_types, &self.aggs),
            reservation: ctx.reserve_memory("hash_agg_local"),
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
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }

        let gids: Vec<usize> = if self.group_by.is_empty() {
            local.table.ensure_ungrouped_slot();
            vec![0usize; n]
        } else {
            let mut key_cols = Vec::with_capacity(self.group_by.len());
            let mut row_keys = vec![Vec::with_capacity(self.group_by.len() * 10); n];
            for (expr, &dt) in self.group_by.iter().zip(self.group_types.iter()) {
                let cv = expr.eval(&batch.batch, ctx.params)?;
                let arr = cv.into_array(n, dt)?;
                encode_sort_key_column(arr.as_ref(), true, false, &mut row_keys)?;
                key_cols.push(arr);
            }
            let key_readers = key_cols
                .iter()
                .map(|column| ColumnReader::from_array(column.as_ref()))
                .collect::<Result<Vec<_>>>()?;
            let mut gids = Vec::with_capacity(n);
            for (row_idx, key) in row_keys.into_iter().enumerate() {
                let gid = if let Some(&existing) = local.table.key_map.get(&key) {
                    existing
                } else {
                    let gid = local.table.num_groups;
                    local.table.num_groups += 1;
                    local.table.key_map.insert(key.clone(), gid);
                    local.table.key_bytes_order.push(key);
                    for (column, reader) in local.table.group_cols.iter_mut().zip(&key_readers) {
                        column.push_value(reader.get(row_idx))?;
                    }
                    for acc in &mut local.table.accs {
                        acc.push_empty_group();
                    }
                    gid
                };
                gids.push(gid);
            }
            gids
        };

        for (spec, acc) in self.aggs.iter().zip(local.table.accs.iter_mut()) {
            let arg_val = match &spec.arg {
                Some(expr) => Some(expr.eval(&batch.batch, ctx.params)?),
                None => None,
            };
            acc.update_batch(arg_val, &gids, n)?;
        }

        // Check memory pressure and flush partial aggregates to radix partitions if needed.
        let est = local.table.estimated_memory_bytes();
        let flush_thresh = agg_local_flush_threshold(ctx);
        let over_budget = match local.reservation.resize(est) {
            Ok(MemoryPressure::Ok) => est >= flush_thresh,
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget {
            if !self.group_by.is_empty() && local.table.num_groups > 0 {
                let drained = std::mem::replace(
                    &mut local.table,
                    HashAggTable::new(&self.group_types, &self.aggs),
                );
                local.reservation.release_all();
                self.spill_table_to_partitioner(drained, ctx)?;
            } else if self.is_ungrouped_single_distinct() {
                local.reservation.release_all();
                self.spill_ungrouped_distinct_table(&mut local.table, ctx)?;
            } else if local.reservation.resize(est).is_err() {
                return Err(Error::MemoryLimitExceeded {
                    requested: est,
                    limit: ctx.memory_manager().limit_bytes(),
                });
            }
        }

        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        if ctx.is_cancelled() {
            let mut g = self.global.lock().unwrap();
            g.0 = HashAggTable::new(&self.group_types, &self.aggs);
            g.1.take();
            return Err(Error::Cancelled);
        }
        if self.ungrouped_distinct_spilled.load(AtomicOrdering::Acquire) {
            local.reservation.release_all();
            self.spill_ungrouped_distinct_table(&mut local.table, ctx)?;
            return Ok(());
        }
        if !self.group_by.is_empty() && self.spilled.load(AtomicOrdering::Acquire) {
            local.reservation.release_all();
            self.spill_table_to_partitioner(local.table, ctx)?;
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
        local.reservation.release_all();

        let est = global_guard.0.estimated_memory_bytes();
        let res = global_guard
            .1
            .get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
        let over_budget = match res.resize(est) {
            Ok(MemoryPressure::Ok) => est >= ctx.memory_manager().spill_trigger_bytes() / 2,
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget {
            if !self.group_by.is_empty() && global_guard.0.num_groups > 0 {
                let drained = std::mem::replace(
                    &mut global_guard.0,
                    HashAggTable::new(&self.group_types, &self.aggs),
                );
                if let Some(r) = global_guard.1.as_mut() {
                    r.release_all();
                }
                drop(global_guard);
                self.spill_table_to_partitioner(drained, ctx)?;
            } else if self.is_ungrouped_single_distinct() {
                if let Some(r) = global_guard.1.as_mut() {
                    r.release_all();
                }
                let mut tbl = std::mem::replace(
                    &mut global_guard.0,
                    HashAggTable::new(&self.group_types, &self.aggs),
                );
                drop(global_guard);
                self.spill_ungrouped_distinct_table(&mut tbl, ctx)?;
            }
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        let (mut global, global_res) = {
            let mut guard = self.global.lock().unwrap();
            std::mem::replace(
                &mut *guard,
                (HashAggTable::new(&self.group_types, &self.aggs), None),
            )
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.ungrouped_distinct_spilled.load(AtomicOrdering::Acquire) {
            drop(global_res);
            return self.finalize_ungrouped_distinct_spilled(global, ctx);
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            drop(global_res);
            if global.num_groups > 0 {
                self.spill_table_to_partitioner(global, ctx)?;
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let trigger = ctx.memory_manager().spill_trigger_bytes();
            let mut stack: Vec<(u32, Arc<RunFileReader>)> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (0, r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let mut table = HashAggTable::new(&self.group_types, &self.aggs);
                let mut res = ctx.reserve_memory("hash_agg_part_merge");
                let mut overflowed = false;
                let mut next_block = 0usize;

                while next_block < reader.block_count() {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let (eb, _) = reader.read_block(next_block)?;
                    next_block += 1;
                    table.merge_partial_batch(&eb.batch, &self.group_types, ctx)?;
                    let est = table.estimated_memory_bytes();
                    let need_split = match res.resize(est) {
                        Ok(MemoryPressure::Ok) => est >= trigger / 2,
                        Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
                    };
                    if need_split
                        && depth < MAX_AGG_SPILL_DEPTH
                        && table.num_groups > 1
                        && next_block < reader.block_count()
                    {
                        overflowed = true;
                        break;
                    }
                }

                if overflowed {
                    let sub_hasher = self.hasher.next_depth(depth + 1);
                    let sub_p = choose_partition_count(trigger);
                    let mut sub_pw = RadixPartitionWriter::new(
                        Arc::clone(&self.partial_schema),
                        false,
                        sub_p,
                        ctx.query_id(),
                        Arc::clone(ctx.spill_manager()),
                        ctx.reserve_memory("hash_agg_sub_part"),
                        trigger / 2,
                    );
                    let p_count = sub_pw.num_partitions();
                    // Re-partition accumulated groups.
                    let (partial_batch, keys) = table.into_partial_batch(&self.partial_schema)?;
                    res.release_all();
                    let pids: Vec<u16> = keys
                        .iter()
                        .map(|k| sub_hasher.partition_of(k, p_count) as u16)
                        .collect();
                    sub_pw.write_batch_by_partitions(&partial_batch, &pids, ctx.stats)?;
                    drop(partial_batch);
                    drop(keys);

                    // Re-partition unread blocks from `reader`.
                    let g = self.group_types.len();
                    for b_idx in next_block..reader.block_count() {
                        let (eb, _) = reader.read_block(b_idx)?;
                        let mut row_keys = vec![Vec::with_capacity(g * 10); eb.num_rows()];
                        for col_idx in 0..g {
                            encode_sort_key_column(
                                eb.batch.column(col_idx).as_ref(),
                                true,
                                false,
                                &mut row_keys,
                            )?;
                        }
                        let pids: Vec<u16> = row_keys
                            .iter()
                            .map(|k| sub_hasher.partition_of(k, p_count) as u16)
                            .collect();
                        sub_pw.write_batch_by_partitions(&eb, &pids, ctx.stats)?;
                    }
                    drop(reader);
                    let children = sub_pw.finish(ctx.stats)?;
                    for ch in children.into_iter().flatten().rev() {
                        stack.push((depth + 1, ch));
                    }
                    continue;
                }

                drop(reader);
                table.finalize_to_spool(&self.output_schema, &self.output, ctx)?;
                drop(res);
            }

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
        global.finalize_to_spool(&self.output_schema, &self.output, ctx)?;
        drop(global_res);
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

// =========================================================================
// Unified Z-Set DistinctSink (Covers both SELECT DISTINCT and EXCEPT)
// =========================================================================

pub struct DistinctLocal {
    /// Key bytes -> `(net_weight, stored_row_index)`.
    map: HashMap<Vec<u8>, (i128, usize)>,
    order: Vec<Vec<u8>>,
    kept_batches: Vec<RecordBatch>,
    stored_rows: usize,
    kept_bytes: usize,
    reservation: Option<MemoryReservation>,
}

impl Default for DistinctLocal {
    fn default() -> Self {
        Self::new(None)
    }
}

impl DistinctLocal {
    fn new(reservation: Option<MemoryReservation>) -> Self {
        Self {
            map: HashMap::new(),
            order: Vec::new(),
            kept_batches: Vec::new(),
            stored_rows: 0,
            kept_bytes: 0,
            reservation,
        }
    }

    fn estimated_memory_bytes(&self) -> usize {
        let map_bytes = self.map.capacity().saturating_mul(56);
        let key_bytes: usize = self
            .order
            .iter()
            .map(|k| k.capacity().saturating_add(32))
            .sum();
        self.kept_bytes
            .saturating_add(map_bytes)
            .saturating_add(key_bytes)
    }

    fn consume_batch(&mut self, schema: &SchemaRef, batch: ExecBatch) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        checked_row_count_u32(n, "distinct consume")?;
        let row_keys = encode_row_key_columns(&batch.batch)?;
        let weights = batch.weights_slice();
        let mut new_indices: Vec<u32> = Vec::new();

        for (i, key) in row_keys.into_iter().enumerate() {
            let w = i128::from(weights.map_or(1i64, |ws| ws[i]));
            if w == 0 {
                continue;
            }
            if let Some((net_w, _)) = self.map.get_mut(&key) {
                *net_w = net_w
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
            } else {
                let stored_idx = self.stored_rows;
                let next_stored = self.stored_rows.checked_add(1).ok_or_else(|| {
                    Error::SqlExec("distinct consume: stored row count overflow".into())
                })?;
                checked_row_count_u32(next_stored, "distinct consume stored rows")?;
                let row_u32 = checked_row_count_u32(i, "distinct consume row")?;
                self.stored_rows = next_stored;
                self.map.insert(key.clone(), (w, stored_idx));
                self.order.push(key);
                new_indices.push(row_u32);
            }
        }

        if !new_indices.is_empty() {
            let unique_rb = if schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(schema), new_indices.len())?
            } else if new_indices.len() == n {
                compact_sparse_byte_view_record_batch(batch.batch)?
            } else {
                let idx_arr = UInt32Array::from(new_indices);
                compact_sparse_byte_view_record_batch(take::take_record_batch(
                    &batch.batch,
                    &idx_arr,
                )?)?
            };
            self.kept_bytes = self
                .kept_bytes
                .saturating_add(record_batch_memory_bytes(&unique_rb));
            self.kept_batches.push(unique_rb);
        }
        Ok(())
    }

    fn drain_to_weighted_batches(
        self,
        schema: &SchemaRef,
    ) -> Result<Option<(ExecBatch, Vec<Vec<u8>>)>> {
        let DistinctLocal {
            map,
            order,
            kept_batches,
            ..
        } = self;
        if order.is_empty() {
            return Ok(None);
        }
        let full_rb = concat_record_batches(schema, &kept_batches)?;
        drop(kept_batches);
        let mut row_indices: Vec<u32> = Vec::new();
        let mut out_weights: Vec<i64> = Vec::new();
        let mut out_keys: Vec<Vec<u8>> = Vec::new();
        for key in order {
            let Some(&(mut net_w, stored_idx)) = map.get(&key) else {
                continue;
            };
            if net_w == 0 {
                continue;
            }
            let idx_u32 = checked_row_count_u32(stored_idx, "distinct spill row")?;
            // Split rare `|net_w| > i64::MAX` into exact `i64` chunks so i128 never truncates.
            while net_w != 0 {
                let piece: i64 = if net_w > i128::from(i64::MAX) {
                    i64::MAX
                } else if net_w < i128::from(i64::MIN) {
                    i64::MIN
                } else {
                    net_w as i64
                };
                net_w -= i128::from(piece);
                row_indices.push(idx_u32);
                out_weights.push(piece);
                out_keys.push(key.clone());
            }
        }
        if row_indices.is_empty() {
            return Ok(None);
        }
        let rb = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), row_indices.len())?
        } else {
            let idx_arr = UInt32Array::from(row_indices);
            compact_sparse_byte_view_record_batch(take::take_record_batch(&full_rb, &idx_arr)?)?
        };
        let eb = ExecBatch::with_weights(rb, Int64Array::from(out_weights))?;
        Ok(Some((eb, out_keys)))
    }

    fn emit_positive_to_spool(
        self,
        schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let DistinctLocal {
            map,
            order,
            kept_batches,
            ..
        } = self;
        let mut surviving: Vec<u32> = Vec::new();
        for (idx, key) in order.iter().enumerate() {
            if idx & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if let Some(&(net_w, stored_idx)) = map.get(key)
                && net_w > 0
            {
                surviving.push(checked_row_count_u32(
                    stored_idx,
                    "distinct finalize stored row",
                )?);
            }
        }
        drop(order);
        drop(map);
        if surviving.is_empty() {
            return Ok(());
        }
        let full_rb = concat_record_batches(schema, &kept_batches)?;
        drop(kept_batches);
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let chunk = ctx.target_batch_size();
        for slice in surviving.chunks(chunk) {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let rb = if schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(schema), slice.len())?
            } else {
                let idx_arr = UInt32Array::from(slice.to_vec());
                compact_sparse_byte_view_record_batch(take::take_record_batch(&full_rb, &idx_arr)?)?
            };
            output.push_batch_checked(ExecBatch::new(rb), ctx)?;
        }
        Ok(())
    }
}

/// Unified Z-set `Distinct` pipeline breaker with radix-partitioned Z-set spill:
/// - Unweighted inputs (`weights = None`) contribute `+1` per row (`SELECT DISTINCT`).
/// - Weighted inputs (`weights = Some(w)`, e.g., from `NegateOp`) contribute `w[i]` (`EXCEPT`).
/// - Emits every unique row whose consolidated net weight is `> 0` once into `output`.
pub struct DistinctSink {
    schema: SchemaRef,
    hasher: PartitionHasher,
    spilled: AtomicBool,
    partitioner: Mutex<Option<RadixPartitionWriter>>,
    global: Mutex<DistinctLocal>,
    output: Arc<SpoolBuffer>,
}

impl DistinctSink {
    pub fn new(schema: SchemaRef, output: Arc<SpoolBuffer>) -> Self {
        Self {
            schema,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            global: Mutex::new(DistinctLocal::new(None)),
            output,
        }
    }

    fn spill_local_to_partitioner(
        &self,
        local: DistinctLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let Some((weighted_batch, keys)) = local.drain_to_weighted_batches(&self.schema)? else {
            return Ok(());
        };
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
        });
        let p_count = pw.num_partitions();
        let part_ids: Vec<u16> = keys
            .iter()
            .map(|k| self.hasher.partition_of(k, p_count) as u16)
            .collect();
        pw.write_batch_by_partitions(&weighted_batch, &part_ids, ctx.stats)?;
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }
}

impl PipelineSink for DistinctSink {
    type LocalState = DistinctLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(DistinctLocal::new(Some(
            ctx.reserve_memory("distinct_local"),
        )))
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
        local.consume_batch(&self.schema, batch)?;

        let est = local.estimated_memory_bytes();
        let flush_thresh = agg_local_flush_threshold(ctx);
        let over_budget = match local.reservation.as_mut() {
            Some(res) => match res.resize(est) {
                Ok(MemoryPressure::Ok) => est >= flush_thresh,
                Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
            },
            None => false,
        };
        if over_budget && !local.order.is_empty() {
            let drained = std::mem::replace(
                local,
                DistinctLocal::new(Some(ctx.reserve_memory("distinct_local"))),
            );
            self.spill_local_to_partitioner(drained, ctx)?;
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            *self.global.lock().unwrap() = DistinctLocal::new(None);
            return Err(Error::Cancelled);
        }
        if local.order.is_empty() {
            return Ok(());
        }
        if self.spilled.load(AtomicOrdering::Acquire) {
            return self.spill_local_to_partitioner(local, ctx);
        }

        let DistinctLocal {
            map: local_map,
            order: local_order,
            kept_batches: local_kept_batches,
            ..
        } = local;
        let local_rb = concat_record_batches(&self.schema, &local_kept_batches)?;
        drop(local_kept_batches);
        checked_row_count_u32(local_rb.num_rows(), "distinct combine")?;

        let mut global = self.global.lock().unwrap();
        if ctx.is_cancelled() {
            *global = DistinctLocal::new(None);
            return Err(Error::Cancelled);
        }
        let mut new_indices: Vec<u32> = Vec::new();

        for (idx, key) in local_order.into_iter().enumerate() {
            if idx & 1023 == 0 && ctx.is_cancelled() {
                *global = DistinctLocal::new(None);
                return Err(Error::Cancelled);
            }
            let (w, local_row) = local_map[&key];
            if w == 0 {
                continue;
            }
            if let Some((net_w, _)) = global.map.get_mut(&key) {
                *net_w = net_w
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
            } else {
                let stored_idx = global.stored_rows;
                let next_stored = global.stored_rows.checked_add(1).ok_or_else(|| {
                    Error::SqlExec("distinct combine: stored row count overflow".into())
                })?;
                checked_row_count_u32(next_stored, "distinct combine stored rows")?;
                let local_row_u32 = checked_row_count_u32(local_row, "distinct combine local row")?;
                global.stored_rows = next_stored;
                global.map.insert(key.clone(), (w, stored_idx));
                global.order.push(key);
                new_indices.push(local_row_u32);
            }
        }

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
                *global = DistinctLocal::new(None);
                return Err(Error::Cancelled);
            }
            global.kept_bytes = global
                .kept_bytes
                .saturating_add(record_batch_memory_bytes(&unique_rb));
            global.kept_batches.push(unique_rb);
        }

        let est = global.estimated_memory_bytes();
        let res = global
            .reservation
            .get_or_insert_with(|| ctx.reserve_memory("distinct_global"));
        let over_budget = match res.resize(est) {
            Ok(MemoryPressure::Ok) => est >= ctx.memory_manager().spill_trigger_bytes() / 2,
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget && !global.order.is_empty() {
            let drained = std::mem::replace(&mut *global, DistinctLocal::new(None));
            drop(global);
            self.spill_local_to_partitioner(drained, ctx)?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let global = {
            let mut guard = self.global.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            if !global.order.is_empty() {
                self.spill_local_to_partitioner(global, ctx)?;
            } else {
                drop(global);
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let trigger = ctx.memory_manager().spill_trigger_bytes();
            let mut stack: Vec<(u32, Arc<RunFileReader>)> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (0, r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let mut part_tbl =
                    DistinctLocal::new(Some(ctx.reserve_memory("distinct_part_merge")));
                let mut overflowed = false;
                let mut next_block = 0usize;

                while next_block < reader.block_count() {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let (eb, _) = reader.read_block(next_block)?;
                    next_block += 1;
                    part_tbl.consume_batch(&self.schema, eb)?;
                    let est = part_tbl.estimated_memory_bytes();
                    let need_split = match part_tbl.reservation.as_mut() {
                        Some(res) => match res.resize(est) {
                            Ok(MemoryPressure::Ok) => est >= trigger / 2,
                            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
                        },
                        None => false,
                    };
                    if need_split
                        && depth < MAX_AGG_SPILL_DEPTH
                        && part_tbl.order.len() > 1
                        && next_block < reader.block_count()
                    {
                        overflowed = true;
                        break;
                    }
                }

                if overflowed {
                    let sub_hasher = self.hasher.next_depth(depth + 1);
                    let sub_p = choose_partition_count(trigger);
                    let mut sub_pw = RadixPartitionWriter::new(
                        Arc::clone(&self.schema),
                        true,
                        sub_p,
                        ctx.query_id(),
                        Arc::clone(ctx.spill_manager()),
                        ctx.reserve_memory("distinct_sub_part"),
                        trigger / 2,
                    );
                    let p_count = sub_pw.num_partitions();
                    if let Some((wb, keys)) = part_tbl.drain_to_weighted_batches(&self.schema)? {
                        let pids: Vec<u16> = keys
                            .iter()
                            .map(|k| sub_hasher.partition_of(k, p_count) as u16)
                            .collect();
                        sub_pw.write_batch_by_partitions(&wb, &pids, ctx.stats)?;
                    }
                    for b_idx in next_block..reader.block_count() {
                        let (eb, _) = reader.read_block(b_idx)?;
                        let row_keys = encode_row_key_columns(&eb.batch)?;
                        let pids: Vec<u16> = row_keys
                            .iter()
                            .map(|k| sub_hasher.partition_of(k, p_count) as u16)
                            .collect();
                        sub_pw.write_batch_by_partitions(&eb, &pids, ctx.stats)?;
                    }
                    drop(reader);
                    let children = sub_pw.finish(ctx.stats)?;
                    for ch in children.into_iter().flatten().rev() {
                        stack.push((depth + 1, ch));
                    }
                    continue;
                }

                drop(reader);
                part_tbl.emit_positive_to_spool(&self.schema, &self.output, ctx)?;
            }

            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Pure in-memory fast path.
        global.emit_positive_to_spool(&self.schema, &self.output, ctx)?;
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

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::{NegateOp, SpoolSource};
    use crate::exec::pipeline::{Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BoundExpr;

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
            assert!(sink.global.lock().unwrap().order.is_empty());

            // Positive batch combined, then cancelled before finalize: must NOT emit partial rows.
            let mut local_pos = sink.init_local(&live_ctx).unwrap();
            sink.consume(pos.clone(), &mut local_pos, &live_ctx)
                .unwrap();
            sink.combine(local_pos, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(sink.global.lock().unwrap().order.is_empty());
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

        // 1. HashAggregateSink: multi-local combine (exercising CountDistinct drain,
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
            assert!(global.0.key_map.is_empty());
            assert!(global.0.key_bytes_order.is_empty());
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
                assert_eq!(global.map.len(), 3);
                assert!(!global.kept_batches.is_empty());
            }

            sink.finalize(&ctx).unwrap();

            let global = sink.global.lock().unwrap();
            assert!(global.map.is_empty());
            assert!(global.order.is_empty());
            assert!(global.kept_batches.is_empty());
            assert_eq!(global.stored_rows, 0);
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

        let expected_c_sum_f = -1e16_f64 + 1.0 + 1e16_f64;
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
