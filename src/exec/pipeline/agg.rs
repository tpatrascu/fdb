//! Vectorized `HashAggregateSink` (columnar SoA accumulators, ungrouped fast path, parallel
//! thread-local pre-aggregation + `combine`) and unified Z-set `DistinctSink` (covering both
//! `SELECT DISTINCT` and `EXCEPT` via `ExecBatch.weights`).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::SchemaRef;
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, zero_col_record_batch};
use crate::exec::pipeline::join::concat_record_batches;
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{encode_row_key_columns, encode_sort_key_column, encode_value_ordered};
use crate::sql::binder::AggKind;
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, OrdValue, Value};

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

    fn get_value(&self, idx: usize) -> Value {
        match self {
            Self::Bool(v) => v[idx].map_or(Value::Null, Value::Bool),
            Self::Int32(v) => v[idx].map_or(Value::Null, Value::Int32),
            Self::Int64(v) => v[idx].map_or(Value::Null, Value::Int64),
            Self::UInt64(v) => v[idx].map_or(Value::Null, Value::UInt64),
            Self::Float32(v) => v[idx].map_or(Value::Null, Value::Float32),
            Self::Float64(v) => v[idx].map_or(Value::Null, Value::Float64),
            Self::Timestamp(v) => v[idx].map_or(Value::Null, Value::Timestamp),
            Self::VarChar(v) => v[idx].clone().map_or(Value::Null, Value::VarChar),
            Self::VarBytes(v) => v[idx].clone().map_or(Value::Null, Value::VarBytes),
        }
    }

    fn to_arrow_array(&self) -> ArrayRef {
        match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v.clone())),
            Self::Int32(v) => Arc::new(Int32Array::from(v.clone())),
            Self::Int64(v) => Arc::new(Int64Array::from(v.clone())),
            Self::UInt64(v) => Arc::new(UInt64Array::from(v.clone())),
            Self::Float32(v) => Arc::new(Float32Array::from(v.clone())),
            Self::Float64(v) => Arc::new(Float64Array::from(v.clone())),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v.clone())),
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

    fn merge_slot(&mut self, dst_gid: usize, src: &ExtremeCol, src_gid: usize, is_min: bool) {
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
                if let Some(ref v) = s[src_gid]
                    && d[dst_gid]
                        .as_deref()
                        .is_none_or(|cur| v.as_str().cmp(cur) == want)
                {
                    d[dst_gid] = Some(v.clone());
                }
            }
            (Self::VarBytes(d), Self::VarBytes(s)) => {
                if let Some(ref v) = s[src_gid]
                    && d[dst_gid]
                        .as_deref()
                        .is_none_or(|cur| v.as_slice().cmp(cur) == want)
                {
                    d[dst_gid] = Some(v.clone());
                }
            }
            _ => unreachable!("mismatched ExtremeCol types"),
        }
    }

    fn to_arrow_array(&self) -> ArrayRef {
        match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v.clone())),
            Self::Int32(v) => Arc::new(Int32Array::from(v.clone())),
            Self::Int64(v) => Arc::new(Int64Array::from(v.clone())),
            Self::UInt64(v) => Arc::new(UInt64Array::from(v.clone())),
            Self::Float32(v) => Arc::new(Float32Array::from(v.clone())),
            Self::Float64(v) => Arc::new(Float64Array::from(v.clone())),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v.clone())),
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
        sums: Vec<i64>,
        seen: Vec<bool>,
    },
    SumU64 {
        sums: Vec<u64>,
        seen: Vec<bool>,
    },
    SumF64 {
        sums: Vec<f64>,
        seen: Vec<bool>,
    },
    Avg {
        int_sums: Vec<i128>,
        float_sums: Vec<f64>,
        counts: Vec<u64>,
    },
    Min(ExtremeCol),
    Max(ExtremeCol),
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
            AggKind::Sum => match spec.output_type {
                DataType::Float64 | DataType::Float32 => Self::SumF64 {
                    sums: Vec::new(),
                    seen: Vec::new(),
                },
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
            Self::CountDistinct(v) => v.push(HashSet::new()),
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
                let cv = arg_val.unwrap();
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
                let cv = arg_val.unwrap();
                for (i, &gid) in gids.iter().enumerate() {
                    let v = cv.value_at(i)?;
                    if !matches!(v, Value::Null) {
                        sets[gid].insert(OrdValue(v));
                    }
                }
            }
            Self::SumI64 { sums, seen } => {
                let arr = arg_val.unwrap().into_array(n_rows, DataType::Int64)?;
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] = sums[gid]
                        .checked_add(vals[i])
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumU64 { sums, seen } => {
                let arr = arg_val.unwrap().into_array(n_rows, DataType::UInt64)?;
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
            Self::SumF64 { sums, seen } => {
                let arr = arg_val.unwrap().into_array(n_rows, DataType::Float64)?;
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
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let cv = arg_val.unwrap();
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
            Self::Min(ext) => {
                let dt = ext.data_type();
                let arr = arg_val.unwrap().into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, true);
            }
            Self::Max(ext) => {
                let dt = ext.data_type();
                let arr = arg_val.unwrap().into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, false);
            }
        }
        Ok(())
    }

    fn merge_group(&mut self, dst_gid: usize, src: &ColAggAcc, src_gid: usize) -> Result<()> {
        match (self, src) {
            (Self::CountStar(d), Self::CountStar(s)) | (Self::Count(d), Self::Count(s)) => {
                d[dst_gid] += s[src_gid];
            }
            (Self::CountDistinct(d), Self::CountDistinct(s)) => {
                for item in &s[src_gid] {
                    d[dst_gid].insert(item.clone());
                }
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

    fn to_arrow_array(&self) -> ArrayRef {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                Arc::new(Int64Array::new(ScalarBuffer::from(v.clone()), None))
            }
            Self::CountDistinct(sets) => {
                let vals: Vec<i64> = sets.iter().map(|s| s.len() as i64).collect();
                Arc::new(Int64Array::new(ScalarBuffer::from(vals), None))
            }
            Self::SumI64 { sums, seen } => {
                let nulls = build_seen_nulls(seen);
                Arc::new(Int64Array::new(ScalarBuffer::from(sums.clone()), nulls))
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(seen);
                Arc::new(UInt64Array::new(ScalarBuffer::from(sums.clone()), nulls))
            }
            Self::SumF64 { sums, seen } => {
                let nulls = build_seen_nulls(seen);
                Arc::new(Float64Array::new(ScalarBuffer::from(sums.clone()), nulls))
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let n = counts.len();
                let mut vals = Vec::with_capacity(n);
                let mut valid = BooleanBufferBuilder::new(n);
                let mut has_null = false;
                for i in 0..n {
                    if counts[i] == 0 {
                        vals.push(0.0);
                        valid.append(false);
                        has_null = true;
                    } else {
                        vals.push((int_sums[i] as f64 + float_sums[i]) / counts[i] as f64);
                        valid.append(true);
                    }
                }
                let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
                Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls))
            }
            Self::Min(e) | Self::Max(e) => e.to_arrow_array(),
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

    fn merge_from(&mut self, other: HashAggTable) -> Result<()> {
        if other.num_groups == 0 {
            return Ok(());
        }
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(other.accs.iter()) {
                dst_acc.merge_group(0, src_acc, 0)?;
            }
            return Ok(());
        }
        for src_gid in 0..other.num_groups {
            let key = &other.key_bytes_order[src_gid];
            let dst_gid = if let Some(&gid) = self.key_map.get(key) {
                gid
            } else {
                let gid = self.num_groups;
                self.num_groups += 1;
                self.key_map.insert(key.clone(), gid);
                self.key_bytes_order.push(key.clone());
                for (dst_col, src_col) in self.group_cols.iter_mut().zip(other.group_cols.iter()) {
                    dst_col.push_value(src_col.get_value(src_gid))?;
                }
                for acc in &mut self.accs {
                    acc.push_empty_group();
                }
                gid
            };
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(other.accs.iter()) {
                dst_acc.merge_group(dst_gid, src_acc, src_gid)?;
            }
        }
        Ok(())
    }
}

/// Vectorized `HashAggregate` pipeline breaker writing its finalized output into a [`SpoolBuffer`].
pub struct HashAggregateSink {
    group_by: Vec<VecExpr>,
    group_types: Vec<DataType>,
    aggs: Vec<VecAggSpec>,
    output_schema: SchemaRef,
    global: Mutex<HashAggTable>,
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
        Self {
            group_by,
            group_types,
            aggs,
            output_schema,
            global: Mutex::new(global),
            output,
        }
    }
}

impl PipelineSink for HashAggregateSink {
    type LocalState = HashAggTable;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(HashAggTable::new(&self.group_types, &self.aggs))
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }

        let gids: Vec<usize> = if self.group_by.is_empty() {
            local.ensure_ungrouped_slot();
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
                let gid = if let Some(&existing) = local.key_map.get(&key) {
                    existing
                } else {
                    let gid = local.num_groups;
                    local.num_groups += 1;
                    local.key_map.insert(key.clone(), gid);
                    local.key_bytes_order.push(key);
                    for (column, reader) in local.group_cols.iter_mut().zip(&key_readers) {
                        column.push_value(reader.get(row_idx))?;
                    }
                    for acc in &mut local.accs {
                        acc.push_empty_group();
                    }
                    gid
                };
                gids.push(gid);
            }
            gids
        };

        for (spec, acc) in self.aggs.iter().zip(local.accs.iter_mut()) {
            let arg_val = match &spec.arg {
                Some(expr) => Some(expr.eval(&batch.batch, ctx.params)?),
                None => None,
            };
            acc.update_batch(arg_val, &gids, n)?;
        }

        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        let mut global = self.global.lock().unwrap();
        global.merge_from(local)
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut global = self.global.lock().unwrap();
        // Ungrouped aggregate on empty input must still produce 1 row (e.g. COUNT(*) = 0).
        if self.group_by.is_empty() && global.num_groups == 0 {
            global.ensure_ungrouped_slot();
        }
        if global.num_groups == 0 {
            self.output.seal();
            return Ok(());
        }

        let full_batch = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), global.num_groups)?
        } else {
            let mut cols = Vec::with_capacity(global.group_cols.len() + global.accs.len());
            for gcol in &global.group_cols {
                cols.push(gcol.to_arrow_array());
            }
            for acc in &global.accs {
                cols.push(acc.to_arrow_array());
            }
            RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?
        };

        let chunk = ctx.target_batch_size();
        let mut out_batches = Vec::with_capacity(full_batch.num_rows().div_ceil(chunk));
        let mut offset = 0usize;
        while offset < full_batch.num_rows() {
            let len = (full_batch.num_rows() - offset).min(chunk);
            out_batches.push(ExecBatch::new(full_batch.slice(offset, len)));
            offset += len;
        }
        self.output.push_batches(out_batches);
        self.output.seal();
        Ok(())
    }
}

// =========================================================================
// Unified Z-Set DistinctSink (Covers both SELECT DISTINCT and EXCEPT)
// =========================================================================

pub struct DistinctLocal {
    /// Key bytes -> `(net_weight, stored_row_index)`.
    map: HashMap<Vec<u8>, (i64, usize)>,
    order: Vec<Vec<u8>>,
    kept_batches: Vec<RecordBatch>,
    stored_rows: usize,
}

impl DistinctLocal {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: Vec::new(),
            kept_batches: Vec::new(),
            stored_rows: 0,
        }
    }
}

/// Unified Z-set `Distinct` pipeline breaker:
/// - Unweighted inputs (`weights = None`) contribute `+1` per row (`SELECT DISTINCT`).
/// - Weighted inputs (`weights = Some(w)`, e.g., from `NegateOp`) contribute `w[i]` (`EXCEPT`).
/// - Emits every unique row whose consolidated net weight is `> 0` once into `output`.
pub struct DistinctSink {
    schema: SchemaRef,
    global: Mutex<DistinctLocal>,
    output: Arc<SpoolBuffer>,
}

impl DistinctSink {
    pub fn new(schema: SchemaRef, output: Arc<SpoolBuffer>) -> Self {
        Self {
            schema,
            global: Mutex::new(DistinctLocal::new()),
            output,
        }
    }
}

impl PipelineSink for DistinctSink {
    type LocalState = DistinctLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(DistinctLocal::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        let row_keys = encode_row_key_columns(&batch.batch)?;
        let weights = batch.weights_slice();
        let mut new_indices: Vec<u32> = Vec::new();

        for (i, key) in row_keys.into_iter().enumerate() {
            let w = weights.map_or(1i64, |ws| ws[i]);
            if w == 0 {
                continue;
            }
            if let Some((net_w, _)) = local.map.get_mut(&key) {
                *net_w = net_w
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
            } else {
                let stored_idx = local.stored_rows;
                local.stored_rows += 1;
                local.map.insert(key.clone(), (w, stored_idx));
                local.order.push(key);
                new_indices.push(i as u32);
            }
        }

        if !new_indices.is_empty() {
            let unique_rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), new_indices.len())?
            } else if new_indices.len() == n {
                batch.batch
            } else {
                let idx_arr = UInt32Array::from(new_indices);
                take::take_record_batch(&batch.batch, &idx_arr)?
            };
            local.kept_batches.push(unique_rb);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if local.order.is_empty() {
            return Ok(());
        }
        let local_rb = concat_record_batches(&self.schema, &local.kept_batches)?;
        let mut global = self.global.lock().unwrap();
        let mut new_indices: Vec<u32> = Vec::new();

        for key in local.order {
            let (w, local_row) = local.map[&key];
            if w == 0 {
                continue;
            }
            if let Some((net_w, _)) = global.map.get_mut(&key) {
                *net_w = net_w
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
            } else {
                let stored_idx = global.stored_rows;
                global.stored_rows += 1;
                global.map.insert(key.clone(), (w, stored_idx));
                global.order.push(key);
                new_indices.push(local_row as u32);
            }
        }

        if !new_indices.is_empty() {
            let unique_rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), new_indices.len())?
            } else if new_indices.len() == local_rb.num_rows() {
                local_rb
            } else {
                let idx_arr = UInt32Array::from(new_indices);
                take::take_record_batch(&local_rb, &idx_arr)?
            };
            global.kept_batches.push(unique_rb);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let global = self.global.lock().unwrap();
        let mut surviving: Vec<u32> = Vec::new();
        for key in &global.order {
            if let Some(&(net_w, stored_idx)) = global.map.get(key)
                && net_w > 0
            {
                surviving.push(stored_idx as u32);
            }
        }
        if surviving.is_empty() {
            self.output.seal();
            return Ok(());
        }

        let full_rb = concat_record_batches(&self.schema, &global.kept_batches)?;
        let chunk = ctx.target_batch_size();
        let mut out_batches = Vec::with_capacity(surviving.len().div_ceil(chunk));
        for slice in surviving.chunks(chunk) {
            let rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), slice.len())?
            } else {
                let idx_arr = UInt32Array::from(slice.to_vec());
                take::take_record_batch(&full_rb, &idx_arr)?
            };
            out_batches.push(ExecBatch::new(rb));
        }
        self.output.push_batches(out_batches);
        self.output.seal();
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
        ColumnarValue::Dynamic(vals) => {
            for (v, k) in vals.iter().zip(row_keys.iter_mut()) {
                encode_value_ordered(v, asc, nulls_first, k);
            }
            Ok(())
        }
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
        assert_eq!(rows[0][4], Value::Int64(5));
        // Group "a": cnt*=3, cnt_v=3, cnt_dist=2, sum=40, avg=40/3, min_f=-0.0, max_f=1.5
        assert_eq!(rows[1][0], Value::VarChar("a".into()));
        assert_eq!(rows[1][1], Value::Int64(3));
        assert_eq!(rows[1][2], Value::Int64(3));
        assert_eq!(rows[1][3], Value::Int64(2));
        assert_eq!(rows[1][4], Value::Int64(40));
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
}
