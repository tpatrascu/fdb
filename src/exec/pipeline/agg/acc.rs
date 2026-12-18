use super::*;

pub(super) enum GroupKeyCol {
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
    pub(super) fn new(dt: DataType) -> Self {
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
    pub(super) fn push_value(&mut self, v: Value) -> Result<usize> {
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
    pub(super) fn push_from(&mut self, src: &mut GroupKeyCol, src_gid: usize) -> usize {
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

    pub(super) fn arrow_array_range(&self, start: usize, end: usize) -> ArrayRef {
        range_option_array!(self, start, end)
    }

    pub(super) fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        range_payload_bytes!(self, start, end)
    }

    pub(super) fn into_arrow_array(self) -> ArrayRef {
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
pub(super) enum ExtremeCol {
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

    pub(super) fn update_from_array(&mut self, arr: &dyn Array, gids: &[usize], is_min: bool) {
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

    pub(super) fn arrow_array_range(&self, start: usize, end: usize) -> ArrayRef {
        range_option_array!(self, start, end)
    }

    pub(super) fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        range_payload_bytes!(self, start, end)
    }

    pub(super) fn into_arrow_array(self) -> ArrayRef {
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
pub(super) enum ColAggAcc {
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

pub(super) fn distinct_ordered_key_bytes(group_bytes: usize, columns: usize) -> usize {
    group_bytes
        .saturating_mul(2)
        .saturating_add(columns.saturating_mul(10))
}

pub(super) fn ordered_view_bytes(value: &[u8]) -> usize {
    value
        .len()
        .saturating_add(value.iter().filter(|&&byte| byte == 0).count())
        .saturating_add(3)
}

pub(super) fn partial_materialization_bytes(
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
    pub(super) fn new(spec: &VecAggSpec) -> Self {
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

    pub(super) fn push_empty_group(&mut self) {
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

    pub(super) fn add_distinct_argument(&mut self, gid: usize, value: Value) -> Result<()> {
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
    pub(super) fn update_ungrouped(
        &mut self,
        arg: &Option<ColumnarValue>,
        n_rows: usize,
    ) -> Result<bool> {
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

    pub(super) fn update_batch(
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

    pub(super) fn merge_group(
        &mut self,
        dst_gid: usize,
        src: &mut ColAggAcc,
        src_gid: usize,
    ) -> Result<()> {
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

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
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

pub(super) fn build_seen_nulls(seen: &[bool]) -> Option<NullBuffer> {
    if seen.iter().all(|&s| s) {
        return None;
    }
    let mut b = BooleanBufferBuilder::new(seen.len());
    for &s in seen {
        b.append(s);
    }
    Some(NullBuffer::new(b.finish()))
}
