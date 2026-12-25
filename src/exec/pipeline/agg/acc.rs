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
    List(DataType, Vec<Option<Value>>),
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
            dt @ DataType::List { .. } => Self::List(dt, Vec::new()),
        }
    }

    /// Append `v`. Returns the heap bytes it keeps.
    pub(super) fn push_value(&mut self, v: Value) -> Result<usize> {
        let payload = crate::types::value_heap_bytes(&v);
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
            (Self::List(_, vec), Value::Null) => vec.push(None),
            (Self::List(dt, vec), val @ Value::List { .. })
                if crate::sql::types::value_data_type(&val) == Some(*dt) =>
            {
                vec.push(Some(val));
            }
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
            Self::List(dt, _) => *dt,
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
            (Self::List(_, d), Self::List(_, s)) => {
                let val = s[src_gid].take();
                let payload = val.as_ref().map_or(0, crate::types::value_heap_bytes);
                d.push(val);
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
            Self::List(dt, v) => {
                let vals: Vec<Value> = v
                    .into_iter()
                    .map(|opt| opt.unwrap_or(Value::Null))
                    .collect();
                crate::exec::batch::values_to_arrow_array(&vals, dt)
                    .expect("validated List group keys")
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
    List(DataType, Vec<Option<Value>>),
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
            dt @ DataType::List { .. } => Self::List(dt, Vec::new()),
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
            Self::List(dt, _) => *dt,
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
            Self::List(_, v) => v.push(None),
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
            Self::List(_, _) => return false,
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
            Self::List(_, vec) => {
                let reader =
                    crate::sql::types::ColumnReader::from_array(arr).expect("validated List array");
                for (i, &gid) in gids.iter().enumerate() {
                    if arr.is_null(i) {
                        continue;
                    }
                    let v = reader.get(i);
                    let slot = &mut vec[gid];
                    if slot.as_ref().is_none_or(|cur| {
                        crate::sql::expr::sql_compare(&v, cur).ok().flatten() == Some(want)
                    }) {
                        *slot = Some(v);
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
            (Self::List(_, d), Self::List(_, s)) => {
                if let Some(v) = s[src_gid].take()
                    && d[dst_gid].as_ref().is_none_or(|cur| {
                        crate::sql::expr::sql_compare(&v, cur).ok().flatten() == Some(want)
                    })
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
            Self::List(dt, v) => {
                let vals: Vec<Value> = v
                    .into_iter()
                    .map(|opt| opt.unwrap_or(Value::Null))
                    .collect();
                crate::exec::batch::values_to_arrow_array(&vals, dt)
                    .expect("validated List extreme values")
            }
        }
    }

    pub(super) fn replay_payload_bytes(&self) -> usize {
        match self {
            Self::VarChar(values) => values.iter().flatten().fold(0usize, |total, value| {
                total.saturating_add(value.capacity())
            }),
            Self::VarBytes(values) => values.iter().flatten().fold(0usize, |total, value| {
                total.saturating_add(value.capacity())
            }),
            Self::List(_, values) => values.iter().flatten().fold(0usize, |total, value| {
                total.saturating_add(crate::types::value_heap_bytes(value))
            }),
            _ => 0,
        }
    }

    /// Compare non-null `arr[row]` against `self[gid]` using SQL total order.
    /// Returns `None` if `self[gid]` is currently empty (`None`).
    fn compare_arr_to_slot(&self, arr: &dyn Array, row: usize, gid: usize) -> Option<Ordering> {
        match self {
            Self::Bool(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(&cur))
            }
            Self::Int32(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(&cur))
            }
            Self::Int64(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(&cur))
            }
            Self::UInt64(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(&cur))
            }
            Self::Timestamp(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(&cur))
            }
            Self::Float32(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .value(row);
                Some(v.total_cmp(&cur))
            }
            Self::Float64(vec) => {
                let cur = vec[gid]?;
                let v = arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(row);
                Some(v.total_cmp(&cur))
            }
            Self::VarChar(vec) => {
                let cur = vec[gid].as_deref()?;
                let v = arr
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(cur))
            }
            Self::VarBytes(vec) => {
                let cur = vec[gid].as_deref()?;
                let v = arr
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap()
                    .value(row);
                Some(v.cmp(cur))
            }
            Self::List(_, vec) => {
                let cur = vec[gid].as_ref()?;
                let v = crate::exec::batch::extract_value_at(arr, row).ok()?;
                crate::sql::expr::sql_compare(&v, cur).ok().flatten()
            }
        }
    }

    /// Deterministic ARG_MIN/ARG_MAX tie-break: non-NULL beats NULL; smaller value in SQL total
    /// order beats larger value.
    fn beats_tie_from_array(&self, arr: &dyn Array, row: usize, gid: usize) -> bool {
        if arr.is_null(row) {
            return false;
        }
        match self.compare_arr_to_slot(arr, row, gid) {
            None => true,
            Some(Ordering::Less) => true,
            Some(_) => false,
        }
    }

    /// Set `self[gid]` to `arr[row]` (or `None` if `arr.is_null(row)`).
    fn set_from_array(&mut self, arr: &dyn Array, row: usize, gid: usize) {
        let is_null = arr.is_null(row);
        match self {
            Self::Bool(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::Int32(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::Int64(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::UInt64(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<UInt64Array>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::Timestamp(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::Float32(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::Float64(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(row)
                });
            }
            Self::VarChar(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap()
                        .value(row)
                        .to_string()
                });
            }
            Self::VarBytes(vec) => {
                vec[gid] = (!is_null).then(|| {
                    arr.as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .unwrap()
                        .value(row)
                        .to_vec()
                });
            }
            Self::List(_, vec) => {
                vec[gid] = (!is_null)
                    .then(|| crate::exec::batch::extract_value_at(arr, row).expect("List row"));
            }
        }
    }

    /// Compare `src[src_gid]` against `self[dst_gid]`:
    /// - `None`: `src[src_gid]` is empty (`None`)
    /// - `Some(None)`: `src[src_gid]` is `Some` and `self[dst_gid]` is `None`
    /// - `Some(Some(ord))`: both are `Some`, `ord = src.cmp_total(dst)`
    fn compare_slots(
        &self,
        dst_gid: usize,
        src: &ExtremeCol,
        src_gid: usize,
    ) -> Option<Option<Ordering>> {
        match (self, src) {
            (Self::Bool(d), Self::Bool(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.cmp(&dv)))
            }
            (Self::Int32(d), Self::Int32(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.cmp(&dv)))
            }
            (Self::Int64(d), Self::Int64(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.cmp(&dv)))
            }
            (Self::UInt64(d), Self::UInt64(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.cmp(&dv)))
            }
            (Self::Timestamp(d), Self::Timestamp(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.cmp(&dv)))
            }
            (Self::Float32(d), Self::Float32(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.total_cmp(&dv)))
            }
            (Self::Float64(d), Self::Float64(s)) => {
                let sv = s[src_gid]?;
                Some(d[dst_gid].map(|dv| sv.total_cmp(&dv)))
            }
            (Self::VarChar(d), Self::VarChar(s)) => {
                let sv = s[src_gid].as_deref()?;
                Some(d[dst_gid].as_deref().map(|dv| sv.cmp(dv)))
            }
            (Self::VarBytes(d), Self::VarBytes(s)) => {
                let sv = s[src_gid].as_deref()?;
                Some(d[dst_gid].as_deref().map(|dv| sv.cmp(dv)))
            }
            (Self::List(_, d), Self::List(_, s)) => {
                let sv = s[src_gid].as_ref()?;
                Some(
                    d[dst_gid]
                        .as_ref()
                        .map(|dv| crate::sql::expr::sql_compare(sv, dv).unwrap().unwrap()),
                )
            }
            _ => unreachable!("mismatched ExtremeCol types"),
        }
    }

    fn beats_tie_slots(&self, dst_gid: usize, src: &ExtremeCol, src_gid: usize) -> bool {
        match self.compare_slots(dst_gid, src, src_gid) {
            None => false,
            Some(None) => true,
            Some(Some(Ordering::Less)) => true,
            Some(Some(_)) => false,
        }
    }

    fn take_slot_from(&mut self, dst_gid: usize, src: &mut ExtremeCol, src_gid: usize) {
        match (self, src) {
            (Self::Bool(d), Self::Bool(s)) => d[dst_gid] = s[src_gid],
            (Self::Int32(d), Self::Int32(s)) => d[dst_gid] = s[src_gid],
            (Self::Int64(d), Self::Int64(s)) => d[dst_gid] = s[src_gid],
            (Self::UInt64(d), Self::UInt64(s)) => d[dst_gid] = s[src_gid],
            (Self::Timestamp(d), Self::Timestamp(s)) => d[dst_gid] = s[src_gid],
            (Self::Float32(d), Self::Float32(s)) => d[dst_gid] = s[src_gid],
            (Self::Float64(d), Self::Float64(s)) => d[dst_gid] = s[src_gid],
            (Self::VarChar(d), Self::VarChar(s)) => d[dst_gid] = s[src_gid].take(),
            (Self::VarBytes(d), Self::VarBytes(s)) => d[dst_gid] = s[src_gid].take(),
            (Self::List(_, d), Self::List(_, s)) => d[dst_gid] = s[src_gid].take(),
            _ => unreachable!("mismatched ExtremeCol types"),
        }
    }
}

/// Columnar SoA accumulator state for `ARG_MIN(arg, key)` / `ARG_MAX(arg, key)`.
///
/// Tracks `(best_key, best_arg)` per group. Empty groups have `keys[gid] == None`; rows with
/// `NULL` `key` are ignored; ties on `key` deterministically keep the smallest `arg` in SQL total
/// order with `NULL` last.
pub(super) struct ArgExtremeState {
    pub(super) keys: ExtremeCol,
    pub(super) args: ExtremeCol,
}

impl ArgExtremeState {
    fn new(arg_dt: DataType, key_dt: DataType) -> Self {
        Self {
            keys: ExtremeCol::new(key_dt),
            args: ExtremeCol::new(arg_dt),
        }
    }

    fn push_empty(&mut self) {
        self.keys.push_empty();
        self.args.push_empty();
    }

    pub(super) fn update_from_arrays(
        &mut self,
        arg_arr: &dyn Array,
        key_arr: &dyn Array,
        gids: &[usize],
        is_min: bool,
    ) {
        let want = if is_min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        for (row, &gid) in gids.iter().enumerate() {
            if key_arr.is_null(row) {
                continue;
            }
            match self.keys.compare_arr_to_slot(key_arr, row, gid) {
                None => {
                    self.keys.set_from_array(key_arr, row, gid);
                    self.args.set_from_array(arg_arr, row, gid);
                }
                Some(ord) if ord == want => {
                    self.keys.set_from_array(key_arr, row, gid);
                    self.args.set_from_array(arg_arr, row, gid);
                }
                Some(Ordering::Equal) => {
                    if self.args.beats_tie_from_array(arg_arr, row, gid) {
                        self.args.set_from_array(arg_arr, row, gid);
                    }
                }
                Some(_) => {}
            }
        }
    }

    fn merge_slot(
        &mut self,
        dst_gid: usize,
        src: &mut ArgExtremeState,
        src_gid: usize,
        is_min: bool,
    ) {
        let want = if is_min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        match self.keys.compare_slots(dst_gid, &src.keys, src_gid) {
            None => {}
            Some(None) => {
                self.keys.take_slot_from(dst_gid, &mut src.keys, src_gid);
                self.args.take_slot_from(dst_gid, &mut src.args, src_gid);
            }
            Some(Some(ord)) if ord == want => {
                self.keys.take_slot_from(dst_gid, &mut src.keys, src_gid);
                self.args.take_slot_from(dst_gid, &mut src.args, src_gid);
            }
            Some(Some(Ordering::Equal)) => {
                if self.args.beats_tie_slots(dst_gid, &src.args, src_gid) {
                    self.args.take_slot_from(dst_gid, &mut src.args, src_gid);
                }
            }
            Some(Some(_)) => {}
        }
    }
}

pub(super) struct ArrayAggEntry {
    pub(super) val: Value,
    pub(super) sort_key: Vec<u8>,
}

impl ArrayAggEntry {
    #[inline]
    pub(super) fn payload_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(crate::types::value_heap_bytes(&self.val))
            .saturating_add(self.sort_key.len())
    }
}

pub(super) struct ArrayAggState {
    pub(super) output_type: DataType,
    pub(super) elem_type: DataType,
    pub(super) distinct: bool,
    pub(super) order_specs: Vec<(bool, bool)>,
    pub(super) groups: Vec<Option<Vec<ArrayAggEntry>>>,
    pub(super) group_bytes: Vec<usize>,
    pub(super) total_bytes: usize,
}

impl ArrayAggState {
    fn new(spec: &VecAggSpec) -> Self {
        let elem_type = spec.output_type.element_type().unwrap_or(DataType::VarChar);
        let order_specs = spec
            .order_by
            .iter()
            .map(|o| (o.asc, o.nulls_first))
            .collect();
        Self {
            output_type: spec.output_type,
            elem_type,
            distinct: spec.distinct,
            order_specs,
            groups: Vec::new(),
            group_bytes: Vec::new(),
            total_bytes: 0,
        }
    }

    fn push_empty(&mut self) {
        self.groups.push(None);
        self.group_bytes.push(0);
    }

    #[inline]
    fn push_entry(&mut self, gid: usize, entry: ArrayAggEntry) -> Result<()> {
        let bytes = entry.payload_bytes();
        let vec = self.groups[gid].get_or_insert_with(Vec::new);
        if !self.distinct && vec.len() >= crate::types::MAX_ARRAY_ELEMENTS {
            return Err(Error::SqlExec(format!(
                "ARRAY_AGG element count exceeds maximum of {}",
                crate::types::MAX_ARRAY_ELEMENTS
            )));
        }
        vec.push(entry);
        self.group_bytes[gid] = self.group_bytes[gid].saturating_add(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        Ok(())
    }

    fn update_batch(
        &mut self,
        arg_cv: ColumnarValue,
        order_vals: &[ColumnarValue],
        gids: &[usize],
        n_rows: usize,
    ) -> Result<()> {
        let arr = arg_cv.into_array(n_rows, self.elem_type)?;
        let reader = ColumnReader::from_array(arr.as_ref())?;
        let has_order = !self.order_specs.is_empty();
        for (row, &gid) in gids.iter().enumerate() {
            let val = reader.get(row);
            let sort_key = if has_order {
                let mut buf = Vec::new();
                for (cv, &(asc, nulls_first)) in order_vals.iter().zip(&self.order_specs) {
                    let kv = cv.value_at(row)?;
                    encode_value_ordered(&kv, asc, nulls_first, &mut buf);
                }
                // Deterministic ENG-11 tie-breaker by value order (NULLs last).
                encode_value_ordered(&val, true, false, &mut buf);
                buf
            } else {
                Vec::new()
            };
            self.push_entry(gid, ArrayAggEntry { val, sort_key })?;
        }
        Ok(())
    }

    fn merge_slot(&mut self, dst_gid: usize, src: &mut Self, src_gid: usize) -> Result<()> {
        let Some(src_items) = src.groups[src_gid].take() else {
            return Ok(());
        };
        let moved_bytes = std::mem::take(&mut src.group_bytes[src_gid]);
        src.total_bytes = src.total_bytes.saturating_sub(moved_bytes);
        let dst = self.groups[dst_gid].get_or_insert_with(Vec::new);
        if !self.distinct
            && dst.len().saturating_add(src_items.len()) > crate::types::MAX_ARRAY_ELEMENTS
        {
            return Err(Error::SqlExec(format!(
                "ARRAY_AGG element count exceeds maximum of {}",
                crate::types::MAX_ARRAY_ELEMENTS
            )));
        }
        dst.extend(src_items);
        self.group_bytes[dst_gid] = self.group_bytes[dst_gid].saturating_add(moved_bytes);
        self.total_bytes = self.total_bytes.saturating_add(moved_bytes);
        Ok(())
    }

    pub(super) fn partial_array_range(&self, start: usize, end: usize) -> ArrayRef {
        let has_order = !self.order_specs.is_empty();
        let slice = &self.groups[start..end];
        let mut raw_buf = Vec::new();
        let mut spans: Vec<Option<(usize, usize)>> = Vec::with_capacity(slice.len());
        let mut non_inline_bytes = 0usize;
        for (offset, group) in slice.iter().enumerate() {
            let Some(entries) = group else {
                spans.push(None);
                continue;
            };
            let begin = raw_buf.len();
            let payload_b = self.group_bytes[start + offset] as u64;
            raw_buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            raw_buf.extend_from_slice(&payload_b.to_le_bytes());
            for entry in entries {
                if has_order {
                    raw_buf.extend_from_slice(&(entry.sort_key.len() as u32).to_le_bytes());
                    raw_buf.extend_from_slice(&entry.sort_key);
                }
                entry.val.encode(&mut raw_buf);
            }
            let len = raw_buf.len() - begin;
            if len > 12 {
                non_inline_bytes = non_inline_bytes.saturating_add(len);
            }
            spans.push(Some((begin, raw_buf.len())));
        }
        let block_size = non_inline_bytes.clamp(1, 64 * 1024 * 1024) as u32;
        let mut builder =
            BinaryViewBuilder::with_capacity(slice.len()).with_fixed_block_size(block_size);
        for span in spans {
            match span {
                None => builder.append_null(),
                Some((s, e)) => builder.append_value(&raw_buf[s..e]),
            }
        }
        Arc::new(builder.finish())
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        let has_order = !self.order_specs.is_empty();
        let bin = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if bin.is_null(row) {
                continue;
            }
            let mut input = bin.value(row);
            let count = read_u32(&mut input)? as usize;
            let _stored_bytes = read_slice(&mut input, 8)?;
            if !self.distinct && count > crate::types::MAX_ARRAY_ELEMENTS {
                return Err(Error::SqlExec(format!(
                    "ARRAY_AGG element count exceeds maximum of {}",
                    crate::types::MAX_ARRAY_ELEMENTS
                )));
            }
            let dst = self.groups[gid].get_or_insert_with(|| Vec::with_capacity(count));
            dst.reserve(count);
            for _ in 0..count {
                let sort_key = if has_order {
                    let klen = read_u32(&mut input)? as usize;
                    read_slice(&mut input, klen)?.to_vec()
                } else {
                    Vec::new()
                };
                let val = Value::decode(&mut input)?;
                self.push_entry(gid, ArrayAggEntry { val, sort_key })?;
            }
            if !input.is_empty() {
                return Err(Error::InvalidSchema(
                    "trailing bytes in ARRAY_AGG partial state".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        let (elem, depth) = self.output_type.list_parts().ok_or_else(|| {
            Error::InvalidSchema(format!(
                "ARRAY_AGG output type must be List, got {}",
                self.output_type.name()
            ))
        })?;
        let has_order = !self.order_specs.is_empty();
        let mut out_vals = Vec::with_capacity(self.groups.len());
        let mut key_buf = Vec::new();
        for group in self.groups {
            let Some(mut entries) = group else {
                out_vals.push(Value::Null);
                continue;
            };
            if has_order {
                entries.sort_by(|a, b| a.sort_key.cmp(&b.sort_key));
            }
            let values: Vec<Value> = if self.distinct {
                let mut seen = std::collections::HashSet::with_capacity(entries.len());
                let mut deduped = Vec::with_capacity(entries.len());
                for entry in entries {
                    key_buf.clear();
                    crate::exec::join_core::encode_join_key_value(
                        &entry.val,
                        true,
                        &mut key_buf,
                        false,
                    );
                    if seen.insert(key_buf.clone()) {
                        deduped.push(entry.val);
                    }
                }
                deduped
            } else {
                entries.into_iter().map(|e| e.val).collect()
            };
            crate::types::validate_list_element_count(&values)?;
            out_vals.push(Value::List {
                elem,
                depth,
                values,
            });
        }
        crate::exec::batch::values_to_arrow_array(&out_vals, self.output_type)
    }
}

pub(super) struct StringAggEntry {
    pub(super) val: String,
    pub(super) sep: String,
    pub(super) sort_key: Vec<u8>,
}

impl StringAggEntry {
    #[inline]
    pub(super) fn payload_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(self.val.len())
            .saturating_add(self.sep.len())
            .saturating_add(self.sort_key.len())
    }
}

pub(super) struct StringAggState {
    pub(super) distinct: bool,
    pub(super) order_specs: Vec<(bool, bool)>,
    pub(super) groups: Vec<Option<Vec<StringAggEntry>>>,
    pub(super) group_bytes: Vec<usize>,
    pub(super) total_bytes: usize,
}

impl StringAggState {
    fn new(spec: &VecAggSpec) -> Self {
        let order_specs = spec
            .order_by
            .iter()
            .map(|o| (o.asc, o.nulls_first))
            .collect();
        Self {
            distinct: spec.distinct,
            order_specs,
            groups: Vec::new(),
            group_bytes: Vec::new(),
            total_bytes: 0,
        }
    }

    fn push_empty(&mut self) {
        self.groups.push(None);
        self.group_bytes.push(0);
    }

    #[inline]
    fn push_entry(&mut self, gid: usize, entry: StringAggEntry) {
        let bytes = entry.payload_bytes();
        self.groups[gid].get_or_insert_with(Vec::new).push(entry);
        self.group_bytes[gid] = self.group_bytes[gid].saturating_add(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
    }

    fn update_batch(
        &mut self,
        val_cv: ColumnarValue,
        sep_cv: ColumnarValue,
        order_vals: &[ColumnarValue],
        gids: &[usize],
        n_rows: usize,
    ) -> Result<()> {
        let val_arr = val_cv.into_array(n_rows, DataType::VarChar)?;
        let sep_arr = sep_cv.into_array(n_rows, DataType::VarChar)?;
        let vals = val_arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        let seps = sep_arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        let has_order = !self.order_specs.is_empty();
        for (row, &gid) in gids.iter().enumerate() {
            if vals.is_null(row) || seps.is_null(row) {
                continue;
            }
            let val = vals.value(row).to_string();
            let sep = seps.value(row).to_string();
            let sort_key = if has_order {
                let mut buf = Vec::new();
                for (cv, &(asc, nulls_first)) in order_vals.iter().zip(&self.order_specs) {
                    let kv = cv.value_at(row)?;
                    encode_value_ordered(&kv, asc, nulls_first, &mut buf);
                }
                encode_value_ordered(&Value::VarChar(val.clone()), true, false, &mut buf);
                // Equal values with different separators must not depend on arrival order.
                encode_value_ordered(&Value::VarChar(sep.clone()), true, false, &mut buf);
                buf
            } else {
                Vec::new()
            };
            self.push_entry(gid, StringAggEntry { val, sep, sort_key });
        }
        Ok(())
    }

    fn merge_slot(&mut self, dst_gid: usize, src: &mut Self, src_gid: usize) {
        let Some(src_items) = src.groups[src_gid].take() else {
            return;
        };
        let moved_bytes = std::mem::take(&mut src.group_bytes[src_gid]);
        src.total_bytes = src.total_bytes.saturating_sub(moved_bytes);
        self.groups[dst_gid]
            .get_or_insert_with(Vec::new)
            .extend(src_items);
        self.group_bytes[dst_gid] = self.group_bytes[dst_gid].saturating_add(moved_bytes);
        self.total_bytes = self.total_bytes.saturating_add(moved_bytes);
    }

    pub(super) fn partial_array_range(&self, start: usize, end: usize) -> ArrayRef {
        let has_order = !self.order_specs.is_empty();
        let slice = &self.groups[start..end];
        let mut raw_buf = Vec::new();
        let mut spans: Vec<Option<(usize, usize)>> = Vec::with_capacity(slice.len());
        let mut non_inline_bytes = 0usize;
        for (offset, group) in slice.iter().enumerate() {
            let Some(entries) = group else {
                spans.push(None);
                continue;
            };
            let begin = raw_buf.len();
            let payload_b = self.group_bytes[start + offset] as u64;
            raw_buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            raw_buf.extend_from_slice(&payload_b.to_le_bytes());
            for entry in entries {
                if has_order {
                    raw_buf.extend_from_slice(&(entry.sort_key.len() as u32).to_le_bytes());
                    raw_buf.extend_from_slice(&entry.sort_key);
                }
                raw_buf.extend_from_slice(&(entry.val.len() as u32).to_le_bytes());
                raw_buf.extend_from_slice(entry.val.as_bytes());
                raw_buf.extend_from_slice(&(entry.sep.len() as u32).to_le_bytes());
                raw_buf.extend_from_slice(entry.sep.as_bytes());
            }
            let len = raw_buf.len() - begin;
            if len > 12 {
                non_inline_bytes = non_inline_bytes.saturating_add(len);
            }
            spans.push(Some((begin, raw_buf.len())));
        }
        let block_size = non_inline_bytes.clamp(1, 64 * 1024 * 1024) as u32;
        let mut builder =
            BinaryViewBuilder::with_capacity(slice.len()).with_fixed_block_size(block_size);
        for span in spans {
            match span {
                None => builder.append_null(),
                Some((s, e)) => builder.append_value(&raw_buf[s..e]),
            }
        }
        Arc::new(builder.finish())
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        let has_order = !self.order_specs.is_empty();
        let bin = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if bin.is_null(row) {
                continue;
            }
            let mut input = bin.value(row);
            let count = read_u32(&mut input)? as usize;
            let _stored_bytes = read_slice(&mut input, 8)?;
            self.groups[gid]
                .get_or_insert_with(|| Vec::with_capacity(count))
                .reserve(count);
            for _ in 0..count {
                let sort_key = if has_order {
                    let klen = read_u32(&mut input)? as usize;
                    read_slice(&mut input, klen)?.to_vec()
                } else {
                    Vec::new()
                };
                let vlen = read_u32(&mut input)? as usize;
                let vbytes = read_slice(&mut input, vlen)?;
                let val = std::str::from_utf8(vbytes)
                    .map_err(|_| {
                        Error::InvalidSchema("invalid UTF-8 in STRING_AGG partial".into())
                    })?
                    .to_string();
                let slen = read_u32(&mut input)? as usize;
                let sbytes = read_slice(&mut input, slen)?;
                let sep = std::str::from_utf8(sbytes)
                    .map_err(|_| {
                        Error::InvalidSchema("invalid UTF-8 in STRING_AGG separator".into())
                    })?
                    .to_string();
                self.push_entry(gid, StringAggEntry { val, sep, sort_key });
            }
            if !input.is_empty() {
                return Err(Error::InvalidSchema(
                    "trailing bytes in STRING_AGG partial state".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        let has_order = !self.order_specs.is_empty();
        let mut raw_buf = String::new();
        let mut spans: Vec<Option<(usize, usize)>> = Vec::with_capacity(self.groups.len());
        let mut non_inline_bytes = 0usize;
        for group in self.groups {
            let Some(mut entries) = group else {
                spans.push(None);
                continue;
            };
            if entries.is_empty() {
                spans.push(None);
                continue;
            }
            if has_order {
                entries.sort_by(|a, b| a.sort_key.cmp(&b.sort_key));
            }
            let begin = raw_buf.len();
            let mut first = true;
            let mut seen = self
                .distinct
                .then(|| std::collections::HashSet::with_capacity(entries.len()));
            for entry in entries {
                if let Some(ref mut set) = seen
                    && !set.insert(entry.val.clone())
                {
                    continue;
                }
                if !first {
                    raw_buf.push_str(&entry.sep);
                }
                raw_buf.push_str(&entry.val);
                first = false;
            }
            if first {
                spans.push(None);
            } else {
                let len = raw_buf.len() - begin;
                if len > 12 {
                    non_inline_bytes = non_inline_bytes.saturating_add(len);
                }
                spans.push(Some((begin, raw_buf.len())));
            }
        }
        let block_size = non_inline_bytes.clamp(1, 64 * 1024 * 1024) as u32;
        let mut builder =
            StringViewBuilder::with_capacity(spans.len()).with_fixed_block_size(block_size);
        for span in spans {
            match span {
                None => builder.append_null(),
                Some((s, e)) => builder.append_value(&raw_buf[s..e]),
            }
        }
        Ok(Arc::new(builder.finish()))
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
    ArgMin(ArgExtremeState),
    ArgMax(ArgExtremeState),
    ArrayAgg(ArrayAggState),
    StringAgg(StringAggState),
    Bits(bits::BitAggState),
    Variance(stat::VarianceState),
    Mode(stat::ModeState),
}

/// Bytes of exact sums that `spec` keeps for each group, however small its input is. The state of
/// other aggregates is close to the size of their input.
pub(super) fn group_state_bytes(spec: &VecAggSpec) -> usize {
    match spec.kind {
        AggKind::Sum if matches!(spec.output_type, DataType::Float64 | DataType::Float32) => {
            size_of::<ExactFloatSum>()
        }
        AggKind::Avg => size_of::<ExactFloatSum>(),
        AggKind::Variance { .. } => size_of::<stat::Moments>(),
        _ => 0,
    }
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
            AggKind::ArgMin => Self::ArgMin(ArgExtremeState::new(
                spec.output_type,
                spec.key_type.unwrap_or(DataType::VarChar),
            )),
            AggKind::ArgMax => Self::ArgMax(ArgExtremeState::new(
                spec.output_type,
                spec.key_type.unwrap_or(DataType::VarChar),
            )),
            AggKind::ArrayAgg => Self::ArrayAgg(ArrayAggState::new(spec)),
            AggKind::StringAgg => Self::StringAgg(StringAggState::new(spec)),
            AggKind::BitAnd | AggKind::BitOr | AggKind::BitXor => {
                Self::Bits(bits::BitAggState::new(spec.kind, spec.output_type))
            }
            AggKind::Variance { sample, sqrt } => {
                Self::Variance(stat::VarianceState::new(sample, sqrt))
            }
            AggKind::Mode => Self::Mode(stat::ModeState::new(spec)),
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
            Self::ArgMin(s) | Self::ArgMax(s) => s.push_empty(),
            Self::ArrayAgg(s) => s.push_empty(),
            Self::StringAgg(s) => s.push_empty(),
            Self::Bits(s) => s.push_empty(),
            Self::Variance(s) => s.groups.push(None),
            Self::Mode(s) => s.push_empty(),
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
            (Self::Bits(state), value) => state.add_value(gid, &value)?,
            (Self::Variance(state), Value::Float64(value)) => state.add(gid, value),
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
        args: &[ColumnarValue],
        n_rows: usize,
    ) -> Result<bool> {
        #[cfg(any(test, feature = "test-hooks"))]
        if crate::exec::profile::reference() {
            return Ok(false);
        }
        if let Self::CountStar(counts) = self {
            counts[0] += n_rows as i64;
            return Ok(true);
        }
        if matches!(
            self,
            Self::ArgMin(_)
                | Self::ArgMax(_)
                | Self::ArrayAgg(_)
                | Self::StringAgg(_)
                | Self::Bits(_)
                | Self::Variance(_)
                | Self::Mode(_)
        ) {
            return Ok(false);
        }
        let Some(ColumnarValue::Array(arr)) = args.first() else {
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
            Self::ArgMin(_)
            | Self::ArgMax(_)
            | Self::ArrayAgg(_)
            | Self::StringAgg(_)
            | Self::Bits(_)
            | Self::Variance(_)
            | Self::Mode(_) => {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn update_batch(
        &mut self,
        mut arg_vals: Vec<ColumnarValue>,
        order_vals: &[ColumnarValue],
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
                let cv = arg_vals
                    .pop()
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
                let arr = arg_vals
                    .pop()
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
                let arr = arg_vals
                    .pop()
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
                let arr = arg_vals
                    .pop()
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
                let cv = arg_vals
                    .pop()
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
                let arr = arg_vals
                    .pop()
                    .ok_or_else(|| Error::InvalidSchema("MIN requires an argument".into()))?
                    .into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, true);
            }
            Self::Max(ext) => {
                let dt = ext.data_type();
                let arr = arg_vals
                    .pop()
                    .ok_or_else(|| Error::InvalidSchema("MAX requires an argument".into()))?
                    .into_array(n_rows, dt)?;
                ext.update_from_array(arr.as_ref(), gids, false);
            }
            Self::ArgMin(state) => {
                if arg_vals.len() != 2 {
                    return Err(Error::InvalidSchema(
                        "ARG_MIN/ARG_MAX requires 2 arguments".into(),
                    ));
                }
                let key_val = arg_vals.pop().unwrap();
                let arg_val = arg_vals.pop().unwrap();
                let arg_arr = arg_val.into_array(n_rows, state.args.data_type())?;
                let key_arr = key_val.into_array(n_rows, state.keys.data_type())?;
                state.update_from_arrays(arg_arr.as_ref(), key_arr.as_ref(), gids, true);
            }
            Self::ArgMax(state) => {
                if arg_vals.len() != 2 {
                    return Err(Error::InvalidSchema(
                        "ARG_MIN/ARG_MAX requires 2 arguments".into(),
                    ));
                }
                let key_val = arg_vals.pop().unwrap();
                let arg_val = arg_vals.pop().unwrap();
                let arg_arr = arg_val.into_array(n_rows, state.args.data_type())?;
                let key_arr = key_val.into_array(n_rows, state.keys.data_type())?;
                state.update_from_arrays(arg_arr.as_ref(), key_arr.as_ref(), gids, false);
            }
            Self::ArrayAgg(state) => {
                let val_cv = arg_vals
                    .pop()
                    .ok_or_else(|| Error::InvalidSchema("ARRAY_AGG requires 1 argument".into()))?;
                state.update_batch(val_cv, order_vals, gids, n_rows)?;
            }
            Self::StringAgg(state) => {
                if arg_vals.len() != 2 {
                    return Err(Error::InvalidSchema(
                        "STRING_AGG requires 2 arguments".into(),
                    ));
                }
                let sep_cv = arg_vals.pop().unwrap();
                let val_cv = arg_vals.pop().unwrap();
                state.update_batch(val_cv, sep_cv, order_vals, gids, n_rows)?;
            }
            Self::Bits(state) => {
                let arr = arg_vals
                    .pop()
                    .ok_or_else(|| {
                        Error::InvalidSchema("bitwise aggregate requires an argument".into())
                    })?
                    .into_array(n_rows, state.output_type())?;
                if gids.is_empty() && n_rows > 0 {
                    return Err(Error::InvalidSchema(
                        "bitwise aggregate update without group ids".into(),
                    ));
                }
                state.update_from_array(arr.as_ref(), gids)?;
            }
            Self::Variance(state) => {
                let arr = arg_vals
                    .pop()
                    .ok_or_else(|| Error::InvalidSchema("VAR/STDDEV requires an argument".into()))?
                    .into_array(n_rows, DataType::Float64)?;
                let arr = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                state.update_from_array(arr, gids);
            }
            Self::Mode(state) => {
                let arr = arg_vals
                    .pop()
                    .ok_or_else(|| Error::InvalidSchema("MODE requires an argument".into()))?
                    .into_array(n_rows, state.output_type)?;
                state.update_from_array(arr.as_ref(), gids)?;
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
            (Self::ArgMin(d), Self::ArgMin(s)) => d.merge_slot(dst_gid, s, src_gid, true),
            (Self::ArgMax(d), Self::ArgMax(s)) => d.merge_slot(dst_gid, s, src_gid, false),
            (Self::ArrayAgg(d), Self::ArrayAgg(s)) => d.merge_slot(dst_gid, s, src_gid)?,
            (Self::StringAgg(d), Self::StringAgg(s)) => d.merge_slot(dst_gid, s, src_gid),
            (Self::Bits(d), Self::Bits(s)) => d.merge_slot(dst_gid, s, src_gid),
            (Self::Variance(d), Self::Variance(s)) => d.merge_slot(dst_gid, s, src_gid),
            (Self::Mode(d), Self::Mode(s)) => d.merge_slot(dst_gid, s, src_gid),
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
            Self::ArgMin(s) | Self::ArgMax(s) => Ok(s.args.into_arrow_array()),
            Self::ArrayAgg(s) => s.into_arrow_array(),
            Self::StringAgg(s) => s.into_arrow_array(),
            Self::Bits(s) => Ok(s.into_arrow_array()),
            Self::Variance(s) => s.into_arrow_array(),
            Self::Mode(s) => s.into_arrow_array(),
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
