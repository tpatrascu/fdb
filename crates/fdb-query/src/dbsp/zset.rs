//! Algebraic `ZSet<K>`, `IndexedZSet<K, V>`, and Arrow-backed columnar `ArrowZSetBatch`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    UInt64Array,
    builder::{
        BinaryViewBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder,
        Int64Builder, StringViewBuilder, TimestampMicrosecondBuilder, UInt64Builder,
    },
};
use arrow_schema::DataType as ArrowDataType;
use arrow_select::filter;

use crate::error::{Error, Result};
use crate::exec::ColumnPredicate;
use crate::types::{DataType, OrdValue, RowTuple, TableSchema, Value, Weight};

/// Abelian group interface required by DBSP stream operators (`Delay`, `Integrate`, `Differentiate`).
pub trait AbelianGroup: Clone + PartialEq {
    fn zero() -> Self;
    fn is_zero(&self) -> bool;
    fn add_assign(&mut self, rhs: &Self);
    fn neg(&self) -> Self;

    fn add(&self, rhs: &Self) -> Self {
        let mut out = self.clone();
        out.add_assign(rhs);
        out
    }

    fn sub(&self, rhs: &Self) -> Self {
        self.add(&rhs.neg())
    }
}

/// Finite-support function `K -> i64` forming an Abelian group under pointwise addition.
/// Maintains the strict invariant that zero-weight entries are never stored.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ZSet<K: Ord + Clone> {
    entries: BTreeMap<K, Weight>,
}

impl<K: Ord + Clone> ZSet<K> {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn from_pairs(iter: impl IntoIterator<Item = (K, Weight)>) -> Self {
        let mut z = Self::new();
        for (k, w) in iter {
            z.insert(k, w);
        }
        z
    }

    /// Add `weight` to `key`, removing `key` automatically if the sum reaches `0`.
    pub fn insert(&mut self, key: K, weight: Weight) {
        if weight == 0 {
            return;
        }
        use std::collections::btree_map::Entry;
        match self.entries.entry(key) {
            Entry::Vacant(v) => {
                v.insert(weight);
            }
            Entry::Occupied(mut o) => {
                let new_w = *o.get() + weight;
                if new_w == 0 {
                    o.remove();
                } else {
                    *o.get_mut() = new_w;
                }
            }
        }
    }

    #[inline]
    pub fn weight(&self, key: &K) -> Weight {
        self.entries.get(key).copied().unwrap_or(0)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, Weight)> {
        self.entries.iter().map(|(k, &w)| (k, w))
    }

    pub fn total_weight(&self) -> Weight {
        self.entries.values().copied().sum()
    }

    pub fn scale(&self, factor: Weight) -> Self {
        if factor == 0 {
            return Self::new();
        }
        let mut out = Self::new();
        for (k, &w) in &self.entries {
            out.insert(k.clone(), w * factor);
        }
        out
    }

    /// DBSP `distinct` projection: maps every key with `weight > 0` to `1` and `<= 0` to `0`.
    pub fn distinct(&self) -> Self {
        let mut out = Self::new();
        for (k, &w) in &self.entries {
            if w > 0 {
                out.insert(k.clone(), 1);
            }
        }
        out
    }

    /// Linear selection operator $\sigma_P(Z)$.
    pub fn filter(&self, mut pred: impl FnMut(&K) -> bool) -> Self {
        let mut out = Self::new();
        for (k, &w) in &self.entries {
            if pred(k) {
                out.insert(k.clone(), w);
            }
        }
        out
    }

    /// Linear map / projection operator $\text{map}(f, Z)$ (automatically consolidates collisions).
    pub fn map<K2: Ord + Clone>(&self, mut f: impl FnMut(&K) -> K2) -> ZSet<K2> {
        let mut out = ZSet::new();
        for (k, &w) in &self.entries {
            out.insert(f(k), w);
        }
        out
    }

    /// Linear flat-map operator.
    pub fn flat_map<K2: Ord + Clone, I: IntoIterator<Item = (K2, Weight)>>(
        &self,
        mut f: impl FnMut(&K) -> I,
    ) -> ZSet<K2> {
        let mut out = ZSet::new();
        for (k, &w) in &self.entries {
            for (k2, w2) in f(k) {
                out.insert(k2, w * w2);
            }
        }
        out
    }

    /// Index a Z-set by a key extraction function `K -> GroupKey` for joins / group-bys.
    pub fn index_by<G: Ord + Clone>(&self, mut key_fn: impl FnMut(&K) -> G) -> IndexedZSet<G, K> {
        let mut idx = IndexedZSet::new();
        for (k, &w) in &self.entries {
            idx.insert(key_fn(k), k.clone(), w);
        }
        idx
    }
}

impl<K: Ord + Clone> AbelianGroup for ZSet<K> {
    fn zero() -> Self {
        Self::new()
    }

    fn is_zero(&self) -> bool {
        self.entries.is_empty()
    }

    fn add_assign(&mut self, rhs: &Self) {
        for (k, &w) in &rhs.entries {
            self.insert(k.clone(), w);
        }
    }

    fn neg(&self) -> Self {
        self.scale(-1)
    }
}

/// Key-indexed Z-set `K -> ZSet<V>` enabling O(|Δ|) DBSP joins and group-by aggregations.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexedZSet<K: Ord + Clone, V: Ord + Clone> {
    groups: BTreeMap<K, ZSet<V>>,
}

impl<K: Ord + Clone, V: Ord + Clone> IndexedZSet<K, V> {
    pub fn new() -> Self {
        Self {
            groups: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, key: K, val: V, weight: Weight) {
        if weight == 0 {
            return;
        }
        use std::collections::btree_map::Entry;
        match self.groups.entry(key) {
            Entry::Vacant(v) => {
                let mut z = ZSet::new();
                z.insert(val, weight);
                v.insert(z);
            }
            Entry::Occupied(mut o) => {
                o.get_mut().insert(val, weight);
                if o.get().is_empty() {
                    o.remove();
                }
            }
        }
    }

    pub fn get_group(&self, key: &K) -> Option<&ZSet<V>> {
        self.groups.get(key)
    }

    pub fn len_groups(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    pub fn iter_groups(&self) -> impl Iterator<Item = (&K, &ZSet<V>)> {
        self.groups.iter()
    }

    /// Bilinear equi-join on matching keys `K`: emits `(k, v1, v2)` with weight `w1 * w2`.
    pub fn equi_join<V2: Ord + Clone>(&self, other: &IndexedZSet<K, V2>) -> ZSet<(K, V, V2)> {
        let mut out = ZSet::new();
        // Iterate over the smaller side for O(min(|A|, |B|) log max(|A|, |B|)).
        if self.groups.len() <= other.groups.len() {
            for (k, left_z) in &self.groups {
                if let Some(right_z) = other.groups.get(k) {
                    for (v1, w1) in left_z.iter() {
                        for (v2, w2) in right_z.iter() {
                            out.insert((k.clone(), v1.clone(), v2.clone()), w1 * w2);
                        }
                    }
                }
            }
        } else {
            for (k, right_z) in &other.groups {
                if let Some(left_z) = self.groups.get(k) {
                    for (v1, w1) in left_z.iter() {
                        for (v2, w2) in right_z.iter() {
                            out.insert((k.clone(), v1.clone(), v2.clone()), w1 * w2);
                        }
                    }
                }
            }
        }
        out
    }
}

impl<K: Ord + Clone, V: Ord + Clone> AbelianGroup for IndexedZSet<K, V> {
    fn zero() -> Self {
        Self::new()
    }

    fn is_zero(&self) -> bool {
        self.groups.is_empty()
    }

    fn add_assign(&mut self, rhs: &Self) {
        for (k, z) in &rhs.groups {
            for (v, w) in z.iter() {
                self.insert(k.clone(), v.clone(), w);
            }
        }
    }

    fn neg(&self) -> Self {
        let mut out = Self::new();
        for (k, z) in &self.groups {
            let neg_z = z.neg();
            if !neg_z.is_empty() {
                out.groups.insert(k.clone(), neg_z);
            }
        }
        out
    }
}

/// Columnar Apache Arrow representation of a DBSP Z-set batch:
/// pairs a `RecordBatch` (typically zero-copy from PAX pages) with a parallel `Int64Array` of weights.
#[derive(Debug, Clone)]
pub struct ArrowZSetBatch {
    pub batch: RecordBatch,
    pub weights: Int64Array,
}

impl ArrowZSetBatch {
    pub fn new(batch: RecordBatch, weights: Int64Array) -> Result<Self> {
        if batch.num_rows() != weights.len() {
            return Err(Error::InvalidSchema(format!(
                "ArrowZSetBatch length mismatch: batch has {} rows, weights has {}",
                batch.num_rows(),
                weights.len()
            )));
        }
        Ok(Self { batch, weights })
    }

    /// Wrap a relational `RecordBatch` with implicit `+1` Z-set weight per row.
    pub fn from_unweighted(batch: RecordBatch) -> Self {
        let weights = Int64Array::from(vec![1i64; batch.num_rows()]);
        Self { batch, weights }
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.batch.num_rows() == 0
    }

    /// Zero-copy columnar projection of this Z-set batch.
    pub fn project(&self, indices: &[usize]) -> Result<Self> {
        let projected = self.batch.project(indices)?;
        Ok(Self {
            batch: projected,
            weights: self.weights.clone(),
        })
    }

    /// Linear Arrow predicate filter over this Z-set batch (`arrow_select::filter`).
    pub fn filter_by_predicate(&self, pred: &ColumnPredicate) -> Result<Self> {
        if self.is_empty() {
            return Ok(self.clone());
        }
        let mask = pred.eval(&self.batch)?;
        let filtered_batch = filter::filter_record_batch(&self.batch, &mask)?;
        let filtered_weights_arr = filter::filter(&self.weights, &mask)?;
        let filtered_weights = filtered_weights_arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        Ok(Self {
            batch: filtered_batch,
            weights: filtered_weights,
        })
    }

    /// Negate all weights in this Arrow Z-set batch.
    pub fn neg(&self) -> Self {
        self.scale(-1)
    }

    /// Multiply every weight by `factor`.
    pub fn scale(&self, factor: Weight) -> Self {
        let scaled: Vec<i64> = self.weights.values().iter().map(|&w| w * factor).collect();
        Self {
            batch: self.batch.clone(),
            weights: Int64Array::from(scaled),
        }
    }

    /// Convert and consolidate this columnar batch into an algebraic `ZSet<RowTuple>`
    /// (automatically cancelling opposing `+w`/`-w` entries).
    pub fn to_zset(&self) -> Result<ZSet<RowTuple>> {
        let mut z = ZSet::new();
        let w_slice = self.weights.values();
        for r in 0..self.batch.num_rows() {
            let w = w_slice[r];
            if w != 0 {
                let tuple = extract_row_tuple(&self.batch, r)?;
                z.insert(tuple, w);
            }
        }
        Ok(z)
    }

    /// Convert and index this batch by `key_col` into an `IndexedZSet<OrdValue, RowTuple>`.
    pub fn to_indexed_zset(&self, key_col: usize) -> Result<IndexedZSet<OrdValue, RowTuple>> {
        let mut rows = BTreeMap::new();
        self.collect_indexed_weights(key_col, |key| Ok(Some(key)), &mut rows)?;
        Self::index_weights(rows)
    }

    pub(crate) fn collect_indexed_weights(
        &self,
        key_col: usize,
        mut map_key: impl FnMut(OrdValue) -> Result<Option<OrdValue>>,
        rows: &mut BTreeMap<(OrdValue, RowTuple), i128>,
    ) -> Result<()> {
        if key_col >= self.batch.num_columns() {
            return Err(Error::InvalidSchema(format!(
                "join column {key_col} is out of bounds"
            )));
        }
        if self.num_rows() != self.weights.values().len() {
            return Err(Error::InvalidSchema(
                "join batch and weights have different lengths".into(),
            ));
        }
        let w_slice = self.weights.values();
        for r in 0..self.batch.num_rows() {
            let w = w_slice[r];
            if w != 0 {
                let tuple = extract_row_tuple(&self.batch, r)?;
                if let Some(key) = map_key(tuple[key_col].clone())? {
                    *rows.entry((key, tuple)).or_insert(0i128) += i128::from(w);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn index_weights(
        rows: BTreeMap<(OrdValue, RowTuple), i128>,
    ) -> Result<IndexedZSet<OrdValue, RowTuple>> {
        let mut idx = IndexedZSet::new();
        for ((key, tuple), weight) in rows {
            let weight = i64::try_from(weight)
                .map_err(|_| Error::SqlExec("join input delta weight overflow".into()))?;
            idx.insert(key, tuple, weight);
        }
        Ok(idx)
    }

    /// Build an `ArrowZSetBatch` from materialized `(values, weight)` rows (e.g. transaction commit deltas).
    pub fn from_weighted_rows(schema: &TableSchema, rows: &[(Vec<Value>, Weight)]) -> Result<Self> {
        let arrow_schema = schema.to_arrow_schema(None, false);
        if rows.is_empty() {
            return Ok(Self {
                batch: RecordBatch::new_empty(arrow_schema),
                weights: Int64Array::from(Vec::<i64>::new()),
            });
        }

        for (row, _) in rows {
            schema.validate_row(row)?;
        }
        let n = rows.len();
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());
        for (c, col) in schema.columns.iter().enumerate() {
            let arr: ArrayRef = match col.data_type {
                DataType::Bool => {
                    let mut b = BooleanBuilder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Bool(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "BOOL",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Int32 => {
                    let mut b = Int32Builder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Int32(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "INT32",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Int64 => {
                    let mut b = Int64Builder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Int64(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "INT64",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::UInt64 => {
                    let mut b = UInt64Builder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::UInt64(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "UINT64",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Float32 => {
                    let mut b = Float32Builder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Float32(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "FLOAT32",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Float64 => {
                    let mut b = Float64Builder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Float64(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "FLOAT64",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Timestamp => {
                    let mut b = TimestampMicrosecondBuilder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::Timestamp(v) => b.append_value(*v),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "TIMESTAMP",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::VarChar => {
                    let mut b = StringViewBuilder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::VarChar(s) => b.append_value(s.as_str()),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "VARCHAR",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::VarBytes => {
                    let mut b = BinaryViewBuilder::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => b.append_null(),
                            Value::VarBytes(bytes) => b.append_value(bytes.as_slice()),
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: "VARBYTES",
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                dt @ DataType::List { .. } => {
                    let mut col_vals = Vec::with_capacity(n);
                    for (vals, _) in rows {
                        match &vals[c] {
                            Value::Null => col_vals.push(Value::Null),
                            v if crate::sql::types::value_data_type(v) == Some(dt) => {
                                col_vals.push(v.clone());
                            }
                            other => {
                                return Err(Error::TypeMismatch {
                                    column: col.name.clone(),
                                    expected: dt.name(),
                                    actual: other.type_name(),
                                });
                            }
                        }
                    }
                    crate::exec::batch::values_to_arrow_array(&col_vals, dt)?
                }
            };
            arrays.push(arr);
        }

        let weights = Int64Array::from(rows.iter().map(|(_, w)| *w).collect::<Vec<i64>>());
        let batch = RecordBatch::try_new(arrow_schema, arrays)?;
        Ok(Self { batch, weights })
    }
}

/// Extract row `row_idx` from any Arrow `RecordBatch` into an ordered `RowTuple`.
pub fn extract_row_tuple(batch: &RecordBatch, row_idx: usize) -> Result<RowTuple> {
    let mut out = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        out.push(OrdValue(extract_arrow_value(col.as_ref(), row_idx)?));
    }
    Ok(out)
}

pub fn extract_arrow_value(array: &dyn Array, row_idx: usize) -> Result<Value> {
    if array.is_null(row_idx) {
        return Ok(Value::Null);
    }
    match array.data_type() {
        ArrowDataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(Value::Bool(a.value(row_idx)))
        }
        ArrowDataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(Value::Int32(a.value(row_idx)))
        }
        ArrowDataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Value::Int64(a.value(row_idx)))
        }
        ArrowDataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            Ok(Value::UInt64(a.value(row_idx)))
        }
        ArrowDataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            Ok(Value::Float32(a.value(row_idx)))
        }
        ArrowDataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(Value::Float64(a.value(row_idx)))
        }
        ArrowDataType::Timestamp(_, _) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            Ok(Value::Timestamp(a.value(row_idx)))
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            Ok(Value::VarChar(a.value(row_idx).to_string()))
        }
        ArrowDataType::List(_) => crate::exec::batch::extract_value_at(array, row_idx),
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            Ok(Value::VarBytes(a.value(row_idx).to_vec()))
        }
        ArrowDataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Value::VarChar(a.value(row_idx).to_string()))
        }
        ArrowDataType::Binary => {
            let a = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            Ok(Value::VarBytes(a.value(row_idx).to_vec()))
        }
        other => Err(Error::Unsupported(format!(
            "unsupported Arrow DataType in DBSP Z-set extraction: {other:?}"
        ))),
    }
}
