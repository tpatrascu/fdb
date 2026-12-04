//! Universal columnar data unit (`ExecBatch`), batch coalescing, and Arrow <-> `Value`
//! conversion helpers shared across OLAP push pipelines and DBSP circuits.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, RecordBatchOptions, StringViewArray, TimestampMicrosecondArray,
    UInt32Array, UInt64Array, new_null_array,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::{concat, filter, take};

use crate::error::{Error, Result};
use crate::sql::types::{ColumnMeta, append_record_batch_rows, coerce_value};
use crate::types::{DataType, Value};

/// Universal columnar batch flowing through vectorized OLAP pipelines and DBSP circuits.
///
/// Invariant: when `weights` is `Some(w)`, `w.len() == batch.num_rows()` and `w.null_count() == 0`.
#[derive(Debug, Clone)]
pub struct ExecBatch {
    /// Columnar Arrow 60 batch matching the operator's output schema.
    pub batch: RecordBatch,
    /// `None` => implicit weight +1 for every row (OLAP zero-overhead fast path).
    /// `Some(w)` => signed DBSP Z-set multiplicity per row (`w.len() == batch.num_rows()`).
    pub weights: Option<Int64Array>,
}

impl ExecBatch {
    /// Wrap an unweighted `RecordBatch` (implicit weight +1 per row).
    #[inline]
    pub fn new(batch: RecordBatch) -> Self {
        Self {
            batch,
            weights: None,
        }
    }

    /// Wrap a `RecordBatch` with explicit per-row Z-set weights.
    ///
    /// Fails if `weights.len() != batch.num_rows()` or `weights` contains nulls.
    pub fn with_weights(batch: RecordBatch, weights: Int64Array) -> Result<Self> {
        if weights.len() != batch.num_rows() {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weight length {} does not match batch row count {}",
                weights.len(),
                batch.num_rows()
            )));
        }
        if weights.null_count() != 0 {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weights must not contain NULLs (found {})",
                weights.null_count()
            )));
        }
        Ok(Self {
            batch,
            weights: Some(weights),
        })
    }

    /// Create an empty unweighted `ExecBatch` with the given schema.
    #[inline]
    pub fn empty(schema: SchemaRef) -> Self {
        Self {
            batch: RecordBatch::new_empty(schema),
            weights: None,
        }
    }

    /// Create a zero-column `ExecBatch` with `row_count` rows (e.g., for `SELECT COUNT(*) FROM t`).
    pub fn new_zero_column(row_count: usize, weights: Option<Int64Array>) -> Result<Self> {
        let schema = Arc::new(Schema::empty());
        let batch = zero_col_record_batch(schema, row_count)?;
        match weights {
            Some(w) => Self::with_weights(batch, w),
            None => Ok(Self::new(batch)),
        }
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    #[inline]
    pub fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.batch.num_rows() == 0
    }

    #[inline]
    pub fn schema(&self) -> SchemaRef {
        self.batch.schema()
    }

    #[inline]
    pub fn into_record_batch(self) -> RecordBatch {
        self.batch
    }

    /// Borrow the underlying non-null weight slice if weighted.
    #[inline]
    pub fn weights_slice(&self) -> Option<&[i64]> {
        self.weights.as_ref().map(|w| w.values().as_ref())
    }

    /// Zero-copy slice of rows `[offset .. offset + length)`.
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        Self {
            batch: self.batch.slice(offset, length),
            weights: self.weights.as_ref().map(|w| w.slice(offset, length)),
        }
    }

    /// Filter rows by a boolean mask (SQL NULLs treated as false), keeping `weights` in lockstep.
    pub fn filter(&self, mask: &BooleanArray) -> Result<Self> {
        let n = self.num_rows();
        if mask.len() != n {
            return Err(Error::InvalidSchema(format!(
                "filter mask length {} does not match batch row count {n}",
                mask.len()
            )));
        }
        let kept = mask.true_count();
        if kept == n && mask.null_count() == 0 {
            return Ok(self.clone());
        }
        if kept == 0 {
            return Ok(Self {
                batch: RecordBatch::new_empty(self.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
            });
        }
        let batch = if self.num_columns() == 0 {
            zero_col_record_batch(self.schema(), kept)?
        } else {
            filter::filter_record_batch(&self.batch, mask)?
        };
        let weights = match &self.weights {
            Some(w) => {
                let filtered = filter::filter(w, mask)?;
                let arr = filtered
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone();
                Some(arr)
            }
            None => None,
        };
        Ok(Self { batch, weights })
    }

    /// Gather rows at `indices`, keeping `weights` in lockstep.
    ///
    /// If `self.weights` is `Some`, `indices` must not contain nulls (weights are always non-null).
    pub fn take(&self, indices: &UInt32Array) -> Result<Self> {
        if self.weights.is_some() && indices.null_count() != 0 {
            return Err(Error::InvalidSchema(
                "cannot take from weighted ExecBatch with nullable indices".into(),
            ));
        }
        if indices.is_empty() {
            return Ok(Self {
                batch: RecordBatch::new_empty(self.schema()),
                weights: self
                    .weights
                    .as_ref()
                    .map(|_| Int64Array::from(Vec::<i64>::new())),
            });
        }
        let batch = if self.num_columns() == 0 {
            zero_col_record_batch(self.schema(), indices.len())?
        } else {
            take::take_record_batch(&self.batch, indices)?
        };
        let weights = match &self.weights {
            Some(w) => {
                let taken = take::take(w, indices, None)?;
                let arr = taken.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Some(arr)
            }
            None => None,
        };
        Ok(Self { batch, weights })
    }

    /// Negate Z-set weights (`-A`). For unweighted batches (implicit +1), produces `-1` weights.
    pub fn negate(&self) -> Result<Self> {
        let weights = match &self.weights {
            None => Int64Array::from(vec![-1i64; self.num_rows()]),
            Some(w) => {
                let mut negated = Vec::with_capacity(w.len());
                for &v in w.values().iter() {
                    let nv = v
                        .checked_neg()
                        .ok_or_else(|| Error::SqlExec("Z-set weight negation overflow".into()))?;
                    negated.push(nv);
                }
                Int64Array::from(negated)
            }
        };
        Ok(Self {
            batch: self.batch.clone(),
            weights: Some(weights),
        })
    }

    /// Remove rows whose Z-set weight is 0 (no-op when unweighted or all weights are non-zero).
    pub fn drop_zero_weights(&self) -> Result<Self> {
        let Some(w) = &self.weights else {
            return Ok(self.clone());
        };
        if w.is_empty() || w.values().iter().all(|&v| v != 0) {
            return Ok(self.clone());
        }
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(w.len(), |i| w.value(i) != 0),
            None,
        );
        self.filter(&mask)
    }

    /// Compact `Utf8View`/`BinaryView` columns via `.gc()` so buffered batches never pin
    /// oversized backing buffers from filtered/sliced inputs.
    pub fn compact_views(&self) -> Result<Self> {
        let compacted = compact_byte_view_record_batch(&self.batch)?;
        Ok(Self {
            batch: compacted,
            weights: self.weights.clone(),
        })
    }

    /// Concatenate multiple `ExecBatch`es sharing `schema`.
    ///
    /// If any input batch carries explicit `weights`, unweighted batches are promoted to `+1`
    /// so Z-set multiplicities are preserved across mixed streams.
    pub fn concat(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<Self> {
        if batches.is_empty() {
            return Ok(Self::empty(Arc::clone(schema)));
        }
        let any_weighted = batches.iter().any(|b| b.weights.is_some());
        if batches.len() == 1 {
            return Ok(batches[0].clone());
        }
        let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
        let batch = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), total_rows)?
        } else {
            concat::concat_batches(schema, batches.iter().map(|b| &b.batch))?
        };
        let weights = if any_weighted {
            let mut merged = Vec::with_capacity(total_rows);
            for b in batches {
                match &b.weights {
                    Some(w) => merged.extend_from_slice(w.values().as_ref()),
                    None => merged.resize(merged.len() + b.num_rows(), 1),
                }
            }
            Some(Int64Array::from(merged))
        } else {
            None
        };
        Ok(Self { batch, weights })
    }

    /// Append all rows of this batch as `Vec<Value>` into `out`.
    pub fn append_rows(&self, out: &mut Vec<Vec<Value>>) -> Result<()> {
        append_record_batch_rows(&self.batch, out)
    }
}

/// Accumulates small or irregular `ExecBatch`es into chunks of `target_batch_size` rows.
///
/// Handles 0-column batches and weighted Z-set batches cleanly alongside normal Arrow batches.
pub struct ExecBatchCoalescer {
    schema: SchemaRef,
    target_batch_size: usize,
    /// Fast path when unweighted and schema has >= 1 column.
    arrow_coalescer: Option<BatchCoalescer>,
    /// Row buffer used when weighted or 0-column (or once weights appear in the stream).
    pending: Vec<ExecBatch>,
    pending_rows: usize,
    completed: VecDeque<ExecBatch>,
    finished: bool,
}

impl ExecBatchCoalescer {
    pub fn new(schema: SchemaRef, target_batch_size: usize) -> Self {
        let target_batch_size = target_batch_size.max(1);
        let arrow_coalescer = (!schema.fields().is_empty())
            .then(|| BatchCoalescer::new(Arc::clone(&schema), target_batch_size));
        Self {
            schema,
            target_batch_size,
            arrow_coalescer,
            pending: Vec::new(),
            pending_rows: 0,
            completed: VecDeque::new(),
            finished: false,
        }
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.target_batch_size
    }

    /// Push a batch into the coalescer. Empty batches are ignored.
    pub fn push(&mut self, batch: ExecBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        // If we were on the unweighted Arrow fast path and a weighted batch arrives,
        // flush any buffered unweighted rows into the general buffer first.
        if batch.weights.is_some()
            && let Some(mut ac) = self.arrow_coalescer.take()
        {
            ac.finish_buffered_batch()?;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    self.pending_rows += rb.num_rows();
                    self.pending.push(ExecBatch::new(rb));
                }
            }
        }

        if let Some(ac) = &mut self.arrow_coalescer {
            ac.push_batch(batch.batch)?;
            while let Some(rb) = ac.next_completed_batch() {
                self.completed.push_back(ExecBatch::new(rb));
            }
            return Ok(());
        }

        // General path: weighted or 0-column batches.
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
        self.drain_full_chunks()?;
        Ok(())
    }

    fn drain_full_chunks(&mut self) -> Result<()> {
        while self.pending_rows >= self.target_batch_size {
            let mut remaining = self.target_batch_size;
            let mut parts = Vec::new();
            let mut taken = 0usize;
            while taken < self.pending.len() && remaining > 0 {
                let cur_rows = self.pending[taken].num_rows();
                if cur_rows <= remaining {
                    remaining -= cur_rows;
                    taken += 1;
                } else {
                    break;
                }
            }
            parts.extend(self.pending.drain(..taken));
            if remaining > 0 {
                let head = &mut self.pending[0];
                let head_part = head.slice(0, remaining);
                let tail_len = head.num_rows() - remaining;
                *head = head.slice(remaining, tail_len);
                parts.push(head_part);
            }
            self.pending_rows -= self.target_batch_size;
            let chunk = ExecBatch::concat(&self.schema, &parts)?;
            self.completed.push_back(chunk);
        }
        Ok(())
    }

    /// Pop the next completed coalesced batch, if available.
    #[inline]
    pub fn next_completed(&mut self) -> Option<ExecBatch> {
        self.completed.pop_front()
    }

    /// Flush any remaining buffered rows as a final partial batch.
    pub fn finish(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        if let Some(ac) = &mut self.arrow_coalescer {
            ac.finish_buffered_batch()?;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    self.completed.push_back(ExecBatch::new(rb));
                }
            }
        } else if self.pending_rows > 0 {
            let parts = std::mem::take(&mut self.pending);
            self.pending_rows = 0;
            let chunk = ExecBatch::concat(&self.schema, &parts)?;
            if !chunk.is_empty() {
                self.completed.push_back(chunk);
            }
        }
        Ok(())
    }

    /// Flush buffered rows and return all remaining completed batches.
    pub fn finish_and_drain(&mut self) -> Result<Vec<ExecBatch>> {
        self.finish()?;
        Ok(self.completed.drain(..).collect())
    }
}

/// Construct a 0-column `RecordBatch` with an explicit `row_count`.
#[inline]
pub fn zero_col_record_batch(schema: SchemaRef, row_count: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    Ok(RecordBatch::try_new_with_options(
        schema,
        Vec::new(),
        &options,
    )?)
}

/// Compact `Utf8View`/`BinaryView` columns of a `RecordBatch` via `.gc()`.
pub fn compact_byte_view_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let has_views = batch.schema().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            ArrowDataType::Utf8View | ArrowDataType::BinaryView
        )
    });
    if !has_views {
        return Ok(batch.clone());
    }
    let row_count = batch.num_rows();
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        let compacted: ArrayRef = match col.data_type() {
            ArrowDataType::Utf8View => {
                Arc::new(col.as_any().downcast_ref::<StringViewArray>().unwrap().gc())
            }
            ArrowDataType::BinaryView => {
                Arc::new(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().gc())
            }
            _ => Arc::clone(col),
        };
        columns.push(compacted);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// Build an Arrow `SchemaRef` from `(name, DataType, nullable)` triples.
pub fn arrow_schema_from_types(cols: &[(&str, DataType, bool)]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|&(name, dt, nullable)| Field::new(name, dt.to_arrow_type(), nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Build an Arrow `SchemaRef` from SQL output `ColumnMeta` descriptors.
pub fn arrow_schema_from_metas(cols: &[ColumnMeta]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|c| Field::new(&c.name, c.data_type.to_arrow_type(), c.nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Map an Arrow `DataType` back to `fdb`'s `DataType`.
pub fn arrow_type_to_fdb(dt: &ArrowDataType) -> Result<DataType> {
    match dt {
        ArrowDataType::Boolean => Ok(DataType::Bool),
        ArrowDataType::Int32 => Ok(DataType::Int32),
        ArrowDataType::Int64 => Ok(DataType::Int64),
        ArrowDataType::UInt64 => Ok(DataType::UInt64),
        ArrowDataType::Float32 => Ok(DataType::Float32),
        ArrowDataType::Float64 => Ok(DataType::Float64),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => Ok(DataType::Timestamp),
        ArrowDataType::Utf8View => Ok(DataType::VarChar),
        ArrowDataType::BinaryView => Ok(DataType::VarBytes),
        other => Err(Error::Unsupported(format!(
            "unsupported Arrow data type in fdb executor: {other}"
        ))),
    }
}

/// Broadcast a single scalar `Value` to an Arrow `ArrayRef` of `len` elements of `target_type`.
pub fn value_to_array(val: &Value, target_type: DataType, len: usize) -> Result<ArrayRef> {
    if matches!(val, Value::Null) {
        return Ok(new_null_array(&target_type.to_arrow_type(), len));
    }
    let coerced = coerce_value(val.clone(), target_type)?;
    Ok(match coerced {
        Value::Null => new_null_array(&target_type.to_arrow_type(), len),
        Value::Bool(b) => {
            let bb = if b {
                BooleanBuffer::new_set(len)
            } else {
                BooleanBuffer::new_unset(len)
            };
            Arc::new(BooleanArray::new(bb, None))
        }
        Value::Int32(v) => Arc::new(Int32Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Int64(v) => Arc::new(Int64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::UInt64(v) => Arc::new(UInt64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Float32(v) => Arc::new(Float32Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Float64(v) => Arc::new(Float64Array::new(ScalarBuffer::from(vec![v; len]), None)),
        Value::Timestamp(v) => Arc::new(TimestampMicrosecondArray::new(
            ScalarBuffer::from(vec![v; len]),
            None,
        )),
        Value::VarChar(s) => {
            let mut builder = StringViewBuilder::with_capacity(len);
            for _ in 0..len {
                builder.append_value(&s);
            }
            Arc::new(builder.finish())
        }
        Value::VarBytes(b) => {
            let mut builder = BinaryViewBuilder::with_capacity(len);
            for _ in 0..len {
                builder.append_value(&b);
            }
            Arc::new(builder.finish())
        }
    })
}

/// Convert row-oriented `Vec<Vec<Value>>` into a columnar Arrow `RecordBatch` matching `schema`.
///
/// Used at row boundaries (`ValuesSource`, `IndexScanSource`, `ViewScanSource`, and tests).
pub fn rows_to_record_batch(schema: &SchemaRef, rows: &[Vec<Value>]) -> Result<RecordBatch> {
    let n_rows = rows.len();
    let n_cols = schema.fields().len();
    if n_cols == 0 {
        return zero_col_record_batch(Arc::clone(schema), n_rows);
    }
    if n_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    for (r_idx, row) in rows.iter().enumerate() {
        if row.len() != n_cols {
            return Err(Error::InvalidSchema(format!(
                "row {r_idx} has {} values, expected {n_cols}",
                row.len()
            )));
        }
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(n_cols);
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let target_type = arrow_type_to_fdb(field.data_type())?;
        let arr: ArrayRef = match target_type {
            DataType::Bool => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Bool(b) => vals.push(Some(*b)),
                        other => match coerce_value(other.clone(), DataType::Bool)? {
                            Value::Bool(b) => vals.push(Some(b)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(BooleanArray::from(vals))
            }
            DataType::Int32 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Int32(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Int32)? {
                            Value::Int32(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Int32Array::from(vals))
            }
            DataType::Int64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Int64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Int64)? {
                            Value::Int64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Int64Array::from(vals))
            }
            DataType::UInt64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::UInt64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::UInt64)? {
                            Value::UInt64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(UInt64Array::from(vals))
            }
            DataType::Float32 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Float32(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Float32)? {
                            Value::Float32(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Float32Array::from(vals))
            }
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Float64(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Float64)? {
                            Value::Float64(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(Float64Array::from(vals))
            }
            DataType::Timestamp => {
                let mut vals = Vec::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => vals.push(None),
                        Value::Timestamp(v) => vals.push(Some(*v)),
                        other => match coerce_value(other.clone(), DataType::Timestamp)? {
                            Value::Timestamp(v) => vals.push(Some(v)),
                            Value::Null => vals.push(None),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(TimestampMicrosecondArray::from(vals))
            }
            DataType::VarChar => {
                let mut builder = StringViewBuilder::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => builder.append_null(),
                        Value::VarChar(s) => builder.append_value(s),
                        other => match coerce_value(other.clone(), DataType::VarChar)? {
                            Value::VarChar(s) => builder.append_value(&s),
                            Value::Null => builder.append_null(),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::VarBytes => {
                let mut builder = BinaryViewBuilder::with_capacity(n_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => builder.append_null(),
                        Value::VarBytes(b) => builder.append_value(b),
                        other => match coerce_value(other.clone(), DataType::VarBytes)? {
                            Value::VarBytes(b) => builder.append_value(&b),
                            Value::Null => builder.append_null(),
                            _ => unreachable!(),
                        },
                    }
                }
                Arc::new(builder.finish())
            }
        };
        columns.push(arr);
    }

    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Extract a single `Value` at `row` from any supported `fdb` Arrow array.
pub fn extract_value_at(array: &dyn Array, row: usize) -> Result<Value> {
    if row >= array.len() {
        return Err(Error::SqlExec(format!(
            "row index {row} out of bounds for array of length {}",
            array.len()
        )));
    }
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match array.data_type() {
        ArrowDataType::Null => Value::Null,
        ArrowDataType::Boolean => Value::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Int32 => Value::Int32(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Int64 => Value::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::UInt64 => Value::UInt64(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Float32 => Value::Float32(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Float64 => Value::Float64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => Value::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(row),
        ),
        ArrowDataType::Utf8View => Value::VarChar(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        ArrowDataType::BinaryView => Value::VarBytes(
            array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(row)
                .to_vec(),
        ),
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow array type: {other}"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> SchemaRef {
        arrow_schema_from_types(&[
            ("b", DataType::Bool, true),
            ("i32", DataType::Int32, true),
            ("i64", DataType::Int64, true),
            ("u64", DataType::UInt64, true),
            ("f32", DataType::Float32, true),
            ("f64", DataType::Float64, true),
            ("ts", DataType::Timestamp, true),
            ("s", DataType::VarChar, true),
            ("bin", DataType::VarBytes, true),
        ])
    }

    #[test]
    fn rows_roundtrip_all_types_and_nulls_and_long_views() {
        let schema = sample_schema();
        let long_str = "a".repeat(2048);
        let long_bytes = vec![0xABu8; 1500];
        let input_rows = vec![
            vec![
                Value::Bool(true),
                Value::Int32(i32::MIN),
                Value::Int64(i64::MAX),
                Value::UInt64(u64::MAX),
                Value::Float32(-0.0),
                Value::Float64(f64::NAN),
                Value::Timestamp(1_700_000_000_123_456),
                Value::VarChar(long_str.clone()),
                Value::VarBytes(long_bytes.clone()),
            ],
            vec![Value::Null; 9],
            vec![
                Value::Bool(false),
                Value::Int32(42),
                Value::Int64(-99),
                Value::UInt64(0),
                Value::Float32(0.0),
                Value::Float64(-0.0),
                Value::Timestamp(-1_000_000),
                Value::VarChar("short".into()),
                Value::VarBytes(b"hi".to_vec()),
            ],
        ];
        let rb = rows_to_record_batch(&schema, &input_rows).unwrap();
        let eb = ExecBatch::new(rb);
        let mut out_rows = Vec::new();
        eb.append_rows(&mut out_rows).unwrap();
        assert_eq!(out_rows.len(), 3);
        assert_eq!(out_rows[1], input_rows[1]);
        assert_eq!(out_rows[2], input_rows[2]);
        // Bit-exact float check for -0.0 and NaN
        match (&out_rows[0][4], &out_rows[0][5]) {
            (Value::Float32(f32v), Value::Float64(f64v)) => {
                assert_eq!(f32v.to_bits(), (-0.0f32).to_bits());
                assert!(f64v.is_nan());
            }
            other => panic!("unexpected float values: {other:?}"),
        }
        assert_eq!(out_rows[0][7], Value::VarChar(long_str));
        assert_eq!(out_rows[0][8], Value::VarBytes(long_bytes));

        // Verify extract_value_at matches
        for (c, expected) in input_rows[2].iter().enumerate() {
            assert_eq!(
                &extract_value_at(eb.batch.column(c).as_ref(), 2).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn weighted_filter_take_slice_negate_drop_zero_and_concat() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rb = rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(10)],
                vec![Value::Int64(20)],
                vec![Value::Int64(30)],
                vec![Value::Int64(40)],
            ],
        )
        .unwrap();

        // Invariant validation
        assert!(ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![1, 2])).is_err());
        assert!(
            ExecBatch::with_weights(
                rb.clone(),
                Int64Array::from(vec![Some(1), None, Some(1), Some(1)])
            )
            .is_err()
        );

        let eb = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![2, 0, -3, 5])).unwrap();
        let nonzero = eb.drop_zero_weights().unwrap();
        assert_eq!(nonzero.num_rows(), 3);
        assert_eq!(nonzero.weights_slice(), Some(&[2, -3, 5][..]));

        // Filter with nullable mask (NULL treated as false)
        let mask = BooleanArray::from(vec![Some(true), None, Some(true)]);
        let filtered = nonzero.filter(&mask).unwrap();
        assert_eq!(filtered.num_rows(), 2);
        assert_eq!(filtered.weights_slice(), Some(&[2, 5][..]));
        let mut rows = Vec::new();
        filtered.append_rows(&mut rows).unwrap();
        assert_eq!(rows, vec![vec![Value::Int64(10)], vec![Value::Int64(40)]]);

        // Take
        let taken = filtered.take(&UInt32Array::from(vec![1, 0, 1])).unwrap();
        assert_eq!(taken.weights_slice(), Some(&[5, 2, 5][..]));
        assert!(
            filtered
                .take(&UInt32Array::from(vec![Some(0), None]))
                .is_err()
        );

        // Slice & Negate
        let sliced = taken.slice(1, 2);
        assert_eq!(sliced.weights_slice(), Some(&[2, 5][..]));
        let neg = sliced.negate().unwrap();
        assert_eq!(neg.weights_slice(), Some(&[-2, -5][..]));

        // Negate unweighted -> all -1
        let unwt = ExecBatch::new(rb.slice(0, 2));
        let unwt_neg = unwt.negate().unwrap();
        assert_eq!(unwt_neg.weights_slice(), Some(&[-1, -1][..]));

        // Negate i64::MIN -> overflow error
        let min_w =
            ExecBatch::with_weights(rb.slice(0, 1), Int64Array::from(vec![i64::MIN])).unwrap();
        assert!(min_w.negate().is_err());

        // Concat mixed unweighted (+1) and weighted
        let merged = ExecBatch::concat(&schema, &[unwt, neg]).unwrap();
        assert_eq!(merged.num_rows(), 4);
        assert_eq!(merged.weights_slice(), Some(&[1, 1, -2, -5][..]));
    }

    #[test]
    fn zero_column_batches_preserve_row_counts_everywhere() {
        let eb = ExecBatch::new_zero_column(5, None).unwrap();
        assert_eq!(eb.num_columns(), 0);
        assert_eq!(eb.num_rows(), 5);

        let mask = BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(true)]);
        let filtered = eb.filter(&mask).unwrap();
        assert_eq!(filtered.num_columns(), 0);
        assert_eq!(filtered.num_rows(), 3);

        let taken = filtered.take(&UInt32Array::from(vec![0, 2])).unwrap();
        assert_eq!(taken.num_columns(), 0);
        assert_eq!(taken.num_rows(), 2);

        let sliced = taken.slice(1, 1);
        assert_eq!(sliced.num_rows(), 1);

        let neg = sliced.negate().unwrap();
        assert_eq!(neg.weights_slice(), Some(&[-1][..]));

        let merged = ExecBatch::concat(&eb.schema(), &[filtered, neg]).unwrap();
        assert_eq!(merged.num_columns(), 0);
        assert_eq!(merged.num_rows(), 4);
        assert_eq!(merged.weights_slice(), Some(&[1, 1, 1, -1][..]));
    }

    #[test]
    fn coalescer_handles_unweighted_weighted_and_zero_column_streams() {
        // Unweighted multi-column
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), 4);
        for chunk in [
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
            vec![
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(5)],
            ],
            vec![vec![Value::Int64(6)]],
        ] {
            c.push(ExecBatch::new(
                rows_to_record_batch(&schema, &chunk).unwrap(),
            ))
            .unwrap();
        }
        let mut out = Vec::new();
        while let Some(b) = c.next_completed() {
            out.push(b);
        }
        out.extend(c.finish_and_drain().unwrap());
        let sizes: Vec<usize> = out.iter().map(ExecBatch::num_rows).collect();
        assert_eq!(sizes, vec![4, 2]);
        let mut vals = Vec::new();
        for b in &out {
            assert!(b.weights.is_none());
            b.append_rows(&mut vals).unwrap();
        }
        assert_eq!(
            vals,
            (1..=6).map(|v| vec![Value::Int64(v)]).collect::<Vec<_>>()
        );

        // Mixed unweighted -> weighted switch preserves exact weights and chunk sizes
        let mut wc = ExecBatchCoalescer::new(Arc::clone(&schema), 3);
        wc.push(ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(10)], vec![Value::Int64(20)]])
                .unwrap(),
        ))
        .unwrap();
        wc.push(
            ExecBatch::with_weights(
                rows_to_record_batch(
                    &schema,
                    &[
                        vec![Value::Int64(30)],
                        vec![Value::Int64(40)],
                        vec![Value::Int64(50)],
                    ],
                )
                .unwrap(),
                Int64Array::from(vec![-1, 2, -3]),
            )
            .unwrap(),
        )
        .unwrap();
        let mut wout = Vec::new();
        while let Some(b) = wc.next_completed() {
            wout.push(b);
        }
        wout.extend(wc.finish_and_drain().unwrap());
        assert_eq!(wout.len(), 2);
        assert_eq!(wout[0].weights_slice(), Some(&[1, 1, -1][..]));
        assert_eq!(wout[1].weights_slice(), Some(&[2, -3][..]));

        // Zero-column coalescer
        let mut zc = ExecBatchCoalescer::new(Arc::new(Schema::empty()), 3);
        zc.push(ExecBatch::new_zero_column(2, None).unwrap())
            .unwrap();
        zc.push(ExecBatch::new_zero_column(5, None).unwrap())
            .unwrap();
        let mut zout = Vec::new();
        while let Some(b) = zc.next_completed() {
            zout.push(b.num_rows());
        }
        for b in zc.finish_and_drain().unwrap() {
            zout.push(b.num_rows());
        }
        assert_eq!(zout, vec![3, 3, 1]);
    }

    #[test]
    fn compact_views_reduces_pinned_buffer_size() {
        let schema = arrow_schema_from_types(&[("s", DataType::VarChar, false)]);
        let rows: Vec<Vec<Value>> = (0..100)
            .map(|i| {
                vec![Value::VarChar(format!(
                    "payload-{i:04}-{}",
                    "x".repeat(256)
                ))]
            })
            .collect();
        let eb = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
        let mask = BooleanArray::new(BooleanBuffer::collect_bool(100, |i| i == 50), None);
        let filtered = eb.filter(&mask).unwrap();
        let compacted = filtered.compact_views().unwrap();
        let sv = compacted
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(sv.len(), 1);
        assert!(sv.total_buffer_bytes_used() < 512);
        assert_eq!(sv.value(0), format!("payload-0050-{}", "x".repeat(256)));
    }

    #[test]
    fn value_to_array_broadcasts_scalars_and_nulls() {
        let a = value_to_array(&Value::Int64(7), DataType::Int64, 4).unwrap();
        let ints = a.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ints.values().as_ref(), &[7, 7, 7, 7]);

        let n = value_to_array(&Value::Null, DataType::VarChar, 3).unwrap();
        assert_eq!(n.len(), 3);
        assert_eq!(n.null_count(), 3);
        assert_eq!(n.data_type(), &ArrowDataType::Utf8View);
    }
}
