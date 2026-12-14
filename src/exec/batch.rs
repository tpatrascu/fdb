//! Universal columnar data unit (`ExecBatch`), batch coalescing, and Arrow <-> `Value`
//! conversion helpers shared across OLAP push pipelines and DBSP circuits.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    GenericByteViewArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray, UInt32Array, UInt64Array, new_null_array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::{concat, filter, take};

use crate::error::{Error, Result};
use crate::sql::types::{ColumnMeta, ColumnReader, append_record_batch_rows, coerce_value};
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
        Self::validate_weights(&batch, &weights)?;
        Ok(Self {
            batch,
            weights: Some(weights),
        })
    }

    fn validate_weights(batch: &RecordBatch, weights: &Int64Array) -> Result<()> {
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
        Ok(())
    }

    fn validate_for_schema(&self, schema: &SchemaRef) -> Result<()> {
        if self.batch.schema_ref() != schema {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch schema {:?} does not match expected schema {schema:?}",
                self.batch.schema_ref()
            )));
        }
        if let Some(weights) = &self.weights {
            Self::validate_weights(&self.batch, weights)?;
        }
        Ok(())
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
    ///
    /// Slices can retain the original batch's allocations. Use [`Self::compact_views`] before
    /// retaining a sparse slice.
    ///
    /// # Panics
    ///
    /// Panics if the requested range is outside the batch.
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        let rows = self.num_rows();
        assert!(
            offset <= rows && length <= rows - offset,
            "ExecBatch slice range is out of bounds"
        );
        Self {
            batch: self.batch.slice(offset, length),
            weights: self.weights.as_ref().map(|w| w.slice(offset, length)),
        }
    }

    /// Copy rows `[offset .. offset + length)` into right-sized owned buffers.
    ///
    /// Unlike [`Self::slice`], the result retains none of the source's fixed-width, validity,
    /// or weight buffers, and sparse view payloads are compacted, so memory estimates of the
    /// result reflect only the copied rows.
    pub(crate) fn detach_rows(&self, offset: usize, length: usize) -> Result<Self> {
        let rows = self.num_rows();
        let end = offset
            .checked_add(length)
            .filter(|&end| end <= rows)
            .ok_or_else(|| Error::SqlExec("ExecBatch detach range is out of bounds".into()))?;
        let batch = if self.batch.num_columns() == 0 {
            zero_col_record_batch(self.schema(), length)?
        } else if let (Ok(start), Ok(stop)) = (u32::try_from(offset), u32::try_from(end)) {
            take::take_record_batch(&self.batch, &UInt32Array::from_iter_values(start..stop))?
        } else {
            let indices = UInt64Array::from_iter_values(offset as u64..end as u64);
            take::take_record_batch(&self.batch, &indices)?
        };
        let weights = self
            .weights
            .as_ref()
            .map(|w| Int64Array::from(w.values()[offset..end].to_vec()));
        Self { batch, weights }.compact_sparse_views()
    }

    /// Filter rows by a boolean mask (SQL NULLs treated as false), keeping `weights` in lockstep.
    ///
    /// View columns can share their payload buffers with the original batch. Use
    /// [`Self::compact_views`] before retaining a sparse result.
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
    /// Non-null indices outside the batch return an error.
    pub fn take(&self, indices: &UInt32Array) -> Result<Self> {
        if let Some(weights) = &self.weights {
            Self::validate_weights(&self.batch, weights)?;
            if indices.null_count() != 0 {
                return Err(Error::InvalidSchema(
                    "cannot take from weighted ExecBatch with nullable indices".into(),
                ));
            }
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
        // Arrow checks all non-null indices against the row count, including zero-column batches.
        let batch = take::take_record_batch(&self.batch, indices)?;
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

    /// Consume this batch, removing any rows whose Z-set weight is 0 and compacting sparse
    /// byte-view buffers if rows were dropped.
    ///
    /// Returns `Ok(None)` if the batch is empty or all rows had weight 0. Scans `weights` in a
    /// single pass without cloning on the common non-zero / unweighted paths.
    pub fn into_nonzero_weights(self) -> Result<Option<Self>> {
        if self.is_empty() {
            return Ok(None);
        }
        let Some(w) = &self.weights else {
            return Ok(Some(self));
        };
        Self::validate_weights(&self.batch, w)?;
        let vals = w.values();
        let Some(first_zero) = vals.iter().position(|&v| v == 0) else {
            return Ok(Some(self));
        };
        let mut nonzero_count = first_zero;
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(vals.len(), |i| {
                if i < first_zero {
                    true
                } else {
                    let nz = vals[i] != 0;
                    if nz {
                        nonzero_count += 1;
                    }
                    nz
                }
            }),
            None,
        );
        if nonzero_count == 0 {
            return Ok(None);
        }
        let filtered = self.filter(&mask)?.compact_sparse_views()?;
        if filtered.is_empty() {
            Ok(None)
        } else {
            Ok(Some(filtered))
        }
    }

    /// Compact `Utf8View`/`BinaryView` payloads and detach oversized view and validity buffers.
    pub fn compact_views(&self) -> Result<Self> {
        let compacted = compact_byte_view_record_batch(&self.batch)?;
        Ok(Self {
            batch: compacted,
            weights: self.weights.clone(),
        })
    }

    /// Compact view columns when keeping this batch would retain disproportionately large buffers.
    pub(crate) fn compact_sparse_views(self) -> Result<Self> {
        Ok(Self {
            batch: compact_sparse_byte_view_record_batch(self.batch)?,
            weights: self.weights,
        })
    }

    /// Concatenate multiple `ExecBatch`es sharing `schema`.
    ///
    /// If any input batch carries explicit `weights`, unweighted batches are promoted to `+1`
    /// so Z-set multiplicities are preserved across mixed streams.
    /// Sparse view columns are compacted to avoid retaining oversized backing buffers.
    pub fn concat(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<Self> {
        let total_rows = batches.iter().try_fold(0usize, |rows, batch| {
            batch.validate_for_schema(schema)?;
            rows.checked_add(batch.num_rows())
                .ok_or_else(|| Error::SqlExec("ExecBatch concat row count overflow".into()))
        })?;
        if batches.is_empty() {
            return Ok(Self::empty(Arc::clone(schema)));
        }
        if batches.len() == 1 {
            return batches[0].clone().compact_sparse_views();
        }
        let batch = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), total_rows)?
        } else {
            concat::concat_batches(schema, batches.iter().map(|b| &b.batch))?
        };
        let weights = if batches.iter().any(|b| b.weights.is_some()) {
            let mut merged = Vec::new();
            merged.try_reserve_exact(total_rows).map_err(|err| {
                Error::SqlExec(format!(
                    "cannot allocate concatenated ExecBatch weights: {err}"
                ))
            })?;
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
        Self { batch, weights }.compact_sparse_views()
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
    pending: VecDeque<ExecBatch>,
    pending_rows: usize,
    completed: VecDeque<ExecBatch>,
    state: CoalescerState,
}

enum CoalescerState {
    Open,
    Finished,
    Failed(String),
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
            pending: VecDeque::new(),
            pending_rows: 0,
            completed: VecDeque::new(),
            state: CoalescerState::Open,
        }
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.target_batch_size
    }

    /// Push a batch into the coalescer. Valid empty batches are ignored.
    ///
    /// Invalid inputs leave the coalescer unchanged. A successful finish closes it
    /// to all further input. An internal coalescing error ends the stream.
    pub fn push(&mut self, batch: ExecBatch) -> Result<()> {
        match &self.state {
            CoalescerState::Open => {}
            CoalescerState::Finished => {
                return Err(Error::SqlExec(
                    "ExecBatchCoalescer push after finish".into(),
                ));
            }
            CoalescerState::Failed(reason) => {
                return Err(Self::failed_error(reason));
            }
        }
        batch.validate_for_schema(&self.schema)?;
        if batch.is_empty() {
            return Ok(());
        }
        self.push_validated(batch).map_err(|err| self.fail(err))
    }

    fn push_validated(&mut self, batch: ExecBatch) -> Result<()> {
        // If we were on the unweighted Arrow fast path and a weighted batch arrives,
        // flush any buffered unweighted rows into the general buffer first.
        if batch.weights.is_some()
            && let Some(mut ac) = self.arrow_coalescer.take()
        {
            ac.finish_buffered_batch()?;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    self.pending_rows += rb.num_rows();
                    self.pending
                        .push_back(ExecBatch::new(rb).compact_sparse_views()?);
                }
            }
        }

        if let Some(ac) = &mut self.arrow_coalescer {
            let batch = batch.batch;
            let remaining = self.target_batch_size - ac.get_buffered_rows();
            let tail_rows = batch.num_rows().saturating_sub(remaining) % self.target_batch_size;
            if tail_rows != 0 && has_byte_view_columns(&batch) {
                // Arrow decides whether to compact payloads against the entire input.
                // Present the buffered tail separately so it does not pin the full input.
                let head_rows = batch.num_rows() - tail_rows;
                let tail =
                    compact_sparse_byte_view_record_batch(batch.slice(head_rows, tail_rows))?;
                ac.push_batch(batch.slice(0, head_rows))?;
                ac.push_batch(tail)?;
            } else {
                ac.push_batch(batch)?;
            }
            while let Some(rb) = ac.next_completed_batch() {
                self.completed
                    .push_back(ExecBatch::new(rb).compact_sparse_views()?);
            }
            return Ok(());
        }

        // General path: weighted or 0-column batches.
        let pending_rows = self
            .pending_rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| Error::SqlExec("ExecBatchCoalescer row count overflow".into()))?;
        let batch = if pending_rows < self.target_batch_size {
            batch.compact_sparse_views()?
        } else {
            batch
        };
        self.pending_rows = pending_rows;
        self.pending.push_back(batch);
        while self.pending_rows >= self.target_batch_size {
            self.flush_pending(self.target_batch_size)?;
        }
        Ok(())
    }

    fn flush_pending(&mut self, rows: usize) -> Result<()> {
        let mut remaining = rows;
        let mut parts = Vec::new();
        let mut tail = None;
        for batch in &self.pending {
            let taken = remaining.min(batch.num_rows());
            if taken < batch.num_rows() {
                parts.push(batch.slice(0, taken));
                let tail_rows = batch.num_rows() - taken;
                let remainder = batch.slice(taken, tail_rows);
                // Compact only the final retained remainder. Larger tails will be
                // split again by this push, so copying them here would repeat work.
                tail = Some(if tail_rows < self.target_batch_size {
                    remainder.compact_sparse_views()?
                } else {
                    remainder
                });
            } else {
                parts.push(batch.clone());
            }
            remaining -= taken;
            if remaining == 0 {
                break;
            }
        }
        debug_assert_eq!(remaining, 0);
        // Keep the accepted rows and counters intact until the chunk is ready.
        let chunk = ExecBatch::concat(&self.schema, &parts)?;
        self.pending.drain(..parts.len());
        if let Some(tail) = tail {
            self.pending.push_front(tail);
        }
        self.pending_rows -= rows;
        self.completed.push_back(chunk);
        Ok(())
    }

    /// Pop the next completed coalesced batch, if available.
    ///
    /// After an internal coalescing error, further output is unavailable and
    /// `finish()` will continue to return an error.
    #[inline]
    pub fn next_completed(&mut self) -> Option<ExecBatch> {
        if matches!(self.state, CoalescerState::Failed(_)) {
            return None;
        }
        self.completed.pop_front()
    }

    /// Flush any remaining buffered rows as a final partial batch, closing input.
    ///
    /// Repeated calls after success are no-ops. An internal error stays visible
    /// on subsequent calls.
    pub fn finish(&mut self) -> Result<()> {
        match &self.state {
            CoalescerState::Open => {}
            CoalescerState::Finished => return Ok(()),
            CoalescerState::Failed(reason) => return Err(Self::failed_error(reason)),
        }
        self.finish_buffered().map_err(|err| self.fail(err))?;
        self.state = CoalescerState::Finished;
        Ok(())
    }

    fn finish_buffered(&mut self) -> Result<()> {
        if let Some(ac) = &mut self.arrow_coalescer {
            ac.finish_buffered_batch()?;
            while let Some(rb) = ac.next_completed_batch() {
                if rb.num_rows() > 0 {
                    self.completed
                        .push_back(ExecBatch::new(rb).compact_sparse_views()?);
                }
            }
        } else if self.pending_rows > 0 {
            self.flush_pending(self.pending_rows)?;
        }
        Ok(())
    }

    fn fail(&mut self, err: Error) -> Error {
        self.state = CoalescerState::Failed(err.to_string());
        err
    }

    fn failed_error(reason: &str) -> Error {
        Error::SqlExec(format!("ExecBatchCoalescer failed: {reason}"))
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
    compact_owned_byte_view_record_batch(batch.clone())
}

/// Compact view payloads even when dense, for callers detaching from source pages.
pub(crate) fn compact_owned_byte_view_record_batch(batch: RecordBatch) -> Result<RecordBatch> {
    compact_byte_views(batch, true)
}

/// Compact sparse view columns before retaining a batch.
pub(crate) fn compact_sparse_byte_view_record_batch(batch: RecordBatch) -> Result<RecordBatch> {
    compact_byte_views(batch, false)
}

fn has_byte_view_columns(batch: &RecordBatch) -> bool {
    batch.schema_ref().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            ArrowDataType::Utf8View | ArrowDataType::BinaryView
        )
    })
}

fn compact_byte_views(batch: RecordBatch, force_payload: bool) -> Result<RecordBatch> {
    if !has_byte_view_columns(&batch) {
        return Ok(batch);
    }
    let (schema, mut columns, row_count) = batch.into_parts();
    for column in &mut columns {
        let compacted = match column.data_type() {
            ArrowDataType::Utf8View => compact_byte_view_array(
                column.as_any().downcast_ref::<StringViewArray>().unwrap(),
                force_payload,
            )?,
            ArrowDataType::BinaryView => compact_byte_view_array(
                column.as_any().downcast_ref::<BinaryViewArray>().unwrap(),
                force_payload,
            )?,
            _ => None,
        };
        if let Some(compacted) = compacted {
            *column = compacted;
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

fn compact_byte_view_array<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    force_payload: bool,
) -> Result<Option<ArrayRef>> {
    fn retained_bytes(buffer: &Buffer) -> usize {
        // Externally owned buffers may report a capacity of zero.
        buffer
            .capacity()
            .max(buffer.ptr_offset().saturating_add(buffer.len()))
    }

    let payload_bytes = array
        .data_buffers()
        .iter()
        .map(retained_bytes)
        .fold(0usize, usize::saturating_add);
    // Match Arrow's two-to-one cost threshold. The metadata floor avoids copying small
    // validity and view buffers just because of allocator rounding.
    let compact_payload = payload_bytes > 0
        && (force_payload || payload_bytes > array.total_buffer_bytes_used().saturating_mul(2));
    let view_bytes_limit = array.len().saturating_mul(size_of::<u128>() * 2).max(64);
    let null_bytes_limit = array.len().div_ceil(8).saturating_mul(2).max(64);
    let compact_nulls = array
        .nulls()
        .filter(|nulls| retained_bytes(nulls.buffer()) > null_bytes_limit);

    let compacted = compact_payload.then(|| array.gc());
    let source = compacted.as_ref().unwrap_or(array);
    let compact_views = retained_bytes(source.views().inner()) > view_bytes_limit;
    if !compact_views && compact_nulls.is_none() {
        return Ok(compacted.map(|array| Arc::new(array) as ArrayRef));
    }

    // Arrow GC can reuse inline view descriptors and the validity bitmap. Detach
    // these separately when their original allocation is much larger than the slice.
    let views = if compact_views {
        ScalarBuffer::from(source.views().as_ref().to_vec())
    } else {
        source.views().clone()
    };
    let nulls = if let Some(nulls) = compact_nulls {
        Some(NullBuffer::new(BooleanBuffer::collect_bool(
            array.len(),
            |i| nulls.is_valid(i),
        )))
    } else {
        source.nulls().cloned()
    };
    Ok(Some(Arc::new(GenericByteViewArray::<T>::try_new(
        views,
        Arc::clone(source.data_buffers()),
        nulls,
    )?)))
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
    DataType::from_arrow_type(dt).ok_or_else(|| {
        Error::Unsupported(format!("unsupported Arrow data type in fdb executor: {dt}"))
    })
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
/// Used at row boundaries (`ValuesSource`, `IndexScanSource`, and tests).
pub fn rows_to_record_batch(schema: &SchemaRef, rows: &[Vec<Value>]) -> Result<RecordBatch> {
    let n_rows = rows.len();
    let n_cols = schema.fields().len();
    for (r_idx, row) in rows.iter().enumerate() {
        if row.len() != n_cols {
            return Err(Error::InvalidSchema(format!(
                "row {r_idx} has {} values, expected {n_cols}",
                row.len()
            )));
        }
    }

    if n_cols == 0 {
        return zero_col_record_batch(Arc::clone(schema), n_rows);
    }
    if n_rows == 0 {
        for field in schema.fields() {
            arrow_type_to_fdb(field.data_type())?;
        }
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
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
    if array.is_null(row) || array.data_type() == &ArrowDataType::Null {
        return Ok(Value::Null);
    }
    Ok(ColumnReader::from_array(array)?.get(row))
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

        for (row, values) in out_rows.iter().enumerate() {
            for (col, expected) in values.iter().enumerate() {
                let actual = extract_value_at(eb.batch.column(col).as_ref(), row).unwrap();
                match (actual, expected) {
                    (Value::Float32(actual), Value::Float32(expected)) => {
                        assert_eq!(actual.to_bits(), expected.to_bits());
                    }
                    (Value::Float64(actual), Value::Float64(expected)) => {
                        assert_eq!(actual.to_bits(), expected.to_bits());
                    }
                    (actual, expected) => assert_eq!(&actual, expected),
                }
            }
        }
    }

    #[test]
    fn row_conversion_checks_schema_and_width_for_empty_shapes() {
        let schema = sample_schema();
        let unsupported = Arc::new(Schema::new(vec![Field::new(
            "date",
            ArrowDataType::Date32,
            true,
        )]));
        let no_fields = Arc::new(Schema::empty());
        assert!(matches!(
            rows_to_record_batch(&unsupported, &[]),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&unsupported, &[vec![Value::Null]]),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&schema, &[vec![Value::Null]]),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            rows_to_record_batch(&no_fields, &[vec![Value::Int64(1)]]),
            Err(Error::InvalidSchema(_))
        ));
        assert_eq!(rows_to_record_batch(&schema, &[]).unwrap().schema(), schema);
        assert_eq!(
            rows_to_record_batch(&no_fields, &[vec![], vec![]])
                .unwrap()
                .num_rows(),
            2
        );
    }

    #[test]
    fn scalar_extraction_handles_nulls_and_rejects_invalid_access() {
        let null = new_null_array(&ArrowDataType::Null, 1);
        assert_eq!(extract_value_at(null.as_ref(), 0).unwrap(), Value::Null);
        assert!(matches!(
            extract_value_at(null.as_ref(), 1),
            Err(Error::SqlExec(_))
        ));
        let unsupported = arrow_array::Date32Array::from(vec![Some(1), None]);
        assert!(matches!(
            extract_value_at(&unsupported, 0),
            Err(Error::Unsupported(_))
        ));
        assert_eq!(extract_value_at(&unsupported, 1).unwrap(), Value::Null);
    }

    #[test]
    fn schema_metadata_and_weighted_batch_accessors() {
        let schema = arrow_schema_from_metas(&[
            ColumnMeta::new("id", DataType::Int64, false),
            ColumnMeta::new("text", DataType::VarChar, true),
        ]);
        assert_eq!(
            schema,
            arrow_schema_from_types(&[
                ("id", DataType::Int64, false),
                ("text", DataType::VarChar, true),
            ])
        );
        let batch = ExecBatch::empty(schema.clone()).negate().unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert!(batch.weights_slice().unwrap().is_empty());
        assert_eq!(batch.into_record_batch().schema(), schema);
        assert!(matches!(
            ExecBatch::new_zero_column(2, Some(Int64Array::from(vec![1]))),
            Err(Error::InvalidSchema(_))
        ));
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
    fn take_checks_bounds_with_or_without_columns_or_weights() {
        let one_column = ExecBatch::new(
            rows_to_record_batch(
                &arrow_schema_from_types(&[("v", DataType::Int64, true)]),
                &[vec![Value::Int64(8)]],
            )
            .unwrap(),
        );
        let no_columns = ExecBatch::new_zero_column(1, None).unwrap();
        let nullable_indices = UInt32Array::from(vec![Some(0), None]);
        let out_of_bounds = UInt32Array::from(vec![1]);
        for batch in [one_column, no_columns] {
            let taken = batch.take(&nullable_indices).unwrap();
            assert_eq!(taken.num_columns(), batch.num_columns());
            assert_eq!(taken.num_rows(), 2);
            assert!(taken.weights.is_none());
            assert!(batch.take(&out_of_bounds).is_err());
            let weighted = batch.negate().unwrap();
            assert!(weighted.take(&out_of_bounds).is_err());
            assert!(weighted.take(&nullable_indices).is_err());
            let taken = weighted.take(&UInt32Array::from(vec![0, 0])).unwrap();
            assert_eq!(taken.weights_slice(), Some(&[-1, -1][..]));
        }
    }

    #[test]
    #[should_panic(expected = "ExecBatch slice range is out of bounds")]
    fn slice_rejects_ranges_that_overflow_usize() {
        ExecBatch::new_zero_column(1, None)
            .unwrap()
            .slice(1, usize::MAX);
    }

    #[test]
    fn concat_requires_matching_schema_and_valid_weights_before_shortcuts() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let metadata_schema = Arc::new(
            schema
                .as_ref()
                .clone()
                .with_metadata([("unit".to_string(), "count".to_string())]),
        );
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        let empty_schema = Arc::new(Schema::empty());
        for inputs in [vec![batch.clone()], vec![batch.clone(), batch.clone()]] {
            assert!(matches!(
                ExecBatch::concat(&empty_schema, &inputs),
                Err(Error::InvalidSchema(_))
            ));
            assert!(matches!(
                ExecBatch::concat(&metadata_schema, &inputs),
                Err(Error::InvalidSchema(_))
            ));
        }
        let malformed = ExecBatch {
            batch: batch.batch.clone(),
            weights: Some(Int64Array::from(vec![None])),
        };
        assert!(matches!(
            ExecBatch::concat(&schema, &[malformed]),
            Err(Error::InvalidSchema(_))
        ));
        let empty = ExecBatch::concat(&metadata_schema, &[]).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.schema(), metadata_schema);
    }

    #[test]
    fn coalescer_rejects_invalid_input_without_changing_buffered_rows() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let other_schema = arrow_schema_from_types(&[("other", DataType::Int64, false)]);
        let other =
            ExecBatch::new(rows_to_record_batch(&other_schema, &[vec![Value::Int64(7)]]).unwrap());
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        for accepted in [batch.clone(), batch.negate().unwrap()] {
            let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), 2);
            let weights = accepted.weights.clone();
            c.push(accepted).unwrap();
            assert!(matches!(
                c.push(other.clone()),
                Err(Error::InvalidSchema(_))
            ));
            assert!(matches!(
                c.push(ExecBatch::empty(Arc::clone(&other_schema))),
                Err(Error::InvalidSchema(_))
            ));
            let malformed = ExecBatch {
                batch: batch.batch.clone(),
                weights: Some(Int64Array::from(vec![1, 1])),
            };
            assert!(matches!(c.push(malformed), Err(Error::InvalidSchema(_))));
            assert!(c.next_completed().is_none());
            let out = c.finish_and_drain().unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].batch, batch.batch);
            assert_eq!(out[0].weights, weights);
        }
    }

    #[test]
    fn coalescer_stays_failed_and_preserves_pending_rows_on_assembly_error() {
        let accepted = ExecBatch::new_zero_column(1, None).unwrap();
        let mut c = ExecBatchCoalescer::new(accepted.schema(), 2);
        c.push(accepted.clone()).unwrap();

        // Force a failure in the private chunk assembly step after valid input.
        c.schema =
            Arc::new(Schema::empty().with_metadata([("unit".to_string(), "count".to_string())]));
        assert!(matches!(c.finish(), Err(Error::InvalidSchema(_))));
        assert_eq!(c.pending_rows, 1);
        assert_eq!(c.pending[0].batch, accepted.batch);
        assert!(c.next_completed().is_none());
        assert!(c.finish_and_drain().is_err());
        assert!(c.push(accepted).is_err());
    }

    #[test]
    fn coalescer_finish_closes_input_and_can_only_drain_once() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(8)]]).unwrap());
        for batch in [
            batch.clone(),
            batch.negate().unwrap(),
            ExecBatch::new_zero_column(1, None).unwrap(),
        ] {
            let mut c = ExecBatchCoalescer::new(batch.schema(), 2);
            c.push(batch.clone()).unwrap();
            c.finish().unwrap();
            c.finish().unwrap();
            assert!(c.push(batch.clone()).is_err());
            assert!(c.push(ExecBatch::empty(batch.schema())).is_err());
            let out = c.finish_and_drain().unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].batch, batch.batch);
            assert_eq!(out[0].weights, batch.weights);
            assert!(c.finish_and_drain().unwrap().is_empty());
        }
    }

    #[test]
    fn coalescer_clamps_zero_target_and_emits_full_general_chunks_immediately() {
        let batch = ExecBatch::new_zero_column(1, Some(Int64Array::from(vec![-2]))).unwrap();
        let mut c = ExecBatchCoalescer::new(batch.schema(), 0);
        assert_eq!(c.target_batch_size(), 1);
        c.push(batch).unwrap();
        let completed = c.next_completed().unwrap();
        assert_eq!(completed.num_rows(), 1);
        assert_eq!(completed.weights_slice(), Some(&[-2][..]));
        assert!(c.finish_and_drain().unwrap().is_empty());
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

    fn view_batch(tag: u8) -> ExecBatch {
        let schema = arrow_schema_from_types(&[
            ("text", DataType::VarChar, true),
            ("bytes", DataType::VarBytes, true),
        ]);
        let mut text = StringViewBuilder::with_capacity(1025).with_fixed_block_size(196_608);
        let mut bytes = BinaryViewBuilder::with_capacity(1025).with_fixed_block_size(196_608);
        text.append_value("inline");
        bytes.append_value([tag]);
        text.append_null();
        bytes.append_null();
        for i in 2u32..1025 {
            text.append_value(format!("{tag}-{i:04}-{}", "x".repeat(150)));
            let mut value = [tag; 160];
            value[..4].copy_from_slice(&i.to_le_bytes());
            bytes.append_value(value);
        }
        ExecBatch::new(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(text.finish()), Arc::new(bytes.finish())],
            )
            .unwrap(),
        )
    }

    fn view_columns(batch: &ExecBatch) -> (&StringViewArray, &BinaryViewArray) {
        let text = batch.batch.column(0).as_any().downcast_ref().unwrap();
        let bytes = batch.batch.column(1).as_any().downcast_ref().unwrap();
        (text, bytes)
    }

    fn retained_view_payloads(batch: &ExecBatch) -> [usize; 2] {
        let (text, bytes) = view_columns(batch);
        [text.data_buffers(), bytes.data_buffers()]
            .map(|buffers| buffers.iter().map(|buffer| buffer.capacity()).sum())
    }

    #[test]
    fn compact_views_reduces_pinned_buffer_size() {
        let batch = view_batch(b'a');
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(batch.num_rows(), |i| i < 3),
            None,
        );
        let filtered = batch.filter(&mask).unwrap();
        let compacted = filtered.compact_views().unwrap();
        assert_eq!(compacted.batch, filtered.batch);
        assert!(
            retained_view_payloads(&filtered)
                .iter()
                .all(|&n| n > 65_536)
        );
        assert!(retained_view_payloads(&compacted).iter().all(|&n| n < 1024));

        let inline = batch.slice(0, 2);
        let compacted = inline.clone().compact_sparse_views().unwrap();
        assert_eq!(compacted.batch, inline.batch);
        assert_eq!(retained_view_payloads(&compacted), [0, 0]);
        let (text, bytes) = view_columns(&compacted);
        assert!(text.views().inner().capacity() <= 64);
        assert!(bytes.views().inner().capacity() <= 64);
        assert!(text.nulls().unwrap().buffer().capacity() <= 64);
        assert!(bytes.nulls().unwrap().buffer().capacity() <= 64);

        let dense = batch.clone().compact_sparse_views().unwrap();
        for (old, new) in batch.batch.columns().iter().zip(dense.batch.columns()) {
            assert!(Arc::ptr_eq(old, new));
        }
    }

    #[test]
    fn concat_compacts_independent_sparse_view_allocations() {
        let left = view_batch(b'a').slice(50, 1);
        let right = view_batch(b'b').slice(51, 1);
        let (left_text, left_bytes) = view_columns(&left);
        let (right_text, right_bytes) = view_columns(&right);
        assert_ne!(
            left_text.data_buffers()[0].as_ptr(),
            right_text.data_buffers()[0].as_ptr()
        );
        assert_ne!(
            left_bytes.data_buffers()[0].as_ptr(),
            right_bytes.data_buffers()[0].as_ptr()
        );
        let schema = left.schema();
        for inputs in [&[left.clone()][..], &[left, right][..]] {
            let mut expected = Vec::new();
            for input in inputs {
                input.append_rows(&mut expected).unwrap();
            }
            let output = ExecBatch::concat(&schema, inputs).unwrap();
            let mut actual = Vec::new();
            output.append_rows(&mut actual).unwrap();
            assert_eq!(actual, expected);
            assert!(retained_view_payloads(&output).iter().all(|&n| n < 1024));
        }
    }

    #[test]
    fn coalescer_bounds_view_retention_for_full_and_partial_chunks() {
        for weighted in [false, true] {
            let batch = view_batch(b'a');
            let batch = if weighted {
                batch.negate().unwrap()
            } else {
                batch
            };
            let mut coalescer = ExecBatchCoalescer::new(batch.schema(), 128);
            coalescer.push(batch.clone()).unwrap();

            for offset in (0..1024).step_by(128) {
                let full = coalescer.next_completed().unwrap();
                let input = batch.slice(offset, 128);
                assert_eq!(full.batch, input.batch);
                assert_eq!(full.weights, input.weights);
                assert!(retained_view_payloads(&full).iter().all(|&n| n < 46_000));
            }
            assert!(coalescer.next_completed().is_none());
            if weighted {
                let tail = coalescer.pending.front().unwrap();
                assert!(retained_view_payloads(tail).iter().all(|&n| n < 1024));
            }

            let partial = coalescer.finish_and_drain().unwrap().pop().unwrap();
            let input = batch.slice(1024, 1);
            assert_eq!(partial.batch, input.batch);
            assert_eq!(partial.weights, input.weights);
            assert!(retained_view_payloads(&partial).iter().all(|&n| n < 1024));
        }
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
