//! Apache Arrow vectorized scans and compute over PAX leaf pages,
//! plus storage-native MVCC `diff_zset` batch extraction.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, RecordBatchOptions, StringViewArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_arith::aggregate;
use arrow_ord::cmp;
use arrow_schema::{DataType, TimeUnit};
use arrow_select::filter;

use crate::btree::{TableHandle, collect_leaves_locked};
use crate::dbsp::zset::ArrowZSetBatch;
use crate::error::{Error, Result};
use crate::mvcc::hint_sweeper::HintSweeper;
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::pax_leaf::PaxLeafRef;
use crate::storage::buffer_pool::BufferPool;
use crate::types::{PageId, RowId, Value};

/// Dense Apache Arrow batch containing the rows visible to the scan.
#[derive(Debug, Clone)]
pub struct ArrowPaxBatch {
    pub page_id: PageId,
    batch: RecordBatch,
}

impl ArrowPaxBatch {
    #[inline]
    pub fn visible_count(&self) -> usize {
        self.batch.num_rows()
    }

    /// Return the dense batch of MVCC-visible rows.
    pub fn filter_visible(&self) -> Result<RecordBatch> {
        Ok(self.batch.clone())
    }

    /// Apply a predicate to the MVCC-visible rows.
    pub fn filter_with_predicate(&self, pred: &ColumnPredicate) -> Result<RecordBatch> {
        let mask = pred.eval(&self.batch)?;
        Ok(filter::filter_record_batch(&self.batch, &mask)?)
    }
}

/// Copy selected values, including varlen payloads, out of the private page buffer.
fn copy_selected_rows(
    batch: &RecordBatch,
    slots: impl Iterator<Item = usize>,
) -> Result<RecordBatch> {
    let slots: Vec<_> = slots.collect();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for column in batch.columns() {
        macro_rules! copy_column {
            ($array:ty) => {{
                let source = column.as_any().downcast_ref::<$array>().unwrap();
                let values = slots
                    .iter()
                    .map(|&slot| (!source.is_null(slot)).then(|| source.value(slot)));
                Arc::new(<$array>::from_iter(values)) as ArrayRef
            }};
        }

        let detached = match column.data_type() {
            DataType::Boolean => copy_column!(BooleanArray),
            DataType::Int32 => copy_column!(Int32Array),
            DataType::Int64 => copy_column!(Int64Array),
            DataType::UInt64 => copy_column!(UInt64Array),
            DataType::Float32 => copy_column!(Float32Array),
            DataType::Float64 => copy_column!(Float64Array),
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                copy_column!(TimestampMicrosecondArray)
            }
            DataType::Utf8View => copy_column!(StringViewArray),
            DataType::BinaryView => copy_column!(BinaryViewArray),
            other => {
                return Err(Error::Unsupported(format!(
                    "cannot project Arrow type {other}"
                )));
            }
        };
        columns.push(detached);
    }

    let options = RecordBatchOptions::new().with_row_count(Some(slots.len()));
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &options,
    )?)
}

/// Scan the visible rows in the half-open row ID range.
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    include_weight: bool,
    snap: &Snapshot,
) -> Result<Vec<ArrowPaxBatch>> {
    scan_arrow_batches_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        include_weight,
        snap,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    include_weight: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
) -> Result<Vec<ArrowPaxBatch>> {
    let _structure = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let leaf_ids = collect_leaves_locked(bp, table, range.clone())?;
    let ovf_reader = bp.overflow_store();
    let mut out = Vec::with_capacity(leaf_ids.len());

    for leaf_id in leaf_ids {
        let (batch_opt, has_unhinted_committed) = {
            // O(1) atomic refcount bump; page latch released immediately!
            let page_buf = bp.fetch_arrow_snapshot(leaf_id)?;
            let leaf = PaxLeafRef::new(page_buf.as_slice())?;
            let mut vis = txn_mgr.build_visibility(&leaf, snap);
            if leaf.min_key() < range.start || leaf.max_key() > range.end {
                let row_ids = leaf.row_ids();
                vis.selection
                    .retain(|&slot| range.contains(&RowId(row_ids[usize::from(slot)])));
            }
            let batch_opt = if vis.selection.is_empty() {
                None
            } else {
                let raw_batch = leaf.to_arrow_record_batch(
                    &page_buf,
                    &schema,
                    projection,
                    include_row_id,
                    include_weight,
                    &ovf_reader,
                )?;
                Some(copy_selected_rows(
                    &raw_batch,
                    vis.selection.into_iter().map(usize::from),
                )?)
            };
            (batch_opt, vis.has_unhinted_committed)
        };
        // `page_buf` is dropped above so quiet scans see `strong_count == 1` (zero CoW!).
        if has_unhinted_committed
            && let Some(sweeper) = hint_sweeper
        {
            sweeper.on_quiet_scan_leaf(leaf_id);
        }
        if let Some(batch) = batch_opt {
            out.push(ArrowPaxBatch {
                page_id: leaf_id,
                batch,
            });
        }
    }

    Ok(out)
}

/// Stream visible rows leaf-by-leaf over `range`, calling `on_batch` for each non-empty leaf.
/// Returning `Ok(false)` from `on_batch` stops the scan early (e.g. for `LIMIT` queries).
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches_streaming(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    include_weight: bool,
    snap: &Snapshot,
    on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    scan_arrow_batches_streaming_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        include_weight,
        snap,
        None,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_streaming_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    include_weight: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    mut on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    let _structure = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let leaf_ids = collect_leaves_locked(bp, table, range.clone())?;
    let ovf_reader = bp.overflow_store();

    for leaf_id in leaf_ids {
        let (batch_opt, has_unhinted_committed) = {
            let page_buf = bp.fetch_arrow_snapshot(leaf_id)?;
            let leaf = PaxLeafRef::new(page_buf.as_slice())?;
            let mut vis = txn_mgr.build_visibility(&leaf, snap);
            if leaf.min_key() < range.start || leaf.max_key() > range.end {
                let row_ids = leaf.row_ids();
                vis.selection
                    .retain(|&slot| range.contains(&RowId(row_ids[usize::from(slot)])));
            }
            let batch_opt = if vis.selection.is_empty() {
                None
            } else {
                let raw_batch = leaf.to_arrow_record_batch(
                    &page_buf,
                    &schema,
                    projection,
                    include_row_id,
                    include_weight,
                    &ovf_reader,
                )?;
                Some(copy_selected_rows(
                    &raw_batch,
                    vis.selection.into_iter().map(usize::from),
                )?)
            };
            (batch_opt, vis.has_unhinted_committed)
        };
        if has_unhinted_committed
            && let Some(sweeper) = hint_sweeper
        {
            sweeper.on_quiet_scan_leaf(leaf_id);
        }
        if let Some(batch) = batch_opt {
            let keep_going = on_batch(ArrowPaxBatch {
                page_id: leaf_id,
                batch,
            })?;
            if !keep_going {
                break;
            }
        }
    }

    Ok(())
}

/// Storage-native DBSP MVCC delta extractor: scans PAX leaves over `(from_ts, to_ts]` and
/// yields columnar `ArrowZSetBatch`es (`RecordBatch` + `Int64Array` signed delta weights).
pub fn diff_zset_batches(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    from_ts: u64,
    to_ts: u64,
    projection: Option<&[usize]>,
    include_row_id: bool,
) -> Result<Vec<ArrowZSetBatch>> {
    if to_ts <= from_ts {
        return Ok(Vec::new());
    }
    let _structure = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let leaf_ids = collect_leaves_locked(bp, table, RowId(0)..RowId(u64::MAX))?;
    let ovf_reader = bp.overflow_store();
    let mut out = Vec::new();

    for leaf_id in leaf_ids {
        let page_buf = bp.fetch_arrow_snapshot(leaf_id)?;
        let leaf = PaxLeafRef::new(page_buf.as_slice())?;
        let diff = txn_mgr.build_diff_weights(&leaf, from_ts, to_ts);
        if diff.slots.is_empty() {
            continue;
        }
        let raw_batch = leaf.to_arrow_record_batch(
            &page_buf,
            &schema,
            projection,
            include_row_id,
            false,
            &ovf_reader,
        )?;
        let taken =
            copy_selected_rows(&raw_batch, diff.slots.into_iter().map(|slot| slot as usize))?;
        let weights = Int64Array::from(diff.weights);
        out.push(ArrowZSetBatch::new(taken, weights)?);
    }

    Ok(out)
}

/// Composable Arrow vectorized predicate operating directly on `RecordBatch` columns.
#[derive(Debug, Clone)]
pub enum ColumnPredicate {
    Eq { col: usize, value: Value },
    Ne { col: usize, value: Value },
    Lt { col: usize, value: Value },
    Le { col: usize, value: Value },
    Gt { col: usize, value: Value },
    Ge { col: usize, value: Value },
    IsNull { col: usize },
    IsNotNull { col: usize },
    And(Box<ColumnPredicate>, Box<ColumnPredicate>),
    Or(Box<ColumnPredicate>, Box<ColumnPredicate>),
}

impl ColumnPredicate {
    pub fn eval(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let column = |index: usize| {
            batch.columns().get(index).ok_or_else(|| {
                Error::InvalidSchema(format!("predicate column {index} is out of bounds"))
            })
        };
        match self {
            ColumnPredicate::IsNull { col } => {
                let arr = column(*col)?;
                Ok(arrow_arith::boolean::is_null(arr)?)
            }
            ColumnPredicate::IsNotNull { col } => {
                let arr = column(*col)?;
                Ok(arrow_arith::boolean::is_not_null(arr)?)
            }
            ColumnPredicate::And(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::and_kleene(&ma, &mb)?)
            }
            ColumnPredicate::Or(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::or_kleene(&ma, &mb)?)
            }
            ColumnPredicate::Eq { col, value } => eval_cmp(column(*col)?, value, CmpOp::Eq),
            ColumnPredicate::Ne { col, value } => eval_cmp(column(*col)?, value, CmpOp::Ne),
            ColumnPredicate::Lt { col, value } => eval_cmp(column(*col)?, value, CmpOp::Lt),
            ColumnPredicate::Le { col, value } => eval_cmp(column(*col)?, value, CmpOp::Le),
            ColumnPredicate::Gt { col, value } => eval_cmp(column(*col)?, value, CmpOp::Gt),
            ColumnPredicate::Ge { col, value } => eval_cmp(column(*col)?, value, CmpOp::Ge),
        }
    }
}

#[derive(Clone, Copy)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

fn eval_cmp(col: &Arc<dyn Array>, val: &Value, op: CmpOp) -> Result<BooleanArray> {
    let apply = |lhs: &dyn arrow_array::Datum, rhs: &dyn arrow_array::Datum| -> Result<BooleanArray> {
        let res = match op {
            CmpOp::Eq => cmp::eq(lhs, rhs)?,
            CmpOp::Ne => cmp::neq(lhs, rhs)?,
            CmpOp::Lt => cmp::lt(lhs, rhs)?,
            CmpOp::Le => cmp::lt_eq(lhs, rhs)?,
            CmpOp::Gt => cmp::gt(lhs, rhs)?,
            CmpOp::Ge => cmp::gt_eq(lhs, rhs)?,
        };
        Ok(res)
    };
    match val {
        Value::Bool(v) => apply(col, &BooleanArray::new_scalar(*v)),
        Value::Int32(v) => apply(col, &Int32Array::new_scalar(*v)),
        Value::Int64(v) => apply(col, &Int64Array::new_scalar(*v)),
        Value::Timestamp(v) => apply(col, &TimestampMicrosecondArray::new_scalar(*v)),
        Value::UInt64(v) => apply(col, &UInt64Array::new_scalar(*v)),
        Value::Float32(v) => apply(col, &Float32Array::new_scalar(*v)),
        Value::Float64(v) => apply(col, &Float64Array::new_scalar(*v)),
        Value::VarChar(s) => apply(col, &StringViewArray::new_scalar(s.as_str())),
        Value::VarBytes(bytes) => apply(col, &BinaryViewArray::new_scalar(bytes.as_slice())),
        _ => Err(Error::Unsupported(format!(
            "predicate comparison unsupported for {:?}",
            val.type_name()
        ))),
    }
}

/// Vectorized aggregation summary computed directly via Apache Arrow compute kernels.
#[derive(Debug, Clone, Default)]
pub struct NumericAggSummary {
    pub count: u64,
    pub sum_i64: i64,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub sum_f64: f64,
    pub min_f64: Option<f64>,
    pub max_f64: Option<f64>,
}

/// Compute vectorized `count` / `sum` / `min` / `max` over an `Int64` column across `ArrowPaxBatch`es
/// using optional `ColumnPredicate` pushdown and Arrow compute kernels.
pub fn aggregate_i64_batches(
    batches: &[ArrowPaxBatch],
    col_idx: usize,
    predicate: Option<&ColumnPredicate>,
) -> Result<NumericAggSummary> {
    let mut out = NumericAggSummary::default();
    for b in batches {
        let filtered = match predicate {
            Some(p) => b.filter_with_predicate(p)?,
            None => b.filter_visible()?,
        };
        if filtered.num_rows() == 0 {
            continue;
        }
        let arr = filtered
            .column(col_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::TypeMismatch {
                column: format!("col[{col_idx}]"),
                expected: "INT64",
                actual: "other",
            })?;
        let non_null = (arr.len() - arr.null_count()) as u64;
        if non_null == 0 {
            continue;
        }
        out.count += non_null;
        if let Some(s) = aggregate::sum(arr) {
            out.sum_i64 += s;
        }
        if let Some(mn) = aggregate::min(arr) {
            out.min_i64 = Some(out.min_i64.map_or(mn, |cur| cur.min(mn)));
        }
        if let Some(mx) = aggregate::max(arr) {
            out.max_i64 = Some(out.max_i64.map_or(mx, |cur| cur.max(mx)));
        }
    }
    Ok(out)
}

/// Compute vectorized `count` / `sum` / `min` / `max` over a `Float64` column across `ArrowPaxBatch`es.
pub fn aggregate_f64_batches(
    batches: &[ArrowPaxBatch],
    col_idx: usize,
    predicate: Option<&ColumnPredicate>,
) -> Result<NumericAggSummary> {
    let mut out = NumericAggSummary::default();
    for b in batches {
        let filtered = match predicate {
            Some(p) => b.filter_with_predicate(p)?,
            None => b.filter_visible()?,
        };
        if filtered.num_rows() == 0 {
            continue;
        }
        let arr = filtered
            .column(col_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Error::TypeMismatch {
                column: format!("col[{col_idx}]"),
                expected: "FLOAT64",
                actual: "other",
            })?;
        let non_null = (arr.len() - arr.null_count()) as u64;
        if non_null == 0 {
            continue;
        }
        out.count += non_null;
        if let Some(s) = aggregate::sum(arr) {
            out.sum_f64 += s;
        }
        if let Some(mn) = aggregate::min(arr) {
            out.min_f64 = Some(out.min_f64.map_or(mn, |cur| cur.min(mn)));
        }
        if let Some(mx) = aggregate::max(arr) {
            out.max_f64 = Some(out.max_f64.map_or(mx, |cur| cur.max(mx)));
        }
    }
    Ok(out)
}
