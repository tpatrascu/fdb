//! Wait-free Apache Arrow vectorized scan & compute engine over PAX leaf pages,
//! plus storage-native MVCC `diff_zset` batch extraction.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringViewArray, UInt32Array, UInt64Array,
};
use arrow_arith::aggregate;
use arrow_ord::cmp;
use arrow_select::{filter, take};

use crate::btree::{TableHandle, collect_leaves_in_range};
use crate::dbsp::zset::ArrowZSetBatch;
use crate::error::{Error, Result};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::pax_leaf::PaxLeafRef;
use crate::storage::buffer_pool::BufferPool;
use crate::types::{PageId, RowId, Value};

/// Zero-copy Apache Arrow batch projected directly from a PAX leaf page's CoW `Buffer`,
/// paired with its MVCC visibility `BooleanArray` and compact `SelectionVector`.
#[derive(Debug, Clone)]
pub struct ArrowPaxBatch {
    pub page_id: PageId,
    /// Full-page Arrow `RecordBatch` (length = `slot_capacity`) backed zero-copy by the page's `Buffer`.
    pub raw_batch: RecordBatch,
    /// MVCC visibility mask (`len == slot_capacity`) ready for `arrow_select::filter::filter_record_batch`.
    pub visibility: BooleanArray,
    /// Compact selection vector of visible slot indices (`0..slot_capacity`).
    pub selection: Vec<u16>,
}

impl ArrowPaxBatch {
    #[inline]
    pub fn visible_count(&self) -> usize {
        self.selection.len()
    }

    /// Materialize a dense Arrow `RecordBatch` containing only MVCC-visible rows.
    pub fn filter_visible(&self) -> Result<RecordBatch> {
        if self.selection.is_empty() {
            return Ok(RecordBatch::new_empty(self.raw_batch.schema()));
        }
        Ok(filter::filter_record_batch(&self.raw_batch, &self.visibility)?)
    }

    /// Filter this batch using both MVCC visibility and an Arrow `ColumnPredicate` in one pass.
    pub fn filter_with_predicate(&self, pred: &ColumnPredicate) -> Result<RecordBatch> {
        if self.selection.is_empty() {
            return Ok(RecordBatch::new_empty(self.raw_batch.schema()));
        }
        let pred_mask = pred.eval(&self.raw_batch)?;
        let combined = arrow_arith::boolean::and(&self.visibility, &pred_mask)?;
        Ok(filter::filter_record_batch(&self.raw_batch, &combined)?)
    }
}

/// Wait-free zero-copy scan returning one `ArrowPaxBatch` per PAX leaf overlapping `range`.
///
/// Each page's buffer pool latch is held only for an O(1) `arrow_buffer::Buffer::clone()` and
/// released before projecting the `RecordBatch` or evaluating visibility.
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
    let schema = table.schema_snapshot();
    let leaf_ids = collect_leaves_in_range(bp, table, range.clone())?;
    let ovf_reader = bp.overflow_store();
    let mut out = Vec::with_capacity(leaf_ids.len());

    for leaf_id in leaf_ids {
        // O(1) atomic refcount bump; page latch released immediately!
        let page_buf = bp.fetch_arrow_snapshot(leaf_id)?;
        let leaf = PaxLeafRef::new(page_buf.as_slice())?;
        let mut vis = txn_mgr.build_visibility(&leaf, snap);

        // Trim boundary leaves to exact `range.start..range.end`.
        let needs_range_trim = leaf.min_key() < range.start || leaf.max_key() > range.end;
        if needs_range_trim && !vis.selection.is_empty() {
            let row_ids = leaf.row_ids();
            let cap = leaf.slot_capacity();
            let mut filtered_sel = Vec::with_capacity(vis.selection.len());
            let mut filtered_bm = vec![0u64; leaf.bitmap_words()];
            for &s in &vis.selection {
                let rid = RowId(row_ids[s as usize]);
                if rid >= range.start && rid < range.end {
                    filtered_sel.push(s);
                    crate::page::pax_leaf::bitmap_set(&mut filtered_bm, s as usize);
                }
            }
            let buf = arrow_buffer::Buffer::from_vec(filtered_bm.clone());
            vis.arrow_mask =
                BooleanArray::new(arrow_buffer::BooleanBuffer::new(buf, 0, cap), None);
            vis.selection = filtered_sel;
            vis.bitmap = filtered_bm;
        }

        if vis.selection.is_empty() {
            continue;
        }

        let raw_batch = leaf.to_arrow_record_batch(
            &page_buf,
            &schema,
            projection,
            include_row_id,
            include_weight,
            &ovf_reader,
        )?;
        out.push(ArrowPaxBatch {
            page_id: leaf_id,
            raw_batch,
            visibility: vis.arrow_mask,
            selection: vis.selection,
        });
    }

    Ok(out)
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
    let schema = table.schema_snapshot();
    let leaf_ids = collect_leaves_in_range(bp, table, RowId(0)..RowId(u64::MAX))?;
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
        let indices = UInt32Array::from(diff.slots);
        let taken = take::take_record_batch(&raw_batch, &indices)?;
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
        match self {
            ColumnPredicate::IsNull { col } => {
                let arr = batch.column(*col);
                Ok(arrow_arith::boolean::is_null(arr)?)
            }
            ColumnPredicate::IsNotNull { col } => {
                let arr = batch.column(*col);
                Ok(arrow_arith::boolean::is_not_null(arr)?)
            }
            ColumnPredicate::And(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::and(&ma, &mb)?)
            }
            ColumnPredicate::Or(a, b) => {
                let ma = a.eval(batch)?;
                let mb = b.eval(batch)?;
                Ok(arrow_arith::boolean::or(&ma, &mb)?)
            }
            ColumnPredicate::Eq { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Eq),
            ColumnPredicate::Ne { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Ne),
            ColumnPredicate::Lt { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Lt),
            ColumnPredicate::Le { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Le),
            ColumnPredicate::Gt { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Gt),
            ColumnPredicate::Ge { col, value } => eval_cmp(batch.column(*col), value, CmpOp::Ge),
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
        Value::Int64(v) | Value::Timestamp(v) => apply(col, &Int64Array::new_scalar(*v)),
        Value::UInt64(v) => apply(col, &UInt64Array::new_scalar(*v)),
        Value::Float32(v) => apply(col, &Float32Array::new_scalar(*v)),
        Value::Float64(v) => apply(col, &Float64Array::new_scalar(*v)),
        Value::VarChar(s) => apply(col, &StringViewArray::new_scalar(s.as_str())),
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
