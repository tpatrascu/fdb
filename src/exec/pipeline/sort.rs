//! Vectorized `SortSink` (full in-memory sort) and O(k) `TopKSink` (bounded per-worker
//! binary max-heap with periodic compaction), using `src/index/key.rs` order-preserving keys.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_sparse_byte_view_record_batch, zero_col_record_batch};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::concat_record_batches;
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::expr::sql_compare;
use crate::types::Value;

/// Compiled sort key specification for `SortSink`, `TopKSink`, and `WindowSink`.
#[derive(Debug, Clone)]
pub struct SortKeySpec {
    pub expr: VecExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

/// Evaluate sort keys and sort row indices `0..batch.num_rows()` stably.
///
/// Uses order-preserving encoded byte keys when all sort columns are uniform Arrow arrays/scalars
/// (fast path), falling back to `sql_compare` when any sort column is `ColumnarValue::Dynamic`.
pub(crate) fn sort_batch_indices(
    batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
) -> Result<Vec<u32>> {
    let n = batch.num_rows();
    let mut indices: Vec<u32> = (0..n as u32).collect();
    if n <= 1 || order_by.is_empty() {
        return Ok(indices);
    }

    let mut evaled = Vec::with_capacity(order_by.len());
    let mut has_dynamic = false;
    for ob in order_by {
        let cv = ob.expr.eval(batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        evaled.push(cv);
    }

    if !has_dynamic {
        let mut row_keys = vec![Vec::with_capacity(order_by.len() * 10); n];
        for (cv, ob) in evaled.iter().zip(order_by.iter()) {
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
        }
        indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
        return Ok(indices);
    }

    // Rare fallback when a sort key is `ColumnarValue::Dynamic` (mixed-type CASE).
    let mut sort_err: Option<Error> = None;
    indices.sort_by(|&a, &b| {
        if sort_err.is_some() {
            return Ordering::Equal;
        }
        for (cv, ob) in evaled.iter().zip(order_by.iter()) {
            let va = match cv.value_at(a as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            let vb = match cv.value_at(b as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            let ord = match compare_sort_values(&va, &vb, ob.asc, ob.nulls_first) {
                Ok(o) => o,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
    if let Some(e) = sort_err {
        return Err(e);
    }
    Ok(indices)
}

#[inline]
pub(crate) fn compare_sort_values(
    va: &Value,
    vb: &Value,
    asc: bool,
    nulls_first: bool,
) -> Result<Ordering> {
    Ok(match (va, vb) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, Value::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ => match sql_compare(va, vb)? {
            Some(o) => {
                if asc {
                    o
                } else {
                    o.reverse()
                }
            }
            None => Ordering::Equal,
        },
    })
}

fn gather_sorted_batches(
    full_batch: &RecordBatch,
    schema: &SchemaRef,
    indices: &[u32],
    chunk_size: usize,
) -> Result<Vec<ExecBatch>> {
    if indices.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(indices.len().div_ceil(chunk_size));
    for slice in indices.chunks(chunk_size) {
        let rb = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), slice.len())?
        } else {
            let idx_arr = UInt32Array::from(slice.to_vec());
            take::take_record_batch(full_batch, &idx_arr)?
        };
        let batch = ExecBatch::new(rb);
        out.push(if indices.len() < full_batch.num_rows() {
            batch.compact_sparse_views()?
        } else {
            batch
        });
    }
    Ok(out)
}

// =========================================================================
// SortSink (Unbounded ORDER BY)
// =========================================================================

/// Vectorized full-sort pipeline breaker writing sorted chunks into a [`SpoolBuffer`].
pub struct SortSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    staged: Mutex<Vec<RecordBatch>>,
    output: Arc<SpoolBuffer>,
}

impl SortSink {
    pub fn new(schema: SchemaRef, order_by: Vec<SortKeySpec>, output: Arc<SpoolBuffer>) -> Self {
        Self {
            schema,
            order_by,
            staged: Mutex::new(Vec::new()),
            output,
        }
    }
}

impl PipelineSink for SortSink {
    type LocalState = Vec<RecordBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if !batch.is_empty() {
            local.push(compact_sparse_byte_view_record_batch(batch.batch)?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.staged.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let staged = std::mem::take(&mut *self.staged.lock().unwrap());
        if staged.is_empty() {
            self.output.seal();
            return Ok(());
        }
        let full = concat_record_batches(&self.schema, &staged)?;
        let indices = sort_batch_indices(&full, &self.order_by, ctx.params)?;
        let batches =
            gather_sorted_batches(&full, &self.schema, &indices, ctx.target_batch_size())?;
        self.output.push_batches(batches);
        self.output.seal();
        Ok(())
    }
}

// =========================================================================
// TopKSink (O(k) Bounded Max-Heap for ORDER BY ... LIMIT k [OFFSET o])
// =========================================================================

#[derive(Clone, Eq, PartialEq)]
struct TopKEntry {
    key: Vec<u8>,
    batch_idx: u32,
    row_idx: u32,
}

impl Ord for TopKEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on `key`: worst (largest) entry sits at `heap.peek()` for O(1) rejection.
        self.key
            .cmp(&other.key)
            .then_with(|| self.batch_idx.cmp(&other.batch_idx))
            .then_with(|| self.row_idx.cmp(&other.row_idx))
    }
}

impl PartialOrd for TopKEntry {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub struct TopKLocal {
    batches: Vec<RecordBatch>,
    retained_rows: usize,
    heap: BinaryHeap<TopKEntry>,
    /// Set if any sort key returned `ColumnarValue::Dynamic` (falls back to full sort).
    fallback_dynamic: bool,
}

impl TopKLocal {
    fn new(_cap: usize) -> Self {
        Self {
            batches: Vec::new(),
            retained_rows: 0,
            heap: BinaryHeap::new(),
            fallback_dynamic: false,
        }
    }

    /// Compact dead rows out of `self.batches` so retained memory stays strictly O(k).
    fn compact(&mut self, schema: &SchemaRef) -> Result<()> {
        if self.heap.is_empty() {
            self.batches.clear();
            self.retained_rows = 0;
            return Ok(());
        }
        let entries: Vec<TopKEntry> = self.heap.drain().collect();
        let compacted = gather_entries_into_batch(schema, &self.batches, &entries)?;
        self.batches.clear();
        self.retained_rows = compacted.num_rows();
        self.batches.push(compacted);
        for (new_row, mut entry) in entries.into_iter().enumerate() {
            entry.batch_idx = 0;
            entry.row_idx = new_row as u32;
            self.heap.push(entry);
        }
        Ok(())
    }

    fn into_surviving_batch(self, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        if self.fallback_dynamic {
            if self.batches.is_empty() {
                return Ok(None);
            }
            return Ok(Some(concat_record_batches(schema, &self.batches)?));
        }
        if self.heap.is_empty() {
            return Ok(None);
        }
        let entries: Vec<TopKEntry> = self.heap.into_vec();
        Ok(Some(gather_entries_into_batch(
            schema,
            &self.batches,
            &entries,
        )?))
    }
}

fn gather_entries_into_batch(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    entries: &[TopKEntry],
) -> Result<RecordBatch> {
    if entries.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(schema), entries.len());
    }
    if batches.len() == 1 {
        let idx = UInt32Array::from(entries.iter().map(|e| e.row_idx).collect::<Vec<_>>());
        return compact_sparse_byte_view_record_batch(take::take_record_batch(&batches[0], &idx)?);
    }
    // Group rows by batch index (preserving `entries` order via a single concat + take).
    let mut offsets = Vec::with_capacity(batches.len());
    let mut total = 0u32;
    for b in batches {
        offsets.push(total);
        total += b.num_rows() as u32;
    }
    let full = concat_record_batches(schema, batches)?;
    let global_idx: Vec<u32> = entries
        .iter()
        .map(|e| offsets[e.batch_idx as usize] + e.row_idx)
        .collect();
    let idx_arr = UInt32Array::from(global_idx);
    compact_sparse_byte_view_record_batch(take::take_record_batch(&full, &idx_arr)?)
}

/// Fused `ORDER BY ... LIMIT k [OFFSET o]` breaker keeping strictly O(k + o) surviving rows
/// per worker via a bounded binary max-heap.
pub struct TopKSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    heap_cap: usize,
    staged: Mutex<(Vec<RecordBatch>, bool)>,
    output: Arc<SpoolBuffer>,
}

impl TopKSink {
    pub fn new(
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        offset: usize,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        let heap_cap = offset.saturating_add(limit);
        Self {
            schema,
            order_by,
            limit,
            offset,
            heap_cap,
            staged: Mutex::new((Vec::new(), false)),
            output,
        }
    }
}

impl PipelineSink for TopKSink {
    type LocalState = TopKLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(TopKLocal::new(self.heap_cap))
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if self.limit == 0 {
            return Ok(false);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        if local.fallback_dynamic || self.heap_cap == usize::MAX {
            local.fallback_dynamic = true;
            local
                .batches
                .push(compact_sparse_byte_view_record_batch(batch.batch)?);
            return Ok(true);
        }

        let mut evaled = Vec::with_capacity(self.order_by.len());
        let mut has_dynamic = false;
        for ob in &self.order_by {
            let cv = ob.expr.eval(&batch.batch, ctx.params)?;
            if matches!(cv, ColumnarValue::Dynamic(_)) {
                has_dynamic = true;
            }
            evaled.push(cv);
        }

        if has_dynamic {
            local.fallback_dynamic = true;
            local
                .batches
                .push(compact_sparse_byte_view_record_batch(batch.batch)?);
            return Ok(true);
        }

        let mut row_keys = vec![Vec::with_capacity(self.order_by.len() * 10); n];
        for (cv, ob) in evaled.iter().zip(self.order_by.iter()) {
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut row_keys)?;
        }

        let batch_idx = local.batches.len() as u32;
        let mut accepted_any = false;
        for (row_idx, key) in row_keys.into_iter().enumerate() {
            if local.heap.len() < self.heap_cap {
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx: row_idx as u32,
                });
                accepted_any = true;
            } else if let Some(worst) = local.heap.peek()
                && key < worst.key
            {
                local.heap.pop();
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx: row_idx as u32,
                });
                accepted_any = true;
            }
        }

        if accepted_any {
            local
                .batches
                .push(compact_sparse_byte_view_record_batch(batch.batch)?);
            local.retained_rows += n;
            let compact_threshold = self.heap_cap.saturating_mul(4).max(4096);
            if local.retained_rows > compact_threshold {
                local.compact(&self.schema)?;
            }
        }

        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        let is_dyn = local.fallback_dynamic;
        if let Some(surviving) = local.into_surviving_batch(&self.schema)? {
            let mut guard = self.staged.lock().unwrap();
            guard.0.push(surviving);
            guard.1 |= is_dyn;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if self.limit == 0 {
            self.output.seal();
            return Ok(());
        }
        let (staged, _) = {
            let mut g = self.staged.lock().unwrap();
            (std::mem::take(&mut g.0), g.1)
        };
        if staged.is_empty() {
            self.output.seal();
            return Ok(());
        }
        let full = concat_record_batches(&self.schema, &staged)?;
        let indices = sort_batch_indices(&full, &self.order_by, ctx.params)?;
        if self.offset >= indices.len() {
            self.output.seal();
            return Ok(());
        }
        let end = self.offset.saturating_add(self.limit).min(indices.len());
        let final_indices = &indices[self.offset..end];
        let batches =
            gather_sorted_batches(&full, &self.schema, final_indices, ctx.target_batch_size())?;
        self.output.push_batches(batches);
        self.output.seal();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::pipeline::{Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BoundExpr;
    use crate::types::DataType;

    #[test]
    fn sort_and_topk_parallel_handle_desc_nulls_first_and_total_cmp_floats() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Float64, true),
            ("id", DataType::Int64, false),
        ]);
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Float64(0.0), Value::Int64(1)],
                    vec![Value::Null, Value::Int64(2)],
                    vec![Value::Float64(-0.0), Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::Float64(neg_nan), Value::Int64(4)],
                    vec![Value::Float64(f64::NAN), Value::Int64(5)],
                    vec![Value::Float64(1.0), Value::Int64(6)],
                ],
            )
            .unwrap(),
        );

        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "k".into(),
                data_type: DataType::Float64,
            }),
            asc: false,
            nulls_first: true,
        }];

        let cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // Full SortSink: NULLS FIRST, then DESC: NULL(2), +NaN(5), 1.0(6), +0.0(1), -0.0(3), -NaN(4)
        let sort_out = Arc::new(SpoolBuffer::new());
        let p_sort = Pipeline::new(
            "sort",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b1.clone(),
                b2.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                Arc::clone(&sort_out),
            )),
        );
        execute_pipeline(&p_sort, &ctx).unwrap();
        let mut sorted_ids = Vec::new();
        for b in sort_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            sorted_ids.extend(rows.into_iter().map(|r| match r[1] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            }));
        }
        assert_eq!(sorted_ids, vec![2, 5, 6, 1, 3, 4]);

        // TopKSink (LIMIT 3 OFFSET 1) -> [5, 6, 1]
        let topk_out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob,
                3,
                1,
                Arc::clone(&topk_out),
            )),
        );
        execute_pipeline(&p_topk, &ctx).unwrap();
        let mut topk_ids = Vec::new();
        for b in topk_out.batches() {
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            topk_ids.extend(rows.into_iter().map(|r| match r[1] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            }));
        }
        assert_eq!(topk_ids, vec![5, 6, 1]);
    }

    #[test]
    fn topk_compacts_over_large_input_stream() {
        let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
        let mut batches = Vec::new();
        for chunk in 0..20 {
            let rows: Vec<Vec<Value>> = (0..500)
                .map(|j| vec![Value::Int64(10_000 - (chunk * 500 + j))])
                .collect();
            batches.push(ExecBatch::new(
                rows_to_record_batch(&schema, &rows).unwrap(),
            ));
        }
        let ob = vec![SortKeySpec {
            expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            }),
            asc: true,
            nulls_first: false,
        }];
        let out = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "topk_compact",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                schema,
                ob,
                5,
                2,
                Arc::clone(&out),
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

        let mut vals = Vec::new();
        for b in out.batches() {
            b.append_rows(&mut vals).unwrap();
        }
        assert_eq!(
            vals,
            vec![
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(5)],
                vec![Value::Int64(6)],
                vec![Value::Int64(7)],
            ]
        );
    }

    #[test]
    fn topk_local_allocates_heap_lazily() {
        let local = TopKLocal::new(100_000);
        assert_eq!(local.heap.capacity(), 0);
    }
}
