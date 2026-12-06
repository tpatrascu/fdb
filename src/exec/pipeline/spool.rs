//! CTE spooling (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`), `ResultSink`,
//! and stateless/streaming operators (`FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::Result;
use crate::exec::batch::{ExecBatch, zero_col_record_batch};
use crate::exec::pipeline::{ExecContext, PipelineSink, PipelineSource, VectorizedOp};
use crate::exec::vec_expr::VecExpr;
use crate::types::DataType;

// =========================================================================
// SpoolBuffer, CteSpoolSink & SpoolSource
// =========================================================================

/// Immutable-once-finalized batch buffer shared between a `CteSpoolSink` producer and
/// one or more `SpoolSource` consumers (O(1) Arrow `Arc` refcount sharing, zero data copy).
pub struct SpoolBuffer {
    staged: Mutex<Vec<ExecBatch>>,
    finalized: OnceLock<Vec<ExecBatch>>,
}

impl Default for SpoolBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl SpoolBuffer {
    pub fn new() -> Self {
        Self {
            staged: Mutex::new(Vec::new()),
            finalized: OnceLock::new(),
        }
    }

    pub fn push_batches(&self, batches: Vec<ExecBatch>) {
        if batches.is_empty() {
            return;
        }
        self.staged.lock().unwrap().extend(batches);
    }

    pub fn seal(&self) {
        let batches = std::mem::take(&mut *self.staged.lock().unwrap());
        let _ = self.finalized.set(batches);
    }

    #[inline]
    pub fn batches(&self) -> &[ExecBatch] {
        self.finalized.get().map_or(&[], Vec::as_slice)
    }
}

/// Pipeline breaker materializing a shared CTE / decorrelation domain into a [`SpoolBuffer`].
pub struct CteSpoolSink {
    buffer: Arc<SpoolBuffer>,
}

impl CteSpoolSink {
    pub fn new(buffer: Arc<SpoolBuffer>) -> Self {
        Self { buffer }
    }
}

impl PipelineSink for CteSpoolSink {
    type LocalState = Vec<ExecBatch>;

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
            local.push(batch.compact_sparse_views()?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        self.buffer.push_batches(local);
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        self.buffer.seal();
        Ok(())
    }
}

/// Lock-free parallel-capable reader over a finalized [`SpoolBuffer`] (or any `Vec<ExecBatch>`).
pub struct SpoolSource {
    buffer: Arc<SpoolBuffer>,
    next_idx: AtomicUsize,
    ordered: bool,
}

impl SpoolSource {
    pub fn new(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: false,
        }
    }

    /// Construct a single-threaded reader that preserves batch order (e.g., after `Sort`/`TopK`).
    pub fn new_ordered(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: true,
        }
    }

    /// Construct a standalone `SpoolSource` pre-loaded with `batches`.
    pub fn from_batches(batches: Vec<ExecBatch>) -> Self {
        let buf = Arc::new(SpoolBuffer::new());
        buf.push_batches(batches);
        buf.seal();
        Self::new(buf)
    }
}

impl PipelineSource for SpoolSource {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        Ok(self.buffer.batches().get(idx).cloned())
    }

    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        if self.ordered {
            return 1;
        }
        let batches = self.buffer.batches();
        if batches.len() <= 1 {
            return 1;
        }
        let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
        if total_rows < ctx.target_batch_size().saturating_mul(2) {
            return 1;
        }
        batches.len()
    }
}

// =========================================================================
// ResultBuffer & ResultSink
// =========================================================================

/// Collects final `ExecBatch`es produced by a query pipeline for materialized execution.
pub struct ResultBuffer {
    batches: Mutex<Vec<ExecBatch>>,
}

impl Default for ResultBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl ResultBuffer {
    pub fn new() -> Self {
        Self {
            batches: Mutex::new(Vec::new()),
        }
    }

    pub fn take_batches(&self) -> Vec<ExecBatch> {
        std::mem::take(&mut *self.batches.lock().unwrap())
    }
}

/// Terminal sink collecting final `ExecBatch`es into a [`ResultBuffer`].
pub struct ResultSink {
    buffer: Arc<ResultBuffer>,
}

impl ResultSink {
    pub fn new(buffer: Arc<ResultBuffer>) -> Self {
        Self { buffer }
    }
}

impl PipelineSink for ResultSink {
    type LocalState = Vec<ExecBatch>;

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
            local.push(batch.compact_sparse_views()?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.buffer.batches.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
}

// =========================================================================
// Streaming Operators: FilterOp, ProjectOp, NegateOp, LimitOffsetOp
// =========================================================================

/// Stateless vectorized `WHERE` / `HAVING` filter preserving Z-set `weights` in lockstep.
pub struct FilterOp {
    predicate: VecExpr,
}

impl FilterOp {
    pub fn new(predicate: VecExpr) -> Self {
        Self { predicate }
    }
}

impl VectorizedOp for FilterOp {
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
        if batch.is_empty() {
            return Ok(true);
        }
        let mask = self.predicate.eval_bool_mask(&batch.batch, ctx.params)?;
        let kept = mask.true_count();
        if kept == 0 {
            return Ok(true);
        }
        if kept == batch.num_rows() {
            return emit(batch);
        }
        let filtered = batch.filter(&mask)?.compact_sparse_views()?;
        emit(filtered)
    }
}

/// Stateless vectorized `SELECT` projection preserving Z-set `weights` unchanged.
pub struct ProjectOp {
    exprs: Vec<VecExpr>,
    output_schema: SchemaRef,
    output_types: Vec<DataType>,
}

impl ProjectOp {
    pub fn new(exprs: Vec<VecExpr>, output_schema: SchemaRef, output_types: Vec<DataType>) -> Self {
        debug_assert_eq!(exprs.len(), output_types.len());
        debug_assert_eq!(exprs.len(), output_schema.fields().len());
        Self {
            exprs,
            output_schema,
            output_types,
        }
    }
}

impl VectorizedOp for ProjectOp {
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
        if batch.is_empty() {
            return Ok(true);
        }
        let projected = if self.exprs.is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), batch.num_rows())?
        } else {
            let mut cols = Vec::with_capacity(self.exprs.len());
            for (expr, &ty) in self.exprs.iter().zip(self.output_types.iter()) {
                cols.push(expr.eval_array(&batch.batch, ctx.params, ty)?);
            }
            RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?
        };
        emit(ExecBatch {
            batch: projected,
            weights: batch.weights,
        })
    }
}

/// Stateless Z-set negation operator (`-A`, flipping weights to `-1` or `-w`).
pub struct NegateOp;

impl VectorizedOp for NegateOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        _ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        emit(batch.negate()?)
    }
}

/// Streaming single-thread `LIMIT` / `OFFSET` slicer triggering immediate early stop.
pub struct LimitOffsetOp {
    limit: Option<usize>,
    offset: usize,
}

pub struct LimitOffsetLocal {
    skipped: usize,
    emitted: usize,
}

impl LimitOffsetOp {
    pub fn new(limit: Option<usize>, offset: usize) -> Self {
        Self { limit, offset }
    }
}

impl VectorizedOp for LimitOffsetOp {
    type LocalState = LimitOffsetLocal;

    fn requires_input(&self) -> bool {
        self.limit != Some(0)
    }

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(LimitOffsetLocal {
            skipped: 0,
            emitted: 0,
        })
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if let Some(lim) = self.limit
            && local.emitted >= lim
        {
            return Ok(false);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        let rem_skip = self.offset.saturating_sub(local.skipped);
        if rem_skip >= n {
            local.skipped += n;
            return Ok(true);
        }
        let start = rem_skip;
        local.skipped += rem_skip;
        let avail = n - start;

        let take_len = match self.limit {
            Some(lim) => avail.min(lim.saturating_sub(local.emitted)),
            None => avail,
        };
        if take_len == 0 {
            return Ok(false);
        }
        let slice = if start == 0 && take_len == n {
            batch
        } else {
            batch.slice(start, take_len).compact_sparse_views()?
        };
        local.emitted += take_len;
        let downstream = emit(slice)?;
        let done = self.limit.is_some_and(|lim| local.emitted >= lim);
        Ok(downstream && !done)
    }

    fn supports_parallel(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use arrow_array::{BinaryViewArray, Int64Array, StringViewArray, UInt32Array};

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::{BoxedOp, BoxedSink, BoxedSource, Pipeline, execute_pipelines};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::{BinaryOp, BoundExpr};
    use crate::types::Value;

    fn weighted_view_batch() -> ExecBatch {
        let schema = arrow_schema_from_types(&[
            ("keep", DataType::Bool, false),
            ("text", DataType::VarChar, false),
            ("bytes", DataType::VarBytes, false),
        ]);
        let padding = "x".repeat(254);
        let rows: Vec<_> = (0u8..16)
            .map(|i| {
                vec![
                    Value::Bool(matches!(i, 3 | 12)),
                    Value::VarChar(format!("{i:02}{padding}")),
                    Value::VarBytes(vec![i; 256]),
                ]
            })
            .collect();
        let weights =
            Int64Array::from_iter_values((1..=16).map(|w| if w % 2 == 0 { -w } else { w }));
        ExecBatch::with_weights(rows_to_record_batch(&schema, &rows).unwrap(), weights).unwrap()
    }

    fn assert_compact_view_payloads(batch: &ExecBatch) {
        let text = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let bytes = batch
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        for buffers in [text.data_buffers(), bytes.data_buffers()] {
            let capacity: usize = buffers.iter().map(|buffer| buffer.capacity()).sum();
            assert!(
                capacity <= batch.num_rows() * 512,
                "retained {capacity} bytes"
            );
        }
    }

    #[test]
    fn filter_compacts_views_and_preserves_weighted_rows() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let op = FilterOp::new(VecExpr::Column {
            index: 0,
            name: "keep".into(),
            data_type: DataType::Bool,
        });
        let input = weighted_view_batch();
        let expected = input.take(&UInt32Array::from(vec![3, 12])).unwrap();
        let mut output = Vec::new();
        let keep_going = op
            .process(input, &mut (), &ctx, &mut |batch| {
                output.push(batch);
                Ok(true)
            })
            .unwrap();
        assert!(keep_going);
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].batch, expected.batch);
        assert_eq!(output[0].weights_slice(), Some(&[-4, 13][..]));
        assert_compact_view_payloads(&output[0]);
    }

    #[test]
    fn limit_offset_compacts_views_and_preserves_weighted_rows() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let op = LimitOffsetOp::new(Some(2), 5);
        let input = weighted_view_batch();
        let expected = input.slice(5, 2);
        let mut local = op.init_local(&ctx).unwrap();
        let mut output = Vec::new();
        let keep_going = op
            .process(input, &mut local, &ctx, &mut |batch| {
                output.push(batch);
                Ok(true)
            })
            .unwrap();
        assert!(!keep_going);
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].batch, expected.batch);
        assert_eq!(output[0].weights_slice(), Some(&[-6, 7][..]));
        assert_compact_view_payloads(&output[0]);
    }

    #[test]
    fn cte_spool_fans_out_to_multiple_consumers_with_filter_project_negate_limit() {
        let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(4)],
                    vec![Value::Int64(5)],
                    vec![Value::Int64(6)],
                ],
            )
            .unwrap(),
        );

        let spool_buf = Arc::new(SpoolBuffer::new());
        let p_spool = Pipeline::new(
            "spool",
            BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
            vec![BoxedOp::new(FilterOp::new(VecExpr::from_bound(
                &BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef {
                        index: 0,
                        name: "x".into(),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::Ge,
                    right: Box::new(BoundExpr::Literal(Value::Int64(2))),
                },
            )))],
            BoxedSink::new(CteSpoolSink::new(Arc::clone(&spool_buf))),
        );

        // Consumer 1: Project x * 10 + LimitOffset(limit=2, offset=1) -> [30, 40]
        let out1 = Arc::new(ResultBuffer::new());
        let proj_schema = arrow_schema_from_types(&[("y", DataType::Int64, false)]);
        let p_c1 = Pipeline::new(
            "consumer1",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![
                BoxedOp::new(ProjectOp::new(
                    vec![VecExpr::from_bound(&BoundExpr::Binary {
                        left: Box::new(BoundExpr::ColumnRef {
                            index: 0,
                            name: "x".into(),
                            data_type: DataType::Int64,
                        }),
                        op: BinaryOp::Mul,
                        right: Box::new(BoundExpr::Literal(Value::Int64(10))),
                    })],
                    proj_schema,
                    vec![DataType::Int64],
                )),
                BoxedOp::new(LimitOffsetOp::new(Some(2), 1)),
            ],
            BoxedSink::new(ResultSink::new(Arc::clone(&out1))),
        );

        // Consumer 2: NegateOp -> weights all -1 over all 5 spooled rows
        let out2 = Arc::new(ResultBuffer::new());
        let p_c2 = Pipeline::new(
            "consumer2",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![BoxedOp::new(NegateOp)],
            BoxedSink::new(ResultSink::new(Arc::clone(&out2))),
        );

        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        execute_pipelines(&[p_spool, p_c1, p_c2], &ctx).unwrap();

        let mut rows1 = Vec::new();
        for b in out1.take_batches() {
            b.append_rows(&mut rows1).unwrap();
        }
        assert_eq!(rows1, vec![vec![Value::Int64(30)], vec![Value::Int64(40)]]);

        let batches2 = out2.take_batches();
        let total_w: i64 = batches2
            .iter()
            .flat_map(|b| b.weights_slice().unwrap().iter().copied())
            .sum();
        assert_eq!(total_w, -5);

        // Parallel consumer over finalized spool buffer
        let par_cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let par_ctx = ExecContext::for_test(&[], &par_cfg, &stats, &cancelled);
        let out3 = Arc::new(ResultBuffer::new());
        let p_par = Pipeline::new(
            "par_consumer",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out3))),
        );
        crate::exec::pipeline::execute_pipeline(&p_par, &par_ctx).unwrap();
        let mut par_rows = Vec::new();
        for b in out3.take_batches() {
            b.append_rows(&mut par_rows).unwrap();
        }
        let mut par_vals: Vec<i64> = par_rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            })
            .collect();
        par_vals.sort_unstable();
        assert_eq!(par_vals, vec![2, 3, 4, 5, 6]);
    }

    #[test]
    fn small_spool_avoids_parallel_thread_fan_out() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let tiny_batches: Vec<ExecBatch> = (0..16)
            .map(|i| {
                ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(i)]]).unwrap())
            })
            .collect();
        let cfg = ExecutionConfig {
            worker_threads: 8,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let p_tiny = Pipeline::new(
            "tiny_spool",
            BoxedSource::new(SpoolSource::from_batches(tiny_batches)),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(p_tiny.effective_workers(&ctx), 1);

        // Once total rows >= 2 * target_batch_size across multiple batches, parallelism engages.
        let large_batches: Vec<ExecBatch> = (0..4)
            .map(|c| {
                let rows: Vec<_> = (0..64).map(|j| vec![Value::Int64(c * 64 + j)]).collect();
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
            })
            .collect();
        let p_large = Pipeline::new(
            "large_spool",
            BoxedSource::new(SpoolSource::from_batches(large_batches)),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(p_large.effective_workers(&ctx), 4);
    }
}
