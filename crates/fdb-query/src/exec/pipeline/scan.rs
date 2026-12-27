//! Vectorized pipeline sources that need no storage: `SpineScanSource`, `ValuesSource`, `EmptySource`,
//! and streaming `ConcatSource`. Tables are read through [`TableAccess`](super::TableAccess).

use std::cmp::Ordering;
use std::ops::Range;

use arrow_schema::SchemaRef;

use crate::dbsp::ops::{PositiveWeightExpander, align_batch_schema};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::exec::pipeline::{BoxedSource, ExecContext, LocalStateBox, PipelineSource};
use crate::exec::spill::spine::OwnedSpineScanCursor;
use crate::exec::vec_expr::VecExpr;
use crate::sql::expr::{BoundExpr, eval_expr};
use crate::sql::types::{coerce_value, row_id_comparison_pivot};
use crate::types::{DataType, RowId, Value};

// =========================================================================
// Shared Bound / Limit / Index-Key Coercion Helpers
// =========================================================================

/// Optional `RowId` range constraint extracted from `WHERE _row_id >= / > / <= / < ...`.
#[derive(Debug, Clone, Default)]
pub struct RowIdBounds {
    pub lower: Option<(BoundExpr, bool)>,
    pub upper: Option<(BoundExpr, bool)>,
}

#[doc(hidden)]
pub fn eval_row_id_range(bounds: &RowIdBounds, params: &[Value]) -> Result<Option<Range<RowId>>> {
    let start = match &bounds.lower {
        Some((expr, inclusive)) => eval_row_id_bound(expr, params)?.and_then(|(pivot, order)| {
            let after_pivot = order == Ordering::Less || (order == Ordering::Equal && !*inclusive);
            pivot.checked_add(u64::from(after_pivot))
        }),
        None => Some(0),
    };

    // Validate the upper bound even when the lower bound makes the range empty.
    let end = match &bounds.upper {
        Some((expr, inclusive)) => eval_row_id_bound(expr, params)?.map(|(pivot, order)| {
            let include_pivot = order == Ordering::Less || (order == Ordering::Equal && *inclusive);
            pivot.saturating_add(u64::from(include_pivot))
        }),
        None => Some(u64::MAX),
    };

    Ok(match (start, end) {
        (Some(start), Some(end)) if start < end => Some(RowId(start)..RowId(end)),
        _ => None,
    })
}

fn eval_row_id_bound(expr: &BoundExpr, params: &[Value]) -> Result<Option<(u64, Ordering)>> {
    let value = eval_expr(expr, &[], params)?;
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let pivot = row_id_comparison_pivot(&value).ok_or_else(|| {
        Error::SqlExec(format!("cannot compare UINT64 and {}", value.type_name()))
    })?;
    Ok(Some(pivot))
}

#[doc(hidden)]
pub fn eval_usize_limit(expr: &BoundExpr, params: &[Value], label: &str) -> Result<usize> {
    let v = eval_expr(expr, &[], params)?;
    let n = match coerce_value(v, DataType::Int64)? {
        Value::Int64(n) if n >= 0 => n as usize,
        Value::Int64(n) => {
            return Err(Error::SqlExec(format!(
                "{label} must be non-negative, got {n}"
            )));
        }
        Value::Null => return Err(Error::SqlExec(format!("{label} cannot be NULL"))),
        _ => unreachable!(),
    };
    Ok(n)
}

// =========================================================================
// SpineScanSource (Lock-Free Streaming Materialized View Scan)
// =========================================================================

/// Lazily streams a registered DBSP materialized view's immutable [`SpineSnapshot`] in bounded
/// `ExecBatch` chunks without holding any view lock during execution.
pub struct SpineScanSource {
    view_name: String,
    registration_id: u64,
    width: usize,
    output_schema: SchemaRef,
    filter: Option<VecExpr>,
}

pub struct SpineScanLocal {
    initialized: bool,
    cursor: Option<OwnedSpineScanCursor>,
    expander: Option<PositiveWeightExpander>,
}

impl SpineScanSource {
    pub fn new(
        view_name: String,
        registration_id: u64,
        width: usize,
        output_schema: SchemaRef,
        filter: Option<VecExpr>,
    ) -> Self {
        Self {
            view_name,
            registration_id,
            width,
            output_schema,
            filter,
        }
    }
}

impl PipelineSource for SpineScanSource {
    type LocalState = SpineScanLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(SpineScanLocal {
            initialized: false,
            cursor: None,
            expander: None,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            local.expander = None;
            local.cursor = None;
            return Ok(None);
        }
        if !local.initialized {
            local.initialized = true;
            let snap = (ctx.tables()?).view(&self.view_name, self.registration_id)?;
            if snap.schema().fields().len() != self.width {
                return Err(Error::SqlExec(format!(
                    "materialized view '{}' returned a different row width than the bound schema",
                    self.view_name
                )));
            }
            let res = ctx.reserve_memory("spine_scan_cursor");
            local.cursor = Some(snap.owned_scan_cursor(res)?);
        }

        let chunk_size = ctx.target_batch_size().max(1);
        let max_chunk_bytes = ctx.op_context().chunk_budget_bytes(4);
        loop {
            if ctx.is_cancelled() {
                local.expander = None;
                local.cursor = None;
                return Ok(None);
            }
            if let Some(exp) = local.expander.as_mut() {
                if let Some(chunk) = exp.next_chunk()? {
                    ctx.stats.add_rows_scanned(chunk.num_rows() as u64);
                    let aligned_rb = align_batch_schema(chunk.batch, &self.output_schema)?;
                    let mut eb = ExecBatch::from_parts(aligned_rb, None, chunk.ownership);
                    if let Some(ref pred) = self.filter {
                        let mask = pred.eval_bool_mask(&eb.batch, ctx.params)?;
                        eb = eb.into_filtered(&mask)?;
                    }
                    if !eb.is_empty() {
                        return Ok(Some(eb.compact_sparse_views()?));
                    }
                    continue;
                }
                local.expander = None;
            }
            let Some(cur) = local.cursor.as_mut() else {
                return Ok(None);
            };
            match cur.next_payload_batch(ctx.cancelled)? {
                Some(eb) => {
                    if !eb.is_empty() {
                        local.expander = Some(PositiveWeightExpander::new(
                            eb,
                            chunk_size,
                            max_chunk_bytes,
                            ctx.reserve_memory("spine_scan_expander"),
                        ));
                    }
                }
                None => {
                    local.cursor = None;
                    return Ok(None);
                }
            }
        }
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        local.initialized
            && local
                .expander
                .as_ref()
                .is_none_or(PositiveWeightExpander::is_exhausted)
            && local
                .cursor
                .as_ref()
                .is_none_or(OwnedSpineScanCursor::is_exhausted)
    }
}

// =========================================================================
// ValuesSource, EmptySource & ConcatSource
// =========================================================================

/// Constant / parameter `VALUES (...)` source over pre-built columnar batches.
///
/// R11 keeps scalar `eval_expr` out of the streaming path. Every cell is folded exactly
/// **once**, at source construction — a constant/bound evaluation, which is the case R11
/// explicitly exempts — and the folded `Value`s go straight into Arrow column arrays via
/// [`rows_to_record_batch`]. Streaming then only hands out the pre-built chunks, so a large
/// `INSERT INTO t SELECT ... FROM (VALUES ...)` no longer drives the scalar interpreter once
/// per cell on the pipeline's hot path. `VALUES` cells are row-independent by construction
/// (`eval_expr` is handed an empty row, so a column reference cannot even be expressed), which
/// is what makes hoisting the evaluation sound.
///
/// Folding eagerly also moves a cell error (a bad parameter type, an overflowing fold) from
/// "whichever batch happened to contain that cell" to source construction, matching how
/// `PaxMorselSource::new` already evaluates its `limit_hint` and row-id bounds up front.
pub struct ValuesSource {
    batches: Vec<ExecBatch>,
}

/// Per-worker cursor over [`ValuesSource::batches`].
///
/// Deliberately per-worker rather than shared: `ValuesSource` keeps the default
/// `max_parallelism` of 1 (a `VALUES` list is never large enough for fan-out to pay for
/// itself), and `ConcatSource::max_parallelism` relies on that to pin a concatenation that
/// contains one.
pub struct ValuesLocal {
    offset: usize,
}

impl ValuesSource {
    /// Folds every cell and builds the output chunks, bounded by both `ctx.target_batch_size()`
    /// and `ctx.op_context().chunk_budget_bytes(4)`.
    pub fn build(
        rows: &[Vec<BoundExpr>],
        output_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let chunk_rows = ctx.target_batch_size().max(1);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let mut batches = Vec::new();
        let mut evaled = Vec::new();
        let mut acc_bytes = 0usize;
        for expr_row in rows {
            let mut r = Vec::with_capacity(expr_row.len());
            for e in expr_row {
                r.push(eval_expr(e, &[], ctx.params)?);
            }
            let row_bytes = estimate_values_row_bytes(&r, false);
            if !evaled.is_empty()
                && (evaled.len() >= chunk_rows || acc_bytes.saturating_add(row_bytes) > byte_budget)
            {
                batches.push(ExecBatch::new(rows_to_record_batch(
                    output_schema,
                    &evaled,
                )?));
                evaled.clear();
                acc_bytes = 0;
            }
            acc_bytes = acc_bytes.saturating_add(row_bytes);
            evaled.push(r);
        }
        if !evaled.is_empty() {
            batches.push(ExecBatch::new(rows_to_record_batch(
                output_schema,
                &evaled,
            )?));
        }
        Ok(Self { batches })
    }
}

#[doc(hidden)]
pub fn estimate_values_row_bytes(values: &[Value], include_row_id: bool) -> usize {
    let mut bytes = if include_row_id { 8usize } else { 0usize };
    for v in values {
        bytes = bytes.saturating_add(match v {
            Value::Null => 1,
            Value::Bool(_) => 1,
            Value::Int32(_) | Value::Float32(_) => 4,
            Value::Int64(_) | Value::UInt64(_) | Value::Float64(_) | Value::Timestamp(_) => 8,
            Value::VarChar(s) => 16usize.saturating_add(if s.len() > 12 { s.len() } else { 0 }),
            Value::VarBytes(b) => 16usize.saturating_add(if b.len() > 12 { b.len() } else { 0 }),
            Value::List { .. } => 16usize.saturating_add(crate::types::value_heap_bytes(v)),
        });
    }
    bytes.max(1)
}

impl PipelineSource for ValuesSource {
    type LocalState = ValuesLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(ValuesLocal { offset: 0 })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            return Ok(None);
        }
        let Some(batch) = self.batches.get(local.offset) else {
            return Ok(None);
        };
        local.offset += 1;
        Ok(Some(batch.clone()))
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        local.offset >= self.batches.len()
    }
}

/// Zero-row source (`WHERE FALSE`, empty relations).
pub struct EmptySource;

impl PipelineSource for EmptySource {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        Ok(None)
    }

    fn is_exhausted(&self, _local: &Self::LocalState) -> bool {
        true
    }
}

/// Streaming concatenation of multiple sources (`UNION ALL`) without intermediate materialization.
pub struct ConcatSource {
    sources: Vec<BoxedSource>,
}

pub struct ConcatLocal {
    cur_idx: usize,
    cur_local: Option<LocalStateBox>,
}

impl ConcatSource {
    pub fn new(sources: Vec<BoxedSource>) -> Self {
        Self { sources }
    }
}

impl PipelineSource for ConcatSource {
    type LocalState = ConcatLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(ConcatLocal {
            cur_idx: 0,
            cur_local: None,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        loop {
            if ctx.is_cancelled() || local.cur_idx >= self.sources.len() {
                return Ok(None);
            }
            if local.cur_local.is_none() {
                local.cur_local = Some(self.sources[local.cur_idx].0.init_local_dyn(ctx)?);
            }
            let src = &self.sources[local.cur_idx];
            let Some(state) = local.cur_local.as_mut() else {
                return Err(Error::SqlExec("concat source local state missing".into()));
            };
            match src.0.next_batch_dyn(state, ctx)? {
                Some(batch) if !batch.is_empty() => return Ok(Some(batch)),
                Some(_) => continue,
                None => {
                    local.cur_local = None;
                    local.cur_idx += 1;
                }
            }
        }
    }

    /// The *minimum* `max_parallelism` over the branches, clamped to at least 1.
    ///
    /// `min` is the only sound combinator here, and neither `max` nor `sum` is usable. Every
    /// worker gets its own [`ConcatLocal`] starting at branch 0 but pulls from the *shared*
    /// branch source objects, so a branch may only be pulled concurrently if its own cursor
    /// is shared across workers (`PaxMorselSource::next_morsel`, `SpoolSource::next_idx`).
    /// The crate-wide convention is that a source reporting `max_parallelism == 1` is never
    /// run on more than one worker and is therefore not required to be concurrency-safe:
    /// `ValuesSource`, for example, tracks its progress in the per-worker
    /// `ValuesLocal { offset }`, so two workers pulling it would each emit every `VALUES`
    /// row. Taking the minimum lets a single such branch pin the whole concatenation to one
    /// worker, which is exactly the guarantee that branch relies on.
    ///
    /// The conservative side of `min` is that a branch which *reports* 1 without needing to
    /// (`EmptySource`, a `WHERE FALSE` branch) also serializes the concatenation. That is
    /// accepted: making such a branch report "unconstrained" would fan a bare zero-row
    /// pipeline out across every worker thread to no benefit.
    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        self.sources
            .iter()
            .map(|src| src.0.max_parallelism_dyn(ctx))
            .min()
            .unwrap_or(1)
            .max(1)
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        if local.cur_idx >= self.sources.len() {
            return true;
        }
        local.cur_idx + 1 == self.sources.len()
            && local
                .cur_local
                .as_ref()
                .is_some_and(|state| self.sources[local.cur_idx].0.is_exhausted_dyn(state))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
    use crate::exec::pipeline::{BoxedSink, Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};

    #[test]
    fn eval_row_id_range_rejects_nonnumeric_bounds() {
        let bounds = RowIdBounds {
            lower: Some((BoundExpr::Param { index: 0 }, false)),
            upper: Some((BoundExpr::Param { index: 1 }, false)),
        };
        for value in [
            Value::VarChar("abc".into()),
            Value::Bool(true),
            Value::Timestamp(0),
            Value::VarBytes(vec![0]),
        ] {
            let expected = format!("cannot compare UINT64 and {}", value.type_name());
            for params in [
                [value.clone(), Value::Int32(0)],
                [Value::UInt64(u64::MAX), value.clone()],
                [Value::Null, value.clone()],
                [value, Value::Null],
            ] {
                let result = eval_row_id_range(&bounds, &params);
                assert!(
                    matches!(&result, Err(Error::SqlExec(message)) if message == &expected),
                    "bounds {params:?} returned {result:?}"
                );
            }
        }
    }

    #[test]
    fn eval_row_id_range_preserves_numeric_and_null_boundaries() {
        for ((lo, lo_inclusive), (hi, hi_inclusive), expected) in [
            (
                (Value::Float32(1.5), false),
                (Value::Float64(3.5), false),
                Some(RowId(2)..RowId(4)),
            ),
            (
                (Value::Int32(-1), false),
                (Value::Int64(2), true),
                Some(RowId(0)..RowId(3)),
            ),
            (
                (Value::Int64(1), true),
                (Value::Int32(2), false),
                Some(RowId(1)..RowId(2)),
            ),
            (
                (Value::UInt64(u64::MAX - 1), true),
                (Value::UInt64(u64::MAX), true),
                Some(RowId(u64::MAX - 1)..RowId(u64::MAX)),
            ),
            (
                (Value::UInt64(u64::MAX), false),
                (Value::Float64(f64::INFINITY), true),
                None,
            ),
            ((Value::Null, true), (Value::Int32(2), true), None),
            ((Value::Int32(0), true), (Value::Null, true), None),
        ] {
            let bounds = RowIdBounds {
                lower: Some((BoundExpr::Literal(lo), lo_inclusive)),
                upper: Some((BoundExpr::Literal(hi), hi_inclusive)),
            };
            assert_eq!(
                eval_row_id_range(&bounds, &[]).unwrap(),
                expected,
                "{bounds:?}"
            );
        }
    }

    #[test]
    fn values_empty_and_concat_sources_stream_cleanly() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let cfg = ExecutionConfig {
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let v1 = ValuesSource::build(
            &[
                vec![BoundExpr::Literal(Value::Int64(1))],
                vec![BoundExpr::Literal(Value::Int64(2))],
                vec![BoundExpr::Literal(Value::Int64(3))],
            ],
            &schema,
            &ctx,
        )
        .unwrap();
        let v2 = ValuesSource::build(&[vec![BoundExpr::Literal(Value::Int64(4))]], &schema, &ctx)
            .unwrap();
        let concat = ConcatSource::new(vec![
            BoxedSource::new(v1),
            BoxedSource::new(EmptySource),
            BoxedSource::new(v2),
        ]);

        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "concat",
            BoxedSource::new(concat),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
            ]
        );
    }

    /// `F-026`: every `VALUES` cell is folded once at construction and the chunks are built
    /// columnar, so the streaming path runs no scalar `eval_expr` at all.
    ///
    /// The decisive assertion is that the batches survive being polled with a *different*
    /// `ExecContext` carrying **no** parameters: that can only work if the parameter cells were
    /// already folded at `build` time. Before the fix, `next_batch` re-evaluated each cell
    /// against `ctx.params` and this poll failed outright.
    #[test]
    fn values_source_folds_cells_once_at_construction_and_chunks_columnar() {
        let schema = arrow_schema_from_types(&[
            ("n", DataType::Int64, true),
            ("s", DataType::VarChar, true),
        ]);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let build_cfg = ExecutionConfig {
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let params = vec![Value::Int64(42), Value::VarChar("from_param".into())];
        let build_ctx = ExecContext::for_test(&params, &build_cfg, &stats, &cancelled);

        // 5 rows mixing literals, parameters and NULLs across 3 chunks of at most 2 rows.
        let rows = vec![
            vec![
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::VarChar("a".into())),
            ],
            vec![BoundExpr::Param { index: 0 }, BoundExpr::Param { index: 1 }],
            vec![
                BoundExpr::Literal(Value::Null),
                BoundExpr::Literal(Value::VarChar("c".into())),
            ],
            vec![
                BoundExpr::Literal(Value::Int64(4)),
                BoundExpr::Literal(Value::Null),
            ],
            vec![
                BoundExpr::Literal(Value::Int64(5)),
                BoundExpr::Literal(Value::VarChar("e".into())),
            ],
        ];
        let src = ValuesSource::build(&rows, &schema, &build_ctx).unwrap();

        // Poll with an unrelated context that has no parameters at all.
        let poll_cfg = ExecutionConfig {
            target_batch_size: 4096,
            ..ExecutionConfig::default()
        };
        let poll_ctx = ExecContext::for_test(&[], &poll_cfg, &stats, &cancelled);
        let mut local = src.init_local(&poll_ctx).unwrap();
        let mut chunk_sizes = Vec::new();
        let mut out = Vec::new();
        while let Some(batch) = src.next_batch(&mut local, &poll_ctx).unwrap() {
            chunk_sizes.push(batch.num_rows());
            batch.append_rows(&mut out).unwrap();
        }
        // Chunking is fixed at construction by the *build* context, not the polling one.
        assert_eq!(chunk_sizes, vec![2, 2, 1]);
        assert_eq!(
            out,
            vec![
                vec![Value::Int64(1), Value::VarChar("a".into())],
                vec![Value::Int64(42), Value::VarChar("from_param".into())],
                vec![Value::Null, Value::VarChar("c".into())],
                vec![Value::Int64(4), Value::Null],
                vec![Value::Int64(5), Value::VarChar("e".into())],
            ]
        );
        // Exhausted sources stay exhausted rather than running the cursor past the end.
        assert!(src.next_batch(&mut local, &poll_ctx).unwrap().is_none());

        // A zero-row `VALUES` yields no batches at all.
        let empty = ValuesSource::build(&[], &schema, &build_ctx).unwrap();
        let mut empty_local = empty.init_local(&build_ctx).unwrap();
        assert!(
            empty
                .next_batch(&mut empty_local, &build_ctx)
                .unwrap()
                .is_none()
        );

        // A bad cell now fails fast at construction instead of on whichever batch held it.
        let bad = vec![
            vec![
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::VarChar("ok".into())),
            ],
            vec![
                BoundExpr::Param { index: 9 },
                BoundExpr::Literal(Value::VarChar("never_reached".into())),
            ],
        ];
        assert!(ValuesSource::build(&bad, &schema, &build_ctx).is_err());
    }

    /// `F-020`: `ConcatSource` reports the *minimum* `max_parallelism` over its branches, so a
    /// `UNION`/`UNION ALL`/`EXCEPT` over parallel-safe branches fans out instead of always
    /// building single-threaded, while a single branch that tracks its progress per worker
    /// (`ValuesSource`) still pins the whole concatenation to one worker.
    #[test]
    fn concat_source_parallelism_is_the_minimum_over_its_branches() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let cfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // A spool large enough to report `batches.len()` parallelism (see
        // `SpoolSource::max_parallelism`): 4 batches of 64 rows each.
        let spool_batches = |base: i64| -> Vec<ExecBatch> {
            (0..4)
                .map(|b| {
                    let rows: Vec<_> = (0..64)
                        .map(|j| vec![Value::Int64(base + b * 64 + j)])
                        .collect();
                    ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                })
                .collect()
        };

        let parallel_branches = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(SpoolSource::from_batches(spool_batches(1_000))),
        ]);
        assert_eq!(parallel_branches.max_parallelism(&ctx), 4);

        // One serial branch pins the whole concatenation.
        let mixed_branches = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(
                ValuesSource::build(&[vec![BoundExpr::Literal(Value::Int64(7))]], &schema, &ctx)
                    .unwrap(),
            ),
        ]);
        assert_eq!(mixed_branches.max_parallelism(&ctx), 1);

        // An empty concatenation stays at 1 rather than underflowing to 0.
        assert_eq!(ConcatSource::new(vec![]).max_parallelism(&ctx), 1);

        // `EmptySource` keeps the default `max_parallelism` of 1, so a statically empty
        // branch (`WHERE FALSE`) also pins the concatenation. That is the conservative side
        // of the `min` rule and is asserted here so the behavior stays deliberate.
        let with_empty = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(EmptySource),
        ]);
        assert_eq!(with_empty.max_parallelism(&ctx), 1);

        // End to end on 4 workers: every branch row must be delivered exactly once, even
        // though each worker drives its own `ConcatLocal` over the shared branch sources.
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "concat_parallel",
            BoxedSource::new(ConcatSource::new(vec![
                BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
                BoxedSource::new(SpoolSource::from_batches(spool_batches(1_000))),
            ])),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        assert_eq!(p.effective_workers(&ctx), 4);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        let mut got: Vec<i64> = rows
            .into_iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(v)] => *v,
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        got.sort_unstable();
        let mut expected: Vec<i64> = (0..256).collect();
        expected.extend(1_000..1_256);
        assert_eq!(got, expected);
    }
}
