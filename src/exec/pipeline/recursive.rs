//! Semi-naive batch recursion driver (`WITH RECURSIVE`, P7.4).
//!
//! Coordinates anchor evaluation, frontier deduplication/anti-probing (for `UNION`) or bag
//! propagation (for `UNION ALL`), round budget enforcement, spill-capable `seen` indexing, and
//! iterative step template execution without growing the Rust call stack.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::BooleanArray;
use arrow_schema::SchemaRef;

use crate::dbsp::ops::{PositiveWeightExpander, align_batch_schema};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::agg::DistinctSink;
use crate::exec::pipeline::plan::{PipelinePlan, RuntimeState, StreamingStageDesc};
use crate::exec::pipeline::scheduler::{Pipeline, execute_pipeline};
use crate::exec::pipeline::spool::{SpoolBuffer, SpoolSource};
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, ExecContext, PipelineSink, PipelineSource, VectorizedOp,
};
use crate::exec::spill::{ColumnarSpine, SpineBacking, SpineKeySpec};

/// Default upper bound on nonempty frontiers per recursive evaluation (including the anchor).
pub const DEFAULT_MAX_RECURSION_ROUNDS: usize = 10_000;

thread_local! {
    static TEST_MAX_RECURSION_ROUNDS: Cell<Option<usize>> = const { Cell::new(None) };
}

/// Active recursion round limit for the current thread.
#[inline]
pub fn current_max_recursion_rounds() -> usize {
    TEST_MAX_RECURSION_ROUNDS
        .with(|c| c.get())
        .unwrap_or(DEFAULT_MAX_RECURSION_ROUNDS)
}

/// Temporarily override the recursion round limit on the current thread (for tests).
pub fn with_max_recursion_rounds<R>(limit: usize, f: impl FnOnce() -> R) -> R {
    struct ResetGuard(Option<usize>);
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            TEST_MAX_RECURSION_ROUNDS.with(|c| c.set(self.0));
        }
    }
    let prev = TEST_MAX_RECURSION_ROUNDS.with(|c| c.replace(Some(limit)));
    let _guard = ResetGuard(prev);
    f()
}

/// Immutable blueprint for a coordinator-driven semi-naive recursive stage.
///
/// The enclosing [`PipelineStageDesc::stage`] holds the anchor pipeline. All maximal independent
/// inputs referenced by the recursive step are materialized once into `captured_outer_spools`
/// before this stage executes. `step_plan` runs in its own isolated producer namespace where:
/// - local spool `0` is injected with the current round's frontier;
/// - local spools `1..=captured_outer_spools.len()` alias `captured_outer_spools` read-only.
#[derive(Debug, Clone)]
pub struct RecursiveDriverDesc {
    pub output_spool_id: usize,
    pub cte_name: String,
    pub distinct: bool,
    pub schema: SchemaRef,
    pub captured_outer_spools: Vec<usize>,
    pub step_plan: PipelinePlan,
}

/// Zero-copy schema alignment operator ensuring every anchor and step batch carries the exact
/// `RecursiveDriverDesc::schema` field names and nullability flags.
pub(crate) struct SchemaAlignOp {
    schema: SchemaRef,
}

impl SchemaAlignOp {
    pub(crate) fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

impl VectorizedOp for SchemaAlignOp {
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
        let aligned = align_batch_schema(batch.batch, &self.schema)?;
        emit(ExecBatch::from_parts(
            aligned,
            batch.weights,
            batch.ownership,
        ))
    }

    fn supports_parallel(&self) -> bool {
        true
    }
}

/// Parallel-safe sink for `UNION ALL` frontier capture that expands any internal positive weights
/// into explicit rows in bounded chunks at the OLAP boundary.
struct BagFrontierSink {
    output: Arc<SpoolBuffer>,
    rows: Arc<AtomicU64>,
}

impl BagFrontierSink {
    fn new(output: Arc<SpoolBuffer>) -> Self {
        Self {
            output,
            rows: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl PipelineSink for BagFrontierSink {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn consume(&self, batch: ExecBatch, _local: &mut (), ctx: &ExecContext<'_>) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.is_empty() {
            return Ok(true);
        }
        if batch.weights.is_none() {
            self.rows
                .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            self.output.push_batch_checked(batch, ctx)?;
            return Ok(true);
        }
        let chunk_size = ctx.target_batch_size().max(1);
        let max_chunk_bytes = ctx.op_context().chunk_budget_bytes(4);
        let mut exp = PositiveWeightExpander::new(
            batch,
            chunk_size,
            max_chunk_bytes,
            ctx.reserve_memory("recursive_bag_expander"),
        );
        while let Some(chunk) = exp.next_chunk()? {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !chunk.is_empty() {
                self.rows
                    .fetch_add(chunk.num_rows() as u64, Ordering::Relaxed);
                let plain = ExecBatch::from_parts(chunk.batch, None, chunk.ownership);
                self.output.push_batch_checked(plain, ctx)?;
            }
        }
        Ok(true)
    }

    fn combine(&self, _local: (), _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        self.output.seal_checked(ctx)
    }

    fn supports_parallel(&self) -> bool {
        true
    }
}

/// Execute one `SinkDesc::RecursiveCte` breaker stage on the coordinator thread.
pub(crate) fn execute_recursive_stage(
    outer_rt: &RuntimeState,
    stage_name: &str,
    anchor_stage: &StreamingStageDesc,
    desc: &RecursiveDriverDesc,
    serial: bool,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let max_rounds = TEST_MAX_RECURSION_ROUNDS
        .with(|c| c.get())
        .unwrap_or_else(|| ctx.max_recursion_rounds());
    let max_rows = ctx.max_recursion_rows();
    let mut cumulative_rows: u64 = 0;
    let output_spool = Arc::clone(outer_rt.spool(desc.output_spool_id));
    let captured_spools: Vec<Arc<SpoolBuffer>> = desc
        .captured_outer_spools
        .iter()
        .map(|&sid| Arc::clone(outer_rt.spool(sid)))
        .collect();

    // 1. Evaluate the anchor into round 0 candidates (deduplicating immediately under UNION).
    let mut round_spool = Arc::new(SpoolBuffer::new());
    {
        let (anchor_source, mut anchor_ops) = outer_rt.build_stage(anchor_stage, ctx, None)?;
        anchor_ops.push(BoxedOp::new(SchemaAlignOp::new(Arc::clone(&desc.schema))));
        let anchor_sink: BoxedSink = if desc.distinct {
            BoxedSink::new(DistinctSink::new(
                Arc::clone(&desc.schema),
                Arc::clone(&round_spool),
            ))
        } else {
            BoxedSink::new(BagFrontierSink::new(Arc::clone(&round_spool)))
        };
        let pipe = Pipeline::new(
            format!("{stage_name}_anchor"),
            anchor_source,
            anchor_ops,
            anchor_sink,
        )
        .with_serial(serial);
        execute_pipeline(&pipe, ctx)?;
    }

    // 2. Allocate the spillable `seen` FullRow spine only for UNION set semantics.
    let mut seen = if desc.distinct {
        let spine_budget =
            (ctx.memory_manager().spill_trigger_bytes() / 8).clamp(8 * 1024, 2 * 1024 * 1024);
        let mut spine = ColumnarSpine::new(
            Arc::clone(&desc.schema),
            SpineKeySpec::FullRow,
            spine_budget,
            Arc::clone(ctx.memory_manager()),
            SpineBacking::ephemeral(Arc::clone(ctx.spill_manager())),
            ctx.target_batch_size().max(1),
            None,
        )?;
        spine.set_query_account(Some(Arc::clone(ctx.stats.query_memory_account())));
        spine.set_enable_bloom(true);
        Some(spine)
    } else {
        None
    };

    // 3. Flat semi-naive fixpoint loop (data depth stays completely off the Rust call stack).
    let mut rounds: usize = 0;
    loop {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let frontier_spool = if desc.distinct {
            if rounds == 0 {
                if round_spool.is_empty() {
                    break;
                }
                round_spool
            } else {
                let maybe_frontier = anti_probe_frontier(
                    &round_spool,
                    seen.as_ref().expect("UNION recursion has seen spine"),
                    ctx,
                )?;
                drop(round_spool);
                match maybe_frontier {
                    Some(f) => f,
                    None => break,
                }
            }
        } else if round_spool.is_empty() {
            break;
        } else {
            round_spool
        };

        // Check round budget AFTER verifying frontier is non-empty so the final empty check
        // at the limit is permitted.
        rounds += 1;
        if rounds > max_rounds {
            return Err(Error::RecursionLimitExceeded {
                cte: desc.cte_name.clone(),
                rounds,
                limit: max_rounds,
            });
        }

        let frontier_rows = frontier_spool.total_rows();
        if max_rows > 0 {
            cumulative_rows = cumulative_rows.saturating_add(frontier_rows);
            if cumulative_rows > max_rows {
                return Err(Error::SqlExec(format!(
                    "recursive CTE '{}' exceeded max_recursion_rows limit ({max_rows})",
                    desc.cte_name
                )));
            }
        }

        if let Some(ref mut seen_spine) = seen {
            insert_spool_into_spine(&frontier_spool, seen_spine, ctx)?;
            // Under memory pressure, flush `seen` to disk before launching the next step round
            // so local joins and distinct tables have maximum headroom.
            if ctx.memory_manager().used_bytes() >= ctx.memory_manager().spill_trigger_bytes() {
                seen_spine.flush_all_to_disk(false)?;
            }
        } else {
            append_spool_to_spool(&frontier_spool, &output_spool, ctx)?;
        }

        // Execute one round of `T(frontier, E)` in a fresh isolated RuntimeState.
        let next_spool = Arc::new(SpoolBuffer::new());
        let step_sink: BoxedSink = if desc.distinct {
            BoxedSink::new(DistinctSink::new(
                Arc::clone(&desc.schema),
                Arc::clone(&next_spool),
            ))
        } else {
            BoxedSink::new(BagFrontierSink::new(Arc::clone(&next_spool)))
        };
        let step_rt = RuntimeState::new_nested(
            &desc.step_plan,
            Arc::clone(&frontier_spool),
            &captured_spools,
        );
        step_rt.execute_nested_with_sink(&desc.step_plan, &desc.schema, serial, ctx, step_sink)?;
        // Promptly release the round's local joins/spools and spent frontier before next round.
        drop(step_rt);
        drop(frontier_spool);
        round_spool = next_spool;
    }

    // 4. Publish the final deduplicated result (for UNION) and seal `output_spool`.
    if let Some(seen_spine) = seen {
        drain_spine_to_spool(&seen_spine, &output_spool, ctx)?;
        drop(seen_spine);
    }
    output_spool.seal_checked(ctx)?;
    Ok(())
}

/// Subtract keys already present in `seen` from the deduplicated `round_spool`, returning
/// `Ok(None)` if every candidate was already seen.
fn anti_probe_frontier(
    round_spool: &Arc<SpoolBuffer>,
    seen: &ColumnarSpine,
    ctx: &ExecContext<'_>,
) -> Result<Option<Arc<SpoolBuffer>>> {
    if round_spool.is_empty() {
        return Ok(None);
    }
    let frontier_spool = Arc::new(SpoolBuffer::new());
    let snap = seen.snapshot();
    let mut probe =
        snap.weight_probe_with_account(Some(Arc::clone(ctx.stats.query_memory_account())));
    let source = SpoolSource::new_ordered(Arc::clone(round_spool));
    let mut local = source.init_local(ctx)?;
    let mut any_kept = false;

    while let Some(eb) = source.next_batch(&mut local, ctx)? {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let n = eb.num_rows();
        if n == 0 {
            continue;
        }
        let est = SpineKeySpec::FullRow.estimate_encoded_keys_bytes(&eb.batch, 0, n)?;
        let mut key_res = ctx.reserve_memory("recursive_antiprobe_keys");
        key_res.try_grow(est.peak_encode_bytes)?;
        let keys = SpineKeySpec::FullRow.encode_keys(&eb.batch)?;
        key_res.resize(keys.memory_bytes())?;

        // Sort row indices by encoded full-row key so `SpineWeightProbe` sweeps disk blocks
        // monotonically once per batch rather than thrashing across blocks.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_unstable_by(|&a, &b| keys.key_at(a).cmp(keys.key_at(b)));

        let mut keep = vec![false; n];
        let mut kept_count = 0usize;
        for (i, &row) in order.iter().enumerate() {
            if i & 63 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if probe.get_weight(keys.key_at(row))? <= 0 {
                keep[row] = true;
                kept_count += 1;
            }
        }
        drop(keys);
        drop(key_res);

        #[cfg(test)]
        crate::exec::profile::count("recursive_anti_rows", n);
        if kept_count == 0 {
            continue;
        }
        any_kept = true;
        #[cfg(test)]
        crate::exec::profile::count("recursive_frontier_rows", kept_count);

        let out_eb = if kept_count == n {
            ExecBatch::from_parts(eb.batch, None, eb.ownership)
        } else {
            let mask = BooleanArray::from(keep);
            let filtered = eb.into_filtered(&mask)?;
            ExecBatch::from_parts(filtered.batch, None, filtered.ownership)
        };
        frontier_spool.push_batch_checked(out_eb, ctx)?;
    }

    drop(probe);
    drop(snap);
    if any_kept {
        frontier_spool.seal_checked(ctx)?;
        Ok(Some(frontier_spool))
    } else {
        Ok(None)
    }
}

fn insert_spool_into_spine(
    spool: &Arc<SpoolBuffer>,
    spine: &mut ColumnarSpine,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let source = SpoolSource::new_ordered(Arc::clone(spool));
    let mut local = source.init_local(ctx)?;
    while let Some(eb) = source.next_batch(&mut local, ctx)? {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if !eb.is_empty() {
            let plain = ExecBatch::from_parts(eb.batch, None, eb.ownership);
            spine.insert_delta(&plain)?;
        }
    }
    Ok(())
}

fn append_spool_to_spool(
    src: &Arc<SpoolBuffer>,
    dst: &Arc<SpoolBuffer>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let source = SpoolSource::new_ordered(Arc::clone(src));
    let mut local = source.init_local(ctx)?;
    while let Some(eb) = source.next_batch(&mut local, ctx)? {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if !eb.is_empty() {
            dst.push_batch_checked(eb, ctx)?;
        }
    }
    Ok(())
}

fn drain_spine_to_spool(
    spine: &ColumnarSpine,
    dst: &Arc<SpoolBuffer>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let snap = spine.snapshot();
    if snap.is_physically_empty() {
        return Ok(());
    }
    let mut iter = snap.scan_all_with_account(
        ctx.cancelled,
        Some(Arc::clone(ctx.stats.query_memory_account())),
    )?;
    while let Some(eb) = iter.next_payload_batch()? {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if !eb.is_empty() {
            let plain = ExecBatch::from_parts(eb.batch, None, eb.ownership);
            dst.push_batch_checked(plain, ctx)?;
        }
    }
    Ok(())
}
