//! Semi-naive batch recursion driver (`WITH RECURSIVE`, P7.4).
//!
//! Coordinates anchor evaluation, frontier deduplication/anti-probing (for `UNION`) or bag
//! propagation (for `UNION ALL`), round budget enforcement, spill-capable `seen` indexing, and
//! iterative step template execution without growing the Rust call stack.

use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;

use super::keyed_state::KeyedStateStore;
use super::plan::StepRunner;
use crate::dbsp::ops::{PositiveWeightExpander, align_batch_schema};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::pipeline::plan::{PipelinePlan, RuntimeState, StreamingStageDesc};
use crate::exec::pipeline::scheduler::{Pipeline, execute_pipeline};
use crate::exec::pipeline::spool::{SpoolBuffer, SpoolSource};
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, ExecContext, PipelineSink, PipelineSource, VectorizedOp,
};
use crate::exec::spill::MemoryPressure;
use crate::sql::ir::RecursiveMode;

/// Default upper bound on nonempty frontiers per recursive evaluation (including the anchor).
pub const DEFAULT_MAX_RECURSION_ROUNDS: usize = 10_000;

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
    pub mode: RecursiveMode,
    pub schema: SchemaRef,
    pub captured_outer_spools: Vec<usize>,
    pub step_plan: PipelinePlan,
    pub hoisted: Vec<bool>,
    pub scan_state: bool,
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

#[derive(Default)]
struct FrontierBuf {
    batches: Vec<ExecBatch>,
    bytes: usize,
    spilled: Option<Arc<SpoolBuffer>>,
}

impl FrontierBuf {
    fn push(&mut self, b: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if let Some(spool) = &self.spilled {
            return spool.push_batch_checked(b, ctx);
        }
        let template = ctx.reserve_memory("recursive_frontier");
        let b = match StagedBatch::prepare(
            b,
            &template,
            self.bytes,
            Some(ctx.memory_manager().spill_trigger_bytes() / 4),
        )? {
            PrepareStage::Ready {
                staged,
                pressure: MemoryPressure::Ok,
            } => {
                self.bytes += staged.reserved_bytes();
                self.batches.push(staged.into_charged_batch());
                return Ok(());
            }
            PrepareStage::Ready { staged, .. } => staged.into_charged_batch(),
            PrepareStage::NeedCapacity { batch, .. } => batch,
        };
        let spool = Arc::new(SpoolBuffer::new());
        self.batches.push(b);
        spool.spill_batches(std::mem::take(&mut self.batches), ctx)?;
        self.spilled = Some(spool);
        Ok(())
    }

    fn finish(self, ctx: &ExecContext<'_>) -> Result<Arc<SpoolBuffer>> {
        if let Some(spool) = self.spilled {
            spool.seal_checked(ctx)?;
            Ok(spool)
        } else {
            Ok(Arc::new(SpoolBuffer::from_frontier(self.batches)))
        }
    }
}

struct RoundOutput {
    frontier: FrontierBuf,
    seen: Option<KeyedStateStore>,
    step_rows: u64,
    count_rows: bool,
    name: String,
}

/// UNION candidates enter the seen index directly. A shared lock serializes
/// the probe and insertion across workers, so equal candidates in two
/// batches can never both enter the frontier.
struct FusedSeenFrontierSink(Arc<Mutex<RoundOutput>>);

impl FusedSeenFrontierSink {
    fn push(&self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut out = self.0.lock().unwrap();
        if out.count_rows {
            out.step_rows = out.step_rows.saturating_add(batch.num_rows() as u64);
            let limit = ctx.max_recursion_rows();
            if limit != 0 && out.step_rows > limit {
                return Err(Error::RecursionLimitExceeded {
                    cte: out.name.clone(),
                    kind: crate::RecursionLimitKind::Rows,
                    count: out.step_rows,
                    limit,
                });
            }
        }
        let next = if let Some(seen) = &mut out.seen {
            #[cfg(test)]
            crate::exec::profile::count("recursive_anti_rows", batch.num_rows());
            let Some(changed) = seen.upsert(batch, None, ctx)? else {
                return Ok(());
            };
            changed
        } else {
            batch
        };
        #[cfg(test)]
        crate::exec::profile::count("recursive_frontier_rows", next.num_rows());
        out.frontier.push(next, ctx)
    }
}

impl PipelineSink for FusedSeenFrontierSink {
    type LocalState = ();
    fn init_local(&self, _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
    fn consume(&self, batch: ExecBatch, _: &mut (), ctx: &ExecContext<'_>) -> Result<bool> {
        if batch.weights.is_none() {
            self.push(batch, ctx)?;
        } else {
            let mut exp = PositiveWeightExpander::new(
                batch,
                ctx.target_batch_size(),
                ctx.op_context().chunk_budget_bytes(4),
                ctx.reserve_memory("recursive_bag_expander"),
            );
            while let Some(chunk) = exp.next_chunk()? {
                if !chunk.is_empty() {
                    self.push(
                        ExecBatch::from_parts(chunk.batch, None, chunk.ownership),
                        ctx,
                    )?;
                }
            }
        }
        Ok(true)
    }
    fn combine(&self, _: (), _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
    fn finalize(&self, _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
    fn supports_parallel(&self) -> bool {
        true
    }
}

fn upsert_round_with_diff(
    store: &mut KeyedStateStore,
    raw: Arc<SpoolBuffer>,
    cte: &str,
    round: usize,
    keep: bool,
    ctx: &ExecContext<'_>,
) -> Result<Arc<SpoolBuffer>> {
    let duplicate = Some((cte, round));
    if let [batch] = raw.batches() {
        // A single admitted candidate batch is already a valid frontier
        // whenever all rows changed. Reuse its ownership without restaging.
        let diff = store.upsert(batch.clone(), duplicate, ctx)?;
        if keep
            || diff
                .as_ref()
                .is_some_and(|b| b.num_rows() == batch.num_rows())
        {
            return Ok(raw);
        }
        let mut next = FrontierBuf::default();
        if let Some(b) = diff {
            next.push(b, ctx)?;
        }
        return next.finish(ctx);
    }
    let source = SpoolSource::new_ordered(raw.clone());
    let mut local = source.init_local(ctx)?;
    let mut changed = FrontierBuf::default();
    let mut round_keys = None;
    let total = raw.total_rows();
    while let Some(batch) = source.next_batch(&mut local, ctx)? {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // For a single batch the store checks adjacent sorted keys itself.
        // Across batches keep a separate spillable index, including unchanged
        // candidates which must also participate in duplicate detection.
        if (batch.num_rows() as u64) < total {
            let keys = store.keys(&batch)?;
            let n = keys.num_rows();
            if round_keys.is_none() {
                round_keys = Some(KeyedStateStore::new(
                    keys.schema(),
                    (0..keys.num_columns()).collect(),
                    ctx,
                )?);
            }
            if round_keys
                .as_mut()
                .unwrap()
                .upsert(ExecBatch::new(keys), duplicate, ctx)?
                .is_none_or(|b| b.num_rows() != n)
            {
                return Err(Error::DuplicateRecursiveKey {
                    cte: cte.into(),
                    round,
                });
            }
        }
        if let Some(diff) = store.upsert(batch, duplicate, ctx)?
            && !keep
        {
            changed.push(diff, ctx)?;
        }
    }
    if keep { Ok(raw) } else { changed.finish(ctx) }
}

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
    let output = outer_rt.spool(desc.output_spool_id);
    let captured: Vec<_> = desc
        .captured_outer_spools
        .iter()
        .map(|&i| outer_rt.spool(i).clone())
        .collect();
    let new_store = |cols| KeyedStateStore::new(desc.schema.clone(), cols, ctx);
    let (state, keep) = match &desc.mode {
        RecursiveMode::Keyed {
            key_col_indices,
            keep_unchanged,
        } => (
            Some(Arc::new(std::sync::RwLock::new(new_store(
                key_col_indices.clone(),
            )?))),
            *keep_unchanged,
        ),
        _ => (None, false),
    };
    let results = Arc::new(Mutex::new(RoundOutput {
        seen: if desc.mode.distinct() {
            Some(new_store((0..desc.schema.fields().len()).collect())?)
        } else {
            None
        },
        frontier: FrontierBuf::default(),
        count_rows: false,
        step_rows: 0,
        name: desc.cte_name.clone(),
    }));
    let sink = || BoxedSink::new(FusedSeenFrontierSink(results.clone()));
    {
        let (src, mut ops) = outer_rt.build_stage(anchor_stage, ctx, None)?;
        ops.push(BoxedOp::new(SchemaAlignOp::new(desc.schema.clone())));
        execute_pipeline(
            &Pipeline::new(format!("{stage_name}_anchor"), src, ops, sink()).with_serial(serial),
            ctx,
        )?;
    }
    let mut runner = None;
    for round in 0usize.. {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let buf = {
            let mut res = results.lock().unwrap();
            res.count_rows = true;
            std::mem::take(&mut res.frontier)
        };
        let mut frontier = buf.finish(ctx)?;
        if let Some(state) = &state {
            // All worker pipelines have joined, so no reader can observe an
            // intermediate update or a partially installed round.
            frontier = upsert_round_with_diff(
                &mut state.write().unwrap(),
                frontier,
                &desc.cte_name,
                round,
                keep || round == 0,
                ctx,
            )?;
        }
        if frontier.is_empty() {
            break;
        }
        if round >= ctx.max_recursion_rounds() {
            return Err(Error::RecursionLimitExceeded {
                cte: desc.cte_name.clone(),
                kind: crate::RecursionLimitKind::Rounds,
                count: round as u64 + 1,
                limit: ctx.max_recursion_rounds() as u64,
            });
        }
        if state.is_none() && !desc.mode.distinct() {
            append_spool_to_spool(&frontier, output, ctx)?;
        }
        if runner.is_none() {
            runner = Some(StepRunner::new(
                desc,
                &captured,
                frontier.clone(),
                state.clone(),
                ctx,
            )?);
        }
        runner
            .as_mut()
            .unwrap()
            .run(frontier, sink(), serial, ctx)?;
    }
    drop(runner);
    if let Some(state) = state {
        state.read().unwrap().scan_all(output, ctx)?;
    }
    if let Some(seen) = results.lock().unwrap().seen.take() {
        seen.scan_all(output, ctx)?;
    }
    output.seal_checked(ctx)
}
