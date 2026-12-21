//! Semi-naive batch recursion driver (`WITH RECURSIVE`, P7.4 + G5 ENG-5).
//!
//! Coordinates anchor evaluation, frontier deduplication/anti-probing (for `UNION`) or bag
//! propagation (for `UNION ALL`), Mode I (`USING KEY`) keyed state upserts, non-linear product
//! rule evaluation (`R_old` / `R_new = R_old ⊔ Δ`), mutual recursion SCC fixpoints, round/row
//! budget enforcement, and spill-capable indexing without growing the Rust call stack.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use arrow_schema::SchemaRef;

use super::join::sip;
use super::keyed_state::{KeyedStateStore, MultiRowKeyedStore, SharedMultiRowState, SharedState};
use super::plan::{OpDesc, RecursiveLookupTarget, SharedHoistedJoin, StepRunner};
use crate::dbsp::ops::{PositiveWeightExpander, align_batch_schema};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::pipeline::plan::{PipelinePlan, RuntimeState, StreamingStageDesc};
use crate::exec::pipeline::scan::eval_usize_limit;
use crate::exec::pipeline::scheduler::{Pipeline, execute_pipeline};
use crate::exec::pipeline::spool::{SpoolBuffer, SpoolSource};
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, ExecContext, PipelineSink, PipelineSource, VectorizedOp,
};
use crate::exec::spill::MemoryPressure;
use crate::exec::telemetry::{RecursionTermination, RecursiveTelemetry};
use crate::sql::expr::BoundExpr;
use crate::sql::ir::{RecursiveMode, RecursiveSelfRole};
use crate::types::TableId;

/// Default upper bound on nonempty frontiers per recursive evaluation (including the anchor).
pub const DEFAULT_MAX_RECURSION_ROUNDS: usize = 10_000;

/// Default `recursive_lazy_build_threshold` θ (ENG-4): probe a base-table index while the
/// cumulative frontier stays within 5% of the table's estimated row count.
pub const DEFAULT_RECURSIVE_LAZY_BUILD_THRESHOLD: f64 = 0.05;

/// Multi-row key index built over `R_old` and `Δ` of one group member for semi-naive
/// non-linear / mutual Mode F joins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRowIndexSpec {
    pub member_idx: usize,
    pub key_cols: Vec<usize>,
}

/// Read-only external spool injected into a recursive step variant's nested `PipelinePlan`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepExternalSpool {
    /// Current round's delta frontier `Δ_m` for member `m`.
    MemberDelta(usize),
    /// Mode I (`USING KEY`) full state scan of `recurring.<cte>`.
    KeyedStateScan,
    /// Mode F full scan of `R_old` for member `m` (fallback when not equi-joined via index).
    MemberOldScan(usize),
    /// Mode F full scan of `R_new = R_old ⊔ Δ` for member `m` (fallback when not equi-joined).
    MemberNewScan(usize),
    /// Read-only alias of `captured_outer_spools[cap_idx]`.
    CapturedOuter(usize),
}

/// One semi-naive evaluation variant of a step branch targeting `target_member_idx`.
#[derive(Debug, Clone)]
pub struct StepVariantDesc {
    pub target_member_idx: usize,
    pub label: String,
    /// External spool binding for local spools `0..external_spools.len()`.
    pub external_spools: Vec<StepExternalSpool>,
    /// `(member_idx, role)` pairs that must be non-empty for this variant to emit any rows.
    /// Used by the driver to skip empty-delta / empty-`R_old` variants in `O(1)`.
    pub non_empty_guards: Vec<(usize, RecursiveSelfRole)>,
    pub step_plan: PipelinePlan,
    /// Per-stage flag in `step_plan.stages`: `true` if the stage is invariant across rounds.
    pub hoisted: Vec<bool>,
    /// True if `step_plan` reads any `KeyedStateScan` external spool.
    pub scan_state: bool,
    /// Member indices whose `MemberOldScan` spool is actually read by `step_plan`.
    pub read_old_scans: Vec<usize>,
    /// Member indices whose `MemberNewScan` spool is actually read by `step_plan`.
    pub read_new_scans: Vec<usize>,
    /// Optional cross-variant sharing key for hoisted invariant `HashJoinBuild` stages in
    /// `step_plan.stages`, enabling invariant hash tables (e.g. `edges`) to be built once
    /// across all `k` semi-naive product-rule variants.
    pub shared_hoist_keys: Vec<Option<usize>>,
    /// ENG-4 adaptive frontier expansion: an alternative template of this same step that
    /// probes base-table secondary indexes instead of hashing them. `step_plan` then builds
    /// those tables' hash tables in lazily run hoisted stages read straight from the tables.
    pub adaptive: Option<Box<AdaptiveStepDesc>>,
}

impl StepVariantDesc {
    /// Whether every stage of `step_plan` that reads a base table, index, or view is hoisted.
    /// A step template reading a table each round would rescan it per round.
    pub(crate) fn reads_tables_only_when_hoisted(&self) -> bool {
        !self.step_plan.final_stage.reads_base_table()
            && self
                .step_plan
                .stages
                .iter()
                .zip(&self.hoisted)
                .all(|(st, &hoisted)| hoisted || !st.stage.reads_base_table())
    }
}

/// Index-probing twin of a [`StepVariantDesc`] (ENG-4).
///
/// Both templates compute the same step. The driver runs `inlj` while the rows its index
/// probes are expected to fetch, `cumulative frontier · Σ |E_t| / NDV_t(key)`, stay within
/// `θ · Σ |E_t|`, then switches for good to the hash template, whose hoisted build stages
/// first run (once) on the switch round.
#[derive(Debug, Clone)]
pub struct AdaptiveStepDesc {
    /// The step with each eligible indexed base-table join lowered to `IndexNestedLoopJoin`.
    /// Its own `adaptive` is `None`.
    pub inlj: StepVariantDesc,
    /// Tables probed by `inlj` (deduplicated by table). The driver reads their row counts and
    /// key statistics at the first round under the statement's catalog view.
    pub inner_tables: Vec<AdaptiveInnerTable>,
}

/// A base table probed through an index by an ENG-4 index template.
#[derive(Debug, Clone, PartialEq)]
pub struct AdaptiveInnerTable {
    pub table_id: TableId,
    pub name: String,
    /// Table column ordinals of the index prefix each probe binds.
    pub key_columns: Vec<usize>,
}

/// Per-member descriptor inside a [`RecursiveGroupDriverDesc`].
#[derive(Debug, Clone)]
pub struct RecMemberDriverDesc {
    pub output_spool_id: usize,
    pub cte_name: String,
    pub mode: RecursiveMode,
    pub schema: SchemaRef,
    /// Zero or more anchor pipelines executed in the outer `RuntimeState` before round 0.
    pub anchor_stages: Vec<StreamingStageDesc>,
}

/// Immutable blueprint for a coordinator-driven semi-naive recursive SCC group stage.
///
/// All maximal independent outer inputs referenced by any step branch are materialized once into
/// `captured_outer_spools` before this stage executes. Each [`StepVariantDesc`] runs in its own
/// isolated producer namespace where local spools `0..variant.external_spools.len()` are injected
/// by the driver per round.
#[derive(Debug, Clone)]
pub struct RecursiveGroupDriverDesc {
    pub members: Vec<RecMemberDriverDesc>,
    pub captured_outer_spools: Vec<usize>,
    pub multi_row_indexes: Vec<MultiRowIndexSpec>,
    pub variants: Vec<StepVariantDesc>,
    pub row_stop_limit: Option<RowStopLimit>,
}

/// `LIMIT` and `OFFSET` of the only reader of a `UNION ALL` recursion (REC-9). No later round
/// can change the result once the group has returned `offset + limit` rows.
#[derive(Debug, Clone)]
pub struct RowStopLimit {
    pub limit: BoundExpr,
    pub offset: Option<BoundExpr>,
}

/// Zero-copy schema alignment operator ensuring every anchor and step batch carries the exact
/// member schema field names and nullability flags.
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

/// Per-variant ENG-4 join-mode controller, advanced once per round the variant runs.
#[derive(Default)]
struct AdaptiveRoundState {
    /// Exact frontier rows fed to the variant so far, including the current round.
    cumulative_frontier_rows: u64,
    /// Estimated `|E|` and rows fetched per probe, resolved on the variant's first round.
    inner: Option<InnerEstimate>,
    /// Once hashed, every later round hashes: the table is already built.
    switched: bool,
}

/// What the ENG-4 rule knows about the probed tables.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct InnerEstimate {
    /// `Σ |E_t|`: rows the hash template builds.
    pub rows: f64,
    /// `Σ |E_t| / NDV_t(key)`: rows one frontier row fetches through the indexes.
    pub rows_per_probe: f64,
}

impl AdaptiveRoundState {
    /// Account this round's frontier and return `true` to probe the index, `false` to hash.
    fn next_round(
        &mut self,
        frontier_rows: u64,
        inner_tables: &[AdaptiveInnerTable],
        ctx: &ExecContext<'_>,
    ) -> bool {
        self.cumulative_frontier_rows = self.cumulative_frontier_rows.saturating_add(frontier_rows);
        if self.switched {
            return false;
        }
        let inner = *self
            .inner
            .get_or_insert_with(|| estimate_inner(inner_tables, ctx));
        let use_index = index_probe_round(
            ctx.recursive_lazy_build_threshold(),
            self.cumulative_frontier_rows,
            inner,
        );
        self.switched = !use_index;
        use_index
    }
}

/// ENG-4 mode rule: probe the index while the rows the probes are expected to fetch,
/// `cumulative frontier · rows_per_probe`, stay within `θ · |E|`; otherwise build the hash
/// table. Probing costs per fetched row, not per frontier row, so a high-degree frontier
/// switches sooner. `θ = 1.0` always probes and `θ = 0.0` always hashes.
pub(crate) fn index_probe_round(
    theta: f64,
    cumulative_frontier_rows: u64,
    inner: InnerEstimate,
) -> bool {
    if theta >= 1.0 {
        return true;
    }
    if theta <= 0.0 {
        return false;
    }
    (cumulative_frontier_rows as f64) * inner.rows_per_probe <= theta * inner.rows
}

/// Row counts and per-probe fanout of `tables` under the statement's catalog view (temporary
/// tables included). A table's fanout is `|E| / Π NDV(key column)` from the ENG-6 column
/// statistics, at least 1; without statistics it is 1, so the rule compares frontier rows
/// with `θ · |E|`. An unavailable row count counts as zero, which hashes.
fn estimate_inner(tables: &[AdaptiveInnerTable], ctx: &ExecContext<'_>) -> InnerEstimate {
    use crate::sql::opt::stats::TableStatsProvider;
    let catalog = match ctx.txn() {
        Ok(txn) => txn.catalog(),
        Err(_) => match ctx.db() {
            Ok(db) => crate::sql::temp_store::SessionCatalog::permanent(db),
            Err(_) => {
                return InnerEstimate {
                    rows: 0.0,
                    rows_per_probe: 1.0,
                };
            }
        },
    };
    let mut rows = 0.0;
    let mut rows_per_probe = 0.0;
    for t in tables {
        let Some(stats) = catalog.table_stats(t.table_id) else {
            continue;
        };
        rows += stats.est_rows;
        let ndv: Option<f64> = t
            .key_columns
            .iter()
            .map(|&c| stats.col_stats.get(c).and_then(|s| s.ndv))
            .product();
        rows_per_probe += match ndv {
            Some(ndv) if !t.key_columns.is_empty() => (stats.est_rows / ndv.max(1.0)).max(1.0),
            _ => 1.0,
        };
    }
    InnerEstimate {
        rows,
        rows_per_probe: rows_per_probe.max(1.0),
    }
}

/// Evaluate a recursive group to its fixpoint and return its per-round statistics.
///
/// `top_level` groups (not nested inside another group's step) also publish their round
/// boundaries to the statement's [`crate::exec::telemetry::ExecutionProgress`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_recursive_group_stage(
    outer_rt: &RuntimeState,
    stage_name: &str,
    desc: &RecursiveGroupDriverDesc,
    needed_outputs: &[bool],
    serial: bool,
    top_level: bool,
    ctx: &ExecContext<'_>,
) -> Result<RecursiveTelemetry> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let num_members = desc.members.len();
    let termination = if desc.members.iter().any(|m| match &m.mode {
        RecursiveMode::Keyed { keep_unchanged, .. } => !keep_unchanged,
        mode => mode.distinct(),
    }) {
        RecursionTermination::Fixpoint
    } else {
        RecursionTermination::EmptyFrontier
    };
    let mut telemetry = RecursiveTelemetry::new(termination);
    let builds_before = ctx.stats.snapshot();
    let progress = top_level.then(|| ctx.stats.progress());
    if let Some(p) = progress {
        let names: Vec<&str> = desc.members.iter().map(|m| m.cte_name.as_str()).collect();
        p.begin(&names.join(","));
    }
    let row_stop = match &desc.row_stop_limit {
        Some(stop) => {
            let limit = eval_usize_limit(&stop.limit, ctx.params, "LIMIT")?;
            let offset = match &stop.offset {
                Some(offset) => eval_usize_limit(offset, ctx.params, "OFFSET")?,
                None => 0,
            };
            Some(limit.saturating_add(offset) as u64)
        }
        None => None,
    };
    let outputs: Vec<&Arc<SpoolBuffer>> = desc
        .members
        .iter()
        .map(|m| outer_rt.spool(m.output_spool_id))
        .collect();
    let captured: Vec<Arc<SpoolBuffer>> = desc
        .captured_outer_spools
        .iter()
        .map(|&i| outer_rt.spool(i).clone())
        .collect();

    let mut states: Vec<Option<SharedState>> = Vec::with_capacity(num_members);
    let mut keeps: Vec<bool> = Vec::with_capacity(num_members);
    let mut results: Vec<Arc<Mutex<RoundOutput>>> = Vec::with_capacity(num_members);
    for m in &desc.members {
        let (st, keep) = match &m.mode {
            RecursiveMode::Keyed {
                key_col_indices,
                keep_unchanged,
            } => (
                Some(Arc::new(RwLock::new(KeyedStateStore::new(
                    m.schema.clone(),
                    key_col_indices.clone(),
                    ctx,
                )?))),
                *keep_unchanged,
            ),
            _ => (None, false),
        };
        states.push(st);
        keeps.push(keep);
        let seen = if m.mode.distinct() {
            Some(KeyedStateStore::new(
                m.schema.clone(),
                (0..m.schema.fields().len()).collect(),
                ctx,
            )?)
        } else {
            None
        };
        results.push(Arc::new(Mutex::new(RoundOutput {
            frontier: FrontierBuf::default(),
            seen,
            step_rows: 0,
            count_rows: false,
            name: m.cte_name.clone(),
        })));
    }

    // 1. Evaluate all anchor pipelines across all members.
    for (m_idx, m) in desc.members.iter().enumerate() {
        for (a_idx, anchor_stage) in m.anchor_stages.iter().enumerate() {
            let (src, mut ops) = outer_rt.build_stage(anchor_stage, ctx, None)?;
            ops.push(BoxedOp::new(SchemaAlignOp::new(m.schema.clone())));
            let sink = BoxedSink::new(FusedSeenFrontierSink(results[m_idx].clone()));
            execute_pipeline(
                &Pipeline::new(
                    format!("{stage_name}_m{m_idx}_anchor{a_idx}"),
                    src,
                    ops,
                    sink,
                )
                .with_serial(serial),
                ctx,
            )?;
        }
    }

    // 2. Determine which members need full `R_old`/`R_new` spools (scan fallbacks) and
    //    initialize multi-row indexes (`old_indexes`, `delta_indexes`).
    let mut needs_old_spool = vec![false; num_members];
    let mut needs_new_spool = vec![false; num_members];
    for v in desc
        .variants
        .iter()
        .flat_map(|v| std::iter::once(v).chain(v.adaptive.as_deref().map(|a| &a.inlj)))
    {
        for &m in &v.read_old_scans {
            needs_old_spool[m] = true;
        }
        for &m in &v.read_new_scans {
            needs_new_spool[m] = true;
        }
    }
    let mut old_indexes: Vec<SharedMultiRowState> =
        Vec::with_capacity(desc.multi_row_indexes.len());
    let mut delta_indexes: Vec<SharedMultiRowState> =
        Vec::with_capacity(desc.multi_row_indexes.len());
    for spec in &desc.multi_row_indexes {
        let schema = desc.members[spec.member_idx].schema.clone();
        old_indexes.push(Arc::new(RwLock::new(MultiRowKeyedStore::new(
            schema.clone(),
            spec.key_cols.clone(),
            ctx,
        )?)));
        delta_indexes.push(Arc::new(RwLock::new(MultiRowKeyedStore::new(
            schema,
            spec.key_cols.clone(),
            ctx,
        )?)));
    }
    // Register before the first frontier is installed, even for variants that first
    // run in a later round. Only indexes probed by an invariant scan need a summary.
    for variant in desc
        .variants
        .iter()
        .flat_map(|v| std::iter::once(v).chain(v.adaptive.as_deref().map(|a| &a.inlj)))
    {
        let plan = &variant.step_plan;
        for stage in plan
            .stages
            .iter()
            .map(|s| &s.stage)
            .chain([&plan.final_stage])
        {
            let Some((_, OpDesc::KeyedStateLookupJoin { target, .. })) =
                sip::candidate(&stage.source, &stage.ops, &variant.external_spools)
            else {
                continue;
            };
            let enable = |slot: &mut Option<sip::FrontierKeys>| {
                slot.get_or_insert_with(|| sip::FrontierKeys::new(ctx));
            };
            match *target {
                RecursiveLookupTarget::KeyedState => enable(
                    &mut states[variant.target_member_idx]
                        .as_ref()
                        .unwrap()
                        .write()
                        .unwrap()
                        .sip,
                ),
                RecursiveLookupTarget::MemberOld { index_slot } => {
                    enable(&mut old_indexes[index_slot].write().unwrap().sip)
                }
                // Every delta enters the new index, then moves into old after the step.
                RecursiveLookupTarget::MemberNew { index_slot } => {
                    enable(&mut delta_indexes[index_slot].write().unwrap().sip)
                }
            }
        }
    }
    let mut old_spools: Vec<Arc<SpoolBuffer>> = (0..num_members)
        .map(|_| Arc::new(SpoolBuffer::from_frontier(Vec::new())))
        .collect();
    let mut r_old_counts: Vec<u64> = vec![0; num_members];

    let mut runners: Vec<Option<StepRunner<'_>>> = (0..desc.variants.len()).map(|_| None).collect();
    let mut index_runners: Vec<Option<StepRunner<'_>>> =
        (0..desc.variants.len()).map(|_| None).collect();
    let mut adaptive: Vec<AdaptiveRoundState> = desc
        .variants
        .iter()
        .map(|_| AdaptiveRoundState::default())
        .collect();
    let mut shared_hoisted: HashMap<usize, SharedHoistedJoin> = HashMap::new();

    // 3. Semi-naive fixpoint loop across the SCC group.
    let mut returned_rows = 0u64;
    for round in 0usize.. {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut frontiers: Vec<Arc<SpoolBuffer>> = Vec::with_capacity(num_members);
        for (m_idx, m) in desc.members.iter().enumerate() {
            let buf = {
                let mut res = results[m_idx].lock().unwrap();
                res.count_rows = true;
                std::mem::take(&mut res.frontier)
            };
            let mut frontier = buf.finish(ctx)?;
            if let Some(state) = &states[m_idx] {
                // All worker pipelines have joined, so no reader can observe an
                // intermediate update or a partially installed round.
                frontier = upsert_round_with_diff(
                    &mut state.write().unwrap(),
                    frontier,
                    &m.cte_name,
                    round,
                    keeps[m_idx] || round == 0,
                    ctx,
                )?;
            }
            frontiers.push(frontier);
        }
        let frontier_rows: u64 = frontiers.iter().map(|f| f.total_rows()).sum();
        if round > 0 {
            telemetry.rounds += 1;
            ctx.stats.record_recursive_step_round();
        }
        if let Some(p) = progress {
            p.round(round, frontier_rows);
        }
        if frontier_rows == 0 && frontiers.iter().all(|f| f.is_empty()) {
            break;
        }
        telemetry.frontier(round, frontier_rows);
        ctx.stats.record_recursive_frontier(frontier_rows);
        returned_rows = returned_rows.saturating_add(frontier_rows);
        let enough = row_stop.is_some_and(|stop| returned_rows >= stop);
        if round >= ctx.max_recursion_rounds() && !enough {
            let cte = desc
                .members
                .iter()
                .zip(&frontiers)
                .find(|(_, f)| !f.is_empty())
                .map(|(m, _)| m.cte_name.clone())
                .unwrap_or_else(|| desc.members[0].cte_name.clone());
            return Err(Error::RecursionLimitExceeded {
                cte,
                kind: crate::RecursionLimitKind::Rounds,
                count: round as u64 + 1,
                limit: ctx.max_recursion_rounds() as u64,
            });
        }
        for (m_idx, m) in desc.members.iter().enumerate() {
            if states[m_idx].is_none()
                && !m.mode.distinct()
                && needed_outputs[m_idx]
                && !frontiers[m_idx].is_empty()
            {
                append_spool_to_spool(&frontiers[m_idx], outputs[m_idx], ctx)?;
            }
        }
        if enough {
            telemetry.termination = RecursionTermination::RowLimit;
            break;
        }
        for (slot, spec) in desc.multi_row_indexes.iter().enumerate() {
            let f = &frontiers[spec.member_idx];
            if !f.is_empty() {
                delta_indexes[slot].write().unwrap().append_spool(f, ctx)?;
            }
        }
        // `R_new = R_old ⊔ Δ` reads the spools of earlier rounds in place, so building it
        // never copies rows that are already in `R_old`.
        let share_rows = ctx.target_batch_size() as u64;
        let mut round_new_spools: Vec<Option<Arc<SpoolBuffer>>> = vec![None; num_members];
        for m_idx in 0..num_members {
            if needs_new_spool[m_idx] {
                round_new_spools[m_idx] = Some(SpoolBuffer::concat(
                    &[&old_spools[m_idx], &frontiers[m_idx]],
                    share_rows,
                    ctx,
                )?);
            }
        }

        for (v_idx, v) in desc.variants.iter().enumerate() {
            let skip = v.non_empty_guards.iter().any(|&(m, role)| match role {
                RecursiveSelfRole::Working | RecursiveSelfRole::Delta => frontiers[m].is_empty(),
                RecursiveSelfRole::Old => r_old_counts[m] == 0,
                RecursiveSelfRole::New => r_old_counts[m] == 0 && frontiers[m].is_empty(),
                RecursiveSelfRole::State => false,
            });
            if skip {
                continue;
            }
            let sink = BoxedSink::new(FusedSeenFrontierSink(results[v.target_member_idx].clone()));
            if let Some(adaptive_desc) = &v.adaptive {
                let frontier_rows = v
                    .external_spools
                    .iter()
                    .map(|ext| match *ext {
                        StepExternalSpool::MemberDelta(m) => frontiers[m].total_rows(),
                        _ => 0,
                    })
                    .sum();
                let use_index =
                    adaptive[v_idx].next_round(frontier_rows, &adaptive_desc.inner_tables, ctx);
                ctx.stats.record_recursive_round(use_index);
                if use_index {
                    telemetry.inlj_rounds += 1;
                } else {
                    telemetry.hash_rounds += 1;
                    // Rounds are numbered from the anchor, so step round `round + 1` reads
                    // this frontier.
                    telemetry.switch_round.get_or_insert(round as u64 + 1);
                }
                #[cfg(test)]
                crate::exec::profile::count(
                    if use_index {
                        "recursive_inlj_rounds"
                    } else {
                        "recursive_hash_rounds"
                    },
                    1,
                );
                if use_index {
                    if index_runners[v_idx].is_none() {
                        index_runners[v_idx] = Some(StepRunner::new(
                            &adaptive_desc.inlj,
                            desc.members[v.target_member_idx].schema.clone(),
                            &captured,
                            states[v.target_member_idx].clone(),
                            &old_indexes,
                            &delta_indexes,
                            &mut shared_hoisted,
                            ctx,
                        )?);
                    }
                    index_runners[v_idx].as_mut().unwrap().run(
                        &frontiers,
                        &old_spools,
                        &round_new_spools,
                        sink,
                        serial,
                        ctx,
                    )?;
                    continue;
                }
                // The switch is final: release the index template's hoisted state.
                index_runners[v_idx] = None;
            }
            if runners[v_idx].is_none() {
                runners[v_idx] = Some(StepRunner::new(
                    v,
                    desc.members[v.target_member_idx].schema.clone(),
                    &captured,
                    states[v.target_member_idx].clone(),
                    &old_indexes,
                    &delta_indexes,
                    &mut shared_hoisted,
                    ctx,
                )?);
            }
            runners[v_idx].as_mut().unwrap().run(
                &frontiers,
                &old_spools,
                &round_new_spools,
                sink,
                serial,
                ctx,
            )?;
        }

        // Release delta indexes before growing `old_indexes` to minimize peak memory.
        for delta_idx in &delta_indexes {
            delta_idx.write().unwrap().clear();
        }
        for (slot, spec) in desc.multi_row_indexes.iter().enumerate() {
            let f = &frontiers[spec.member_idx];
            if !f.is_empty() {
                old_indexes[slot].write().unwrap().append_spool(f, ctx)?;
            }
        }
        for m_idx in 0..num_members {
            if needs_old_spool[m_idx] || needs_new_spool[m_idx] {
                old_spools[m_idx] = match round_new_spools[m_idx].take() {
                    Some(new_sp) => new_sp,
                    None => SpoolBuffer::concat(
                        &[&old_spools[m_idx], &frontiers[m_idx]],
                        share_rows,
                        ctx,
                    )?,
                };
                // `R_old` keeps every earlier frontier. Under memory pressure, move the ones
                // still in memory to disk once instead of holding them until the fixpoint.
                // Waiting for a share of the trigger keeps each spilled part large, so a long
                // recursion does not leave a file per round.
                let memory = ctx.memory_manager();
                if memory.should_spill()
                    && old_spools[m_idx].in_memory_bytes() >= memory.spill_trigger_bytes() / 8
                {
                    #[cfg(test)]
                    crate::exec::profile::count("recursive_r_old_spills", 1);
                    old_spools[m_idx] = old_spools[m_idx].spill_in_memory_parts(ctx)?;
                }
            }
            r_old_counts[m_idx] = r_old_counts[m_idx].saturating_add(frontiers[m_idx].total_rows());
        }
    }

    drop(index_runners);
    drop(runners);
    drop(shared_hoisted);
    drop(old_indexes);
    drop(delta_indexes);
    drop(old_spools);

    for m_idx in 0..num_members {
        if needed_outputs[m_idx] {
            if let Some(state) = states[m_idx].take() {
                state.read().unwrap().scan_all(outputs[m_idx], ctx)?;
            }
            if let Some(seen) = results[m_idx].lock().unwrap().seen.take() {
                seen.scan_all(outputs[m_idx], ctx)?;
            }
            outputs[m_idx].seal_checked(ctx)?;
        } else {
            let _ = states[m_idx].take();
            let _ = results[m_idx].lock().unwrap().seen.take();
            outputs[m_idx].seal();
        }
    }
    let after = ctx.stats.snapshot();
    telemetry.invariant_builds = after
        .recursive_invariant_builds
        .saturating_sub(builds_before.recursive_invariant_builds);
    Ok(telemetry)
}

#[cfg(test)]
mod tests {
    use super::{InnerEstimate, index_probe_round};
    use crate::exec::profile::measure;
    use crate::{Database, DbConfig, SqlResult, SqlSession, Value};
    use std::sync::Arc;

    fn open(tag: &str, tight: bool) -> (std::path::PathBuf, Arc<Database>) {
        let dir = std::env::temp_dir().join(format!("fdb-recursive-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        // Profile counters are per thread.
        cfg.exec.worker_threads = 1;
        if tight {
            cfg.exec.memory_limit_bytes = 1 << 20;
            cfg.exec.spill_trigger_ratio = 0.25;
            cfg.exec.target_batch_size = 16;
        }
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        (dir, db)
    }

    fn rows(result: SqlResult) -> Vec<Vec<Value>> {
        let SqlResult::Query { rows, .. } = result else {
            panic!("expected a query result")
        };
        rows
    }

    #[test]
    fn growing_r_old_is_not_copied_every_round() {
        // Review 5bd8f2b F-04: each round copied all of R_old into a new spool, twice. Without
        // an index, both self-references read R_old or R_new through spools, and this
        // recursion adds one row per round.
        for tight in [false, true] {
            let n = 300usize;
            let (dir, db) = open(&format!("r-old-{tight}"), tight);
            let mut s = SqlSession::new(db.clone());
            let sql = format!(
                "WITH RECURSIVE r(n, pad) AS (
                    SELECT CAST(1 AS BIGINT), CAST('{}' AS VARCHAR)
                    UNION
                    SELECT a.n + 1, a.pad FROM r a, r b WHERE b.n = 1 AND a.n < {n}
                ) SELECT COUNT(*), MIN(n), MAX(n) FROM r",
                "x".repeat(2000)
            );
            let (result, p) = measure(false, || s.execute(&sql).unwrap());
            assert_eq!(
                rows(result),
                vec![vec![
                    Value::Int64(n as i64),
                    Value::Int64(1),
                    Value::Int64(n as i64)
                ]],
                "tight={tight}"
            );
            // Copying R_old wrote about n * n rows. Each row is now written a bounded number
            // of times: the output, and at most once more when memory is tight.
            let written = p.calls.get("spool_rows_written").copied().unwrap_or(0);
            eprintln!("tight={tight} n={n}: {written} spool rows written, {p:?}");
            assert!(
                written <= 4 * n,
                "tight={tight}: wrote {written} spool rows"
            );
            if tight {
                assert!(
                    p.calls
                        .get("recursive_r_old_spills")
                        .is_some_and(|&c| c > 0),
                    "the tight run must move R_old to disk: {p:?}"
                );
            }
            assert_eq!(db.memory_manager().used_bytes(), 0);
            drop(s);
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn many_matches_of_one_key_join_in_chunks() {
        // Review 5bd8f2b F-05: the R_old / Δ index lookup emitted one batch per matched row.
        // In the non-linear closure of a path, a node reaches every later node.
        let m = 64i64;
        let (dir, db) = open("keyed-lookup", false);
        let mut s = SqlSession::new(db.clone());
        s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
            .unwrap();
        let values: Vec<String> = (0..m - 1).map(|i| format!("({i},{})", i + 1)).collect();
        s.execute(&format!("INSERT INTO edges VALUES {}", values.join(",")))
            .unwrap();
        let sql = "WITH RECURSIVE p(a, b) AS (
                SELECT src, dst FROM edges
                UNION
                SELECT p1.a, p2.b FROM p p1 JOIN p p2 ON p1.b = p2.a
            ) SELECT COUNT(*), SUM(b - a) FROM p";
        let plan = format!("{:?}", s.execute(&format!("EXPLAIN {sql}")).unwrap());
        assert!(plan.contains("KeyedStateLookupJoin"), "{plan}");
        let (result, p) = measure(false, || s.execute(sql).unwrap());
        let pairs = m * (m - 1) / 2;
        let distance: i64 = (1..m).map(|d| d * (m - d)).sum();
        assert_eq!(
            rows(result),
            vec![vec![Value::Int64(pairs), Value::Int64(distance)]]
        );
        // The matches of one probe batch fit in one chunk, so each probe batch yields at most
        // one output batch. One batch per match was more than the number of pairs.
        let probes = p.calls["keyed_lookup_probe_batches"];
        let batches = p.calls["keyed_lookup_output_batches"];
        eprintln!("{pairs} pairs: {probes} probe batches, {batches} output batches");
        assert!(
            batches <= probes && (probes as i64) < pairs,
            "{batches} lookup output batches for {probes} probe batches and {pairs} pairs"
        );
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(s);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sip_uses_the_current_hash_build_each_round() {
        let (dir, db) = open("sip-delta", false);
        let mut s = SqlSession::new(db.clone());
        s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
            .unwrap();
        s.execute("INSERT INTO edges VALUES (1,2),(2,3),(3,4),(40,41)")
            .unwrap();
        // Keep the written orientation so each round builds the frontier and scans edges.
        let stmt = s
            .prepare_unoptimized(
                "WITH RECURSIVE r(v) AS (
            SELECT CAST(1 AS BIGINT) UNION
            SELECT e.dst FROM edges e JOIN r ON e.src=r.v
        ) SELECT v FROM r ORDER BY v",
            )
            .unwrap();
        let (result, profile) = measure(false, || s.execute_prepared(&stmt, &[]).unwrap());
        assert_eq!(rows(result), [1, 2, 3, 4].map(|v| vec![Value::Int64(v)]));
        // Three rounds with one matching edge each, then no matches.
        assert_eq!(
            profile.calls.get("sip_rows_skipped"),
            Some(&13),
            "{profile:?}"
        );
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(s);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sip_prunes_invariant_edges_without_losing_earlier_frontiers() {
        let (dir, db) = open("sip", false);
        let mut s = SqlSession::new(db.clone());
        s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
            .unwrap();
        // -5 is required long after it leaves the frontier. Key 2 only becomes
        // visible later. Zero falls inside the range but misses the Bloom filter.
        s.execute("INSERT INTO edges VALUES (-5,1),(-5,2),(-5,3),(2,4),(0,5),(100,5),(NULL,5)")
            .unwrap();
        for (mode, prefix) in [("USING KEY(v)", "recurring."), ("", "")] {
            let sql = format!(
                "WITH RECURSIVE r(v) {mode} AS (
                VALUES (CAST(-5 AS BIGINT)), (CAST(1 AS BIGINT))
                UNION
                SELECT r.v+1 FROM edges e JOIN {prefix}r s ON e.src=s.v
                JOIN r ON r.v=e.dst WHERE r.v<6
            ) SELECT v FROM r ORDER BY v"
            );
            let plan = s
                .execute(&format!("EXPLAIN {sql}"))
                .unwrap()
                .format_pretty();
            assert!(plan.contains("KeyedStateLookupJoin"), "{plan}");
            let (reference, baseline) = measure(true, || rows(s.execute(&sql).unwrap()));
            let (actual, profile) = measure(false, || rows(s.execute(&sql).unwrap()));
            assert_eq!(actual, reference, "{plan}");
            assert_eq!(actual, [-5, 1, 2, 3, 4, 5].map(|v| vec![Value::Int64(v)]));
            assert!(!baseline.calls.contains_key("sip_rows_skipped"));
            assert!(
                profile
                    .calls
                    .get("sip_rows_skipped")
                    .is_some_and(|&n| n > 0),
                "{plan}\n{profile:?}"
            );
            assert_eq!(db.memory_manager().used_bytes(), 0);
            assert_eq!(db.spill_manager().active_file_count(), 0);
        }
        drop(s);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn index_probe_round_follows_threshold_bounds() {
        let inner = |rows, rows_per_probe| InnerEstimate {
            rows,
            rows_per_probe,
        };
        // θ = 1.0 always probes and θ = 0.0 always hashes, whatever the sizes.
        assert!(index_probe_round(1.0, u64::MAX, inner(0.0, 1.0)));
        assert!(!index_probe_round(0.0, 0, inner(1e9, 1.0)));
        // Without key statistics, probe while the cumulative frontier is within θ·|E|.
        assert!(index_probe_round(0.05, 50, inner(1000.0, 1.0)));
        assert!(!index_probe_round(0.05, 51, inner(1000.0, 1.0)));
        // With an average of 10 matches per probe, the fetched rows reach θ·|E| 10x sooner.
        assert!(index_probe_round(0.05, 5, inner(1000.0, 10.0)));
        assert!(!index_probe_round(0.05, 6, inner(1000.0, 10.0)));
        // An unknown (zero) table estimate hashes, as before ENG-4.
        assert!(!index_probe_round(0.05, 1, inner(0.0, 1.0)));
    }
}
