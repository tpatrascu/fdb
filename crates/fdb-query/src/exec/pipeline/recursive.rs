//! Semi-naive batch recursion driver (`WITH RECURSIVE`, P7.4 + G5 ENG-5).
//!
//! Coordinates anchor evaluation, frontier deduplication/anti-probing (for `UNION`) or bag
//! propagation (for `UNION ALL`), Mode I (`USING KEY`) keyed state upserts, non-linear product
//! rule evaluation (`R_old` / `R_new = R_old ⊔ Δ`), mutual recursion SCC fixpoints, round/row
//! budget enforcement, and spill-capable indexing without growing the Rust call stack.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use arrow_schema::SchemaRef;

use super::join::sip;
use super::keyed_state::{KeyedStateStore, MultiRowKeyedStore, SharedMultiRowState, SharedState};
use super::plan::{OpDesc, RecursiveLookupTarget, SharedHoistedJoin, StepRunner};
use super::seen::Seen;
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
use crate::exec::vec_expr::VecExpr;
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
    /// The recursion ends as soon as one of them is fulfilled.
    pub row_stops: Vec<RowStop>,
}

/// The only reader of a recursion needs no more than `offset + limit` rows that pass the filter, and
/// no later round changes a row that is there (REC-9, PL-16).
#[derive(Debug, Clone)]
pub struct RowStop {
    pub limit: BoundExpr,
    pub offset: Option<BoundExpr>,
    /// Over the columns of the only member.
    pub filter: Option<VecExpr>,
}

impl RowStop {
    /// How many rows of a frontier count.
    fn count(&self, frontier: &Arc<SpoolBuffer>, ctx: &ExecContext<'_>) -> Result<u64> {
        let Some(filter) = &self.filter else {
            return Ok(frontier.total_rows());
        };
        let source = SpoolSource::new_ordered(Arc::clone(frontier));
        let mut local = source.init_local(ctx)?;
        let mut rows = 0;
        while let Some(batch) = source.next_batch(&mut local, ctx)? {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !batch.is_empty() {
                let filters = std::slice::from_ref(filter);
                let kept = crate::exec::selection::sql_filter_project(&batch, filters, None, ctx)?;
                rows += kept.num_rows() as u64;
            }
        }
        Ok(rows)
    }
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

/// What all pipelines of one member write to.
struct RoundOutput {
    frontier: Mutex<FrontierBuf>,
    /// Only for `UNION`.
    seen: Option<Seen>,
    step_rows: AtomicU64,
    /// Off for the anchor, whose rows do not count.
    count_rows: AtomicBool,
    name: String,
}

/// UNION candidates enter the seen rows directly. [`Seen`] accepts each row from one worker only,
/// so equal candidates in two batches can never both enter the frontier. Workers only wait for
/// each other to add new rows to the frontier.
struct FusedSeenFrontierSink(Arc<RoundOutput>);

impl FusedSeenFrontierSink {
    fn push(&self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let out = &self.0;
        if out.count_rows.load(Ordering::Relaxed) {
            let rows = batch.num_rows() as u64;
            let count = out.step_rows.fetch_add(rows, Ordering::Relaxed) + rows;
            let limit = ctx.max_recursion_rows();
            if limit != 0 && count > limit {
                return Err(Error::RecursionLimitExceeded {
                    cte: out.name.clone(),
                    kind: crate::error::RecursionLimitKind::Rows,
                    count,
                    limit,
                });
            }
        }
        let push = |next: ExecBatch| {
            #[cfg(any(test, feature = "test-hooks"))]
            crate::exec::profile::count("recursive_frontier_rows", next.num_rows());
            out.frontier.lock().unwrap().push(next, ctx)
        };
        let Some(seen) = &out.seen else {
            return push(batch);
        };
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("recursive_anti_rows", batch.num_rows());
        seen.admit(batch, ctx, push)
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
    let Ok(tables_read) = ctx.tables() else {
        return InnerEstimate {
            rows: 0.0,
            rows_per_probe: 1.0,
        };
    };
    let mut rows = 0.0;
    let mut rows_per_probe = 0.0;
    for t in tables {
        if !t.key_columns.is_empty() {
            tables_read.learn_size(t.table_id);
        }
        let Some(stats) = tables_read.table_stats(t.table_id) else {
            continue;
        };
        rows += stats.est_rows;
        let columns = (!t.key_columns.is_empty())
            .then(|| tables_read.column_stats(t.table_id, stats.est_rows))
            .flatten();
        let ndv: Option<f64> = columns.and_then(|columns| {
            let ndv = |&c: &usize| columns.get(c).and_then(|s| s.ndv);
            t.key_columns.iter().map(ndv).product()
        });
        rows_per_probe += ndv.map_or(1.0, |ndv| (stats.est_rows / ndv.max(1.0)).max(1.0));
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
    // With the number of rows that are still missing.
    let mut row_stops = Vec::with_capacity(desc.row_stops.len());
    for stop in &desc.row_stops {
        let limit = eval_usize_limit(&stop.limit, ctx.params, "LIMIT")?;
        let offset = match &stop.offset {
            Some(offset) => eval_usize_limit(offset, ctx.params, "OFFSET")?,
            None => 0,
        };
        row_stops.push((stop, limit.saturating_add(offset) as u64));
    }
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
    let mut results: Vec<Arc<RoundOutput>> = Vec::with_capacity(num_members);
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
        let seen = (m.mode.distinct())
            .then(|| Seen::new(m.schema.clone(), ctx))
            .transpose()?;
        results.push(Arc::new(RoundOutput {
            frontier: Mutex::default(),
            seen,
            step_rows: AtomicU64::new(0),
            count_rows: AtomicBool::new(false),
            name: m.cte_name.clone(),
        }));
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
    for round in 0usize.. {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut frontiers: Vec<Arc<SpoolBuffer>> = Vec::with_capacity(num_members);
        for (m_idx, m) in desc.members.iter().enumerate() {
            results[m_idx].count_rows.store(true, Ordering::Relaxed);
            let buf = std::mem::take(&mut *results[m_idx].frontier.lock().unwrap());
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
        let mut enough = false;
        for (stop, missing) in &mut row_stops {
            *missing = missing.saturating_sub(stop.count(&frontiers[0], ctx)?);
            enough |= *missing == 0;
        }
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
                kind: crate::error::RecursionLimitKind::Rounds,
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
                #[cfg(any(test, feature = "test-hooks"))]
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
                    #[cfg(any(test, feature = "test-hooks"))]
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
            if let Some(seen) = &results[m_idx].seen {
                seen.finish(outputs[m_idx], ctx)?;
            }
            outputs[m_idx].seal_checked(ctx)?;
        } else {
            let _ = states[m_idx].take();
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
