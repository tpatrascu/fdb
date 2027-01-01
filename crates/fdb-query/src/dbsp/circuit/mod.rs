//! Composable `PlanGraph -> DbspCircuit` lowering and incremental execution engine.
//!
//! Lowers any incrementalizable optimizer [`PlanGraph`] (excluding `DbspCompat::BatchOnly`
//! constructs, undecorrelated `Apply`, query parameters, and `_row_id`) into a topological DAG
//! of stateless Arrow operators and spine-backed stateful DBSP operators (`SpineDistinctOp`,
//! `SpineBilinearJoinOp`, `SpineOuterJoinOp`, `SpineSemiJoinOp`, `SpineGroupByOp`,
//! `SpineWindowOp`, `SpineTopKOp`) feeding a canonical `FullRow` output [`ColumnarSpine`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, new_null_array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};

use crate::dbsp::ops::agg::{PreparedGroupByStep, SpineGroupByOp};
use crate::dbsp::ops::distinct::{PreparedDistinctStep, SpineDistinctOp};
use crate::dbsp::ops::fixed_point::{
    FixedPointOp, InnerJoinSpec, InnerStepOp, PreparedFixedPointStep, RecMemberSpec,
};
use crate::dbsp::ops::join::{
    JoinKeySpec, PreparedJoinStep, SpineBilinearJoinOp, SpineOuterJoinOp, SpineSemiJoinOp,
};
use crate::dbsp::ops::topk::{PreparedTopKStep, SpineTopKOp};
use crate::dbsp::ops::window::{PreparedWindowStep, SpineWindowOp};
use crate::dbsp::ops::{SpineFactory, align_batch_schema, with_uniform_weight};
use crate::dbsp::retire::RetireSlots;
use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, compact_owned_byte_view_record_batch, rows_to_record_batch,
    value_to_array, zero_col_record_batch,
};
use crate::exec::join_core::{Comparison, conjuncts, resolve_join_key_pair};
use crate::exec::pipeline::agg::VecAggSpec;
use crate::exec::pipeline::sort::SortKeySpec;
use crate::exec::pipeline::window::VecWindowFunc;
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::workspace::admission_scope;
use crate::exec::spill::{
    ColumnarSpine, MemoryManager, OpContext, PreparedSpineUpdate, ReservationKind,
    RetiredSpineResources, SpillManager, SpineKeySpec, SpineSnapshot, SpineStats,
    exec_batch_memory_bytes, logical_exec_batch_bytes, logical_record_batch_bytes,
};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::{CteId, JoinKind, WindowFrameBoundSpec, WindowFrameUnits};
use crate::sql::expr::eval_expr;
use crate::sql::ir::{
    ColId, DbspCompat, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode, TableColRef,
};
use crate::sql::types::ColumnMeta;
use crate::types::ViewRefreshMode;
use crate::types::{DataType, TableId, TableSchema, Value, ViewId};

/// Identifier of one stream (node) inside a compiled [`DbspCircuit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId(pub usize);

/// Explicit mapping from a logical [`PlanGraph`] node to either an outer [`CircuitOp`] or an
/// inner operator lowered inside a [`CircuitOp::FixedPoint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LogicalOpLocation {
    Outer(StreamId),
    InnerSelfLeaf { owner: StreamId },
    InnerStep { owner: StreamId, inner_idx: u32 },
}

/// Group-commit execution mode for a [`DbspCircuit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitCommitMode {
    /// Non-cascading stateless linear DAG: concurrent transactions can evaluate deltas and stage
    /// standalone L0 `MemSpineRun`s lock-free outside `circuit_lock` when weight/budget headroom
    /// admits them.
    OptimisticLinear,
    /// Stateful or cascading circuit (or linear fallback): prepared and staged under the exact
    /// serialized topological path before WAL submission.
    ExactFallback,
}

/// Aggregated memory/disk/compaction telemetry across all spines owned by a materialized view.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ViewSpineStats {
    pub spine_count: usize,
    pub total_mem_bytes: usize,
    pub total_disk_bytes: u64,
    pub mem_runs: usize,
    pub disk_runs: usize,
    pub compactions: u64,
    #[doc(hidden)]
    pub total_reserved_bytes: usize,
}

impl ViewSpineStats {
    fn add_spine(&mut self, s: SpineStats) {
        self.spine_count += 1;
        self.total_mem_bytes = self.total_mem_bytes.saturating_add(s.total_mem_bytes);
        self.total_disk_bytes = self.total_disk_bytes.saturating_add(s.total_disk_bytes);
        self.mem_runs = self.mem_runs.saturating_add(s.mem_runs);
        self.disk_runs = self.disk_runs.saturating_add(s.disk_runs);
        self.compactions = self.compactions.saturating_add(s.compactions);
        self.total_reserved_bytes = self
            .total_reserved_bytes
            .saturating_add(s.total_reserved_bytes);
    }
}

/// Catalog metadata for an upstream materialized view referenced via `RelNode::ViewScan`.
#[derive(Debug, Clone)]
pub struct ViewLookupInfo {
    pub view_id: ViewId,
    pub registration_id: u64,
    pub refresh_mode: ViewRefreshMode,
    pub output_schema: SchemaRef,
}

/// Catalog interface required by [`validate_dbsp_plan`] and [`lower_plan_graph_to_circuit`].
pub trait CircuitCatalog {
    /// Only storage-backed circuits can reconstruct discarded inputs.
    #[doc(hidden)]
    fn topk_spare_rows(&self) -> Option<usize> {
        None
    }
    fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema>;
    fn lookup_view_info(&self, view_name: &str) -> Option<ViewLookupInfo>;
}

// ============================================================================
// Validation (`validate_dbsp_plan`)
// ============================================================================

use crate::exec::pipeline::table_func::TableFuncOp;

enum CircuitOp {
    TableFunc {
        input: Option<StreamId>,
        op: TableFuncOp,
        output_schema: SchemaRef,
    },
    Scan {
        plan_node_id: NodeId,
        table_id: TableId,
        table_name: String,
        cols: Vec<ScanColSource>,
        output_schema: SchemaRef,
        pushed_filter: Option<VecExpr>,
    },
    ViewScan {
        view_id: ViewId,
        view_name: String,
        projection: Vec<usize>,
        output_schema: SchemaRef,
        is_full_identity: bool,
    },
    Values {
        init_rows: Vec<Vec<crate::sql::expr::BoundExpr>>,
        /// Constant row count kept for `EXPLAIN DBSP` after `init_rows` is consumed (`F-015`).
        init_row_count: usize,
        output_schema: SchemaRef,
    },
    Empty {
        output_schema: SchemaRef,
    },
    Filter {
        input: StreamId,
        predicate: VecExpr,
        output_schema: SchemaRef,
    },
    Project {
        input: StreamId,
        exprs: Vec<VecExpr>,
        output_types: Vec<DataType>,
        output_schema: SchemaRef,
    },
    UnionAll {
        inputs: Vec<StreamId>,
        output_schema: SchemaRef,
    },
    Negate {
        input: StreamId,
        output_schema: SchemaRef,
    },
    Distinct {
        input: StreamId,
        op: SpineDistinctOp,
    },
    BilinearJoin {
        left: StreamId,
        right: StreamId,
        op: Box<SpineBilinearJoinOp>,
    },
    OuterJoin {
        left: StreamId,
        right: StreamId,
        op: Box<SpineOuterJoinOp>,
    },
    SemiJoin {
        left: StreamId,
        right: StreamId,
        op: Box<SpineSemiJoinOp>,
    },
    GroupBy {
        input: StreamId,
        op: SpineGroupByOp,
    },
    Window {
        input: StreamId,
        op: SpineWindowOp,
    },
    TopK {
        input: StreamId,
        op: SpineTopKOp,
    },
    RecursiveOutput {
        group: StreamId,
        member: usize,
        output_schema: SchemaRef,
    },
    FixedPoint {
        bases: Vec<Option<StreamId>>,
        captured: Vec<StreamId>,
        op: FixedPointOp,
    },
}

impl CircuitOp {
    fn add_stats(&self, stats: &mut ViewSpineStats) {
        match self {
            CircuitOp::Distinct { op, .. } => stats.add_spine(op.stats()),
            CircuitOp::BilinearJoin { op, .. } => {
                let (l, r) = op.stats();
                stats.add_spine(l);
                stats.add_spine(r);
            }
            CircuitOp::OuterJoin { op, .. } => {
                use crate::dbsp::ops::StateSlots;
                for (_, _, spine) in op.slots() {
                    stats.add_spine(spine.stats());
                }
            }
            CircuitOp::SemiJoin { op, .. } => {
                let (l, r, rc) = op.stats();
                stats.add_spine(l);
                stats.add_spine(r);
                if let Some(rc) = rc {
                    stats.add_spine(rc);
                }
            }
            CircuitOp::GroupBy { op, .. } => {
                for s in op.stats() {
                    stats.add_spine(s);
                }
            }
            CircuitOp::Window { op, .. } => stats.add_spine(op.stats()),
            CircuitOp::TopK { op, .. } => stats.add_spine(op.stats()),
            CircuitOp::FixedPoint { op, .. } => {
                for s in op.stats() {
                    stats.add_spine(s);
                }
            }
            CircuitOp::Scan { .. }
            | CircuitOp::ViewScan { .. }
            | CircuitOp::Values { .. }
            | CircuitOp::Empty { .. }
            | CircuitOp::RecursiveOutput { .. }
            | CircuitOp::TableFunc { .. }
            | CircuitOp::Filter { .. }
            | CircuitOp::Project { .. }
            | CircuitOp::UnionAll { .. }
            | CircuitOp::Negate { .. } => {}
        }
    }

    fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        match self {
            CircuitOp::Distinct { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::BilinearJoin { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::OuterJoin { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::SemiJoin { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::GroupBy { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::Window { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::TopK { op, .. } => op.flush_to_disk(sync_data),
            CircuitOp::FixedPoint { op, .. } => op.flush_to_disk(sync_data),
            _ => Ok(()),
        }
    }
}

enum PreparedOpStep {
    Distinct(StreamId, PreparedDistinctStep),
    BilinearJoin(StreamId, PreparedJoinStep),
    OuterJoin(StreamId, PreparedJoinStep),
    SemiJoin(StreamId, PreparedJoinStep),
    GroupBy(StreamId, PreparedGroupByStep),
    Window(StreamId, PreparedWindowStep),
    TopK(StreamId, PreparedTopKStep),
    FixedPoint(StreamId, PreparedFixedPointStep),
}

/// Complete pre-admitted update for one [`DbspCircuit`] step, prepared prior to WAL submission.
///
/// Applying via [`DbspCircuit::apply_prepared`] is strictly infallible and performs zero block
/// reads, zero spill writes, and zero compactions.
pub struct PreparedCircuitStep {
    op_steps: Vec<PreparedOpStep>,
    /// `None` if the circuit keeps no result.
    output_update: Option<PreparedSpineUpdate>,
    out_delta: SpineSnapshot,
    /// Retirement storage sized pre-WAL for every spine this step installs, so
    /// [`DbspCircuit::apply_prepared`] never allocates at Stage 3.
    retired: RetireSlots<RetiredSpineResources>,
}

impl PreparedCircuitStep {
    #[doc(hidden)]
    pub fn refill_early(&self) -> bool {
        self.op_steps
            .iter()
            .any(|step| matches!(step,PreparedOpStep::TopK(_,s) if s.refill_early))
    }
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    /// The result after this step, `None` if the circuit keeps none.
    #[inline]
    pub fn output_snapshot(&self) -> Option<SpineSnapshot> {
        self.output_update
            .as_ref()
            .map(PreparedSpineUpdate::snapshot)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.out_delta.is_physically_empty()
            && (self.output_update.as_ref()).is_none_or(PreparedSpineUpdate::is_noop)
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        let ops_compactions: u64 = self
            .op_steps
            .iter()
            .map(PreparedOpStep::added_compactions)
            .fold(0u64, u64::saturating_add);
        self.output_update
            .as_ref()
            .map_or(0, PreparedSpineUpdate::added_compactions)
            .saturating_add(ops_compactions)
    }
}

impl PreparedOpStep {
    /// Upper bound on the retired spine owners this step's operator pushes when applied.
    fn retired_spine_count(&self) -> usize {
        match self {
            PreparedOpStep::BilinearJoin(..)
            | PreparedOpStep::OuterJoin(..)
            | PreparedOpStep::SemiJoin(..) => PreparedJoinStep::RETIRED_SPINE_COUNT,
            PreparedOpStep::GroupBy(_, st) => st.retired_spine_count(),
            PreparedOpStep::FixedPoint(_, st) => st.retired_spine_count(),
            PreparedOpStep::Distinct(..)
            | PreparedOpStep::Window(..)
            | PreparedOpStep::TopK(..) => 1,
        }
    }

    #[inline]
    fn added_compactions(&self) -> u64 {
        match self {
            PreparedOpStep::Distinct(_, st) => st.added_compactions(),
            PreparedOpStep::BilinearJoin(_, st)
            | PreparedOpStep::OuterJoin(_, st)
            | PreparedOpStep::SemiJoin(_, st) => st.added_compactions(),
            PreparedOpStep::GroupBy(_, st) => st.added_compactions(),
            PreparedOpStep::Window(_, st) => st.added_compactions(),
            PreparedOpStep::TopK(_, st) => st.added_compactions(),
            PreparedOpStep::FixedPoint(_, st) => st.added_compactions(),
        }
    }
}

/// Retired run/file owners from all updated spines in one [`DbspCircuit`] step.
/// Drop AFTER releasing Stage-3 publication locks!
///
/// Storage is a [`RetireSlots`] sized by [`DbspCircuit::prepare_step`] before WAL, so installing
/// a step never allocates.
#[derive(Default)]
pub struct RetiredCircuitResources {
    _retired: RetireSlots<RetiredSpineResources>,
}

/// Composable topological DBSP circuit maintaining a SQL materialized view incrementally.
pub struct DbspCircuit {
    prefixes: HashMap<StreamId, Arc<PrefixInput>>,
    bootstrapped: bool,
    ops: Vec<CircuitOp>,
    logical_op_map: HashMap<NodeId, LogicalOpLocation>,
    ref_counts: Vec<u32>,
    root: StreamId,
    output_columns: Vec<ColumnMeta>,
    output_schema: SchemaRef,
    source_table_ids: Vec<TableId>,
    source_view_ids: Vec<ViewId>,
    /// The keys of each scan, by table.
    scan_keys: BTreeMap<TableId, Vec<Vec<ScanKey>>>,
    commit_mode: CircuitCommitMode,
    linear_eval: Option<Arc<LinearCircuitEval>>,
    factory: SpineFactory,
    /// The result. `None` after [`Self::without_contents`].
    output_spine: Option<ColumnarSpine>,
}

impl DbspCircuit {
    /// Empty circuit with the original cancellation token for a recovery reseed.
    #[doc(hidden)]
    pub fn fresh(
        &self,
        graph: &PlanGraph,
        meta: &PlanMeta,
        catalog: &impl CircuitCatalog,
        mode: ViewRefreshMode,
    ) -> Result<Self> {
        let mut c = lower_plan_graph_to_circuit(graph, meta, catalog, mode, self.factory.clone())?;
        c.retain_dependencies(self.source_table_ids.iter().copied());
        Ok(c)
    }

    #[inline]
    pub fn output_columns(&self) -> &[ColumnMeta] {
        &self.output_columns
    }

    #[inline]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    #[inline]
    #[doc(hidden)]
    pub fn retain_dependencies(&mut self, ids: impl Iterator<Item = TableId>) {
        self.source_table_ids.extend(ids);
        self.source_table_ids.sort_unstable();
        self.source_table_ids.dedup();
    }

    pub fn source_table_ids(&self) -> &[TableId] {
        &self.source_table_ids
    }

    #[inline]
    pub fn source_view_ids(&self) -> &[ViewId] {
        &self.source_view_ids
    }

    /// The keys of each scan of `table`. A row of which every scan has a key with another value
    /// cannot change the result. `None` if some scan has no key, or if the circuit has the table
    /// for another reason than to scan it.
    #[doc(hidden)]
    pub fn scan_keys(&self, table: TableId) -> Option<&[Vec<ScanKey>]> {
        let scans = self.scan_keys.get(&table)?;
        (scans.iter().all(|keys| !keys.is_empty())).then_some(scans)
    }

    #[inline]
    pub fn commit_mode(&self) -> CircuitCommitMode {
        self.commit_mode
    }

    #[inline]
    pub fn linear_eval(&self) -> Option<&Arc<LinearCircuitEval>> {
        self.linear_eval.as_ref()
    }

    /// The result, `None` if the circuit keeps none.
    #[inline]
    pub fn output_spine(&self) -> Option<&ColumnarSpine> {
        self.output_spine.as_ref()
    }

    #[inline]
    pub fn output_spine_mut(&mut self) -> Option<&mut ColumnarSpine> {
        self.output_spine.as_mut()
    }

    /// The current result.
    ///
    /// # Panics
    ///
    /// If the circuit keeps none. An empty snapshot would look like a result without rows.
    #[inline]
    pub fn snapshot_output(&self) -> SpineSnapshot {
        self.output_spine
            .as_ref()
            .expect("the circuit keeps its result")
            .snapshot()
    }

    /// Give up the result of a circuit that was just lowered. It only turns changes of its tables
    /// into changes of the result from now on. For that it needs no snapshot of the tables, so it
    /// accepts deltas at once.
    ///
    /// Fails if the changes cannot be computed from the changed rows alone.
    #[doc(hidden)]
    pub fn without_contents(mut self) -> Result<Self> {
        if self.commit_mode != CircuitCommitMode::OptimisticLinear {
            return Err(Error::ViewNotIncremental(
                "contents = none allows only columns, expressions, WHERE and UNION ALL over \
                 tables; this query needs a view with contents"
                    .into(),
            ));
        }
        debug_assert!(!self.bootstrapped && self.linear_eval.is_some());
        self.output_spine = None;
        self.finish_bootstrap();
        self.seal_ram_only();
        Ok(self)
    }

    /// Install a one-shot replay hook on the first `Window` operator; returns `false` if none.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_test_window_replay_hook(&self, hook: Box<dyn FnOnce() + Send>) -> bool {
        for op in &self.ops {
            if let CircuitOp::Window { op, .. } = op {
                op.set_test_replay_hook(hook);
                return true;
            }
        }
        false
    }

    /// A delta says nothing about a circuit that never got the rows before it.
    fn check_bootstrapped(&self) -> Result<()> {
        match self.bootstrapped {
            true => Ok(()),
            false => Err(Error::InvalidSchema(
                "DBSP circuit requires snapshot bootstrap before its first delta".into(),
            )),
        }
    }

    /// [`Self::prepare_step`] for a commit, which can read `rows` for a `LIMIT` that has run out of them.
    #[doc(hidden)]
    pub fn prepare_with_rows(
        &self,
        tables: &HashMap<TableId, ExecBatch>,
        views: &HashMap<ViewId, SpineSnapshot>,
        rows: &dyn FirstRows,
        cache: &FirstRowsCache,
    ) -> Result<PreparedCircuitStep> {
        self.check_bootstrapped()?;
        let batches = |id: &TableId| tables.get(id).map_or(&[][..], std::slice::from_ref);
        crate::stack::charging(Some(self.factory.memory.clone()), || {
            self.prepare_inputs(
                &batches,
                views,
                self.factory.cancelled(),
                None,
                Some((rows, cache)),
            )
        })
    }

    /// Evaluate the entire circuit DAG without mutating any live spine, returning a pre-admitted
    /// [`PreparedCircuitStep`] ready for infallible Stage-3 publication.
    ///
    /// Every operator, spine scan, compaction and window replay polls the circuit's
    /// cancellation token ([`Self::cancellation`]) and returns [`Error::Cancelled`] once it is
    /// set. Preparation mutates no live spine, so a cancelled step leaves the circuit exactly as
    /// it was.
    pub fn prepare_step(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<PreparedCircuitStep> {
        let batches = |id: &TableId| table_deltas.get(id).map_or(&[][..], std::slice::from_ref);
        self.prepare_step_from(&batches, view_deltas)
    }

    /// [`Self::prepare_step`] with any number of batches for a table, which are added up.
    pub(crate) fn prepare_step_from<'b>(
        &self,
        table_deltas: &dyn Fn(&TableId) -> &'b [ExecBatch],
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<PreparedCircuitStep> {
        self.check_bootstrapped()?;
        crate::stack::charging(Some(Arc::clone(&self.factory.memory)), || {
            self.prepare_inputs(
                table_deltas,
                view_deltas,
                self.factory.cancelled(),
                None,
                None,
            )
        })
    }

    /// The cancellation token shared by every operator and spine of this circuit.
    #[inline]
    pub fn cancellation(&self) -> &Arc<AtomicBool> {
        self.factory.cancellation()
    }

    fn prepare_inputs<'b>(
        &self,
        table_deltas: &dyn Fn(&TableId) -> &'b [ExecBatch],
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
        cancelled: &AtomicBool,
        mut bootstrap: Option<HashMap<usize, SpineSnapshot>>,
        source: Option<(&dyn FirstRows, &FirstRowsCache)>,
    ) -> Result<PreparedCircuitStep> {
        let mut remaining_refs = vec![0u32; self.ops.len()];
        for op in &self.ops {
            for_each_op_input_stream(op, |s| remaining_refs[s.0] += 1);
        }
        let mut stream_deltas: Vec<SpineSnapshot> = Vec::with_capacity(self.ops.len());
        let mut op_steps: Vec<PreparedOpStep> = Vec::new();
        let mut groups = HashMap::<StreamId, usize>::new();

        for (idx, op) in self.ops.iter().enumerate() {
            if cancelled.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            crate::panics::point();
            let sid = StreamId(idx);
            let out_snap = match op {
                CircuitOp::Scan { .. } if let Some(inputs) = bootstrap.as_mut() => {
                    inputs.remove(&idx).expect("staged snapshot scan")
                }
                CircuitOp::Scan {
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                    ..
                } => {
                    let batches = table_deltas(table_id);
                    if batches.iter().all(ExecBatch::is_empty) {
                        self.factory.empty_snapshot(Arc::clone(output_schema))
                    } else {
                        let mut cons = self
                            .factory
                            .create_temp_consolidator(Arc::clone(output_schema));
                        for td in batches {
                            push_scan_batch_chunked(
                                td,
                                cols,
                                output_schema,
                                pushed_filter.as_ref(),
                                &self.factory.op_context(cancelled),
                                &mut cons,
                            )?;
                        }
                        cons.finish()?
                    }
                }
                CircuitOp::ViewScan {
                    view_id,
                    projection,
                    output_schema,
                    is_full_identity,
                    ..
                } => match view_deltas.get(view_id) {
                    Some(vd) if !vd.is_physically_empty() => {
                        // A RAM-only circuit copies the delta. It may be on disk, and the
                        // runs would stay charged to the view they came from.
                        if *is_full_identity
                            && vd.schema() == output_schema
                            && !self.factory.is_ram_only()
                        {
                            vd.clone()
                        } else {
                            let mut cons = self
                                .factory
                                .create_temp_consolidator(Arc::clone(output_schema));
                            // Reading another view's delta is work of this one.
                            let mut iter = vd
                                .clone()
                                .with_memory(&self.factory.memory)
                                .scan_all(cancelled)?;
                            while let Some(eb) = iter.next_payload_batch()? {
                                if eb.is_empty() {
                                    continue;
                                }
                                let proj_rb =
                                    project_view_batch(&eb.batch, projection, output_schema)?;
                                let proj_eb = eb.into_projected(proj_rb);
                                cons.push_batch(&proj_eb)?;
                            }
                            cons.finish()?
                        }
                    }
                    _ => self.factory.empty_snapshot(Arc::clone(output_schema)),
                },
                CircuitOp::Values {
                    init_rows,
                    output_schema,
                    ..
                } if bootstrap.is_some() => {
                    let mut cons = self
                        .factory
                        .create_temp_consolidator(Arc::clone(output_schema));
                    push_values_rows(init_rows, output_schema, &self.factory, &mut cons)?;
                    cons.finish()?
                }
                CircuitOp::Values { output_schema, .. } | CircuitOp::Empty { output_schema } => {
                    self.factory.empty_snapshot(Arc::clone(output_schema))
                }
                CircuitOp::TableFunc {
                    input: None,
                    op,
                    output_schema,
                } => {
                    eval_constant_table_func(op, output_schema, bootstrap.is_some(), &self.factory)?
                }
                CircuitOp::TableFunc { input: Some(_), .. }
                | CircuitOp::Filter { .. }
                | CircuitOp::Project { .. }
                | CircuitOp::UnionAll { .. }
                | CircuitOp::Negate { .. } => {
                    let (step, inputs, output_schema) =
                        stateless_step(op).expect("stateless circuit operator");
                    eval_stateless_op_snapshot(
                        step,
                        inputs,
                        output_schema,
                        &stream_deltas,
                        &self.factory,
                        cancelled,
                    )?
                }
                CircuitOp::Distinct { input, op } => {
                    let step = self.factory.run_op_step("distinct", || {
                        op.prepare_step(&stream_deltas[input.0], &self.factory)
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::Distinct(sid, step));
                    out
                }
                CircuitOp::BilinearJoin { left, right, op } => {
                    let step = self.factory.run_op_step("join", || {
                        op.prepare_step(
                            &stream_deltas[left.0],
                            &stream_deltas[right.0],
                            &self.factory,
                        )
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::BilinearJoin(sid, step));
                    out
                }
                CircuitOp::OuterJoin { left, right, op } => {
                    let step = self.factory.run_op_step("join", || {
                        op.prepare_step(
                            &stream_deltas[left.0],
                            &stream_deltas[right.0],
                            &self.factory,
                        )
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::OuterJoin(sid, step));
                    out
                }
                CircuitOp::SemiJoin { left, right, op } => {
                    let step = self.factory.run_op_step("join", || {
                        op.prepare_step(
                            &stream_deltas[left.0],
                            &stream_deltas[right.0],
                            &self.factory,
                        )
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::SemiJoin(sid, step));
                    out
                }
                CircuitOp::GroupBy { input, op } => {
                    let bootstrapping = bootstrap.is_some();
                    let step = self.factory.run_op_step("group_by", || {
                        op.prepare_group_step(&stream_deltas[input.0], &self.factory, bootstrapping)
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::GroupBy(sid, step));
                    out
                }
                CircuitOp::Window { input, op } => {
                    let step = self.factory.run_op_step("window", || {
                        op.prepare_step(&stream_deltas[input.0], &self.factory)
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::Window(sid, step));
                    out
                }
                CircuitOp::TopK { input, op } => {
                    let step = self.factory.run_op_step("top_k", || {
                        if let Some(prefix) = self.prefixes.get(&sid) {
                            let seed = bootstrap.is_some();
                            op.prepare_prefix(
                                &stream_deltas[input.0],
                                &self.factory,
                                seed,
                                |wanted, changes| {
                                    let (source, cache) = source.ok_or(Error::TopKNeedsRows)?;
                                    cache.get(sid, || {
                                        prefix.collect(source, wanted, changes, &self.factory)
                                    })
                                },
                            )
                        } else {
                            op.prepare_step(&stream_deltas[input.0], &self.factory)
                        }
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::TopK(sid, step));
                    out
                }
                CircuitOp::RecursiveOutput {
                    group,
                    member,
                    output_schema,
                } => {
                    let PreparedOpStep::FixedPoint(_, step) = &op_steps[groups[group]] else {
                        unreachable!()
                    };
                    eval_align_snapshot(
                        &step.outputs()[*member],
                        output_schema,
                        &self.factory,
                        cancelled,
                    )?
                }
                CircuitOp::FixedPoint {
                    bases,
                    captured,
                    op,
                } => {
                    let anchors = bases
                        .iter()
                        .map(|s| s.map(|id| &stream_deltas[id.0]))
                        .collect::<Vec<_>>();
                    groups.insert(sid, op_steps.len());
                    let cap_snaps: Vec<&SpineSnapshot> =
                        captured.iter().map(|s| &stream_deltas[s.0]).collect();
                    let step = self.factory.run_op_step("fixed_point", || {
                        op.prepare_step(&anchors, &cap_snaps, &self.factory)
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::FixedPoint(sid, step));
                    out
                }
            };
            stream_deltas.push(out_snap);
            // Release any upstream intermediate `SpineSnapshot` as soon as its final consumer
            // finishes so spilled delta runs don't pin MemoryManager headroom during downstream
            // compactions.
            for_each_op_input_stream(op, |c_sid| {
                if c_sid != self.root && remaining_refs[c_sid.0] > 0 {
                    remaining_refs[c_sid.0] -= 1;
                    if remaining_refs[c_sid.0] == 0 {
                        let empty = self
                            .factory
                            .empty_snapshot(Arc::clone(stream_deltas[c_sid.0].schema()));
                        stream_deltas[c_sid.0] = empty;
                    }
                }
            });
        }

        let root_delta = stream_deltas.swap_remove(self.root.0);
        drop(stream_deltas);
        let output_update = self
            .output_spine
            .as_ref()
            .map(|spine| spine.prepare_delta_snapshot(&root_delta, true))
            .transpose()?;
        crate::panics::point();
        // One slot per operator spine plus the output spine, admitted before WAL.
        let retired_cap = op_steps
            .iter()
            .map(PreparedOpStep::retired_spine_count)
            .sum::<usize>()
            + 1;
        Ok(PreparedCircuitStep {
            op_steps,
            output_update,
            out_delta: root_delta,
            retired: RetireSlots::with_capacity(retired_cap),
        })
    }

    /// Infallibly install a [`PreparedCircuitStep`] into every affected spine and return the
    /// emitted output delta and retired spine resources (to be dropped outside publication locks).
    pub fn apply_prepared(
        &mut self,
        step: PreparedCircuitStep,
    ) -> (SpineSnapshot, RetiredCircuitResources) {
        // Pre-sized in `prepare_step`: every push below stays within capacity.
        let mut retired = step.retired;
        for op_step in step.op_steps {
            match op_step {
                PreparedOpStep::Distinct(sid, st) => {
                    if let CircuitOp::Distinct { op, .. } = &mut self.ops[sid.0] {
                        let (_, r) = op.apply_prepared(st);
                        retired.push(r);
                    }
                }
                PreparedOpStep::BilinearJoin(sid, st) => {
                    if let CircuitOp::BilinearJoin { op, .. } = &mut self.ops[sid.0] {
                        op.apply_prepared_into(st, &mut retired);
                    }
                }
                PreparedOpStep::OuterJoin(sid, st) => {
                    if let CircuitOp::OuterJoin { op, .. } = &mut self.ops[sid.0] {
                        op.apply_prepared_into(st, &mut retired);
                    }
                }
                PreparedOpStep::SemiJoin(sid, st) => {
                    if let CircuitOp::SemiJoin { op, .. } = &mut self.ops[sid.0] {
                        op.apply_prepared_into(st, &mut retired);
                    }
                }
                PreparedOpStep::GroupBy(sid, st) => {
                    if let CircuitOp::GroupBy { op, .. } = &mut self.ops[sid.0] {
                        op.apply_prepared_into(st, &mut retired);
                    }
                }
                PreparedOpStep::Window(sid, st) => {
                    if let CircuitOp::Window { op, .. } = &mut self.ops[sid.0] {
                        let (_, r) = op.apply_prepared(st);
                        retired.push(r);
                    }
                }
                PreparedOpStep::TopK(sid, st) => {
                    if let CircuitOp::TopK { op, .. } = &mut self.ops[sid.0] {
                        let (_, r) = op.apply_prepared(st);
                        retired.push(r);
                    }
                }
                PreparedOpStep::FixedPoint(sid, st) => {
                    if let CircuitOp::FixedPoint { op, .. } = &mut self.ops[sid.0] {
                        op.apply_prepared_into(st, &mut retired);
                    }
                }
            }
        }
        if let (Some(spine), Some(update)) = (&mut self.output_spine, step.output_update) {
            retired.push(spine.apply_prepared(update));
        }
        (
            step.out_delta,
            RetiredCircuitResources { _retired: retired },
        )
    }

    /// Scan each base table once. The sorted union of original slots defines the
    /// PAX projection. Per-scan maps preserve order, repeated slots and empty
    /// projections. CDC uses the original slots against full-width deltas.
    /// Only spillable, consolidated inputs cross the snapshot boundary.
    /// Call once after lowering, before submitting any live deltas. A failed
    /// preparation leaves the uninitialized circuit available for retry.
    pub fn bootstrap_from_snapshot(
        &mut self,
        scan: impl FnMut(TableId, &[usize], &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()>,
        views: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<()> {
        self.bootstrap_from_snapshot_indexed(|_, _, _, _| Ok(false), scan, views, None)
    }

    /// Like [`Self::bootstrap_from_snapshot`], allowing each `CircuitOp::Scan` to be seeded
    /// individually via a selective index (`try_index_scan` returns `Ok(true)` if handled or
    /// `Ok(false)` to fall back cleanly to the shared `full_scan` for that base table).
    #[doc(hidden)]
    pub fn bootstrap_from_snapshot_indexed(
        &mut self,
        mut try_index_scan: impl FnMut(
            NodeId,
            TableId,
            &[usize],
            &mut dyn FnMut(RecordBatch) -> Result<()>,
        ) -> Result<bool>,
        mut full_scan: impl FnMut(
            TableId,
            &[usize],
            &mut dyn FnMut(RecordBatch) -> Result<()>,
        ) -> Result<()>,
        views: &HashMap<ViewId, SpineSnapshot>,
        source: Option<&dyn FirstRows>,
    ) -> Result<()> {
        // Seeding observes the same token as later steps, so dropping the database or the
        // view under construction stops a long snapshot scan at the next batch.
        let cancelled = Arc::clone(self.factory.cancellation());
        if self.bootstrapped {
            return Err(Error::InvalidSchema(
                "DBSP circuit already bootstrapped".into(),
            ));
        }
        // Walk from the output, stopping at nodes that read their own input.
        let mut needed = vec![false; self.ops.len()];
        needed[self.root.0] = true;
        for (i, op) in self.ops.iter().enumerate().rev() {
            if needed[i] && !self.prefixes.contains_key(&StreamId(i)) {
                for_each_op_input_stream(op, |s| needed[s.0] = true);
            }
        }
        let mut inputs = HashMap::new();
        for &id in &self.source_table_ids {
            let mut fallback_projection = BTreeSet::new();
            let mut fallback_consumers = Vec::new();
            for (idx, op) in self.ops.iter().enumerate() {
                let CircuitOp::Scan {
                    plan_node_id,
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                    ..
                } = op
                else {
                    continue;
                };
                if *table_id != id {
                    continue;
                }

                if !needed[idx] {
                    inputs.insert(idx, self.factory.empty_snapshot(output_schema.clone()));
                    continue;
                }
                // Attempt per-scan index-backed seeding first.
                let mut scan_proj = BTreeSet::new();
                for col in cols {
                    if let ScanColSource::User { col_idx, .. } = col {
                        scan_proj.insert(*col_idx);
                    }
                }
                let scan_proj: Vec<_> = scan_proj.into_iter().collect();
                let mut remapped_cols = cols.clone();
                for col in &mut remapped_cols {
                    if let ScanColSource::User { col_idx, .. } = col {
                        *col_idx = scan_proj
                            .binary_search(col_idx)
                            .expect("slot in scan projection");
                    }
                }
                let mut idx_cons = self
                    .factory
                    .create_temp_consolidator(Arc::clone(output_schema));
                let used_index = try_index_scan(*plan_node_id, id, &scan_proj, &mut |batch| {
                    if cancelled.load(Ordering::Acquire) {
                        return Err(Error::Cancelled);
                    }
                    if batch.num_rows() == 0 {
                        return Ok(());
                    }
                    let mut weights = self.factory.memory.reserve_with_kind(
                        "bootstrap_weights",
                        ReservationKind::Spine,
                        None,
                    );
                    weights.try_grow(batch.num_rows().saturating_mul(size_of::<i64>()))?;
                    let input = with_uniform_weight(batch, 1)?.attach_reservation(weights);
                    push_scan_batch_chunked(
                        &input,
                        &remapped_cols,
                        output_schema,
                        pushed_filter.as_ref(),
                        &self.factory.op_context(&cancelled),
                        &mut idx_cons,
                    )
                })?;
                if used_index {
                    inputs.insert(idx, idx_cons.finish()?);
                    continue;
                }
                // Drop any partial consolidator state before falling back to full PAX scan.
                drop(idx_cons);

                for col in cols {
                    if let ScanColSource::User { col_idx, .. } = col {
                        fallback_projection.insert(*col_idx);
                    }
                }
                fallback_consumers.push((
                    idx,
                    cols.clone(),
                    output_schema,
                    pushed_filter.as_ref(),
                    self.factory
                        .create_temp_consolidator(Arc::clone(output_schema)),
                ));
            }
            if fallback_consumers.is_empty() {
                continue;
            }
            let projection: Vec<_> = fallback_projection.into_iter().collect();
            for (_, cols, ..) in &mut fallback_consumers {
                for col in cols {
                    if let ScanColSource::User { col_idx, .. } = col {
                        *col_idx = projection
                            .binary_search(col_idx)
                            .expect("slot in projection union");
                    }
                }
            }
            full_scan(id, &projection, &mut |batch| {
                if cancelled.load(Ordering::Acquire) {
                    return Err(Error::Cancelled);
                }
                if batch.num_rows() == 0 {
                    return Ok(());
                }
                let mut weights = self.factory.memory.reserve_with_kind(
                    "bootstrap_weights",
                    ReservationKind::Spine,
                    None,
                );
                weights.try_grow(batch.num_rows().saturating_mul(size_of::<i64>()))?;
                let input = with_uniform_weight(batch, 1)?.attach_reservation(weights);
                for (_, cols, schema, filter, cons) in &mut fallback_consumers {
                    push_scan_batch_chunked(
                        &input,
                        cols,
                        schema,
                        *filter,
                        &self.factory.op_context(&cancelled),
                        cons,
                    )?;
                }
                Ok(())
            })?;
            for (idx, _, _, _, cons) in fallback_consumers {
                inputs.insert(idx, cons.finish()?);
            }
        }
        let cache = FirstRowsCache::default();
        let step = crate::stack::charging(Some(Arc::clone(&self.factory.memory)), || {
            self.prepare_inputs(
                &|_| &[],
                views,
                &cancelled,
                Some(inputs),
                source.map(|s| (s, &cache)),
            )
        })?;
        self.apply_prepared(step);
        self.finish_bootstrap();
        Ok(())
    }

    /// Allow a circuit whose state is RAM-only no other memory and no files from now on. The
    /// bootstrap before this may use both for its input.
    #[doc(hidden)]
    pub fn seal_ram_only(&mut self) {
        self.factory.seal_ram_only();
        if self.factory.is_ram_only() {
            if let Some(eval) = &mut self.linear_eval {
                let eval = Arc::make_mut(eval);
                eval.spill = Arc::clone(&self.factory.spill);
                eval.optimistic_budget_bytes = self.factory.mem_budget_bytes;
            }
            debug_assert_eq!(self.spine_stats().total_disk_bytes, 0);
        }
    }

    /// Whether this circuit was sealed by [`Self::seal_ram_only`].
    #[doc(hidden)]
    pub fn is_ram_only(&self) -> bool {
        self.factory.is_ram_only()
    }

    /// Files that steps of a sealed circuit tried to create.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn files_refused(&self) -> u64 {
        self.factory.spill.files_refused()
    }

    /// Accept deltas from now on. The constant rows are part of the state just installed.
    fn finish_bootstrap(&mut self) {
        self.bootstrapped = true;
        for op in &mut self.ops {
            if let CircuitOp::Values { init_rows, .. } = op {
                *init_rows = Vec::new();
            }
        }
    }

    /// Return aggregated spine memory/disk/compaction telemetry across all spines in this circuit.
    pub fn spine_stats(&self) -> ViewSpineStats {
        let mut stats = ViewSpineStats::default();
        for op in &self.ops {
            op.add_stats(&mut stats);
        }
        if let Some(spine) = &self.output_spine {
            stats.add_spine(spine.stats());
        }
        stats
    }

    /// Flush all in-memory runs across every spine in this circuit to disk, to free memory. A
    /// RAM-only circuit merges the runs of each spine instead, as far as there is room.
    pub fn flush_all_spines_to_disk(&mut self, sync_data: bool) -> Result<()> {
        // The smallest first: what they give back is room for merging the larger ones.
        let mut order: Vec<(usize, usize)> = (0..self.ops.len())
            .map(|i| {
                let mut stats = ViewSpineStats::default();
                self.ops[i].add_stats(&mut stats);
                (stats.total_mem_bytes, i)
            })
            .collect();
        if let Some(spine) = &self.output_spine {
            order.push((spine.stats().total_mem_bytes, self.ops.len()));
        }
        order.sort_unstable();
        for (_, i) in order {
            match self.ops.get_mut(i) {
                Some(op) => op.flush_to_disk(sync_data)?,
                None => {
                    if let Some(spine) = &mut self.output_spine {
                        spine.flush_all_to_disk(sync_data)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Format a human-readable topological summary of this DBSP circuit (`EXPLAIN DBSP`).
    pub fn explain_dbsp(&self, refresh_mode: ViewRefreshMode) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "DbspCircuit (Refresh: {refresh_mode:?}, CommitMode: {:?}):",
            self.commit_mode
        );
        for (idx, op) in self.ops.iter().enumerate() {
            let refs = self.ref_counts.get(idx).copied().unwrap_or(1);
            let desc = match op {
                CircuitOp::Scan {
                    table_name,
                    pushed_filter,
                    ..
                } => {
                    let flt = if pushed_filter.is_some() {
                        ", filtered"
                    } else {
                        ""
                    };
                    format!("Scan [table={table_name}{flt}] -> Stateless")
                }
                CircuitOp::ViewScan { view_name, .. } => {
                    format!("ViewScan [view={view_name}] -> Stateless")
                }
                CircuitOp::Values { init_row_count, .. } => {
                    format!("Values [rows={init_row_count}] -> Stateless")
                }
                CircuitOp::TableFunc { input, .. } => {
                    format!("TableFunc [in={input:?}] -> Stateless")
                }
                CircuitOp::Empty { .. } => "Empty -> Stateless".to_string(),
                CircuitOp::Filter { input, .. } => {
                    format!("Filter [in=s{}] -> Stateless", input.0)
                }
                CircuitOp::Project { input, exprs, .. } => {
                    format!(
                        "Project [in=s{}, cols={}] -> Stateless",
                        input.0,
                        exprs.len()
                    )
                }
                CircuitOp::UnionAll { inputs, .. } => {
                    let ins: Vec<String> = inputs.iter().map(|s| format!("s{}", s.0)).collect();
                    format!("UnionAll [in=({})] -> Stateless", ins.join(", "))
                }
                CircuitOp::Negate { input, .. } => {
                    format!("Negate [in=s{}] -> Stateless", input.0)
                }
                CircuitOp::Distinct { input, .. } => {
                    format!(
                        "Distinct [in=s{}] -> ColumnarSpine(1 spine, key=FullRow)",
                        input.0
                    )
                }
                CircuitOp::BilinearJoin { left, right, op } => {
                    if let Some(t) = &op.temporal {
                        format!(
                            "TemporalJoin({:?}) [left=s{}, right=s{}, key=JoinPrefix+time+row, bounded replay]",
                            t.mode, left.0, right.0
                        )
                    } else {
                        format!(
                            "Join({:?}) [left=s{}, right=s{}] -> ColumnarSpine(2 spines, key=JoinPrefix)",
                            op.kind(),
                            left.0,
                            right.0
                        )
                    }
                }
                CircuitOp::OuterJoin { left, right, op } => {
                    use crate::dbsp::ops::StateSlots;
                    format!(
                        "Join({:?}) [left=s{}, right=s{}] -> ColumnarSpine({} spines, key=JoinPrefix)",
                        op.kind(),
                        left.0,
                        right.0,
                        op.slots().len()
                    )
                }
                CircuitOp::SemiJoin { left, right, op } => {
                    format!(
                        "Join({:?}) [left=s{}, right=s{}] -> ColumnarSpine(2 spines, key=JoinPrefix)",
                        op.kind(),
                        left.0,
                        right.0
                    )
                }
                CircuitOp::GroupBy { input, op } => {
                    let mode = if op.is_ungrouped() {
                        "ungrouped"
                    } else {
                        "grouped"
                    };
                    format!(
                        "Aggregate({mode}) [in=s{}] -> ColumnarSpine({} spines, key=SortPrefix)",
                        input.0,
                        op.spine_count()
                    )
                }
                CircuitOp::Window { input, op } => {
                    format!(
                        "Window [in=s{}] -> ColumnarSpine(1 spine, key=PartitionOrder) frames={:?} bounded_replay={:?}",
                        input.0,
                        op.funcs.iter().map(|f| f.frame).collect::<Vec<_>>(),
                        op.influence()
                    )
                }
                CircuitOp::TopK { input, op } => {
                    format!(
                        "TopK(limit={}, offset={}) [in=s{}] -> ColumnarSpine(1 spine, key=OrderKey){}",
                        op.limit(),
                        op.offset(),
                        input.0,
                        if op.bounded() {
                            " keeps the first rows"
                        } else {
                            ""
                        }
                    )
                }
                CircuitOp::RecursiveOutput { group, member, .. } => {
                    format!("RecursiveOutput [group=s{}, member={member}]", group.0)
                }
                CircuitOp::FixedPoint {
                    bases,
                    captured,
                    op,
                } => {
                    let mode = if op.distinct() { "UNION" } else { "UNION ALL" };
                    let caps: Vec<String> = captured.iter().map(|s| format!("s{}", s.0)).collect();
                    format!(
                        "FixedPoint(cte={}, {mode}) [bases={:?}, captured=({})] -> ColumnarSpine({} spines, key=RoundKey)",
                        op.cte_name(),
                        bases,
                        caps.join(", "),
                        op.spine_count()
                    )
                }
            };
            let _ = writeln!(out, "  s{idx}: {desc} [refs={refs}]");
        }
        let _ = match self.output_spine {
            Some(_) => write!(
                out,
                "  OutputSpine [in=s{}] -> ColumnarSpine(1 spine, key=FullRow)",
                self.root.0
            ),
            None => write!(out, "  Output [in=s{}] -> Stateless", self.root.0),
        };
        out
    }
}

mod checkpoint;
mod event_time;
#[doc(hidden)]
pub use checkpoint::SlotId;
mod validate;
pub use validate::*;
mod linear;
pub use linear::*;
mod lower;
pub use lower::*;
mod scan_keys;
use scan_keys::keys_of_scan;
#[doc(hidden)]
pub use scan_keys::{KeyRef, KeyValue, ScanKey, for_each_key};
#[cfg(test)]
mod tests;

/// Snapshot supplied by storage. The projection is in base-table column order.
#[doc(hidden)]
pub trait FirstRows {
    /// The first `count` rows in the order of the view, until `emit` returns `false`. Returns `false` if
    /// another way is better.
    fn query(
        &self,
        node: NodeId,
        table: TableId,
        count: usize,
        cancelled: &AtomicBool,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool>;
    fn scan(
        &self,
        node: NodeId,
        table: TableId,
        projection: &[usize],
        emit: &mut dyn FnMut(Option<RecordBatch>) -> Result<()>,
    ) -> Result<()>;
}

use crate::dbsp::ops::topk::{Changes, FirstRowsCollector, Prefix, SortedRowsCollector, Wanted};

/// Shared only by attempts made under the same view's fallback lock, which are all for one commit.
#[derive(Default)]
#[doc(hidden)]
pub struct FirstRowsCache(std::cell::RefCell<HashMap<StreamId, Prefix>>);
impl FirstRowsCache {
    fn get(&self, id: StreamId, read: impl FnOnce() -> Result<Prefix>) -> Result<Prefix> {
        if let Some(p) = self.0.borrow().get(&id) {
            return Ok(p.clone());
        }
        let p = read()?;
        self.0.borrow_mut().insert(id, p.clone());
        Ok(p)
    }
}

/// A snapshot scan detached from the view's lock and step timer.
#[doc(hidden)]
pub struct PrefixRead {
    input: Arc<PrefixInput>,
    wanted: Wanted,
    factory: SpineFactory,
    id: StreamId,
    result: Option<Prefix>,
}

impl PrefixRead {
    pub fn run(&mut self, rows: &dyn FirstRows) -> Result<()> {
        self.result = Some(self.input.collect(rows, self.wanted, None, &self.factory)?);
        Ok(())
    }
}

impl DbspCircuit {
    #[doc(hidden)]
    pub fn start_prefix_read(&mut self, dropped: Arc<AtomicBool>) -> Option<PrefixRead> {
        if self
            .ops
            .iter()
            .any(|node| matches!(node,CircuitOp::TopK{op,..} if op.reading()))
        {
            return None;
        }
        for (&id, input) in &self.prefixes {
            if let CircuitOp::TopK { op, .. } = &mut self.ops[id.0]
                && let Some(wanted) = op.start_read(&self.factory)
            {
                return Some(PrefixRead {
                    input: input.clone(),
                    id,
                    wanted,
                    factory: self.factory.clone().with_cancellation(dropped),
                    result: None,
                });
            }
        }
        None
    }

    #[doc(hidden)]
    pub fn finish_prefix_read(&mut self, read: PrefixRead) -> Result<bool> {
        let CircuitOp::TopK { op, .. } = &mut self.ops[read.id.0] else {
            return Ok(false);
        };
        op.finish_read(read.result, &self.factory)
    }
}

struct PrefixInput {
    node: NodeId,
    table: TableId,
    projection: Vec<usize>,
    cols: Vec<ScanColSource>,
    scan_schema: SchemaRef,
    steps: Vec<LinearOpSpec>,
    schema: SchemaRef,
    order: Vec<SortKeySpec>,
}

impl PrefixInput {
    fn new(
        ops: &[CircuitOp],
        mut input: StreamId,
        node: NodeId,
        schema: SchemaRef,
        order: Vec<SortKeySpec>,
    ) -> Option<Self> {
        let mut steps = Vec::new();
        loop {
            match &ops[input.0] {
                CircuitOp::Scan {
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                    ..
                } => {
                    if let Some(predicate) = pushed_filter {
                        if predicate.has_udf() {
                            return None;
                        }
                        steps.push(LinearOpSpec::Filter {
                            input,
                            predicate: predicate.clone(),
                        });
                    }
                    steps.reverse();
                    let mut cols = cols.clone();
                    let mut projection = Vec::new();
                    for c in &cols {
                        if let ScanColSource::User { col_idx, .. } = c {
                            projection.push(*col_idx)
                        }
                    }
                    projection.sort_unstable();
                    projection.dedup();
                    for c in &mut cols {
                        if let ScanColSource::User { col_idx, .. } = c {
                            *col_idx = projection.binary_search(col_idx).ok()?
                        }
                    }
                    return Some(Self {
                        node,
                        table: *table_id,
                        projection,
                        cols,
                        scan_schema: output_schema.clone(),
                        steps,
                        schema,
                        order,
                    });
                }
                CircuitOp::Filter {
                    input: i,
                    predicate,
                    ..
                } if !predicate.has_udf() => {
                    input = *i;
                    steps.push(LinearOpSpec::Filter {
                        input,
                        predicate: predicate.clone(),
                    });
                }
                CircuitOp::Project {
                    input: i,
                    exprs,
                    output_types,
                    output_schema,
                } if !exprs.iter().any(VecExpr::has_udf) => {
                    input = *i;
                    steps.push(LinearOpSpec::Project {
                        input,
                        exprs: exprs.clone(),
                        output_types: output_types.clone(),
                        output_schema: output_schema.clone(),
                    });
                }
                _ => return None,
            }
        }
    }

    /// Let the engine sort the rows. `None` if it cannot, or if too few are left: of the last sort value
    /// it may have returned any rows.
    fn collect_sorted(
        &self,
        source: &dyn FirstRows,
        wanted: Wanted,
        changes: Option<&Changes>,
        factory: &SpineFactory,
    ) -> Result<Option<Prefix>> {
        let most = (wanted.count)
            .checked_add(changes.map_or(0, |c| c.deletes))
            .and_then(|n| n.checked_add(1));
        let Some(most) = most.filter(|_| !self.order.is_empty()) else {
            return Ok(None);
        };
        let first = FirstRowsCollector::new(wanted.count, &self.schema, &self.order, factory);
        let mut collector = SortedRowsCollector::new(first, changes);
        let (mut rows, mut is_usable) = (0, true);
        let has_rows = source.query(
            self.node,
            self.table,
            most,
            factory.cancelled(),
            &mut |batch| {
                let columns = batch.batch.columns();
                let fields = self.schema.fields();
                is_usable = columns.len() == fields.len()
                    && columns.iter().zip(fields).all(|(column, field)| {
                        column.data_type() == field.data_type()
                            && (field.is_nullable() || column.null_count() == 0)
                    });
                if !is_usable {
                    return Ok(false);
                }
                let batch = RecordBatch::try_new(self.schema.clone(), columns.to_vec())?;
                rows += batch.num_rows();
                let goes_on = collector.push(&ExecBatch::new(batch))?;
                is_usable = goes_on.is_some();
                Ok(goes_on == Some(true))
            },
        )?;
        if !has_rows || !is_usable {
            return Ok(None);
        }
        collector.finish(rows >= most, wanted.least, factory)
    }

    fn collect(
        &self,
        source: &dyn FirstRows,
        wanted: Wanted,
        changes: Option<&Changes>,
        factory: &SpineFactory,
    ) -> Result<Prefix> {
        if let Some(prefix) = self.collect_sorted(source, wanted, changes, factory)? {
            return Ok(prefix);
        }
        // Those that the commit deletes are still among them.
        let count = (wanted.count).saturating_add(changes.map_or(0, |c| c.deletes));
        let mut collector = FirstRowsCollector::new(count, &self.schema, &self.order, factory);
        let ctx = factory.op_context(factory.cancelled());
        source.scan(self.node, self.table, &self.projection, &mut |batch| {
            ctx.check_cancelled()?;
            let Some(batch) = batch else {
                collector = FirstRowsCollector::new(count, &self.schema, &self.order, factory);
                return Ok(());
            };
            let scan =
                linear::eval_scan_batch(&ExecBatch::new(batch), &self.cols, &self.scan_schema)?;
            let mut chunks = vec![scan];
            for op in &self.steps {
                let step = match op {
                    LinearOpSpec::Filter { predicate, .. } => {
                        linear::StatelessStep::Filter(predicate, None)
                    }
                    LinearOpSpec::Project {
                        exprs,
                        output_types,
                        output_schema,
                        ..
                    } => linear::StatelessStep::Project {
                        exprs,
                        output_types,
                        output_schema,
                    },
                    _ => unreachable!(),
                };
                let mut next = Vec::new();
                for chunk in chunks {
                    linear::eval_stateless_batch(step, chunk, &ctx, &mut |out| {
                        next.push(out);
                        Ok(())
                    })?;
                }
                chunks = next;
            }
            for batch in chunks {
                collector.push(&batch)?;
            }
            Ok(())
        })?;
        collector.finish(factory)
    }
}
