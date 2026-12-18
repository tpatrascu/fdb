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
use crate::page::meta::ViewRefreshMode;
use crate::sql::binder::{JoinKind, WindowFrameBoundSpec, WindowFrameUnits};
use crate::sql::expr::eval_expr;
use crate::sql::ir::{
    ColId, DbspCompat, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode, TableColRef,
};
use crate::sql::types::ColumnMeta;
use crate::types::{DataType, TableId, TableSchema, Value, ViewId};

/// Identifier of one stream (node) inside a compiled [`DbspCircuit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId(pub usize);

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
    pub(crate) total_reserved_bytes: usize,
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
    fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema>;
    fn lookup_view_info(&self, view_name: &str) -> Option<ViewLookupInfo>;
}

// ============================================================================
// Validation (`validate_dbsp_plan`)
// ============================================================================

fn mir_expr_reject_params(expr: &MirExpr) -> Result<()> {
    if expr.has_params() {
        return Err(Error::ViewNotIncremental(
            "materialized view queries cannot contain query parameters".into(),
        ));
    }
    Ok(())
}

fn eval_const_nonneg_usize(
    expr: &MirExpr,
    cols: &[crate::sql::ir::ColInfo],
    label: &str,
) -> Result<usize> {
    mir_expr_reject_params(expr)?;
    if expr.has_cols() {
        return Err(Error::ViewNotIncremental(format!(
            "{label} in materialized view must be a constant expression"
        )));
    }
    let empty_slots = BTreeMap::new();
    let bound = expr.to_bound_expr(&empty_slots, cols)?;
    let val = eval_expr(&bound, &[], &[])?;
    match val {
        Value::Int32(n) if n >= 0 => Ok(n as usize),
        Value::Int64(n) if n >= 0 => usize::try_from(n)
            .map_err(|_| Error::SqlExec(format!("{label} value {n} out of range"))),
        Value::UInt64(n) => usize::try_from(n)
            .map_err(|_| Error::SqlExec(format!("{label} value {n} out of range"))),
        Value::Int32(n) => Err(Error::SqlExec(format!(
            "{label} must be non-negative (got {n})"
        ))),
        Value::Int64(n) => Err(Error::SqlExec(format!(
            "{label} must be non-negative (got {n})"
        ))),
        Value::Null => Err(Error::ViewNotIncremental(format!(
            "{label} NULL is not supported in materialized views"
        ))),
        other => Err(Error::SqlExec(format!(
            "{label} must evaluate to an integer, got {}",
            other.type_name()
        ))),
    }
}

/// Validate that `graph` is fully incrementalizable by [`DbspCircuit`] under `refresh_mode`.
///
/// Rejects `DbspCompat::BatchOnly` nodes, undecorrelated `Apply`, query parameters, `_row_id`,
/// unbounded `ORDER BY`/`OFFSET`, unsupported `RANGE` numeric window frames, incompatible join
/// key types, and `Sync` views depending on `Async` views.
pub fn validate_dbsp_plan<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
) -> Result<()> {
    let topo = graph.topological_order()?;
    for id in topo {
        let idx = id.0 as usize;
        if let Some(DbspCompat::BatchOnly(reason)) = meta.dbsp_compat.get(idx) {
            return Err(Error::ViewNotIncremental(reason.clone()));
        }
        match graph.node(id) {
            RelNode::Apply { .. } => {
                return Err(Error::ViewNotIncremental(
                    "correlated subquery (Apply) could not be decorrelated".into(),
                ));
            }
            RelNode::Scan {
                row_id_range,
                pushed_filters,
                ..
            } => {
                if row_id_range.is_some() {
                    return Err(Error::ViewNotIncremental(
                        "_row_id is not supported in materialized views".into(),
                    ));
                }
                for f in pushed_filters {
                    mir_expr_reject_params(f)?;
                }
            }
            RelNode::ViewScan { view_name, .. } => {
                let info = catalog.lookup_view_info(view_name).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "materialized view '{view_name}' is no longer available"
                    ))
                })?;
                if refresh_mode == ViewRefreshMode::Sync
                    && info.refresh_mode == ViewRefreshMode::Async
                {
                    return Err(Error::ViewNotIncremental(format!(
                        "SYNC materialized view cannot depend on ASYNC view '{view_name}'"
                    )));
                }
            }
            RelNode::Values { rows, .. } => {
                for row in rows {
                    for e in row {
                        mir_expr_reject_params(e)?;
                    }
                }
            }
            RelNode::Empty { .. } | RelNode::Negate { .. } | RelNode::Distinct { .. } => {}
            RelNode::Filter { predicates, .. } => {
                for p in predicates {
                    mir_expr_reject_params(p)?;
                }
            }
            RelNode::Project { exprs, .. } => {
                for (_, e) in exprs {
                    mir_expr_reject_params(e)?;
                }
            }
            RelNode::UnionAll { .. } => {}
            RelNode::Join {
                kind,
                eq_keys,
                residual,
                ..
            } => {
                if !matches!(
                    kind,
                    JoinKind::Inner
                        | JoinKind::Cross
                        | JoinKind::Left
                        | JoinKind::Semi
                        | JoinKind::Anti
                ) {
                    return Err(Error::ViewNotIncremental(format!("Join({kind:?})")));
                }
                for k in eq_keys {
                    mir_expr_reject_params(&k.left)?;
                    mir_expr_reject_params(&k.right)?;
                }
                for r in residual {
                    mir_expr_reject_params(r)?;
                }
            }
            RelNode::Aggregate { aggs, .. } => {
                for (_, a) in aggs {
                    if let Some(ref arg) = a.arg {
                        mir_expr_reject_params(arg)?;
                    }
                }
            }
            RelNode::Window {
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                for p in partition_by {
                    mir_expr_reject_params(p)?;
                }
                for o in order_by {
                    mir_expr_reject_params(&o.expr)?;
                }
                for (_, wf) in funcs {
                    for a in &wf.args {
                        mir_expr_reject_params(a)?;
                    }
                    if wf.frame.units == WindowFrameUnits::Range
                        && (matches!(
                            wf.frame.start,
                            WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
                        ) || matches!(
                            wf.frame.end,
                            WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
                        ))
                    {
                        return Err(Error::ViewNotIncremental(
                            "RANGE frame numeric PRECEDING/FOLLOWING bounds are not supported"
                                .into(),
                        ));
                    }
                }
            }
            RelNode::TopK {
                order_by,
                limit,
                offset,
                ..
            } => {
                for o in order_by {
                    mir_expr_reject_params(&o.expr)?;
                }
                match limit {
                    None => {
                        let reason = if !order_by.is_empty() {
                            "unbounded ORDER BY without LIMIT"
                        } else if offset.is_some() {
                            "OFFSET without LIMIT"
                        } else {
                            "TopK without LIMIT"
                        };
                        return Err(Error::ViewNotIncremental(reason.into()));
                    }
                    Some(lim_expr) => {
                        let _ = eval_const_nonneg_usize(lim_expr, &graph.cols, "LIMIT")?;
                    }
                }
                if let Some(off_expr) = offset {
                    let _ = eval_const_nonneg_usize(off_expr, &graph.cols, "OFFSET")?;
                }
            }
        }
    }
    Ok(())
}

// ============================================================================
// Stateless Linear Evaluator (Shared by DbspCircuit & Tier-1 OptimisticLinear)
// ============================================================================

#[derive(Debug, Clone)]
enum ScanColSource {
    User {
        col_idx: usize,
        default_val: Value,
        data_type: DataType,
    },
    UnusedRowId,
}

#[derive(Debug, Clone)]
enum LinearOpSpec {
    Scan {
        table_id: TableId,
        cols: Vec<ScanColSource>,
        output_schema: SchemaRef,
        pushed_filter: Option<VecExpr>,
    },
    Empty,
    Values,
    Filter {
        input: StreamId,
        predicate: VecExpr,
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
    },
}

/// Lock-free stateless evaluator for pure linear, non-cascading circuits (`OptimisticLinear`).
///
/// Evaluates a transaction's base-table `ExecBatch` deltas outside `circuit_lock` so concurrent
/// group-commit transactions can run in parallel. Each delta is processed in bounded chunks
/// through the shared [`eval_stateless_batch`]; once the live intermediate bytes exceed the
/// optimistic budget the caller falls back to exact, spill-capable evaluation (`F-007`).
#[derive(Clone)]
pub struct LinearCircuitEval {
    ops: Vec<LinearOpSpec>,
    root: StreamId,
    output_schema: SchemaRef,
    spill: Arc<SpillManager>,
    target_batch_size: usize,
    target_batch_bytes: usize,
    /// Live intermediate bytes the optimistic path may hold (the output spine's RAM budget).
    optimistic_budget_bytes: usize,
}

impl std::fmt::Debug for LinearCircuitEval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinearCircuitEval")
            .field("ops", &self.ops)
            .field("root", &self.root)
            .field("output_schema", &self.output_schema)
            .field("optimistic_budget_bytes", &self.optimistic_budget_bytes)
            .finish_non_exhaustive()
    }
}

/// Result of [`LinearCircuitEval::eval_table_deltas`].
#[derive(Debug)]
pub enum LinearEvalOutcome {
    /// The deltas produce no output rows.
    Empty,
    /// The whole output delta, charged.
    Output(ExecBatch),
    /// The step exceeds the optimistic budget or the memory limit: evaluate it exactly.
    NeedsExactFallback,
}

impl LinearCircuitEval {
    pub fn eval_table_deltas(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        memory: &Arc<MemoryManager>,
    ) -> Result<LinearEvalOutcome> {
        match self.eval_streams(table_deltas, memory) {
            Ok(outcome) => Ok(outcome),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(LinearEvalOutcome::NeedsExactFallback),
            Err(err) => Err(err),
        }
    }

    fn eval_streams(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        memory: &Arc<MemoryManager>,
    ) -> Result<LinearEvalOutcome> {
        let cancelled = AtomicBool::new(false);
        let op_ctx = OpContext::from_engine(
            memory,
            &self.spill,
            None,
            &cancelled,
            self.target_batch_size,
            self.target_batch_bytes,
            0,
        );
        let mut remaining_refs = vec![0u32; self.ops.len()];
        for op in &self.ops {
            for &s in linear_op_inputs(op) {
                remaining_refs[s.0] += 1;
            }
        }

        // Each stream is a list of bounded chunks. Chunks shared by several consumers are
        // cheap handle clones; a stream's chunks drop once its last consumer has run.
        let mut streams: Vec<Vec<ExecBatch>> = vec![Vec::new(); self.ops.len()];
        let mut stream_bytes = vec![0usize; self.ops.len()];
        let mut live_bytes = 0usize;
        let mut skip_project = false;
        for (idx, op) in self.ops.iter().enumerate() {
            if skip_project {
                skip_project = false;
                continue;
            }
            // Only a private adjacent projection can consume the filter
            // directly. Shared streams retain the original shape.
            let mut projected = None;
            if remaining_refs[idx] == 1
                && StreamId(idx) != self.root
                && matches!(
                    op,
                    LinearOpSpec::Scan {
                        pushed_filter: Some(_),
                        ..
                    } | LinearOpSpec::Filter { .. }
                )
                && let Some(LinearOpSpec::Project {
                    input,
                    exprs,
                    output_types,
                    output_schema,
                }) = self.ops.get(idx + 1)
                && input.0 == idx
                && let Some(cols) = crate::exec::selection::passthrough(exprs, output_types)
            {
                projected = Some((cols, output_schema));
            }
            #[cfg(test)]
            if crate::exec::profile::reference() {
                projected = None;
            }
            let projection = projected.as_ref().map(|(cols, s)| (cols.as_slice(), *s));
            let mut out: Vec<ExecBatch> = Vec::new();
            let mut out_bytes = 0usize;
            let mut push = |eb: ExecBatch| -> Result<()> {
                if eb.is_empty() {
                    return Ok(());
                }
                out_bytes = out_bytes.saturating_add(exec_batch_memory_bytes(&eb));
                if live_bytes.saturating_add(out_bytes) > self.optimistic_budget_bytes {
                    return Err(Error::MemoryLimitExceeded {
                        requested: live_bytes.saturating_add(out_bytes),
                        limit: self.optimistic_budget_bytes,
                    });
                }
                out.push(eb);
                Ok(())
            };
            let step = match op {
                LinearOpSpec::Scan {
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                } => {
                    if let Some(td) = table_deltas.get(table_id).filter(|td| !td.is_empty()) {
                        for_each_bounded_slice(td, &op_ctx, |chunk| {
                            let scanned = eval_scan_batch(&chunk, cols, output_schema)?;
                            drop(chunk);
                            match pushed_filter {
                                Some(pred) => eval_stateless_batch(
                                    StatelessStep::Filter(pred, projection),
                                    scanned,
                                    &op_ctx,
                                    &mut push,
                                ),
                                None => push(scanned),
                            }
                        })?;
                    }
                    None
                }
                LinearOpSpec::Empty | LinearOpSpec::Values => None,
                LinearOpSpec::Filter { predicate, .. } => {
                    Some(StatelessStep::Filter(predicate, projection))
                }
                LinearOpSpec::Project {
                    exprs,
                    output_types,
                    output_schema,
                    ..
                } => Some(StatelessStep::Project {
                    exprs,
                    output_types,
                    output_schema,
                }),
                LinearOpSpec::Negate { .. } => Some(StatelessStep::Negate),
                LinearOpSpec::UnionAll { output_schema, .. } => {
                    Some(StatelessStep::Align(output_schema))
                }
            };
            if let Some(step) = step {
                for &inp in linear_op_inputs(op) {
                    for chunk in &streams[inp.0] {
                        eval_stateless_batch(step, chunk.clone(), &op_ctx, &mut push)?;
                    }
                }
            }
            drop(push);
            live_bytes = live_bytes.saturating_add(out_bytes);
            skip_project = projection.is_some();
            let dst = idx + usize::from(skip_project);
            streams[dst] = out;
            stream_bytes[dst] = out_bytes;
            for &c_sid in linear_op_inputs(op) {
                if c_sid != self.root && remaining_refs[c_sid.0] > 0 {
                    remaining_refs[c_sid.0] -= 1;
                    if remaining_refs[c_sid.0] == 0 {
                        streams[c_sid.0] = Vec::new();
                        live_bytes = live_bytes.saturating_sub(stream_bytes[c_sid.0]);
                        stream_bytes[c_sid.0] = 0;
                    }
                }
            }
        }
        let mut root = std::mem::take(&mut streams[self.root.0]);
        drop(streams);
        match root.len() {
            0 => Ok(LinearEvalOutcome::Empty),
            1 => Ok(LinearEvalOutcome::Output(root.pop().unwrap())),
            _ => Ok(LinearEvalOutcome::Output(concat_charged(
                root,
                &self.output_schema,
                &op_ctx,
            )?)),
        }
    }

    #[inline]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }
}

fn linear_op_inputs(op: &LinearOpSpec) -> &[StreamId] {
    match op {
        LinearOpSpec::Filter { input, .. }
        | LinearOpSpec::Project { input, .. }
        | LinearOpSpec::Negate { input } => std::slice::from_ref(input),
        LinearOpSpec::UnionAll { inputs, .. } => inputs.as_slice(),
        LinearOpSpec::Scan { .. } | LinearOpSpec::Empty | LinearOpSpec::Values => &[],
    }
}

/// Concatenate weighted chunks into one charged batch, admitting the copy before building it.
fn concat_charged(
    chunks: Vec<ExecBatch>,
    output_schema: &SchemaRef,
    op_ctx: &OpContext<'_>,
) -> Result<ExecBatch> {
    let _scope = admission_scope("dbsp_circuit", "linear_union");
    let total_rows: usize = chunks.iter().map(ExecBatch::num_rows).sum();
    let est = chunks
        .iter()
        .map(logical_exec_batch_bytes)
        .fold(0usize, usize::saturating_add)
        .saturating_add(total_rows.saturating_mul(size_of::<i64>()))
        .max(64);
    let mut res = op_ctx.reserve_spine("linear_eval_union");
    res.try_grow(est)?;
    let mut weights: Vec<i64> = Vec::with_capacity(total_rows);
    for eb in &chunks {
        match eb.weights_slice() {
            Some(ws) => weights.extend_from_slice(ws),
            None => weights.resize(weights.len() + eb.num_rows(), 1),
        }
    }
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), total_rows)?
    } else {
        let rbs: Vec<RecordBatch> = chunks.iter().map(|eb| eb.batch.clone()).collect();
        let c = arrow_select::concat::concat_batches(output_schema, &rbs)?;
        compact_owned_byte_view_record_batch(c)?
    };
    drop(chunks);
    let combined = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
    res.resize(exec_batch_memory_bytes(&combined))?;
    Ok(combined.attach_reservation(res))
}

/// Project a base-table delta into the scan's output columns. Columns alias the delta; only
/// defaults for columns added after the write are new.
fn eval_scan_batch(
    table_delta: &ExecBatch,
    cols: &[ScanColSource],
    output_schema: &SchemaRef,
) -> Result<ExecBatch> {
    let n = table_delta.num_rows();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        for col in cols {
            match col {
                ScanColSource::User {
                    col_idx,
                    default_val,
                    data_type,
                } => {
                    if *col_idx < table_delta.batch.num_columns() {
                        arrays.push(Arc::clone(table_delta.batch.column(*col_idx)));
                    } else {
                        arrays.push(value_to_array(default_val, *data_type, n)?);
                    }
                }
                ScanColSource::UnusedRowId => {
                    arrays.push(new_null_array(&ArrowDataType::UInt64, n));
                }
            }
        }
        RecordBatch::try_new(Arc::clone(output_schema), arrays)?
    };
    Ok(table_delta.clone().into_projected(rb))
}

/// One stateless Z-set step (`F-004`, `F-007`). Shared by optimistic linear evaluation,
/// prepared steps, and empty-state initialization.
#[derive(Clone, Copy)]
enum StatelessStep<'a> {
    Filter(&'a VecExpr, Option<(&'a [usize], &'a SchemaRef)>),
    Project {
        exprs: &'a [VecExpr],
        output_types: &'a [DataType],
        output_schema: &'a SchemaRef,
    },
    Negate,
    /// `UNION ALL` branch alignment to the union's output schema.
    Align(&'a SchemaRef),
}

/// Evaluate one stateless step over `batch`, emitting bounded, charged outputs.
///
/// Every new buffer is admitted before (or, for computed projections, sized from a one-row
/// probe and corrected right after) it is built; a refusal propagates as
/// `MemoryLimitExceeded`, never as an uncharged fallthrough.
fn eval_stateless_batch(
    step: StatelessStep<'_>,
    batch: ExecBatch,
    op_ctx: &OpContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let _scope = admission_scope("dbsp_circuit", "stateless");
    op_ctx.check_cancelled()?;
    let n = batch.num_rows();
    if n == 0 {
        return Ok(());
    }
    match step {
        StatelessStep::Filter(predicate, projection) => {
            let out = crate::exec::selection::filter_project(
                &batch,
                std::slice::from_ref(predicate),
                projection,
                &[],
                op_ctx,
                ReservationKind::Spine,
                crate::exec::selection::FreshOutput::Charged,
            )?;
            drop(batch);
            if out.is_empty() { Ok(()) } else { emit(out) }
        }
        StatelessStep::Project {
            exprs,
            output_types,
            output_schema,
        } => {
            let eval = |sub: &RecordBatch| -> Result<RecordBatch> {
                if output_schema.fields().is_empty() {
                    return zero_col_record_batch(Arc::clone(output_schema), sub.num_rows());
                }
                let mut cols: Vec<ArrayRef> = Vec::with_capacity(exprs.len());
                for (expr, &dt) in exprs.iter().zip(output_types) {
                    cols.push(expr.eval(sub, &[])?.into_array(sub.num_rows(), dt)?);
                }
                Ok(RecordBatch::try_new(Arc::clone(output_schema), cols)?)
            };
            if exprs.iter().all(|e| matches!(e, VecExpr::Column { .. })) {
                // Pure column passthrough: no new buffers.
                let rb = eval(&batch.batch)?;
                return emit(batch.into_projected(rb));
            }
            // Computed columns: size bounded chunks from a one-row probe.
            let mut probe_mem = op_ctx.reserve_spine("dbsp_project_probe");
            probe_mem.try_grow(
                spill_gather_row_bytes(&batch.batch, 0)
                    .saturating_mul(2)
                    .saturating_add(output_schema.fields().len().saturating_mul(128)),
            )?;
            let probe = eval(&batch.batch.slice(0, 1))?;
            let per_row = logical_record_batch_bytes(&probe).max(8);
            drop(probe);
            drop(probe_mem);
            let chunk_rows = (op_ctx.chunk_budget_bytes(4) / per_row).clamp(1, n);
            let mut start = 0usize;
            while start < n {
                op_ctx.check_cancelled()?;
                let mut len = chunk_rows.min(n - start);
                let mut res = op_ctx.reserve_spine("dbsp_project");
                loop {
                    match res.try_grow(per_row.saturating_mul(len)) {
                        Ok(_) => break,
                        Err(Error::MemoryLimitExceeded { .. }) if len > 1 => len /= 2,
                        Err(err) => return Err(err),
                    }
                }
                let sub = if start == 0 && len == n {
                    batch.clone()
                } else {
                    batch.slice(start, len)
                };
                let rb = eval(&sub.batch)?;
                res.resize(sub.uncovered_output_bytes(&rb, sub.weights.as_ref()))?;
                emit(sub.into_projected_with_reservation(rb, Some(res)))?;
                start += len;
            }
            Ok(())
        }
        StatelessStep::Negate => {
            let mut start = 0;
            let mut rows = op_ctx.target_batch_size.max(1);
            while start < n {
                op_ctx.check_cancelled()?;
                let count = rows.min(n - start);
                let mut res = op_ctx.reserve_spine("dbsp_negate");
                if let Err(error) = res.try_grow(count.saturating_mul(size_of::<i64>())) {
                    if count > 1 {
                        rows = count.div_ceil(2);
                        continue;
                    }
                    return Err(error);
                }
                let slice = batch.slice(start, count);
                emit(slice.negate_owned_with_reservation(Some(res))?)?;
                start += count;
            }
            Ok(())
        }
        StatelessStep::Align(output_schema) => {
            if batch.batch.schema_ref() == output_schema {
                return emit(batch);
            }
            let mut res = op_ctx.reserve_spine("dbsp_union_align");
            res.try_grow(batch.uncovered_output_bytes(&batch.batch, batch.weights.as_ref()))?;
            let aligned = align_batch_schema(batch.batch.clone(), output_schema)?;
            emit(batch.into_projected_with_reservation(aligned, Some(res)))
        }
    }
}

/// Visit `batch` in slices bounded by the batch row target and `op_ctx.chunk_budget_bytes(4)`.
fn for_each_bounded_slice(
    batch: &ExecBatch,
    op_ctx: &OpContext<'_>,
    mut f: impl FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let n = batch.num_rows();
    let sizer = BatchRowSizer::from_exec_batch(batch);
    let budget = op_ctx.chunk_budget_bytes(4);
    let mut start = 0usize;
    while start < n {
        op_ctx.check_cancelled()?;
        let (len, _) = sizer.next_chunk(start, op_ctx.target_batch_size, budget);
        let chunk = if start == 0 && len == n {
            batch.clone()
        } else {
            batch.slice(start, len)
        };
        f(chunk)?;
        start += len;
    }
    Ok(())
}

/// The stateless step a circuit operator applies to each input batch, if it is stateless.
fn stateless_step(op: &CircuitOp) -> Option<(StatelessStep<'_>, &[StreamId], &SchemaRef)> {
    match op {
        CircuitOp::Filter {
            input,
            predicate,
            output_schema,
        } => Some((
            StatelessStep::Filter(predicate, None),
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::Project {
            input,
            exprs,
            output_types,
            output_schema,
        } => Some((
            StatelessStep::Project {
                exprs,
                output_types,
                output_schema,
            },
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::Negate {
            input,
            output_schema,
        } => Some((
            StatelessStep::Negate,
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::UnionAll {
            inputs,
            output_schema,
        } => Some((StatelessStep::Align(output_schema), inputs, output_schema)),
        _ => None,
    }
}

/// Stream every input snapshot of a stateless operator through [`eval_stateless_batch`] into
/// one consolidated output snapshot, reading payload columns only (`F-013`).
fn eval_stateless_op_snapshot(
    step: StatelessStep<'_>,
    inputs: &[StreamId],
    output_schema: &SchemaRef,
    stream_deltas: &[SpineSnapshot],
    factory: &SpineFactory,
    cancelled: &AtomicBool,
) -> Result<SpineSnapshot> {
    if inputs
        .iter()
        .all(|inp| stream_deltas[inp.0].is_physically_empty())
    {
        return Ok(factory.empty_snapshot(Arc::clone(output_schema)));
    }
    let op_ctx = factory.op_context(cancelled);
    let mut cons = factory.create_temp_consolidator(Arc::clone(output_schema));
    for inp in inputs {
        let snap = &stream_deltas[inp.0];
        if snap.is_physically_empty() {
            continue;
        }
        let mut iter = snap.scan_all(cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            eval_stateless_batch(step, eb, &op_ctx, &mut |out| cons.push_batch(&out))?;
        }
    }
    cons.finish()
}

fn for_each_op_input_stream(op: &CircuitOp, mut f: impl FnMut(StreamId)) {
    match op {
        CircuitOp::Filter { input, .. }
        | CircuitOp::Project { input, .. }
        | CircuitOp::Negate { input, .. }
        | CircuitOp::Distinct { input, .. }
        | CircuitOp::GroupBy { input, .. }
        | CircuitOp::Window { input, .. }
        | CircuitOp::TopK { input, .. } => f(*input),
        CircuitOp::UnionAll { inputs, .. } => {
            for &s in inputs {
                f(s);
            }
        }
        CircuitOp::BilinearJoin { left, right, .. }
        | CircuitOp::OuterJoin { left, right, .. }
        | CircuitOp::SemiJoin { left, right, .. } => {
            f(*left);
            f(*right);
        }
        CircuitOp::Scan { .. }
        | CircuitOp::ViewScan { .. }
        | CircuitOp::Values { .. }
        | CircuitOp::Empty { .. } => {}
    }
}

/// Stream a base-table `ExecBatch` delta through `eval_scan_batch` in byte-bounded chunks so
/// pushed filters over large wide transaction deltas never allocate one giant uncharged copy.
fn push_scan_batch_chunked(
    td: &ExecBatch,
    cols: &[ScanColSource],
    output_schema: &SchemaRef,
    pushed_filter: Option<&VecExpr>,
    op_ctx: &OpContext<'_>,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    for_each_bounded_slice(td, op_ctx, |chunk| {
        let scanned = eval_scan_batch(&chunk, cols, output_schema)?;
        drop(chunk);
        match pushed_filter {
            Some(pred) => eval_stateless_batch(
                StatelessStep::Filter(pred, None),
                scanned,
                op_ctx,
                &mut |out| cons.push_batch(&out),
            ),
            None => cons.push_batch(&scanned),
        }
    })
}

pub(crate) fn filter_into(
    batch: &ExecBatch,
    pred: &VecExpr,
    ctx: &OpContext<'_>,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    for_each_bounded_slice(batch, ctx, |chunk| {
        eval_stateless_batch(StatelessStep::Filter(pred, None), chunk, ctx, &mut |out| {
            cons.push_batch(&out)
        })
    })
}

/// Evaluate VALUES only at the snapshot boundary. Admit row storage,
/// Arrow conversion and the weight buffer together before staging a chunk.
fn push_values_rows(
    rows: &[Vec<crate::sql::expr::BoundExpr>],
    schema: &SchemaRef,
    factory: &SpineFactory,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    let _scope = admission_scope("dbsp_circuit", "values_weights");
    let byte_cap = factory
        .target_batch_bytes
        .min((factory.memory.limit_bytes() / 8).max(1));
    let mut rows = rows.iter().peekable();
    while rows.peek().is_some() {
        let mut memory =
            factory
                .memory
                .reserve_with_kind("dbsp_values_weights", ReservationKind::Spine, None);
        let mut values = Vec::new();
        let mut bytes = 0usize;
        for row in rows.by_ref().take(factory.target_batch_size.max(1)) {
            let fixed = size_of::<Vec<Value>>()
                .saturating_add(size_of::<i64>())
                .saturating_add(row.len().saturating_mul(size_of::<Value>() + 32));
            memory.try_grow(fixed)?;
            bytes = bytes.saturating_add(fixed);
            let mut vals = Vec::with_capacity(row.len());
            for (expr, field) in row.iter().zip(schema.fields()) {
                let v = crate::sql::types::coerce_value(
                    eval_expr(expr, &[], &[])?,
                    crate::exec::batch::arrow_type_to_fdb(field.data_type())?,
                )?;
                let payload = match &v {
                    Value::VarChar(s) => s.capacity(),
                    Value::VarBytes(b) => b.capacity(),
                    _ => 0,
                }
                .saturating_mul(2);
                memory.try_grow(payload)?;
                bytes = bytes.saturating_add(payload);
                vals.push(v);
            }
            values.push(vals);
            if bytes >= byte_cap {
                break;
            }
        }
        let batch = with_uniform_weight(rows_to_record_batch(schema, &values)?, 1)?
            .attach_reservation(memory);
        drop(values);
        cons.push_batch(&batch)?;
    }
    Ok(())
}

// ============================================================================
// Circuit Operators & Prepared Steps
// ============================================================================

enum CircuitOp {
    Scan {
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
        op: SpineBilinearJoinOp,
    },
    OuterJoin {
        left: StreamId,
        right: StreamId,
        op: SpineOuterJoinOp,
    },
    SemiJoin {
        left: StreamId,
        right: StreamId,
        op: SpineSemiJoinOp,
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
}

enum PreparedOpStep {
    Distinct(StreamId, PreparedDistinctStep),
    BilinearJoin(StreamId, PreparedJoinStep),
    OuterJoin(StreamId, PreparedJoinStep),
    SemiJoin(StreamId, PreparedJoinStep),
    GroupBy(StreamId, PreparedGroupByStep),
    Window(StreamId, PreparedWindowStep),
    TopK(StreamId, PreparedTopKStep),
}

/// Complete pre-admitted update for one [`DbspCircuit`] step, prepared prior to WAL submission.
///
/// Applying via [`DbspCircuit::apply_prepared`] is strictly infallible and performs zero block
/// reads, zero spill writes, and zero compactions.
pub struct PreparedCircuitStep {
    op_steps: Vec<PreparedOpStep>,
    output_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
    /// Retirement storage sized pre-WAL for every spine this step installs, so
    /// [`DbspCircuit::apply_prepared`] never allocates at Stage 3.
    retired: RetireSlots<RetiredSpineResources>,
}

impl PreparedCircuitStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn output_snapshot(&self) -> SpineSnapshot {
        self.output_update.snapshot()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.out_delta.is_physically_empty() && self.output_update.is_noop()
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        let ops_compactions: u64 = self
            .op_steps
            .iter()
            .map(PreparedOpStep::added_compactions)
            .fold(0u64, u64::saturating_add);
        self.output_update
            .added_compactions()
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
    bootstrapped: bool,
    ops: Vec<CircuitOp>,
    ref_counts: Vec<u32>,
    root: StreamId,
    output_columns: Vec<ColumnMeta>,
    output_schema: SchemaRef,
    source_table_ids: Vec<TableId>,
    source_view_ids: Vec<ViewId>,
    commit_mode: CircuitCommitMode,
    linear_eval: Option<Arc<LinearCircuitEval>>,
    factory: SpineFactory,
    output_spine: ColumnarSpine,
}

impl DbspCircuit {
    #[inline]
    pub fn output_columns(&self) -> &[ColumnMeta] {
        &self.output_columns
    }

    #[inline]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    #[inline]
    pub(crate) fn retain_dependencies(&mut self, ids: impl Iterator<Item = TableId>) {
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

    #[inline]
    pub fn commit_mode(&self) -> CircuitCommitMode {
        self.commit_mode
    }

    #[inline]
    pub fn linear_eval(&self) -> Option<&Arc<LinearCircuitEval>> {
        self.linear_eval.as_ref()
    }

    #[inline]
    pub fn output_spine(&self) -> &ColumnarSpine {
        &self.output_spine
    }

    #[inline]
    pub fn output_spine_mut(&mut self) -> &mut ColumnarSpine {
        &mut self.output_spine
    }

    #[inline]
    pub fn snapshot_output(&self) -> SpineSnapshot {
        self.output_spine.snapshot()
    }

    /// Install a one-shot replay hook on the first `Window` operator; returns `false` if none.
    #[cfg(test)]
    pub(crate) fn set_test_window_replay_hook(&self, hook: Box<dyn FnOnce() + Send>) -> bool {
        for op in &self.ops {
            if let CircuitOp::Window { op, .. } = op {
                op.set_test_replay_hook(hook);
                return true;
            }
        }
        false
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
        if !self.bootstrapped {
            return Err(Error::InvalidSchema(
                "DBSP circuit requires snapshot bootstrap before its first delta".into(),
            ));
        }
        self.prepare_inputs(table_deltas, view_deltas, self.factory.cancelled(), None)
    }

    /// The cancellation token shared by every operator and spine of this circuit.
    #[inline]
    pub fn cancellation(&self) -> &Arc<AtomicBool> {
        self.factory.cancellation()
    }

    fn prepare_inputs(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        view_deltas: &HashMap<ViewId, SpineSnapshot>,
        cancelled: &AtomicBool,
        mut bootstrap: Option<HashMap<usize, SpineSnapshot>>,
    ) -> Result<PreparedCircuitStep> {
        let mut remaining_refs = vec![0u32; self.ops.len()];
        for op in &self.ops {
            for_each_op_input_stream(op, |s| remaining_refs[s.0] += 1);
        }
        let mut stream_deltas: Vec<SpineSnapshot> = Vec::with_capacity(self.ops.len());
        let mut op_steps: Vec<PreparedOpStep> = Vec::new();

        for (idx, op) in self.ops.iter().enumerate() {
            if cancelled.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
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
                } => match table_deltas.get(table_id) {
                    Some(td) if !td.is_empty() => {
                        let mut cons = self
                            .factory
                            .create_temp_consolidator(Arc::clone(output_schema));
                        push_scan_batch_chunked(
                            td,
                            cols,
                            output_schema,
                            pushed_filter.as_ref(),
                            &self.factory.op_context(cancelled),
                            &mut cons,
                        )?;
                        cons.finish()?
                    }
                    _ => self.factory.empty_snapshot(Arc::clone(output_schema)),
                },
                CircuitOp::ViewScan {
                    view_id,
                    projection,
                    output_schema,
                    is_full_identity,
                    ..
                } => match view_deltas.get(view_id) {
                    Some(vd) if !vd.is_physically_empty() => {
                        if *is_full_identity && vd.schema() == output_schema {
                            vd.clone()
                        } else {
                            let mut cons = self
                                .factory
                                .create_temp_consolidator(Arc::clone(output_schema));
                            let mut iter = vd.scan_all(cancelled)?;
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
                CircuitOp::Filter { .. }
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
                        op.prepare_step(&stream_deltas[input.0], &self.factory)
                    })?;
                    let out = step.out_delta().clone();
                    op_steps.push(PreparedOpStep::TopK(sid, step));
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
            .prepare_delta_snapshot(&root_delta, true)?;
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
            }
        }
        retired.push(self.output_spine.apply_prepared(step.output_update));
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
        mut scan: impl FnMut(TableId, &[usize], &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()>,
        views: &HashMap<ViewId, SpineSnapshot>,
    ) -> Result<()> {
        // Seeding observes the same token as later steps, so dropping the database or the
        // view under construction stops a long snapshot scan at the next batch.
        let cancelled = Arc::clone(self.factory.cancellation());
        if self.bootstrapped {
            return Err(Error::InvalidSchema(
                "DBSP circuit already bootstrapped".into(),
            ));
        }
        let mut inputs = HashMap::new();
        for &id in &self.source_table_ids {
            let mut projection = BTreeSet::new();
            let mut consumers = Vec::new();
            for (idx, op) in self.ops.iter().enumerate() {
                if let CircuitOp::Scan {
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                    ..
                } = op
                    && *table_id == id
                {
                    for col in cols {
                        if let ScanColSource::User { col_idx, .. } = col {
                            projection.insert(*col_idx);
                        }
                    }
                    consumers.push((
                        idx,
                        cols.clone(),
                        output_schema,
                        pushed_filter.as_ref(),
                        self.factory
                            .create_temp_consolidator(Arc::clone(output_schema)),
                    ));
                }
            }
            if consumers.is_empty() {
                continue;
            }
            let projection: Vec<_> = projection.into_iter().collect();
            for (_, cols, ..) in &mut consumers {
                for col in cols {
                    if let ScanColSource::User { col_idx, .. } = col {
                        *col_idx = projection
                            .binary_search(col_idx)
                            .expect("slot in projection union");
                    }
                }
            }
            scan(id, &projection, &mut |batch| {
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
                for (_, cols, schema, filter, cons) in &mut consumers {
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
            for (idx, _, _, _, cons) in consumers {
                inputs.insert(idx, cons.finish()?);
            }
        }
        let step = self.prepare_inputs(&HashMap::new(), views, &cancelled, Some(inputs))?;
        self.apply_prepared(step);
        self.bootstrapped = true;
        for op in &mut self.ops {
            if let CircuitOp::Values { init_rows, .. } = op {
                *init_rows = Vec::new();
            }
        }
        Ok(())
    }

    /// Return aggregated spine memory/disk/compaction telemetry across all spines in this circuit.
    pub fn spine_stats(&self) -> ViewSpineStats {
        let mut stats = ViewSpineStats::default();
        for op in &self.ops {
            match op {
                CircuitOp::Distinct { op, .. } => stats.add_spine(op.stats()),
                CircuitOp::BilinearJoin { op, .. } => {
                    let (l, r) = op.stats();
                    stats.add_spine(l);
                    stats.add_spine(r);
                }
                CircuitOp::OuterJoin { op, .. } => {
                    let (l, r, rc) = op.stats();
                    stats.add_spine(l);
                    stats.add_spine(r);
                    if let Some(rc) = rc {
                        stats.add_spine(rc);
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
                CircuitOp::Scan { .. }
                | CircuitOp::ViewScan { .. }
                | CircuitOp::Values { .. }
                | CircuitOp::Empty { .. }
                | CircuitOp::Filter { .. }
                | CircuitOp::Project { .. }
                | CircuitOp::UnionAll { .. }
                | CircuitOp::Negate { .. } => {}
            }
        }
        stats.add_spine(self.output_spine.stats());
        stats
    }

    /// Flush all in-memory runs across every spine in this circuit to disk (Phase 6 checkpoint hook).
    pub fn flush_all_spines_to_disk(&mut self, sync_data: bool) -> Result<()> {
        for op in &mut self.ops {
            match op {
                CircuitOp::Distinct { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::BilinearJoin { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::OuterJoin { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::SemiJoin { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::GroupBy { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::Window { op, .. } => op.flush_to_disk(sync_data)?,
                CircuitOp::TopK { op, .. } => op.flush_to_disk(sync_data)?,
                _ => {}
            }
        }
        let _ = self.output_spine.flush_all_to_disk(sync_data)?;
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
                    format!(
                        "Join({:?}) [left=s{}, right=s{}] -> ColumnarSpine(2 spines, key=JoinPrefix)",
                        op.kind(),
                        left.0,
                        right.0
                    )
                }
                CircuitOp::OuterJoin { left, right, .. } => {
                    format!(
                        "Join(Left) [left=s{}, right=s{}] -> ColumnarSpine(2 spines, key=JoinPrefix)",
                        left.0, right.0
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
                CircuitOp::Window { input, .. } => {
                    format!(
                        "Window [in=s{}] -> ColumnarSpine(1 spine, key=PartitionOrder)",
                        input.0
                    )
                }
                CircuitOp::TopK { input, op } => {
                    format!(
                        "TopK(limit={}, offset={}) [in=s{}] -> ColumnarSpine(1 spine, key=OrderKey)",
                        op.limit(),
                        op.offset(),
                        input.0
                    )
                }
            };
            let _ = writeln!(out, "  s{idx}: {desc} [refs={refs}]");
        }
        let _ = write!(
            out,
            "  OutputSpine [in=s{}] -> ColumnarSpine(1 spine, key=FullRow)",
            self.root.0
        );
        out
    }
}

fn project_view_batch(
    batch: &RecordBatch,
    projection: &[usize],
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.len());
    for &idx in projection {
        let col = batch.columns().get(idx).ok_or_else(|| {
            Error::InvalidSchema(format!(
                "ViewScan projection index {idx} out of bounds (width {})",
                batch.num_columns()
            ))
        })?;
        cols.push(Arc::clone(col));
    }
    RecordBatch::try_new(Arc::clone(output_schema), cols).map_err(Into::into)
}

// ============================================================================
// Lowering (`PlanGraph -> DbspCircuit`)
// ============================================================================

fn cols_to_slot_map(cols: &[ColId]) -> BTreeMap<ColId, usize> {
    cols.iter().enumerate().map(|(i, &c)| (c, i)).collect()
}

fn schema_for_cols(graph: &PlanGraph, cols: &[ColId]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|&cid| {
            let info = graph.col_info(cid);
            Field::new(&info.name, info.data_type.to_arrow_type(), true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn types_for_cols(graph: &PlanGraph, cols: &[ColId]) -> Vec<DataType> {
    cols.iter()
        .map(|&cid| graph.col_info(cid).data_type)
        .collect()
}

/// Lower a validated [`PlanGraph`] structurally. Inspect it immediately with
/// [`DbspCircuit::explain_dbsp`] or call [`DbspCircuit::bootstrap_from_snapshot`]
/// once to activate it for incremental updates.
pub fn lower_plan_graph_to_circuit<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
    spine_factory: SpineFactory,
) -> Result<DbspCircuit> {
    validate_dbsp_plan(graph, meta, catalog, refresh_mode)?;

    let topo = graph.topological_order()?;
    let mut node_to_stream: HashMap<NodeId, StreamId> = HashMap::with_capacity(topo.len());
    let mut stream_cols: Vec<Vec<ColId>> = Vec::with_capacity(topo.len() + 1);
    let mut ops: Vec<CircuitOp> = Vec::with_capacity(topo.len() + 1);
    let mut ref_counts: Vec<u32> = Vec::with_capacity(topo.len() + 1);
    let mut source_tables: BTreeSet<TableId> = BTreeSet::new();
    let mut source_views: BTreeSet<ViewId> = BTreeSet::new();

    let mut is_pure_linear = true;
    let mut linear_ops: Vec<LinearOpSpec> = Vec::new();

    for node_id in topo {
        let rc = meta
            .ref_counts
            .get(node_id.0 as usize)
            .copied()
            .unwrap_or(1);
        let sid = StreamId(ops.len());

        match graph.node(node_id) {
            RelNode::Scan {
                table_id,
                table_name,
                cols,
                pushed_filters,
                ..
            } => {
                source_tables.insert(*table_id);
                let table_schema = catalog.lookup_table_schema(*table_id)?;
                let mut scan_sources = Vec::with_capacity(cols.len());
                let mut out_cids = Vec::with_capacity(cols.len());
                for &(tcr, cid) in cols {
                    out_cids.push(cid);
                    match tcr {
                        TableColRef::User(u) => {
                            let col_def = table_schema.columns.get(u).ok_or_else(|| {
                                Error::InvalidSchema(format!(
                                    "Scan column index {u} out of bounds for table '{table_name}'"
                                ))
                            })?;
                            scan_sources.push(ScanColSource::User {
                                col_idx: u,
                                default_val: col_def.default.clone().unwrap_or(Value::Null),
                                data_type: col_def.data_type,
                            });
                        }
                        TableColRef::RowId => {
                            scan_sources.push(ScanColSource::UnusedRowId);
                        }
                    }
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let slots = cols_to_slot_map(&out_cids);
                let mut vec_preds = pushed_filters
                    .iter()
                    .map(|f| VecExpr::from_mir(f, &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let pushed_filter = match vec_preds.len() {
                    0 => None,
                    1 => Some(vec_preds.pop().unwrap()),
                    _ => Some(VecExpr::AndChain(vec_preds).compile()),
                };
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Scan {
                        table_id: *table_id,
                        cols: scan_sources.clone(),
                        output_schema: Arc::clone(&output_schema),
                        pushed_filter: pushed_filter.clone(),
                    });
                }
                ops.push(CircuitOp::Scan {
                    table_id: *table_id,
                    table_name: table_name.clone(),
                    cols: scan_sources,
                    output_schema,
                    pushed_filter,
                });
                stream_cols.push(out_cids);
            }
            RelNode::ViewScan {
                view_name, cols, ..
            } => {
                is_pure_linear = false;
                let info = catalog.lookup_view_info(view_name).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "materialized view '{view_name}' is no longer available"
                    ))
                })?;
                source_views.insert(info.view_id);
                let projection: Vec<usize> = cols.iter().map(|&(v_idx, _)| v_idx).collect();
                let out_cids: Vec<ColId> = cols.iter().map(|&(_, cid)| cid).collect();
                let full_width = info.output_schema.fields().len();
                let is_full_identity = projection.len() == full_width
                    && projection.iter().enumerate().all(|(i, &p)| i == p);
                let output_schema = schema_for_cols(graph, &out_cids);
                ops.push(CircuitOp::ViewScan {
                    view_id: info.view_id,
                    view_name: view_name.clone(),
                    projection,
                    output_schema,
                    is_full_identity,
                });
                stream_cols.push(out_cids);
            }
            RelNode::Values { cols, rows } => {
                let output_schema = schema_for_cols(graph, cols);
                let empty_slots = BTreeMap::new();
                let init_rows = rows
                    .iter()
                    .map(|r| {
                        r.iter()
                            .map(|e| e.to_bound_expr(&empty_slots, &graph.cols))
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Values);
                }
                ops.push(CircuitOp::Values {
                    init_row_count: init_rows.len(),
                    init_rows,
                    output_schema,
                });
                stream_cols.push(cols.clone());
            }
            RelNode::Empty { cols } => {
                let output_schema = schema_for_cols(graph, cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Empty);
                }
                ops.push(CircuitOp::Empty { output_schema });
                stream_cols.push(cols.clone());
            }
            RelNode::Filter { input, predicates } => {
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let output_schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let mut vec_preds = predicates
                    .iter()
                    .map(|p| VecExpr::from_mir(p, &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let predicate = match vec_preds.len() {
                    0 => VecExpr::Literal(Value::Bool(true)),
                    1 => vec_preds.pop().unwrap(),
                    _ => VecExpr::AndChain(vec_preds).compile(),
                };
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Filter {
                        input: inp_sid,
                        predicate: predicate.clone(),
                    });
                }
                ops.push(CircuitOp::Filter {
                    input: inp_sid,
                    predicate,
                    output_schema,
                });
                stream_cols.push(in_cols);
            }
            RelNode::Project { input, exprs } => {
                let inp_sid = node_to_stream[input];
                let in_cols = &stream_cols[inp_sid.0];
                let slots = cols_to_slot_map(in_cols);
                let mut vec_exprs = Vec::with_capacity(exprs.len());
                let mut out_cids = Vec::with_capacity(exprs.len());
                for (cid, e) in exprs {
                    vec_exprs.push(VecExpr::from_mir(e, &slots, &graph.cols)?);
                    out_cids.push(*cid);
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let output_types = types_for_cols(graph, &out_cids);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Project {
                        input: inp_sid,
                        exprs: vec_exprs.clone(),
                        output_types: output_types.clone(),
                        output_schema: Arc::clone(&output_schema),
                    });
                }
                ops.push(CircuitOp::Project {
                    input: inp_sid,
                    exprs: vec_exprs,
                    output_types,
                    output_schema,
                });
                stream_cols.push(out_cids);
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let input_sids: Vec<StreamId> = inputs.iter().map(|n| node_to_stream[n]).collect();
                let output_schema = schema_for_cols(graph, output_cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::UnionAll {
                        inputs: input_sids.clone(),
                        output_schema: Arc::clone(&output_schema),
                    });
                }
                ops.push(CircuitOp::UnionAll {
                    inputs: input_sids,
                    output_schema,
                });
                stream_cols.push(output_cols.clone());
            }
            RelNode::Negate { input } => {
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let output_schema = schema_for_cols(graph, &in_cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Negate { input: inp_sid });
                }
                ops.push(CircuitOp::Negate {
                    input: inp_sid,
                    output_schema,
                });
                stream_cols.push(in_cols);
            }
            RelNode::Distinct { input } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let schema = schema_for_cols(graph, &in_cols);
                let op = SpineDistinctOp::new(schema, &spine_factory);
                ops.push(CircuitOp::Distinct { input: inp_sid, op });
                stream_cols.push(in_cols);
            }
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                residual,
                ..
            } => {
                is_pure_linear = false;
                let l_sid = node_to_stream[left];
                let r_sid = node_to_stream[right];
                let l_cols = stream_cols[l_sid.0].clone();
                let r_cols = stream_cols[r_sid.0].clone();
                let l_schema = schema_for_cols(graph, &l_cols);
                let r_schema = schema_for_cols(graph, &r_cols);
                let l_slots = cols_to_slot_map(&l_cols);
                let r_slots = cols_to_slot_map(&r_cols);

                let mut joined_cols = l_cols.clone();
                joined_cols.extend_from_slice(&r_cols);
                let joined_slots = cols_to_slot_map(&joined_cols);

                let mut left_exprs = Vec::with_capacity(eq_keys.len());
                let mut right_exprs = Vec::with_capacity(eq_keys.len());
                let mut null_safe = Vec::with_capacity(eq_keys.len());
                let mut bloom_types = Vec::with_capacity(eq_keys.len());
                let mut all_typed = true;
                let keys = eq_keys
                    .iter()
                    .map(|k| {
                        let left = VecExpr::from_mir(&k.left, &l_slots, &graph.cols)?;
                        let right = VecExpr::from_mir(&k.right, &r_slots, &graph.cols)?;
                        let mode = resolve_join_key_pair(left.runtime_type(), right.runtime_type());
                        Ok((left, right, mode))
                    })
                    .collect::<Result<Vec<_>>>()?;
                // Truly mixed families may require parsing or a comparison
                // error even when their bytes differ. Pure numeric dynamic
                // keys can still use exact tagged lookup.
                let deferred = keys.iter().any(|(l, r, mode)| {
                    *mode == Comparison::Deferred
                        || (*mode == Comparison::Tagged
                            && [l, r].iter().any(|e| {
                                matches!(
                                    e.sort_key_type(&[]),
                                    crate::exec::vec_expr::SortKeyType::Unknown
                                )
                            }))
                });
                let mut preds = Vec::new();
                for (k, (left, right, mode)) in eq_keys.iter().zip(keys) {
                    if mode == Comparison::Tagged {
                        all_typed = false;
                    }
                    if deferred {
                        // Only the NULL gate is safe to index. Preserve the order of
                        // comparisons, including a preceding mismatching component.
                        let gate = |e: VecExpr| {
                            if k.null_safe {
                                VecExpr::Literal(Value::Bool(true))
                            } else {
                                VecExpr::Case {
                                    operand: None,
                                    when_then: vec![(
                                        VecExpr::IsNotNull(Box::new(e)),
                                        VecExpr::Literal(Value::Bool(true)),
                                    )],
                                    else_expr: None,
                                }
                                .compile()
                            }
                        };
                        left_exprs.push(gate(left));
                        right_exprs.push(gate(right));
                        bloom_types.push(DataType::Bool);
                        use crate::sql::expr::BinaryOp;
                        preds.push(
                            VecExpr::Binary {
                                left: Box::new(VecExpr::from_mir(
                                    &k.left,
                                    &joined_slots,
                                    &graph.cols,
                                )?),
                                op: if k.null_safe {
                                    BinaryOp::IsNotDistinctFrom
                                } else {
                                    BinaryOp::Eq
                                },
                                right: Box::new(VecExpr::from_mir(
                                    &k.right,
                                    &joined_slots,
                                    &graph.cols,
                                )?),
                            }
                            .compile(),
                        );
                    } else {
                        if let Comparison::Fixed(t) = mode {
                            bloom_types.push(t);
                        }
                        left_exprs.push(left);
                        right_exprs.push(right);
                    }
                    null_safe.push(k.null_safe);
                }
                let key_spec = JoinKeySpec {
                    left_exprs,
                    right_exprs,
                    null_safe,
                    bloom_types: (all_typed && !eq_keys.is_empty()).then_some(bloom_types),
                };
                for r in residual {
                    preds.push(VecExpr::from_mir(r, &joined_slots, &graph.cols)?);
                }
                let vec_residual = conjuncts(preds).into_iter().collect();
                match kind {
                    JoinKind::Inner | JoinKind::Cross => {
                        let op = SpineBilinearJoinOp::new(
                            *kind,
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            &spine_factory,
                        )?;
                        ops.push(CircuitOp::BilinearJoin {
                            left: l_sid,
                            right: r_sid,
                            op,
                        });
                        stream_cols.push(joined_cols);
                    }
                    JoinKind::Left => {
                        let op = SpineOuterJoinOp::new(
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            &spine_factory,
                        );
                        ops.push(CircuitOp::OuterJoin {
                            left: l_sid,
                            right: r_sid,
                            op,
                        });
                        stream_cols.push(joined_cols);
                    }
                    JoinKind::Semi | JoinKind::Anti => {
                        let op = SpineSemiJoinOp::new(
                            *kind,
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            &spine_factory,
                        )?;
                        ops.push(CircuitOp::SemiJoin {
                            left: l_sid,
                            right: r_sid,
                            op,
                        });
                        stream_cols.push(l_cols);
                    }
                    other => {
                        return Err(Error::ViewNotIncremental(format!("Join({other:?})")));
                    }
                }
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = &stream_cols[inp_sid.0];
                let input_schema = schema_for_cols(graph, in_cols);
                let slots = cols_to_slot_map(in_cols);

                let vec_gb = group_by
                    .iter()
                    .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let group_types = types_for_cols(graph, group_by);

                let mut vec_aggs = Vec::with_capacity(aggs.len());
                let mut out_cids = group_by.clone();
                for (cid, a) in aggs {
                    let arg = a
                        .arg
                        .as_ref()
                        .map(|e| VecExpr::from_mir(e, &slots, &graph.cols))
                        .transpose()?;
                    vec_aggs.push(VecAggSpec {
                        kind: a.kind,
                        arg,
                        distinct: a.distinct,
                        output_type: a.output_type,
                    });
                    out_cids.push(*cid);
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let op = SpineGroupByOp::new(
                    input_schema,
                    output_schema,
                    vec_gb,
                    group_types,
                    vec_aggs,
                    &spine_factory,
                )?;
                ops.push(CircuitOp::GroupBy { input: inp_sid, op });
                stream_cols.push(out_cids);
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let input_schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);

                let vec_part = partition_by
                    .iter()
                    .map(|p| VecExpr::from_mir(p, &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let vec_ord = order_by
                    .iter()
                    .map(|o| {
                        Ok::<_, Error>(SortKeySpec {
                            expr: VecExpr::from_mir(&o.expr, &slots, &graph.cols)?,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut out_cids = in_cols;
                let mut vec_funcs = Vec::with_capacity(funcs.len());
                for (cid, f) in funcs {
                    let args = f
                        .args
                        .iter()
                        .map(|a| VecExpr::from_mir(a, &slots, &graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    vec_funcs.push(VecWindowFunc {
                        func: f.func,
                        args,
                        frame: f.frame,
                        output_type: f.output_type,
                    });
                    out_cids.push(*cid);
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let op = SpineWindowOp::new(
                    input_schema,
                    output_schema,
                    vec_part,
                    vec_ord,
                    vec_funcs,
                    &spine_factory,
                )?;
                ops.push(CircuitOp::Window { input: inp_sid, op });
                stream_cols.push(out_cids);
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let sort_keys = order_by
                    .iter()
                    .map(|o| {
                        Ok::<_, Error>(SortKeySpec {
                            expr: VecExpr::from_mir(&o.expr, &slots, &graph.cols)?,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let lim_val = eval_const_nonneg_usize(
                    limit
                        .as_ref()
                        .ok_or_else(|| Error::ViewNotIncremental("TopK without LIMIT".into()))?,
                    &graph.cols,
                    "LIMIT",
                )?;
                let off_val = match offset {
                    Some(o) => eval_const_nonneg_usize(o, &graph.cols, "OFFSET")?,
                    None => 0,
                };
                let op = SpineTopKOp::new(schema, sort_keys, lim_val, off_val, &spine_factory);
                ops.push(CircuitOp::TopK { input: inp_sid, op });
                stream_cols.push(in_cols);
            }
            RelNode::Apply { .. } => {
                return Err(Error::ViewNotIncremental(
                    "correlated subquery (Apply) could not be decorrelated".into(),
                ));
            }
        }

        node_to_stream.insert(node_id, sid);
        ref_counts.push(rc);
    }

    let mut root_sid = node_to_stream[&graph.root];
    let root_cols = &stream_cols[root_sid.0];

    // Align final output layout/names to `graph.output_cols` if order or subset differs.
    if root_cols != &graph.output_cols {
        let slots = cols_to_slot_map(root_cols);
        let exprs = graph
            .output_cols
            .iter()
            .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &graph.cols))
            .collect::<Result<Vec<_>>>()?;
        let output_schema = schema_for_cols(graph, &graph.output_cols);
        let output_types = types_for_cols(graph, &graph.output_cols);
        let new_sid = StreamId(ops.len());
        if is_pure_linear {
            linear_ops.push(LinearOpSpec::Project {
                input: root_sid,
                exprs: exprs.clone(),
                output_types: output_types.clone(),
                output_schema: Arc::clone(&output_schema),
            });
        }
        ops.push(CircuitOp::Project {
            input: root_sid,
            exprs,
            output_types,
            output_schema,
        });
        ref_counts.push(1);
        root_sid = new_sid;
    }

    let output_columns: Vec<ColumnMeta> = graph
        .output_cols
        .iter()
        .map(|&cid| {
            let info = graph.col_info(cid);
            ColumnMeta::new(info.name.clone(), info.data_type, info.nullable)
        })
        .collect();
    let output_schema = schema_for_cols(graph, &graph.output_cols);
    let mut output_spine =
        spine_factory.create_spine(Arc::clone(&output_schema), SpineKeySpec::FullRow)?;
    // `output_spine` is only scanned sequentially (never point-queried), so skip Bloom RAM.
    output_spine.set_enable_bloom(false);

    let (commit_mode, linear_eval) = if is_pure_linear && source_views.is_empty() {
        (
            CircuitCommitMode::OptimisticLinear,
            Some(Arc::new(LinearCircuitEval {
                ops: linear_ops,
                root: root_sid,
                output_schema: Arc::clone(&output_schema),
                spill: Arc::clone(&spine_factory.spill),
                target_batch_size: spine_factory.target_batch_size,
                target_batch_bytes: spine_factory.target_batch_bytes,
                optimistic_budget_bytes: spine_factory.mem_budget_bytes,
            })),
        )
    } else {
        (CircuitCommitMode::ExactFallback, None)
    };

    let circuit = DbspCircuit {
        bootstrapped: false,
        ops,
        ref_counts,
        root: root_sid,
        output_columns,
        output_schema,
        source_table_ids: source_tables.into_iter().collect(),
        source_view_ids: source_views.into_iter().collect(),
        commit_mode,
        linear_eval,
        factory: spine_factory,
        output_spine,
    };

    Ok(circuit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::spill::{MemoryManager, SpillManager};
    use crate::sql::binder::{AggKind, WindowFrameSpec, WindowFuncKind};
    use crate::sql::expr::BinaryOp;
    use crate::sql::ir::MirAggExpr;
    use crate::types::ColumnDef;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(label: &str) -> Self {
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let n = SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "fdb_dbsp_circuit_test_{}_{}_{n}",
                label,
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_factory(mem_limit: usize, spine_budget: usize) -> (TestDir, SpineFactory) {
        let dir = TestDir::new("factory");
        let mem = Arc::new(MemoryManager::new(mem_limit, 0.75));
        let spill = Arc::new(SpillManager::open_for_database(&dir.0, None).unwrap());
        let factory = SpineFactory::ephemeral(mem, spill, spine_budget, 64, None);
        (dir, factory)
    }

    fn snap_to_multiset(snap: &SpineSnapshot) -> BTreeMap<Vec<crate::types::OrdValue>, i64> {
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let mut map = BTreeMap::new();
        while let Some(eb) = iter.next_payload_batch().unwrap() {
            let ws = eb.weights_slice();
            for r in 0..eb.num_rows() {
                let w = ws.map_or(1i64, |s| s[r]);
                let vals: Vec<crate::types::OrdValue> =
                    crate::dbsp::ops::extract_row_values(&eb.batch, r)
                        .unwrap()
                        .into_iter()
                        .map(crate::types::OrdValue)
                        .collect();
                *map.entry(vals).or_insert(0) += w;
            }
        }
        map.retain(|_, w| *w != 0);
        map
    }

    fn make_batch(schema: &SchemaRef, rows: &[(Vec<Value>, i64)]) -> ExecBatch {
        if rows.is_empty() {
            return ExecBatch::empty(Arc::clone(schema));
        }
        let val_rows: Vec<Vec<Value>> = rows.iter().map(|(r, _)| r.clone()).collect();
        let ws: Vec<i64> = rows.iter().map(|(_, w)| *w).collect();
        let rb = rows_to_record_batch(schema, &val_rows).unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
    }

    fn batch_to_snap(factory: &SpineFactory, eb: &ExecBatch) -> SpineSnapshot {
        let mut cons = factory.create_temp_consolidator(eb.schema());
        cons.push_batch(eb).unwrap();
        cons.finish().unwrap()
    }

    #[test]
    fn a3_operator_inputs_and_zero_limit_respect_their_contracts() {
        use crate::exec::spill::SortKeyDir;
        let (_dir, factory) = make_factory(8 << 20, 1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int64,
            false,
        )]));
        let input = make_batch(
            &schema,
            &[(vec![Value::Int64(4)], 1), (vec![Value::Int64(9)], 1)],
        );
        let mut sorted = factory
            .create_spine(
                schema.clone(),
                SpineKeySpec::SortPrefix {
                    prefix_cols: vec![(
                        0,
                        SortKeyDir {
                            asc: false,
                            nulls_first: true,
                        },
                    )],
                    prefix_types: vec![DataType::Int64],
                    append_row_tiebreaker: true,
                },
            )
            .unwrap();
        sorted.insert_delta(&input).unwrap();
        let delta = sorted.snapshot();
        let mut distinct = SpineDistinctOp::new(schema.clone(), &factory);
        for expected in [2, 0] {
            let step = distinct.prepare_step(&delta, &factory).unwrap();
            let (out, _) = distinct.apply_prepared(step);
            assert_eq!(snap_to_multiset(&out).len(), expected);
        }
        let mut outer = SpineOuterJoinOp::new(
            schema.clone(),
            schema.clone(),
            JoinKeySpec::empty(),
            vec![],
            &factory,
        );
        let empty = batch_to_snap(&factory, &ExecBatch::empty(schema.clone()));
        let step = outer.prepare_step(&delta, &empty, &factory).unwrap();
        let (out, _) = outer.apply_prepared(step);
        assert!(out.schema().field(1).is_nullable());
        assert_eq!(snap_to_multiset(&out).len(), 2);
        assert!(matches!(
            SpineGroupByOp::new(
                schema.clone(),
                schema.clone(),
                vec![],
                vec![DataType::Int64],
                vec![],
                &factory
            ),
            Err(Error::InvalidSchema(_))
        ));
        let expr = VecExpr::Binary {
            left: Box::new(VecExpr::Literal(Value::Int64(1))),
            op: BinaryOp::Div,
            right: Box::new(VecExpr::Literal(Value::Int64(0))),
        };
        let mut top = SpineTopKOp::new(
            schema,
            vec![SortKeySpec {
                expr,
                asc: true,
                nulls_first: false,
            }],
            0,
            5,
            &factory,
        );
        let step = top.prepare_step(&delta, &factory).unwrap();
        assert!(top.apply_prepared(step).0.is_physically_empty());
    }

    #[test]
    fn distinct_op_tracks_negative_weights_and_rejects_overflow_without_mutating() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            true,
        )]));
        let mut op = SpineDistinctOp::new(Arc::clone(&schema), &factory);

        // Insert k=1 (w=2), k=2 (w=-1, like EXCEPT right side).
        let d1 = batch_to_snap(
            &factory,
            &make_batch(
                &schema,
                &[(vec![Value::Int64(1)], 2), (vec![Value::Int64(2)], -1)],
            ),
        );
        let s1 = op.prepare_step(&d1, &factory).unwrap();
        let (out1, _) = op.apply_prepared(s1);
        assert_eq!(
            snap_to_multiset(&out1),
            BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(1))], 1)])
        );

        // Add k=2 (w=+1): net weight goes -1 -> 0, STILL not emitted!
        let d2 = batch_to_snap(
            &factory,
            &make_batch(&schema, &[(vec![Value::Int64(2)], 1)]),
        );
        let s2 = op.prepare_step(&d2, &factory).unwrap();
        let (out2, _) = op.apply_prepared(s2);
        assert!(snap_to_multiset(&out2).is_empty());

        // Add k=2 (w=+1): net weight goes 0 -> +1 -> emits +1!
        let d3 = batch_to_snap(
            &factory,
            &make_batch(&schema, &[(vec![Value::Int64(2)], 1)]),
        );
        let s3 = op.prepare_step(&d3, &factory).unwrap();
        let (out3, _) = op.apply_prepared(s3);
        assert_eq!(
            snap_to_multiset(&out3),
            BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(2))], 1)])
        );

        // Overflow on k=1 (2 + i64::MAX) fails in prepare_step without mutating live spine!
        let d_ovf = batch_to_snap(
            &factory,
            &make_batch(&schema, &[(vec![Value::Int64(1)], i64::MAX)]),
        );
        assert!(op.prepare_step(&d_ovf, &factory).is_err());

        // Verify live spine still has exact weight 2 for k=1 by retracting -2 -> emits -1.
        let d4 = batch_to_snap(
            &factory,
            &make_batch(&schema, &[(vec![Value::Int64(1)], -2)]),
        );
        let s4 = op.prepare_step(&d4, &factory).unwrap();
        let (out4, _) = op.apply_prepared(s4);
        assert_eq!(
            snap_to_multiset(&out4),
            BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(1))], -1)])
        );
    }

    #[test]
    fn outer_and_semi_anti_joins_handle_nulls_residuals_and_simultaneous_updates() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("lk", ArrowDataType::Int64, true),
            Field::new("lv", ArrowDataType::Int64, true),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("rk", ArrowDataType::Int64, true),
            Field::new("rv", ArrowDataType::Int64, true),
        ]));
        let key_spec = JoinKeySpec {
            left_exprs: vec![VecExpr::Column {
                index: 0,
                name: "lk".into(),
                data_type: DataType::Int64,
            }],
            right_exprs: vec![VecExpr::Column {
                index: 0,
                name: "rk".into(),
                data_type: DataType::Int64,
            }],
            null_safe: vec![false],
            bloom_types: Some(vec![DataType::Int64]),
        };
        // Residual: lv < rv (cols 1 and 3 in joined schema)
        let residual = vec![VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 1,
                name: "lv".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Lt,
            right: Box::new(VecExpr::Column {
                index: 3,
                name: "rv".into(),
                data_type: DataType::Int64,
            }),
        }];

        let mut left_op = SpineOuterJoinOp::new(
            Arc::clone(&l_schema),
            Arc::clone(&r_schema),
            key_spec.clone(),
            residual.clone(),
            &factory,
        );
        let mut anti_op = SpineSemiJoinOp::new(
            JoinKind::Anti,
            Arc::clone(&l_schema),
            Arc::clone(&r_schema),
            key_spec,
            residual,
            &factory,
        )
        .unwrap();

        let dl1 = batch_to_snap(
            &factory,
            &make_batch(
                &l_schema,
                &[
                    (vec![Value::Int64(1), Value::Int64(10)], 2), // duplicate left row
                    (vec![Value::Int64(1), Value::Int64(50)], 1),
                    (vec![Value::Null, Value::Int64(5)], 1), // NULL join key
                ],
            ),
        );
        let dr1 = batch_to_snap(
            &factory,
            &make_batch(&r_schema, &[(vec![Value::Int64(1), Value::Int64(20)], 1)]),
        );

        let ls1 = left_op.prepare_step(&dl1, &dr1, &factory).unwrap();
        let (lo1, _) = left_op.apply_prepared(ls1);
        let as1 = anti_op.prepare_step(&dl1, &dr1, &factory).unwrap();
        let (ao1, _) = anti_op.apply_prepared(as1);

        // (1, 10) matches (1, 20) with w=2; (1, 50) & (NULL, 5) are unmatched!
        let lo1_map = snap_to_multiset(&lo1);
        assert_eq!(lo1_map.len(), 3);
        assert_eq!(
            lo1_map[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(10)),
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(20)),
            ]],
            2
        );
        assert_eq!(
            lo1_map[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(50)),
                crate::types::OrdValue(Value::Null),
                crate::types::OrdValue(Value::Null),
            ]],
            1
        );
        assert_eq!(
            lo1_map[&vec![
                crate::types::OrdValue(Value::Null),
                crate::types::OrdValue(Value::Int64(5)),
                crate::types::OrdValue(Value::Null),
                crate::types::OrdValue(Value::Null),
            ]],
            1
        );
        let ao1_map = snap_to_multiset(&ao1);
        assert_eq!(ao1_map.len(), 2);

        // Now simultaneously delete (1, 20) from right AND delete 1 copy of (1, 10) from left!
        let dl2 = batch_to_snap(
            &factory,
            &make_batch(&l_schema, &[(vec![Value::Int64(1), Value::Int64(10)], -1)]),
        );
        let dr2 = batch_to_snap(
            &factory,
            &make_batch(&r_schema, &[(vec![Value::Int64(1), Value::Int64(20)], -1)]),
        );
        let ls2 = left_op.prepare_step(&dl2, &dr2, &factory).unwrap();
        let (lo2, _) = left_op.apply_prepared(ls2);
        let as2 = anti_op.prepare_step(&dl2, &dr2, &factory).unwrap();
        let (ao2, _) = anti_op.apply_prepared(as2);

        // Net delta for Left: retract 2*(1,10,1,20) and insert 1*(1,10,NULL,NULL).
        let lo2_map = snap_to_multiset(&lo2);
        assert_eq!(
            lo2_map[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(10)),
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(20)),
            ]],
            -2
        );
        assert_eq!(
            lo2_map[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(10)),
                crate::types::OrdValue(Value::Null),
                crate::types::OrdValue(Value::Null),
            ]],
            1
        );
        // Net delta for Anti: +1*(1, 10) enters Anti result!
        let ao2_map = snap_to_multiset(&ao2);
        assert_eq!(
            ao2_map,
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::Int64(10)),
                ],
                1
            )])
        );
    }

    #[test]
    fn groupby_op_exact_float_retraction_distinct_extrema_and_overflow_non_mutation() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, true),
            Field::new("x", ArrowDataType::Int64, true),
            Field::new("f", ArrowDataType::Float64, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, true),
            Field::new("cnt", ArrowDataType::Int64, true),
            Field::new("sum_x", ArrowDataType::Int64, true),
            Field::new("sum_dist_x", ArrowDataType::Int64, true),
            Field::new("min_x", ArrowDataType::Int64, true),
            Field::new("max_x", ArrowDataType::Int64, true),
            Field::new("sum_f", ArrowDataType::Float64, true),
        ]));
        let col_x = VecExpr::Column {
            index: 1,
            name: "x".into(),
            data_type: DataType::Int64,
        };
        let col_f = VecExpr::Column {
            index: 2,
            name: "f".into(),
            data_type: DataType::Float64,
        };
        let mut op = SpineGroupByOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "g".into(),
                data_type: DataType::Int64,
            }],
            vec![DataType::Int64],
            vec![
                VecAggSpec {
                    kind: AggKind::CountStar,
                    arg: None,
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(col_x.clone()),
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(col_x.clone()),
                    distinct: true,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Min,
                    arg: Some(col_x.clone()),
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Max,
                    arg: Some(col_x),
                    distinct: false,
                    output_type: DataType::Int64,
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    arg: Some(col_f),
                    distinct: false,
                    output_type: DataType::Float64,
                },
            ],
            &factory,
        )
        .unwrap();

        // Insert 1e300, 1.0, NaN, and duplicate x=5 -> then retract 1e300 & NaN -> exact 1.0 recovered!
        let d1 = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[
                    (
                        vec![Value::Int64(1), Value::Int64(5), Value::Float64(1e300)],
                        1,
                    ),
                    (
                        vec![Value::Int64(1), Value::Int64(5), Value::Float64(1.0)],
                        1,
                    ),
                    (
                        vec![Value::Int64(1), Value::Int64(10), Value::Float64(f64::NAN)],
                        1,
                    ),
                ],
            ),
        );
        let s1 = op.prepare_step(&d1, &factory).unwrap();
        let (out1, _) = op.apply_prepared(s1);
        let m1 = snap_to_multiset(&out1);
        assert_eq!(m1.len(), 1);
        let row1 = m1.keys().next().unwrap();
        assert_eq!(row1[1].0, Value::Int64(3)); // cnt
        assert_eq!(row1[2].0, Value::Int64(20)); // sum_x
        assert_eq!(row1[3].0, Value::Int64(15)); // sum_dist_x (5 + 10)
        assert_eq!(row1[4].0, Value::Int64(5)); // min_x
        assert_eq!(row1[5].0, Value::Int64(10)); // max_x
        assert!(matches!(row1[6].0, Value::Float64(v) if v.is_nan()));

        // Overflow attempt must fail without mutating state!
        let d_ovf = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[(
                    vec![Value::Int64(1), Value::Int64(i64::MAX), Value::Float64(0.0)],
                    1,
                )],
            ),
        );
        assert!(op.prepare_step(&d_ovf, &factory).is_err());

        // Retract 1e300 and NaN (x=10): sum_f must recover exact 1.0, max_x drops to 5, sum_dist_x drops to 5!
        let d2 = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[
                    (
                        vec![Value::Int64(1), Value::Int64(5), Value::Float64(1e300)],
                        -1,
                    ),
                    (
                        vec![Value::Int64(1), Value::Int64(10), Value::Float64(f64::NAN)],
                        -1,
                    ),
                ],
            ),
        );
        let s2 = op.prepare_step(&d2, &factory).unwrap();
        let (out2, _) = op.apply_prepared(s2);
        let m2 = snap_to_multiset(&out2);
        assert_eq!(m2.len(), 2); // -1 old row, +1 new row
        let inserted = m2.iter().find(|(_, w)| **w == 1).unwrap().0;
        assert_eq!(inserted[1].0, Value::Int64(1));
        assert_eq!(inserted[2].0, Value::Int64(5));
        assert_eq!(inserted[3].0, Value::Int64(5));
        assert_eq!(inserted[4].0, Value::Int64(5));
        assert_eq!(inserted[5].0, Value::Int64(5));
        assert_eq!(inserted[6].0, Value::Float64(1.0));
    }

    fn assert_hard_denial<T>(
        label: &'static str,
        outcome: (Result<T>, Option<crate::exec::spill::memory::HardDenial>),
    ) {
        let (result, denial) = outcome;
        let denial = denial.unwrap_or_else(|| panic!("{label} was never admitted"));
        match result {
            Err(Error::MemoryLimitExceeded { .. }) => {}
            Err(error) => panic!("{label}: {error}"),
            Ok(_) => panic!("{label}: admitted after a hard denial"),
        }
        assert!(denial.refusals >= 1, "{label}: {denial:?}");
        assert_eq!(denial.allocations_after, 0, "{label}: {denial:?}");
    }

    /// A1.1 probe (c)(ii): a wide `MAX` transition refused at either finalize admission fails
    /// without allocating, leaves no charge behind, and the same delta applies exactly later.
    #[test]
    fn refused_wide_max_transition_allocates_nothing_and_retries_exactly() {
        use crate::exec::spill::memory::deny_from_label;

        let in_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("max_v", ArrowDataType::Utf8View, true),
        ]));
        let make_op = |factory: &SpineFactory| {
            SpineGroupByOp::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "g".into(),
                    data_type: DataType::Int64,
                }],
                vec![DataType::Int64],
                vec![VecAggSpec {
                    kind: AggKind::Max,
                    arg: Some(VecExpr::Column {
                        index: 1,
                        name: "v".into(),
                        data_type: DataType::VarChar,
                    }),
                    distinct: false,
                    output_type: DataType::VarChar,
                }],
                factory,
            )
            .unwrap()
        };
        let wide = |fill: char| Value::VarChar(fill.to_string().repeat(64 * 1024));
        let seed = [(vec![Value::Int64(1), wide('a')], 1)];
        // A strictly greater wide value replaces the cached extremum.
        let delta = [(vec![Value::Int64(1), wide('b')], 1)];
        for label in ["dbsp_agg_state_transition", "dbsp_agg_out_transition"] {
            let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
            let mut op = make_op(&factory);
            let mut reference = make_op(&factory);
            let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
            for op in [&mut op, &mut reference] {
                let (out, retired) = op.apply_prepared(op.prepare_step(&d1, &factory).unwrap());
                drop((out, retired));
            }
            drop(d1);
            let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
            let expected = {
                let (out, _) =
                    reference.apply_prepared(reference.prepare_step(&d2, &factory).unwrap());
                snap_to_multiset(&out)
            };
            assert_eq!(expected.len(), 2);

            let used = factory.memory.used_bytes();
            assert_hard_denial(
                label,
                deny_from_label(label, || op.prepare_step(&d2, &factory)),
            );
            assert_eq!(factory.memory.used_bytes(), used, "{label}");

            let (out, retired) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
            assert_eq!(snap_to_multiset(&out), expected, "{label}");
            drop((out, retired, d2, op, reference));
            assert_eq!(factory.memory.used_bytes(), 0, "{label}");
        }
    }

    /// A refused old-state read releases the step's own buffered transitions and retries once.
    /// Found by the 8 MiB DBSP benchmark, where the lookup was 5 KiB short while the group-by
    /// held about 220 KiB of buffered transitions.
    #[test]
    fn refused_old_state_lookup_releases_buffered_transitions_and_retries() {
        use crate::exec::spill::memory::{record_admission_sites, refuse_nth_admission};

        let in_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("max_v", ArrowDataType::Utf8View, true),
            Field::new("cnt", ArrowDataType::Int64, false),
        ]));
        let make_op = |factory: &SpineFactory| {
            SpineGroupByOp::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "g".into(),
                    data_type: DataType::Int64,
                }],
                vec![DataType::Int64],
                vec![
                    VecAggSpec {
                        kind: AggKind::Max,
                        arg: Some(VecExpr::Column {
                            index: 1,
                            name: "v".into(),
                            data_type: DataType::VarChar,
                        }),
                        distinct: false,
                        output_type: DataType::VarChar,
                    },
                    VecAggSpec {
                        kind: AggKind::CountStar,
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ],
                factory,
            )
            .unwrap()
        };
        // Wide cached maxima make the persisted group states span several disk blocks.
        let value =
            |g: i64, tag: char| Value::VarChar(format!("{g:04}{}", tag.to_string().repeat(4096)));
        const GROUPS: i64 = 256;
        let seed: Vec<_> = (0..GROUPS)
            .map(|g| (vec![Value::Int64(g), value(g, 'a')], 1))
            .collect();
        let delta: Vec<_> = (0..GROUPS)
            .map(|g| (vec![Value::Int64(g), value(g, 'b')], 1))
            .collect();
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 64 * 1024);
        let mut op = make_op(&factory);
        let mut reference = make_op(&factory);
        let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
        for op in [&mut op, &mut reference] {
            drop(op.apply_prepared(op.prepare_step(&d1, &factory).unwrap()));
            op.flush_to_disk(false).unwrap();
        }
        drop(d1);
        let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
        let (step, sites) = record_admission_sites(|| reference.prepare_step(&d2, &factory));
        let expected = snap_to_multiset(step.unwrap().out_delta());
        assert_eq!(expected.len() as i64, 2 * GROUPS);
        for phase in ["old_state_lookup", "extremum_probe"] {
            let reads: Vec<usize> = sites
                .iter()
                .enumerate()
                .filter(|(_, site)| site.label == "merge_disk_block" && site.phase == phase)
                .map(|(nth, _)| nth)
                .collect();
            assert!(reads.len() > 1, "{phase}: {reads:?}");
            // The last read follows groups that buffered their transitions.
            let nth = *reads.last().unwrap();
            let used = factory.memory.used_bytes();
            let (step, fired) = refuse_nth_admission(nth, || op.prepare_step(&d2, &factory));
            assert_eq!(fired, Some("merge_disk_block"), "{phase}");
            let step = step.unwrap_or_else(|error| panic!("{phase}: {error}"));
            assert_eq!(snap_to_multiset(step.out_delta()), expected, "{phase}");
            drop(step);
            assert_eq!(factory.memory.used_bytes(), used, "{phase}");
        }
        let (out, _) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
        assert_eq!(snap_to_multiset(&out), expected);
    }

    /// A1.1 probe (c)(iii): a long window partition prefix refused while the touched prefixes
    /// are collected, or while one is copied for replay, fails without allocating, and the
    /// same delta applies exactly later.
    #[test]
    fn refused_long_window_prefix_allocates_nothing_and_retries_exactly() {
        use crate::exec::spill::memory::deny_from_label;

        let in_schema = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Utf8View, true),
            Field::new("o", ArrowDataType::Int64, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Utf8View, true),
            Field::new("o", ArrowDataType::Int64, true),
            Field::new("rn", ArrowDataType::Int64, true),
        ]));
        let make_op = |factory: &SpineFactory| {
            SpineWindowOp::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "p".into(),
                    data_type: DataType::VarChar,
                }],
                vec![SortKeySpec {
                    expr: VecExpr::Column {
                        index: 1,
                        name: "o".into(),
                        data_type: DataType::Int64,
                    },
                    asc: true,
                    nulls_first: false,
                }],
                vec![VecWindowFunc {
                    func: WindowFuncKind::RowNumber,
                    args: vec![],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                }],
                factory,
            )
            .unwrap()
        };
        let partition = |fill: char| Value::VarChar(fill.to_string().repeat(32 * 1024));
        let seed: Vec<_> = ['a', 'b']
            .into_iter()
            .flat_map(|fill| (1..=3).map(move |o| (vec![partition(fill), Value::Int64(o)], 1)))
            .collect();
        // Touch both long partitions: one row moves every row number in `a`, one retracts in `b`.
        let delta = [
            (vec![partition('a'), Value::Int64(0)], 1),
            (vec![partition('b'), Value::Int64(2)], -1),
        ];
        for label in ["dbsp_window_prefixes", "dbsp_window_part_prefix"] {
            let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
            let mut op = make_op(&factory);
            let mut reference = make_op(&factory);
            let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
            for op in [&mut op, &mut reference] {
                let (out, retired) = op.apply_prepared(op.prepare_step(&d1, &factory).unwrap());
                drop((out, retired));
            }
            drop(d1);
            let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
            let expected = {
                let (out, _) =
                    reference.apply_prepared(reference.prepare_step(&d2, &factory).unwrap());
                snap_to_multiset(&out)
            };
            assert!(expected.len() >= 8, "{expected:?}");

            let used = factory.memory.used_bytes();
            assert_hard_denial(
                label,
                deny_from_label(label, || op.prepare_step(&d2, &factory)),
            );
            assert_eq!(factory.memory.used_bytes(), used, "{label}");

            let (out, retired) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
            assert_eq!(snap_to_multiset(&out), expected, "{label}");
            drop((out, retired, d2, op, reference));
            assert_eq!(factory.memory.used_bytes(), 0, "{label}");
        }
    }

    /// Refuse every finalize admission boundary of one operator step, once as a single
    /// refusal and once as a hard denial from that point on. A step either produces the
    /// reference delta or fails with its charge released; no attempt changes the operator,
    /// so the final step still matches the reference.
    #[allow(clippy::too_many_arguments)]
    fn sweep_step_admission_boundaries<Op, Step>(
        name: &str,
        factory: &SpineFactory,
        make_op: impl Fn(&SpineFactory) -> Op,
        prepare: impl Fn(&mut Op, &SpineSnapshot, &SpineFactory) -> Result<Step>,
        output: impl Fn(&Step) -> &SpineSnapshot,
        apply: impl Fn(&mut Op, Step) -> SpineSnapshot,
        seed: &ExecBatch,
        delta: &ExecBatch,
    ) -> BTreeMap<&'static str, [usize; 3]> {
        use crate::exec::spill::memory::{
            deny_from_label, record_admission_labels, refuse_nth_admission,
        };

        let mut op = make_op(factory);
        let mut reference = make_op(factory);
        let d1 = batch_to_snap(factory, seed);
        for op in [&mut op, &mut reference] {
            let step = prepare(op, &d1, factory).unwrap();
            drop(apply(op, step));
        }
        drop(d1);
        let d2 = batch_to_snap(factory, delta);
        let (step, labels) = record_admission_labels(|| prepare(&mut reference, &d2, factory));
        let expected = snap_to_multiset(&apply(&mut reference, step.unwrap()));
        assert!(!expected.is_empty(), "{name}");

        let used = factory.memory.used_bytes();
        // Per label: recovered single refusals, refused single refusals, refused denials.
        let mut outcomes: BTreeMap<&'static str, [usize; 3]> = BTreeMap::new();
        let mut first_seen = BTreeMap::new();
        for (nth, label) in labels.iter().enumerate() {
            first_seen.entry(*label).or_insert(nth);
        }
        let mut check = |label: &'static str, result: Result<Step>, slot: Option<usize>| {
            let entry = outcomes.entry(label).or_default();
            match (result, slot) {
                (Ok(step), Some(slot)) => {
                    // Dropping the prepared step leaves the operator unchanged.
                    entry[slot] += 1;
                    assert_eq!(snap_to_multiset(output(&step)), expected, "{name}: {label}");
                }
                (Ok(_), None) => panic!("{name}: {label} admitted after a hard denial"),
                (Err(Error::MemoryLimitExceeded { .. }), Some(_)) => entry[1] += 1,
                (Err(Error::MemoryLimitExceeded { .. }), None) => entry[2] += 1,
                (Err(error), _) => panic!("{name}: {label}: {error}"),
            }
            assert_eq!(factory.memory.used_bytes(), used, "{name}: {label}");
        };
        for (&label, &nth) in &first_seen {
            let (result, fired) = refuse_nth_admission(nth, || prepare(&mut op, &d2, factory));
            assert_eq!(fired, Some(label), "{name}: admission {nth}");
            check(label, result, Some(0));
            let (result, denial) = deny_from_label(label, || prepare(&mut op, &d2, factory));
            assert!(denial.is_some(), "{name}: {label}");
            check(label, result, None);
        }
        let step = prepare(&mut op, &d2, factory).unwrap();
        assert_eq!(snap_to_multiset(&apply(&mut op, step)), expected, "{name}");
        outcomes
    }

    /// A1.3.6: every admission boundary while a DBSP aggregate or window step finalizes,
    /// for 1, 4 and 16 KiB rows.
    #[test]
    fn dbsp_finalize_refusal_at_each_boundary_keeps_operator_state() {
        let agg_in = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, true),
            Field::new("n", ArrowDataType::Int64, true),
        ]));
        let agg_out = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("max_v", ArrowDataType::Utf8View, true),
            Field::new("sum_n", ArrowDataType::Int64, true),
            Field::new("cnt", ArrowDataType::Int64, false),
        ]));
        let column = |index: usize, name: &str, data_type: DataType| VecExpr::Column {
            index,
            name: name.into(),
            data_type,
        };
        let make_agg = |factory: &SpineFactory| {
            SpineGroupByOp::new(
                Arc::clone(&agg_in),
                Arc::clone(&agg_out),
                vec![column(0, "g", DataType::Int64)],
                vec![DataType::Int64],
                vec![
                    VecAggSpec {
                        kind: AggKind::Max,
                        arg: Some(column(1, "v", DataType::VarChar)),
                        distinct: false,
                        output_type: DataType::VarChar,
                    },
                    VecAggSpec {
                        kind: AggKind::Sum,
                        arg: Some(column(2, "n", DataType::Int64)),
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                    VecAggSpec {
                        kind: AggKind::CountStar,
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ],
                factory,
            )
            .unwrap()
        };
        let win_in = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Int64, true),
            Field::new("o", ArrowDataType::Int64, true),
            Field::new("pad", ArrowDataType::Utf8View, true),
        ]));
        let win_out = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Int64, true),
            Field::new("o", ArrowDataType::Int64, true),
            Field::new("pad", ArrowDataType::Utf8View, true),
            Field::new("rn", ArrowDataType::Int64, true),
        ]));
        let make_window = |factory: &SpineFactory| {
            SpineWindowOp::new(
                Arc::clone(&win_in),
                Arc::clone(&win_out),
                vec![column(0, "p", DataType::Int64)],
                vec![SortKeySpec {
                    expr: column(1, "o", DataType::Int64),
                    asc: true,
                    nulls_first: false,
                }],
                vec![VecWindowFunc {
                    func: WindowFuncKind::RowNumber,
                    args: vec![],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                }],
                factory,
            )
            .unwrap()
        };
        for width in [1024, 4 * 1024, 16 * 1024] {
            let pad = |id: i64| Value::VarChar(format!("{id:04}{}", "w".repeat(width - 4)));
            let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
            // Groups 0..4: one gains a new maximum, one loses its maximum, one cancels, and
            // one appears. Signed weights reach the SUM and COUNT accumulators.
            let seed: Vec<_> = (0..4)
                .flat_map(|g| {
                    (0..3).map(move |i| {
                        (
                            vec![Value::Int64(g), pad(g * 10 + i), Value::Int64(i - 1)],
                            1,
                        )
                    })
                })
                .collect();
            let delta = [
                (vec![Value::Int64(0), pad(99), Value::Int64(7)], 1),
                (vec![Value::Int64(1), pad(12), Value::Int64(1)], -1),
                (vec![Value::Int64(2), pad(20), Value::Int64(-1)], -1),
                (vec![Value::Int64(2), pad(21), Value::Int64(0)], -1),
                (vec![Value::Int64(2), pad(22), Value::Int64(1)], -1),
                (vec![Value::Int64(5), pad(50), Value::Int64(-4)], 2),
            ];
            let outcomes = sweep_step_admission_boundaries(
                "aggregate",
                &factory,
                make_agg,
                |op, delta, factory| op.prepare_step(delta, factory),
                PreparedGroupByStep::out_delta,
                |op, step| op.apply_prepared(step).0,
                &make_batch(&agg_in, &seed),
                &make_batch(&agg_in, &delta),
            );
            for label in ["dbsp_agg_state_transition", "dbsp_agg_out_transition"] {
                assert!(outcomes.contains_key(label), "{width}: {outcomes:?}");
            }
            eprintln!("aggregate width={width} {outcomes:?}");

            let seed: Vec<_> = (0..3)
                .flat_map(|p| {
                    (1..=3)
                        .map(move |o| (vec![Value::Int64(p), Value::Int64(o), pad(p * 10 + o)], 1))
                })
                .collect();
            let delta = [
                (vec![Value::Int64(0), Value::Int64(0), pad(0)], 1),
                (vec![Value::Int64(1), Value::Int64(2), pad(12)], -1),
                (vec![Value::Int64(3), Value::Int64(1), pad(31)], 1),
            ];
            let outcomes = sweep_step_admission_boundaries(
                "window",
                &factory,
                make_window,
                |op, delta, factory| op.prepare_step(delta, factory),
                PreparedWindowStep::out_delta,
                |op, step| op.apply_prepared(step).0,
                &make_batch(&win_in, &seed),
                &make_batch(&win_in, &delta),
            );
            for label in ["dbsp_window_prefixes", "dbsp_window_part_prefix"] {
                assert!(outcomes.contains_key(label), "{width}: {outcomes:?}");
            }
            eprintln!("window width={width} {outcomes:?}");
            assert_eq!(factory.memory.used_bytes(), 0);
        }
    }

    #[test]
    fn window_op_partitioned_and_spilled_partition_replay() {
        // Tiny memory budget forces `WindowPartition` to spill an oversized partition and replay!
        let (_dir, factory) = make_factory(1024 * 1024, 32 * 1024);
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Int64, true),
            Field::new("o", ArrowDataType::Int64, true),
            Field::new("pad", ArrowDataType::Utf8View, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("p", ArrowDataType::Int64, true),
            Field::new("o", ArrowDataType::Int64, true),
            Field::new("pad", ArrowDataType::Utf8View, true),
            Field::new("rn", ArrowDataType::Int64, true),
            Field::new("run_sum", ArrowDataType::Int64, true),
        ]));
        let mut op = SpineWindowOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "p".into(),
                data_type: DataType::Int64,
            }],
            vec![SortKeySpec {
                expr: VecExpr::Column {
                    index: 1,
                    name: "o".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            }],
            vec![
                VecWindowFunc {
                    func: WindowFuncKind::RowNumber,
                    args: vec![],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![VecExpr::Column {
                        index: 1,
                        name: "o".into(),
                        data_type: DataType::Int64,
                    }],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                },
            ],
            &factory,
        )
        .unwrap();

        let big_pad = "x".repeat(2048);
        let rows: Vec<(Vec<Value>, i64)> = (1..=400i64)
            .map(|i| {
                (
                    vec![
                        Value::Int64(1),
                        Value::Int64(i),
                        Value::VarChar(big_pad.clone()),
                    ],
                    1,
                )
            })
            .collect();
        let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &rows));
        let s1 = op.prepare_step(&d1, &factory).unwrap();
        let (out1, retired1) = op.apply_prepared(s1);
        drop(retired1);
        drop(d1);
        let m1 = snap_to_multiset(&out1);
        drop(out1);
        assert_eq!(m1.len(), 400);
        // Check last row (o=400): rn=400, run_sum=400*401/2=80200.
        assert_eq!(
            m1[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(400)),
                crate::types::OrdValue(Value::VarChar(big_pad.clone())),
                crate::types::OrdValue(Value::Int64(400)),
                crate::types::OrdValue(Value::Int64(80200)),
            ]],
            1
        );

        // Retract o=1 -> rn shifts down by 1 for all remaining rows, sum shifts down by 1!
        let d2 = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[(
                    vec![
                        Value::Int64(1),
                        Value::Int64(1),
                        Value::VarChar(big_pad.clone()),
                    ],
                    -1,
                )],
            ),
        );
        let s2 = op.prepare_step(&d2, &factory).unwrap();
        let (out2, retired2) = op.apply_prepared(s2);
        drop(retired2);
        drop(d2);
        let mut combined = m1;
        for (k, w) in snap_to_multiset(&out2) {
            *combined.entry(k).or_insert(0) += w;
        }
        drop(out2);
        combined.retain(|_, w| *w != 0);
        assert_eq!(combined.len(), 399);
        assert_eq!(
            combined[&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(400)),
                crate::types::OrdValue(Value::VarChar(big_pad)),
                crate::types::OrdValue(Value::Int64(399)),
                crate::types::OrdValue(Value::Int64(80199)),
            ]],
            1
        );
        drop(op);
        assert_eq!(factory.memory.used_bytes(), 0);
    }

    #[test]
    fn topk_op_handles_offset_limit_and_duplicate_multiplicities() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            true,
        )]));
        let mut op = SpineTopKOp::new(
            Arc::clone(&schema),
            vec![SortKeySpec {
                expr: VecExpr::Column {
                    index: 0,
                    name: "v".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            }],
            2, // limit
            1, // offset
            &factory,
        );

        // Input multiset: {10: 2, 20: 1, 30: 1} -> sorted [10, 10, 20, 30] -> OFFSET 1 LIMIT 2 = [10, 20].
        let d1 = batch_to_snap(
            &factory,
            &make_batch(
                &schema,
                &[
                    (vec![Value::Int64(10)], 2),
                    (vec![Value::Int64(20)], 1),
                    (vec![Value::Int64(30)], 1),
                ],
            ),
        );
        let s1 = op.prepare_step(&d1, &factory).unwrap();
        let (out1, _) = op.apply_prepared(s1);
        assert_eq!(
            snap_to_multiset(&out1),
            BTreeMap::from([
                (vec![crate::types::OrdValue(Value::Int64(10))], 1),
                (vec![crate::types::OrdValue(Value::Int64(20))], 1),
            ])
        );

        // Insert 5 (w=1): sorted [5, 10, 10, 20, 30] -> OFFSET 1 LIMIT 2 = [10, 10] -> delta = +1*(10), -1*(20).
        let d2 = batch_to_snap(
            &factory,
            &make_batch(&schema, &[(vec![Value::Int64(5)], 1)]),
        );
        let s2 = op.prepare_step(&d2, &factory).unwrap();
        let (out2, _) = op.apply_prepared(s2);
        assert_eq!(
            snap_to_multiset(&out2),
            BTreeMap::from([
                (vec![crate::types::OrdValue(Value::Int64(10))], 1),
                (vec![crate::types::OrdValue(Value::Int64(20))], -1),
            ])
        );
    }

    struct MockCatalog {
        tables: HashMap<TableId, TableSchema>,
    }

    impl CircuitCatalog for MockCatalog {
        fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema> {
            self.tables
                .get(&table_id)
                .cloned()
                .ok_or_else(|| Error::TableNotFound(format!("{table_id:?}")))
        }
        fn lookup_view_info(&self, _view_name: &str) -> Option<ViewLookupInfo> {
            None
        }
    }

    #[test]
    fn circuit_initializes_empty_ungrouped_agg_and_transitions_on_insert_delete() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let tid = TableId(1);
        let table_schema = TableSchema {
            table_id: tid,
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("x", DataType::Int64, true)],
        };
        let mut tables = HashMap::new();
        tables.insert(tid, table_schema);
        let catalog = MockCatalog { tables };

        let mut g = PlanGraph::new();
        let c_x = g.mint_col("x", DataType::Int64, true);
        let scan = g.add_node(RelNode::Scan {
            table_id: tid,
            table_name: "t".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c_x)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let c_cnt = g.mint_col("cnt", DataType::Int64, false);
        let c_sum = g.mint_col("s", DataType::Int64, true);
        let agg = g.add_node(RelNode::Aggregate {
            input: scan,
            group_by: vec![],
            aggs: vec![
                (
                    c_cnt,
                    MirAggExpr {
                        kind: AggKind::CountStar,
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ),
                (
                    c_sum,
                    MirAggExpr {
                        kind: AggKind::Sum,
                        arg: Some(MirExpr::Col(c_x)),
                        distinct: false,
                        output_type: DataType::Int64,
                    },
                ),
            ],
        });
        g.root = agg;
        g.output_cols = vec![c_cnt, c_sum];

        let meta = PlanMeta {
            output_schema: g.compute_output_schemas().unwrap(),
            ref_counts: g.compute_ref_counts(),
            unique_keys: vec![vec![]; g.nodes.len()],
            stats: vec![
                crate::sql::ir::PlanStats {
                    est_rows: 1.0,
                    est_row_bytes: 16
                };
                g.nodes.len()
            ],
            dbsp_compat: vec![DbspCompat::Linear, DbspCompat::Stateful],
        };

        let mut circuit =
            lower_plan_graph_to_circuit(&g, &meta, &catalog, ViewRefreshMode::Sync, factory)
                .unwrap();

        circuit
            .bootstrap_from_snapshot(|_, _, _| Ok(()), &HashMap::new())
            .unwrap();
        // Empty table initially has 1 row: (0, NULL)!
        assert_eq!(
            snap_to_multiset(&circuit.snapshot_output()),
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(0)),
                    crate::types::OrdValue(Value::Null),
                ],
                1
            )])
        );

        // Insert x=42 -> (1, 42)
        let t_schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int64,
            true,
        )]));
        let mut td = HashMap::new();
        td.insert(tid, make_batch(&t_schema, &[(vec![Value::Int64(42)], 1)]));
        let step = circuit.prepare_step(&td, &HashMap::new()).unwrap();
        let _ = circuit.apply_prepared(step);
        assert_eq!(
            snap_to_multiset(&circuit.snapshot_output()),
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::Int64(42)),
                ],
                1
            )])
        );

        // Delete x=42 -> back to (0, NULL)!
        td.insert(tid, make_batch(&t_schema, &[(vec![Value::Int64(42)], -1)]));
        let step2 = circuit.prepare_step(&td, &HashMap::new()).unwrap();
        let _ = circuit.apply_prepared(step2);
        assert_eq!(
            snap_to_multiset(&circuit.snapshot_output()),
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(0)),
                    crate::types::OrdValue(Value::Null),
                ],
                1
            )])
        );

        // Verify EXPLAIN DBSP output mentions ColumnarSpine & Refresh mode.
        let explain = circuit.explain_dbsp(ViewRefreshMode::Sync);
        assert!(explain.contains("DbspCircuit (Refresh: Sync"));
        assert!(explain.contains("Aggregate(ungrouped)"));
        assert!(explain.contains("ColumnarSpine"));
    }

    /// `F-013`: stateless evaluation reads payload-only batches, so no scan materializes the
    /// encoded sort keys it never uses.
    #[test]
    fn stateless_snapshot_eval_scans_payload_without_building_keys() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Int64, false),
        ]));
        // More rows than the factory's 64-row scan batch, so keyed scans must slice keys.
        let rows: Vec<(Vec<Value>, i64)> = (0..200)
            .map(|i| (vec![Value::Int64(i), Value::Int64(i * 10)], 1 + i % 3))
            .collect();
        let snap = batch_to_snap(&factory, &make_batch(&schema, &rows));
        let cancelled = AtomicBool::new(false);
        let project = [VecExpr::Column {
            index: 1,
            name: "v".into(),
            data_type: DataType::Int64,
        }];
        let project_schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            false,
        )]));

        // The payload scan the stateless evaluators use slices no keys, while a keyed scan of
        // the same sliced run does (positive control). Output consolidation builds its own keys.
        crate::cdc::codec::reset_scan_output_keys_built();
        let mut payload = snap.scan_all(&cancelled).unwrap();
        let mut scanned = 0;
        while let Some(eb) = payload.next_payload_batch().unwrap() {
            scanned += eb.num_rows();
        }
        drop(payload);
        assert_eq!(scanned, 200);
        assert_eq!(crate::cdc::codec::scan_output_keys_built(), 0);
        let mut keyed = snap.scan_all(&cancelled).unwrap();
        while keyed.next_batch().unwrap().is_some() {}
        drop(keyed);
        assert!(crate::cdc::codec::scan_output_keys_built() > 0);

        let negated = eval_stateless_op_snapshot(
            StatelessStep::Negate,
            &[StreamId(0)],
            &schema,
            std::slice::from_ref(&snap),
            &factory,
            &cancelled,
        )
        .unwrap();
        let projected = eval_stateless_op_snapshot(
            StatelessStep::Project {
                exprs: &project,
                output_types: &[DataType::Int64],
                output_schema: &project_schema,
            },
            &[StreamId(0)],
            &project_schema,
            std::slice::from_ref(&snap),
            &factory,
            &cancelled,
        )
        .unwrap();
        let expected = snap_to_multiset(&snap);
        let negated = snap_to_multiset(&negated);
        assert_eq!(negated.len(), expected.len());
        for (row, w) in &expected {
            assert_eq!(negated.get(row), Some(&-w));
        }
        let projected = snap_to_multiset(&projected);
        assert_eq!(projected.len(), 200);
        assert_eq!(
            projected.values().copied().sum::<i64>(),
            expected.values().sum::<i64>()
        );
    }

    #[test]
    fn linear_selected_projection_preserves_signed_weights() {
        let (_dir, factory) = make_factory(8 << 20, 1 << 20);
        let schema = crate::exec::arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("discard", DataType::VarChar, false),
        ]);
        let output_schema = crate::exec::arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rows: Vec<_> = [0, 3, 1, 4, 2, 5]
            .into_iter()
            .map(|k| {
                (
                    vec![Value::Int64(k), Value::VarChar("p".repeat(150))],
                    k * 2 - 3,
                )
            })
            .collect();
        let table = TableId(42);
        let deltas = HashMap::from([(table, make_batch(&schema, &rows))]);
        let col = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let eval = LinearCircuitEval {
            ops: vec![
                LinearOpSpec::Scan {
                    table_id: table,
                    cols: [DataType::Int64, DataType::VarChar]
                        .into_iter()
                        .enumerate()
                        .map(|(col_idx, data_type)| ScanColSource::User {
                            col_idx,
                            default_val: Value::Null,
                            data_type,
                        })
                        .collect(),
                    output_schema: schema,
                    pushed_filter: Some(
                        VecExpr::Binary {
                            left: Box::new(col.clone()),
                            op: BinaryOp::Lt,
                            right: Box::new(VecExpr::Literal(Value::Int64(3))),
                        }
                        .compile(),
                    ),
                },
                LinearOpSpec::Project {
                    input: StreamId(0),
                    exprs: vec![col],
                    output_types: vec![DataType::Int64],
                    output_schema: output_schema.clone(),
                },
            ],
            root: StreamId(1),
            output_schema,
            spill: factory.spill.clone(),
            target_batch_size: 128,
            target_batch_bytes: 16384,
            optimistic_budget_bytes: 1 << 20,
        };
        for baseline in [true, false] {
            let (out, p) = crate::exec::profile::measure(baseline, || {
                eval.eval_table_deltas(&deltas, &factory.memory).unwrap()
            });
            let LinearEvalOutcome::Output(out) = out else {
                panic!("expected linear output")
            };
            assert_eq!(out.weights_slice().unwrap(), [-3, -1, 1]);
            assert_eq!(
                out.batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
                &[0, 1, 2]
            );
            eprintln!("linear reference={baseline} {p:?}");
            assert_eq!(p.bytes["selected_output"], if baseline { 96 } else { 48 });
            assert_eq!(
                p.bytes.get("view_compact").copied().unwrap_or(0),
                if baseline { 450 } else { 0 }
            );
            drop(out);
            assert_eq!(factory.memory.used_bytes(), 0);
        }
    }

    /// The optimistic linear path reports `NeedsExactFallback` (releasing everything it held)
    /// when a step outgrows its budget, and returns one charged output otherwise.
    #[test]
    fn linear_eval_falls_back_when_step_exceeds_optimistic_budget() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("pad", ArrowDataType::Utf8View, false),
        ]));
        let rows: Vec<(Vec<Value>, i64)> = (0..512)
            .map(|i| (vec![Value::Int64(i), Value::VarChar("p".repeat(200))], 1))
            .collect();
        let delta = make_batch(&schema, &rows);
        let delta = ExecBatch::new(delta.batch.clone());
        let table = TableId(7);
        let deltas = HashMap::from([(table, delta)]);
        let eval = |budget: usize| LinearCircuitEval {
            ops: vec![LinearOpSpec::Scan {
                table_id: table,
                cols: (0..2)
                    .map(|col_idx| ScanColSource::User {
                        col_idx,
                        default_val: Value::Null,
                        data_type: if col_idx == 0 {
                            DataType::Int64
                        } else {
                            DataType::VarChar
                        },
                    })
                    .collect(),
                output_schema: Arc::clone(&schema),
                pushed_filter: None,
            }],
            root: StreamId(0),
            output_schema: Arc::clone(&schema),
            spill: Arc::clone(&factory.spill),
            target_batch_size: 64,
            target_batch_bytes: 16 * 1024,
            optimistic_budget_bytes: budget,
        };
        let memory = Arc::clone(&factory.memory);
        let before = memory.used_bytes();

        let small = eval(8 * 1024).eval_table_deltas(&deltas, &memory).unwrap();
        assert!(
            matches!(small, LinearEvalOutcome::NeedsExactFallback),
            "{small:?}"
        );
        assert_eq!(memory.used_bytes(), before);

        match eval(4 * 1024 * 1024)
            .eval_table_deltas(&deltas, &memory)
            .unwrap()
        {
            LinearEvalOutcome::Output(out) => {
                assert_eq!(out.num_rows(), 512);
                assert!(out.is_charged_or_pinned());
                assert!(memory.used_bytes() > before);
                drop(out);
            }
            other => panic!("expected output, got {other:?}"),
        }
        assert_eq!(memory.used_bytes(), before);
    }

    #[test]
    fn f014_wide_cancelled_join_pair_stages_o1_rows() {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("lv", ArrowDataType::Int64, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("rv", ArrowDataType::Int64, false),
        ]));
        let keys = JoinKeySpec {
            left_exprs: vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            right_exprs: vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            null_safe: vec![false],
            bloom_types: Some(vec![DataType::Int64]),
        };
        let mut op = SpineBilinearJoinOp::new(
            JoinKind::Inner,
            Arc::clone(&left_schema),
            Arc::clone(&right_schema),
            keys,
            Vec::new(),
            &factory,
        )
        .unwrap();

        // Seed right side with weight 10^9 while left is empty (no join output yet).
        let w_right = 1_000_000_000i64;
        let w_left = 100_000_000_000i64; // product = 10^20 > 10 * i64::MAX (~9.22e19)!
        assert!(i128::from(w_left) * i128::from(w_right) > 10 * i128::from(i64::MAX));

        let empty_l = factory.empty_snapshot(Arc::clone(&left_schema));
        let seed_r = batch_to_snap(
            &factory,
            &make_batch(
                &right_schema,
                &[(vec![Value::Int64(1), Value::Int64(10)], w_right)],
            ),
        );
        let s0 = op.prepare_step(&empty_l, &seed_r, &factory).unwrap();
        let (out0, _) = op.apply_prepared(s0);
        assert!(out0.is_physically_empty());

        // Single simultaneous step: ΔL = +10^11 and ΔR = -10^9.
        // Term 1 (ΔL ⋈ R_old) emits +10^20 (> 10 * i64::MAX); Term 2 (L_new ⋈ ΔR) emits -10^20.
        // Both cancel in `DeltaConsolidator` in O(1) staged rows (< 16), never expanding `|w| / i64::MAX`.
        let d_left = batch_to_snap(
            &factory,
            &make_batch(
                &left_schema,
                &[(vec![Value::Int64(1), Value::Int64(7)], w_left)],
            ),
        );
        let d_right = batch_to_snap(
            &factory,
            &make_batch(
                &right_schema,
                &[(vec![Value::Int64(1), Value::Int64(10)], -w_right)],
            ),
        );
        // A wide, non-cancelling candidate rejected by the predicate has
        // no observable i64 weight and must not raise an overflow.
        let filtered = SpineBilinearJoinOp::new(
            JoinKind::Inner,
            left_schema.clone(),
            right_schema.clone(),
            JoinKeySpec::empty(),
            vec![VecExpr::Literal(Value::Bool(false))],
            &factory,
        )
        .unwrap();
        let step = filtered.prepare_step(&d_left, &seed_r, &factory).unwrap();
        assert!(step.out_delta().is_physically_empty());
        factory.reset_consolidator_staged_rows();
        let s1 = op.prepare_step(&d_left, &d_right, &factory).unwrap();
        let staged_rows = factory.consolidator_staged_rows();
        let (out1, _) = op.apply_prepared(s1);
        assert!(
            out1.is_physically_empty(),
            "cancelling wide join product must produce empty output delta"
        );
        assert!(
            staged_rows < 16,
            "expected O(1) intermediate rows (< 16) for cancelled >10*i64::MAX join product, got {staged_rows}"
        );

        // Also verify wide + narrow cancellation leaving a small non-zero survivor (`+7`),
        // and verify uncancelled wide product returns an overflow error cleanly.
        let mut cons = factory.create_temp_consolidator(Arc::clone(&left_schema));
        let wide_rb =
            rows_to_record_batch(&left_schema, &[vec![Value::Int64(9), Value::Int64(99)]]).unwrap();
        let huge = 20 * i128::from(i64::MAX);
        cons.push_wide_weighted_batch(wide_rb.clone(), &[huge])
            .unwrap();
        cons.push_wide_weighted_batch(wide_rb.clone(), &[-huge])
            .unwrap();
        cons.push_batch(&make_batch(
            &left_schema,
            &[(vec![Value::Int64(9), Value::Int64(99)], 7)],
        ))
        .unwrap();
        assert!(cons.staged_rows_written() < 16);
        let snap = cons.finish().unwrap();
        assert_eq!(
            snap_to_multiset(&snap),
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(9)),
                    crate::types::OrdValue(Value::Int64(99)),
                ],
                7
            )])
        );

        let mut cons_overflow = factory.create_temp_consolidator(Arc::clone(&left_schema));
        cons_overflow
            .push_wide_weighted_batch(wide_rb, &[huge])
            .unwrap();
        assert!(cons_overflow.finish().is_err());
    }

    #[test]
    fn f022_hot_prefix_minmax_and_joins_decode_o1_blocks() {
        // ---- Part A: Hot-group MIN/MAX after 5,000 cancellations ----
        {
            let (_dir, factory) = make_factory(8 * 1024 * 1024, 32 * 1024);
            let in_schema = Arc::new(Schema::new(vec![
                Field::new("g", ArrowDataType::Int64, false),
                Field::new("v", ArrowDataType::Utf8View, true),
            ]));
            let out_schema = Arc::new(Schema::new(vec![
                Field::new("g", ArrowDataType::Int64, false),
                Field::new("min_v", ArrowDataType::Utf8View, true),
                Field::new("max_v", ArrowDataType::Utf8View, true),
            ]));
            let mut op = SpineGroupByOp::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "g".into(),
                    data_type: DataType::Int64,
                }],
                vec![DataType::Int64],
                vec![
                    VecAggSpec {
                        kind: AggKind::Min,
                        arg: Some(VecExpr::Column {
                            index: 1,
                            name: "v".into(),
                            data_type: DataType::VarChar,
                        }),
                        distinct: false,
                        output_type: DataType::VarChar,
                    },
                    VecAggSpec {
                        kind: AggKind::Max,
                        arg: Some(VecExpr::Column {
                            index: 1,
                            name: "v".into(),
                            data_type: DataType::VarChar,
                        }),
                        distinct: false,
                        output_type: DataType::VarChar,
                    },
                ],
                &factory,
            )
            .unwrap();

            let pad = "P".repeat(120);
            let fmt_val = |i: usize| format!("k{i:06}_{pad}");

            // Insert 5,000 rows (1..=5000) + two survivors (5001, 5002) and flush to disk across
            // many blocks so unaccelerated scans would decode dozens of blocks.
            let mut seed_rows = Vec::with_capacity(5002);
            for i in 1..=5002usize {
                seed_rows.push((vec![Value::Int64(1), Value::VarChar(fmt_val(i))], 1i64));
            }
            let d_seed = batch_to_snap(&factory, &make_batch(&in_schema, &seed_rows));
            let s_seed = op.prepare_step(&d_seed, &factory).unwrap();
            let _ = op.apply_prepared(s_seed);
            op.flush_to_disk(false).unwrap();
            drop(d_seed);

            // Cancel all 5,000 leading keys (1..=5000). This triggers proactive tombstone compaction
            // on the MIN extremum spine so subsequent probes see zero dead tombstone prefix.
            let cancel_rows: Vec<(Vec<Value>, i64)> = (1..=5000usize)
                .map(|i| (vec![Value::Int64(1), Value::VarChar(fmt_val(i))], -1i64))
                .collect();
            let d_cancel = batch_to_snap(&factory, &make_batch(&in_schema, &cancel_rows));
            let s_cancel = op.prepare_step(&d_cancel, &factory).unwrap();
            let (out_cancel, _) = op.apply_prepared(s_cancel);
            drop(d_cancel);
            // Verify MIN advanced to 5001 and MAX stayed 5002.
            let cancel_map = snap_to_multiset(&out_cancel);
            assert_eq!(
                cancel_map.get(&vec![
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::VarChar(fmt_val(5001))),
                    crate::types::OrdValue(Value::VarChar(fmt_val(5002))),
                ]),
                Some(&1)
            );

            // Step A1: Non-winning update (`5001 < 5001_mid < 5002`) hits cached extremum -> O(1) blocks!
            let mid_val = format!("k005001_z_{pad}");
            let d_mid = batch_to_snap(
                &factory,
                &make_batch(
                    &in_schema,
                    &[(vec![Value::Int64(1), Value::VarChar(mid_val)], 1)],
                ),
            );
            let before_cached = factory.spill.blocks_decoded();
            let s_mid = op.prepare_step(&d_mid, &factory).unwrap();
            let decoded_cached = factory.spill.blocks_decoded() - before_cached;
            let (out_mid, _) = op.apply_prepared(s_mid);
            assert!(out_mid.is_physically_empty());
            assert!(
                decoded_cached <= 4,
                "cached MIN/MAX update decoded {decoded_cached} blocks (expected O(1) <= 4)"
            );

            // Step A2: Retract the current minimum (`5001`) -> must probe in O(1) blocks because
            // the 5,000 tombstones were purged!
            let d_retract_min = batch_to_snap(
                &factory,
                &make_batch(
                    &in_schema,
                    &[(vec![Value::Int64(1), Value::VarChar(fmt_val(5001))], -1)],
                ),
            );
            let before_retract = factory.spill.blocks_decoded();
            let s_ret = op.prepare_step(&d_retract_min, &factory).unwrap();
            let decoded_retract = factory.spill.blocks_decoded() - before_retract;
            let (out_ret, _) = op.apply_prepared(s_ret);
            let ret_map = snap_to_multiset(&out_ret);
            assert_eq!(
                ret_map.get(&vec![
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::VarChar(format!("k005001_z_{pad}"))),
                    crate::types::OrdValue(Value::VarChar(fmt_val(5002))),
                ]),
                Some(&1)
            );
            assert!(
                decoded_retract <= 6,
                "post-tombstone MIN retraction decoded {decoded_retract} blocks (expected O(1) <= 6)"
            );
        }

        // ---- Part B: Residual-free Semi / Anti / Left join on a 10,000-row right prefix ----
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("lid", ArrowDataType::Int64, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("rid", ArrowDataType::Int64, false),
            Field::new("rpad", ArrowDataType::Utf8View, false),
        ]));
        let make_join_keys = || JoinKeySpec {
            left_exprs: vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            right_exprs: vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            null_safe: vec![false],
            bloom_types: Some(vec![DataType::Int64]),
        };
        let rpad = "R".repeat(128);
        let right_10k_rows: Vec<(Vec<Value>, i64)> = (0..10_000i64)
            .map(|i| {
                (
                    vec![
                        Value::Int64(1),
                        Value::Int64(i),
                        Value::VarChar(rpad.clone()),
                    ],
                    1i64,
                )
            })
            .collect();
        let right_10k_batch = make_batch(&right_schema, &right_10k_rows);

        // B1 & B2: Semi and Anti joins on 10,000-row hot right prefix.
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            let (_dir, factory) = make_factory(16 * 1024 * 1024, 32 * 1024);
            let mut op = SpineSemiJoinOp::new(
                kind,
                Arc::clone(&left_schema),
                Arc::clone(&right_schema),
                make_join_keys(),
                Vec::new(),
                &factory,
            )
            .unwrap();

            let d_l0 = batch_to_snap(
                &factory,
                &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(1)], 1)]),
            );
            let d_r0 = batch_to_snap(&factory, &right_10k_batch);
            let s0 = op.prepare_step(&d_l0, &d_r0, &factory).unwrap();
            let _ = op.apply_prepared(s0);
            op.flush_to_disk(false).unwrap();
            let (_, r_stats, rc_stats) = op.stats();
            assert!(
                r_stats.total_disk_bytes > 1_000_000,
                "expected >1 MiB multi-block right spine for {kind:?}"
            );
            assert!(rc_stats.is_some());
            drop((d_l0, d_r0));

            // Touch 1 left row AND 1 right row under the 10,000-row hot prefix `k = 1`.
            let d_l1 = batch_to_snap(
                &factory,
                &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(2)], 1)]),
            );
            let d_r1 = batch_to_snap(
                &factory,
                &make_batch(
                    &right_schema,
                    &[(
                        vec![
                            Value::Int64(1),
                            Value::Int64(99_999),
                            Value::VarChar(rpad.clone()),
                        ],
                        1,
                    )],
                ),
            );
            let before = factory.spill.blocks_decoded();
            let s1 = op.prepare_step(&d_l1, &d_r1, &factory).unwrap();
            let decoded = factory.spill.blocks_decoded() - before;
            let (out1, _) = op.apply_prepared(s1);
            let out_map = snap_to_multiset(&out1);
            if kind == JoinKind::Semi {
                assert_eq!(
                    out_map,
                    BTreeMap::from([(
                        vec![
                            crate::types::OrdValue(Value::Int64(1)),
                            crate::types::OrdValue(Value::Int64(2)),
                        ],
                        1
                    )])
                );
            } else {
                assert!(out_map.is_empty());
            }
            assert!(
                decoded <= 8,
                "{kind:?} hot-prefix probe decoded {decoded} blocks on 10k-row right prefix (expected O(1) <= 8)"
            );
        }

        // B3: Residual-free Left join on 10,000-row hot right prefix (right-side delta).
        {
            let (_dir, factory) = make_factory(16 * 1024 * 1024, 32 * 1024);
            let mut op = SpineOuterJoinOp::new(
                Arc::clone(&left_schema),
                Arc::clone(&right_schema),
                make_join_keys(),
                Vec::new(),
                &factory,
            );

            let d_l0 = batch_to_snap(
                &factory,
                &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(1)], 1)]),
            );
            let d_r0 = batch_to_snap(&factory, &right_10k_batch);
            let s0 = op.prepare_step(&d_l0, &d_r0, &factory).unwrap();
            let _ = op.apply_prepared(s0);
            op.flush_to_disk(false).unwrap();
            drop((d_l0, d_r0));

            let empty_l = factory.empty_snapshot(Arc::clone(&left_schema));
            let d_r1 = batch_to_snap(
                &factory,
                &make_batch(
                    &right_schema,
                    &[(
                        vec![
                            Value::Int64(1),
                            Value::Int64(99_999),
                            Value::VarChar(rpad.clone()),
                        ],
                        1,
                    )],
                ),
            );
            let before = factory.spill.blocks_decoded();
            let s1 = op.prepare_step(&empty_l, &d_r1, &factory).unwrap();
            let decoded = factory.spill.blocks_decoded() - before;
            let (out1, _) = op.apply_prepared(s1);
            assert_eq!(
                snap_to_multiset(&out1),
                BTreeMap::from([(
                    vec![
                        crate::types::OrdValue(Value::Int64(1)),
                        crate::types::OrdValue(Value::Int64(1)),
                        crate::types::OrdValue(Value::Int64(1)),
                        crate::types::OrdValue(Value::Int64(99_999)),
                        crate::types::OrdValue(Value::VarChar(rpad)),
                    ],
                    1
                )])
            );
            assert!(
                decoded <= 8,
                "Left join hot-prefix right delta decoded {decoded} blocks on 10k-row right prefix (expected O(1) <= 8)"
            );
        }
    }
}
