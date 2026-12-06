//! Reusable immutable vectorized pipeline DAG blueprint (`PipelinePlan`) lowered from
//! `PlanGraph`, plus per-execution runtime compilation, `EXPLAIN` formatting, and streaming/batch entrypoints.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::agg::{DistinctSink, HashAggregateSink, VecAggSpec};
use crate::exec::pipeline::join::{
    HashJoinBuildSink, HashJoinProbeOp, HashJoinState, IndexNestedLoopJoinOp,
    NestedLoopJoinBuildSink, NestedLoopJoinProbeOp, NestedLoopJoinState,
};
use crate::exec::pipeline::scan::{
    ConcatSource, EmptySource, IndexScanSource, PaxMorselSource, ValuesSource, ViewScanSource,
    eval_usize_limit,
};
use crate::exec::pipeline::scheduler::{
    Pipeline, PipelineBatchIter, StageStepperState, execute_pipeline, execute_pipelines,
};
use crate::exec::pipeline::sort::{SortKeySpec, SortSink, TopKSink};
use crate::exec::pipeline::spool::{
    CteSpoolSink, FilterOp, LimitOffsetOp, NegateOp, ProjectOp, ResultBuffer, ResultSink,
    SpoolBuffer, SpoolSource,
};
use crate::exec::pipeline::window::{VecWindowFunc, WindowSink};
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, BoxedSource, ExecContext, PipelineSource, VectorizedOp,
};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::JoinKind;
use crate::sql::expr::BoundExpr;
use crate::sql::planner::RowIdBounds;
use crate::types::{DataType, IndexId, TableId};

/// Reusable immutable vectorized push-pipeline DAG stored in `PreparedStatement`.
///
/// Every execution instantiates fresh runtime buffers/hash tables so a prepared statement
/// can be executed repeatedly with different parameter bindings.
#[derive(Debug, Clone)]
pub struct PipelinePlan {
    pub num_spools: usize,
    pub num_hash_joins: usize,
    pub num_nljs: usize,
    /// Upstream pipeline stages in topological order. Required stages run before `final_stage`.
    pub stages: Vec<PipelineStageDesc>,
    /// Final streaming stage (`source -> ops*`).
    pub final_stage: StreamingStageDesc,
    /// Output Arrow schema of `final_stage`.
    pub output_schema: SchemaRef,
}

#[derive(Debug, Clone)]
pub struct PipelineStageDesc {
    pub name: String,
    pub stage: StreamingStageDesc,
    pub sink: SinkDesc,
}

#[derive(Debug, Clone)]
pub struct StreamingStageDesc {
    pub source: SourceDesc,
    pub ops: Vec<OpDesc>,
}

impl StreamingStageDesc {
    pub fn from_source(source: SourceDesc) -> Self {
        Self {
            source,
            ops: Vec::new(),
        }
    }

    pub fn is_selective(&self) -> bool {
        if self.ops.iter().any(|op| {
            matches!(
                op,
                OpDesc::Filter { .. }
                    | OpDesc::LimitOffset { limit: Some(_), .. }
                    | OpDesc::IndexNestedLoopJoin { .. }
                    | OpDesc::HashJoinProbe { .. }
            )
        }) {
            return true;
        }
        match &self.source {
            SourceDesc::Empty | SourceDesc::Values { .. } | SourceDesc::IndexScan { .. } => true,
            SourceDesc::PaxScan {
                row_id_bounds,
                filters,
                limit_hint,
                ..
            } => {
                !filters.is_empty()
                    || row_id_bounds.lower.is_some()
                    || row_id_bounds.upper.is_some()
                    || limit_hint.is_some()
            }
            SourceDesc::ViewScan { filter, .. } => filter.is_some(),
            SourceDesc::Spool { .. } => false,
            SourceDesc::Concat { branches } => {
                branches.iter().all(StreamingStageDesc::is_selective)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum SourceDesc {
    Empty,
    Values {
        rows: Vec<Vec<BoundExpr>>,
        output_schema: SchemaRef,
    },
    Spool {
        spool_id: usize,
        ordered: bool,
    },
    PaxScan {
        table_id: TableId,
        table_name: String,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        batch_col_types: Vec<DataType>,
        row_id_bounds: RowIdBounds,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
    },
    IndexScan {
        table_id: TableId,
        table_name: String,
        index_id: IndexId,
        index_name: String,
        is_unique: bool,
        key_col_types: Vec<DataType>,
        eq_prefix: Vec<BoundExpr>,
        range_lower: Option<(BoundExpr, bool)>,
        range_upper: Option<(BoundExpr, bool)>,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        output_schema: SchemaRef,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
    },
    ViewScan {
        view_name: String,
        registration_id: u64,
        width: usize,
        output_schema: SchemaRef,
        filter: Option<VecExpr>,
    },
    Concat {
        branches: Vec<StreamingStageDesc>,
    },
}

#[derive(Debug, Clone)]
pub enum OpDesc {
    Filter {
        predicate: VecExpr,
    },
    Project {
        exprs: Vec<VecExpr>,
        output_schema: SchemaRef,
        output_types: Vec<DataType>,
    },
    Negate,
    LimitOffset {
        limit: Option<BoundExpr>,
        offset: Option<BoundExpr>,
    },
    HashJoinProbe {
        join_id: usize,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    },
    NestedLoopJoinProbe {
        nlj_id: usize,
        kind: JoinKind,
        on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    },
    IndexNestedLoopJoin {
        kind: JoinKind,
        right_table_id: TableId,
        right_table_name: String,
        right_index_id: IndexId,
        right_index_name: String,
        key_col_types: Vec<DataType>,
        probe_exprs: Vec<VecExpr>,
        right_projection: Vec<usize>,
        right_include_row_id: bool,
        right_include_weight: bool,
        right_compact_schema: SchemaRef,
        right_widen_exprs: Vec<VecExpr>,
        right_output_types: Vec<DataType>,
        right_schema: SchemaRef,
        right_filters: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    },
}

impl OpDesc {
    /// Whether this streaming operator preserves input row order when executed sequentially.
    pub fn preserves_order(&self) -> bool {
        matches!(
            self,
            OpDesc::Filter { .. }
                | OpDesc::Project { .. }
                | OpDesc::Negate
                | OpDesc::LimitOffset { .. }
        )
    }
}

#[derive(Debug, Clone)]
pub enum SinkDesc {
    CteSpool {
        spool_id: usize,
    },
    HashJoinBuild {
        join_id: usize,
        right_schema: SchemaRef,
        right_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
    },
    NestedLoopJoinBuild {
        nlj_id: usize,
        right_schema: SchemaRef,
    },
    HashAggregate {
        spool_id: usize,
        group_by: Vec<VecExpr>,
        group_types: Vec<DataType>,
        aggs: Vec<VecAggSpec>,
        output_schema: SchemaRef,
    },
    Distinct {
        spool_id: usize,
        schema: SchemaRef,
    },
    Sort {
        spool_id: usize,
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
    },
    TopK {
        spool_id: usize,
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: BoundExpr,
        offset: Option<BoundExpr>,
    },
    Window {
        spool_id: usize,
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        partition_by: Vec<VecExpr>,
        order_by: Vec<SortKeySpec>,
        funcs: Vec<VecWindowFunc>,
    },
}

// =========================================================================
// StageAsSource Adapter (Streams a sub-stage inside ConcatSource zero-copy)
// =========================================================================

struct StageAsSource {
    source: BoxedSource,
    ops: Vec<BoxedOp>,
}

impl PipelineSource for StageAsSource {
    type LocalState = StageStepperState;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        StageStepperState::init_eager(self.source.0.as_ref(), &self.ops, ctx)
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        // The enclosing `run_worker` or `PipelineBatchIter` accounts for `pipelines_executed`
        // and `batches_processed` on batches emitted by `ConcatSource`.
        local.next_batch(self.source.0.as_ref(), &self.ops, ctx, false)
    }
}

// =========================================================================
// Runtime Compilation & Execution
// =========================================================================

struct RequiredProducers {
    spools: Vec<bool>,
    hash_joins: Vec<bool>,
    nljs: Vec<bool>,
}

impl RequiredProducers {
    fn new(plan: &PipelinePlan) -> Self {
        Self {
            spools: vec![false; plan.num_spools],
            hash_joins: vec![false; plan.num_hash_joins],
            nljs: vec![false; plan.num_nljs],
        }
    }

    fn contains(&self, sink: &SinkDesc) -> bool {
        match sink {
            SinkDesc::CteSpool { spool_id }
            | SinkDesc::HashAggregate { spool_id, .. }
            | SinkDesc::Distinct { spool_id, .. }
            | SinkDesc::Sort { spool_id, .. }
            | SinkDesc::TopK { spool_id, .. }
            | SinkDesc::Window { spool_id, .. } => self.spools[*spool_id],
            SinkDesc::HashJoinBuild { join_id, .. } => self.hash_joins[*join_id],
            SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => self.nljs[*nlj_id],
        }
    }
}

fn eval_offset(offset: Option<&BoundExpr>, ctx: &ExecContext<'_>) -> Result<usize> {
    Ok(offset
        .map(|expr| eval_usize_limit(expr, ctx.params, "OFFSET"))
        .transpose()?
        .unwrap_or(0))
}

fn empty_input(limit: LimitOffsetOp) -> (BoxedSource, Vec<BoxedOp>) {
    (BoxedSource::new(EmptySource), vec![BoxedOp::new(limit)])
}

struct RuntimeState {
    spools: Vec<Arc<SpoolBuffer>>,
    hash_joins: Vec<Option<Arc<HashJoinState>>>,
    nljs: Vec<Option<Arc<NestedLoopJoinState>>>,
}

impl RuntimeState {
    fn new(plan: &PipelinePlan) -> Self {
        let spools = (0..plan.num_spools)
            .map(|_| Arc::new(SpoolBuffer::new()))
            .collect();
        let mut hash_joins: Vec<Option<Arc<HashJoinState>>> = vec![None; plan.num_hash_joins];
        let mut nljs: Vec<Option<Arc<NestedLoopJoinState>>> = vec![None; plan.num_nljs];

        for st in &plan.stages {
            match &st.sink {
                SinkDesc::HashJoinBuild {
                    join_id,
                    right_schema,
                    right_keys,
                    null_safe,
                } => {
                    hash_joins[*join_id] = Some(Arc::new(HashJoinState::new(
                        Arc::clone(right_schema),
                        right_keys.clone(),
                        null_safe.clone(),
                    )));
                }
                SinkDesc::NestedLoopJoinBuild {
                    nlj_id,
                    right_schema,
                } => {
                    nljs[*nlj_id] =
                        Some(Arc::new(NestedLoopJoinState::new(Arc::clone(right_schema))));
                }
                _ => {}
            }
        }
        Self {
            spools,
            hash_joins,
            nljs,
        }
    }

    fn build_stage(
        &self,
        desc: &StreamingStageDesc,
        ctx: &ExecContext<'_>,
        required: &mut RequiredProducers,
    ) -> Result<(BoxedSource, Vec<BoxedOp>)> {
        // Check bounds from downstream to upstream. A zero limit still validates its own
        // offset, but nothing before that operator can contribute to the result.
        let mut limits = Vec::new();
        for op in desc.ops.iter().rev() {
            if let OpDesc::LimitOffset { limit, offset } = op {
                let limit = limit
                    .as_ref()
                    .map(|expr| eval_usize_limit(expr, ctx.params, "LIMIT"))
                    .transpose()?;
                let op = LimitOffsetOp::new(limit, eval_offset(offset.as_ref(), ctx)?);
                if !op.requires_input() {
                    return Ok(empty_input(op));
                }
                limits.push(op);
            }
        }

        for op in &desc.ops {
            match op {
                OpDesc::HashJoinProbe { join_id, .. } => required.hash_joins[*join_id] = true,
                OpDesc::NestedLoopJoinProbe { nlj_id, .. } => required.nljs[*nlj_id] = true,
                _ => {}
            }
        }
        let source = self.build_source(&desc.source, ctx, required)?;
        let ops = self.build_ops(&desc.ops, limits);
        Ok((source, ops))
    }

    fn build_source(
        &self,
        desc: &SourceDesc,
        ctx: &ExecContext<'_>,
        required: &mut RequiredProducers,
    ) -> Result<BoxedSource> {
        Ok(match desc {
            SourceDesc::Empty => BoxedSource::new(EmptySource),
            SourceDesc::Values {
                rows,
                output_schema,
            } => BoxedSource::new(ValuesSource::new(rows.clone(), Arc::clone(output_schema))),
            SourceDesc::Spool { spool_id, ordered } => {
                required.spools[*spool_id] = true;
                let buf = Arc::clone(&self.spools[*spool_id]);
                if *ordered {
                    BoxedSource::new(SpoolSource::new_ordered(buf))
                } else {
                    BoxedSource::new(SpoolSource::new(buf))
                }
            }
            SourceDesc::PaxScan {
                table_id,
                projection,
                include_row_id,
                include_weight,
                batch_col_types,
                row_id_bounds,
                filters,
                limit_hint,
                ..
            } => BoxedSource::new(PaxMorselSource::new(
                *table_id,
                projection.clone(),
                *include_row_id,
                *include_weight,
                batch_col_types,
                row_id_bounds,
                filters,
                limit_hint.as_ref(),
                ctx,
            )?),
            SourceDesc::IndexScan {
                table_id,
                index_id,
                output_schema,
                key_col_types,
                eq_prefix,
                range_lower,
                range_upper,
                projection,
                include_row_id,
                include_weight,
                filters,
                limit_hint,
                ..
            } => BoxedSource::new(IndexScanSource::new(
                *table_id,
                *index_id,
                Arc::clone(output_schema),
                key_col_types,
                eq_prefix,
                range_lower.as_ref(),
                range_upper.as_ref(),
                projection.clone(),
                *include_row_id,
                *include_weight,
                filters,
                limit_hint.as_ref(),
                ctx.params,
            )?),
            SourceDesc::ViewScan {
                view_name,
                registration_id,
                width,
                output_schema,
                filter,
            } => BoxedSource::new(ViewScanSource::new(
                view_name.clone(),
                *registration_id,
                *width,
                Arc::clone(output_schema),
                filter.clone(),
            )),
            SourceDesc::Concat { branches } => {
                let mut sources = Vec::with_capacity(branches.len());
                for br in branches {
                    let (source, ops) = self.build_stage(br, ctx, required)?;
                    if ops.is_empty() {
                        sources.push(source);
                    } else {
                        sources.push(BoxedSource::new(StageAsSource { source, ops }));
                    }
                }
                BoxedSource::new(ConcatSource::new(sources))
            }
        })
    }

    fn build_ops(&self, descs: &[OpDesc], mut limits: Vec<LimitOffsetOp>) -> Vec<BoxedOp> {
        let mut ops: Vec<BoxedOp> = Vec::with_capacity(descs.len());
        for d in descs {
            let op: BoxedOp = match d {
                OpDesc::Filter { predicate } => BoxedOp::new(FilterOp::new(predicate.clone())),
                OpDesc::Project {
                    exprs,
                    output_schema,
                    output_types,
                } => BoxedOp::new(ProjectOp::new(
                    exprs.clone(),
                    Arc::clone(output_schema),
                    output_types.clone(),
                )),
                OpDesc::Negate => BoxedOp::new(NegateOp),
                OpDesc::LimitOffset { .. } => {
                    BoxedOp::new(limits.pop().expect("resolved LIMIT/OFFSET operator"))
                }
                OpDesc::HashJoinProbe {
                    join_id,
                    kind,
                    left_keys,
                    null_safe,
                    residual_on,
                    combined_schema,
                    output_schema,
                } => BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(self.hash_joins[*join_id].as_ref().unwrap()),
                    *kind,
                    left_keys.clone(),
                    null_safe.clone(),
                    residual_on.clone(),
                    Arc::clone(combined_schema),
                    Arc::clone(output_schema),
                )),
                OpDesc::NestedLoopJoinProbe {
                    nlj_id,
                    kind,
                    on,
                    combined_schema,
                    output_schema,
                } => BoxedOp::new(NestedLoopJoinProbeOp::new(
                    Arc::clone(self.nljs[*nlj_id].as_ref().unwrap()),
                    *kind,
                    on.clone(),
                    Arc::clone(combined_schema),
                    Arc::clone(output_schema),
                )),
                OpDesc::IndexNestedLoopJoin {
                    kind,
                    right_table_id,
                    right_index_id,
                    key_col_types,
                    probe_exprs,
                    right_projection,
                    right_include_row_id,
                    right_include_weight,
                    right_compact_schema,
                    right_widen_exprs,
                    right_output_types,
                    right_schema,
                    right_filters,
                    residual_on,
                    combined_schema,
                    output_schema,
                    ..
                } => BoxedOp::new(IndexNestedLoopJoinOp::new(
                    *kind,
                    *right_table_id,
                    *right_index_id,
                    key_col_types.clone(),
                    probe_exprs.clone(),
                    right_projection.clone(),
                    *right_include_row_id,
                    *right_include_weight,
                    Arc::clone(right_compact_schema),
                    right_widen_exprs.clone(),
                    right_output_types.clone(),
                    Arc::clone(right_schema),
                    right_filters.clone(),
                    residual_on.clone(),
                    Arc::clone(combined_schema),
                    Arc::clone(output_schema),
                )),
            };
            ops.push(op);
        }
        ops
    }

    fn build_sink(
        &self,
        desc: &SinkDesc,
        ctx: &ExecContext<'_>,
    ) -> Result<(BoxedSink, Option<LimitOffsetOp>)> {
        let sink = match desc {
            SinkDesc::CteSpool { spool_id } => {
                BoxedSink::new(CteSpoolSink::new(Arc::clone(&self.spools[*spool_id])))
            }
            SinkDesc::HashJoinBuild { join_id, .. } => BoxedSink::new(HashJoinBuildSink::new(
                Arc::clone(self.hash_joins[*join_id].as_ref().unwrap()),
            )),
            SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => BoxedSink::new(
                NestedLoopJoinBuildSink::new(Arc::clone(self.nljs[*nlj_id].as_ref().unwrap())),
            ),
            SinkDesc::HashAggregate {
                spool_id,
                group_by,
                group_types,
                aggs,
                output_schema,
            } => BoxedSink::new(HashAggregateSink::new(
                group_by.clone(),
                group_types.clone(),
                aggs.clone(),
                Arc::clone(output_schema),
                Arc::clone(&self.spools[*spool_id]),
            )),
            SinkDesc::Distinct { spool_id, schema } => BoxedSink::new(DistinctSink::new(
                Arc::clone(schema),
                Arc::clone(&self.spools[*spool_id]),
            )),
            SinkDesc::Sort {
                spool_id,
                schema,
                order_by,
            } => BoxedSink::new(SortSink::new(
                Arc::clone(schema),
                order_by.clone(),
                Arc::clone(&self.spools[*spool_id]),
            )),
            SinkDesc::TopK {
                spool_id,
                schema,
                order_by,
                limit,
                offset,
            } => {
                let lim = eval_usize_limit(limit, ctx.params, "LIMIT")?;
                let off = eval_offset(offset.as_ref(), ctx)?;
                let sink = BoxedSink::new(TopKSink::new(
                    Arc::clone(schema),
                    order_by.clone(),
                    lim,
                    off,
                    Arc::clone(&self.spools[*spool_id]),
                ));
                return Ok((sink, (lim == 0).then(|| LimitOffsetOp::new(Some(lim), off))));
            }
            SinkDesc::Window {
                spool_id,
                input_schema,
                output_schema,
                partition_by,
                order_by,
                funcs,
            } => BoxedSink::new(WindowSink::new(
                Arc::clone(input_schema),
                Arc::clone(output_schema),
                partition_by.clone(),
                order_by.clone(),
                funcs.clone(),
                Arc::clone(&self.spools[*spool_id]),
            )),
        };
        Ok((sink, None))
    }

    fn prepare_final_stage(
        &self,
        plan: &PipelinePlan,
        ctx: &ExecContext<'_>,
    ) -> Result<(BoxedSource, Vec<BoxedOp>)> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut required = RequiredProducers::new(plan);
        let final_stage = self.build_stage(&plan.final_stage, ctx, &mut required)?;
        let mut pipelines = Vec::new();

        // A live consumer marks its producer. Walking backwards ensures all consumers of
        // a shared producer have been considered before deciding whether to build it.
        for st in plan.stages.iter().rev() {
            if !required.contains(&st.sink) {
                continue;
            }
            let (sink, zero_limit) = self.build_sink(&st.sink, ctx)?;
            let (source, ops) = match zero_limit {
                Some(limit) => empty_input(limit),
                None => self.build_stage(&st.stage, ctx, &mut required)?,
            };
            pipelines.push(Pipeline::new(st.name.clone(), source, ops, sink));
        }
        pipelines.reverse();
        execute_pipelines(&pipelines, ctx)?;
        Ok(final_stage)
    }
}

/// Execute `plan` completely (upstream breakers + final parallel/single-thread pipeline)
/// and collect all resulting `ExecBatch`es.
pub fn execute_pipeline_plan(plan: &PipelinePlan, ctx: &ExecContext<'_>) -> Result<Vec<ExecBatch>> {
    let rt = RuntimeState::new(plan);
    let (source, ops) = rt.prepare_final_stage(plan, ctx)?;
    let out_buf = Arc::new(ResultBuffer::new());
    let final_pipe = Pipeline::new(
        "final",
        source,
        ops,
        BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    );
    execute_pipeline(&final_pipe, ctx)?;
    Ok(out_buf.take_batches())
}

/// Execute required upstream breaker pipelines of `plan` and return a lazy [`PipelineBatchIter`]
/// over `plan.final_stage` (backing `SqlSession::execute_stream`).
pub fn open_pipeline_plan_stream(
    plan: &PipelinePlan,
    ctx: &ExecContext<'_>,
) -> Result<PipelineBatchIter> {
    let rt = RuntimeState::new(plan);
    let (source, ops) = rt.prepare_final_stage(plan, ctx)?;
    Ok(PipelineBatchIter::new(source, ops))
}

// =========================================================================
// EXPLAIN Formatting
// =========================================================================

impl PipelinePlan {
    pub fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        for (i, st) in self.stages.iter().enumerate() {
            let _ = writeln!(out, "{pad}Pipeline #{i} [{}]:", st.name);
            st.stage.fmt_explain(out, indent + 1);
            out.push('\n');
            st.sink.fmt_explain(out, indent + 1);
            out.push('\n');
        }
        if !self.stages.is_empty() {
            let _ = writeln!(out, "{pad}FinalPipeline:");
            self.final_stage.fmt_explain(out, indent + 1);
        } else {
            self.final_stage.fmt_explain(out, indent);
        }
    }
}

impl StreamingStageDesc {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        self.source.fmt_explain(out, indent);
        for op in &self.ops {
            out.push('\n');
            let _ = write!(out, "{pad}-> ");
            op.fmt_explain(out);
        }
    }
}

impl SourceDesc {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            SourceDesc::Empty => {
                let _ = write!(out, "{pad}Empty");
            }
            SourceDesc::Values { rows, .. } => {
                let _ = write!(out, "{pad}Values [rows={}]", rows.len());
            }
            SourceDesc::Spool { spool_id, .. } => {
                let _ = write!(out, "{pad}SpoolSource [spool=#{spool_id}]");
            }
            SourceDesc::PaxScan {
                table_name,
                projection,
                include_row_id,
                filters,
                limit_hint,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PaxMorselSource [table={table_name}, projection={projection:?}, row_id={include_row_id}"
                );
                if !filters.is_empty() {
                    let fs: Vec<String> = filters.iter().map(ToString::to_string).collect();
                    let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
                }
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                out.push(']');
            }
            SourceDesc::IndexScan {
                table_name,
                index_name,
                is_unique,
                eq_prefix,
                range_lower,
                range_upper,
                projection,
                limit_hint,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}IndexScan [table={table_name}, index={index_name}, unique={is_unique}, eq_prefix={}, range=({},{})",
                    eq_prefix.len(),
                    range_lower.is_some(),
                    range_upper.is_some(),
                );
                let _ = write!(out, ", projection={projection:?}");
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                out.push(']');
            }
            SourceDesc::ViewScan {
                view_name, filter, ..
            } => {
                let _ = write!(out, "{pad}MaterializedViewScan [view={view_name}");
                if let Some(f) = filter {
                    let _ = write!(out, ", filter={f}");
                }
                out.push(']');
            }
            SourceDesc::Concat { branches } => {
                let _ = writeln!(out, "{pad}ConcatSource [branches={}]", branches.len());
                for (i, br) in branches.iter().enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    br.fmt_explain(out, indent + 1);
                }
            }
        }
    }
}

impl OpDesc {
    fn fmt_explain(&self, out: &mut String) {
        match self {
            OpDesc::Filter { predicate } => {
                let _ = write!(out, "Filter [predicate={predicate}]");
            }
            OpDesc::Project { exprs, .. } => {
                let _ = write!(out, "Project [cols={}]", exprs.len());
            }
            OpDesc::Negate => {
                let _ = write!(out, "Negate");
            }
            OpDesc::LimitOffset { limit, offset } => {
                let _ = write!(out, "LimitOffset [limit={limit:?}, offset={offset:?}]");
            }
            OpDesc::HashJoinProbe {
                join_id,
                kind,
                left_keys,
                ..
            } => {
                let ks: Vec<String> = left_keys.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "HashJoin [#{join_id}, {kind:?}, probe_keys=[{}]]",
                    ks.join(", ")
                );
            }
            OpDesc::NestedLoopJoinProbe {
                nlj_id, kind, on, ..
            } => {
                let _ = write!(out, "NestedLoopJoin [#{nlj_id}, {kind:?}, on={on:?}]");
            }
            OpDesc::IndexNestedLoopJoin {
                kind,
                right_table_name,
                right_index_name,
                probe_exprs,
                ..
            } => {
                let ps: Vec<String> = probe_exprs.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "IndexNestedLoopJoin [{kind:?}, table={right_table_name}, index={right_index_name}, probes=[{}]]",
                    ps.join(", ")
                );
            }
        }
    }
}

impl SinkDesc {
    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            SinkDesc::CteSpool { spool_id } => {
                let _ = write!(out, "{pad}=> CteSpoolSink [spool=#{spool_id}]");
            }
            SinkDesc::HashJoinBuild {
                join_id,
                right_keys,
                ..
            } => {
                let ks: Vec<String> = right_keys.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "{pad}=> HashJoinBuildSink [#{join_id}, build_keys=[{}]]",
                    ks.join(", ")
                );
            }
            SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => {
                let _ = write!(out, "{pad}=> NestedLoopJoinBuildSink [#{nlj_id}]");
            }
            SinkDesc::HashAggregate {
                spool_id,
                group_by,
                aggs,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}=> HashAggregate [spool=#{spool_id}, groups={}, aggs={}]",
                    group_by.len(),
                    aggs.len()
                );
            }
            SinkDesc::Distinct { spool_id, .. } => {
                let _ = write!(out, "{pad}=> Distinct [spool=#{spool_id}]");
            }
            SinkDesc::Sort {
                spool_id, order_by, ..
            } => {
                let _ = write!(
                    out,
                    "{pad}=> Sort [spool=#{spool_id}, keys={}]",
                    order_by.len()
                );
            }
            SinkDesc::TopK {
                spool_id,
                order_by,
                limit,
                offset,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}=> TopK [spool=#{spool_id}, keys={}, limit={limit}, offset={offset:?}]",
                    order_by.len()
                );
            }
            SinkDesc::Window {
                spool_id,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}=> Window [spool=#{spool_id}, partition={}, order={}, funcs={}]",
                    partition_by.len(),
                    order_by.len(),
                    funcs.len()
                );
            }
        }
    }
}
