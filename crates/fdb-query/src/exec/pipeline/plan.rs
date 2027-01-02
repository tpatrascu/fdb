//! Reusable immutable vectorized pipeline DAG blueprint (`PipelinePlan`) lowered from
//! `PlanGraph`, plus per-execution runtime compilation, `EXPLAIN` formatting, and streaming/batch entrypoints.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;

use super::recursive_group::ThinGroup;
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::agg::{DistinctSink, HashAggregateSink, VecAggSpec};
use crate::exec::pipeline::join::sip;
use crate::exec::pipeline::join::{
    HashJoinBuildSink, HashJoinProbeOp, HashJoinState, NestedLoopJoinBuildSink,
    NestedLoopJoinProbeOp, NestedLoopJoinState, TemporalJoinBuildSink, TemporalJoinMode,
    TemporalJoinProbeOp, TemporalJoinState,
};
use crate::exec::pipeline::multiway_join::{MultiwayJoinDesc, MultiwayJoinSource};
use crate::exec::pipeline::recursive::{
    RecursiveGroupDriverDesc, SchemaAlignOp, StepExternalSpool, StepVariantDesc,
    execute_recursive_group_stage,
};
use crate::exec::pipeline::scan::RowIdBounds;
use crate::exec::pipeline::scan::{
    ConcatSource, EmptySource, SpineScanSource, ValuesSource, eval_usize_limit,
};
use crate::exec::pipeline::scheduler::{
    Pipeline, PipelineBatchIter, QueueGrant, StageStepperState, execute_pipeline,
};
use crate::exec::pipeline::sort::{SortKeySpec, SortSink, TopKSink};
use crate::exec::pipeline::spool::{
    CteSpoolSink, FilterOp, LimitOffsetOp, NegateOp, ProjectOp, ResultBuffer, ResultSink,
    RowResultSink, SpoolBuffer, SpoolSource, spool_schema_workspace_bytes,
};
use crate::exec::pipeline::table_func::{TableFuncOp, TableFuncSource};
use crate::exec::pipeline::window::{VecWindowFunc, WindowSink};
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, BoxedSource, EntryBudget, ExecContext, IndexJoin, IndexScan, PipelineSink,
    PipelineSource, TableScan, VectorizedOp,
};
use crate::exec::spill::MemoryReservation;
use crate::exec::telemetry::{AnalyzeTelemetry, RecursiveTelemetry, StageKey, StageTelemetry};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::{JoinKind, TableFuncKind};
use crate::sql::expr::{BoundExpr, eval_expr};
use crate::sql::index_keys::{IndexKeys, IndexOrder, IndexPart};
use crate::sql::opt::access_path::AccessCost;
use crate::sql::opt::physical::cost::JoinCost;
use crate::sql::types::format_value;
use crate::types::{DataType, IndexId, TableId, Value};

/// Reusable immutable vectorized push-pipeline DAG stored in `PreparedStatement`.
///
/// Every execution instantiates fresh runtime buffers/hash tables so a prepared statement
/// can be executed repeatedly with different parameter bindings.
#[derive(Debug, Clone)]
pub struct PipelinePlan {
    pub num_spools: usize,
    pub num_hash_joins: usize,
    pub num_nljs: usize,
    pub num_temporal_joins: usize,
    /// Upstream pipeline stages in topological order. Required stages run before `final_stage`.
    pub stages: Vec<PipelineStageDesc>,
    /// Final streaming stage (`source -> ops*`).
    pub final_stage: StreamingStageDesc,
    /// Output Arrow schema of `final_stage`.
    pub output_schema: SchemaRef,
    /// When `true`, every pipeline of this plan executes on a single worker so that output
    /// row order is exactly source (morsel / `RowId`) order. Required by plans whose row
    /// order is semantically load-bearing: the DML scan plans (`RETURNING` order) and the
    /// `INSERT INTO ... SELECT` source query (`RowId` assignment order).
    pub serial: bool,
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
}

#[derive(Debug, Clone)]
pub enum SourceDesc {
    Empty,
    Values {
        rows: Vec<Vec<BoundExpr>>,
        output_schema: SchemaRef,
    },
    TableFunc {
        kind: TableFuncKind,
        args: Vec<BoundExpr>,
        func_output_types: Vec<DataType>,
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
        batch_col_types: Vec<DataType>,
        row_id_bounds: RowIdBounds,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
        /// Index that was usable but costs more than this scan.
        rejected_index: Option<(String, AccessCost)>,
    },
    IndexScan {
        table_id: TableId,
        table_name: String,
        index_id: IndexId,
        index_name: String,
        is_unique: bool,
        keys: IndexKeys<BoundExpr>,
        also: Vec<IndexPart<BoundExpr>>,
        order: IndexOrder,
        projection: Vec<usize>,
        include_row_id: bool,
        output_schema: SchemaRef,
        filters: Vec<BoundExpr>,
        limit_hint: Option<BoundExpr>,
        /// Cost comparison that chose the index. `None` when the fixed ranking chose it.
        cost: Option<AccessCost>,
        /// PAX alternative for a costed parameterized range. Both paths apply
        /// the complete filter list using the same projected column slots.
        range_scan: Option<Box<(Vec<DataType>, RowIdBounds)>>,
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
    /// Worst-case optimal join of spooled inputs (ENG-8).
    MultiwayJoin(Box<MultiwayJoinDesc>),
}

/// Target index backing an [`OpDesc::KeyedStateLookupJoin`] inside a recursive step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursiveLookupTarget {
    /// Mode I (`USING KEY`) unique-key state store.
    KeyedState,
    /// Mode F semi-naive `R_old` multi-row index at `index_slot`.
    MemberOld { index_slot: usize },
    /// Mode F semi-naive `R_new = R_old ⊔ Δ` multi-row index at `index_slot`.
    MemberNew { index_slot: usize },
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
    TableFunc {
        kind: TableFuncKind,
        args: Vec<VecExpr>,
        func_output_types: Vec<DataType>,
        output_schema: SchemaRef,
    },
    Negate,
    LimitOffset {
        limit: Option<BoundExpr>,
        offset: Option<BoundExpr>,
    },
    KeyedStateLookupJoin {
        target: RecursiveLookupTarget,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
        residual_on: Option<VecExpr>,
        right_schema: SchemaRef,
        projection: Vec<usize>,
        filters: Vec<(Vec<usize>, VecExpr)>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    },
    HashJoinProbe {
        join_id: usize,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
        /// For `EXPLAIN`.
        cost: Option<JoinCost>,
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
        right_compact_schema: SchemaRef,
        right_widen_exprs: Vec<VecExpr>,
        right_output_types: Vec<DataType>,
        right_schema: SchemaRef,
        right_filters: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
        /// For `EXPLAIN`.
        cost: Option<JoinCost>,
    },
    TemporalJoinProbe {
        temporal_id: usize,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        left_ts: VecExpr,
        deferred_eq: Vec<(VecExpr, VecExpr, bool)>,
        residual_on: Option<VecExpr>,
        mode: TemporalJoinMode,
        output_schema: SchemaRef,
        serial: bool,
    },
}

impl StreamingStageDesc {
    /// Whether this stage's source tree (including `Concat` branches) reads a base table,
    /// index, or view rather than only spools and constants.
    pub(crate) fn reads_base_table(&self) -> bool {
        match &self.source {
            SourceDesc::PaxScan { .. }
            | SourceDesc::IndexScan { .. }
            | SourceDesc::ViewScan { .. } => true,
            SourceDesc::Concat { branches } => branches.iter().any(Self::reads_base_table),
            SourceDesc::Empty
            | SourceDesc::Values { .. }
            | SourceDesc::TableFunc { .. }
            | SourceDesc::Spool { .. }
            | SourceDesc::MultiwayJoin(_) => false,
        }
    }

    /// Whether this stage consumes no spool or join producer, so it computes the same rows
    /// in every template that contains it.
    pub(crate) fn is_self_contained(&self) -> bool {
        let c = StageConsumes::of(self);
        !c.reads_state
            && c.multi_row_slots.is_empty()
            && c.spools.is_empty()
            && c.hash_joins.is_empty()
            && c.nljs.is_empty()
            && c.temporal_joins.is_empty()
    }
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

/// What a [`SinkDesc::TopK`] knows about an input that reads an index in order (PL-6). The input is an
/// index scan with filters, projections and lookups, all of which keep the order.
#[derive(Debug, Clone)]
pub struct FirstRowsDesc {
    /// So many of the first sort keys are already in order.
    pub sorted: usize,
    /// Entries of the index for each row of the result.
    pub per_row: f64,
    /// Entries that are equal in the sorted keys.
    pub group: f64,
    /// If the scan needs more entries, `instead` returns the input and the scan is forgotten.
    pub budget: f64,
    pub instead: PipelinePlan,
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
    TemporalJoinBuild {
        temporal_id: usize,
        right_schema: SchemaRef,
        right_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
        bloom_types: Option<Vec<DataType>>,
        right_ts: VecExpr,
        mode: TemporalJoinMode,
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
        /// The input comes in the order of an index.
        first_rows: Option<Box<FirstRowsDesc>>,
    },
    Window {
        spool_id: usize,
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        partition_by: Vec<VecExpr>,
        order_by: Vec<SortKeySpec>,
        funcs: Vec<VecWindowFunc>,
        /// Nobody needs more rows than these of each partition.
        most: Option<BoundExpr>,
    },
    RecursiveGroup(Box<RecursiveGroupDriverDesc>),
}

// =========================================================================
// Plan Validation
// =========================================================================

/// Producer ids consumed by one streaming stage: spools it reads and joins it probes.
#[derive(Default)]
struct StageConsumes {
    reads_state: bool,
    multi_row_slots: Vec<usize>,
    spools: Vec<usize>,
    hash_joins: Vec<usize>,
    nljs: Vec<usize>,
    temporal_joins: Vec<usize>,
}

impl StageConsumes {
    /// Collect every producer read or probed by `desc`, recursing into `SourceDesc::Concat`
    /// branches (nested stages consume producers of the enclosing plan as well).
    fn of(desc: &StreamingStageDesc) -> Self {
        let mut out = Self::default();
        out.push_stage(desc);
        out
    }

    fn push_stage(&mut self, desc: &StreamingStageDesc) {
        for op in &desc.ops {
            match op {
                OpDesc::KeyedStateLookupJoin { target, .. } => {
                    self.reads_state = true;
                    if let RecursiveLookupTarget::MemberOld { index_slot }
                    | RecursiveLookupTarget::MemberNew { index_slot } = *target
                    {
                        self.multi_row_slots.push(index_slot);
                    }
                }
                OpDesc::HashJoinProbe { join_id, .. } => self.hash_joins.push(*join_id),
                OpDesc::NestedLoopJoinProbe { nlj_id, .. } => self.nljs.push(*nlj_id),
                OpDesc::TemporalJoinProbe { temporal_id, .. } => {
                    self.temporal_joins.push(*temporal_id);
                }
                OpDesc::Filter { .. }
                | OpDesc::Project { .. }
                | OpDesc::TableFunc { .. }
                | OpDesc::Negate
                | OpDesc::LimitOffset { .. }
                | OpDesc::IndexNestedLoopJoin { .. } => {}
            }
        }
        match &desc.source {
            SourceDesc::Spool { spool_id, .. } => self.spools.push(*spool_id),
            SourceDesc::MultiwayJoin(mw) => {
                self.spools.extend(mw.inputs.iter().map(|i| i.spool_id));
            }
            SourceDesc::Concat { branches } => {
                for br in branches {
                    self.push_stage(br);
                }
            }
            SourceDesc::Empty
            | SourceDesc::Values { .. }
            | SourceDesc::TableFunc { .. }
            | SourceDesc::PaxScan { .. }
            | SourceDesc::IndexScan { .. }
            | SourceDesc::ViewScan { .. } => {}
        }
    }
}

/// Index of the stage producing each spool / hash join / nested-loop join of a plan,
/// `None` while no stage has been found writing it.
struct ProducerWriters {
    spools: Vec<Option<usize>>,
    hash_joins: Vec<Option<usize>>,
    nljs: Vec<Option<usize>>,
    temporal_joins: Vec<Option<usize>>,
}

impl PipelinePlan {
    /// Check the producer-id invariants that runtime compilation relies on, returning
    /// [`Error::SqlPlan`] naming the offending id and stage for the first violation.
    ///
    /// [`RuntimeState`] sizes its spool / hash-join / nested-loop-join vectors from
    /// `num_spools` / `num_hash_joins` / `num_nljs` and then indexes them directly by the ids
    /// embedded in descriptors, unwrapping each join's build state, so a malformed plan would
    /// panic inside a user query. Every plan is therefore validated once at construction and
    /// execution may assume:
    ///
    /// * every id in a source, operator, or sink descriptor is in range for its declared
    ///   count;
    /// * every spool is written by exactly one stage sink, and every hash / nested-loop join
    ///   is built by exactly one stage sink (any number of readers is fine);
    /// * every producer consumed by `stages[i]` is produced by a stage with index `< i`, so
    ///   sequential stage execution always fills a producer before it is read. `final_stage`
    ///   runs after all stages, so it may consume anything.
    pub fn validate(&self) -> Result<()> {
        self.validate_with_external_spools(0)
    }

    /// Validate a plan where spools `0..external_spools` are pre-populated read-only inputs
    /// injected by an enclosing driver (e.g., frontier and captured spools of `RecursiveGroup`).
    pub fn validate_with_external_spools(&self, external_spools: usize) -> Result<()> {
        if external_spools > self.num_spools {
            return Err(Error::SqlPlan(format!(
                "PipelinePlan external_spools ({external_spools}) exceeds num_spools ({})",
                self.num_spools
            )));
        }
        let writers = self.collect_writers(external_spools)?;
        for (i, st) in self.stages.iter().enumerate() {
            let label = format!("stage #{i} '{}'", st.name);
            Self::check_consumes(&st.stage, &label, Some(i), external_spools, &writers)?;
            if let SinkDesc::RecursiveGroup(desc) = &st.sink {
                if desc.members.is_empty() {
                    return Err(Error::SqlPlan(format!(
                        "PipelinePlan {label} RecursiveGroup has no members"
                    )));
                }
                for (m_idx, m) in desc.members.iter().enumerate() {
                    for (a_idx, anchor) in m.anchor_stages.iter().enumerate() {
                        let a_label = format!("{label} member #{m_idx} anchor #{a_idx}");
                        Self::check_consumes(anchor, &a_label, Some(i), external_spools, &writers)?;
                    }
                }
                for &cap_spool in &desc.captured_outer_spools {
                    let Some(writer) = writers.spools.get(cap_spool) else {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan {label} captures spool #{cap_spool} but the plan declares only {} of them",
                            writers.spools.len()
                        )));
                    };
                    if cap_spool >= external_spools {
                        let Some(writer) = *writer else {
                            return Err(Error::SqlPlan(format!(
                                "PipelinePlan {label} captures spool #{cap_spool} written by no stage"
                            )));
                        };
                        if writer >= i {
                            return Err(Error::SqlPlan(format!(
                                "PipelinePlan {label} captures spool #{cap_spool} written by stage #{writer}, which does not run before it"
                            )));
                        }
                    }
                }
                for (slot, spec) in desc.multi_row_indexes.iter().enumerate() {
                    if spec.member_idx >= desc.members.len() {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan {label} multi-row index #{slot} references member #{}, but group has {} members",
                            spec.member_idx,
                            desc.members.len()
                        )));
                    }
                }
                // An adaptive variant's index-probing twin is checked like any variant and
                // must compute the same member's step.
                let variants = desc.variants.iter().enumerate().flat_map(|(v_idx, v)| {
                    let twin = v.adaptive.as_deref().map(|a| (v_idx, &a.inlj));
                    std::iter::once((v_idx, v)).chain(twin)
                });
                for (v_idx, v) in variants {
                    if let Some(a) = &v.adaptive
                        && (a.inlj.target_member_idx != v.target_member_idx
                            || a.inlj.adaptive.is_some())
                    {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan {label} variant #{v_idx} has a malformed index-probing twin"
                        )));
                    }
                    if v.target_member_idx >= desc.members.len() {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan {label} variant #{v_idx} targets member #{}, but group has {} members",
                            v.target_member_idx,
                            desc.members.len()
                        )));
                    }
                    for &ext in &v.external_spools {
                        match ext {
                            StepExternalSpool::MemberDelta(m)
                            | StepExternalSpool::MemberOldScan(m)
                            | StepExternalSpool::MemberNewScan(m)
                                if m >= desc.members.len() =>
                            {
                                return Err(Error::SqlPlan(format!(
                                    "PipelinePlan {label} variant #{v_idx} references member #{m} out of bounds"
                                )));
                            }
                            StepExternalSpool::CapturedOuter(c)
                                if c >= desc.captured_outer_spools.len() =>
                            {
                                return Err(Error::SqlPlan(format!(
                                    "PipelinePlan {label} variant #{v_idx} references captured spool #{c} out of bounds"
                                )));
                            }
                            _ => {}
                        }
                    }
                    v.step_plan
                        .validate_with_external_spools(v.external_spools.len())?;
                    let check_slots = |stage: &StreamingStageDesc| -> Result<()> {
                        let consumes = StageConsumes::of(stage);
                        for slot in consumes.multi_row_slots {
                            if slot >= desc.multi_row_indexes.len() {
                                return Err(Error::SqlPlan(format!(
                                    "PipelinePlan {label} variant #{v_idx} probes multi-row index #{slot} out of bounds ({})",
                                    desc.multi_row_indexes.len()
                                )));
                            }
                        }
                        Ok(())
                    };
                    for vst in &v.step_plan.stages {
                        check_slots(&vst.stage)?;
                    }
                    check_slots(&v.step_plan.final_stage)?;
                }
            }
        }
        Self::check_consumes(
            &self.final_stage,
            "final stage",
            None,
            external_spools,
            &writers,
        )?;
        for (id, slot) in writers.spools.iter().enumerate().skip(external_spools) {
            if slot.is_none() {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan declares spool #{id} but it is written by no stage"
                )));
            }
        }
        for (what, past, slots) in [
            ("hash join", "built", &writers.hash_joins),
            ("nested-loop join", "built", &writers.nljs),
            ("temporal join", "built", &writers.temporal_joins),
        ] {
            if let Some(id) = slots.iter().position(Option::is_none) {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan declares {what} #{id} but it is {past} by no stage"
                )));
            }
        }
        Ok(())
    }

    /// Map each producer to the single stage sink writing it, rejecting out-of-range,
    /// external-spool writes, and duplicated ids.
    fn collect_writers(&self, external_spools: usize) -> Result<ProducerWriters> {
        let mut writers = ProducerWriters {
            spools: vec![None; self.num_spools],
            hash_joins: vec![None; self.num_hash_joins],
            nljs: vec![None; self.num_nljs],
            temporal_joins: vec![None; self.num_temporal_joins],
        };
        for (i, st) in self.stages.iter().enumerate() {
            if let SinkDesc::RecursiveGroup(desc) = &st.sink {
                let declared = writers.spools.len();
                for m in &desc.members {
                    let id = m.output_spool_id;
                    if id < external_spools {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan stage #{i} '{}' writes read-only external spool #{id}",
                            st.name
                        )));
                    }
                    let Some(slot) = writers.spools.get_mut(id) else {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan stage #{i} '{}' writes spool #{id} but the plan declares \
                             only {declared} of them",
                            st.name
                        )));
                    };
                    if let Some(prev) = *slot {
                        return Err(Error::SqlPlan(format!(
                            "PipelinePlan stage #{i} '{}' writes spool #{id} already written by \
                             stage #{prev}",
                            st.name
                        )));
                    }
                    *slot = Some(i);
                }
                continue;
            }
            let (is_spool, what, verb, past, id, slots) = match &st.sink {
                SinkDesc::CteSpool { spool_id }
                | SinkDesc::HashAggregate { spool_id, .. }
                | SinkDesc::Distinct { spool_id, .. }
                | SinkDesc::Sort { spool_id, .. }
                | SinkDesc::TopK { spool_id, .. }
                | SinkDesc::Window { spool_id, .. } => (
                    true,
                    "spool",
                    "writes",
                    "written",
                    *spool_id,
                    &mut writers.spools,
                ),
                SinkDesc::RecursiveGroup(_) => unreachable!(),
                SinkDesc::HashJoinBuild { join_id, .. } => (
                    false,
                    "hash join",
                    "builds",
                    "built",
                    *join_id,
                    &mut writers.hash_joins,
                ),
                SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => (
                    false,
                    "nested-loop join",
                    "builds",
                    "built",
                    *nlj_id,
                    &mut writers.nljs,
                ),
                SinkDesc::TemporalJoinBuild { temporal_id, .. } => (
                    false,
                    "temporal join",
                    "builds",
                    "built",
                    *temporal_id,
                    &mut writers.temporal_joins,
                ),
            };
            if is_spool && id < external_spools {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan stage #{i} '{}' writes read-only external spool #{id}",
                    st.name
                )));
            }
            let declared = slots.len();
            let Some(slot) = slots.get_mut(id) else {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan stage #{i} '{}' {verb} {what} #{id} but the plan declares \
                     only {declared} of them",
                    st.name
                )));
            };
            if let Some(prev) = *slot {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan stage #{i} '{}' {verb} {what} #{id} already {past} by \
                     stage #{prev}",
                    st.name
                )));
            }
            *slot = Some(i);
        }
        Ok(writers)
    }

    /// Check that every producer consumed by `stage` exists and is produced earlier.
    ///
    /// `stage_index` is the stage's own index in `self.stages`, or `None` for `final_stage`,
    /// which runs last and may therefore consume any producer.
    fn check_consumes(
        stage: &StreamingStageDesc,
        label: &str,
        stage_index: Option<usize>,
        external_spools: usize,
        writers: &ProducerWriters,
    ) -> Result<()> {
        let consumes = StageConsumes::of(stage);
        for &id in &consumes.spools {
            let Some(writer) = writers.spools.get(id) else {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan {label} reads spool #{id} but the plan declares only {} of them",
                    writers.spools.len()
                )));
            };
            if id < external_spools {
                continue;
            }
            let Some(writer) = *writer else {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan {label} reads spool #{id} written by no stage"
                )));
            };
            if let Some(i) = stage_index
                && writer >= i
            {
                return Err(Error::SqlPlan(format!(
                    "PipelinePlan {label} reads spool #{id} written by stage #{writer}, \
                     which does not run before it"
                )));
            }
        }
        for (what, verb, past, ids, slots) in [
            (
                "hash join",
                "probes",
                "built",
                &consumes.hash_joins,
                &writers.hash_joins,
            ),
            (
                "nested-loop join",
                "probes",
                "built",
                &consumes.nljs,
                &writers.nljs,
            ),
            (
                "temporal join",
                "probes",
                "built",
                &consumes.temporal_joins,
                &writers.temporal_joins,
            ),
        ] {
            for &id in ids {
                let Some(writer) = slots.get(id) else {
                    return Err(Error::SqlPlan(format!(
                        "PipelinePlan {label} {verb} {what} #{id} but the plan declares only \
                         {} of them",
                        slots.len()
                    )));
                };
                let Some(writer) = *writer else {
                    return Err(Error::SqlPlan(format!(
                        "PipelinePlan {label} {verb} {what} #{id} {past} by no stage"
                    )));
                };
                if let Some(i) = stage_index
                    && writer >= i
                {
                    return Err(Error::SqlPlan(format!(
                        "PipelinePlan {label} {verb} {what} #{id} {past} by stage #{writer}, \
                         which does not run before it"
                    )));
                }
            }
        }
        Ok(())
    }
}

// =========================================================================
// StageAsSource Adapter (Streams a sub-stage inside ConcatSource zero-copy)
// =========================================================================

struct StageAsSource {
    source: BoxedSource,
    ops: Vec<BoxedOp>,
    grant: Option<QueueGrant>,
}

impl PipelineSource for StageAsSource {
    type LocalState = StageStepperState;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(
            StageStepperState::init_eager(self.source.0.as_ref(), &self.ops, ctx)?
                .with_grant(self.grant.clone()),
        )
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

    /// The inner source's parallelism, but only when every operator of the wrapped branch is
    /// parallel-safe.
    ///
    /// Each worker builds its own `StageStepperState` in [`Self::init_local`], so
    /// parallel-safe operators see an independent per-worker state and behave exactly as in
    /// a top-level pipeline. An order-sensitive operator (a serial `LimitOffsetOp`, say)
    /// would instead see only this worker's share of the branch and produce a per-worker
    /// result, so one such operator pins the branch -- and through
    /// `ConcatSource::max_parallelism`, the whole concatenation -- to a single worker.
    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        if self.ops.iter().all(|op| op.0.supports_parallel_dyn()) {
            self.source.0.max_parallelism_dyn(ctx).max(1)
        } else {
            1
        }
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        let first = local.flush_op_idx().unwrap_or(0);
        local.is_exhausted(Some(&self.source), &self.ops[first..])
    }
}

// =========================================================================
// Runtime Compilation & Execution
// =========================================================================

/// The final source can be built before its join is finalized. Look up the
/// published grant at pull time, on the actual worker (including lazy streams).
struct ProbeSource {
    source: BoxedSource,
    join: Arc<HashJoinState>,
}

impl PipelineSource for ProbeSource {
    type LocalState = super::LocalStateBox;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.join
            .with_probe_credit(|| self.source.0.init_local_dyn(ctx))
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        self.join
            .with_probe_credit(|| self.source.0.next_batch_dyn(local, ctx))
    }

    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        self.source.0.max_parallelism_dyn(ctx)
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        self.source.0.is_exhausted_dyn(local)
    }
}

#[derive(Default, Clone)]
struct ProbeBudget {
    spools: Vec<usize>,
    /// Some pull reads a table, index or view rather than a spool.
    other_sources: bool,
    work: usize,
}

struct RequiredProducers {
    reusable: Vec<bool>,
    spools: Vec<bool>,
    hash_joins: Vec<usize>,
    hash_join_fallbacks: Vec<bool>,
    hash_join_preserve_unmatched: Vec<bool>,
    probes: Vec<ProbeBudget>,
    nljs: Vec<bool>,
    temporal_joins: Vec<bool>,
}

impl RequiredProducers {
    fn new(plan: &PipelinePlan) -> Self {
        Self {
            reusable: vec![false; plan.num_hash_joins],
            spools: vec![false; plan.num_spools],
            hash_joins: vec![0; plan.num_hash_joins],
            hash_join_fallbacks: vec![false; plan.num_hash_joins],
            hash_join_preserve_unmatched: vec![false; plan.num_hash_joins],
            probes: vec![ProbeBudget::default(); plan.num_hash_joins],
            nljs: vec![false; plan.num_nljs],
            temporal_joins: vec![false; plan.num_temporal_joins],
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
            SinkDesc::RecursiveGroup(desc) => {
                desc.members.iter().any(|m| self.spools[m.output_spool_id])
            }
            SinkDesc::HashJoinBuild { join_id, .. } => self.hash_joins[*join_id] > 0,
            SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => self.nljs[*nlj_id],
            SinkDesc::TemporalJoinBuild { temporal_id, .. } => self.temporal_joins[*temporal_id],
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

/// Outcome of resolving a streaming stage's `LIMIT`/`OFFSET` parameters.
enum StageLimits {
    /// Every operator resolved to a non-zero limit, so the stage consumes its source.
    /// Carries the resolved operators in reverse (upstream-last) order, as popped by
    /// [`RuntimeState::build_ops`].
    Consuming(Vec<LimitOffsetOp>),
    /// An operator resolved to `LIMIT 0`, so the stage consumes nothing: its entire input
    /// is replaced by [`empty_input`] with the carried operator.
    ZeroLimit(LimitOffsetOp),
}

/// Resolve the `LIMIT`/`OFFSET` parameters of a [`SinkDesc::TopK`] stage sink.
///
/// Shared by [`RuntimeState::build_sink`] and the requirement-marking walk in
/// [`RuntimeState::prepare_final_stage`]: a resolved `limit == 0` means the stage consumes
/// no input, so nothing upstream of it may be marked required.
fn eval_topk_bounds(
    limit: &BoundExpr,
    offset: Option<&BoundExpr>,
    ctx: &ExecContext<'_>,
) -> Result<(usize, usize)> {
    Ok((
        eval_usize_limit(limit, ctx.params, "LIMIT")?,
        eval_offset(offset, ctx)?,
    ))
}

/// How many rows of each partition `most` allows, if that is a number. At least one.
fn eval_most_rows(most: &BoundExpr, params: &[Value]) -> Option<usize> {
    match eval_expr(most, &[], params).ok()? {
        Value::Int32(most) => Some(most.max(1) as usize),
        Value::Int64(most) => usize::try_from(most.max(1)).ok(),
        Value::UInt64(most) => usize::try_from(most.max(1)).ok(),
        _ => None,
    }
}

/// Overflow workspace for the output queue of a stage ending in `ops`, which start at its first
/// join. Covers every schema from there on, since a projection may follow the join.
fn queue_overflow_bytes(ops: &[OpDesc], ctx: &ExecContext<'_>) -> usize {
    let limit = ctx.memory_manager().limit_bytes();
    ops.iter()
        .filter_map(|op| match op {
            OpDesc::KeyedStateLookupJoin { output_schema, .. }
            | OpDesc::HashJoinProbe { output_schema, .. }
            | OpDesc::NestedLoopJoinProbe { output_schema, .. }
            | OpDesc::IndexNestedLoopJoin { output_schema, .. }
            | OpDesc::TemporalJoinProbe { output_schema, .. }
            | OpDesc::TableFunc { output_schema, .. }
            | OpDesc::Project { output_schema, .. } => {
                Some(spool_schema_workspace_bytes(output_schema, limit))
            }
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

pub(crate) struct StepClassification {
    pub hoisted: Vec<bool>,
    pub scan_state: bool,
    pub read_old_scans: Vec<usize>,
    pub read_new_scans: Vec<usize>,
}

impl PipelinePlan {
    /// Producer IDs are local to the template. Walk in topological order,
    /// including probes embedded in CONCAT, so a variant breaker taints
    /// every downstream consumer, even one sourced from a captured spool.
    pub(crate) fn classify_recursive_step(
        &mut self,
        external_spools: &[StepExternalSpool],
    ) -> StepClassification {
        let mut variant = RequiredProducers::new(self);
        for (idx, ext) in external_spools.iter().enumerate() {
            if !matches!(ext, StepExternalSpool::CapturedOuter(_)) {
                variant.spools[idx] = true;
            }
        }
        let mut scan_state = false;
        let mut read_old_scans = Vec::new();
        let mut read_new_scans = Vec::new();
        let mut record_ext_reads = |spools: &[usize]| {
            for &s in spools {
                if let Some(&ext) = external_spools.get(s) {
                    match ext {
                        StepExternalSpool::KeyedStateScan => scan_state = true,
                        StepExternalSpool::MemberOldScan(m) => {
                            if !read_old_scans.contains(&m) {
                                read_old_scans.push(m);
                            }
                        }
                        StepExternalSpool::MemberNewScan(m) => {
                            if !read_new_scans.contains(&m) {
                                read_new_scans.push(m);
                            }
                        }
                        StepExternalSpool::MemberDelta(_) | StepExternalSpool::CapturedOuter(_) => {
                        }
                    }
                }
            }
        };
        let mut hoisted = Vec::new();
        for st in &mut self.stages {
            let reads = StageConsumes::of(&st.stage);
            record_ext_reads(&reads.spools);
            let mut varies = reads.reads_state
                || reads.spools.iter().any(|&i| variant.spools[i])
                || reads.hash_joins.iter().any(|&i| variant.hash_joins[i] != 0)
                || reads.nljs.iter().any(|&i| variant.nljs[i])
                || reads
                    .temporal_joins
                    .iter()
                    .any(|&i| variant.temporal_joins[i]);
            if let SinkDesc::RecursiveGroup(nested) = &st.sink {
                for &cap in &nested.captured_outer_spools {
                    record_ext_reads(&[cap]);
                    if variant.spools[cap] {
                        varies = true;
                    }
                }
                for m in &nested.members {
                    for anchor in &m.anchor_stages {
                        let ar = StageConsumes::of(anchor);
                        record_ext_reads(&ar.spools);
                        if ar.reads_state
                            || ar.spools.iter().any(|&i| variant.spools[i])
                            || ar.hash_joins.iter().any(|&i| variant.hash_joins[i] != 0)
                            || ar.nljs.iter().any(|&i| variant.nljs[i])
                            || ar.temporal_joins.iter().any(|&i| variant.temporal_joins[i])
                        {
                            varies = true;
                        }
                    }
                }
            }
            hoisted.push(!varies);
            if varies {
                match &st.sink {
                    SinkDesc::HashJoinBuild { join_id, .. } => variant.hash_joins[*join_id] = 1,
                    SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => variant.nljs[*nlj_id] = true,
                    SinkDesc::TemporalJoinBuild { temporal_id, .. } => {
                        variant.temporal_joins[*temporal_id] = true
                    }
                    SinkDesc::RecursiveGroup(nested) => {
                        for m in &nested.members {
                            variant.spools[m.output_spool_id] = true;
                        }
                    }
                    sink => variant.spools[spool_output(sink)] = true,
                }
            } else {
                st.name.push_str(" [hoisted]");
            }
        }
        record_ext_reads(&StageConsumes::of(&self.final_stage).spools);
        StepClassification {
            hoisted,
            scan_state,
            read_old_scans,
            read_new_scans,
        }
    }
}

fn spool_output(sink: &SinkDesc) -> usize {
    match sink {
        SinkDesc::CteSpool { spool_id }
        | SinkDesc::HashAggregate { spool_id, .. }
        | SinkDesc::Distinct { spool_id, .. }
        | SinkDesc::Sort { spool_id, .. }
        | SinkDesc::TopK { spool_id, .. }
        | SinkDesc::Window { spool_id, .. } => *spool_id,
        _ => unreachable!("sink has no single output spool"),
    }
}

pub(super) struct SharedHoistedJoin {
    state: Arc<HashJoinState>,
    preserve_unmatched: bool,
    fallback: bool,
}

struct RoundStage {
    index: usize,
    group: Option<Arc<SinkDesc>>,
    inline: Option<InlineStage>,
}

struct InlineStage {
    input: usize,
    ops: super::scheduler::InlineOps,
}

pub(super) struct StepRunner<'a> {
    variant: &'a StepVariantDesc,
    target_schema: SchemaRef,
    rt: RuntimeState,
    required: RequiredProducers,
    round_stages: Vec<RoundStage>,
    inline: Option<InlineStage>,
}

impl<'a> StepRunner<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        variant: &'a StepVariantDesc,
        target_schema: SchemaRef,
        captured: &[Arc<SpoolBuffer>],
        state: Option<super::keyed_state::SharedState>,
        old_indexes: &[super::keyed_state::SharedMultiRowState],
        delta_indexes: &[super::keyed_state::SharedMultiRowState],
        shared_hoisted: &mut HashMap<usize, SharedHoistedJoin>,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let plan = &variant.step_plan;
        // Hoisted stages run here and read only captured outer inputs: a stage that reads any
        // other external spool varies by round and is never hoisted. `run` binds the rest
        // before every round, so they start out empty.
        let empty = Arc::new(SpoolBuffer::from_frontier(Vec::new()));
        let ext_bufs: Vec<Arc<SpoolBuffer>> = variant
            .external_spools
            .iter()
            .map(|&ext| match ext {
                StepExternalSpool::CapturedOuter(c) => Arc::clone(&captured[c]),
                _ => Arc::clone(&empty),
            })
            .collect();
        let mut rt = RuntimeState::new_variant(
            variant,
            ext_bufs,
            state,
            old_indexes.to_vec(),
            delta_indexes.to_vec(),
        );
        let (mut required, order) = rt.requirements(plan, false, ctx)?;
        let mut round_stages = Vec::new();
        for i in order.into_iter().rev() {
            if !variant.hoisted[i] {
                round_stages.push(RoundStage {
                    index: i,
                    group: ThinGroup::template(&plan.stages[i].sink),
                    inline: None,
                });
                continue;
            }
            let st = &plan.stages[i];
            if let SinkDesc::HashJoinBuild { join_id, .. } = st.sink {
                required.reusable[join_id] = true;
                let shared_key = variant.shared_hoist_keys.get(i).copied().flatten();
                let candidate_strategy = rt.hash_joins[join_id].as_ref().unwrap().strategy;
                let preserve_unmatched = required.hash_join_preserve_unmatched[join_id];
                let fallback = required.hash_join_fallbacks[join_id];
                if let Some(hkey) = shared_key
                    && let Some(existing) = shared_hoisted.get(&hkey)
                    && existing.state.strategy == candidate_strategy
                    && existing.preserve_unmatched == preserve_unmatched
                    && existing.fallback == fallback
                {
                    rt.hash_joins[join_id] = Some(Arc::clone(&existing.state));
                    continue;
                }
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    Arc::get_mut(rt.hash_joins[join_id].as_mut().unwrap())
                        .unwrap()
                        .recursive_build = true;
                }
                rt.run_upstream_stage(st, plan.serial, &required, ctx)?;
                ctx.stats.record_invariant_build();
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    crate::exec::profile::count("recursive_invariant_builds", 1);
                }
                if let Some(hkey) = shared_key {
                    shared_hoisted
                        .entry(hkey)
                        .or_insert_with(|| SharedHoistedJoin {
                            state: Arc::clone(rt.hash_joins[join_id].as_ref().unwrap()),
                            preserve_unmatched,
                            fallback,
                        });
                }
                continue;
            }
            rt.run_upstream_stage(st, plan.serial, &required, ctx)?;
            ctx.stats.record_invariant_build();
            #[cfg(any(test, feature = "test-hooks"))]
            {
                crate::exec::profile::count("recursive_invariant_builds", 1);
            }
        }
        // Only stateless, non-flushing operators may keep worker scratch
        // across rounds. Grace probes and FULL joins require a fresh drain.
        let compile = |stage: &StreamingStageDesc, align: bool| -> Result<Option<InlineStage>> {
            let SourceDesc::Spool { spool_id, .. } = stage.source else {
                return Ok(None);
            };
            if !stage.ops.iter().all(|op| match op {
                OpDesc::Project { .. }
                | OpDesc::Filter { .. }
                | OpDesc::TableFunc { .. }
                | OpDesc::IndexNestedLoopJoin { .. }
                | OpDesc::KeyedStateLookupJoin { .. } => true,
                OpDesc::HashJoinProbe { join_id, kind, .. } => {
                    *kind != JoinKind::Full
                        && required.reusable[*join_id]
                        && !rt.hash_joins[*join_id].as_ref().unwrap().is_spilled()
                }
                _ => false,
            }) {
                return Ok(None);
            }
            let mut ops = rt.build_ops(&stage.source, &stage.ops, vec![], ctx)?;
            if align {
                ops.push(BoxedOp::new(SchemaAlignOp::new(target_schema.clone())));
            }
            Ok(Some(InlineStage {
                input: spool_id,
                ops: super::scheduler::InlineOps::new(ops, ctx)?,
            }))
        };
        for stage in &mut round_stages {
            if stage.group.is_some() {
                stage.inline = compile(&plan.stages[stage.index].stage, false)?;
            }
        }
        let inline = compile(&plan.final_stage, true)?;
        Ok(Self {
            variant,
            target_schema,
            rt,
            required,
            round_stages,
            inline,
        })
    }

    pub fn run(
        &mut self,
        frontiers: &[Arc<SpoolBuffer>],
        old_spools: &[Arc<SpoolBuffer>],
        round_new_spools: &[Option<Arc<SpoolBuffer>>],
        sink: BoxedSink,
        serial: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let plan = &self.variant.step_plan;
        let mut thin = true;
        let batch_cap = ctx.target_batch_size() as u64;
        // The only place that binds per-round inputs; `new` binds the captured ones.
        for (slot, &ext) in self.variant.external_spools.iter().enumerate() {
            let spool = match ext {
                StepExternalSpool::MemberDelta(m) => Arc::clone(&frontiers[m]),
                StepExternalSpool::MemberOldScan(m) => Arc::clone(&old_spools[m]),
                // The driver builds `R_new` only for members some variant reads it for.
                StepExternalSpool::MemberNewScan(m) => round_new_spools[m]
                    .as_ref()
                    .map(Arc::clone)
                    .unwrap_or_else(|| Arc::new(SpoolBuffer::from_frontier(Vec::new()))),
                StepExternalSpool::KeyedStateScan if self.variant.scan_state => {
                    let spool = Arc::new(SpoolBuffer::new());
                    self.rt
                        .state
                        .as_ref()
                        .unwrap()
                        .read()
                        .unwrap()
                        .scan_all(&spool, ctx)?;
                    spool.seal_checked(ctx)?;
                    spool
                }
                StepExternalSpool::KeyedStateScan | StepExternalSpool::CapturedOuter(_) => {
                    continue;
                }
            };
            if spool.total_rows() > batch_cap {
                thin = false;
            }
            self.rt.spools[slot] = spool;
        }
        let serial = serial || plan.serial || thin;

        for stage in &mut self.round_stages {
            let st = &plan.stages[stage.index];
            if thin && let Some(spec) = &stage.group {
                let output = self.rt.spools[spool_output(spec)].clone();
                let sink = BoxedSink::new(ThinGroup::new(spec.clone(), output));
                if let Some(inline) = &mut stage.inline
                    && !self.rt.spools[inline.input].is_spilled()
                {
                    inline
                        .ops
                        .execute(self.rt.spools[inline.input].batches(), sink, ctx)?;
                    continue;
                }
                let (src, ops) = self.rt.build_stage(&st.stage, ctx, None)?;
                execute_pipeline(
                    &Pipeline::new(st.name.clone(), src, ops, sink).with_serial(true),
                    ctx,
                )?;
            } else {
                self.rt
                    .run_upstream_stage(st, serial, &self.required, ctx)?;
            }
        }
        if thin
            && let Some(inline) = &mut self.inline
            && !self.rt.spools[inline.input].is_spilled()
        {
            inline
                .ops
                .execute(self.rt.spools[inline.input].batches(), sink, ctx)?;
        } else {
            let (src, mut ops) = self.rt.build_stage(&plan.final_stage, ctx, None)?;
            ops.push(BoxedOp::new(SchemaAlignOp::new(self.target_schema.clone())));
            execute_pipeline(
                &Pipeline::new(self.variant.label.clone(), src, ops, sink).with_serial(serial),
                ctx,
            )?;
        }
        // Drop all variant producers before admitting the next delta.
        for (slot, &ext) in self.variant.external_spools.iter().enumerate() {
            if !matches!(ext, StepExternalSpool::CapturedOuter(_)) {
                self.rt.spools[slot] = Arc::default();
            }
        }
        for stage in &self.round_stages {
            let st = &plan.stages[stage.index];
            match &st.sink {
                SinkDesc::HashJoinBuild { .. }
                | SinkDesc::NestedLoopJoinBuild { .. }
                | SinkDesc::TemporalJoinBuild { .. } => self.rt.reset_join(plan, st),
                SinkDesc::RecursiveGroup(nested) => {
                    for m in &nested.members {
                        self.rt.spools[m.output_spool_id] = Arc::default();
                    }
                }
                sink => self.rt.spools[spool_output(sink)] = Arc::default(),
            }
        }
        Ok(())
    }
}

pub(crate) struct RuntimeState {
    /// `false` inside a recursive step variant: only the statement's own plan reports
    /// `EXPLAIN ANALYZE` stages and recursion progress.
    top_level: bool,
    external: Vec<StepExternalSpool>,
    round_builds: Vec<bool>,
    state: Option<super::keyed_state::SharedState>,
    old_indexes: Vec<super::keyed_state::SharedMultiRowState>,
    delta_indexes: Vec<super::keyed_state::SharedMultiRowState>,
    spools: Vec<Arc<SpoolBuffer>>,
    hash_joins: Vec<Option<Arc<HashJoinState>>>,
    nljs: Vec<Option<Arc<NestedLoopJoinState>>>,
    temporal_joins: Vec<Option<Arc<TemporalJoinState>>>,
}

impl RuntimeState {
    /// Allocate one runtime producer per declared id.
    ///
    /// The direct indexing and `unwrap`s here and in `build_source` / `build_ops` /
    /// `build_sink` are sound because every plan passes [`PipelinePlan::validate`] at
    /// construction: ids are in range, each join has a build sink, and producers precede
    /// their consumers.
    fn new(plan: &PipelinePlan) -> Self {
        let spools = (0..plan.num_spools)
            .map(|_| Arc::new(SpoolBuffer::new()))
            .collect();
        Self::with_spools(plan, spools)
    }

    /// The state of a plan inside a stage of another one, but not in a recursion.
    fn nested(plan: &PipelinePlan) -> Self {
        let mut rt = Self::new(plan);
        rt.top_level = false;
        rt.round_builds = vec![false; plan.num_hash_joins];
        rt
    }

    /// Construct a fresh isolated `RuntimeState` for a nested recursive step variant, injecting
    /// pre-populated external spools in `0..external.len()` and attaching shared lookup indexes.
    fn new_variant(
        variant: &StepVariantDesc,
        external: Vec<Arc<SpoolBuffer>>,
        state: Option<super::keyed_state::SharedState>,
        old_indexes: Vec<super::keyed_state::SharedMultiRowState>,
        delta_indexes: Vec<super::keyed_state::SharedMultiRowState>,
    ) -> Self {
        let plan = &variant.step_plan;
        let ext_len = external.len();
        debug_assert!(ext_len <= plan.num_spools);
        let mut spools = Vec::with_capacity(plan.num_spools);
        spools.extend(external);
        for _ in ext_len..plan.num_spools {
            spools.push(Arc::new(SpoolBuffer::new()));
        }
        let mut rt = Self::with_spools(plan, spools);
        rt.top_level = false;
        rt.external = variant.external_spools.clone();
        rt.round_builds = vec![false; plan.num_hash_joins];
        for (stage, &hoisted) in plan.stages.iter().zip(&variant.hoisted) {
            if let SinkDesc::HashJoinBuild { join_id, .. } = stage.sink {
                rt.round_builds[join_id] = !hoisted;
            }
        }
        rt.state = state;
        rt.old_indexes = old_indexes;
        rt.delta_indexes = delta_indexes;
        rt
    }

    #[inline]
    pub(crate) fn spool(&self, spool_id: usize) -> &Arc<SpoolBuffer> {
        &self.spools[spool_id]
    }

    fn with_spools(plan: &PipelinePlan, spools: Vec<Arc<SpoolBuffer>>) -> Self {
        let hash_joins: Vec<Option<Arc<HashJoinState>>> = vec![None; plan.num_hash_joins];
        let nljs: Vec<Option<Arc<NestedLoopJoinState>>> = vec![None; plan.num_nljs];
        let temporal_joins: Vec<Option<Arc<TemporalJoinState>>> =
            vec![None; plan.num_temporal_joins];

        let mut rt = Self {
            top_level: true,
            external: Vec::new(),
            round_builds: Vec::new(),
            state: None,
            old_indexes: Vec::new(),
            delta_indexes: Vec::new(),
            spools,
            hash_joins,
            nljs,
            temporal_joins,
        };
        for st in &plan.stages {
            rt.reset_join(plan, st);
        }
        rt
    }
    fn reset_join(&mut self, plan: &PipelinePlan, st: &PipelineStageDesc) {
        match &st.sink {
            SinkDesc::HashJoinBuild {
                join_id,
                right_schema,
                right_keys,
                null_safe,
            } => {
                let mut state = HashJoinState::new(
                    Arc::clone(right_schema),
                    right_keys.clone(),
                    null_safe.clone(),
                );
                state.strategy = crate::exec::keys::JoinKeys::choose(
                    plan,
                    *join_id,
                    right_schema,
                    right_keys,
                    null_safe,
                );
                self.hash_joins[*join_id] = Some(Arc::new(state));
            }
            SinkDesc::NestedLoopJoinBuild {
                nlj_id,
                right_schema,
            } => {
                self.nljs[*nlj_id] =
                    Some(Arc::new(NestedLoopJoinState::new(Arc::clone(right_schema))));
            }
            SinkDesc::TemporalJoinBuild {
                temporal_id,
                right_schema,
                right_keys,
                null_safe,
                bloom_types,
                right_ts,
                mode,
            } => {
                self.temporal_joins[*temporal_id] = Some(Arc::new(TemporalJoinState::new(
                    Arc::clone(right_schema),
                    right_keys.clone(),
                    null_safe.clone(),
                    bloom_types.clone(),
                    right_ts.clone(),
                    mode.clone(),
                )));
            }
            _ => {}
        }
    }

    /// Resolve the `LIMIT`/`OFFSET` operators of `desc.ops` from downstream to upstream.
    ///
    /// Returns `Err` for an invalid parameter binding and [`StageLimits::ZeroLimit`] when an
    /// operator resolves to `LIMIT 0`: the stage then consumes nothing, so neither its source
    /// nor anything upstream of it participates in the execution.
    ///
    /// Shared by [`Self::build_stage`] and [`Self::mark_required`] so construction and
    /// requirement discovery can never disagree about which stages consume input.
    fn eval_stage_limits(desc: &StreamingStageDesc, ctx: &ExecContext<'_>) -> Result<StageLimits> {
        // A zero limit still validates its own offset, but nothing before that operator
        // can contribute to the result.
        let mut limits = Vec::new();
        for op in desc.ops.iter().rev() {
            if let OpDesc::LimitOffset { limit, offset } = op {
                let limit = limit
                    .as_ref()
                    .map(|expr| eval_usize_limit(expr, ctx.params, "LIMIT"))
                    .transpose()?;
                // Resolve the parallel-vs-serial mode here: this is the one place where the
                // limit is already a `usize` *and* `ctx` is in scope, so the operator and
                // `PaxMorselSource`'s `limit_hint` handling agree on
                // `ExecContext::parallel_limit_threshold`.
                let op = LimitOffsetOp::resolved(limit, eval_offset(offset.as_ref(), ctx)?, ctx);
                if !op.requires_input() {
                    return Ok(StageLimits::ZeroLimit(op));
                }
                limits.push(op);
            }
        }
        Ok(StageLimits::Consuming(limits))
    }

    /// Mark every producer (spool / hash join / nested-loop join) that `desc` consumes.
    ///
    /// Purely descriptor-level: it builds nothing, so requirement discovery can run over the
    /// whole plan before the first pipeline is constructed. It mirrors [`Self::build_stage`]
    /// exactly, including the `LIMIT 0` short-circuit that makes a stage consume nothing.
    /// `stepped` stages queue their outputs between pulls and need room for that queue.
    fn mark_required(
        &self,
        desc: &StreamingStageDesc,
        stepped: bool,
        ctx: &ExecContext<'_>,
        required: &mut RequiredProducers,
    ) -> Result<()> {
        if matches!(
            Self::eval_stage_limits(desc, ctx)?,
            StageLimits::ZeroLimit(_)
        ) {
            // `build_stage` substitutes `empty_input` here and never builds the source.
            return Ok(());
        }
        let mut stepped = stepped;
        for (i, op) in desc.ops.iter().enumerate() {
            match op {
                OpDesc::HashJoinProbe {
                    join_id,
                    kind,
                    left_keys,
                    combined_schema,
                    output_schema,
                    residual_on,
                    cost: _,
                } => {
                    let budget = &mut required.probes[*join_id];
                    budget.other_sources |= desc.source.collect_spools(&mut budget.spools);
                    // One bounded tile of match state, key slots, residual gather,
                    // output descriptors and a downstream selection/projection.
                    let cols = output_schema.fields().len();
                    let combined = combined_schema.fields().len();
                    let rows = ctx.target_batch_size();
                    let tile = |columns: usize| {
                        columns.saturating_mul(384).saturating_add(
                            rows.saturating_mul(columns.saturating_mul(17))
                                .min(ctx.op_context().chunk_budget_bytes(4)),
                        )
                    };
                    let residual = if residual_on.is_some() {
                        tile(combined)
                    } else {
                        0
                    };
                    // The queue keeps its head output, the rest of a split input and an
                    // overflow writer. Only the stage's first join funds it.
                    let queue = if std::mem::take(&mut stepped) {
                        tile(cols)
                            .saturating_add(tile(combined))
                            .saturating_add(queue_overflow_bytes(&desc.ops[i..], ctx))
                    } else {
                        0
                    };
                    let work = tile(cols)
                        .saturating_add(queue)
                        .saturating_add(residual)
                        .saturating_add(rows.saturating_mul(8 + 5))
                        .saturating_add(left_keys.len().saturating_mul(96))
                        .saturating_add(1024);
                    budget.work = budget.work.max(work);
                    required.hash_joins[*join_id] += 1;
                    required.hash_join_preserve_unmatched[*join_id] |= *kind == JoinKind::Full;
                    let build = self.hash_joins[*join_id].as_ref().unwrap();
                    required.hash_join_fallbacks[*join_id] |=
                        !build.has_fixed_compatible_keys(left_keys);
                }
                OpDesc::NestedLoopJoinProbe { nlj_id, .. } => required.nljs[*nlj_id] = true,
                OpDesc::TemporalJoinProbe { temporal_id, .. } => {
                    required.temporal_joins[*temporal_id] = true;
                }
                _ => {}
            }
        }
        self.mark_source_required(&desc.source, ctx, required)
    }

    /// Mark the producers consumed by `desc`, recursing through `Concat` branches.
    fn mark_source_required(
        &self,
        desc: &SourceDesc,
        ctx: &ExecContext<'_>,
        required: &mut RequiredProducers,
    ) -> Result<()> {
        match desc {
            SourceDesc::Spool { spool_id, .. } => required.spools[*spool_id] = true,
            SourceDesc::MultiwayJoin(mw) => {
                for input in &mw.inputs {
                    required.spools[input.spool_id] = true;
                }
            }
            SourceDesc::Concat { branches } => {
                for br in branches {
                    self.mark_required(br, !br.ops.is_empty(), ctx, required)?;
                }
            }
            SourceDesc::Empty
            | SourceDesc::Values { .. }
            | SourceDesc::TableFunc { .. }
            | SourceDesc::PaxScan { .. }
            | SourceDesc::IndexScan { .. }
            | SourceDesc::ViewScan { .. } => {}
        }
        Ok(())
    }

    /// The handoff share for the output queue of a stage stepped pull by pull: its first join,
    /// which also funds the stage's source.
    fn queue_grant(&self, desc: &StreamingStageDesc, ctx: &ExecContext<'_>) -> Option<QueueGrant> {
        let (first, join) = desc.ops.iter().enumerate().find_map(|(i, op)| match op {
            OpDesc::HashJoinProbe { join_id, .. } => {
                self.hash_joins[*join_id].as_ref().map(|join| (i, join))
            }
            _ => None,
        })?;
        Some(QueueGrant {
            join: Arc::clone(join),
            overflow_bytes: queue_overflow_bytes(&desc.ops[first..], ctx),
        })
    }

    pub(crate) fn build_stage(
        &self,
        desc: &StreamingStageDesc,
        ctx: &ExecContext<'_>,
        outer_join: Option<&Arc<HashJoinState>>,
    ) -> Result<(BoxedSource, Vec<BoxedOp>)> {
        // Check bounds from downstream to upstream before building anything.
        let limits = match Self::eval_stage_limits(desc, ctx)? {
            StageLimits::Consuming(limits) => limits,
            StageLimits::ZeroLimit(op) => return Ok(empty_input(op)),
        };
        let mut remaining = desc.ops.as_slice();
        let own_join = remaining.iter().find_map(|op| match op {
            OpDesc::HashJoinProbe { join_id, .. } => self.hash_joins[*join_id].as_ref(),
            _ => None,
        });
        let grant = own_join.or(outer_join);
        let source = self.build_source(&desc.source, ctx, &mut remaining, grant)?;
        let source = if let Some(join) = own_join {
            BoxedSource::new(ProbeSource {
                source,
                join: Arc::clone(join),
            })
        } else {
            source
        };
        let ops = self.build_ops(&desc.source, remaining, limits, ctx)?;
        Ok((source, ops))
    }

    fn build_source(
        &self,
        desc: &SourceDesc,
        ctx: &ExecContext<'_>,
        remaining: &mut &[OpDesc],
        join: Option<&Arc<HashJoinState>>,
    ) -> Result<BoxedSource> {
        Ok(match desc {
            SourceDesc::Empty => BoxedSource::new(EmptySource),
            SourceDesc::Values {
                rows,
                output_schema,
            } => BoxedSource::new(ValuesSource::build(rows, output_schema, ctx)?),
            SourceDesc::TableFunc {
                kind,
                args,
                func_output_types,
                output_schema,
            } => BoxedSource::new(TableFuncSource::new(
                *kind,
                args.clone(),
                func_output_types.clone(),
                Arc::clone(output_schema),
            )),
            SourceDesc::Spool { spool_id, ordered } => {
                let buf = Arc::clone(&self.spools[*spool_id]);
                let source = if *ordered {
                    SpoolSource::new_ordered(buf)
                } else {
                    SpoolSource::new(buf)
                };
                BoxedSource::new(source.with_grant(join))
            }
            SourceDesc::PaxScan {
                table_id,
                projection,
                include_row_id,
                batch_col_types,
                row_id_bounds,
                filters,
                limit_hint,
                ..
            } => {
                let output = match remaining.first() {
                    Some(OpDesc::Project {
                        exprs,
                        output_types,
                        output_schema,
                    }) => crate::exec::selection::passthrough(exprs, output_types)
                        .map(|cols| (cols, output_schema)),
                    _ => None,
                };
                let scan = TableScan {
                    table_id: *table_id,
                    projection,
                    include_row_id: *include_row_id,
                    batch_col_types,
                    row_id_bounds,
                    filters,
                    limit_hint: limit_hint.as_ref(),
                    output: (output.as_ref()).map(|(cols, schema)| (cols.as_slice(), *schema)),
                };
                let (source, projected) = ctx.tables()?.scan(&scan, ctx)?;
                if output.is_some() && projected {
                    *remaining = &remaining[1..];
                }
                source
            }
            SourceDesc::IndexScan { .. } => {
                let scan = desc.index_scan(None).expect("an index scan");
                ctx.tables()?.index_scan(&scan, ctx)?
            }
            SourceDesc::ViewScan {
                view_name,
                registration_id,
                width,
                output_schema,
                filter,
            } => BoxedSource::new(SpineScanSource::new(
                view_name.clone(),
                *registration_id,
                *width,
                Arc::clone(output_schema),
                filter.clone(),
            )),
            SourceDesc::Concat { branches } => {
                let mut sources = Vec::with_capacity(branches.len());
                for br in branches {
                    let (source, ops) = self.build_stage(br, ctx, join)?;
                    if ops.is_empty() {
                        sources.push(source);
                    } else {
                        sources.push(BoxedSource::new(StageAsSource {
                            source,
                            ops,
                            grant: self.queue_grant(br, ctx),
                        }));
                    }
                }
                BoxedSource::new(ConcatSource::new(sources))
            }
            SourceDesc::MultiwayJoin(mw) => {
                let spools = (0..self.spools.len())
                    .map(|i| Arc::clone(&self.spools[i]))
                    .collect();
                BoxedSource::new(MultiwayJoinSource::new(Arc::new((**mw).clone()), spools))
            }
        })
    }

    fn build_ops(
        &self,
        source: &SourceDesc,
        descs: &[OpDesc],
        mut limits: Vec<LimitOffsetOp>,
        ctx: &ExecContext<'_>,
    ) -> Result<Vec<BoxedOp>> {
        let mut ops: Vec<BoxedOp> = Vec::with_capacity(descs.len());
        // Also runs when compiling the thin inline path. Keyed filters stay live across
        // rounds, while a non-hoisted hash probe is compiled after each round's build.
        if !self.top_level
            && let Some((column, op)) = sip::candidate(source, descs, &self.external)
        {
            let keys = match op {
                OpDesc::KeyedStateLookupJoin { target, .. } => match *target {
                    RecursiveLookupTarget::KeyedState => {
                        self.state.as_ref().unwrap().read().unwrap().sip.clone()
                    }
                    RecursiveLookupTarget::MemberOld { index_slot } => {
                        self.old_indexes[index_slot].read().unwrap().sip.clone()
                    }
                    RecursiveLookupTarget::MemberNew { index_slot } => {
                        self.delta_indexes[index_slot].read().unwrap().sip.clone()
                    }
                },
                OpDesc::HashJoinProbe { join_id, .. } if !self.round_builds[*join_id] => None,
                OpDesc::HashJoinProbe { join_id, .. } => {
                    self.hash_joins[*join_id].as_ref().unwrap().scan_keys(ctx)?
                }
                _ => unreachable!(),
            };
            if let Some(keys) = keys {
                ops.push(BoxedOp::new(sip::ScanPushdownFilter { column, keys }));
            }
        }
        let mut descs = descs.iter().peekable();
        while let Some(d) = descs.next() {
            let op: BoxedOp = match d {
                OpDesc::Filter { predicate } => {
                    let mut predicates = vec![predicate.clone()];
                    #[cfg(any(test, feature = "test-hooks"))]
                    let fuse = !crate::exec::profile::reference();
                    #[cfg(not(any(test, feature = "test-hooks")))]
                    let fuse = true;
                    let mut projection = None;
                    if fuse {
                        while let Some(OpDesc::Filter { predicate }) = descs.peek() {
                            predicates.push(predicate.clone());
                            descs.next();
                        }
                        if let Some(OpDesc::Project {
                            exprs,
                            output_schema,
                            output_types,
                        }) = descs.peek()
                            && let Some(cols) =
                                crate::exec::selection::passthrough(exprs, output_types)
                        {
                            projection = Some((cols, Arc::clone(output_schema)));
                            descs.next();
                        }
                    }
                    BoxedOp::new(FilterOp::chain(predicates, projection))
                }
                OpDesc::Project {
                    exprs,
                    output_schema,
                    output_types,
                } => BoxedOp::new(ProjectOp::new(
                    exprs.clone(),
                    Arc::clone(output_schema),
                    output_types.clone(),
                )),
                OpDesc::TableFunc {
                    kind,
                    args,
                    func_output_types,
                    output_schema,
                } => BoxedOp::new(TableFuncOp::new(
                    *kind,
                    args.clone(),
                    func_output_types.clone(),
                    Arc::clone(output_schema),
                )),
                OpDesc::Negate => BoxedOp::new(NegateOp),
                OpDesc::LimitOffset { .. } => {
                    BoxedOp::new(limits.pop().expect("resolved LIMIT/OFFSET operator"))
                }
                op @ OpDesc::KeyedStateLookupJoin { target, .. } => {
                    let backing = match *target {
                        RecursiveLookupTarget::KeyedState => {
                            super::join::KeyedLookupBacking::Unique(
                                self.state.clone().expect("lookup inside keyed step"),
                            )
                        }
                        RecursiveLookupTarget::MemberOld { index_slot } => {
                            super::join::KeyedLookupBacking::MultiOld(Arc::clone(
                                &self.old_indexes[index_slot],
                            ))
                        }
                        RecursiveLookupTarget::MemberNew { index_slot } => {
                            super::join::KeyedLookupBacking::MultiNew {
                                old: Arc::clone(&self.old_indexes[index_slot]),
                                delta: Arc::clone(&self.delta_indexes[index_slot]),
                            }
                        }
                    };
                    BoxedOp::new(super::join::KeyedLookup {
                        backing,
                        desc: op.clone(),
                    })
                }
                OpDesc::HashJoinProbe {
                    join_id,
                    kind,
                    left_keys,
                    residual_on,
                    combined_schema,
                    output_schema,
                    cost: _,
                } => BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(self.hash_joins[*join_id].as_ref().unwrap()),
                    *kind,
                    left_keys.clone(),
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
                    right_compact_schema,
                    right_widen_exprs,
                    right_output_types,
                    right_schema,
                    right_filters,
                    residual_on,
                    combined_schema,
                    output_schema,
                    ..
                } => {
                    let join = IndexJoin {
                        kind: *kind,
                        right_table_id: *right_table_id,
                        right_index_id: *right_index_id,
                        key_col_types,
                        probe_exprs,
                        right_projection,
                        right_include_row_id: *right_include_row_id,
                        right_compact_schema,
                        right_widen_exprs,
                        right_output_types,
                        right_schema,
                        right_filters,
                        residual_on: residual_on.as_ref(),
                        combined_schema,
                        output_schema,
                        // The next one downstream.
                        first_rows: limits.last().and_then(LimitOffsetOp::rows_to_read),
                    };
                    ctx.tables()?.index_join(&join, ctx)?
                }
                OpDesc::TemporalJoinProbe {
                    temporal_id,
                    left_keys,
                    left_ts,
                    deferred_eq,
                    residual_on,
                    output_schema,
                    serial,
                    ..
                } => BoxedOp::new(TemporalJoinProbeOp::new(
                    Arc::clone(self.temporal_joins[*temporal_id].as_ref().unwrap()),
                    left_keys.clone(),
                    left_ts.clone(),
                    deferred_eq.clone(),
                    residual_on.clone(),
                    Arc::clone(output_schema),
                    *serial,
                )),
            };
            ops.push(op);
        }
        Ok(ops)
    }

    fn build_sink(
        &self,
        desc: &SinkDesc,
        required: &RequiredProducers,
        ctx: &ExecContext<'_>,
    ) -> Result<(BoxedSink, Option<LimitOffsetOp>)> {
        let sink = match desc {
            SinkDesc::CteSpool { spool_id } => {
                BoxedSink::new(CteSpoolSink::new(Arc::clone(&self.spools[*spool_id])))
            }
            // These are execution-private states, and the requirement walk counts every
            // live probe, including those inside Concat branches. Each spilled probe
            // runs on one worker and acquires readers once. The last acquisition can
            // take ownership from the build.
            SinkDesc::HashJoinBuild { join_id, .. } => {
                let budget = &required.probes[*join_id];
                let preserve_unmatched = required.hash_join_preserve_unmatched[*join_id];
                let serial = preserve_unmatched
                    || (!budget.other_sources
                        && budget
                            .spools
                            .iter()
                            .all(|&id| self.spools[id].is_lazy_merge()));
                let read = budget
                    .spools
                    .iter()
                    .map(|&id| self.spools[id].probe_read_bytes().unwrap_or(usize::MAX))
                    .max()
                    .unwrap_or(0);
                BoxedSink::new(
                    HashJoinBuildSink::new_for_plan(
                        Arc::clone(self.hash_joins[*join_id].as_ref().unwrap()),
                        required.hash_joins[*join_id],
                        required.hash_join_fallbacks[*join_id],
                    )
                    .reusable(required.reusable[*join_id])
                    .with_preserve_unmatched_build(preserve_unmatched)
                    .with_probe_bytes(budget.work.saturating_add(read), serial),
                )
            }
            SinkDesc::NestedLoopJoinBuild { nlj_id, .. } => BoxedSink::new(
                NestedLoopJoinBuildSink::new(Arc::clone(self.nljs[*nlj_id].as_ref().unwrap())),
            ),
            SinkDesc::TemporalJoinBuild { temporal_id, .. } => {
                BoxedSink::new(TemporalJoinBuildSink::new(Arc::clone(
                    self.temporal_joins[*temporal_id].as_ref().unwrap(),
                )))
            }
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
                ..
            } => {
                let (lim, off) = eval_topk_bounds(limit, offset.as_ref(), ctx)?;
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
                most,
            } => {
                let sink = WindowSink::new(
                    Arc::clone(input_schema),
                    Arc::clone(output_schema),
                    partition_by.clone(),
                    order_by.clone(),
                    funcs.clone(),
                    Arc::clone(&self.spools[*spool_id]),
                );
                // If it is no number, the filter above the window says what that means.
                let most = most
                    .as_ref()
                    .and_then(|most| eval_most_rows(most, ctx.params));
                BoxedSink::new(sink.with_most_rows(most))
            }
            SinkDesc::RecursiveGroup(_) => {
                return Err(Error::SqlPlan(
                    "internal error: RecursiveGroup stage must run through execute_recursive_group_stage"
                        .into(),
                ));
            }
        };
        Ok((sink, None))
    }

    fn prepare_final_stage(
        &self,
        plan: &PipelinePlan,
        streamed: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<(BoxedSource, Vec<BoxedOp>)> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let final_stage = self.build_stage(&plan.final_stage, ctx, None)?;
        let (required, run_order) = self.requirements(plan, streamed, ctx)?;
        // Run the required stages in topological order, building each pipeline immediately
        // before it executes and dropping it immediately after. Peak retention is therefore
        // the largest single stage rather than the sum of all of them.
        for i in run_order.into_iter().rev() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            match ctx.stats.analyze().filter(|_| self.top_level) {
                Some(analyze) => {
                    let st = &plan.stages[i];
                    let rows = Arc::new(AtomicU64::new(0));
                    let (mut stage, recursive) = measure_stage(ctx, || {
                        self.run_counted_stage(st, plan.serial, &required, Some(&rows), ctx)
                    })?;
                    stage.rows = recursive
                        .as_ref()
                        .map_or_else(|| rows.load(AtomicOrdering::Relaxed), |r| r.total_rows);
                    stage.recursive = recursive;
                    analyze.record(StageKey::Upstream(i), stage);
                }
                None => self.run_upstream_stage(&plan.stages[i], plan.serial, &required, ctx)?,
            }
        }
        Ok(final_stage)
    }

    fn requirements(
        &self,
        plan: &PipelinePlan,
        streamed: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<(RequiredProducers, Vec<usize>)> {
        let mut required = RequiredProducers::new(plan);
        self.mark_required(&plan.final_stage, streamed, ctx, &mut required)?;

        // A live consumer marks its producer. Walking backwards ensures all consumers of
        // a shared producer have been considered before deciding whether to run it. This
        // walk is descriptor-only: nothing is constructed, so no stage's runtime state is
        // allocated before the stage actually runs.
        let mut run_order: Vec<usize> = Vec::new();
        for (i, st) in plan.stages.iter().enumerate().rev() {
            if !required.contains(&st.sink) {
                continue;
            }
            run_order.push(i);
            // A `TopK` sink resolving to `LIMIT 0` consumes nothing (`build_sink` replaces
            // the stage input with `empty_input`), so nothing upstream of it is required.
            if let SinkDesc::TopK { limit, offset, .. } = &st.sink
                && eval_topk_bounds(limit, offset.as_ref(), ctx)?.0 == 0
            {
                continue;
            }
            if let SinkDesc::RecursiveGroup(desc) = &st.sink {
                for &cap_spool in &desc.captured_outer_spools {
                    required.spools[cap_spool] = true;
                }
                for m in &desc.members {
                    for anchor in &m.anchor_stages {
                        self.mark_required(anchor, false, ctx, &mut required)?;
                    }
                }
            }
            self.mark_required(&st.stage, false, ctx, &mut required)?;
        }

        Ok((required, run_order))
    }

    /// Build, execute, and drop the pipeline of a single required upstream breaker stage.
    ///
    /// The stage's source, operators, and sink live only for the duration of this call: the
    /// only state surviving the return is what the sink published into the long-lived
    /// handles owned by this [`RuntimeState`] (spool buffers, hash join and nested-loop join
    /// states). Keeping the scope this tight is what bounds peak runtime memory to one
    /// breaker stage at a time.
    fn run_upstream_stage(
        &self,
        st: &PipelineStageDesc,
        serial: bool,
        required: &RequiredProducers,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.run_counted_stage(st, serial, required, None, ctx)
            .map(|_| ())
    }

    /// [`Self::run_upstream_stage`], counting the rows that reach the sink into `rows`.
    /// Returns the statistics of a recursive group stage.
    fn run_counted_stage(
        &self,
        st: &PipelineStageDesc,
        serial: bool,
        required: &RequiredProducers,
        rows: Option<&Arc<AtomicU64>>,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<RecursiveTelemetry>> {
        if let SinkDesc::RecursiveGroup(desc) = &st.sink {
            let needed: Vec<bool> = desc
                .members
                .iter()
                .map(|m| required.spools[m.output_spool_id])
                .collect();
            return execute_recursive_group_stage(
                self,
                &st.name,
                desc,
                &needed,
                serial,
                self.top_level,
                ctx,
            )
            .map(Some);
        }
        if let SinkDesc::TopK {
            first_rows: Some(first),
            limit,
            offset,
            ..
        } = &st.sink
        {
            let (limit, offset) = eval_topk_bounds(limit, offset.as_ref(), ctx)?;
            if limit > 0 {
                let count = limit.saturating_add(offset);
                return self.run_first_rows(st, first, count, serial, rows, ctx);
            }
        }
        let (sink, zero_limit) = self.build_sink(&st.sink, required, ctx)?;
        let (source, mut ops) = match zero_limit {
            Some(limit) => empty_input(limit),
            None => self.build_stage(&st.stage, ctx, None)?,
        };
        if let Some(rows) = rows {
            ops.push(BoxedOp::new(RowCountOp(Arc::clone(rows))));
        }
        let pipe = Pipeline::new(st.name.clone(), source, ops, sink).with_serial(serial);
        execute_pipeline(&pipe, ctx)?;
        Ok(None)
    }
}

impl RuntimeState {
    /// Run a `TopK` for the first `count` rows whose input reads an index in order. If it needs more
    /// entries than its budget, forget what it has found and run the other plan.
    fn run_first_rows(
        &self,
        st: &PipelineStageDesc,
        first: &FirstRowsDesc,
        count: usize,
        serial: bool,
        rows: Option<&Arc<AtomicU64>>,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<RecursiveTelemetry>> {
        let SinkDesc::TopK {
            spool_id,
            schema,
            order_by,
            limit,
            offset,
            ..
        } = &st.sink
        else {
            unreachable!("only for the sink of a TopK");
        };
        let (limit, offset) = eval_topk_bounds(limit, offset.as_ref(), ctx)?;
        let sink = |sorted: usize| {
            BoxedSink::new(
                TopKSink::new(
                    Arc::clone(schema),
                    order_by.clone(),
                    limit,
                    offset,
                    Arc::clone(&self.spools[*spool_id]),
                )
                .with_sorted_keys(sorted),
            )
        };
        let run = |source, mut ops: Vec<BoxedOp>, sink| {
            if let Some(rows) = rows {
                rows.store(0, AtomicOrdering::Relaxed);
                ops.push(BoxedOp::new(RowCountOp(Arc::clone(rows))));
            }
            let pipe = Pipeline::new(st.name.clone(), source, ops, sink).with_serial(serial);
            execute_pipeline(&pipe, ctx)
        };
        // The limit can be a parameter, and larger than the plan was made for.
        let expected = count as f64 * first.per_row + first.group;
        if expected <= first.budget {
            let entries = Arc::new(EntryBudget::new(
                expected.ceil() as usize,
                first.budget as usize,
            ));
            let scan = st.stage.source.index_scan(Some(&entries));
            let scan = scan.ok_or_else(|| {
                Error::SqlPlan("internal error: a sorted input reads no index".into())
            })?;
            let result = ctx.tables()?.index_scan(&scan, ctx).and_then(|source| {
                let ops = self.build_ops(&st.stage.source, &st.stage.ops, Vec::new(), ctx)?;
                run(source, ops, sink(first.sorted))
            });
            match result {
                Err(_) if entries.is_used_up() && !ctx.is_cancelled() => {}
                result => return result.map(|()| None),
            }
        }
        let runtime = RuntimeState::nested(&first.instead);
        let (source, ops) = runtime.prepare_final_stage(&first.instead, false, ctx)?;
        run(source, ops, sink(0))?;
        Ok(None)
    }
}

/// Run one stage of an `EXPLAIN ANALYZE` statement, measuring its wall time, spill bytes and
/// peak memory. Stages run one at a time, so the statement-wide counters isolate it.
fn measure_stage<T>(
    ctx: &ExecContext<'_>,
    run: impl FnOnce() -> Result<T>,
) -> Result<(StageTelemetry, T)> {
    let spilled = ctx.stats.snapshot().bytes_spilled;
    let account = ctx.stats.query_memory_account();
    account.begin_window();
    let started = std::time::Instant::now();
    let out = run()?;
    let stage = StageTelemetry {
        wall_time_ns: started.elapsed().as_nanos() as u64,
        spill_bytes: ctx.stats.snapshot().bytes_spilled.saturating_sub(spilled),
        peak_memory_bytes: account.window_peak_bytes() as u64,
        ..StageTelemetry::default()
    };
    Ok((stage, out))
}

/// Pass-through operator counting logical rows (bag weights expanded) for `EXPLAIN ANALYZE`.
struct RowCountOp(Arc<AtomicU64>);

impl VectorizedOp for RowCountOp {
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
        let rows = match batch.weights_slice() {
            Some(w) => w.iter().map(|&w| w.max(0) as u64).sum(),
            None => batch.num_rows() as u64,
        };
        self.0.fetch_add(rows, AtomicOrdering::Relaxed);
        emit(batch)
    }
}

/// Sink of `EXPLAIN ANALYZE`: the statement runs to completion and its rows are dropped.
struct DiscardSink;

impl PipelineSink for DiscardSink {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn consume(&self, _batch: ExecBatch, _: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
        Ok(true)
    }

    fn combine(&self, _: (), _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
}

/// Execute `plan` for `EXPLAIN ANALYZE`, discarding its rows. Every stage, the final one
/// included, records its measurements into the telemetry attached to `ctx.stats`.
#[doc(hidden)]
pub fn execute_pipeline_plan_analyzed(plan: &PipelinePlan, ctx: &ExecContext<'_>) -> Result<()> {
    let Some(analyze) = ctx.stats.analyze() else {
        return Err(Error::SqlExec(
            "internal error: EXPLAIN ANALYZE without telemetry".into(),
        ));
    };
    let runtime = RuntimeState::new(plan);
    let (source, mut ops) = runtime.prepare_final_stage(plan, false, ctx)?;
    let rows = Arc::new(AtomicU64::new(0));
    ops.push(BoxedOp::new(RowCountOp(Arc::clone(&rows))));
    let final_pipe =
        Pipeline::new("final", source, ops, BoxedSink::new(DiscardSink)).with_serial(plan.serial);
    let (mut stage, ()) = measure_stage(ctx, || execute_pipeline(&final_pipe, ctx))?;
    stage.rows = rows.load(AtomicOrdering::Relaxed);
    analyze.record(StageKey::Final, stage);
    Ok(())
}

/// Execute `plan` completely (upstream breakers + final parallel/single-thread pipeline)
/// and collect all resulting `ExecBatch`es.
pub fn execute_pipeline_plan(plan: &PipelinePlan, ctx: &ExecContext<'_>) -> Result<Vec<ExecBatch>> {
    let out_buf = Arc::new(ResultBuffer::new());
    execute_pipeline_plan_with_sink(
        plan,
        ctx,
        BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    )?;
    Ok(out_buf.take_batches())
}

///
/// The rows are charged to `memory` if there is one. After an error they are not.
#[doc(hidden)]
pub fn execute_pipeline_plan_to_rows(
    plan: &PipelinePlan,
    ctx: &ExecContext<'_>,
    memory: Option<&mut MemoryReservation>,
) -> Result<Vec<Vec<Value>>> {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let charged = memory
        .as_ref()
        .map(|m| Arc::new(Mutex::new(m.sibling(m.label()))));
    let sink = RowResultSink {
        rows: Arc::clone(&rows),
        memory: charged.clone(),
    };
    execute_pipeline_plan_with_sink(plan, ctx, BoxedSink::new(sink))?;
    if let (Some(memory), Some(charged)) = (memory, charged) {
        memory.absorb(&mut charged.lock().unwrap());
    }
    Ok(std::mem::take(&mut *rows.lock().unwrap()))
}

fn execute_pipeline_plan_with_sink(
    plan: &PipelinePlan,
    ctx: &ExecContext<'_>,
    sink: BoxedSink,
) -> Result<()> {
    let runtime = RuntimeState::new(plan);
    let (source, ops) = runtime.prepare_final_stage(plan, false, ctx)?;
    let final_pipe = Pipeline::new("final", source, ops, sink).with_serial(plan.serial);
    execute_pipeline(&final_pipe, ctx)
}

/// Execute required upstream breaker pipelines of `plan` and return a lazy [`PipelineBatchIter`]
/// over `plan.final_stage` (backing `SqlSession::execute_stream`).
pub fn open_pipeline_plan_stream(
    plan: &PipelinePlan,
    ctx: &ExecContext<'_>,
) -> Result<PipelineBatchIter> {
    let rt = RuntimeState::new(plan);
    let (source, ops) = rt.prepare_final_stage(plan, true, ctx)?;
    // `PipelineBatchIter` pulls the final stage on the calling thread only, so it already
    // satisfies `plan.serial` without any worker-count adjustment.
    //
    // The final stage is counted here rather than on first poll, so that opening a stream and
    // dropping it unpolled reports the same `pipelines_executed` as `execute_pipeline_plan`
    // over the identical plan.
    ctx.stats.inc_pipelines_executed();
    Ok(PipelineBatchIter::new(source, ops).with_grant(rt.queue_grant(&plan.final_stage, ctx)))
}

// =========================================================================
// EXPLAIN Formatting
// =========================================================================

/// The costs of a join inside the brackets of `EXPLAIN`.
fn explain_cost(cost: &Option<JoinCost>) -> String {
    cost.map_or_else(String::new, |cost| format!(", {cost}"))
}

impl PipelinePlan {
    pub fn fmt_explain(&self, out: &mut String, indent: usize) {
        self.fmt_explain_with_telemetry(out, indent, None);
    }

    /// `EXPLAIN` text annotated with the measurements of an `EXPLAIN ANALYZE` run. A stage
    /// without measurements did not run (nothing downstream needed it).
    pub fn fmt_explain_with_telemetry(
        &self,
        out: &mut String,
        indent: usize,
        telemetry: Option<&AnalyzeTelemetry>,
    ) {
        let pad = "  ".repeat(indent);
        let actuals = |key: StageKey| match telemetry {
            None => (String::new(), None),
            Some(t) => match t.stage(key) {
                Some(stage) => (format!(" {}", stage.render_actuals()), stage.recursive),
                None => (" (never executed)".to_string(), None),
            },
        };
        for (i, st) in self.stages.iter().enumerate() {
            let (annotation, recursive) = actuals(StageKey::Upstream(i));
            let _ = writeln!(out, "{pad}Pipeline #{i} [{}]:{annotation}", st.name);
            st.stage.fmt_explain(out, indent + 1);
            out.push('\n');
            st.sink.fmt_explain(out, indent + 1);
            out.push('\n');
            if let Some(r) = recursive {
                let _ = writeln!(out, "{}", r.render(&"  ".repeat(indent + 1)));
            }
        }
        let (annotation, _) = actuals(StageKey::Final);
        if !self.stages.is_empty() || telemetry.is_some() {
            let _ = writeln!(out, "{pad}FinalPipeline:{annotation}");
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

/// Format a `(lower, upper)` pair of `(expr, inclusive)` bounds as a half-open-aware
/// interval (`[lo,hi)`, `[lo,..)`, `(..,hi]`), or `None` when both bounds are absent.
///
/// `[`/`]` mark an inclusive endpoint, `(`/`)` an exclusive one, and `..` an unbounded side,
/// so `EXPLAIN` readers (and assertions) can see both the bound expressions and their
/// inclusivity instead of a bare presence flag.
fn fmt_bound_interval(
    lower: Option<&(BoundExpr, bool)>,
    upper: Option<&(BoundExpr, bool)>,
) -> Option<String> {
    if lower.is_none() && upper.is_none() {
        return None;
    }
    let mut s = String::new();
    match lower {
        Some((expr, inclusive)) => {
            s.push(if *inclusive { '[' } else { '(' });
            let _ = write!(s, "{expr}");
        }
        None => s.push_str("(.."),
    }
    s.push(',');
    match upper {
        Some((expr, inclusive)) => {
            let _ = write!(s, "{expr}");
            s.push(if *inclusive { ']' } else { ')' });
        }
        None => s.push_str("..)"),
    }
    Some(s)
}

impl SourceDesc {
    /// `None` if it is another source.
    fn index_scan<'a>(&'a self, entries: Option<&'a Arc<EntryBudget>>) -> Option<IndexScan<'a>> {
        let SourceDesc::IndexScan {
            table_id,
            index_id,
            output_schema,
            keys,
            also,
            order,
            projection,
            include_row_id,
            filters,
            limit_hint,
            range_scan,
            cost,
            ..
        } = self
        else {
            return None;
        };
        Some(IndexScan {
            table_id: *table_id,
            index_id: *index_id,
            keys,
            also,
            order: *order,
            projection,
            include_row_id: *include_row_id,
            output_schema,
            filters,
            limit_hint: limit_hint.as_ref(),
            range_scan: (range_scan.as_deref()).map(|(types, bounds)| (types.as_slice(), bounds)),
            cost: *cost,
            entries,
        })
    }

    /// Collect the spools a pull on this source can read, through every `Concat` branch.
    /// Returns whether it can also read anything else.
    fn collect_spools(&self, out: &mut Vec<usize>) -> bool {
        match self {
            SourceDesc::Spool { spool_id, .. } => {
                out.push(*spool_id);
                false
            }
            SourceDesc::MultiwayJoin(mw) => {
                out.extend(mw.inputs.iter().map(|i| i.spool_id));
                false
            }
            SourceDesc::Concat { branches } => branches
                .iter()
                .fold(false, |other, b| b.source.collect_spools(out) | other),
            _ => true,
        }
    }

    fn fmt_explain(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            SourceDesc::Empty => {
                let _ = write!(out, "{pad}Empty");
            }
            SourceDesc::Values { rows, .. } => {
                let _ = write!(out, "{pad}Values [rows={}]", rows.len());
            }
            SourceDesc::TableFunc { kind, .. } => {
                let _ = write!(out, "{pad}TableFuncSource [{kind:?}]");
            }
            SourceDesc::Spool { spool_id, ordered } => {
                let _ = write!(
                    out,
                    "{pad}SpoolSource [spool=#{spool_id}, ordered={ordered}]"
                );
            }
            SourceDesc::PaxScan {
                table_name,
                projection,
                include_row_id,
                row_id_bounds,
                filters,
                limit_hint,
                rejected_index,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}PaxMorselSource [table={table_name}, projection={projection:?}, row_id={include_row_id}"
                );
                if let Some(bounds) =
                    fmt_bound_interval(row_id_bounds.lower.as_ref(), row_id_bounds.upper.as_ref())
                {
                    let _ = write!(out, ", row_id_bounds={bounds}");
                }
                if !filters.is_empty() {
                    let fs: Vec<String> = filters.iter().map(ToString::to_string).collect();
                    let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
                }
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                if let Some((index, cost)) = rejected_index {
                    let _ = write!(out, ", rejected_index={index}({cost})");
                }
                out.push(']');
            }
            SourceDesc::IndexScan {
                table_name,
                index_name,
                is_unique,
                keys,
                also,
                order,
                projection,
                include_row_id,
                filters,
                limit_hint,
                cost,
                range_scan,
                ..
            } => {
                if let Some(alternative) = range_scan
                    && let Some(cost) = cost
                    && !cost.prefers_index()
                {
                    let row_id_bounds = &alternative.1;
                    let _ = write!(
                        out,
                        "{pad}PaxMorselSource [table={table_name}, projection={projection:?}, row_id={include_row_id}"
                    );
                    if let Some(bounds) = fmt_bound_interval(
                        row_id_bounds.lower.as_ref(),
                        row_id_bounds.upper.as_ref(),
                    ) {
                        let _ = write!(out, ", row_id_bounds={bounds}");
                    }
                    if !filters.is_empty() {
                        let fs: Vec<String> = filters.iter().map(ToString::to_string).collect();
                        let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
                    }
                    if let Some(lim) = limit_hint {
                        let _ = write!(out, ", limit_hint={lim}");
                    }
                    let _ = write!(
                        out,
                        ", rejected_index={index_name}({cost}), recheck_at_bind]"
                    );
                    return;
                }
                let _ = write!(
                    out,
                    "{pad}IndexScan [table={table_name}, index={index_name}, unique={is_unique}"
                );
                let keys = keys.to_string();
                if !keys.is_empty() {
                    let _ = write!(out, ", {keys}");
                }
                for part in also {
                    let _ = write!(out, ", or index={}, {}", part.index_name, part.keys);
                }
                let _ = write!(out, "{order}");
                let _ = write!(out, ", projection={projection:?}, row_id={include_row_id}");
                if !filters.is_empty() {
                    let fs: Vec<String> = filters.iter().map(ToString::to_string).collect();
                    let _ = write!(out, ", filters=[{}]", fs.join(" AND "));
                }
                if let Some(lim) = limit_hint {
                    let _ = write!(out, ", limit_hint={lim}");
                }
                if let Some(cost) = cost {
                    let _ = write!(out, ", {cost}");
                }
                if range_scan.is_some() {
                    out.push_str(", recheck_at_bind");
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
            SourceDesc::MultiwayJoin(mw) => {
                let inputs: Vec<String> = mw
                    .inputs
                    .iter()
                    .map(|i| format!("spool=#{}", i.spool_id))
                    .collect();
                let _ = write!(
                    out,
                    "{pad}MultiwayJoin [inputs=[{}], vars=[{}]",
                    inputs.join(", "),
                    mw.var_names.join(", ")
                );
                if !mw.predicates.is_empty() {
                    let preds: Vec<String> = mw
                        .predicates
                        .iter()
                        .map(|&(a, op, b)| {
                            format!("{} {} {}", mw.var_names[a], op.symbol(), mw.var_names[b])
                        })
                        .collect();
                    let _ = write!(out, ", var_predicates=[{}]", preds.join(" AND "));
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
                let _ = write!(out, "Project [cols={}", exprs.len());
                for expr in exprs.iter().filter(|e| e.has_udf()) {
                    let _ = write!(out, ", {expr}");
                }
                out.push(']');
            }
            OpDesc::TableFunc { kind, .. } => {
                let _ = write!(out, "TableFunc [{kind:?}]");
            }
            OpDesc::Negate => {
                let _ = write!(out, "Negate");
            }
            OpDesc::LimitOffset { limit, offset } => {
                let mut parts: Vec<String> = Vec::new();
                if let Some(limit) = limit {
                    parts.push(format!("limit={limit}"));
                }
                if let Some(offset) = offset {
                    parts.push(format!("offset={offset}"));
                }
                let _ = write!(out, "LimitOffset [{}]", parts.join(", "));
            }
            OpDesc::KeyedStateLookupJoin { target, kind, .. } => match target {
                RecursiveLookupTarget::KeyedState => {
                    let _ = write!(out, "KeyedStateLookupJoin [{kind:?}]");
                }
                RecursiveLookupTarget::MemberOld { index_slot } => {
                    let _ = write!(
                        out,
                        "KeyedStateLookupJoin [{kind:?}, target=old#{index_slot}]"
                    );
                }
                RecursiveLookupTarget::MemberNew { index_slot } => {
                    let _ = write!(
                        out,
                        "KeyedStateLookupJoin [{kind:?}, target=new#{index_slot}]"
                    );
                }
            },
            OpDesc::HashJoinProbe {
                join_id,
                kind,
                left_keys,
                cost,
                ..
            } => {
                let ks: Vec<String> = left_keys.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "HashJoin [#{join_id}, {kind:?}, probe_keys=[{}]{}]",
                    ks.join(", "),
                    explain_cost(cost)
                );
            }
            OpDesc::NestedLoopJoinProbe {
                nlj_id, kind, on, ..
            } => {
                let _ = write!(out, "NestedLoopJoin [#{nlj_id}, {kind:?}");
                if let Some(on) = on {
                    let _ = write!(out, ", on={on}");
                }
                out.push(']');
            }
            OpDesc::IndexNestedLoopJoin {
                kind,
                right_table_name,
                right_index_name,
                probe_exprs,
                cost,
                ..
            } => {
                let ps: Vec<String> = probe_exprs.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "IndexNestedLoopJoin [{kind:?}, table={right_table_name}, index={right_index_name}, probes=[{}]{}]",
                    ps.join(", "),
                    explain_cost(cost)
                );
            }
            OpDesc::TemporalJoinProbe {
                temporal_id,
                kind,
                left_keys,
                left_ts,
                residual_on,
                mode,
                ..
            } => {
                let ks: Vec<String> = left_keys.iter().map(ToString::to_string).collect();
                let _ = write!(
                    out,
                    "TemporalJoinProbe [#{temporal_id}, {kind:?}, dir=left_probe_right_build, key_prefix=[{}], ts={left_ts}",
                    ks.join(", ")
                );
                match mode {
                    TemporalJoinMode::Band(b) => {
                        let lo_op = if b.lower_inclusive { "<=" } else { "<" };
                        let hi_op = if b.upper_inclusive { "<=" } else { "<" };
                        let _ = write!(
                            out,
                            ", band=[{}us {lo_op} dt {hi_op} {}us], recheck={}",
                            b.lower_offset,
                            b.upper_offset,
                            residual_on.is_some()
                        );
                    }
                    TemporalJoinMode::Asof { tie_col_indices } => {
                        let _ = write!(
                            out,
                            ", asof=predecessor, tie=greatest_right_row({} cols)",
                            tie_col_indices.len()
                        );
                    }
                }
                out.push(']');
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
            SinkDesc::TemporalJoinBuild {
                temporal_id,
                right_keys,
                right_ts,
                mode,
                ..
            } => {
                let ks: Vec<String> = right_keys.iter().map(ToString::to_string).collect();
                let mode_tag = match mode {
                    TemporalJoinMode::Band(_) => "Band",
                    TemporalJoinMode::Asof { .. } => "Asof",
                };
                let _ = write!(
                    out,
                    "{pad}=> TemporalJoinBuildSink [#{temporal_id}, mode={mode_tag}, key_prefix=[{}], ts={right_ts}]",
                    ks.join(", ")
                );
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
                first_rows,
                ..
            } => {
                let _ = write!(
                    out,
                    "{pad}=> TopK [spool=#{spool_id}, keys={}, limit={limit}",
                    order_by.len()
                );
                if let Some(offset) = offset {
                    let _ = write!(out, ", offset={offset}");
                }
                if let Some(first) = first_rows {
                    let _ = writeln!(out, ", sorted_keys={}]", first.sorted);
                    let _ = writeln!(out, "{pad}   After {:.0} entries instead:", first.budget);
                    let mut other = String::new();
                    first.instead.fmt_explain(&mut other, indent + 2);
                    out.push_str(other.trim_end());
                } else {
                    out.push(']');
                }
            }
            SinkDesc::Window {
                spool_id,
                partition_by,
                order_by,
                funcs,
                most,
                ..
            } => {
                let first = match most {
                    Some(BoundExpr::Literal(most)) => format!(", first={}", format_value(most)),
                    Some(_) => ", first=$".into(),
                    None => String::new(),
                };
                let _ = write!(
                    out,
                    "{pad}=> Window [spool=#{spool_id}, partition={}, order={}, funcs={}, frames={:?}{first}]",
                    partition_by.len(),
                    order_by.len(),
                    funcs.len(),
                    funcs.iter().map(|wf| wf.frame).collect::<Vec<_>>()
                );
            }
            SinkDesc::RecursiveGroup(desc) => {
                if desc.variants.iter().any(|v| v.scan_state) {
                    let _ = writeln!(out, "{pad}[recurring scan O(|S|)/round]");
                }
                let members_str: Vec<String> = desc
                    .members
                    .iter()
                    .map(|m| {
                        format!(
                            "{}(mode={}, spool=#{})",
                            m.cte_name, m.mode, m.output_spool_id
                        )
                    })
                    .collect();
                let caps: Vec<String> = desc
                    .captured_outer_spools
                    .iter()
                    .map(|s| format!("#{s}"))
                    .collect();
                let stop: String = (desc.row_stops.iter())
                    .map(|stop| {
                        let offset = stop.offset.as_ref().map(|o| format!(" + {o}"));
                        let filter = stop.filter.as_ref().map(|f| format!(" where {f}"));
                        format!(
                            ", stop_after={}{}{}",
                            stop.limit,
                            offset.unwrap_or_default(),
                            filter.unwrap_or_default()
                        )
                    })
                    .collect();
                let _ = writeln!(
                    out,
                    "{pad}=> RecursiveGroup [members=[{}], captured=[{}], multi_row_indexes={}, variants={}{stop}]",
                    members_str.join(", "),
                    caps.join(", "),
                    desc.multi_row_indexes.len(),
                    desc.variants.len()
                );
                for m in &desc.members {
                    for (a_idx, anchor) in m.anchor_stages.iter().enumerate() {
                        let _ = writeln!(out, "{pad}  Anchor {}#{a_idx}:", m.cte_name);
                        anchor.fmt_explain(out, indent + 2);
                        out.push('\n');
                    }
                }
                for (v_idx, v) in desc.variants.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "{pad}  StepVariant #{v_idx} [target={}, label={}]:",
                        desc.members[v.target_member_idx].cte_name, v.label
                    );
                    v.step_plan.fmt_explain(out, indent + 2);
                    if let Some(adaptive) = &v.adaptive {
                        let tables: Vec<&str> = adaptive
                            .inner_tables
                            .iter()
                            .map(|t| t.name.as_str())
                            .collect();
                        let _ = writeln!(
                            out,
                            "\n{pad}  AdaptiveIndexVariant #{v_idx} [tables=[{}], label={}]:",
                            tables.join(", "),
                            adaptive.inlj.label
                        );
                        adaptive.inlj.step_plan.fmt_explain(out, indent + 2);
                    }
                    if v_idx + 1 < desc.variants.len() {
                        out.push('\n');
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::types::Value;

    #[test]
    fn selected_filter_chain_gathers_only_projected_values_and_guards_division() {
        use crate::sql::expr::BinaryOp;
        let col = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let binary = |left, op, right| {
            VecExpr::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            }
            .compile()
        };
        let lit = |v| VecExpr::Literal(Value::Int64(v));
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("s", DataType::VarChar, false),
        ]);
        let output_schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let rows = [0, 1, 0, 2, 3, 7, 9, 0]
            .into_iter()
            .map(|n| {
                vec![
                    BoundExpr::Literal(Value::Int64(n)),
                    BoundExpr::Literal(Value::VarChar("x".repeat(4096))),
                ]
            })
            .collect();
        let plan = PipelinePlan {
            num_spools: 0,
            num_hash_joins: 0,
            num_nljs: 0,
            num_temporal_joins: 0,
            stages: vec![],
            serial: true,
            output_schema: output_schema.clone(),
            final_stage: StreamingStageDesc {
                source: SourceDesc::Values {
                    rows,
                    output_schema: schema,
                },
                ops: vec![
                    OpDesc::Filter {
                        predicate: binary(col.clone(), BinaryOp::Ne, lit(0)),
                    },
                    OpDesc::Filter {
                        predicate: binary(
                            binary(lit(6), BinaryOp::Div, col.clone()),
                            BinaryOp::Gt,
                            lit(1),
                        ),
                    },
                    OpDesc::Project {
                        exprs: vec![col],
                        output_schema,
                        output_types: vec![DataType::Int64],
                    },
                ],
            },
        };
        let config = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancel = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancel);
        for baseline in [true, false] {
            let (out, p) = crate::exec::profile::measure(baseline, || {
                execute_pipeline_plan(&plan, &ctx).unwrap()
            });
            assert_eq!(batch_values(&out), [1, 2, 3]);
            eprintln!("filter chain reference={baseline} {p:?}");
            if baseline {
                assert_eq!(p.calls["output_filter"], 2);
            } else {
                assert_eq!(p.calls["arrow_cmp"], 2);
                assert_eq!(p.bytes["operand_gather"], 5 * 8);
                assert_eq!(p.bytes["selected_output"], 3 * 8);
                assert_eq!(p.calls["selected_output"], 1);
            }
        }
    }

    /// Values of each independent breaker stage, with duplicates for `DISTINCT` to collapse.
    const STAGE_INPUTS: [[i64; 3]; 3] = [[1, 1, 2], [3, 4, 4], [5, 5, 6]];

    /// Three independent `DISTINCT` breaker stages over literal rows, feeding a final stage
    /// that concatenates all three spools. This is the plan shape of
    /// `WITH a AS (SELECT DISTINCT ...), b AS (...), c AS (...) SELECT ... FROM a, b, c`.
    fn three_breaker_plan() -> PipelinePlan {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let stages = STAGE_INPUTS
            .iter()
            .enumerate()
            .map(|(i, vals)| PipelineStageDesc {
                name: format!("distinct{i}"),
                stage: StreamingStageDesc::from_source(SourceDesc::Values {
                    rows: vals
                        .iter()
                        .map(|v| vec![BoundExpr::Literal(Value::Int64(*v))])
                        .collect(),
                    output_schema: Arc::clone(&schema),
                }),
                sink: SinkDesc::Distinct {
                    spool_id: i,
                    schema: Arc::clone(&schema),
                },
            })
            .collect();
        let branches = (0..STAGE_INPUTS.len())
            .map(|spool_id| {
                StreamingStageDesc::from_source(SourceDesc::Spool {
                    spool_id,
                    ordered: false,
                })
            })
            .collect();
        PipelinePlan {
            num_spools: STAGE_INPUTS.len(),
            num_hash_joins: 0,
            num_nljs: 0,
            num_temporal_joins: 0,
            stages,
            final_stage: StreamingStageDesc::from_source(SourceDesc::Concat { branches }),
            output_schema: schema,
            serial: false,
        }
    }

    /// Single-column `Int64` rows materialized in a sealed spool buffer.
    fn spool_values(buf: &SpoolBuffer) -> Vec<i64> {
        let mut rows = Vec::new();
        for b in buf.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(v)] => *v,
                other => panic!("unexpected spool row {other:?}"),
            })
            .collect()
    }

    fn batch_values(batches: &[ExecBatch]) -> Vec<i64> {
        let mut rows = Vec::new();
        for b in batches {
            b.append_rows(&mut rows).unwrap();
        }
        rows.iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(v)] => *v,
                other => panic!("unexpected output row {other:?}"),
            })
            .collect()
    }

    /// `RuntimeState` owns one `Arc` clone of every spool for the whole execution, and a live
    /// stage's sink owns a second one. So `strong_count == 1` for every spool between stages
    /// proves each breaker stage's pipeline was dropped before the next one was built, i.e.
    /// peak runtime retention is one stage rather than the sum of all of them.
    #[test]
    fn upstream_breaker_stages_are_dropped_before_the_next_is_built() {
        let plan = three_breaker_plan();
        let cfg = ExecutionConfig {
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let rt = RuntimeState::new(&plan);

        for (i, spool) in rt.spools.iter().enumerate() {
            assert_eq!(
                Arc::strong_count(spool),
                1,
                "spool #{i} before any stage ran"
            );
        }

        let expected = [vec![1, 2], vec![3, 4], vec![5, 6]];
        let required = RequiredProducers::new(&plan);
        for (i, st) in plan.stages.iter().enumerate() {
            rt.run_upstream_stage(st, plan.serial, &required, &ctx)
                .unwrap();
            for (j, spool) in rt.spools.iter().enumerate() {
                assert_eq!(
                    Arc::strong_count(spool),
                    1,
                    "spool #{j} still has a live pipeline reference after stage #{i}"
                );
            }
            // Sealed (non-empty `batches()` is only observable after `seal`) and carrying the
            // distinct rows, so a restructure that drops state but breaks execution fails here.
            assert_eq!(
                spool_values(&rt.spools[i]),
                expected[i],
                "stage #{i} output"
            );
            for (j, later) in rt.spools.iter().enumerate().skip(i + 1) {
                assert!(later.batches().is_empty(), "spool #{j} ran too early");
            }
        }
    }

    #[test]
    fn grace_hash_join_reuses_build_across_concat_branches() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("right_k", DataType::Int64, false),
        ]);
        let key = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let values = |range: std::ops::Range<i64>| SourceDesc::Values {
            rows: range
                .map(|k| vec![BoundExpr::Literal(Value::Int64(k))])
                .collect(),
            output_schema: Arc::clone(&schema),
        };
        let branch = |k| StreamingStageDesc {
            source: values(k..k + 1),
            ops: vec![OpDesc::HashJoinProbe {
                join_id: 0,
                kind: JoinKind::Inner,
                left_keys: vec![key.clone()],
                residual_on: None,
                combined_schema: Arc::clone(&output),
                output_schema: Arc::clone(&output),
                cost: None,
            }],
        };
        let plan = PipelinePlan {
            num_spools: 0,
            num_hash_joins: 1,
            num_nljs: 0,
            num_temporal_joins: 0,
            stages: vec![PipelineStageDesc {
                name: "build".into(),
                stage: StreamingStageDesc::from_source(values(0..2000)),
                sink: SinkDesc::HashJoinBuild {
                    join_id: 0,
                    right_schema: Arc::clone(&schema),
                    right_keys: vec![key.clone()],
                    null_safe: vec![false],
                },
            }],
            final_stage: StreamingStageDesc::from_source(SourceDesc::Concat {
                branches: vec![branch(0), branch(1)],
            }),
            output_schema: output,
            serial: false,
        };
        plan.validate().unwrap();
        use crate::exec::keys::JoinKeys;
        let choose = |keys: &[VecExpr], null_safe: &[bool]| {
            JoinKeys::choose(&plan, 0, &schema, keys, null_safe)
        };
        assert_eq!(
            choose(std::slice::from_ref(&key), &[true]),
            JoinKeys::Encoded
        );
        assert_eq!(
            choose(&[key.clone(), key.clone()], &[false, false]),
            JoinKeys::Encoded
        );
        assert_eq!(
            choose(&[VecExpr::Literal(Value::Int64(1))], &[false]),
            JoinKeys::Encoded
        );
        // An apparent Int64 expression cannot override a different physical
        // type in just one of the nested probe schemas.
        let mut mixed = plan.clone();
        let SourceDesc::Concat { branches } = &mut mixed.final_stage.source else {
            unreachable!()
        };
        let OpDesc::HashJoinProbe {
            combined_schema, ..
        } = &mut branches[1].ops[0]
        else {
            unreachable!()
        };
        *combined_schema = arrow_schema_from_types(&[
            ("left_k", DataType::Float64, false),
            ("right_k", DataType::Int64, false),
        ]);
        assert_eq!(
            JoinKeys::choose(&mixed, 0, &schema, std::slice::from_ref(&key), &[false]),
            JoinKeys::Encoded
        );
        let cfg = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            worker_threads: 2,
            target_batch_size: 128,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        for uncertain in [false, true] {
            let mut plan = plan.clone();
            if uncertain {
                let SourceDesc::Concat { branches } = &mut plan.final_stage.source else {
                    unreachable!()
                };
                let OpDesc::HashJoinProbe { left_keys, .. } = &mut branches[1].ops[0] else {
                    unreachable!()
                };
                left_keys[0] = VecExpr::Param { index: 0 };
            }
            let candidate = RuntimeState::new(&plan);
            assert_eq!(
                candidate.hash_joins[0].as_ref().unwrap().strategy,
                if uncertain {
                    crate::exec::keys::JoinKeys::Encoded
                } else {
                    crate::exec::keys::JoinKeys::Fixed { build: 0 }
                }
            );
            // The smaller typed table fits at 128 KiB. Force the original
            // representation to keep the Grace replay coverage at this cap.
            let (rt, _) = crate::exec::profile::measure(true, || RuntimeState::new(&plan));
            let (_source, _ops) = rt.prepare_final_stage(&plan, false, &ctx).unwrap();
            let build = rt.hash_joins[0].as_ref().unwrap();
            assert!(build.is_spilled());
            assert_eq!(build.has_ordered_build_run(), uncertain);
        }
        for encoded in [true, false] {
            let (mut iter, _) = crate::exec::profile::measure(encoded, || {
                open_pipeline_plan_stream(&plan, &ctx).unwrap()
            });
            assert_eq!(ctx.spill_manager().active_file_count() > 0, encoded);

            let mut rows = Vec::new();
            while let Some(batch) = iter.next_batch(&ctx).unwrap() {
                batch.append_rows(&mut rows).unwrap();
            }
            assert_eq!(
                rows,
                [
                    vec![Value::Int64(0), Value::Int64(0)],
                    vec![Value::Int64(1), Value::Int64(1)],
                ]
            );
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    /// The descriptor-level marking pass must still discover all three breaker stages, and
    /// the whole plan must execute with every stage's pipeline released on return.
    #[test]
    fn prepare_final_stage_runs_every_required_breaker_once() {
        let plan = three_breaker_plan();
        let cfg = ExecutionConfig {
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let rt = RuntimeState::new(&plan);
        let (source, ops) = rt.prepare_final_stage(&plan, false, &ctx).unwrap();
        for (i, spool) in rt.spools.iter().enumerate() {
            assert_eq!(
                spool_values(spool),
                [[1, 2], [3, 4], [5, 6]][i],
                "spool #{i}"
            );
        }

        let out = Arc::new(ResultBuffer::new());
        let final_pipe = Pipeline::new(
            "final",
            source,
            ops,
            BoxedSink::new(ResultSink::new(Arc::clone(&out))),
        );
        execute_pipeline(&final_pipe, &ctx).unwrap();
        let mut rows = batch_values(&out.take_batches());
        rows.sort_unstable();
        assert_eq!(rows, vec![1, 2, 3, 4, 5, 6]);
    }

    // =====================================================================
    // PipelinePlan::validate
    // =====================================================================

    /// Single `Int64` column shared by every hand-built validation plan.
    fn x_schema() -> SchemaRef {
        arrow_schema_from_types(&[("x", DataType::Int64, false)])
    }

    fn values_source(vals: &[i64], schema: &SchemaRef) -> SourceDesc {
        SourceDesc::Values {
            rows: vals
                .iter()
                .map(|v| vec![BoundExpr::Literal(Value::Int64(*v))])
                .collect(),
            output_schema: Arc::clone(schema),
        }
    }

    fn spool_stage(spool_id: usize) -> StreamingStageDesc {
        StreamingStageDesc::from_source(SourceDesc::Spool {
            spool_id,
            ordered: false,
        })
    }

    /// `Values -> Distinct(spool_id)`: the simplest spool-writing breaker stage.
    fn distinct_stage(name: &str, spool_id: usize, schema: &SchemaRef) -> PipelineStageDesc {
        PipelineStageDesc {
            name: name.to_string(),
            stage: StreamingStageDesc::from_source(values_source(&[1, 1, 2], schema)),
            sink: SinkDesc::Distinct {
                spool_id,
                schema: Arc::clone(schema),
            },
        }
    }

    fn hash_join_build_stage(join_id: usize, schema: &SchemaRef) -> PipelineStageDesc {
        PipelineStageDesc {
            name: format!("hash_join_build_{join_id}"),
            stage: StreamingStageDesc::from_source(values_source(&[1], schema)),
            sink: SinkDesc::HashJoinBuild {
                join_id,
                right_schema: Arc::clone(schema),
                right_keys: Vec::new(),
                null_safe: Vec::new(),
            },
        }
    }

    fn hash_join_probe(join_id: usize, schema: &SchemaRef) -> OpDesc {
        OpDesc::HashJoinProbe {
            join_id,
            kind: JoinKind::Inner,
            left_keys: Vec::new(),
            residual_on: None,
            combined_schema: Arc::clone(schema),
            output_schema: Arc::clone(schema),
            cost: None,
        }
    }

    fn nlj_build_stage(nlj_id: usize, schema: &SchemaRef) -> PipelineStageDesc {
        PipelineStageDesc {
            name: format!("nlj_build_{nlj_id}"),
            stage: StreamingStageDesc::from_source(values_source(&[1], schema)),
            sink: SinkDesc::NestedLoopJoinBuild {
                nlj_id,
                right_schema: Arc::clone(schema),
            },
        }
    }

    fn nlj_probe(nlj_id: usize, schema: &SchemaRef) -> OpDesc {
        OpDesc::NestedLoopJoinProbe {
            nlj_id,
            kind: JoinKind::Cross,
            on: None,
            combined_schema: Arc::clone(schema),
            output_schema: Arc::clone(schema),
        }
    }

    fn plan_of(
        (num_spools, num_hash_joins, num_nljs): (usize, usize, usize),
        stages: Vec<PipelineStageDesc>,
        final_stage: StreamingStageDesc,
    ) -> PipelinePlan {
        PipelinePlan {
            num_spools,
            num_hash_joins,
            num_nljs,
            num_temporal_joins: 0,
            stages,
            final_stage,
            output_schema: x_schema(),
            serial: false,
        }
    }

    /// `validate` must always report a precise [`Error::SqlPlan`] instead of panicking.
    fn validate_err(plan: &PipelinePlan) -> String {
        match plan.validate() {
            Err(Error::SqlPlan(msg)) => msg,
            other => panic!("expected Error::SqlPlan, got {other:?}"),
        }
    }

    /// Without validation this plan reaches `self.hash_joins[0].as_ref().unwrap()` in
    /// `build_ops` and panics inside the user's query.
    #[test]
    fn validate_rejects_a_hash_join_probe_with_no_build_sink() {
        let schema = x_schema();
        // Two joins are declared but only join #0 is built, so stage #1 probes nothing.
        let mut probe = StreamingStageDesc::from_source(values_source(&[1], &schema));
        probe.ops.push(hash_join_probe(1, &schema));
        let stages = vec![
            hash_join_build_stage(0, &schema),
            PipelineStageDesc {
                name: "distinct0".into(),
                stage: probe,
                sink: SinkDesc::Distinct {
                    spool_id: 0,
                    schema: Arc::clone(&schema),
                },
            },
        ];
        let plan = plan_of((1, 2, 0), stages, spool_stage(0));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #1 'distinct0' probes hash join #1 built by no stage"
        );
    }

    #[test]
    fn validate_rejects_a_nested_loop_join_probe_with_no_build_sink() {
        let schema = x_schema();
        let mut final_stage = StreamingStageDesc::from_source(values_source(&[1], &schema));
        final_stage.ops.push(nlj_probe(0, &schema));
        let plan = plan_of((0, 0, 1), Vec::new(), final_stage);
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan final stage probes nested-loop join #0 built by no stage"
        );
    }

    /// Without validation `mark_source_required` indexes `required.spools[5]` out of bounds.
    #[test]
    fn validate_rejects_an_out_of_range_spool_source_id() {
        let schema = x_schema();
        let stages = vec![distinct_stage("distinct0", 0, &schema)];
        let plan = plan_of((1, 0, 0), stages, spool_stage(5));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan final stage reads spool #5 but the plan declares only 1 of them"
        );
    }

    /// Without validation `RuntimeState::new` / `build_sink` index `self.spools[3]` out of
    /// bounds.
    #[test]
    fn validate_rejects_an_out_of_range_spool_sink_id() {
        let schema = x_schema();
        let stages = vec![distinct_stage("distinct3", 3, &schema)];
        let plan = plan_of((1, 0, 0), stages, spool_stage(0));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #0 'distinct3' writes spool #3 but the plan declares only 1 \
             of them"
        );
    }

    #[test]
    fn validate_rejects_an_out_of_range_hash_join_probe_id() {
        let schema = x_schema();
        let mut final_stage = StreamingStageDesc::from_source(values_source(&[1], &schema));
        final_stage.ops.push(hash_join_probe(2, &schema));
        let plan = plan_of(
            (0, 1, 0),
            vec![hash_join_build_stage(0, &schema)],
            final_stage,
        );
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan final stage probes hash join #2 but the plan declares only 1 of them"
        );
    }

    /// A spool read by a stage that runs before its writer sees an unsealed buffer, so the
    /// reader silently produces no rows. Ordering is part of the invariant.
    #[test]
    fn validate_rejects_a_reader_stage_placed_before_its_writer() {
        let schema = x_schema();
        let reader = PipelineStageDesc {
            name: "cte_spool_1".into(),
            stage: spool_stage(0),
            sink: SinkDesc::CteSpool { spool_id: 1 },
        };
        let stages = vec![reader, distinct_stage("distinct0", 0, &schema)];
        let plan = plan_of((2, 0, 0), stages, spool_stage(1));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #0 'cte_spool_1' reads spool #0 written by stage #1, which \
             does not run before it"
        );
    }

    /// A stage probing a join built by itself or later would read a half-built hash table.
    #[test]
    fn validate_rejects_a_probe_stage_placed_before_its_build() {
        let schema = x_schema();
        let mut probe = StreamingStageDesc::from_source(values_source(&[1], &schema));
        probe.ops.push(nlj_probe(0, &schema));
        let stages = vec![
            PipelineStageDesc {
                name: "distinct0".into(),
                stage: probe,
                sink: SinkDesc::Distinct {
                    spool_id: 0,
                    schema: Arc::clone(&schema),
                },
            },
            nlj_build_stage(0, &schema),
        ];
        let plan = plan_of((1, 0, 1), stages, spool_stage(0));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #0 'distinct0' probes nested-loop join #0 built by stage #1, \
             which does not run before it"
        );
    }

    /// Two writers would both `push_batches` into the same buffer, doubling its rows.
    #[test]
    fn validate_rejects_two_stages_writing_the_same_spool() {
        let schema = x_schema();
        let stages = vec![
            distinct_stage("distinct0", 0, &schema),
            distinct_stage("distinct0_dup", 0, &schema),
        ];
        let plan = plan_of((1, 0, 0), stages, spool_stage(0));
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #1 'distinct0_dup' writes spool #0 already written by stage #0"
        );
    }

    #[test]
    fn validate_rejects_two_stages_building_the_same_hash_join() {
        let schema = x_schema();
        let mut final_stage = StreamingStageDesc::from_source(values_source(&[1], &schema));
        final_stage.ops.push(hash_join_probe(0, &schema));
        let stages = vec![
            hash_join_build_stage(0, &schema),
            hash_join_build_stage(0, &schema),
        ];
        let plan = plan_of((0, 1, 0), stages, final_stage);
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan stage #1 'hash_join_build_0' builds hash join #0 already built by \
             stage #0"
        );
    }

    /// A declared-but-unwritten spool is rejected even when nothing reads it: it means the
    /// counts and the stage list disagree.
    #[test]
    fn validate_rejects_a_declared_spool_with_no_writer() {
        let schema = x_schema();
        let plan = plan_of(
            (1, 0, 0),
            Vec::new(),
            StreamingStageDesc::from_source(values_source(&[1], &schema)),
        );
        assert_eq!(
            validate_err(&plan),
            "PipelinePlan declares spool #0 but it is written by no stage"
        );
    }

    /// One spool read by two later stages *and* by the final stage, which concatenates all
    /// three: readers are unrestricted as long as every one of them runs after the writer.
    #[test]
    fn validate_accepts_a_spool_shared_by_several_readers_and_the_final_stage() {
        let schema = x_schema();
        let mut stages = vec![distinct_stage("distinct0", 0, &schema)];
        for spool_id in [1, 2] {
            stages.push(PipelineStageDesc {
                name: format!("cte_spool_{spool_id}"),
                stage: spool_stage(0),
                sink: SinkDesc::CteSpool { spool_id },
            });
        }
        let branches = (0..3).map(spool_stage).collect();
        let plan = plan_of(
            (3, 0, 0),
            stages,
            StreamingStageDesc::from_source(SourceDesc::Concat { branches }),
        );
        plan.validate().unwrap();
        // The `Concat` recursion must actually inspect the branches: breaking one branch id
        // has to be caught.
        let mut broken = plan.clone();
        let SourceDesc::Concat { branches } = &mut broken.final_stage.source else {
            panic!("expected a Concat final stage");
        };
        branches[1] = spool_stage(7);
        assert_eq!(
            validate_err(&broken),
            "PipelinePlan final stage reads spool #7 but the plan declares only 3 of them"
        );
    }

    /// Build stages feeding both a later upstream stage and the final stage.
    #[test]
    fn validate_accepts_joins_probed_by_later_stages_and_the_final_stage() {
        let schema = x_schema();
        let mut probe = StreamingStageDesc::from_source(values_source(&[1], &schema));
        probe.ops.push(hash_join_probe(0, &schema));
        probe.ops.push(nlj_probe(0, &schema));
        let stages = vec![
            hash_join_build_stage(0, &schema),
            nlj_build_stage(0, &schema),
            PipelineStageDesc {
                name: "distinct0".into(),
                stage: probe,
                sink: SinkDesc::Distinct {
                    spool_id: 0,
                    schema: Arc::clone(&schema),
                },
            },
        ];
        let mut final_stage = spool_stage(0);
        final_stage.ops.push(hash_join_probe(0, &schema));
        let plan = plan_of((1, 1, 1), stages, final_stage);
        plan.validate().unwrap();
    }

    /// The plan shape exercised by the execution tests above must validate.
    #[test]
    fn validate_accepts_the_three_breaker_plan() {
        three_breaker_plan().validate().unwrap();
    }

    /// `F-008`: `StageAsSource` sub-slices its input so an amplifying operator inside a
    /// `Concat` branch cannot buffer an unbounded number of output batches.
    ///
    /// The invariant is **not** a fixed constant — the bound is adaptive
    /// (`StageStepperState::input_chunk_rows`, seeded from `INITIAL_AMPLIFYING_CHUNK_ROWS` and
    /// then rescaled from observed fan-out). What must hold is that peak buffering depends only
    /// on the chunk size, **not on the size of the input**: without sub-slicing a single pulled
    /// batch of `n` rows would buffer `n * FANOUT` batches at once, so peak depth would grow
    /// linearly with `n`. This test therefore drives the same branch over an 8x larger input and
    /// asserts the peak does not grow, which is the property that actually bounds memory.
    #[test]
    fn stage_as_source_buffering_is_bounded_independently_of_input_size() {
        /// Emits `FANOUT` single-row batches per input row.
        struct FanOutOp;
        const FANOUT: usize = 64;

        impl VectorizedOp for FanOutOp {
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
                let schema = batch.schema();
                let col = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .expect("Int64 column");
                for &v in col.values() {
                    for _ in 0..FANOUT {
                        let rb = crate::exec::batch::rows_to_record_batch(
                            &schema,
                            &[vec![Value::Int64(v)]],
                        )?;
                        if !emit(ExecBatch::new(rb))? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }

            fn can_amplify(&self) -> bool {
                true
            }
        }

        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let cfg = ExecutionConfig {
            worker_threads: 1,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // Drain the adapter completely, returning (rows produced, peak buffered depth).
        let drain = |rows: usize| -> (usize, usize) {
            let vals: Vec<i64> = (0..rows as i64).collect();
            let adapter = StageAsSource {
                source: BoxedSource::new(
                    crate::exec::pipeline::scan::ValuesSource::build(
                        &vals
                            .iter()
                            .map(|v| vec![BoundExpr::Literal(Value::Int64(*v))])
                            .collect::<Vec<_>>(),
                        &schema,
                        &ctx,
                    )
                    .unwrap(),
                ),
                ops: vec![BoxedOp::new(FanOutOp)],
                grant: None,
            };
            let mut local = adapter.init_local(&ctx).unwrap();
            let mut peak = local.buffered_len();
            let mut produced = 0usize;
            while let Some(batch) = adapter.next_batch(&mut local, &ctx).unwrap() {
                produced += batch.num_rows();
                peak = peak.max(local.buffered_len());
            }
            (produced, peak)
        };

        let (rows_small, peak_small) = drain(64);
        let (rows_large, peak_large) = drain(64 * 8);

        // Completeness first: a bound that silently drops rows would be worthless.
        assert_eq!(rows_small, 64 * FANOUT);
        assert_eq!(rows_large, 64 * 8 * FANOUT);

        // The discriminating assertion. A source batch is `target_batch_size` rows, so pushing
        // one straight through this operator would buffer `target_batch_size * FANOUT` batches
        // at once. Sub-slicing instead feeds the operator `INITIAL_AMPLIFYING_CHUNK_ROWS` rows
        // at a time, so the peak must land well under that. Measured: 1023 with sub-slicing
        // versus 4095 with it disabled, so a halfway bound separates the two cleanly.
        let unsliced_worst_case = cfg.target_batch_size * FANOUT;
        assert!(
            peak_large < unsliced_worst_case / 2,
            "expected sub-slicing to hold buffering well below the un-sliced worst case of {unsliced_worst_case} batches, got {peak_large}"
        );

        // Secondary property: peak is a function of the chunk size, so 8x the input does not
        // raise it. The source's own batching also bounds this, so it is not sufficient alone --
        // hence the absolute bound above.
        assert_eq!(
            peak_large, peak_small,
            "peak buffered depth must not grow with input size (small={peak_small}, large={peak_large})"
        );
    }
}
