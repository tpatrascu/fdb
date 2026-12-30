//! From a bound query to the [`PipelinePlan`] that runs it: vectorized push pipelines, `IndexScan`,
//! `IndexNestedLoopJoin` and CTE spooling. What a statement needs besides is in
//! `sql/statement_plan.rs` of `fdb`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};

use crate::error::{Error, Result};
use crate::exec::join_core::{Comparison, resolve_join_key_pair};
use crate::exec::pipeline::agg::VecAggSpec;
use crate::exec::pipeline::join::{BandBounds, TemporalJoinMode};
use crate::exec::pipeline::plan::{
    OpDesc, PipelinePlan, PipelineStageDesc, RecursiveLookupTarget, SinkDesc, SourceDesc,
    StreamingStageDesc,
};
use crate::exec::pipeline::recursive::{
    AdaptiveInnerTable, AdaptiveStepDesc, MultiRowIndexSpec, RecMemberDriverDesc,
    RecursiveGroupDriverDesc, RowStopLimit, StepExternalSpool, StepVariantDesc,
};
pub use crate::exec::pipeline::scan::RowIdBounds;
use crate::exec::pipeline::sort::SortKeySpec;
use crate::exec::pipeline::window::VecWindowFunc;
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::{AggKind, BoundQuery, CteId, JoinKind};
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::sql::ir::lower::lower_query;
use crate::sql::ir::{
    ColId, JoinEqKey, MirExpr, MirRowIdBounds, NodeId, PlanGraph, RangeJoinMode, RangeJoinPred,
    RecursiveSelfRole, RecursiveStepBranchSplit, RelNode, TableColRef,
};
use crate::sql::opt;
use crate::sql::opt::stats::{ForcedJoin, TableStatsProvider};
use crate::sql::types::ColumnMeta;
use crate::types::{DataType, IndexDef, IndexId, TableId, TableSchema, Value};

// The paths from before there was a file for statements.

/// What the planner looks up besides statistics.
pub trait PlanCatalog: TableStatsProvider {
    fn table_schema(&self, id: TableId) -> Result<TableSchema>;

    fn list_indexes(&self, _id: TableId) -> Result<Vec<IndexDef>> {
        Ok(Vec::new())
    }

    /// The columns of a materialized view, `None` if it is not registered anymore.
    fn view_columns(&self, _name: &str, _registration_id: u64) -> Option<Vec<ColumnMeta>> {
        None
    }
}

/// What a plan was made for. If one of these has changed, the plan is not valid anymore.
#[derive(Debug, Clone, Default)]
pub struct PlanStamps {
    /// All bound identities, even if an optimization removes the last use.
    pub functions: Vec<crate::exec::udf::FunctionId>,
    /// One entry per live call site, carrying its bound authorization context for pre-wake.
    pub live_functions: Vec<crate::exec::udf::UdfCall>,
    /// Tables with the version of their schema.
    pub tables: Vec<(TableId, u32)>,
    /// Materialized views with the ID of their registration.
    pub views: Vec<(String, u64)>,
    /// Indexes with their tables.
    pub indexes: Vec<(IndexId, TableId)>,
}

impl PlanStamps {
    #[doc(hidden)]
    pub fn add_function(&mut self, id: crate::exec::udf::FunctionId) {
        if !self.functions.contains(&id) {
            self.functions.push(id);
        }
    }

    #[doc(hidden)]
    pub fn add_live_function(&mut self, func: crate::exec::udf::UdfCall) {
        self.add_function(func.0.id);
        self.live_functions.push(func);
    }

    #[doc(hidden)]
    pub fn add_scalar(&mut self, expr: &crate::sql::expr::BoundExpr) {
        expr.visit_nodes(&mut |node| {
            if let crate::sql::expr::BoundExpr::Udf { func, .. } = node {
                self.add_live_function(func.clone());
            }
        });
    }
    #[doc(hidden)]
    pub fn add_table(&mut self, tid: TableId, ver: u32) {
        if !self.tables.iter().any(|&(t, _)| t == tid) {
            self.tables.push((tid, ver));
        }
    }

    fn add_view(&mut self, name: String, reg_id: u64) {
        if !self.views.iter().any(|(n, r)| n == &name && *r == reg_id) {
            self.views.push((name, reg_id));
        }
    }

    #[doc(hidden)]
    pub fn add_index(&mut self, iid: IndexId, tid: TableId) {
        push_index_stamp(&mut self.indexes, iid, tid);
    }

    /// The tables and views that `graph` reads.
    #[doc(hidden)]
    pub fn add_graph(&mut self, graph: &PlanGraph) {
        let Ok(topo) = graph.topological_order() else {
            return;
        };
        for id in topo {
            match graph.node(id) {
                RelNode::Scan {
                    table_id,
                    schema_version,
                    ..
                } => self.add_table(*table_id, *schema_version),
                RelNode::ViewScan {
                    view_name,
                    registration_id,
                    ..
                } => self.add_view(view_name.clone(), *registration_id),
                _ => {}
            }
        }
    }

    #[doc(hidden)]
    pub fn add_all(&mut self, other: Self) {
        for id in other.functions {
            self.add_function(id);
        }
        self.live_functions.extend(other.live_functions);
        for (tid, ver) in other.tables {
            self.add_table(tid, ver);
        }
        for (name, reg_id) in other.views {
            self.add_view(name, reg_id);
        }
        for (iid, tid) in other.indexes {
            self.add_index(iid, tid);
        }
    }
}

fn push_index_stamp(index_stamps: &mut Vec<(IndexId, TableId)>, iid: IndexId, tid: TableId) {
    if !index_stamps.iter().any(|&(i, _)| i == iid) {
        index_stamps.push((iid, tid));
    }
}

/// A plan that returns the rows of a query.
#[derive(Debug, Clone)]
pub struct QueryPlan {
    pub plan: PipelinePlan,
    /// With the types that the plan returns, which can differ from those of the bound query.
    pub output_columns: Vec<ColumnMeta>,
    pub stamps: PlanStamps,
}

/// Optimize and plan a bound query. Without `optimize_enabled`, only subqueries are decorrelated.
pub fn plan_query(
    catalog: &dyn PlanCatalog,
    query: &BoundQuery,
    optimize_enabled: bool,
) -> Result<QueryPlan> {
    optimize_query(catalog, query, optimize_enabled)?.plan(catalog)
}

/// The first half of [`plan_query`], for a caller that may not need the second.
#[derive(Debug)]
#[doc(hidden)]
pub struct OptimizedQuery {
    pub graph: PlanGraph,
    /// As bound, not yet with the types of `graph`.
    pub output_columns: Vec<ColumnMeta>,
    /// Of the tables and views. Planning adds the indexes.
    pub stamps: PlanStamps,
    optimize_enabled: bool,
}

#[doc(hidden)]
pub fn optimize_query(
    catalog: &dyn PlanCatalog,
    query: &BoundQuery,
    optimize_enabled: bool,
) -> Result<OptimizedQuery> {
    let mut stamps = PlanStamps::default();
    let raw = lower_query(query)?;
    // Collect stamps from the raw graph too so prepared statement invalidation still triggers
    // even if constant folding / Empty propagation eliminated a table scan!
    stamps.add_graph(&raw);
    let graph = if optimize_enabled {
        opt::optimize(raw, catalog)?
    } else {
        opt::decorrelate_only(raw)?
    };
    stamps.add_graph(&graph);
    if let Some(bindings) = &query.bindings {
        for id in bindings.all_function_ids() {
            stamps.add_function(id);
        }
    }
    if !stamps.functions.is_empty() || query.bindings.as_ref().is_some_and(|b| !b.views.is_empty())
    {
        for id in graph.topological_order()? {
            opt::stats::node_any_expr(graph.node(id), |expr| {
                expr.any(|e| {
                    if let MirExpr::Udf { func, .. } = e {
                        stamps.add_live_function(func.clone());
                    }
                    false
                })
            });
        }
    }
    Ok(OptimizedQuery {
        graph,
        output_columns: query.output_columns.clone(),
        stamps,
        optimize_enabled,
    })
}

/// Replan the input in the original binding, retaining even columns hidden by
/// projections above the TopK. A selected index goes through the indexed seed
/// reader instead, which can abandon a probe after concurrent index DDL.
#[doc(hidden)]
pub fn prefix_plan(
    graph: &PlanGraph,
    node: NodeId,
    count: usize,
    catalog: &dyn PlanCatalog,
) -> Result<Option<PipelinePlan>> {
    let mut graph = graph.clone();
    graph.root = node;
    let RelNode::TopK {
        limit,
        offset,
        order_by,
        ..
    } = graph.node_mut(node)
    else {
        return Ok(None);
    };
    if order_by.is_empty() {
        return Ok(None);
    }
    let Ok(count) = i64::try_from(count) else {
        return Ok(None);
    };
    *limit = Some(MirExpr::Literal(Value::Int64(count)));
    *offset = None;
    graph.output_cols = graph.compute_output_schemas()?[node.0 as usize].clone();
    let (plan, indexes) = lower_graph_to_pipeline_plan(catalog, &graph, true)?;
    Ok(indexes.is_empty().then_some(plan))
}

impl OptimizedQuery {
    pub fn plan(mut self, catalog: &dyn PlanCatalog) -> Result<QueryPlan> {
        let (plan, indexes) =
            lower_graph_to_pipeline_plan(catalog, &self.graph, self.optimize_enabled)?;
        self.stamps.indexes = indexes;
        // Reconcile the bind-time column metadata with the types the pipeline actually emits.
        // The optimizer inserts coercing `Cast`s (`ir::lower::coerce_branch`) and constant-folds,
        // so a column's post-optimizer graph type can differ from the type the binder inferred.
        // The graph type wins, because it is what `ProjectOp` builds the output arrays from:
        // leaving the stale declared type in place would make `SqlResult::Query`'s rows disagree
        // with their own `columns` metadata.
        Ok(QueryPlan {
            plan,
            output_columns: reconcile_output_columns(self.output_columns, &self.graph),
            stamps: self.stamps,
        })
    }
}

/// Replace each declared output column type with the post-optimizer graph type it is produced
/// from, keeping the bind-time names and nullability.
fn reconcile_output_columns(mut columns: Vec<ColumnMeta>, graph: &PlanGraph) -> Vec<ColumnMeta> {
    debug_assert_eq!(
        columns.len(),
        graph.output_cols.len(),
        "bind-time output column count must match the plan graph's output columns"
    );
    for (col, &cid) in columns.iter_mut().zip(&graph.output_cols) {
        col.data_type = graph.col_info(cid).data_type;
    }
    columns
}

/// `(spool, spool columns read)` when `stage` only reads a spool through column renames.
fn spool_projection(stage: &StreamingStageDesc, width: usize) -> Option<(usize, Vec<usize>)> {
    let SourceDesc::Spool { spool_id, .. } = stage.source else {
        return None;
    };
    let mut projection: Option<Vec<usize>> = None;
    for op in &stage.ops {
        let OpDesc::Project { exprs, .. } = op else {
            return None;
        };
        let mut next = Vec::with_capacity(exprs.len());
        for e in exprs {
            let VecExpr::Column { index, .. } = e else {
                return None;
            };
            next.push(match &projection {
                Some(prev) => *prev.get(*index)?,
                None => *index,
            });
        }
        projection = Some(next);
    }
    let projection = projection.unwrap_or_else(|| (0..width).collect());
    (projection.len() == width).then_some((spool_id, projection))
}

/// Whether `id` is a self-reference below projections and filters only.
fn is_self_ref_chain(graph: &PlanGraph, mut id: NodeId) -> bool {
    loop {
        match graph.node(id) {
            RelNode::Project { input, .. } | RelNode::Filter { input, .. } => id = *input,
            node => return matches!(node, RelNode::RecursiveSelfRef { .. }),
        }
    }
}

/// Self-references whose emptiness makes `root` empty.
pub(crate) fn strict_leaf_nodes(graph: &PlanGraph, root: NodeId) -> BTreeSet<NodeId> {
    let mut out = BTreeSet::new();
    let mut stack = vec![root];
    let mut visited = BTreeSet::new();
    while let Some(nid) = stack.pop() {
        if !visited.insert(nid) {
            continue;
        }
        match graph.node(nid) {
            RelNode::RecursiveSelfRef { .. } => {
                out.insert(nid);
            }
            RelNode::Filter { input, .. }
            | RelNode::Project { input, .. }
            | RelNode::Distinct { input }
            | RelNode::TopK { input, .. }
            | RelNode::Window { input, .. }
            | RelNode::Boundary { input }
            | RelNode::Negate { input } => stack.push(*input),
            RelNode::TableFunc {
                input: Some(inp), ..
            } => stack.push(*inp),
            RelNode::Aggregate {
                input, group_by, ..
            } if !group_by.is_empty() => stack.push(*input),
            RelNode::MultiwayJoin { inputs, .. } => stack.extend(inputs.iter().copied()),
            RelNode::Join {
                left, right, kind, ..
            } => match kind {
                JoinKind::Inner | JoinKind::Cross | JoinKind::Semi => {
                    stack.push(*left);
                    stack.push(*right);
                }
                JoinKind::Left
                | JoinKind::Anti
                | JoinKind::Single
                | JoinKind::Mark { .. }
                | JoinKind::Asof => {
                    stack.push(*left);
                }
                JoinKind::Full => {}
            },
            RelNode::Empty { .. }
            | RelNode::Values { .. }
            | RelNode::TableFunc { input: None, .. }
            | RelNode::Scan { .. }
            | RelNode::ViewScan { .. }
            | RelNode::Aggregate { .. }
            | RelNode::UnionAll { .. }
            | RelNode::RecursiveGroup { .. }
            | RelNode::RecursiveOutput { .. }
            | RelNode::Apply { .. } => {}
        }
    }
    out
}

/// Sharing key of an invariant hoisted hash build: (input identity, build keys, null-safety,
/// build schema).
type HoistSignature = (String, String, Vec<bool>, SchemaRef);

struct RecursiveLookupPlan {
    target: RecursiveLookupTarget,
    projection: Vec<usize>,
    filters: Vec<(Vec<usize>, VecExpr)>,
    positions: Vec<usize>,
}

struct PhysicalLowerer<'a> {
    catalog: &'a dyn PlanCatalog,
    graph: &'a PlanGraph,
    schemas: Vec<Vec<ColId>>,
    ref_counts: Vec<u32>,
    optimize_enabled: bool,
    index_stamps: &'a mut Vec<(IndexId, TableId)>,
    stages: Vec<PipelineStageDesc>,
    num_spools: usize,
    num_hash_joins: usize,
    num_nljs: usize,
    num_temporal_joins: usize,
    state_keys: Vec<usize>,
    leaf_roles: HashMap<NodeId, (usize, RecursiveSelfRole)>,
    multi_row_indexes: Option<&'a mut Vec<MultiRowIndexSpec>>,
    spool_ids: BTreeMap<NodeId, (usize, Vec<ColId>, bool)>,
    group_spools: BTreeMap<NodeId, Vec<usize>>,
    /// `LIMIT` and `OFFSET` of recursive groups that may stop once they have enough rows.
    row_stop_limits: BTreeMap<NodeId, RowStopLimit>,
    /// ENG-4: how joins against `adaptive_scans` lower inside a recursive step template.
    adaptive_mode: AdaptiveLowering,
    /// Captured indexed base-table scans read directly by this step template instead of
    /// through a materialized outer spool.
    adaptive_scans: BTreeSet<NodeId>,
    /// Tables probed by `IndexNestedLoopJoin`s emitted under [`AdaptiveLowering::Index`].
    index_join_tables: Vec<AdaptiveInnerTable>,
    /// Table column ordinals of the index prefix bound by the last `try_build_inlj` success.
    last_inlj_key_columns: Vec<usize>,
}

/// Lowering mode of a recursive step template (ENG-4 adaptive frontier expansion).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdaptiveLowering {
    /// Every captured input is read from its materialized outer spool.
    Off,
    /// Adaptive scans build hoisted hash tables straight from their tables, lazily on the
    /// first round that needs them.
    Hash,
    /// Equi-joins against adaptive scans probe a secondary index per frontier row.
    Index,
}

/// Per-group context shared by every step template lowered by `lower_step_variant`.
struct StepGroupCtx<'g> {
    members: &'g [crate::sql::ir::RecMember],
    member_descs: &'g [RecMemberDriverDesc],
    cte_to_member: &'g HashMap<CteId, usize>,
    cap_node_to_idx: &'g HashMap<NodeId, usize>,
    captured_info: &'g [(NodeId, Vec<ColId>, bool)],
}

/// The plan, and the indexes that it uses with their tables.
fn lower_graph_to_pipeline_plan(
    catalog: &dyn PlanCatalog,
    graph: &PlanGraph,
    optimize_enabled: bool,
) -> Result<(PipelinePlan, Vec<(IndexId, TableId)>)> {
    let mut index_stamps = Vec::new();
    let schemas = graph.compute_output_schemas()?;
    let ref_counts = graph.compute_ref_counts();
    let topo = graph.topological_order()?;

    let mut lowerer = PhysicalLowerer {
        catalog,
        graph,
        schemas,
        ref_counts,
        optimize_enabled,
        index_stamps: &mut index_stamps,
        stages: Vec::new(),
        num_spools: 0,
        num_hash_joins: 0,
        num_nljs: 0,
        num_temporal_joins: 0,
        state_keys: Vec::new(),
        leaf_roles: HashMap::new(),
        multi_row_indexes: None,
        spool_ids: BTreeMap::new(),
        group_spools: BTreeMap::new(),
        row_stop_limits: BTreeMap::new(),
        adaptive_mode: AdaptiveLowering::Off,
        adaptive_scans: BTreeSet::new(),
        index_join_tables: Vec::new(),
        last_inlj_key_columns: Vec::new(),
    };

    // Materialize shared DAG nodes (`ref_count > 1`, excluding root, self-dependent step
    // nodes that live inside a recursive driver, and `RecursiveGroup` nodes whose per-member
    // outputs are managed by `lower_recursive_group`) in topological order.
    let rec_dependent = graph.all_recursive_dependent_nodes()?;
    for &id in &topo {
        if id != graph.root
            && lowerer.ref_counts[id.0 as usize] > 1
            && !rec_dependent.contains(&id)
            && !matches!(graph.node(id), RelNode::RecursiveGroup { .. })
        {
            let (stage, cols) = lowerer.lower_node_uncached(id, None)?;
            // A breaker (`Aggregate`/`Distinct`/`Window`/`Sort`/`TopK`) already lowers to a
            // bare `SpoolSource` over its own output spool, and any number of consumers can
            // read that buffer concurrently. Wrapping it in a second `CteSpool` stage would
            // retain the same rows twice and add a pure copying pass.
            if stage.ops.is_empty()
                && let SourceDesc::Spool { spool_id, ordered } = stage.source
            {
                lowerer.spool_ids.insert(id, (spool_id, cols, ordered));
                continue;
            }
            let ordered = matches!(stage.source, SourceDesc::Spool { ordered: true, .. })
                && stage.ops.iter().all(OpDesc::preserves_order);
            let spool_id = lowerer.alloc_spool();
            lowerer.stages.push(PipelineStageDesc {
                name: format!("cte_spool_{spool_id}"),
                stage,
                sink: SinkDesc::CteSpool { spool_id },
            });
            lowerer.spool_ids.insert(id, (spool_id, cols, ordered));
        }
    }

    let (mut final_stage, root_cols) = lowerer.lower_node(graph.root, None)?;

    // Align final row layout to `graph.output_cols` if order/subset differs.
    if root_cols != graph.output_cols {
        let slots = cols_to_slot_map(&root_cols);
        let exprs = graph
            .output_cols
            .iter()
            .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &graph.cols))
            .collect::<Result<Vec<_>>>()?;
        let output_schema = lowerer.schema_for_cols(&graph.output_cols);
        let output_types = lowerer.types_for_cols(&graph.output_cols);
        final_stage.ops.push(OpDesc::Project {
            exprs,
            output_schema,
            output_types,
        });
    }

    let output_schema = lowerer.schema_for_cols(&graph.output_cols);
    let plan = PipelinePlan {
        num_spools: lowerer.num_spools,
        num_hash_joins: lowerer.num_hash_joins,
        num_nljs: lowerer.num_nljs,
        num_temporal_joins: lowerer.num_temporal_joins,
        stages: lowerer.stages,
        final_stage,
        output_schema,
        // Ordinary reads stay parallel: SQL does not specify row order without `ORDER BY`,
        // and `ORDER BY` / `LIMIT` plans are pinned to one worker by their own operators.
        serial: false,
    };
    // Runtime compilation indexes producers by the ids embedded in these descriptors, so a
    // lowering bug must surface here rather than as a panic inside a user query.
    plan.validate()?;
    Ok((plan, index_stamps))
}

impl<'a> PhysicalLowerer<'a> {
    /// Lower a worst-case optimal multiway join (ENG-8): every input is materialized into a
    /// spool, and a `MultiwayJoin` source runs Generic Join over tries built from them.
    fn lower_multiway_join(
        &mut self,
        inputs: &[NodeId],
        vars: &[Vec<ColId>],
        var_predicates: &[MirExpr],
        residual: &[MirExpr],
    ) -> Result<(StreamingStageDesc, Vec<ColId>)> {
        use crate::exec::pipeline::multiway_join::{
            MultiwayDomain, MultiwayInputDesc, MultiwayJoinDesc, VarCmp,
        };
        use crate::sql::opt::wcoj::{VarDomain, var_domain};

        let mut col_var: BTreeMap<ColId, usize> = BTreeMap::new();
        for (v, cols) in vars.iter().enumerate() {
            for &c in cols {
                col_var.insert(c, v);
            }
        }
        let mut descs = Vec::with_capacity(inputs.len());
        let mut out_cols = Vec::new();
        for &input in inputs {
            let (stage, cols) = self.lower_node(input, None)?;
            // Read a spool through its column renames rather than copying it again.
            let (spool_id, projection) = match spool_projection(&stage, cols.len()) {
                Some(found) => found,
                None => {
                    let spool_id = self.alloc_spool();
                    self.stages.push(PipelineStageDesc {
                        name: format!("multiway_input_{spool_id}"),
                        stage,
                        sink: SinkDesc::CteSpool { spool_id },
                    });
                    (spool_id, (0..cols.len()).collect())
                }
            };
            let var_cols: Vec<(usize, Vec<usize>)> = vars
                .iter()
                .enumerate()
                .filter_map(|(v, vcols)| {
                    let pos: Vec<usize> = cols
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| vcols.contains(c))
                        .map(|(i, _)| i)
                        .collect();
                    (!pos.is_empty()).then_some((v, pos))
                })
                .collect();
            descs.push(MultiwayInputDesc {
                spool_id,
                projection,
                schema: self.schema_for_cols(&cols),
                var_cols,
            });
            out_cols.extend(cols);
        }
        let domains = vars
            .iter()
            .map(|cols| {
                let types = self.types_for_cols(cols);
                match var_domain(&types) {
                    Some(VarDomain::Signed) => Ok(MultiwayDomain::Signed),
                    Some(VarDomain::Unsigned) => Ok(MultiwayDomain::Unsigned),
                    Some(VarDomain::Encoded) => Ok(MultiwayDomain::Encoded),
                    None => Err(Error::SqlPlan(format!(
                        "multiway join variable mixes incomparable types {types:?}"
                    ))),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let predicates = var_predicates
            .iter()
            .map(|p| {
                let MirExpr::Binary { left, op, right } = p else {
                    return Err(Error::SqlPlan(
                        "multiway join predicate is not a comparison".into(),
                    ));
                };
                let (MirExpr::Col(a), MirExpr::Col(b)) = (left.as_ref(), right.as_ref()) else {
                    return Err(Error::SqlPlan(
                        "multiway join predicate compares non-columns".into(),
                    ));
                };
                let cmp = match op {
                    BinaryOp::Eq => VarCmp::Eq,
                    BinaryOp::Ne => VarCmp::Ne,
                    BinaryOp::Lt => VarCmp::Lt,
                    BinaryOp::Le => VarCmp::Le,
                    BinaryOp::Gt => VarCmp::Gt,
                    BinaryOp::Ge => VarCmp::Ge,
                    other => {
                        return Err(Error::SqlPlan(format!(
                            "multiway join predicate uses unsupported operator {other:?}"
                        )));
                    }
                };
                match (col_var.get(a), col_var.get(b)) {
                    (Some(&va), Some(&vb)) => Ok((va, cmp, vb)),
                    _ => Err(Error::SqlPlan(
                        "multiway join predicate references a non-variable column".into(),
                    )),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let var_names = vars
            .iter()
            .map(|cols| {
                let names: Vec<&str> = cols
                    .iter()
                    .map(|&c| self.graph.col_info(c).name.as_str())
                    .collect();
                names.join("=")
            })
            .collect();
        let desc = MultiwayJoinDesc {
            inputs: descs,
            domains,
            var_names,
            predicates,
            output_schema: self.schema_for_cols(&out_cols),
        };
        let mut stage = StreamingStageDesc::from_source(SourceDesc::MultiwayJoin(Box::new(desc)));
        if !residual.is_empty() {
            let slots = cols_to_slot_map(&out_cols);
            let mut preds = residual
                .iter()
                .map(|p| VecExpr::from_mir(p, &slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            let predicate = if preds.len() == 1 {
                preds.pop().unwrap()
            } else {
                VecExpr::AndChain(preds).compile()
            };
            stage.ops.push(OpDesc::Filter { predicate });
        }
        Ok((stage, out_cols))
    }

    fn alloc_spool(&mut self) -> usize {
        let id = self.num_spools;
        self.num_spools += 1;
        id
    }

    fn alloc_hash_join(&mut self) -> usize {
        let id = self.num_hash_joins;
        self.num_hash_joins += 1;
        id
    }

    fn alloc_nlj(&mut self) -> usize {
        let id = self.num_nljs;
        self.num_nljs += 1;
        id
    }

    fn alloc_temporal_join(&mut self) -> usize {
        let id = self.num_temporal_joins;
        self.num_temporal_joins += 1;
        id
    }

    /// Drop the columns that only the last filter of `stage` read. A filter gathers its output
    /// columns, so a consumer that needs fewer says so, and a bare count gathers none.
    fn narrow_filtered(
        &self,
        stage: &mut StreamingStageDesc,
        cols: Vec<ColId>,
        live: &BTreeSet<ColId>,
    ) -> Vec<ColId> {
        let filtered = match stage.ops.last() {
            Some(op) => matches!(op, OpDesc::Filter { .. }),
            None => {
                matches!(&stage.source, SourceDesc::PaxScan { filters, .. } if !filters.is_empty())
            }
        };
        if !filtered || cols.iter().all(|c| live.contains(c)) {
            return cols;
        }
        let (exprs, kept): (Vec<VecExpr>, Vec<ColId>) = cols
            .iter()
            .enumerate()
            .filter(|(_, c)| live.contains(c))
            .map(|(index, &c)| {
                let info = self.graph.col_info(c);
                let expr = VecExpr::Column {
                    index,
                    name: info.name.clone(),
                    data_type: info.data_type,
                };
                (expr, c)
            })
            .unzip();
        stage.ops.push(OpDesc::Project {
            exprs,
            output_schema: self.schema_for_cols(&kept),
            output_types: self.types_for_cols(&kept),
        });
        kept
    }

    fn schema_for_cols(&self, cols: &[ColId]) -> SchemaRef {
        let fields: Vec<Field> = cols
            .iter()
            .map(|&cid| {
                let info = self.graph.col_info(cid);
                Field::new(&info.name, info.data_type.to_arrow_type(), true)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn types_for_cols(&self, cols: &[ColId]) -> Vec<DataType> {
        cols.iter()
            .map(|&cid| self.graph.col_info(cid).data_type)
            .collect()
    }

    fn concat_schemas(left: &SchemaRef, right: &SchemaRef) -> SchemaRef {
        let mut fields: Vec<Field> = Vec::with_capacity(left.fields().len() + right.fields().len());
        for f in left.fields() {
            fields.push(f.as_ref().clone());
        }
        for f in right.fields() {
            fields.push(f.as_ref().clone());
        }
        Arc::new(Schema::new(fields))
    }

    fn lower_node(
        &mut self,
        id: NodeId,
        limit_hint: Option<BoundExpr>,
    ) -> Result<(StreamingStageDesc, Vec<ColId>)> {
        if let Some((spool_id, cols, ordered)) = self.spool_ids.get(&id) {
            return Ok((
                StreamingStageDesc::from_source(SourceDesc::Spool {
                    spool_id: *spool_id,
                    ordered: *ordered,
                }),
                cols.clone(),
            ));
        }
        self.lower_node_uncached(id, limit_hint)
    }

    fn lower_node_uncached(
        &mut self,
        id: NodeId,
        limit_hint: Option<BoundExpr>,
    ) -> Result<(StreamingStageDesc, Vec<ColId>)> {
        crate::stack::try_guarded(|| self.lower_node_uncached_inner(id, limit_hint))
    }

    fn lower_node_uncached_inner(
        &mut self,
        id: NodeId,
        limit_hint: Option<BoundExpr>,
    ) -> Result<(StreamingStageDesc, Vec<ColId>)> {
        match self.graph.node(id) {
            RelNode::Empty { cols } => Ok((
                StreamingStageDesc::from_source(SourceDesc::Empty),
                cols.clone(),
            )),
            RelNode::Values { cols, rows } => {
                let empty_slots = BTreeMap::new();
                let mut bound_rows = Vec::with_capacity(rows.len());
                for r in rows {
                    let mut br = Vec::with_capacity(r.len());
                    for e in r {
                        br.push(e.to_bound_expr(&empty_slots, &self.graph.cols)?);
                    }
                    bound_rows.push(br);
                }
                let output_schema = self.schema_for_cols(cols);
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Values {
                        rows: bound_rows,
                        output_schema,
                    }),
                    cols.clone(),
                ))
            }
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                let func_output_types: Vec<DataType> = output_cols
                    .iter()
                    .map(|&c| self.graph.col_info(c).data_type)
                    .collect();
                if let Some(inp) = input {
                    let (mut stage, mut cols) = self.lower_node(*inp, None)?;
                    let slots = cols_to_slot_map(&cols);
                    let vec_args: Vec<VecExpr> = args
                        .iter()
                        .map(|a| VecExpr::from_mir(a, &slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    cols.extend_from_slice(output_cols);
                    let output_schema = self.schema_for_cols(&cols);
                    stage.ops.push(OpDesc::TableFunc {
                        kind: *kind,
                        args: vec_args,
                        func_output_types,
                        output_schema,
                    });
                    Ok((stage, cols))
                } else {
                    let empty_slots = BTreeMap::new();
                    let bound_args: Vec<BoundExpr> = args
                        .iter()
                        .map(|a| a.to_bound_expr(&empty_slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    let output_schema = self.schema_for_cols(output_cols);
                    Ok((
                        StreamingStageDesc::from_source(SourceDesc::TableFunc {
                            kind: *kind,
                            args: bound_args,
                            func_output_types,
                            output_schema,
                        }),
                        output_cols.clone(),
                    ))
                }
            }
            RelNode::Scan {
                table_id,
                table_name,
                cols,
                row_id_range,
                pushed_filters,
                index_hint,
                ..
            } => {
                // Canonical scan row layout: `[_row_id?][projection...]`
                let mut projection = Vec::new();
                let mut user_cids = Vec::new();
                let mut rid_cid = None;
                for &(tcr, cid) in cols {
                    match tcr {
                        TableColRef::User(u) => {
                            projection.push(u);
                            user_cids.push(cid);
                        }
                        TableColRef::RowId => rid_cid = Some(cid),
                    }
                }
                let include_row_id = rid_cid.is_some();

                let mut scan_cols = Vec::with_capacity(cols.len());
                let mut batch_col_types = Vec::with_capacity(cols.len());
                if let Some(c) = rid_cid {
                    scan_cols.push(c);
                    batch_col_types.push(DataType::UInt64);
                }
                for c in user_cids {
                    scan_cols.push(c);
                    batch_col_types.push(self.graph.col_info(c).data_type);
                }

                let slots = cols_to_slot_map(&scan_cols);
                let filters = pushed_filters
                    .iter()
                    .map(|f| f.to_bound_expr(&slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;

                let empty_slots = BTreeMap::new();
                // An index access path replaces the row-id range as the physical access
                // method, so `row_id_bounds` is not lowered on this branch. That is safe
                // because `pushed_filters` is the authoritative predicate set: both
                // `row_id_range` and `index_hint` are hints that
                // `opt::access_path::extract_access_paths` *adds* without removing the
                // conjunct they came from, so `filters` below still enforces the predicate.
                // Any change to that contract in `opt::access_path` must revisit this branch
                // and the inner-scan destructure in `try_build_inlj`.
                let recheck = index_hint.as_ref().is_some_and(|idx| {
                    idx.cost.is_some()
                        && [&idx.range_lower, &idx.range_upper]
                            .into_iter()
                            .flatten()
                            .any(|(expr, _)| expr.has_params())
                });
                let source = if self.optimize_enabled
                    && let Some(idx) = index_hint
                    && (idx.is_chosen() || recheck)
                {
                    push_index_stamp(self.index_stamps, idx.index_id, *table_id);
                    let eq_prefix = idx
                        .eq_prefix
                        .iter()
                        .map(|e| e.to_bound_expr(&empty_slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    let range_lower = idx
                        .range_lower
                        .as_ref()
                        .map(|(e, incl)| {
                            Ok::<_, Error>((
                                e.to_bound_expr(&empty_slots, &self.graph.cols)?,
                                *incl,
                            ))
                        })
                        .transpose()?;
                    let range_upper = idx
                        .range_upper
                        .as_ref()
                        .map(|(e, incl)| {
                            Ok::<_, Error>((
                                e.to_bound_expr(&empty_slots, &self.graph.cols)?,
                                *incl,
                            ))
                        })
                        .transpose()?;
                    let output_schema = self.schema_for_cols(&scan_cols);
                    SourceDesc::IndexScan {
                        table_id: *table_id,
                        table_name: table_name.clone(),
                        index_id: idx.index_id,
                        index_name: idx.index_name.clone(),
                        is_unique: idx.is_unique,
                        key_col_types: idx.key_col_types.clone(),
                        eq_prefix,
                        range_lower,
                        range_upper,
                        projection,
                        include_row_id,
                        output_schema,
                        filters,
                        limit_hint,
                        cost: idx.cost,
                        range_scan: if recheck {
                            let bounds = row_id_range
                                .as_ref()
                                .map(|rr| lower_row_id_bounds(rr, &self.graph.cols))
                                .transpose()?
                                .unwrap_or_default();
                            Some(Box::new((batch_col_types, bounds)))
                        } else {
                            None
                        },
                    }
                } else {
                    let row_id_bounds = match row_id_range {
                        Some(rr) => lower_row_id_bounds(rr, &self.graph.cols)?,
                        None => RowIdBounds::default(),
                    };
                    SourceDesc::PaxScan {
                        table_id: *table_id,
                        table_name: table_name.clone(),
                        projection,
                        include_row_id,
                        batch_col_types,
                        row_id_bounds,
                        filters,
                        limit_hint,
                        rejected_index: index_hint
                            .as_ref()
                            .filter(|_| self.optimize_enabled)
                            .and_then(|idx| Some((idx.index_name.clone(), idx.cost?))),
                    }
                };

                Ok((StreamingStageDesc::from_source(source), scan_cols))
            }
            RelNode::ViewScan {
                view_name,
                registration_id,
                cols,
            } => {
                // The `v_idx` values in `cols` index into the view's *full* width, so a
                // fallback width of `cols.len()` would make a prefix selection look like a
                // full identity projection (dropping it) or emit a `VecExpr::Column` index
                // past the source width, surfacing as "column index N out of bounds" instead
                // of naming the real problem. Fail loudly instead: the view genuinely is not
                // available at plan time (e.g. dropped between bind and plan).
                // The registration stamp distinguishes the bound view from a dropped and
                // recreated one with the same name (F-011).
                let full_metas = self
                    .catalog
                    .view_columns(view_name, *registration_id)
                    .ok_or_else(|| {
                        Error::SqlPlan(format!(
                            "materialized view '{view_name}' is no longer available"
                        ))
                    })?;
                let full_width = full_metas.len();
                let full_schema = Arc::new(Schema::new(
                    full_metas
                        .iter()
                        .map(|m| Field::new(&m.name, m.data_type.to_arrow_type(), true))
                        .collect::<Vec<Field>>(),
                ));
                let mut stage = StreamingStageDesc::from_source(SourceDesc::ViewScan {
                    view_name: view_name.clone(),
                    registration_id: *registration_id,
                    width: full_width,
                    output_schema: full_schema,
                    filter: None,
                });
                let is_full_identity = cols.len() == full_width
                    && cols.iter().enumerate().all(|(i, &(v_idx, _))| i == v_idx);
                let out_cols: Vec<ColId> = cols.iter().map(|(_, c)| *c).collect();
                if !is_full_identity {
                    let exprs: Vec<VecExpr> = cols
                        .iter()
                        .map(|&(v_idx, cid)| {
                            let info = self.graph.col_info(cid);
                            VecExpr::Column {
                                index: v_idx,
                                name: info.name.clone(),
                                data_type: info.data_type,
                            }
                        })
                        .collect();
                    let output_schema = self.schema_for_cols(&out_cols);
                    let output_types = self.types_for_cols(&out_cols);
                    stage.ops.push(OpDesc::Project {
                        exprs,
                        output_schema,
                        output_types,
                    });
                }
                Ok((stage, out_cols))
            }
            RelNode::Filter { input, predicates } => {
                let (mut stage, in_cols) = self.lower_node(*input, None)?;
                let slots = cols_to_slot_map(&in_cols);
                let mut vec_preds = predicates
                    .iter()
                    .map(|p| VecExpr::from_mir(p, &slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let predicate = match vec_preds.len() {
                    0 => return Ok((stage, in_cols)),
                    1 => vec_preds.pop().unwrap(),
                    _ => VecExpr::AndChain(vec_preds).compile(),
                };
                stage.ops.push(OpDesc::Filter { predicate });
                Ok((stage, in_cols))
            }
            RelNode::Project { input, exprs } => {
                let (mut stage, in_cols) = self.lower_node(*input, limit_hint)?;
                let slots = cols_to_slot_map(&in_cols);
                let mut vec_exprs = Vec::with_capacity(exprs.len());
                let mut out_cols = Vec::with_capacity(exprs.len());
                for (cid, e) in exprs {
                    vec_exprs.push(VecExpr::from_mir(e, &slots, &self.graph.cols)?);
                    out_cols.push(*cid);
                }
                let output_schema = self.schema_for_cols(&out_cols);
                let output_types = self.types_for_cols(&out_cols);
                stage.ops.push(OpDesc::Project {
                    exprs: vec_exprs,
                    output_schema,
                    output_types,
                });
                Ok((stage, out_cols))
            }
            RelNode::Negate { input } => {
                let (mut stage, in_cols) = self.lower_node(*input, None)?;
                stage.ops.push(OpDesc::Negate);
                Ok((stage, in_cols))
            }
            // The operators of the content run before those above, and nothing in the physical
            // plan moves an expression down again.
            RelNode::Boundary { input } => self.lower_node(*input, limit_hint),
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                if inputs.is_empty() {
                    return Ok((
                        StreamingStageDesc::from_source(SourceDesc::Empty),
                        output_cols.clone(),
                    ));
                }
                let mut branches = Vec::with_capacity(inputs.len());
                for &ch in inputs {
                    let (mut br, c_cols) = self.lower_node(ch, None)?;
                    // Ensure branch column order matches `schemas[ch]` (which matches `output_cols` by position).
                    let expected = &self.schemas[ch.0 as usize];
                    if &c_cols != expected {
                        let slots = cols_to_slot_map(&c_cols);
                        let exprs = expected
                            .iter()
                            .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &self.graph.cols))
                            .collect::<Result<Vec<_>>>()?;
                        let output_schema = self.schema_for_cols(expected);
                        let output_types = self.types_for_cols(expected);
                        br.ops.push(OpDesc::Project {
                            exprs,
                            output_schema,
                            output_types,
                        });
                    }
                    branches.push(br);
                }
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Concat { branches }),
                    output_cols.clone(),
                ))
            }
            RelNode::MultiwayJoin {
                inputs,
                vars,
                var_predicates,
                residual,
            } => self.lower_multiway_join(inputs, vars, var_predicates, residual),
            RelNode::Distinct { input } => {
                let (in_stage, in_cols) = self.lower_node(*input, None)?;
                let schema = self.schema_for_cols(&in_cols);
                let spool_id = self.alloc_spool();
                self.stages.push(PipelineStageDesc {
                    name: format!("distinct_{spool_id}"),
                    stage: in_stage,
                    sink: SinkDesc::Distinct { spool_id, schema },
                });
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Spool {
                        spool_id,
                        ordered: false,
                    }),
                    in_cols,
                ))
            }
            RelNode::Join {
                left,
                right,
                kind,
                mark_col,
                eq_keys,
                residual,
                range_pred,
            } => self.lower_join(
                *left,
                *right,
                *kind,
                *mark_col,
                eq_keys,
                residual,
                range_pred.as_ref(),
            ),
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                let (mut in_stage, in_cols) = self.lower_node(*input, None)?;
                let mut live: BTreeSet<ColId> = group_by.iter().copied().collect();
                for (_, a) in aggs {
                    a.collect_cols(&mut live);
                }
                let in_cols = self.narrow_filtered(&mut in_stage, in_cols, &live);
                let slots = cols_to_slot_map(&in_cols);
                let vec_gb = group_by
                    .iter()
                    .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let group_types = self.types_for_cols(group_by);
                let mut vec_aggs = Vec::with_capacity(aggs.len());
                let mut out_cols = group_by.clone();
                for (cid, a) in aggs {
                    let args = VecAggSpec::compile_args(a, &slots, &self.graph.cols)?;
                    let filter = a
                        .filter
                        .as_ref()
                        .map(|e| VecExpr::from_mir(e, &slots, &self.graph.cols))
                        .transpose()?;
                    let key_type = matches!(a.kind, AggKind::ArgMin | AggKind::ArgMax).then(|| {
                        a.args
                            .get(1)
                            .and_then(|e| e.inferred_type(&self.graph.cols))
                            .unwrap_or(DataType::VarChar)
                    });
                    let order_by = a
                        .order_by
                        .iter()
                        .map(|o| {
                            Ok::<_, Error>(SortKeySpec {
                                expr: VecExpr::from_mir(&o.expr, &slots, &self.graph.cols)?,
                                asc: o.asc,
                                nulls_first: o.nulls_first,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    vec_aggs.push(VecAggSpec {
                        kind: a.kind,
                        args,
                        filter,
                        distinct: a.distinct,
                        output_type: a.output_type,
                        key_type,
                        order_by,
                    });
                    out_cols.push(*cid);
                }
                let output_schema = self.schema_for_cols(&out_cols);
                let spool_id = self.alloc_spool();
                self.stages.push(PipelineStageDesc {
                    name: format!("hash_agg_{spool_id}"),
                    stage: in_stage,
                    sink: SinkDesc::HashAggregate {
                        spool_id,
                        group_by: vec_gb,
                        group_types,
                        aggs: vec_aggs,
                        output_schema,
                    },
                });
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Spool {
                        spool_id,
                        ordered: false,
                    }),
                    out_cols,
                ))
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
            } => {
                let (in_stage, in_cols) = self.lower_node(*input, None)?;
                let input_schema = self.schema_for_cols(&in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let vec_part = partition_by
                    .iter()
                    .map(|p| VecExpr::from_mir(p, &slots, &self.graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let vec_ord = order_by
                    .iter()
                    .map(|o| {
                        Ok::<_, Error>(SortKeySpec {
                            expr: VecExpr::from_mir(&o.expr, &slots, &self.graph.cols)?,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut out_cols = in_cols;
                let mut vec_funcs = Vec::with_capacity(funcs.len());
                for (cid, f) in funcs {
                    let args = f
                        .args
                        .iter()
                        .map(|a| VecExpr::from_mir(a, &slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    vec_funcs.push(VecWindowFunc {
                        func: f.func,
                        args,
                        frame: f.frame,
                        output_type: f.output_type,
                    });
                    out_cols.push(*cid);
                }
                let output_schema = self.schema_for_cols(&out_cols);
                let spool_id = self.alloc_spool();
                self.stages.push(PipelineStageDesc {
                    name: format!("window_{spool_id}"),
                    stage: in_stage,
                    sink: SinkDesc::Window {
                        spool_id,
                        input_schema,
                        output_schema,
                        partition_by: vec_part,
                        order_by: vec_ord,
                        funcs: vec_funcs,
                    },
                });
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Spool {
                        spool_id,
                        ordered: false,
                    }),
                    out_cols,
                ))
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                let empty_slots = BTreeMap::new();
                let bound_limit = limit
                    .as_ref()
                    .map(|l| l.to_bound_expr(&empty_slots, &self.graph.cols))
                    .transpose()?;
                let bound_offset = offset
                    .as_ref()
                    .map(|o| o.to_bound_expr(&empty_slots, &self.graph.cols))
                    .transpose()?;

                if !order_by.is_empty() {
                    let (in_stage, cols) = self.lower_node(*input, None)?;
                    let slots = cols_to_slot_map(&cols);
                    let sort_keys = order_by
                        .iter()
                        .map(|o| {
                            Ok::<_, Error>(SortKeySpec {
                                expr: VecExpr::from_mir(&o.expr, &slots, &self.graph.cols)?,
                                asc: o.asc,
                                nulls_first: o.nulls_first,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let schema = self.schema_for_cols(&cols);
                    let spool_id = self.alloc_spool();
                    if let Some(lim) = bound_limit {
                        self.stages.push(PipelineStageDesc {
                            name: format!("topk_{spool_id}"),
                            stage: in_stage,
                            sink: SinkDesc::TopK {
                                spool_id,
                                schema,
                                order_by: sort_keys,
                                limit: lim,
                                offset: bound_offset,
                            },
                        });
                        Ok((
                            StreamingStageDesc::from_source(SourceDesc::Spool {
                                spool_id,
                                ordered: true,
                            }),
                            cols,
                        ))
                    } else {
                        self.stages.push(PipelineStageDesc {
                            name: format!("sort_{spool_id}"),
                            stage: in_stage,
                            sink: SinkDesc::Sort {
                                spool_id,
                                schema,
                                order_by: sort_keys,
                            },
                        });
                        let mut out_stage = StreamingStageDesc::from_source(SourceDesc::Spool {
                            spool_id,
                            ordered: true,
                        });
                        if bound_offset.is_some() {
                            out_stage.ops.push(OpDesc::LimitOffset {
                                limit: None,
                                offset: bound_offset,
                            });
                        }
                        Ok((out_stage, cols))
                    }
                } else {
                    // Push `limit_hint` into a direct Scan/Project(Scan) when there is no ORDER BY or OFFSET.
                    let scan_limit = if self.optimize_enabled
                        && bound_offset.is_none()
                        && self.can_push_limit_hint(*input)
                    {
                        bound_limit.clone()
                    } else {
                        None
                    };
                    if let Some(limit) = &bound_limit
                        && let Some(group) = self.row_stop_group(*input)
                    {
                        let stop = RowStopLimit {
                            limit: limit.clone(),
                            offset: bound_offset.clone(),
                        };
                        self.row_stop_limits.insert(group, stop);
                    }
                    let (mut stage, cols) = self.lower_node(*input, scan_limit)?;
                    if bound_limit.is_some() || bound_offset.is_some() {
                        stage.ops.push(OpDesc::LimitOffset {
                            limit: bound_limit,
                            offset: bound_offset,
                        });
                    }
                    Ok((stage, cols))
                }
            }
            RelNode::RecursiveGroup { .. } => Err(Error::SqlPlan(
                "internal error: RecursiveGroup reached outer physical lowering directly".into(),
            )),
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                let group = *group;
                let cte_id = *cte_id;
                let cols = cols.clone();
                let spools = self.lower_recursive_group(group)?;
                let RelNode::RecursiveGroup { members } = self.graph.node(group) else {
                    return Err(Error::SqlPlan(format!(
                        "internal error: RecursiveOutput references non-RecursiveGroup node {group}"
                    )));
                };
                let m_idx = members
                    .iter()
                    .position(|m| m.cte_id == cte_id)
                    .ok_or_else(|| {
                        Error::SqlPlan(format!(
                            "internal error: RecursiveOutput references unknown cte{} in group {group}",
                            cte_id.0
                        ))
                    })?;
                Ok((
                    StreamingStageDesc::from_source(SourceDesc::Spool {
                        spool_id: spools[m_idx],
                        ordered: false,
                    }),
                    cols,
                ))
            }
            RelNode::RecursiveSelfRef { .. } => Err(Error::SqlPlan(
                "internal error: RecursiveSelfRef reached outer physical lowering".into(),
            )),
            RelNode::Apply { .. } => Err(Error::SqlPlan(
                "internal error: undecorrelated Apply reached physical lowering".into(),
            )),
        }
    }

    fn lower_recursive_group(&mut self, group_id: NodeId) -> Result<Vec<usize>> {
        if let Some(spools) = self.group_spools.get(&group_id) {
            return Ok(spools.clone());
        }
        let RelNode::RecursiveGroup { members } = self.graph.node(group_id).clone() else {
            return Err(Error::SqlPlan(format!(
                "internal error: lower_recursive_group called on non-RecursiveGroup node {group_id}"
            )));
        };
        let cte_to_member: HashMap<CteId, usize> = members
            .iter()
            .enumerate()
            .map(|(i, m)| (m.cte_id, i))
            .collect();
        let split = self.graph.split_recursive_group(group_id)?;

        // 1. Materialize every maximal independent captured input once in the outer plan.
        //    An indexed base-table scan is an ENG-4 candidate instead: step templates may
        //    probe its index or hash it lazily, so its outer spool is only written (below)
        //    when some template still reads it.
        let mut captured_outer_spools = Vec::with_capacity(split.captured_inputs.len());
        let mut captured_info = Vec::with_capacity(split.captured_inputs.len());
        let mut cap_node_to_idx = HashMap::with_capacity(split.captured_inputs.len());
        let mut deferred_caps: Vec<Option<StreamingStageDesc>> =
            Vec::with_capacity(split.captured_inputs.len());
        for (idx, &cap_id) in split.captured_inputs.iter().enumerate() {
            if self.is_adaptive_candidate(cap_id) {
                // Lowering a `Scan` pushes no stage, so this only resolves its layout.
                let (cap_stage, cols) = self.lower_node(cap_id, None)?;
                captured_outer_spools.push(usize::MAX);
                captured_info.push((cap_id, cols, false));
                cap_node_to_idx.insert(cap_id, idx);
                deferred_caps.push(Some(cap_stage));
                continue;
            }
            let (outer_spool_id, cap_cols, cap_ordered) =
                if let Some(&(sid, ref cols, ord)) = self.spool_ids.get(&cap_id) {
                    (sid, cols.clone(), ord)
                } else {
                    let (cap_stage, cols) = self.lower_node(cap_id, None)?;
                    if cap_stage.ops.is_empty()
                        && let SourceDesc::Spool { spool_id, ordered } = cap_stage.source
                    {
                        self.spool_ids
                            .insert(cap_id, (spool_id, cols.clone(), ordered));
                        (spool_id, cols, ordered)
                    } else {
                        let ordered =
                            matches!(cap_stage.source, SourceDesc::Spool { ordered: true, .. })
                                && cap_stage.ops.iter().all(OpDesc::preserves_order);
                        let spool_id = self.alloc_spool();
                        self.stages.push(PipelineStageDesc {
                            name: format!("recursive_cap_{spool_id}"),
                            stage: cap_stage,
                            sink: SinkDesc::CteSpool { spool_id },
                        });
                        self.spool_ids
                            .insert(cap_id, (spool_id, cols.clone(), ordered));
                        (spool_id, cols, ordered)
                    }
                };
            captured_outer_spools.push(outer_spool_id);
            captured_info.push((cap_id, cap_cols, cap_ordered));
            cap_node_to_idx.insert(cap_id, idx);
            deferred_caps.push(None);
        }

        // 2. Lower all anchor stages for every member in the outer namespace.
        let mut member_descs = Vec::with_capacity(members.len());
        let mut output_spools = Vec::with_capacity(members.len());
        for m in &members {
            let mut anchor_stages = Vec::with_capacity(m.anchors.len());
            for &anchor_id in &m.anchors {
                let (mut anchor_stage, anchor_cols) = self.lower_node(anchor_id, None)?;
                let expected = &self.schemas[anchor_id.0 as usize];
                if &anchor_cols != expected {
                    let slots = cols_to_slot_map(&anchor_cols);
                    let exprs = expected
                        .iter()
                        .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &self.graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    anchor_stage.ops.push(OpDesc::Project {
                        exprs,
                        output_schema: self.schema_for_cols(expected),
                        output_types: self.types_for_cols(expected),
                    });
                }
                anchor_stages.push(anchor_stage);
            }
            let cte_name = self
                .graph
                .cte_names
                .get(&m.cte_id)
                .cloned()
                .unwrap_or_else(|| format!("cte{}", m.cte_id.0));
            let output_spool_id = self.alloc_spool();
            output_spools.push(output_spool_id);
            member_descs.push(RecMemberDriverDesc {
                output_spool_id,
                cte_name,
                mode: m.mode.clone(),
                schema: self.schema_for_cols(&m.output_cols),
                anchor_stages,
            });
        }

        // 3. Lower every step branch into semi-naive evaluation variants.
        let mut multi_row_indexes: Vec<MultiRowIndexSpec> = Vec::new();
        let mut shared_hoist_registry: HashMap<HoistSignature, usize> = HashMap::new();
        let mut variants: Vec<StepVariantDesc> = Vec::new();
        let group = StepGroupCtx {
            members: &members,
            member_descs: &member_descs,
            cte_to_member: &cte_to_member,
            cap_node_to_idx: &cap_node_to_idx,
            captured_info: &captured_info,
        };

        for (m_idx, (m, branch_splits)) in members.iter().zip(&split.member_splits).enumerate() {
            for (b_idx, branch_split) in branch_splits.iter().enumerate() {
                let variant_assignments = branch_split.variants(m.mode.is_keyed());
                let adaptive_caps: BTreeSet<NodeId> = branch_split
                    .captured_inputs
                    .iter()
                    .copied()
                    .filter(|c| deferred_caps[cap_node_to_idx[c]].is_some())
                    // A nested recursion reads its inputs again each round. Give it spools.
                    .filter(|_| branch_split.nested_nodes.is_empty())
                    .collect();

                for (v_ord, leaf_assignments) in variant_assignments.iter().enumerate() {
                    let label = format!(
                        "recursive_step_{}_b{b_idx}_v{v_ord}",
                        member_descs[m_idx].cte_name
                    );
                    let mut variant = None;
                    if !adaptive_caps.is_empty() {
                        // Discard index specs registered by a rejected attempt: no accepted
                        // template reads them, yet the driver would maintain them each round.
                        let mark = multi_row_indexes.len();
                        let (twin, tables) = self.lower_step_variant(
                            &group,
                            m_idx,
                            branch_split,
                            leaf_assignments,
                            AdaptiveLowering::Index,
                            &adaptive_caps,
                            format!("{label}_index"),
                            &mut multi_row_indexes,
                            &mut shared_hoist_registry,
                        )?;
                        if !tables.is_empty() && twin.reads_tables_only_when_hoisted() {
                            let (mut hash, _) = self.lower_step_variant(
                                &group,
                                m_idx,
                                branch_split,
                                leaf_assignments,
                                AdaptiveLowering::Hash,
                                &adaptive_caps,
                                label.clone(),
                                &mut multi_row_indexes,
                                &mut shared_hoist_registry,
                            )?;
                            if hash.reads_tables_only_when_hoisted() {
                                hash.adaptive = Some(Box::new(AdaptiveStepDesc {
                                    inlj: twin,
                                    inner_tables: tables,
                                }));
                                variant = Some(hash);
                            }
                        }
                        if variant.is_none() {
                            multi_row_indexes.truncate(mark);
                        }
                    }
                    let variant = match variant {
                        Some(v) => v,
                        None => {
                            self.lower_step_variant(
                                &group,
                                m_idx,
                                branch_split,
                                leaf_assignments,
                                AdaptiveLowering::Off,
                                &BTreeSet::new(),
                                label,
                                &mut multi_row_indexes,
                                &mut shared_hoist_registry,
                            )?
                            .0
                        }
                    };
                    variants.push(variant);
                }
            }
        }

        // 4. Write the outer spools of deferred candidates some template still reads, and
        //    drop the captured slots nothing reads.
        let mut read_caps = vec![false; captured_outer_spools.len()];
        for v in &variants {
            for v in std::iter::once(v).chain(v.adaptive.as_deref().map(|a| &a.inlj)) {
                for ext in &v.external_spools {
                    if let StepExternalSpool::CapturedOuter(c) = *ext {
                        read_caps[c] = true;
                    }
                }
            }
        }
        let mut cap_remap = vec![usize::MAX; captured_outer_spools.len()];
        let mut kept_spools = Vec::with_capacity(captured_outer_spools.len());
        for (idx, deferred) in deferred_caps.into_iter().enumerate() {
            let spool_id = match deferred {
                None => captured_outer_spools[idx],
                Some(_) if !read_caps[idx] => continue,
                Some(stage) => {
                    let (cap_id, ref cols, _) = captured_info[idx];
                    let spool_id = self.alloc_spool();
                    self.stages.push(PipelineStageDesc {
                        name: format!("recursive_cap_{spool_id}"),
                        stage,
                        sink: SinkDesc::CteSpool { spool_id },
                    });
                    self.spool_ids
                        .insert(cap_id, (spool_id, cols.clone(), false));
                    spool_id
                }
            };
            cap_remap[idx] = kept_spools.len();
            kept_spools.push(spool_id);
        }
        let captured_outer_spools = kept_spools;
        for v in &mut variants {
            let twin = v.adaptive.as_deref_mut().map(|a| &mut a.inlj);
            for ext in v
                .external_spools
                .iter_mut()
                .chain(twin.into_iter().flat_map(|t| t.external_spools.iter_mut()))
            {
                if let StepExternalSpool::CapturedOuter(c) = ext {
                    *c = cap_remap[*c];
                }
            }
        }

        let stage_name = if member_descs.len() == 1 {
            format!(
                "recursive_group_{}_{}",
                member_descs[0].cte_name, output_spools[0]
            )
        } else {
            let names: Vec<&str> = member_descs.iter().map(|m| m.cte_name.as_str()).collect();
            format!("recursive_group_{}", names.join("_"))
        };
        self.stages.push(PipelineStageDesc {
            name: stage_name,
            stage: StreamingStageDesc::from_source(SourceDesc::Empty),
            sink: SinkDesc::RecursiveGroup(Box::new(RecursiveGroupDriverDesc {
                members: member_descs,
                captured_outer_spools,
                multi_row_indexes,
                variants,
                row_stop_limit: self.row_stop_limits.remove(&group_id),
            })),
        });
        self.group_spools.insert(group_id, output_spools.clone());
        Ok(output_spools)
    }

    /// ENG-4: whether captured input `cap_id` is an indexed base-table scan that a step
    /// template may read directly (probing an index or building a lazy hash table) rather
    /// than through a spool materialized before the recursion starts.
    fn is_adaptive_candidate(&self, cap_id: NodeId) -> bool {
        if !self.optimize_enabled || self.spool_ids.contains_key(&cap_id) {
            return false;
        }
        let RelNode::Scan { table_id, .. } = self.graph.node(cap_id) else {
            return false;
        };
        self.catalog
            .list_indexes(*table_id)
            .is_ok_and(|indexes| !indexes.is_empty())
    }

    /// Lower one semi-naive evaluation variant of a step branch into its own template.
    ///
    /// `mode` and `adaptive_scans` choose how joins against ENG-4 candidates lower; with
    /// [`AdaptiveLowering::Off`] every captured input reads its outer spool. Returns the
    /// variant (with `adaptive: None`) and the tables its index joins probe.
    #[allow(clippy::too_many_arguments)]
    fn lower_step_variant(
        &mut self,
        group: &StepGroupCtx<'_>,
        m_idx: usize,
        branch_split: &RecursiveStepBranchSplit,
        leaf_assignments: &[(NodeId, CteId, RecursiveSelfRole)],
        mode: AdaptiveLowering,
        adaptive_scans: &BTreeSet<NodeId>,
        label: String,
        multi_row_indexes: &mut Vec<MultiRowIndexSpec>,
        shared_hoist_registry: &mut HashMap<HoistSignature, usize>,
    ) -> Result<(StepVariantDesc, Vec<AdaptiveInnerTable>)> {
        let m = &group.members[m_idx];
        let target_schema = group.member_descs[m_idx].schema.clone();
        let step_root = branch_split.step_root;
        let strict_leaves = strict_leaf_nodes(self.graph, step_root);

        let mut external_spools: Vec<StepExternalSpool> = Vec::new();
        let mut get_ext = |ext: StepExternalSpool| -> usize {
            if let Some(pos) = external_spools.iter().position(|e| *e == ext) {
                pos
            } else {
                let pos = external_spools.len();
                external_spools.push(ext);
                pos
            }
        };
        let mut step_spool_ids = BTreeMap::new();
        let mut leaf_roles = HashMap::new();
        let mut non_empty_guards = Vec::new();

        // Register delta / working leaves first so single-member linear steps keep
        // local spool 0 for the frontier.
        for &(leaf_id, target_cte_id, role) in leaf_assignments {
            let target_m = group.cte_to_member[&target_cte_id];
            leaf_roles.insert(leaf_id, (target_m, role));
            let ext = match role {
                RecursiveSelfRole::Working | RecursiveSelfRole::Delta => {
                    StepExternalSpool::MemberDelta(target_m)
                }
                RecursiveSelfRole::State => StepExternalSpool::KeyedStateScan,
                RecursiveSelfRole::Old => StepExternalSpool::MemberOldScan(target_m),
                RecursiveSelfRole::New => StepExternalSpool::MemberNewScan(target_m),
            };
            let local_spool = get_ext(ext);
            step_spool_ids.insert(
                leaf_id,
                (local_spool, self.schemas[leaf_id.0 as usize].clone(), false),
            );
            if strict_leaves.contains(&leaf_id) && role != RecursiveSelfRole::State {
                let guard = (target_m, role);
                if !non_empty_guards.contains(&guard) {
                    non_empty_guards.push(guard);
                }
            }
        }
        for &cap_id in &branch_split.captured_inputs {
            // An adaptive scan stays a plain `Scan` node inside this template.
            if adaptive_scans.contains(&cap_id) {
                continue;
            }
            let cap_idx = group.cap_node_to_idx[&cap_id];
            let (_, ref cap_cols, cap_ordered) = group.captured_info[cap_idx];
            let local_spool = get_ext(StepExternalSpool::CapturedOuter(cap_idx));
            step_spool_ids.insert(cap_id, (local_spool, cap_cols.clone(), cap_ordered));
        }

        let num_external = external_spools.len();
        let state_keys = match &m.mode {
            crate::sql::ir::RecursiveMode::Keyed {
                key_col_indices, ..
            } => key_col_indices.clone(),
            _ => Vec::new(),
        };
        let mut step_lowerer = PhysicalLowerer {
            catalog: self.catalog,
            graph: self.graph,
            schemas: self.schemas.clone(),
            ref_counts: self.ref_counts.clone(),
            optimize_enabled: self.optimize_enabled,
            index_stamps: self.index_stamps,
            stages: Vec::new(),
            num_spools: num_external,
            num_hash_joins: 0,
            num_nljs: 0,
            num_temporal_joins: 0,
            state_keys,
            leaf_roles,
            multi_row_indexes: (!m.mode.is_keyed()).then_some(multi_row_indexes),
            spool_ids: step_spool_ids,
            group_spools: BTreeMap::new(),
            row_stop_limits: BTreeMap::new(),
            adaptive_mode: mode,
            adaptive_scans: adaptive_scans.clone(),
            index_join_tables: Vec::new(),
            last_inlj_key_columns: Vec::new(),
        };
        if m.mode.is_keyed() {
            // Evaluate a subplan with several consumers once per round, as outside recursion.
            // The key index still serves references that only rename or filter the CTE.
            for &id in &branch_split.dependent_nodes {
                if id == step_root
                    || step_lowerer.ref_counts[id.0 as usize] <= 1
                    || branch_split.nested_nodes.contains(&id)
                    || is_self_ref_chain(self.graph, id)
                {
                    continue;
                }
                let (stage, cols) = step_lowerer.lower_node_uncached(id, None)?;
                let (spool_id, ordered) = match stage.source {
                    SourceDesc::Spool { spool_id, ordered } if stage.ops.is_empty() => {
                        (spool_id, ordered)
                    }
                    _ => {
                        let spool_id = step_lowerer.alloc_spool();
                        step_lowerer.stages.push(PipelineStageDesc {
                            name: format!("cte_spool_{spool_id}"),
                            stage,
                            sink: SinkDesc::CteSpool { spool_id },
                        });
                        (spool_id, false)
                    }
                };
                step_lowerer.spool_ids.insert(id, (spool_id, cols, ordered));
            }
        }
        let (mut step_final, step_cols) = step_lowerer.lower_node(step_root, None)?;
        let step_expected = &self.schemas[step_root.0 as usize];
        if &step_cols != step_expected {
            let slots = cols_to_slot_map(&step_cols);
            let exprs = step_expected
                .iter()
                .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            step_final.ops.push(OpDesc::Project {
                exprs,
                output_schema: step_lowerer.schema_for_cols(step_expected),
                output_types: step_lowerer.types_for_cols(step_expected),
            });
        }
        let index_join_tables = std::mem::take(&mut step_lowerer.index_join_tables);
        let mut step_plan = PipelinePlan {
            num_spools: step_lowerer.num_spools,
            num_hash_joins: step_lowerer.num_hash_joins,
            num_nljs: step_lowerer.num_nljs,
            num_temporal_joins: step_lowerer.num_temporal_joins,
            stages: step_lowerer.stages,
            final_stage: step_final,
            output_schema: Arc::clone(&target_schema),
            serial: false,
        };
        step_plan.validate_with_external_spools(num_external)?;
        let cls = step_plan.classify_recursive_step(&external_spools);

        // Invariant hash tables over the same captured input or the same self-contained
        // base-table read are built once, across product-rule variants and both ENG-4 modes.
        let mut shared_hoist_keys = vec![None; step_plan.stages.len()];
        for (st_idx, st) in step_plan.stages.iter().enumerate() {
            if !cls.hoisted[st_idx] {
                continue;
            }
            let SinkDesc::HashJoinBuild {
                right_schema,
                right_keys,
                null_safe,
                ..
            } = &st.sink
            else {
                continue;
            };
            let source = if st.stage.ops.is_empty()
                && let SourceDesc::Spool { spool_id, .. } = st.stage.source
                && let Some(&StepExternalSpool::CapturedOuter(cap_idx)) =
                    external_spools.get(spool_id)
            {
                format!("captured#{cap_idx}")
            } else if st.stage.is_self_contained() {
                format!("{:?}", st.stage)
            } else {
                continue;
            };
            let sig = (
                source,
                format!("{right_keys:?}"),
                null_safe.clone(),
                Arc::clone(right_schema),
            );
            let next_id = shared_hoist_registry.len();
            let hkey = *shared_hoist_registry.entry(sig).or_insert(next_id);
            shared_hoist_keys[st_idx] = Some(hkey);
        }

        Ok((
            StepVariantDesc {
                target_member_idx: m_idx,
                label,
                external_spools,
                non_empty_guards,
                step_plan,
                hoisted: cls.hoisted,
                scan_state: cls.scan_state,
                read_old_scans: cls.read_old_scans,
                read_new_scans: cls.read_new_scans,
                shared_hoist_keys,
                adaptive: None,
            },
            index_join_tables,
        ))
    }

    /// The recursive group whose rows `id` returns one for one, if nothing else reads it and
    /// each round appends to its result (`UNION ALL`).
    fn row_stop_group(&self, mut id: NodeId) -> Option<NodeId> {
        loop {
            if self.ref_counts[id.0 as usize] > 1 {
                return None;
            }
            match self.graph.node(id) {
                RelNode::Project { input, .. } | RelNode::Boundary { input } => id = *input,
                RelNode::RecursiveOutput { group, .. } => {
                    let RelNode::RecursiveGroup { members } = self.graph.node(*group) else {
                        return None;
                    };
                    let [member] = members.as_slice() else {
                        return None;
                    };
                    let appends = !member.mode.is_keyed() && !member.mode.distinct();
                    return (appends && self.ref_counts[group.0 as usize] == 1).then_some(*group);
                }
                _ => return None,
            }
        }
    }

    fn can_push_limit_hint(&self, id: NodeId) -> bool {
        if self.ref_counts[id.0 as usize] > 1 {
            return false;
        }
        match self.graph.node(id) {
            RelNode::Scan { .. } => true,
            RelNode::Project { input, .. } | RelNode::Boundary { input } => {
                self.can_push_limit_hint(*input)
            }
            _ => false,
        }
    }

    /// The single selectivity notion behind every INLJ side choice in [`Self::lower_join`].
    ///
    /// "Selective" means "expected to emit substantially fewer rows than a plain scan of
    /// its leaves", which is exactly what makes a subplan a good INLJ *outer* side (few
    /// index probes) and a poor INLJ *inner* side. Both `lower_join` decisions consult this
    /// one graph-level predicate, so the flipped branch and the normal branch can no longer
    /// disagree. A descriptor-level equivalent cannot do this job: every pipeline breaker
    /// (aggregate, distinct, sort) lowers to an op-less `SourceDesc::Spool`, which erases
    /// the row-reducing shape that produced it.
    ///
    /// The match is exhaustive on purpose: a new `RelNode` variant must be classified
    /// deliberately rather than silently defaulting to "not selective".
    fn node_is_filtered_or_selective(&self, id: NodeId) -> bool {
        match self.graph.node(id) {
            // A filter that follows from the join itself says nothing about which side is the
            // smaller one, because the other side has it as well.
            RelNode::Scan {
                pushed_filters: filters,
                ..
            } if self.graph.only_derived(filters) => false,
            RelNode::Filter { input, predicates } if self.graph.only_derived(predicates) => {
                self.node_is_filtered_or_selective(*input)
            }
            // Bounded, or already carrying a predicate.
            RelNode::Empty { .. } | RelNode::Values { .. } | RelNode::Filter { .. } => true,
            RelNode::Scan {
                pushed_filters,
                row_id_range,
                index_hint,
                ..
            } => !pushed_filters.is_empty() || row_id_range.is_some() || index_hint.is_some(),
            // `ViewScan` holds only a view name, a registration id and a projection: it
            // carries no predicate of its own, so it is never selective by itself.
            RelNode::ViewScan { .. } => false,
            // Row-count preserving: inherit the input's selectivity.
            RelNode::Project { input, .. }
            | RelNode::Window { input, .. }
            | RelNode::Boundary { input }
            | RelNode::Negate { input } => self.node_is_filtered_or_selective(*input),
            // Inherently row-reducing: one output row per group / per distinct key,
            // however unselective the input was.
            RelNode::Aggregate { .. } | RelNode::Distinct { .. } => true,
            RelNode::TopK { input, limit, .. } => {
                limit.is_some() || self.node_is_filtered_or_selective(*input)
            }
            // A semi/anti join can only filter its left input. Every other join kind can
            // emit more rows than its left input, so it is not selective on its own.
            RelNode::Join { kind, .. } => match kind {
                JoinKind::Semi | JoinKind::Anti => true,
                JoinKind::Inner
                | JoinKind::Left
                | JoinKind::Full
                | JoinKind::Cross
                | JoinKind::Single
                | JoinKind::Mark { .. }
                | JoinKind::Asof => false,
            },
            // An inner join of three or more inputs can emit more rows than any of them.
            RelNode::MultiwayJoin { .. } => false,
            // Only as selective as its least selective branch.
            RelNode::UnionAll { inputs, .. } => inputs
                .iter()
                .all(|&i| self.node_is_filtered_or_selective(i)),
            // Recursive CTEs and amplifying table functions can expand rows, so treat as non-selective.
            RelNode::RecursiveGroup { .. }
            | RelNode::RecursiveOutput { .. }
            | RelNode::RecursiveSelfRef { .. }
            | RelNode::TableFunc { .. } => false,
            // Removed by decorrelation before lowering; `lower_node_uncached` rejects it.
            RelNode::Apply { .. } => false,
        }
    }

    fn indexed_rec_leaf(&self, mut node: NodeId) -> Option<(NodeId, usize, RecursiveSelfRole)> {
        loop {
            match self.graph.node(node) {
                RelNode::Project { input, .. } | RelNode::Filter { input, .. } => node = *input,
                RelNode::RecursiveSelfRef { .. } => break,
                _ => return None,
            }
        }
        let &(member_idx, role) = self.leaf_roles.get(&node)?;
        match role {
            RecursiveSelfRole::State if !self.state_keys.is_empty() => {
                Some((node, member_idx, role))
            }
            RecursiveSelfRole::Old | RecursiveSelfRole::New if self.multi_row_indexes.is_some() => {
                Some((node, member_idx, role))
            }
            _ => None,
        }
    }

    /// Trace column-only renames and restrictions to a Mode I `State` leaf or Mode F `Old`/`New`
    /// leaf so equi-joins probe the persistent recursive index directly instead of scanning all
    /// accumulated rows each round.
    fn recursive_lookup(
        &mut self,
        right: NodeId,
        stage: &StreamingStageDesc,
        left_keys: &[VecExpr],
        right_keys: &[VecExpr],
    ) -> Option<RecursiveLookupPlan> {
        let (leaf, member_idx, role) = self.indexed_rec_leaf(right)?;
        let mut projection: Vec<_> = (0..self.schemas[leaf.0 as usize].len()).collect();
        let mut filters = Vec::new();
        for op in &stage.ops {
            match op {
                OpDesc::Project { exprs, .. } => {
                    projection = exprs
                        .iter()
                        .map(|e| match e {
                            VecExpr::Column { index, .. } => Some(projection[*index]),
                            _ => None,
                        })
                        .collect::<Option<_>>()?
                }
                OpDesc::Filter { predicate } => {
                    filters.push((projection.clone(), predicate.clone()))
                }
                _ => return None,
            }
        }
        match role {
            RecursiveSelfRole::State => {
                if right_keys.len() < self.state_keys.len() {
                    return None;
                }
                let positions = self
                    .state_keys
                    .iter()
                    .map(|key| {
                        right_keys.iter().enumerate().position(|(i, e)| {
                            matches!(e, VecExpr::Column { index, data_type, .. }
                                if projection[*index] == *key
                                    && left_keys[i].inferred_type() == Some(*data_type))
                        })
                    })
                    .collect::<Option<_>>()?;
                Some(RecursiveLookupPlan {
                    target: RecursiveLookupTarget::KeyedState,
                    projection,
                    filters,
                    positions,
                })
            }
            RecursiveSelfRole::Old | RecursiveSelfRole::New => {
                let mut key_cols = Vec::new();
                let mut positions = Vec::new();
                for (i, e) in right_keys.iter().enumerate() {
                    if let VecExpr::Column {
                        index, data_type, ..
                    } = e
                        && left_keys[i].inferred_type() == Some(*data_type)
                    {
                        let src_col = projection[*index];
                        if !key_cols.contains(&src_col) {
                            key_cols.push(src_col);
                            positions.push(i);
                        }
                    }
                }
                if key_cols.is_empty() {
                    return None;
                }
                let indexes = self.multi_row_indexes.as_mut()?;
                let spec = MultiRowIndexSpec {
                    member_idx,
                    key_cols,
                };
                let index_slot = if let Some(pos) = indexes.iter().position(|s| *s == spec) {
                    pos
                } else {
                    let pos = indexes.len();
                    indexes.push(spec);
                    pos
                };
                let target = if role == RecursiveSelfRole::Old {
                    RecursiveLookupTarget::MemberOld { index_slot }
                } else {
                    RecursiveLookupTarget::MemberNew { index_slot }
                };
                Some(RecursiveLookupPlan {
                    target,
                    projection,
                    filters,
                    positions,
                })
            }
            _ => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn lower_join(
        &mut self,
        left: NodeId,
        right: NodeId,
        kind: JoinKind,
        mark_col: Option<ColId>,
        eq_keys: &[JoinEqKey],
        residual: &[MirExpr],
        range_pred: Option<&RangeJoinPred>,
    ) -> Result<(StreamingStageDesc, Vec<ColId>)> {
        // An inner join may be oriented either way by the cost model.
        // Prefer probing a Mode I `State` or Mode F `Old`/`New` index over scanning it.
        if kind == JoinKind::Inner
            && range_pred.is_none()
            && !eq_keys.is_empty()
            && self.indexed_rec_leaf(left).is_some()
            && self.indexed_rec_leaf(right).is_none()
        {
            let flipped = eq_keys
                .iter()
                .map(|k| JoinEqKey {
                    left: k.right.clone(),
                    right: k.left.clone(),
                    null_safe: k.null_safe,
                })
                .collect::<Vec<_>>();
            return self.lower_join(right, left, kind, mark_col, &flipped, residual, None);
        }
        // ENG-4: put an adaptive base-table scan on the inner side of an inner equi-join, so
        // it is either probed through its index or built once into a hoisted hash table
        // rather than scanned in full every round. A recursive index probe wins over it.
        if self.adaptive_mode != AdaptiveLowering::Off
            && kind == JoinKind::Inner
            && range_pred.is_none()
            && !eq_keys.is_empty()
            && self.adaptive_scans.contains(&left)
            && !self.adaptive_scans.contains(&right)
            && self.indexed_rec_leaf(right).is_none()
        {
            let flipped = eq_keys
                .iter()
                .map(|k| JoinEqKey {
                    left: k.right.clone(),
                    right: k.left.clone(),
                    null_safe: k.null_safe,
                })
                .collect::<Vec<_>>();
            return self.lower_join(right, left, kind, mark_col, &flipped, residual, None);
        }
        let forced = match self.adaptive_mode {
            AdaptiveLowering::Off => self.catalog.forced_join(),
            _ => ForcedJoin::No,
        };
        let can_try_inlj = self.optimize_enabled
            && forced != ForcedJoin::Hash
            && range_pred.is_none()
            && !eq_keys.is_empty()
            && eq_keys.iter().all(|k| !k.null_safe)
            && matches!(
                kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
            );

        // Adaptive scans only take the ENG-4 path below.
        let left_is_scan = self.ref_counts[left.0 as usize] == 1
            && !self.spool_ids.contains_key(&left)
            && !self.adaptive_scans.contains(&left)
            && matches!(self.graph.node(left), RelNode::Scan { .. });
        let right_is_scan = self.ref_counts[right.0 as usize] == 1
            && !self.spool_ids.contains_key(&right)
            && !self.adaptive_scans.contains(&right)
            && matches!(self.graph.node(right), RelNode::Scan { .. });

        // Cache lowered sides so fallback to HashJoin/NLJ never duplicates upstream stages.
        let mut lowered_left: Option<(StreamingStageDesc, Vec<ColId>)> = None;
        let mut lowered_right: Option<(StreamingStageDesc, Vec<ColId>)> = None;
        // Index stamps pushed while speculatively lowering `right` below, held back until
        // that lowered stage is actually consumed. See the comment at the drain site.
        let mut pending_right_stamps: Vec<(IndexId, TableId)> = Vec::new();

        // ENG-4 index template: the frontier-derived outer side probes the adaptive scan's
        // index. The driver only runs this template while the cumulative frontier is small
        // relative to the table, so the outer side counts as selective.
        if can_try_inlj
            && self.adaptive_mode == AdaptiveLowering::Index
            && self.adaptive_scans.contains(&right)
        {
            let (mut l_stage, l_cols) = self.lower_node(left, None)?;
            if let Some(out_cols) =
                self.try_build_inlj(&mut l_stage, &l_cols, right, kind, eq_keys, residual, true)?
            {
                if let RelNode::Scan {
                    table_id,
                    table_name,
                    ..
                } = self.graph.node(right)
                    && !self
                        .index_join_tables
                        .iter()
                        .any(|t| t.table_id == *table_id)
                {
                    self.index_join_tables.push(AdaptiveInnerTable {
                        table_id: *table_id,
                        name: table_name.clone(),
                        key_columns: std::mem::take(&mut self.last_inlj_key_columns),
                    });
                }
                return Ok((l_stage, out_cols));
            }
            lowered_left = Some((l_stage, l_cols));
        }

        // For Inner joins where `right` is already selective while `left` is an unfiltered
        // indexed scan, prefer probing `left`'s index from the selective `right` outer.
        if can_try_inlj
            && kind == JoinKind::Inner
            && left_is_scan
            && forced != ForcedJoin::LookUpRight
        {
            let right_selective = self.node_is_filtered_or_selective(right);
            let left_selective = self.node_is_filtered_or_selective(left);
            if forced == ForcedJoin::LookUpLeft || right_selective && !left_selective {
                // Lowering `right` stamps its `index_hint` index (if any) into
                // `self.index_stamps`. This attempt is speculative, so those stamps are
                // only valid if `r_stage` survives; the drain below parks them until then.
                let stamp_mark = self.index_stamps.len();
                let (mut r_stage, r_cols) = self.lower_node(right, None)?;
                let flipped_eq: Vec<JoinEqKey> = eq_keys
                    .iter()
                    .map(|k| JoinEqKey {
                        left: k.right.clone(),
                        right: k.left.clone(),
                        null_safe: k.null_safe,
                    })
                    .collect();
                if let Some(out_cols) = self.try_build_inlj(
                    &mut r_stage,
                    &r_cols,
                    left,
                    JoinKind::Inner,
                    &flipped_eq,
                    residual,
                    true,
                )? {
                    return Ok((r_stage, out_cols));
                }
                // This attempt failed, so nothing stamped by lowering `right` is justified
                // yet. `try_build_inlj` only stamps on success, so everything added since
                // `stamp_mark` came from lowering `right`; park it until `r_stage` is used.
                // Draining here also keeps the second attempt's own stamps (from lowering
                // `left`, and from the index it picks) out of this range.
                pending_right_stamps = self.index_stamps.drain(stamp_mark..).collect();
                // Discarding `r_stage` cannot orphan a pushed pipeline stage: the second
                // attempt can only return early when `right_is_scan` holds, and lowering a
                // `RelNode::Scan` produces a bare `StreamingStageDesc` without pushing
                // anything into `self.stages`.
                lowered_right = Some((r_stage, r_cols));
            }
        }

        // Try IndexNestedLoopJoin with `right` as the indexed inner side.
        if can_try_inlj && right_is_scan && forced != ForcedJoin::LookUpLeft {
            // Same predicate as the flipped branch above: a descriptor-level test would
            // call every pipeline-breaker outer side (aggregate, distinct, sort) unselective
            // because breakers lower to an op-less `SourceDesc::Spool`.
            let outer_selective =
                forced == ForcedJoin::LookUpRight || self.node_is_filtered_or_selective(left);
            let (mut l_stage, l_cols) = self.lower_node(left, None)?;
            if let Some(out_cols) = self.try_build_inlj(
                &mut l_stage,
                &l_cols,
                right,
                kind,
                eq_keys,
                residual,
                outer_selective,
            )? {
                return Ok((l_stage, out_cols));
            }
            lowered_left = Some((l_stage, l_cols));
        }

        // Standard HashJoin or NestedLoopJoin: right side builds into an upstream breaker stage,
        // left side streams through the probe operator.
        let (r_stage, r_cols) = match lowered_right {
            Some(pair) => {
                // The speculative lowering of `right` is now part of the final plan, so the
                // stamps it pushed are justified. `push_index_stamp` de-duplicates by index
                // id, so re-adding them cannot double-stamp an index the INLJ attempts
                // already recorded.
                for (iid, tid) in pending_right_stamps {
                    push_index_stamp(self.index_stamps, iid, tid);
                }
                pair
            }
            None => self.lower_node(right, None)?,
        };
        let (mut l_stage, l_cols) = match lowered_left {
            Some(pair) => pair,
            None => self.lower_node(left, None)?,
        };

        let l_width = l_cols.len();
        let l_slots = cols_to_slot_map(&l_cols);
        let r_slots = cols_to_slot_map(&r_cols);
        let mut combined_slots = l_slots.clone();
        for (&cid, &r_slot) in &r_slots {
            combined_slots.insert(cid, l_width + r_slot);
        }

        let out_cols = match kind {
            JoinKind::Semi | JoinKind::Anti => l_cols.clone(),
            JoinKind::Mark { .. } => {
                let mut c = l_cols.clone();
                if let Some(mc) = mark_col {
                    c.push(mc);
                }
                c
            }
            JoinKind::Inner
            | JoinKind::Left
            | JoinKind::Full
            | JoinKind::Cross
            | JoinKind::Single
            | JoinKind::Asof => {
                let mut c = l_cols.clone();
                c.extend_from_slice(&r_cols);
                c
            }
        };

        let left_schema = self.schema_for_cols(&l_cols);
        let right_schema = self.schema_for_cols(&r_cols);
        let combined_schema = Self::concat_schemas(&left_schema, &right_schema);
        let output_schema = self.schema_for_cols(&out_cols);

        if let Some(rp) = range_pred {
            let left_ts = VecExpr::from_mir(&rp.left_ts, &l_slots, &self.graph.cols)?;
            let right_ts = VecExpr::from_mir(&rp.right_ts, &r_slots, &self.graph.cols)?;
            let mut parsed_keys = Vec::with_capacity(eq_keys.len());
            for k in eq_keys {
                let l_expr = VecExpr::from_mir(&k.left, &l_slots, &self.graph.cols)?;
                let r_expr = VecExpr::from_mir(&k.right, &r_slots, &self.graph.cols)?;
                let cmp = resolve_join_key_pair(l_expr.runtime_type(), r_expr.runtime_type());
                parsed_keys.push((k, l_expr, r_expr, cmp));
            }
            let deferred = parsed_keys.iter().any(|(_, l, r, cmp)| {
                *cmp == Comparison::Deferred
                    || (*cmp == Comparison::Tagged
                        && [l, r].iter().any(|e| {
                            matches!(
                                e.sort_key_type(&[]),
                                crate::exec::vec_expr::SortKeyType::Unknown
                            )
                        }))
            });

            let mut indexed_left_keys = Vec::new();
            let mut indexed_right_keys = Vec::new();
            let mut indexed_null_safe = Vec::new();
            let mut bloom_types = Vec::new();
            let mut all_typed = true;
            let mut deferred_eq = Vec::new();
            let mut residual_preds = Vec::new();

            if deferred && kind == JoinKind::Asof {
                for (k, l_expr, r_expr, _) in parsed_keys {
                    deferred_eq.push((l_expr, r_expr, k.null_safe));
                }
                all_typed = false;
            } else {
                for (k, l_expr, r_expr, cmp) in parsed_keys {
                    if cmp == Comparison::Tagged {
                        all_typed = false;
                    }
                    if deferred {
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
                        indexed_left_keys.push(gate(l_expr));
                        indexed_right_keys.push(gate(r_expr));
                        indexed_null_safe.push(k.null_safe);
                        bloom_types.push(DataType::Bool);
                        residual_preds.push(
                            VecExpr::Binary {
                                left: Box::new(VecExpr::from_mir(
                                    &k.left,
                                    &combined_slots,
                                    &self.graph.cols,
                                )?),
                                op: if k.null_safe {
                                    BinaryOp::IsNotDistinctFrom
                                } else {
                                    BinaryOp::Eq
                                },
                                right: Box::new(VecExpr::from_mir(
                                    &k.right,
                                    &combined_slots,
                                    &self.graph.cols,
                                )?),
                            }
                            .compile(),
                        );
                    } else {
                        if let Comparison::Fixed(t) = cmp {
                            bloom_types.push(t);
                        }
                        indexed_left_keys.push(l_expr);
                        indexed_right_keys.push(r_expr);
                        indexed_null_safe.push(k.null_safe);
                    }
                }
            }

            for r in residual {
                residual_preds.push(VecExpr::from_mir(r, &combined_slots, &self.graph.cols)?);
            }
            let residual_on = crate::exec::join_core::conjuncts(residual_preds);
            let bloom_types_opt =
                (all_typed && !indexed_right_keys.is_empty()).then_some(bloom_types);
            let mode = lower_temporal_mode(rp, &r_slots)?;
            let temporal_id = self.alloc_temporal_join();
            self.stages.push(PipelineStageDesc {
                name: format!("temporal_join_build_{temporal_id}"),
                stage: r_stage,
                sink: SinkDesc::TemporalJoinBuild {
                    temporal_id,
                    right_schema,
                    right_keys: indexed_right_keys,
                    null_safe: indexed_null_safe,
                    bloom_types: bloom_types_opt,
                    right_ts,
                    mode: mode.clone(),
                },
            });
            l_stage.ops.push(OpDesc::TemporalJoinProbe {
                temporal_id,
                kind,
                left_keys: indexed_left_keys,
                left_ts,
                deferred_eq,
                residual_on,
                mode,
                output_schema,
                serial: false,
            });
            return Ok((l_stage, out_cols));
        }

        if !eq_keys.is_empty() {
            let mut left_keys = Vec::with_capacity(eq_keys.len());
            let mut right_keys = Vec::with_capacity(eq_keys.len());
            let mut null_safe = Vec::with_capacity(eq_keys.len());
            for k in eq_keys {
                left_keys.push(VecExpr::from_mir(&k.left, &l_slots, &self.graph.cols)?);
                right_keys.push(VecExpr::from_mir(&k.right, &r_slots, &self.graph.cols)?);
                null_safe.push(k.null_safe);
            }
            let mut res_exprs = residual
                .iter()
                .map(|r| VecExpr::from_mir(r, &combined_slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            if matches!(
                kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
            ) && let Some(RecursiveLookupPlan {
                target,
                projection,
                filters,
                positions,
            }) = self.recursive_lookup(right, &r_stage, &left_keys, &right_keys)
            {
                for (i, key) in eq_keys.iter().enumerate() {
                    if !positions.contains(&i) {
                        res_exprs.push(
                            VecExpr::Binary {
                                left: Box::new(VecExpr::from_mir(
                                    &key.left,
                                    &combined_slots,
                                    &self.graph.cols,
                                )?),
                                op: if key.null_safe {
                                    BinaryOp::IsNotDistinctFrom
                                } else {
                                    BinaryOp::Eq
                                },
                                right: Box::new(VecExpr::from_mir(
                                    &key.right,
                                    &combined_slots,
                                    &self.graph.cols,
                                )?),
                            }
                            .compile(),
                        );
                    }
                }
                let residual_on = crate::exec::join_core::conjuncts(res_exprs);
                l_stage.ops.push(OpDesc::KeyedStateLookupJoin {
                    target,
                    kind,
                    left_keys: positions.iter().map(|&i| left_keys[i].clone()).collect(),
                    null_safe: positions.iter().map(|&i| null_safe[i]).collect(),
                    projection,
                    filters,
                    right_schema,
                    residual_on,
                    combined_schema,
                    output_schema,
                });
                return Ok((l_stage, out_cols));
            }
            let residual_on = crate::exec::join_core::conjuncts(res_exprs);
            let join_id = self.alloc_hash_join();
            self.stages.push(PipelineStageDesc {
                name: format!("hash_join_build_{join_id}"),
                stage: r_stage,
                sink: SinkDesc::HashJoinBuild {
                    join_id,
                    right_schema,
                    right_keys,
                    null_safe,
                },
            });
            l_stage.ops.push(OpDesc::HashJoinProbe {
                join_id,
                kind,
                left_keys,
                residual_on,
                combined_schema,
                output_schema,
            });
            Ok((l_stage, out_cols))
        } else {
            let mut on_exprs = residual
                .iter()
                .map(|r| VecExpr::from_mir(r, &combined_slots, &self.graph.cols))
                .collect::<Result<Vec<_>>>()?;
            let on = match on_exprs.len() {
                0 => None,
                1 => on_exprs.pop(),
                _ => Some(VecExpr::AndChain(on_exprs).compile()),
            };
            let nlj_id = self.alloc_nlj();
            self.stages.push(PipelineStageDesc {
                name: format!("nlj_build_{nlj_id}"),
                stage: r_stage,
                sink: SinkDesc::NestedLoopJoinBuild {
                    nlj_id,
                    right_schema,
                },
            });
            l_stage.ops.push(OpDesc::NestedLoopJoinProbe {
                nlj_id,
                kind,
                on,
                combined_schema,
                output_schema,
            });
            Ok((l_stage, out_cols))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_build_inlj(
        &mut self,
        outer_stage: &mut StreamingStageDesc,
        outer_cols: &[ColId],
        inner_scan_id: NodeId,
        kind: JoinKind,
        eq_keys: &[JoinEqKey],
        residual: &[MirExpr],
        outer_selective: bool,
    ) -> Result<Option<Vec<ColId>>> {
        // Caller invariants. Inlining the inner scan into the join op removes it as a
        // standalone node, so a shared scan would lose a consumer; and the INLJ operator
        // only implements these four join kinds.
        // An ENG-4 adaptive scan is private to its step template, which lowers it per use.
        debug_assert!(
            self.ref_counts[inner_scan_id.0 as usize] == 1
                || self.adaptive_scans.contains(&inner_scan_id),
            "try_build_inlj invariant violated: ref_counts[inner_scan_id] == 1 (the inner \
             scan must have exactly one consumer before it is inlined into the join)"
        );
        debug_assert!(
            matches!(
                kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti
            ),
            "try_build_inlj invariant violated: kind in {{Inner, Left, Semi, Anti}}, got {kind:?}"
        );

        let RelNode::Scan {
            table_id: right_table_id,
            table_name: right_table_name,
            cols: right_scan_cols,
            // `pushed_filters` is the *authoritative* predicate set for this scan: it is
            // replayed verbatim as `right_filters` on every fetched inner row below.
            pushed_filters: right_pushed_filters,
            // `row_id_range` and `index_hint` are deliberately ignored. They are access-path
            // *hints* derived from `pushed_filters` by `opt::access_path::extract_access_paths`,
            // which only ever adds them and never removes the originating conjunct, so every
            // predicate they encode is still enforced by `right_filters`. Dropping them costs
            // an optimization, never correctness. If `extract_access_paths` ever starts
            // consuming conjuncts, this site and the `index_hint` branch of the `Scan` arm in
            // `lower_node_uncached` must both be revisited first.
            ..
        } = self.graph.node(inner_scan_id)
        else {
            return Ok(None);
        };

        let Ok(indexes) = self.catalog.list_indexes(*right_table_id) else {
            return Ok(None);
        };
        if indexes.is_empty() {
            return Ok(None);
        }
        let Ok(schema) = self.catalog.table_schema(*right_table_id) else {
            return Ok(None);
        };

        let outer_slots = cols_to_slot_map(outer_cols);
        let mut right_cid_to_user: BTreeMap<ColId, usize> = BTreeMap::new();
        for &(tcr, cid) in right_scan_cols {
            if let TableColRef::User(u) = tcr {
                right_cid_to_user.insert(cid, u);
            }
        }

        // Map right user col -> (probe BoundExpr on outer, from_join_key)
        let mut probe_map: BTreeMap<usize, (BoundExpr, bool)> = BTreeMap::new();
        for k in eq_keys {
            if let MirExpr::Col(rc) = k.right
                && let Some(&u) = right_cid_to_user.get(&rc)
            {
                let col_type = schema.columns[u].data_type;
                let probe_b = k.left.to_bound_expr(&outer_slots, &self.graph.cols)?;
                if expr_compatible_with_index_col(&probe_b, col_type) {
                    probe_map.entry(u).or_insert((probe_b, true));
                }
            }
        }
        let empty_slots = BTreeMap::new();
        for conj in right_pushed_filters {
            if let MirExpr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = conj
            {
                let pair = match (left.as_ref(), right.as_ref()) {
                    (MirExpr::Col(c), rhs) if !rhs.has_cols() && !rhs.has_udf() => {
                        right_cid_to_user.get(c).map(|&u| (u, rhs))
                    }
                    (lhs, MirExpr::Col(c)) if !lhs.has_cols() && !lhs.has_udf() => {
                        right_cid_to_user.get(c).map(|&u| (u, lhs))
                    }
                    _ => None,
                };
                if let Some((u, val_mir)) = pair {
                    let col_type = schema.columns[u].data_type;
                    let val_b = val_mir.to_bound_expr(&empty_slots, &self.graph.cols)?;
                    if expr_compatible_with_index_col(&val_b, col_type) {
                        probe_map.entry(u).or_insert((val_b, false));
                    }
                }
            }
        }

        type JoinScore = (u8, usize, u8, usize, u32);
        struct Cand {
            score: JoinScore,
            index_id: IndexId,
            index_name: String,
            key_col_types: Vec<DataType>,
            key_columns: Vec<usize>,
            probe_exprs: Vec<BoundExpr>,
        }
        let mut best: Option<Cand> = None;
        for idx in &indexes {
            let mut probe_exprs = Vec::new();
            let mut key_col_types = Vec::new();
            let mut uses_join_key = false;
            for &col_idx in &idx.column_indices {
                if let Some((expr, from_join)) = probe_map.get(&col_idx) {
                    probe_exprs.push(expr.clone());
                    key_col_types.push(schema.columns[col_idx].data_type);
                    uses_join_key |= *from_join;
                } else {
                    break;
                }
            }
            if probe_exprs.is_empty() || !uses_join_key {
                continue;
            }
            let exact_unique = idx.unique && probe_exprs.len() == idx.column_indices.len();
            if !exact_unique && !outer_selective {
                continue;
            }
            let score = (
                u8::from(exact_unique),
                probe_exprs.len(),
                u8::from(idx.unique),
                usize::MAX - idx.column_indices.len(),
                u32::MAX - idx.index_id.0,
            );
            if best.as_ref().is_none_or(|c| score > c.score) {
                best = Some(Cand {
                    score,
                    index_id: idx.index_id,
                    index_name: idx.name.clone(),
                    key_columns: idx.column_indices[..probe_exprs.len()].to_vec(),
                    key_col_types,
                    probe_exprs,
                });
            }
        }

        let Some(cand) = best else {
            return Ok(None);
        };

        push_index_stamp(self.index_stamps, cand.index_id, *right_table_id);
        self.last_inlj_key_columns = cand.key_columns.clone();

        // Build compact right fetch layout `[_row_id?][right_projection...]`.
        let mut right_projection = Vec::new();
        let mut user_cids = Vec::new();
        let mut rid_cid = None;
        for &(tcr, cid) in right_scan_cols {
            match tcr {
                TableColRef::User(u) => {
                    right_projection.push(u);
                    user_cids.push(cid);
                }
                TableColRef::RowId => rid_cid = Some(cid),
            }
        }
        let right_include_row_id = rid_cid.is_some();
        let mut right_cols = Vec::with_capacity(right_scan_cols.len());
        if let Some(c) = rid_cid {
            right_cols.push(c);
        }
        right_cols.extend(user_cids);

        let right_slots = cols_to_slot_map(&right_cols);
        let right_output_types = self.types_for_cols(&right_cols);
        let right_schema = self.schema_for_cols(&right_cols);
        let right_compact_schema = Arc::clone(&right_schema);
        let right_widen_exprs: Vec<VecExpr> = right_cols
            .iter()
            .enumerate()
            .map(|(index, &cid)| {
                let info = self.graph.col_info(cid);
                VecExpr::Column {
                    index,
                    name: info.name.clone(),
                    data_type: info.data_type,
                }
            })
            .collect();

        let probe_exprs: Vec<VecExpr> = cand.probe_exprs.iter().map(VecExpr::from_bound).collect();

        let right_filters = right_pushed_filters
            .iter()
            .map(|f| VecExpr::from_mir(f, &right_slots, &self.graph.cols))
            .collect::<Result<Vec<_>>>()?;

        // Full ON predicate (including eq_keys for MVCC recheck!) bound to combined row.
        let mut combined_slots = outer_slots;
        for (&cid, &slot) in &right_slots {
            combined_slots.insert(cid, outer_cols.len() + slot);
        }
        let mut on_conjuncts = Vec::with_capacity(eq_keys.len() + residual.len());
        for k in eq_keys {
            on_conjuncts.push(
                VecExpr::Binary {
                    left: Box::new(VecExpr::from_mir(
                        &k.left,
                        &combined_slots,
                        &self.graph.cols,
                    )?),
                    op: BinaryOp::Eq,
                    right: Box::new(VecExpr::from_mir(
                        &k.right,
                        &combined_slots,
                        &self.graph.cols,
                    )?),
                }
                .compile(),
            );
        }
        for r in residual {
            on_conjuncts.push(VecExpr::from_mir(r, &combined_slots, &self.graph.cols)?);
        }
        let residual_on = match on_conjuncts.len() {
            0 => None,
            1 => on_conjuncts.pop(),
            _ => Some(VecExpr::AndChain(on_conjuncts).compile()),
        };

        let out_cols = match kind {
            JoinKind::Semi | JoinKind::Anti => outer_cols.to_vec(),
            _ => {
                let mut c = outer_cols.to_vec();
                c.extend_from_slice(&right_cols);
                c
            }
        };

        let outer_schema = self.schema_for_cols(outer_cols);
        let combined_schema = Self::concat_schemas(&outer_schema, &right_schema);
        let output_schema = self.schema_for_cols(&out_cols);

        outer_stage.ops.push(OpDesc::IndexNestedLoopJoin {
            kind,
            right_table_id: *right_table_id,
            right_table_name: right_table_name.clone(),
            right_index_id: cand.index_id,
            right_index_name: cand.index_name,
            key_col_types: cand.key_col_types,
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
        });

        Ok(Some(out_cols))
    }
}

fn cols_to_slot_map(cols: &[ColId]) -> BTreeMap<ColId, usize> {
    cols.iter().enumerate().map(|(i, &c)| (c, i)).collect()
}

fn lower_row_id_bounds(
    bounds: &MirRowIdBounds,
    cols: &[crate::sql::ir::ColInfo],
) -> Result<RowIdBounds> {
    let empty = BTreeMap::new();
    let lower = bounds
        .lower
        .as_ref()
        .map(|(e, incl)| Ok::<_, Error>((e.to_bound_expr(&empty, cols)?, *incl)))
        .transpose()?;
    let upper = bounds
        .upper
        .as_ref()
        .map(|(e, incl)| Ok::<_, Error>((e.to_bound_expr(&empty, cols)?, *incl)))
        .transpose()?;
    Ok(RowIdBounds { lower, upper })
}

fn is_numeric_type(dt: DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

#[doc(hidden)]
pub fn expr_compatible_with_index_col(expr: &BoundExpr, col_type: DataType) -> bool {
    match expr.inferred_type() {
        None => true,
        Some(t) if t == col_type => true,
        Some(t) if is_numeric_type(t) && is_numeric_type(col_type) => true,
        Some(DataType::VarChar) if col_type == DataType::Timestamp => true,
        _ => false,
    }
}

pub(crate) fn lower_temporal_mode(
    rp: &RangeJoinPred,
    r_slots: &BTreeMap<ColId, usize>,
) -> Result<TemporalJoinMode> {
    Ok(match &rp.mode {
        RangeJoinMode::Band {
            lower_offset,
            lower_inclusive,
            upper_offset,
            upper_inclusive,
            left_min_safe,
            left_max_safe,
            right_min_safe,
            right_max_safe,
            has_ts_diff,
        } => TemporalJoinMode::Band(BandBounds {
            lower_offset: *lower_offset,
            lower_inclusive: *lower_inclusive,
            upper_offset: *upper_offset,
            upper_inclusive: *upper_inclusive,
            left_min_safe: *left_min_safe,
            left_max_safe: *left_max_safe,
            right_min_safe: *right_min_safe,
            right_max_safe: *right_max_safe,
            has_ts_diff: *has_ts_diff,
        }),
        RangeJoinMode::AsofPredecessor => {
            let tie_col_indices = rp
                .asof_tie_cols
                .iter()
                .map(|c| {
                    r_slots.get(c).copied().ok_or_else(|| {
                        Error::InvalidSchema(format!(
                            "ASOF tie column {c} missing from right stage"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            TemporalJoinMode::Asof { tie_col_indices }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::binder::{
        ReadAccess, RelationCatalog, RelationTable, RelationView, bind_view_definition,
    };
    use crate::sql::opt::stats::TableStats;
    use crate::types::{ColumnDef, ViewId};

    /// Table `t` and view `v`, without a database, statistics or indexes.
    struct Plain {
        /// The registration of `v` when the query is planned.
        registration_id: u64,
    }

    const TABLE: TableId = TableId(7);

    fn schema() -> TableSchema {
        TableSchema {
            table_id: TABLE,
            name: "t".into(),
            version: 3,
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, true),
            ],
        }
    }

    fn view_columns() -> Vec<ColumnMeta> {
        vec![
            ColumnMeta::new("id", DataType::Int64, false),
            ColumnMeta::new("total", DataType::Float64, true),
        ]
    }

    impl RelationCatalog for Plain {
        fn lookup_udf(
            &self,
            _name: &str,
        ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
            Ok(None)
        }

        fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
            Ok((name == "t").then(|| RelationTable {
                table_id: TABLE,
                schema: schema(),
                indexes: Vec::new(),
            }))
        }

        fn relation_view(&self, name: &str) -> Option<RelationView> {
            (name == "v").then(|| RelationView {
                registration_id: 5,
                columns: view_columns(),
                has_contents: true,
            })
        }

        fn registered_view(&self, _id: ViewId) -> Option<u64> {
            None
        }

        fn read_access(&self, _name: &str) -> Result<Option<ReadAccess>> {
            Ok(None)
        }
    }

    impl TableStatsProvider for Plain {
        fn table_stats(&self, _id: TableId) -> Option<TableStats> {
            None
        }
    }

    impl PlanCatalog for Plain {
        fn table_schema(&self, _id: TableId) -> Result<TableSchema> {
            Ok(schema())
        }

        fn view_columns(&self, name: &str, registration_id: u64) -> Option<Vec<ColumnMeta>> {
            (name == "v" && registration_id == self.registration_id).then(view_columns)
        }
    }

    fn plan(sql: &str, registration_id: u64) -> Result<QueryPlan> {
        let catalog = Plain { registration_id };
        plan_query(&catalog, &bind_view_definition(&catalog, sql)?, true)
    }

    #[test]
    fn a_query_is_planned_without_a_database() {
        let planned = plan(
            "SELECT t.name, SUM(v.total) AS s FROM t JOIN v ON v.id = t.id GROUP BY t.name",
            5,
        )
        .unwrap();
        assert_eq!(planned.stamps.tables, [(TABLE, 3)]);
        assert_eq!(planned.stamps.views, [("v".to_string(), 5)]);
        assert_eq!(planned.stamps.indexes, []);
        let columns: Vec<_> = (planned.output_columns.iter())
            .map(|c| (c.name.as_str(), c.data_type))
            .collect();
        assert_eq!(
            columns,
            [("name", DataType::VarChar), ("s", DataType::Float64)]
        );
    }

    #[test]
    fn a_plan_depends_on_tables_that_the_optimizer_removed() {
        let planned = plan("SELECT id FROM t WHERE 1 = 2", 5).unwrap();
        assert!(matches!(planned.plan.final_stage.source, SourceDesc::Empty));
        assert_eq!(planned.stamps.tables, [(TABLE, 3)]);
    }

    #[test]
    fn a_view_that_was_created_again_is_not_the_bound_one() {
        let error = plan("SELECT total FROM v", 6).unwrap_err().to_string();
        assert!(
            error.contains("materialized view 'v' is no longer available"),
            "{error}"
        );
    }
}
