//! Stratified deterministic query optimizer over `PlanGraph` (§6).

pub mod access_path;
pub mod decorrelate;
pub mod derive;
mod group_key;
mod inline_cte;
pub mod join_order;
pub mod limit;
pub mod physical;
pub(crate) mod recursion;
pub mod rewrite;
mod row_order;
pub mod sample;
pub mod stats;
mod unused_joins;
pub mod view_keys;
pub mod wcoj;

use crate::error::{Error, Result};
use crate::sql::ir::validate::validate;
use crate::sql::ir::{ColId, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::stats::{PlanRule, TableStatsProvider};
use crate::sql::settings::MultiwayJoinMode;

#[derive(Debug, Clone)]
pub struct OptimizeConfig {
    pub max_rewrite_rounds: usize,
    pub enable_join_reorder: bool,
    pub enable_access_paths: bool,
    /// Check the plan after each pass, not only before the first and after the last one. Tests do
    /// that, to find the pass that breaks a plan. A plan that fails is an error either way.
    pub validate_each_pass: bool,
    /// Allow Phase 3c to plan worst-case optimal multiway joins (subject to the session's
    /// `multiway_join` setting). Off for incremental views, which have no such operator.
    pub enable_multiway_join: bool,
    /// Copy filters on join keys to the other side of the join.
    pub derive_join_filters: bool,
}

impl Default for OptimizeConfig {
    fn default() -> Self {
        Self {
            max_rewrite_rounds: 16,
            enable_join_reorder: true,
            enable_access_paths: true,
            validate_each_pass: cfg!(any(test, feature = "test-hooks")),
            enable_multiway_join: true,
            derive_join_filters: true,
        }
    }
}

/// Run the full 4-phase stratified optimizer over `graph`:
/// 1. Expression simplification + Neumann & Kemper `Apply` decorrelation
/// 2. Fixed-point logical rewrites (CNF predicate pushdown, `ColId` pruning, redundant elimination)
/// 3. Cost-based DPccp/greedy join ordering + build-side orientation
/// 4. Access-path extraction (`_row_id` bounds & secondary index hints), the method of each join, and
///    indexes for `ORDER BY … LIMIT`, `MIN`, `MAX` and `DISTINCT`
pub fn optimize(graph: PlanGraph, provider: &dyn TableStatsProvider) -> Result<PlanGraph> {
    optimize_with_config(graph, provider, &OptimizeConfig::default())
}

pub fn optimize_with_config(
    graph: PlanGraph,
    provider: &dyn TableStatsProvider,
    cfg: &OptimizeConfig,
) -> Result<PlanGraph> {
    let mut plan = Optimizer {
        graph,
        provider,
        cfg,
        changes: 0,
        meta: None,
        entered: Vec::new(),
    };
    validate(&plan.graph, true)?;
    plan.run()?;
    validate(&plan.graph, false)?;
    Ok(plan.graph)
}

/// A rewrite of phase 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rewrite {
    Simplify,
    CommonConditions,
    PushDown,
    Prune,
    Eliminate,
    UnusedJoins,
    EnterRecursions,
}

impl Rewrite {
    /// In the order in which they run.
    const ALL: [Self; 7] = [
        Self::Simplify,
        Self::CommonConditions,
        Self::PushDown,
        Self::Prune,
        Self::Eliminate,
        Self::UnusedJoins,
        Self::EnterRecursions,
    ];

    /// Whether one run does all that there is to do, so that it only has to run again after another
    /// rewrite has changed the plan. The others can make new work for themselves.
    fn is_done_at_once(self) -> bool {
        matches!(self, Self::CommonConditions | Self::Prune)
    }
}

/// A plan, and what is known about it.
struct Optimizer<'a> {
    graph: PlanGraph,
    provider: &'a dyn TableStatsProvider,
    cfg: &'a OptimizeConfig,
    /// How often the plan was changed.
    changes: usize,
    /// The estimates for the plan as it is now, if a pass needed them since the last change.
    meta: Option<PlanMeta>,
    entered: recursion::Entered,
}

impl Optimizer<'_> {
    /// Every pass that has changed the plan has to call this.
    fn changed(&mut self) -> Result<()> {
        self.changes += 1;
        self.meta = None;
        if self.cfg.validate_each_pass {
            validate(&self.graph, false)?;
        }
        Ok(())
    }

    /// Run a pass that needs the estimates. They are only worked out if the last pass that did so
    /// was followed by a change.
    fn with_meta(
        &mut self,
        pass: impl FnOnce(&mut PlanGraph, &PlanMeta, &dyn TableStatsProvider) -> Result<bool>,
    ) -> Result<bool> {
        let meta = match self.meta.take() {
            Some(meta) => meta,
            None => stats::compute_meta(&self.graph, self.provider)?,
        };
        let has_changed = pass(&mut self.graph, &meta, self.provider)?;
        if has_changed {
            self.changed()?;
        } else {
            self.meta = Some(meta);
        }
        Ok(has_changed)
    }

    fn uses(&self, rule: PlanRule) -> bool {
        self.cfg.enable_access_paths && !self.provider.is_off(rule)
    }

    /// Returns whether the plan has changed.
    fn rewrite(&mut self, rewrite: Rewrite) -> Result<bool> {
        let graph = &mut self.graph;
        let has_changed = match rewrite {
            Rewrite::Simplify => rewrite::simplify_exprs(graph),
            Rewrite::CommonConditions => {
                self.uses(PlanRule::CommonConditions)
                    && rewrite::factor_common_conditions(&mut self.graph)
            }
            Rewrite::PushDown => rewrite::pushdown_predicates(graph)?,
            Rewrite::Prune => rewrite::prune_columns(graph)?,
            Rewrite::EnterRecursions => {
                self.uses(PlanRule::EnterRecursion)
                    && recursion::has_recursion(&self.graph)
                    && recursion::filters_enter(&mut self.graph, &mut self.entered)
            }
            // The other two count their changes themselves.
            Rewrite::Eliminate => {
                return self.with_meta(|graph, meta, _| rewrite::eliminate_redundant(graph, meta));
            }
            // Also for the circuits of views. What it needs to know about keys only comes from the
            // query then, since their statistics have no indexes.
            Rewrite::UnusedJoins => {
                return Ok(!self.provider.is_off(PlanRule::UnusedJoins)
                    && unused_joins::has_candidates(&self.graph)
                    && self.with_meta(|graph, meta, _| {
                        unused_joins::remove_unused_joins(graph, meta)
                    })?);
            }
        };
        if has_changed {
            self.changed()?;
        }
        Ok(has_changed)
    }

    /// Phase 2: run each rewrite until none of them finds anything.
    fn rewrite_all(&mut self) -> Result<()> {
        // Nested boundaries disappear from the inside out, each after its filters have reached the
        // scan, which can take two rounds.
        let is_boundary = |n: &&RelNode| matches!(n, RelNode::Boundary { .. });
        let boundaries = self.graph.nodes.iter().filter(is_boundary).count();
        // By rewrite, the state of the plan in which it has nothing to do.
        let mut done_at = [None; Rewrite::ALL.len()];
        for _ in 0..self.cfg.max_rewrite_rounds + 2 * boundaries {
            for (at, rewrite) in Rewrite::ALL.into_iter().enumerate() {
                if done_at[at] == Some(self.changes) {
                    continue;
                }
                let has_changed = self.rewrite(rewrite)?;
                if !has_changed || rewrite.is_done_at_once() {
                    done_at[at] = Some(self.changes);
                }
            }
            if done_at.iter().all(|&at| at == Some(self.changes)) {
                return match self.cfg.validate_each_pass {
                    true => self.check_rewrites(),
                    false => Ok(()),
                };
            }
        }
        Ok(())
    }

    /// For tests: whether really no rewrite has anything to do.
    fn check_rewrites(&mut self) -> Result<()> {
        // Do not trust the estimates of an earlier pass either.
        self.meta = None;
        for rewrite in Rewrite::ALL {
            if self.rewrite(rewrite)? {
                let problem = format!("{rewrite:?} was not done after phase 2");
                return Err(Error::SqlPlan(problem));
            }
        }
        Ok(())
    }

    fn run(&mut self) -> Result<()> {
        // Phase 1: Initial simplification + subquery decorrelation
        rewrite::simplify_exprs(&mut self.graph);
        if self.cfg.validate_each_pass {
            validate(&self.graph, true)?;
        }
        if self.uses(PlanRule::CopyCte)
            && inline_cte::copy_simple_ctes(&mut self.graph)?
            && self.cfg.validate_each_pass
        {
            validate(&self.graph, true)?;
        }
        decorrelate::decorrelate(&mut self.graph)?;
        self.changed()?;

        // Phase 2: Fixed-point logical rewrites
        self.rewrite_all()?;

        // Phase 2a: Columns that a key in `GROUP BY` decides leave it. Then they do not have to come
        // out of the inputs either.
        if self.uses(PlanRule::GroupByKey) && self.with_meta(group_key::group_by_keys_only)? {
            self.rewrite_all()?;
        }

        // Phase 2b: Temporal band join recognition before join reordering can split predicates.
        if rewrite::extract_band_joins(&mut self.graph)? {
            self.changed()?;
        }

        // Phase 3: Cost-based join ordering & build-side orientation
        let with_outer_joins = self.uses(PlanRule::OuterJoinOrder);
        if self.cfg.enable_join_reorder
            && self.with_meta(|graph, meta, provider| {
                join_order::reorder_joins(graph, meta, provider, with_outer_joins)
            })?
        {
            // One quick post-reorder pass to prune/fuse any newly exposed simplifications.
            for rewrite in [Rewrite::PushDown, Rewrite::Prune, Rewrite::Eliminate] {
                self.rewrite(rewrite)?;
            }
        }

        // Phase 3c: Worst-case optimal multiway joins over cyclic cores (ENG-8)
        if self.cfg.enable_join_reorder
            && self.cfg.enable_multiway_join
            && self.provider.multiway_join_mode() != MultiwayJoinMode::Off
            && wcoj::has_joins(&self.graph)
            && self.with_meta(wcoj::select_multiway_joins)?
        {
            self.rewrite(Rewrite::Prune)?;
        }

        // Phase 3d: Filters that follow from join keys. Not earlier, because a join that they reduce
        // on both sides returns as many rows as before, and the estimates above would not know that.
        if self.cfg.derive_join_filters
            && derive::derive_join_filters(&mut self.graph, self.provider)?
        {
            self.changed()?;
            if self.rewrite(Rewrite::EnterRecursions)? {
                self.rewrite(Rewrite::PushDown)?;
            }
        }

        // Phase 3e: `ORDER BY … LIMIT` below left joins and unions
        if self.uses(PlanRule::LimitBelow)
            && limit::pass_limits_down(&mut self.graph, self.provider)?
        {
            self.changed()?;
        }

        if !self.cfg.enable_access_paths {
            return Ok(());
        }
        // Phase 4a: Access-path extraction (`_row_id` bounds & secondary index hints)
        access_path::extract_access_paths(&mut self.graph, self.provider);
        self.changed()?;

        // Phase 4b: Several joins instead of one with `OR`, and the method of each join
        if self.uses(PlanRule::OrJoins)
            && physical::or_joins::split_or_joins(&mut self.graph, self.provider)?
        {
            self.changed()?;
        }
        // Before that, groups that no join needs. The joins that this adds need a method too.
        if self.uses(PlanRule::NeededGroups)
            && physical::needed_groups::compute_needed_groups(&mut self.graph, self.provider)?
        {
            self.changed()?;
        }
        physical::choose_join_methods(&mut self.graph, self.provider)?;
        self.changed()?;

        // Phase 4c: `ORDER BY … LIMIT`, `MIN` and `MAX` through the order of an index. Phase 4d:
        // `DISTINCT` through its groups
        let ordered = physical::order::choose_index_orders(&mut self.graph, self.provider)?;
        let grouped = physical::groups::choose_index_groups(&mut self.graph, self.provider)?;
        // Phase 4e: only the first rows of each partition of a window
        let limited = self.uses(PlanRule::FirstOfPartition)
            && physical::partitions::keep_first_rows(&mut self.graph, self.provider)?;
        if ordered || grouped || limited {
            self.changed()?;
        }
        Ok(())
    }
}

/// The columns of all inputs that are matched by position: those of unions and recursive queries.
/// Everything else finds columns by their id.
///
/// A pass that changes the order of a node's columns records them before and calls
/// [`Self::restore`] at the end, before it renumbers the nodes.
struct PositionalInputs(Vec<(NodeId, Vec<Vec<ColId>>)>);

impl PositionalInputs {
    /// `schemas` are the output columns of all nodes.
    fn record(graph: &PlanGraph, schemas: &[Vec<ColId>]) -> Self {
        let positional = |(id, node): (usize, &RelNode)| match node {
            RelNode::UnionAll { .. } | RelNode::RecursiveGroup { .. } => {
                let inputs = node.children().into_iter();
                let columns = inputs.map(|input| schemas[input.0 as usize].clone());
                Some((NodeId(id as u32), columns.collect()))
            }
            _ => None,
        };
        Self(
            graph
                .nodes
                .iter()
                .enumerate()
                .filter_map(positional)
                .collect(),
        )
    }

    /// Put a projection above each input whose columns are now in another order.
    fn restore(self, graph: &mut PlanGraph) -> Result<()> {
        let schemas = graph.compute_output_schemas()?;
        for (id, inputs) in self.0 {
            for (index, columns) in inputs.into_iter().enumerate() {
                let input = graph.node(id).children()[index];
                // Nodes that are no longer used have no columns, and a new projection has the
                // right ones.
                let Some(now) = schemas.get(input.0 as usize) else {
                    continue;
                };
                if now.is_empty() || *now == columns {
                    continue;
                }
                let exprs = columns.into_iter().map(|c| (c, MirExpr::Col(c))).collect();
                let ordered = graph.add_node(RelNode::Project { input, exprs });
                graph.node_mut(id).replace_child(input, ordered);
            }
        }
        Ok(())
    }
}

/// Run only Phase 1 decorrelation (no pushdown, pruning, join reordering, or index hints),
/// used by differential equivalence tests to compare unoptimized vs. optimized plans.
pub fn decorrelate_only(mut graph: PlanGraph) -> Result<PlanGraph> {
    validate(&graph, true)?;
    decorrelate::decorrelate(&mut graph)?;
    validate(&graph, false)?;
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::opt::stats::StaticStatsProvider;
    use crate::types::{DataType, Value};

    /// Users get two checks and tests get all of them. What is accepted is the same (F-06).
    #[test]
    fn tests_check_the_plan_after_each_pass() {
        assert!(OptimizeConfig::default().validate_each_pass);
    }

    #[test]
    fn a_wrong_plan_is_an_error_with_and_without_the_checks_in_between() {
        for validate_each_pass in [true, false] {
            let mut graph = PlanGraph::new();
            let known = graph.mint_col("a", DataType::Int64, false);
            let unknown = graph.mint_col("b", DataType::Int64, false);
            graph.root = graph.add_node(RelNode::Values {
                cols: vec![known],
                rows: vec![vec![MirExpr::Literal(Value::Int64(1))]],
            });
            let cfg = OptimizeConfig {
                validate_each_pass,
                ..OptimizeConfig::default()
            };
            let provider = StaticStatsProvider::default();
            graph.output_cols = vec![known];
            optimize_with_config(graph.clone(), &provider, &cfg).unwrap();
            graph.output_cols = vec![unknown];
            let err = optimize_with_config(graph, &provider, &cfg).unwrap_err();
            assert!(err.to_string().contains("not produced by root"), "{err}");
        }
    }
}
