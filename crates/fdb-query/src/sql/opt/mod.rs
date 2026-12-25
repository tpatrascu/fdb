//! Stratified deterministic query optimizer over `PlanGraph` (§6).

pub mod access_path;
pub mod decorrelate;
pub mod join_order;
pub mod rewrite;
pub mod stats;
pub mod wcoj;

use crate::error::Result;
use crate::sql::ir::validate::validate;
use crate::sql::ir::{PlanGraph, RelNode};
use crate::sql::opt::stats::TableStatsProvider;

#[derive(Debug, Clone)]
pub struct OptimizeConfig {
    pub max_rewrite_rounds: usize,
    pub enable_join_reorder: bool,
    pub enable_access_paths: bool,
    pub validate_each_pass: bool,
    /// Allow Phase 3c to plan worst-case optimal multiway joins (subject to the session's
    /// `multiway_join` setting). Off for incremental views, which have no such operator.
    pub enable_multiway_join: bool,
}

impl Default for OptimizeConfig {
    fn default() -> Self {
        Self {
            max_rewrite_rounds: 16,
            enable_join_reorder: true,
            enable_access_paths: true,
            validate_each_pass: true,
            enable_multiway_join: true,
        }
    }
}

/// Run the full 4-phase stratified optimizer over `graph`:
/// 1. Expression simplification + Neumann & Kemper `Apply` decorrelation
/// 2. Fixed-point logical rewrites (CNF predicate pushdown, `ColId` pruning, redundant elimination)
/// 3. Cost-based DPccp/greedy join ordering + build-side orientation
/// 4. Access-path extraction (`_row_id` bounds & secondary index hints)
pub fn optimize(graph: PlanGraph, provider: &dyn TableStatsProvider) -> Result<PlanGraph> {
    optimize_with_config(graph, provider, &OptimizeConfig::default())
}

pub fn optimize_with_config(
    mut graph: PlanGraph,
    provider: &dyn TableStatsProvider,
    cfg: &OptimizeConfig,
) -> Result<PlanGraph> {
    if cfg.validate_each_pass {
        validate(&graph, true)?;
    }

    // Phase 1: Initial simplification + subquery decorrelation
    rewrite::simplify_exprs(&mut graph);
    if cfg.validate_each_pass {
        validate(&graph, true)?;
    }
    decorrelate::decorrelate(&mut graph)?;
    if cfg.validate_each_pass {
        validate(&graph, false)?;
    }

    // Phase 2: Fixed-point logical rewrites. Nested boundaries disappear from the inside out,
    // each after its filters have reached the scan, which can take two rounds.
    let boundaries = (graph.nodes.iter())
        .filter(|n| matches!(n, RelNode::Boundary { .. }))
        .count();
    for _ in 0..cfg.max_rewrite_rounds + 2 * boundaries {
        let mut changed = false;
        if rewrite::simplify_exprs(&mut graph) {
            changed = true;
            if cfg.validate_each_pass {
                validate(&graph, false)?;
            }
        }
        if rewrite::pushdown_predicates(&mut graph)? {
            changed = true;
            if cfg.validate_each_pass {
                validate(&graph, false)?;
            }
        }
        if rewrite::prune_columns(&mut graph)? {
            changed = true;
            if cfg.validate_each_pass {
                validate(&graph, false)?;
            }
        }
        if rewrite::eliminate_redundant(&mut graph, provider)? {
            changed = true;
            if cfg.validate_each_pass {
                validate(&graph, false)?;
            }
        }
        if !changed {
            break;
        }
    }

    // Phase 2b: Temporal band join recognition before join reordering can split predicates.
    if rewrite::extract_band_joins(&mut graph)? && cfg.validate_each_pass {
        validate(&graph, false)?;
    }

    // Phase 3: Cost-based join ordering & build-side orientation
    if cfg.enable_join_reorder && join_order::reorder_joins(&mut graph, provider)? {
        if cfg.validate_each_pass {
            validate(&graph, false)?;
        }
        // One quick post-reorder pass to prune/fuse any newly exposed simplifications.
        let _ = rewrite::pushdown_predicates(&mut graph)?;
        let _ = rewrite::prune_columns(&mut graph)?;
        let _ = rewrite::eliminate_redundant(&mut graph, provider)?;
        if cfg.validate_each_pass {
            validate(&graph, false)?;
        }
    }

    // Phase 3c: Worst-case optimal multiway joins over cyclic cores (ENG-8)
    if cfg.enable_join_reorder
        && cfg.enable_multiway_join
        && wcoj::select_multiway_joins(&mut graph, provider)?
    {
        if cfg.validate_each_pass {
            validate(&graph, false)?;
        }
        let _ = rewrite::prune_columns(&mut graph)?;
        if cfg.validate_each_pass {
            validate(&graph, false)?;
        }
    }

    // Phase 4a: Access-path extraction (`_row_id` bounds & secondary index hints)
    if cfg.enable_access_paths {
        access_path::extract_access_paths(&mut graph, provider);
        if cfg.validate_each_pass {
            validate(&graph, false)?;
        }
    }

    Ok(graph)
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

    #[test]
    fn default_config_validates_each_pass() {
        assert!(OptimizeConfig::default().validate_each_pass);
    }
}
