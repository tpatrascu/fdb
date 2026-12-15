//! Bridge between SQL `CREATE MATERIALIZED VIEW` / `EXPLAIN DBSP` / `SELECT FROM <mv>` and
//! `fdb`'s unified spine-backed DBSP [`MaterializedView`] engine.

use std::sync::Arc;

use crate::db::Database;
use crate::dbsp::circuit::lower_plan_graph_to_circuit;
use crate::dbsp::ops::SpineFactory;
use crate::dbsp::view::MaterializedView;
use crate::error::Result;
use crate::exec::AtomicExecutionStats;
use crate::page::meta::ViewRefreshMode;
use crate::sql::binder::BoundQuery;
use crate::sql::ir::lower::lower_query;
use crate::sql::opt::{self, OptimizeConfig, stats};
use crate::sql::types::ColumnMeta;

/// Inspect the SQL output columns of any registered DBSP materialized view.
pub fn view_columns(view: &MaterializedView) -> Vec<ColumnMeta> {
    view.output_columns().to_vec()
}

/// Compile, validate, seed, and register a SQL `CREATE MATERIALIZED VIEW` using the unified
/// `PlanGraph -> DbspCircuit` engine.
pub fn create_dbsp_materialized_view(
    db: &Database,
    name: &str,
    sql_definition: String,
    query: &BoundQuery,
    refresh_mode: ViewRefreshMode,
    if_not_exists: bool,
    stats: Option<&AtomicExecutionStats>,
) -> Result<()> {
    let raw = lower_query(query)?;
    let graph = opt::optimize_with_config(
        raw,
        db,
        &OptimizeConfig {
            enable_access_paths: false,
            ..Default::default()
        },
    )?;
    let _ = db.create_materialized_view_from_graph(
        name,
        sql_definition,
        graph,
        refresh_mode,
        if_not_exists,
        stats,
    )?;
    Ok(())
}

/// Lower and validate `query` into a temporary [`crate::dbsp::circuit::DbspCircuit`] (without
/// registering or seeding a view) and return its formatted `EXPLAIN DBSP` plan.
pub fn explain_dbsp_query(
    db: &Database,
    query: &BoundQuery,
    refresh_mode: ViewRefreshMode,
) -> Result<String> {
    let raw = lower_query(query)?;
    let graph = opt::optimize_with_config(
        raw,
        db,
        &OptimizeConfig {
            enable_access_paths: false,
            ..Default::default()
        },
    )?;
    let graph = if refresh_mode == ViewRefreshMode::Async {
        db.inline_async_view_scans(graph)?.0
    } else {
        graph
    };
    let meta = stats::compute_meta(&graph, db)?;
    let cfg = &db.config().exec;
    let factory = SpineFactory::ephemeral(
        Arc::clone(db.memory_manager()),
        Arc::clone(db.spill_manager()),
        cfg.spine_mem_budget_bytes,
        cfg.target_batch_size,
        None,
    )
    .with_target_batch_bytes(cfg.target_batch_bytes);
    let circuit = lower_plan_graph_to_circuit(&graph, &meta, db, refresh_mode, factory)?;
    Ok(circuit.explain_dbsp(refresh_mode))
}
