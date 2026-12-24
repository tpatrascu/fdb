//! Bridge between SQL `CREATE MATERIALIZED VIEW` / `EXPLAIN DBSP` / `SELECT FROM <mv>` and
//! `fdb`'s unified spine-backed DBSP [`MaterializedView`] engine.

use std::sync::Arc;

use crate::db::Database;
use crate::dbsp::circuit::lower_plan_graph_to_circuit;
use crate::dbsp::ops::SpineFactory;
use crate::dbsp::view::{MaterializedView, storage_line};
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::page::meta::{ViewCreator, ViewOptions, ViewRefreshMode};
use crate::rights::{Caller, ViewSources};
use crate::sql::binder::{BoundQuery, reject_ordinary_sources};
use crate::sql::ir::lower::lower_query;
use crate::sql::ir::{PlanGraph, RelNode};
use crate::sql::opt::stats::CatalogStats;
use crate::sql::opt::{self, OptimizeConfig, stats};
use crate::sql::types::ColumnMeta;
use crate::types::{TableId, ViewId};
use std::collections::BTreeMap;

/// Inspect the SQL output columns of any registered DBSP materialized view.
pub fn view_columns(view: &MaterializedView) -> Vec<ColumnMeta> {
    view.output_columns().to_vec()
}

/// Capture references before simplification can erase a scan (e.g. LIMIT 0).
pub(crate) struct BoundViewPlan {
    pub graph: PlanGraph,
    pub tables: BTreeMap<TableId, u32>,
    pub views: BTreeMap<ViewId, u64>,
    /// The user who creates the view, and the rights in `graph`. `None` for the host.
    pub creator: Option<ViewCreator>,
}

impl BoundViewPlan {
    pub fn bind(db: &Database, query: &BoundQuery, options: ViewOptions) -> Result<Self> {
        reject_ordinary_sources(query)?;
        let mode = options.refresh_mode;
        let unsorted;
        let query = if query.sorts_only_for_distinct_on() {
            unsorted = BoundQuery {
                order_by: Vec::new(),
                ..query.clone()
            };
            &unsorted
        } else {
            query
        };
        let raw = lower_query(query)?;
        // Reject before simplification, including dead steps and unused CTEs.
        if raw.nodes.iter().any(|node| {
            matches!(
                node,
                RelNode::RecursiveGroup { members } if members.iter().any(|m| m.mode.is_keyed())
            )
        }) {
            return Err(Error::ViewNotIncremental(
                "USING KEY requires batch execution".into(),
            ));
        }
        let mut tables = BTreeMap::new();
        let mut views = BTreeMap::new();
        for id in raw.topological_order()? {
            match raw.node(id) {
                RelNode::Scan {
                    table_id,
                    schema_version,
                    ..
                } => {
                    if table_id.is_temp() {
                        return Err(Error::ViewNotIncremental(
                            "materialized views cannot reference temporary tables".into(),
                        ));
                    }
                    tables.insert(*table_id, *schema_version);
                }
                RelNode::ViewScan {
                    view_name,
                    registration_id,
                    ..
                } => {
                    let v = db
                        .get_view(view_name)
                        .filter(|v| v.registration_id() == *registration_id)
                        .ok_or_else(|| {
                            Error::SqlPlan(format!("stale view reference '{view_name}'"))
                        })?;
                    if mode == ViewRefreshMode::Sync && v.refresh_mode() == ViewRefreshMode::Async {
                        return Err(Error::ViewNotIncremental(format!(
                            "SYNC materialized view cannot depend on ASYNC view '{view_name}'"
                        )));
                    }
                    if v.is_in_memory() && !options.storage.is_in_memory() {
                        return Err(Error::ViewNotIncremental(format!(
                            "a durable materialized view cannot depend on in-memory view \
                             '{view_name}', which is gone after a restart"
                        )));
                    }
                    v.check_live()?;
                    views.insert(v.view_id(), *registration_id);
                }
                _ => {}
            }
        }
        let mut graph = opt::optimize_with_config(
            raw,
            &CatalogStats(db),
            &OptimizeConfig {
                enable_access_paths: false,
                enable_multiway_join: false,
                ..Default::default()
            },
        )?;
        for (c, meta) in graph.output_cols.iter().zip(&query.output_columns) {
            graph.cols[c.0 as usize].name.clone_from(&meta.name);
        }
        // The circuit evaluates one anchor per recursive member.
        graph.merge_recursive_anchors()?;
        Ok(Self {
            graph,
            tables,
            views,
            creator: None,
        })
    }
}

/// Compile, validate, seed, and register a SQL `CREATE MATERIALIZED VIEW` using the unified
/// `PlanGraph -> DbspCircuit` engine. `query` must be bound with the rights of `caller`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn create_dbsp_materialized_view(
    db: &Database,
    caller: Option<Caller<'_>>,
    name: &str,
    sql_definition: String,
    query: &BoundQuery,
    options: ViewOptions,
    if_not_exists: bool,
    stats: Option<&AtomicExecutionStats>,
) -> Result<()> {
    let mut plan = BoundViewPlan::bind(db, query, options)?;
    plan.creator = caller.map(|caller| {
        let sources = ViewSources::of(plan.tables.keys(), plan.views.keys());
        (caller.rights).view_creator(db, caller.user, &sources)
    });
    let _ = db.create_materialized_view_from_graph(
        name,
        sql_definition,
        plan,
        options,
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
    options: ViewOptions,
) -> Result<String> {
    let refresh_mode = options.refresh_mode;
    let storage = db.resolve_storage(options, None)?;
    let plan = BoundViewPlan::bind(db, query, options)?;
    let graph = plan.graph;
    let graph = if refresh_mode == ViewRefreshMode::Async {
        db.inline_async_view_scans(graph)?
    } else {
        graph
    };
    let meta = stats::compute_meta(&graph, &CatalogStats(db))?;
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
    Ok(circuit.explain_dbsp(refresh_mode) + &storage_line(storage))
}
