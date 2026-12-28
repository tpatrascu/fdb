//! Bridge between SQL `CREATE MATERIALIZED VIEW` / `EXPLAIN DBSP` / `SELECT FROM <mv>` and
//! `fdb`'s unified spine-backed DBSP [`MaterializedView`] engine.

use std::sync::Arc;

use crate::db::Database;
use crate::dbsp::ops::SpineFactory;
use crate::dbsp::view::{MaterializedView, storage_line};
use crate::dbsp::view_plan::{check_view_graph, view_circuit, view_graph};
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::page::meta::{ViewCreator, ViewOptions, ViewRefreshMode};
use crate::rights::{Caller, ViewSources};
use crate::sql::binder::{BoundQuery, reject_ordinary_sources};
use crate::sql::ir::{PlanGraph, RelNode};
use crate::sql::opt::stats::CatalogStats;
use crate::sql::types::ColumnMeta;
use crate::types::{TableId, Value, ViewId};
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
    /// Native scalar functions referenced directly by this view definition, ascending and unique.
    pub functions: Vec<crate::exec::udf::FunctionId>,
    /// The user who creates the view, and the rights in `graph`. `None` for the host.
    pub creator: Option<ViewCreator>,
}

impl BoundViewPlan {
    pub fn bind(db: &Database, query: &BoundQuery, options: ViewOptions) -> Result<Self> {
        Self::bind_with_params(db, query, None, options)
    }

    pub fn bind_with_params(
        db: &Database,
        query: &BoundQuery,
        params: Option<&[Value]>,
        options: ViewOptions,
    ) -> Result<Self> {
        reject_ordinary_sources(query)?;
        let mode = options.refresh_mode;
        let mut tables = BTreeMap::new();
        let mut views = BTreeMap::new();
        let graph = view_graph(query, params, &CatalogStats(db), |source| {
            match source {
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
                    // Even if the optimizer removes this source, so that the circuit is linear.
                    if !options.storage.has_contents() {
                        return Err(Error::ViewNotIncremental(format!(
                            "contents = none allows only tables as sources, and '{view_name}' is a \
                             materialized view"
                        )));
                    }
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
                    v.check_readable()?;
                    views.insert(v.view_id(), *registration_id);
                }
                _ => {}
            }
            Ok(())
        })?;
        let functions = query
            .bindings
            .as_ref()
            .map_or_else(Vec::new, |b| b.direct_function_ids());
        Ok(Self {
            graph,
            tables,
            views,
            functions,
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
    create_dbsp_materialized_view_with_params(
        db,
        caller,
        name,
        sql_definition,
        query,
        None,
        options,
        if_not_exists,
        stats,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_dbsp_materialized_view_with_params(
    db: &Database,
    caller: Option<Caller<'_>>,
    name: &str,
    sql_definition: String,
    query: &BoundQuery,
    params: Option<&[Value]>,
    options: ViewOptions,
    if_not_exists: bool,
    stats: Option<&AtomicExecutionStats>,
) -> Result<()> {
    let mut plan = BoundViewPlan::bind_with_params(db, query, params, options)?;
    plan.creator = caller.map(|caller| {
        let sources = ViewSources::of(plan.tables.keys(), plan.views.keys(), &plan.functions);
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
    let meta = check_view_graph(&graph, &CatalogStats(db), db, refresh_mode)?;
    let cfg = &db.config().exec;
    let factory = SpineFactory::ephemeral(
        Arc::clone(db.memory_manager()),
        Arc::clone(db.spill_manager()),
        cfg.spine_mem_budget_bytes,
        cfg.target_batch_size,
        None,
    )
    .with_target_batch_bytes(cfg.target_batch_bytes);
    let tables = plan.tables.into_keys();
    let mut circuit = view_circuit(&graph, &meta, db, refresh_mode, tables, factory)?;
    if !storage.has_contents() {
        circuit = circuit.without_contents()?;
    }
    Ok(circuit.explain_dbsp(refresh_mode) + &storage_line(storage))
}
