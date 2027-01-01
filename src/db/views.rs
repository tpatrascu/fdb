use super::*;
use crate::btree::point_get_with_sweeper;
use crate::dbsp::checkpoint::{ViewCapture, ViewStore};
use crate::dbsp::step::{CommitSteps, StepFlag, StepLimit, check_time_limits_supported};
use crate::dbsp::usage::ViewUsage;
use crate::dbsp::view::{InMemoryPool, ParkedAsyncWorker};
use crate::error::{EvictionReason, MemoryLimitScope};
use crate::exec::IN_MEMORY_VIEW_LIMIT_RANGE;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch, zero_col_record_batch};
use crate::exec::storage::index_key_ranges;
use crate::index::index_scan_range;
use crate::page::meta::{
    InMemoryViewOptions, RequestedStorage, ViewCreator, ViewStorage, ViewTableBinding,
};
use crate::panics::contained;
use crate::rights::ViewSources;
use crate::sql::opt::access_path::{SeedIndexPlan, extract_seed_index_plans};
use crate::types::UserId;

/// The store of a view that is not registered yet. Its files go with it unless it is kept.
struct DraftStore {
    store: Arc<ViewStore>,
    kept: bool,
}

impl DraftStore {
    fn new(store: Arc<ViewStore>) -> Self {
        Self { store, kept: false }
    }

    fn keep(mut self) -> Arc<ViewStore> {
        self.kept = true;
        Arc::clone(&self.store)
    }
}

/// What a durable view needs beyond its circuit, before it is registered.
struct DurableDraft {
    entry: ViewCatalogEntry,
    layout: Vec<u8>,
}

impl DurableDraft {
    /// The store for a view seeded at `seed_ts`.
    fn store(&mut self, db: &Database, seed_ts: u64) -> DraftStore {
        self.entry.created_at_commit_ts = seed_ts;
        DraftStore::new(db.view_store(&self.entry, self.layout.clone()))
    }
}

impl Drop for DraftStore {
    fn drop(&mut self) {
        if !self.kept {
            self.store.destroy();
        }
    }
}

/// The tables, views, and native functions that a materialized view names directly.
pub(super) fn view_sources(view: &MaterializedView) -> ViewSources {
    ViewSources::new(
        view.table_bindings(),
        view.source_view_ids(),
        view.function_ids(),
    )
}

fn entry_sources(entry: &ViewCatalogEntry) -> ViewSources {
    ViewSources::new(
        &entry.table_bindings,
        &entry.source_view_ids,
        &entry.function_ids,
    )
}

/// Lets a cancelled `CREATE MATERIALIZED VIEW` stop the circuit that it seeds.
struct SeedLink(Option<stop::Link>);

impl SeedLink {
    fn connect(circuit: &DbspCircuit, memory: &Arc<MemoryManager>) -> Self {
        let (token, memory) = (Arc::clone(circuit.cancellation()), Arc::clone(memory));
        Self(stop::link(move || {
            token.store(true, AtomicOrdering::Release);
            // It may wait there.
            memory.notify_waiters();
        }))
    }

    /// The circuit belongs to a view from now on, which works for others. So nothing may stop it,
    /// and neither the caller as long as it holds the result. Fails if it is already cancelled.
    fn disconnect(self, circuit: &DbspCircuit) -> Result<stop::Restore> {
        drop(self.0);
        // Nobody else knows the token yet.
        if circuit.cancellation().load(AtomicOrdering::Acquire) {
            return Err(Error::Cancelled);
        }
        Ok(stop::shield())
    }
}

impl Database {
    pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>> {
        self.views.get_view(name)
    }

    pub fn list_views(&self) -> Vec<String> {
        self.views.list_views()
    }

    /// The names of [`Self::list_views`], each with whether it is an in-memory view.
    pub(crate) fn list_views_and_storage(&self) -> Vec<(String, bool)> {
        let mut views: Vec<_> = self
            .views
            .views_in_order()
            .iter()
            .map(|v| (v.name().to_string(), v.is_in_memory()))
            .collect();
        views.sort_unstable();
        views
    }

    /// Drop a registered materialized view by name.
    ///
    /// Returns `Ok(true)` if dropped, `Ok(false)` if not found, or `Err(Error::SqlExec)` if
    /// another materialized view depends on it. Stops and joins any background `Async` worker
    /// outside DDL and registry locks.
    pub fn drop_view(&self, name: &str) -> Result<bool> {
        self.drop_view_if(name, None)
    }

    /// [`Self::drop_view`], which fails if `name` is not the view `expected`.
    /// Also supports dependency-ordered dropping of blocked stored materialized views that have
    /// no live registered circuit (NU-27, N8c.5).
    pub(crate) fn drop_view_if(&self, name: &str, expected: Option<ViewId>) -> Result<bool> {
        let dropped = match self.view_dropper.begin_if(name, expected)? {
            Some(pending) => self.view_dropper.finish(pending)?,
            None => self.drop_blocked_view_if(name, expected)?,
        };
        if dropped {
            self.remove_rights_to_dropped();
        }
        Ok(dropped)
    }

    fn drop_blocked_view_if(&self, name: &str, expected: Option<ViewId>) -> Result<bool> {
        let (id, released) = {
            let _reserve = may_use_reserve();
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            let _persist = self.catalog_persist_lock.lock().unwrap();
            let id = {
                let cat = self.catalog.read().unwrap();
                let Some(&id) = cat.blocked_runtime.by_name.get(name) else {
                    return Ok(false);
                };
                if expected.is_some_and(|exp| exp != id) {
                    return Err(Error::SqlPlan(format!(
                        "materialized view '{name}' was created again"
                    )));
                }
                let mut dependents: Vec<String> = cat
                    .views_catalog
                    .iter()
                    .filter(|v| v.view_id != id && v.source_view_ids.contains(&id))
                    .map(|v| v.name.clone())
                    .chain(
                        cat.ordinary_views
                            .iter()
                            .filter(|v| v.source_view_ids.contains(&id))
                            .map(|v| v.name.clone()),
                    )
                    .chain(
                        self.views
                            .views_in_order()
                            .into_iter()
                            .filter(|v| v.source_view_ids().contains(&id))
                            .map(|v| v.name().to_string()),
                    )
                    .collect();
                dependents.sort_unstable();
                dependents.dedup();
                if !dependents.is_empty() {
                    return Err(Error::SqlExec(format!(
                        "cannot drop materialized view '{name}': referenced by dependent view(s): {}",
                        dependents.join(", ")
                    )));
                }
                id
            };
            if self.cdc.references_view(id) {
                return Err(Error::SqlExec(format!(
                    "drop CDC slots for view '{name}' first"
                )));
            }
            let (image, lsn) = self.view_dropper.log_removal(id)?;
            self.install_logged_catalog_image(image, lsn)?;
            self.wal.sync_up_to(lsn)?;
            let released = {
                let _publish = self.view_checkpoints.lock_publish();
                let cfg = self.catalog.read().unwrap().cdc_config.clone();
                self.cdc.apply_config(cfg);
                self.catalog.write().unwrap().event_time.remove(&id);
                self.cdc.release_view(id)
            };
            (id, released)
        };
        if released.is_ok() {
            let _ = self.cdc.collect_garbage();
        }
        crate::dbsp::checkpoint::destroy_view_dir(&self.dir, id);
        Ok(true)
    }

    /// Create, seed, and register a live spine-backed DBSP materialized view from a SQL query.
    pub fn create_materialized_view(
        &self,
        name: &str,
        sql_query: &str,
        refresh_mode: ViewRefreshMode,
    ) -> Result<Arc<MaterializedView>> {
        self.create_view_from_sql(name, sql_query, refresh_mode.into())
    }

    /// Create a materialized view that lives in RAM only and is gone when the database closes.
    /// `limit_bytes` bounds its memory, by default to
    /// `exec.in_memory_view_default_limit_bytes`.
    ///
    /// A view that outgrows its limit or whose query fails is evicted: commits go on, and
    /// everything that reads it gets [`Error::ViewEvicted`] until it is dropped and created again.
    pub fn create_in_memory_view(
        &self,
        name: &str,
        sql_query: &str,
        refresh_mode: ViewRefreshMode,
        limit_bytes: Option<usize>,
    ) -> Result<Arc<MaterializedView>> {
        let options = ViewOptions {
            storage: RequestedStorage::InMemory {
                limit_bytes,
                limit_step_ms: None,
                contents: true,
            },
            ..refresh_mode.into()
        };
        self.create_view_from_sql(name, sql_query, options)
    }

    /// Create an in-memory materialized view whose `sql_query` uses positional parameters
    /// (`$1`, `$2`, ...) bound directly from `params` without formatting values into SQL text.
    ///
    /// `sql_query` must be a single query (`SELECT` / `WITH` / `VALUES`). Parameter values are
    /// lowered into typed IR literals before optimization, preserving `NULL`, `-0.0`, `NaN`,
    /// arbitrary strings, and raw bytes identically to parameterized `SELECT`.
    pub fn create_in_memory_view_params(
        &self,
        name: &str,
        sql_query: &str,
        params: &[Value],
        options: InMemoryViewOptions,
    ) -> Result<Arc<MaterializedView>> {
        let view_options = ViewOptions::from(options);
        let plan = crate::stack::preparing(self.memory_manager(), || {
            let query = crate::sql::binder::bind_parameterized_values(self, sql_query, params)?;
            BoundViewPlan::bind_with_params(self, &query, Some(params), view_options)
        })?;
        self.create_materialized_view_from_graph(
            name,
            sql_query.trim().trim_end_matches(';').trim().to_string(),
            plan,
            view_options,
            false,
            None,
        )
    }

    fn create_view_from_sql(
        &self,
        name: &str,
        sql_query: &str,
        options: ViewOptions,
    ) -> Result<Arc<MaterializedView>> {
        let graph = crate::stack::preparing(self.memory_manager(), || {
            let stmt = crate::sql::binder::parse_and_bind(self, sql_query)?;
            let crate::sql::binder::BoundStatement::Query(query) = stmt else {
                return Err(Error::SqlPlan(
                    "create_materialized_view requires a SQL SELECT/query".into(),
                ));
            };
            BoundViewPlan::bind(self, &query, options)
        })?;
        self.create_materialized_view_from_graph(
            name,
            sql_query.trim().trim_end_matches(';').trim().to_string(),
            graph,
            options,
            false,
            None,
        )
    }

    /// Memory use of in-memory view `name`.
    pub fn view_memory_stats(&self, name: &str) -> Result<ViewMemoryStats> {
        if let Some(err) = self.blocked_view_error(name) {
            return Err(err);
        }
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        view.memory_stats()
            .ok_or_else(|| Error::SqlPlan(format!("view '{name}' is not an in-memory view")))
    }

    /// Apply the configured default and check the range. For a view that `user` creates, the default
    /// time limit is also the longest one: a view of an app must not hold up the commits of others.
    pub(crate) fn resolve_storage(
        &self,
        options: ViewOptions,
        user: Option<UserId>,
    ) -> Result<ViewStorage> {
        let RequestedStorage::InMemory {
            limit_bytes,
            limit_step_ms,
            contents,
        } = options.storage
        else {
            if user.is_some() && self.config.exec.user_views_in_memory_only {
                return Err(Error::AccessDenied {
                    action: "CREATE MATERIALIZED VIEW without IN MEMORY".into(),
                    relation: None,
                });
            }
            return Ok(ViewStorage::Durable);
        };
        if !contents && options.refresh_mode == ViewRefreshMode::Async {
            return Err(Error::SqlPlan(
                "contents = none needs REFRESH SYNC, because commits hand their changes to the view"
                    .into(),
            ));
        }
        let limit_bytes =
            limit_bytes.unwrap_or(self.config.exec.in_memory_view_default_limit_bytes);
        if !IN_MEMORY_VIEW_LIMIT_RANGE.contains(&limit_bytes) {
            return Err(Error::InvalidConfig(format!(
                "limit_bytes of an in-memory view must be from {} to {}, got {limit_bytes}",
                IN_MEMORY_VIEW_LIMIT_RANGE.start(),
                IN_MEMORY_VIEW_LIMIT_RANGE.end()
            )));
        }
        let default = self.config.exec.in_memory_view_default_limit_step_ms;
        let limit_step_ms = match options.refresh_mode {
            // 0 stands for no limit in both.
            ViewRefreshMode::Sync => match limit_step_ms {
                Some(ms) if user.is_some() && default > 0 && (ms == 0 || ms > default) => default,
                Some(ms) => ms,
                None => default,
            },
            ViewRefreshMode::Async if limit_step_ms.is_some_and(|ms| ms > 0) => {
                return Err(Error::SqlPlan(
                    "limit_step_ms needs REFRESH SYNC, because no commit waits for an ASYNC view"
                        .into(),
                ));
            }
            ViewRefreshMode::Async => 0,
        };
        if limit_step_ms > 0 {
            check_time_limits_supported()?;
        }
        Ok(ViewStorage::InMemory {
            limit_bytes,
            limit_step: (limit_step_ms > 0)
                .then(|| Duration::from_millis(u64::from(limit_step_ms))),
            contents,
        })
    }

    /// `operation` needs state on disk, which an in-memory view does not have.
    pub(super) fn require_durable(view: &MaterializedView, operation: &str) -> Result<()> {
        if view.is_in_memory() {
            return Err(Error::SqlPlan(format!(
                "in-memory view '{}' does not support {operation}",
                view.name()
            )));
        }
        Ok(())
    }

    /// Return the highest `commit_ts` applied to materialized view `name`.
    pub fn view_applied_commit_ts(&self, name: &str) -> Result<u64> {
        if let Some(err) = self.blocked_view_error(name) {
            return Err(err);
        }
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        // The frontier goes on after an eviction.
        view.check_live()?;
        if view.refresh_mode() == ViewRefreshMode::Sync {
            Ok(view.applied_commit_ts().max(self.published_view_frontier()))
        } else {
            Ok(view.applied_commit_ts())
        }
    }

    /// Block until materialized view `name` has applied `target_ts`, `timeout` expires, or the
    /// view fails / is dropped.
    pub fn wait_for_view_commit_ts(
        &self,
        name: &str,
        target_ts: u64,
        timeout: Option<Duration>,
    ) -> Result<bool> {
        let (view, one) = self.use_view(name)?;
        one.finish(self.wait_for_commit_on(&view, target_ts, timeout))
    }

    fn wait_for_commit_on(
        &self,
        view: &MaterializedView,
        target_ts: u64,
        timeout: Option<Duration>,
    ) -> Result<bool> {
        if view.refresh_mode() == ViewRefreshMode::Sync {
            // Sync views publish inside Stage 3, after the MVCC watermark advances. Wait on the
            // published frontier, which only moves past a commit once every synchronous view has
            // applied it (even when the view was unchanged).
            let deadline = timeout.map(|d| Instant::now() + d);
            let mut frontier = self
                .published_frontier
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                view.check_live()?;
                if *frontier >= target_ts {
                    return Ok(true);
                }
                if view.is_dropped() {
                    return Ok(false);
                }
                match deadline {
                    None => {
                        frontier = self
                            .published_frontier_cv
                            .wait(frontier)
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    Some(dl) => {
                        let now = Instant::now();
                        if now >= dl {
                            return Ok(false);
                        }
                        frontier = self
                            .published_frontier_cv
                            .wait_timeout(frontier, dl - now)
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .0;
                    }
                }
            }
        } else {
            view.wait_for_commit_ts(target_ts, timeout)
        }
    }

    /// Open a live [`CdcReader`] for the [`CdcEntry::ViewZSetDelta`] changes of materialized view
    /// `name` by every commit after its [position](CdcReader::position).
    ///
    /// For a view created with `contents = none`, the rows come from a query. A transaction that
    /// begins after this returns reads at the position or later. The rows at its
    /// [`read_ts`](crate::Transaction::read_ts) plus all changes with a higher `commit_ts` are those of
    /// every later commit.
    pub fn open_view_cdc_reader(&self, name: &str) -> Result<CdcReader> {
        let (view, one) = self.use_view(name)?;
        match view.open_cdc_subscription(None) {
            Ok(sub) => Ok(CdcReader::from_view_subscription(sub, one)),
            Err(err) => {
                one.discard();
                Err(err)
            }
        }
    }

    /// Atomically capture materialized view `name`'s current [`SpineSnapshot`] and subscribe a
    /// [`CdcReader`] at the exact same published commit boundary (zero gap, zero duplicate).
    pub fn open_view_cdc_reader_with_snapshot(
        &self,
        name: &str,
    ) -> Result<(CdcReader, SpineSnapshot)> {
        let (view, one) = self.use_view(name)?;
        match view.open_cdc_subscription_with_snapshot(None) {
            Ok((sub, snap)) => Ok((CdcReader::from_view_subscription(sub, one), snap)),
            Err(err) => {
                one.discard();
                Err(err)
            }
        }
    }

    /// Clone each upstream DAG once. Each reference has a separate projection
    /// onto its own column ids. The stack holds the actual dependency path.
    pub(crate) fn inline_async_view_scans(&self, mut graph: PlanGraph) -> Result<PlanGraph> {
        let mut work = graph
            .topological_order()?
            .into_iter()
            .map(|id| (id, 0usize))
            .collect::<Vec<_>>();
        let mut roots = HashMap::new();
        let mut aliases = HashSet::new();
        while let Some((id, depth)) = work.pop() {
            let RelNode::ViewScan {
                view_name,
                cols,
                registration_id,
            } = graph.node(id)
            else {
                continue;
            };
            let cols = cols.clone();
            let upstream = self
                .views
                .get_view(view_name)
                .filter(|v| v.registration_id() == *registration_id)
                .ok_or_else(|| Error::SqlPlan(format!("stale view reference '{view_name}'")))?;
            let (root, outputs) = match roots.entry(upstream.view_id()) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    if depth >= 128 {
                        return Err(Error::SqlPlan(
                            "materialized view dependency chain exceeds maximum inline depth"
                                .into(),
                        ));
                    }
                    let first = graph.nodes.len();
                    let expanded = inline_single_view_scan(&mut graph, upstream.optimized_graph())?;
                    work.extend((first..graph.nodes.len()).map(|i| (NodeId(i as u32), depth + 1)));
                    e.insert(expanded)
                }
            };
            let exprs = cols
                .into_iter()
                .map(|(i, c)| {
                    let col = outputs
                        .get(i)
                        .ok_or_else(|| Error::SqlPlan(format!("invalid upstream column {i}")))?;
                    Ok((c, MirExpr::Col(*col)))
                })
                .collect::<Result<_>>()?;
            aliases.insert(id);
            *graph.node_mut(id) = RelNode::Project {
                input: *root,
                exprs,
            };
        }
        // A memoized subtree may also be reached by a longer path. Count
        // reference projections on the longest path through the final DAG.
        let mut depths = vec![0usize; graph.nodes.len()];
        for id in graph.topological_order()? {
            let depth = graph
                .node(id)
                .children()
                .into_iter()
                .map(|c| depths[c.0 as usize])
                .max()
                .unwrap_or(0)
                + usize::from(aliases.contains(&id));
            if depth > 128 {
                return Err(Error::SqlPlan(
                    "materialized view dependency chain exceeds maximum inline depth".into(),
                ));
            }
            depths[id.0 as usize] = depth;
        }
        Ok(graph)
    }

    /// Create, seed and register a materialized view without holding `commit_ddl_gate` across the
    /// snapshot scan (A4: OLTP commits are not stalled by view creation).
    ///
    /// * **Phase A** (`commit_ddl_gate.write()`, brief): validate the name and plan stamps, lower
    ///   the circuit, arm delta recording, open a read-only MVCC transaction at the latest
    ///   published commit `seed_ts` (it pins MVCC history until the scan ends), and pin the CDC log at `seed_ts`, so
    ///   every later commit over a source table records a frame that GC cannot reclaim.
    /// * **Phase B** (no gate): bootstrap once per snapshot and checkpoint the result, then
    ///   replay complete commits through a sampled publication frontier for Sync views.
    /// * **Phase C** (`commit_ddl_gate.write()`): recheck the name, stamps and
    ///   continuity. A new tail sends us back to B. On lost history, retry
    ///   one fresh snapshot if healthy, then reseed under the gate. Async
    ///   views start their worker from `seed_ts + 1`. [`Self::publish_view`] makes the view
    ///   durable and visible on every path.
    ///
    /// An in-memory view skips everything that serves a reopen. Its budget is claimed before the
    /// scan. If its state does not fit, that ends the creation at once with
    /// [`Error::ViewMemoryExceeded`]: neither waiting nor another scan could help.
    ///
    /// Chained Sync inputs enroll snapshot-plus-delta readers at the same cut.
    ///
    /// If the view has a time limit, it also bounds each piece of work under the gate, see
    /// [`Self::run_gated`].
    ///
    /// A view without contents needs neither its tables nor the later phases. It is registered at
    /// the end of phase A, and follows the commits from then on.
    ///
    /// A cancelled statement stops the circuit until [`SeedLink::disconnect`], which comes right
    /// before the view exists. From there on the statement goes to its end.
    pub(crate) fn create_materialized_view_from_graph(
        &self,
        name: &str,
        sql_definition: String,
        plan: BoundViewPlan,
        options: ViewOptions,
        if_not_exists: bool,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<Arc<MaterializedView>> {
        let BoundViewPlan {
            graph,
            tables: table_stamps,
            views: view_stamps,
            functions: function_ids,
            creator,
        } = plan;
        let refresh_mode = options.refresh_mode;
        let direct_source_view_ids = view_stamps.keys().copied().collect::<Vec<_>>();

        // ---- Phase A ----
        let timer = |gated| SeedTimer {
            stats: &self.view_seeds,
            start: Instant::now(),
            gated,
        };
        let (checkpoint, commit_lock) = self.begin_seed();
        let mut setup = timer(true);
        if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
            return Ok(existing);
        }
        self.validate_view_plan_stamps(&table_stamps, &view_stamps, &function_ids)?;
        let effective_graph = if refresh_mode == ViewRefreshMode::Async {
            self.inline_async_view_scans(graph)?
        } else {
            graph
        };
        let table_bindings = self.view_table_bindings(&table_stamps)?;
        // Here and below, a panic must not end this function while it holds the gate, because then
        // no commit could take it any more.
        let meta = contained(|| {
            check_view_graph(&effective_graph, &CatalogStats(self), self, refresh_mode)
        })?;
        let user = creator.map(|creator| creator.user);
        let storage = self.resolve_storage(options, user)?;
        let (pool, step_limit) = match storage {
            ViewStorage::Durable => (None, None),
            ViewStorage::InMemory {
                limit_bytes,
                limit_step,
                contents: _,
            } => {
                let pool = self.view_memory.memory_for_view(user, limit_bytes)?;
                let of_user = self.config.exec.in_memory_view_user_limit_step_ms;
                let of_user = user
                    .filter(|_| of_user > 0 && refresh_mode == ViewRefreshMode::Sync)
                    .map(|user| (user, Duration::from_millis(of_user.into())));
                let step_limit = if limit_step.is_some() || of_user.is_some() {
                    Some(StepLimit {
                        own: limit_step,
                        user: of_user,
                        watcher: self.view_steps.start()?,
                    })
                } else {
                    None
                };
                (Some(Arc::new(pool)), step_limit)
            }
        };
        // Every circuit of this creation keeps its state in the same pool.
        let lower = || {
            let circuit = contained(|| {
                self.lower_view_circuit(
                    &effective_graph,
                    &meta,
                    refresh_mode,
                    &table_stamps,
                    pool.as_ref(),
                )
            })?;
            let link = SeedLink::connect(&circuit, &self.memory_mgr);
            Ok::<_, Error>((circuit, link))
        };
        // Only a view's own limit or its user's pool maps to `ViewMemoryExceeded`. Exhaustion of
        // the shared database-wide view budget (`GlobalViewPool`) or execution memory (`Global`)
        // stays `Error::MemoryLimitExceeded` with its scope so hosts can treat it as transient
        // contention without revealing database-wide numbers to users.
        let out_of_memory = |err| match (err, &pool) {
            (
                Error::MemoryLimitExceeded {
                    requested,
                    limit,
                    scope: MemoryLimitScope::View | MemoryLimitScope::UserViewPool,
                },
                Some(_),
            ) => Error::ViewMemoryExceeded {
                view: name.to_string(),
                requested,
                limit,
            },
            (err, _) => err,
        };
        let (mut circuit, mut link) = lower()?;
        if !storage.has_contents() {
            let circuit = circuit.without_contents()?;
            let view_id = self.allocate_in_memory_view_id()?;
            // No commit is running, so the view gets the changes of every one after this.
            let seed_ts = self.committed_ts();
            let _shield = link.disconnect(&circuit)?;
            let view = self.new_materialized_view(
                view_id,
                name,
                sql_definition,
                options,
                direct_source_view_ids,
                table_bindings,
                function_ids,
                effective_graph,
                circuit,
                pool,
                step_limit,
                seed_ts,
                stats,
            );
            self.publish_view(&view, creator, None, None)?;
            return Ok(view);
        }
        let (view_id, mut draft) = if pool.is_some() {
            (self.allocate_in_memory_view_id()?, None)
        } else {
            let draft = self.draft_durable_view(
                name,
                &sql_definition,
                options,
                &effective_graph,
                &circuit,
                table_bindings.clone(),
                &view_stamps,
                function_ids.clone(),
                creator,
            )?;
            // Checking the stored form lowered another circuit.
            #[cfg(test)]
            {
                *self.test_seed_cancel.lock().unwrap() = Some(Arc::clone(circuit.cancellation()));
            }
            (draft.entry.view_id, Some(draft))
        };

        let mut retries = 0;
        let mut gates = (checkpoint, commit_lock);
        'snapshot: loop {
            let (checkpoint, commit_lock) = gates;
            let mut upstream = HashMap::new();
            let mut subscriptions = HashMap::new();
            for id in circuit.source_view_ids() {
                let view = self
                    .views
                    .get_view_by_id(*id)
                    .ok_or_else(|| Error::SqlPlan("stale upstream materialized view".into()))?;
                let (sub, snap) = match view.open_cdc_subscription_with_snapshot(None) {
                    Ok(pair) => pair,
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        drop((upstream, subscriptions));
                        self.view_seeds.lock().unwrap().gated_enrollment_failures += 1;
                        let seed_ts = self
                            .run_gated(name, view_id, &mut circuit, step_limit.as_ref(), |c| {
                                self.seed_view_circuit_locked(c, &effective_graph, false)
                            })
                            .map_err(out_of_memory)?;
                        let store = draft.as_mut().map(|d| d.store(self, seed_ts));
                        let _shield = link.disconnect(&circuit)?;
                        let view = self.new_materialized_view(
                            view_id,
                            name,
                            sql_definition,
                            options,
                            direct_source_view_ids,
                            table_bindings,
                            function_ids,
                            effective_graph,
                            circuit,
                            pool,
                            step_limit,
                            seed_ts,
                            stats,
                        );
                        self.publish_view(&view, creator, draft.zip(store), None)?;
                        return Ok(view);
                    }
                    Err(err) => return Err(err),
                };
                upstream.insert(*id, snap);
                subscriptions.insert(*id, sub);
            }
            let snapshot = {
                let _pub_st = self.lock_commit_publish_state();
                self.txn_mgr.begin()
            };
            let seed_ts = snapshot.read_ts;
            self.seed_admission
                .lock()
                .unwrap()
                .pins
                .insert(snapshot.own_txn_id);
            let mut pin = ViewSeedPin {
                db: self,
                txn: Some(snapshot.own_txn_id),
                view_id,
            };
            let transitive_tables = self.views.transitive_source_table_ids_for_spec(
                circuit.source_table_ids(),
                circuit.source_view_ids(),
            );
            self.cdc.pin_view_seed(view_id, seed_ts, &transitive_tables);
            let mut applied_bytes = self.cdc.bytes_appended();
            // `commit_ddl_gate.write()` is held and `seed_ts` is the latest published commit, so a
            // frameless commit right after the seed is not lost history (F-003).
            self.cdc.note_recording_armed_at(seed_ts)?;
            let source_tables = circuit.source_table_ids().to_vec();
            let mut reader = CdcReader::new(
                Arc::clone(&self.cdc),
                seed_ts.saturating_add(1),
                Some(format!("view:{name}")),
                Some(source_tables),
            )?;
            drop(commit_lock);
            drop(checkpoint);

            drop(setup);
            let mut work = timer(false);
            // ---- Phase B ----
            #[cfg(test)]
            {
                // Bound first: the guard must not be held while the hook re-enters `self`.
                let hook = self.test_view_seed_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            contained(|| {
                self.bootstrap_view_circuit(
                    &mut circuit,
                    &effective_graph,
                    &snapshot,
                    &upstream,
                    false,
                )
            })
            .map_err(out_of_memory)?;
            drop(upstream);
            pin.finish_txn();
            let store = draft.as_mut().map(|d| d.store(self, seed_ts));
            if let Some(store) = &store {
                let capture = ViewCapture {
                    checkpoint_ts: seed_ts,
                    slots: circuit.capture_slots()?,
                };
                match self.view_checkpoints.write_initial(&store.store, capture) {
                    // Registration asks the maintenance thread for a first checkpoint instead.
                    Ok(()) | Err(Error::MemoryLimitExceeded { .. }) => {}
                    Err(err) => return Err(err),
                }
            }
            let mut complete = true;
            let (mut rounds, mut stalled, mut pressure_rounds, mut timed_out) = (0, 0, 0, 0);
            let mut last_lag = u64::MAX;
            let mut applied_ts = seed_ts;
            let mut previous_pressure = None;
            loop {
                // Publication includes all Sync queues, even those with no matching event.
                // Read only to this cut. The cursor may skip unrelated commits.
                if refresh_mode == ViewRefreshMode::Sync {
                    // Sampled before the cut, so a frame that lands in between still counts
                    // as lag in the next round.
                    let logged_bytes = self.cdc.bytes_appended();
                    let cut = self.published_view_frontier();
                    {
                        let mut stats = self.view_seeds.lock().unwrap();
                        stats.max_lag_bytes = stats
                            .max_lag_bytes
                            .max(logged_bytes.saturating_sub(applied_bytes));
                        stats.max_commit_lag =
                            stats.max_commit_lag.max(cut.saturating_sub(applied_ts));
                    }
                    let (_, gap) = self.cdc.observed_frontier().resolve(applied_ts);
                    complete = gap.is_none() && !self.cdc.is_degraded();
                    if complete {
                        match contained(|| {
                            self.replay_view_seed_tail(
                                name,
                                &mut circuit,
                                &mut reader,
                                &table_stamps,
                                cut,
                                &mut subscriptions,
                            )
                        }) {
                            Ok(_) => {
                                applied_ts = cut;
                                applied_bytes = logged_bytes;
                                previous_pressure = None;
                            }
                            Err(Error::TopKNeedsRows) => {
                                self.view_seeds.lock().unwrap().replay_refills += 1;
                                complete = false;
                            }
                            Err(Error::CdcSlotExpired { .. }) => complete = false,
                            Err(
                                err @ Error::MemoryLimitExceeded {
                                    scope: MemoryLimitScope::Global | MemoryLimitScope::Statement,
                                    ..
                                },
                            ) if pressure_rounds < VIEW_SEED_PRESSURE_ROUNDS => {
                                let used = self.memory_mgr.used_bytes();
                                // Retry the untouched boundary once before parking. The
                                // blocker may have released between denial and this sample.
                                if previous_pressure.replace(reader.position())
                                    == Some(reader.position())
                                    && (used == 0
                                        || !self.memory_mgr.wait_for_view_memory(
                                            used,
                                            Duration::from_millis(100),
                                            circuit.cancellation(),
                                        ))
                                {
                                    return Err(err);
                                }
                                self.view_seeds.lock().unwrap().pressure_retries += 1;
                                pressure_rounds += 1;
                                continue;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                }

                drop(work);
                #[cfg(test)]
                {
                    // Taken out while it runs, so commits it makes can re-enter `self`.
                    let hook = self.test_seed_register_hook.lock().unwrap().take();
                    if let Some(mut hook) = hook {
                        hook(
                            self.test_seed_register_calls
                                .fetch_add(1, AtomicOrdering::Relaxed),
                        );
                        *self.test_seed_register_hook.lock().unwrap() = Some(hook);
                    }
                }
                // ---- Phase C ----
                let _checkpoint = self.checkpoint_gate.read().unwrap();
                let _commit_lock = self.commit_ddl_gate.write().unwrap();
                let registration = timer(true);
                if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
                    return Ok(existing);
                }
                self.validate_view_plan_stamps(&table_stamps, &view_stamps, &function_ids)?;

                if refresh_mode == ViewRefreshMode::Async {
                    let _shield = link.disconnect(&circuit)?;
                    let view = self.new_materialized_view(
                        view_id,
                        name,
                        sql_definition,
                        options,
                        direct_source_view_ids,
                        table_bindings,
                        function_ids,
                        effective_graph,
                        circuit,
                        pool,
                        step_limit,
                        seed_ts,
                        stats,
                    );
                    #[cfg(test)]
                    if let Some(hook) = self.test_async_worker_start_hook.lock().unwrap().take() {
                        view.set_test_async_start_hook(hook);
                    }
                    let worker = park_async_view_worker(
                        Arc::clone(&view),
                        Arc::clone(&self.cdc),
                        reader,
                        Arc::clone(self.views.async_gate()),
                        Arc::clone(&self.spill_mgr),
                        Arc::clone(&self.commit_ddl_gate),
                    )?;
                    self.publish_view(&view, creator, draft.zip(store), Some(worker))?;
                    return Ok(view);
                }

                let latest = self.committed_ts();
                if complete && latest > applied_ts {
                    let lag = latest - applied_ts;
                    let lag_bytes = self.cdc.bytes_appended().saturating_sub(applied_bytes);
                    let short = lag <= VIEW_SEED_STEP_FRAMES as u64
                        && lag_bytes <= cdc_burst_byte_cap(&self.memory_mgr) as u64;
                    {
                        let mut stats = self.view_seeds.lock().unwrap();
                        stats.max_commit_lag = stats.max_commit_lag.max(lag);
                        stats.max_lag_bytes = stats.max_lag_bytes.max(lag_bytes);
                    }
                    rounds += 1;
                    if lag.saturating_mul(4) > last_lag.saturating_mul(3) {
                        stalled += 1;
                    }
                    last_lag = lag;
                    if !short
                        && stalled < VIEW_SEED_STALLED_ROUNDS
                        && rounds < VIEW_SEED_CATCH_UP_ROUNDS
                    {
                        drop(_commit_lock);
                        drop(_checkpoint);
                        drop(registration);
                        work = timer(false);
                        continue;
                    }
                    // The tail is one burst, or writers keep pace with the replay. Finish it
                    // under the gate in bounded bursts: it holds only the commits of the last
                    // round, while the fallback rescans whole tables. Nothing waits for memory
                    // here, and a refusal leaves the private circuit to the paths below.
                    match self.run_gated(name, view_id, &mut circuit, step_limit.as_ref(), |c| {
                        self.replay_view_seed_tail(
                            name,
                            c,
                            &mut reader,
                            &table_stamps,
                            latest,
                            &mut subscriptions,
                        )
                    }) {
                        Ok(_) => {
                            applied_ts = latest;
                            self.view_seeds.lock().unwrap().gated_tail_replays += 1;
                        }
                        // The step that was stopped has changed nothing. Let commits go on, and
                        // catch up without them.
                        Err(Error::ViewTooSlow { .. })
                            if timed_out + 1 < VIEW_SEED_TIMED_OUT_ROUNDS =>
                        {
                            timed_out += 1;
                            drop(_commit_lock);
                            drop(_checkpoint);
                            drop(registration);
                            work = timer(false);
                            continue;
                        }
                        Err(Error::TopKNeedsRows) => {
                            self.view_seeds.lock().unwrap().replay_refills += 1;
                            complete = false;
                        }
                        Err(Error::CdcSlotExpired { .. }) => complete = false,
                        Err(Error::MemoryLimitExceeded {
                            scope: MemoryLimitScope::Global | MemoryLimitScope::Statement,
                            ..
                        }) => {}
                        Err(err) => return Err(err),
                    }
                }
                let long_tail = complete && latest > applied_ts;
                let (caught_up, gap) = self.cdc.observed_frontier().resolve(reader.position());
                complete &= latest == applied_ts
                    && gap.is_none()
                    && caught_up >= latest
                    && !self.cdc.is_degraded();
                drop((reader, subscriptions));
                let (seeded_at, store) = if complete {
                    (latest, store)
                } else {
                    drop(circuit);
                    drop(pin);
                    drop(store);
                    if retries == 0 && !self.cdc.is_degraded() {
                        retries += 1;
                        drop(_commit_lock);
                        drop(_checkpoint);
                        drop(registration);
                        self.view_seeds.lock().unwrap().fresh_snapshots += 1;
                        gates = self.begin_seed();
                        setup = timer(true);
                        if let Some(existing) = self.check_new_view_name(name, if_not_exists)? {
                            return Ok(existing);
                        }
                        self.validate_view_plan_stamps(&table_stamps, &view_stamps, &function_ids)?;
                        (circuit, link) = lower()?;
                        continue 'snapshot;
                    }
                    if long_tail {
                        self.view_seeds.lock().unwrap().gated_long_tails += 1;
                    } else {
                        self.view_seeds.lock().unwrap().gated_history_gaps += 1;
                    }
                    (circuit, link) = lower()?;
                    let seed_ts = self
                        .run_gated(name, view_id, &mut circuit, step_limit.as_ref(), |c| {
                            self.seed_view_circuit_locked(c, &effective_graph, false)
                        })
                        .map_err(out_of_memory)?;
                    (seed_ts, draft.as_mut().map(|d| d.store(self, seed_ts)))
                };
                let _shield = link.disconnect(&circuit)?;
                let view = self.new_materialized_view(
                    view_id,
                    name,
                    sql_definition,
                    options,
                    direct_source_view_ids,
                    table_bindings,
                    function_ids,
                    effective_graph,
                    circuit,
                    pool,
                    step_limit,
                    seeded_at,
                    stats,
                );
                self.publish_view(&view, creator, draft.zip(store), None)?;
                return Ok(view);
            }
        }
    }

    /// The catalog entry and state layout of a new durable view, checked to be reloadable.
    #[allow(clippy::too_many_arguments)]
    fn draft_durable_view(
        &self,
        name: &str,
        sql_definition: &str,
        options: ViewOptions,
        graph: &PlanGraph,
        circuit: &DbspCircuit,
        table_bindings: Vec<ViewTableBinding>,
        views: &BTreeMap<ViewId, u64>,
        function_ids: Vec<crate::exec::udf::FunctionId>,
        creator: Option<ViewCreator>,
    ) -> Result<DurableDraft> {
        let mut entry = self.draft_view_entry(
            self.allocate_view_id()?,
            name,
            sql_definition,
            options.refresh_mode,
            graph,
            table_bindings,
            views,
            function_ids,
        )?;
        // Plan the stored form as a reopen would, and refuse a view it could not bring back.
        let layout = circuit.describe_layout(graph)?;
        let saved = contained(|| self.plan_saved_view(&entry, creator.map(|creator| creator.user)));
        // Bound with the rights of now, so with others it is a different view.
        self.check_view_creator(&entry_sources(&entry), name, creator)?;
        if saved?.layout != layout {
            return Err(Error::SqlPlan(format!(
                "materialized view '{name}' cannot be reloaded from its definition"
            )));
        }
        entry.source_table_ids = circuit.source_table_ids().to_vec();
        // Find out that the catalog page is full before the scan rather than after it.
        self.view_dropper.writer.page(&CatalogChange {
            added_view: Some(&entry),
            view_creator: creator,
            view_ttl: Some((entry.view_id, options.ttl_secs)),
            ..CatalogChange::default()
        })?;
        Ok(DurableDraft { entry, layout })
    }

    /// Make a seeded view visible, and durable if it has a `draft`. Every path of CREATE ends
    /// here, with `checkpoint_gate.read()` and `commit_ddl_gate.write()` held.
    ///
    /// Everything that can fail cleanly comes before the catalog image is queued. An error after
    /// that leaves the outcome to recovery: the image may or may not survive a crash, so the
    /// view stays registered with its files and history, and the error is reported.
    fn publish_view(
        &self,
        view: &Arc<MaterializedView>,
        creator: Option<ViewCreator>,
        draft: Option<(DurableDraft, DraftStore)>,
        worker: Option<ParkedAsyncWorker>,
    ) -> Result<()> {
        let Some((DurableDraft { entry, .. }, store)) = draft else {
            return self.publish_in_memory_view(view, creator, worker);
        };
        let id = view.view_id();
        let seeded_at = view.applied_commit_ts();
        self.view_checkpoints.ensure_running()?;
        if view.usage().ttl_secs().is_some() {
            // Poked below, once the thread can find the view.
            self.view_ttl.ensure_running()?;
        }
        view.attach_store(Arc::clone(&store.store));
        let publish = self.view_checkpoints.lock_publish();
        // An upstream view may have been checkpointed past this view's seed meanwhile. Replay
        // from there could not produce the changes in between, so start over with a checkpoint
        // of the state now.
        let overtaken = view.refresh_mode() == ViewRefreshMode::Sync
            && view.source_view_ids().iter().any(|id| {
                self.views
                    .get_view_by_id(*id)
                    .and_then(|upstream| upstream.store()?.durable_ts())
                    > store.store.durable_ts()
            });
        if overtaken {
            store.store.discard();
        }
        let transitive_tables = self
            .views
            .transitive_source_table_ids_for_spec(view.source_table_ids(), view.source_view_ids());
        self.cdc.pin_view_checkpoint(
            id,
            store.store.durable_ts().unwrap_or(seeded_at),
            &transitive_tables,
        );
        if view.refresh_mode() == ViewRefreshMode::Async {
            self.cdc
                .update_view_watermark(id, seeded_at, &transitive_tables);
        }
        if let Err(err) = self.cdc.note_recording_armed_at(seeded_at) {
            let _ = self.cdc.release_view(id);
            return Err(err);
        }
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let allowed = self.check_view_creator(&view_sources(view), view.name(), creator);
        let register = || {
            let ttl_secs = view.usage().ttl_secs();
            let writer = &self.view_dropper.writer;
            let image = writer.page(&CatalogChange {
                added_view: Some(&entry),
                view_creator: creator,
                view_ttl: Some((id, ttl_secs)),
                ..CatalogChange::default()
            })?;
            let lsn = writer.log(&image)?;
            let mut cat = self.catalog.write().unwrap();
            cat.views_catalog.push(entry);
            if let Some(secs) = ttl_secs {
                cat.view_ttl.insert(id, secs);
            }
            if let Some(creator) = creator {
                cat.view_creators.insert(id, creator);
            }
            Ok((image, lsn))
        };
        let logged = allowed.and_then(|()| self.views.register_with(Arc::clone(view), register));
        drop(publish);
        let (image, lsn) = match logged {
            Ok(logged) => logged,
            Err(err) => {
                let _ = self.cdc.release_view(id);
                return Err(err);
            }
        };
        let store = store.keep();
        if let Some(worker) = worker {
            worker.start();
        }
        if store.durable_ts().is_none() {
            self.view_checkpoints.poke();
        }
        if view.usage().ttl_secs().is_some() {
            self.view_ttl.poke();
        }
        self.install_logged_catalog_image(image, lsn)?;
        self.wal.sync_up_to(lsn)
    }

    /// [`Self::publish_view`] for an in-memory view, which leaves nothing on disk.
    fn publish_in_memory_view(
        &self,
        view: &Arc<MaterializedView>,
        creator: Option<ViewCreator>,
        worker: Option<ParkedAsyncWorker>,
    ) -> Result<()> {
        let id = view.view_id();
        if view.usage().ttl_secs().is_some() {
            self.view_ttl.ensure_running()?;
        }
        {
            // Creating a table checks for a view of the same name under this lock.
            let _persist = self.catalog_persist_lock.lock().unwrap();
            self.check_no_ordinary_view(view.name())?;
            if self.table_exists(view.name()) {
                return Err(table_has_name(view.name()));
            }
            self.check_view_creator(&view_sources(view), view.name(), creator)?;
            self.views.register_with(Arc::clone(view), || {
                if let Some(creator) = creator {
                    let mut cat = self.catalog.write().unwrap();
                    cat.view_creators.insert(id, creator);
                }
                Ok(())
            })?;
        }
        let tables = self
            .views
            .transitive_source_table_ids_for_spec(view.source_table_ids(), view.source_view_ids());
        match worker {
            Some(worker) => {
                self.cdc
                    .update_view_watermark(id, view.applied_commit_ts(), &tables);
                worker.start();
            }
            None => {
                // From here on commits hand their changes to the view, and nothing has to be
                // recorded for it. No commit is between deciding to record and publication. The
                // manifest never had the tables of this view, so usually nothing is written. If
                // it has to be for another reason and fails, a later write does it.
                let _ = self.cdc.release_view(id);
                self.cdc.feed_view(id, &tables);
            }
        }
        if view.usage().ttl_secs().is_some() {
            self.view_ttl.poke();
        }
        Ok(())
    }

    /// `Some(existing)` when `if_not_exists` and a view named `name` already exists; an error
    /// when the name is taken otherwise.
    fn check_new_view_name(
        &self,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Option<Arc<MaterializedView>>> {
        if name.is_empty() {
            return Err(Error::SqlPlan(
                "materialized view name cannot be empty".into(),
            ));
        }
        self.check_no_ordinary_view(name)?;
        if self.table_exists(name) {
            return Err(table_has_name(name));
        }
        if let Some(err) = self.blocked_view_error(name) {
            return Err(err);
        }
        if if_not_exists && let Some((existing, _use)) = self.try_use_view(name) {
            return Ok(Some(existing));
        }
        if self.views.get_view(name).is_some() {
            if if_not_exists {
                // It expired a moment ago, so it cannot stand for the view asked for.
                return Err(Error::SqlPlan(format!(
                    "materialized view '{name}' is being dropped"
                )));
            }
            return Err(Error::SqlPlan(format!(
                "materialized view '{name}' already exists"
            )));
        }
        Ok(None)
    }

    fn validate_view_plan_stamps(
        &self,
        tables: &BTreeMap<TableId, u32>,
        views: &BTreeMap<ViewId, u64>,
        functions: &[crate::exec::udf::FunctionId],
    ) -> Result<()> {
        for (&id, &version) in tables {
            if self.table_schema_version(id)? != version {
                return Err(Error::SqlPlan(
                    "stale materialized view table schema".into(),
                ));
            }
        }
        for (&id, &registration) in views {
            if self
                .views
                .get_view_by_id(id)
                .is_none_or(|v| v.registration_id() != registration)
            {
                return Err(Error::SqlPlan("stale upstream materialized view".into()));
            }
        }
        if !functions.is_empty() {
            let catalog = self.function_snapshot();
            for &id in functions {
                if catalog.get_by_id(id).is_none() || self.functions().is_being_dropped(id) {
                    return Err(Error::SqlPlan("stale native function reference".into()));
                }
            }
        }
        Ok(())
    }

    pub(super) fn lower_view_circuit(
        &self,
        graph: &PlanGraph,
        meta: &crate::sql::ir::PlanMeta,
        refresh_mode: ViewRefreshMode,
        tables: &BTreeMap<TableId, u32>,
        state_pool: Option<&Arc<MemoryManager>>,
    ) -> Result<DbspCircuit> {
        let mut factory = SpineFactory::ephemeral(
            Arc::clone(&self.memory_mgr),
            Arc::clone(&self.spill_mgr),
            self.config.exec.spine_mem_budget_bytes,
            self.config.exec.target_batch_size,
            Some(Arc::clone(&self.spine_compactions)),
        )
        .with_target_batch_bytes(self.config.exec.target_batch_bytes);
        factory.max_recursion_rounds = self.config.exec.max_recursion_rounds;
        if let Some(pool) = state_pool {
            factory = factory.with_ram_only_state(Arc::clone(pool));
        }
        #[cfg(test)]
        let factory = {
            let mut factory = factory;
            factory.test_op_hooks = self.test_op_hooks.lock().unwrap().clone();
            factory
        };
        let tables = tables.keys().copied();
        let circuit = view_circuit(graph, meta, self, refresh_mode, tables, factory)?;
        #[cfg(test)]
        {
            *self.test_seed_cancel.lock().unwrap() = Some(Arc::clone(circuit.cancellation()));
        }
        Ok(circuit)
    }

    fn allocate_view_id(&self) -> Result<ViewId> {
        let mut cat = self.catalog.write().unwrap();
        super::catalog::take_permanent_id(&mut cat.next_view_id, "materialized view").map(ViewId)
    }

    /// IDs of in-memory views count up from `TEMP_ID_BIT` and start again at every open.
    fn allocate_in_memory_view_id(&self) -> Result<ViewId> {
        self.next_in_memory_view_id
            .try_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |id| {
                id.checked_add(1)
            })
            .map(ViewId)
            .map_err(|_| Error::InvalidSchema("in-memory view IDs have been exhausted".into()))
    }

    /// Run `work` on the circuit of a new view while commits wait. It gets no more time than the
    /// view may use in a commit, or an app could hold up everybody by creating a slow view. If it
    /// needs more, it ends with [`Error::ViewTooSlow`].
    fn run_gated<T>(
        &self,
        name: &str,
        id: ViewId,
        circuit: &mut DbspCircuit,
        limits: Option<&StepLimit>,
        work: impl FnOnce(&mut DbspCircuit) -> Result<T>,
    ) -> Result<T> {
        // The caller holds the gate that every commit needs.
        let work = |circuit: &mut _| contained(|| work(circuit));
        if limits.is_none() {
            return work(circuit);
        }
        let mut timer = CommitSteps::default().timer(id, limits);
        let flag = StepFlag::new(Arc::clone(circuit.cancellation()));
        let result = timer.run(&flag, || work(circuit));
        // The end of the work also takes back that the statement was cancelled.
        stop::check_statement()?;
        match (result, timer.exceeded()) {
            (
                Err(Error::Cancelled)
                | Err(Error::UdfFailed {
                    reason: crate::error::UdfFailure::Timeout,
                    ..
                }),
                Some(EvictionReason::TooSlow { limit } | EvictionReason::UserTooSlow { limit }),
            ) => {
                self.view_seeds.lock().unwrap().gated_timeouts += 1;
                Err(Error::ViewTooSlow {
                    view: name.to_string(),
                    limit,
                })
            }
            (result, _) => result,
        }
    }

    /// Seed `circuit` at the latest commit with `commit_ddl_gate.write()` held by the caller,
    /// reading upstream `Sync` views' published outputs. Returns the seed `commit_ts`.
    pub(super) fn seed_view_circuit_locked(
        &self,
        circuit: &mut DbspCircuit,
        graph: &PlanGraph,
        recovering: bool,
    ) -> Result<u64> {
        let seed_ts = self.committed_ts();
        let mut upstream = HashMap::new();
        for id in circuit.source_view_ids() {
            let v = self
                .views
                .get_view_by_id(*id)
                .ok_or_else(|| Error::SqlPlan("missing upstream materialized view".into()))?;
            upstream.insert(*id, v.snapshot_uncounted()?);
        }
        let snap = self.txn_mgr.snapshot_at(seed_ts);
        self.bootstrap_view_circuit(circuit, graph, &snap, &upstream, recovering)?;
        Ok(seed_ts)
    }

    /// The only place that reads base tables for a view.
    ///
    /// Ephemerally selects selective secondary/primary index probes for each scan using live table
    /// statistics (without storing any index dependency in the persistent circuit). Falls back
    /// transparently to a full PAX table scan whenever no selective index applies, an index is
    /// dropped concurrently, key evaluation errors, or candidates exceed the fallback cap.
    fn bootstrap_view_circuit(
        &self,
        circuit: &mut DbspCircuit,
        graph: &PlanGraph,
        snap: &Snapshot,
        upstream: &HashMap<ViewId, SpineSnapshot>,
        recovering: bool,
    ) -> Result<()> {
        let _udf_ctx = crate::udf::with_view_call_context(
            crate::udf::CallOptions {
                last_use: false,
                deadline: None,
                retry_on_worker_fault: true,
            },
            None,
        );
        let seed_plans = extract_seed_index_plans(graph, self);
        let cancelled = Arc::clone(circuit.cancellation());
        circuit.bootstrap_from_snapshot_indexed(
            |node_id, table_id, projection, emit| {
                let Some(plan) = seed_plans.get(&node_id) else {
                    return Ok(false);
                };
                self.seed_scan_via_index(
                    plan, table_id, projection, snap, recovering, &cancelled, emit,
                )
            },
            |id, projection, emit| {
                let handle = self.get_table_handle(id)?;
                self.view_seeds.lock().unwrap().full_seeded_scans += 1;
                if recovering {
                    self.view_recovery.lock().unwrap().base_scans += 1;
                }
                scan_arrow_batches_streaming_with_sweeper(
                    &self.bp,
                    &self.txn_mgr,
                    &handle,
                    RowId(0)..RowId(u64::MAX),
                    Some(projection),
                    false,
                    snap,
                    None,
                    self.config.exec.pax_scan_config(),
                    None,
                    |pax| {
                        let batch = pax.filter_visible()?;
                        if recovering {
                            self.view_recovery.lock().unwrap().base_rows += batch.num_rows() as u64;
                        }
                        emit(batch)?;
                        Ok(true)
                    },
                )
            },
            upstream,
            Some(&ViewRows {
                pin: Default::default(),
                db: self,
                graph,
                snapshot: Some(snap),
                recovering,
            }),
        )?;
        // Everything the view has read is part of its state now. The rest has to fit.
        circuit.seal_ram_only();
        Ok(())
    }

    /// Attempt to seed one `CircuitOp::Scan` using `plan`. Returns `Ok(true)` if the scan was
    /// completely satisfied via the index, or `Ok(false)` to fall back cleanly to a full PAX scan.
    #[allow(clippy::too_many_arguments)]
    fn seed_scan_via_index(
        &self,
        plan: &SeedIndexPlan,
        table_id: TableId,
        projection: &[usize],
        snap: &Snapshot,
        recovering: bool,
        cancelled: &AtomicBool,
        emit: &mut dyn FnMut(arrow_array::RecordBatch) -> Result<()>,
    ) -> Result<bool> {
        // Preserve exact filter/error semantics by letting full scan evaluate errors.
        let also = plan.also.iter().map(|part| (part.index_id, &part.keys));
        let parts: Result<Option<Vec<_>>> = std::iter::once((plan.index_id, &plan.keys))
            .chain(also)
            .map(|(id, keys)| Ok(index_key_ranges(keys, &[])?.map(|ranges| (id, ranges))))
            .collect();
        let Ok(Some(parts)) = parts else {
            return Ok(false);
        };
        if parts.iter().all(|(_, ranges)| ranges.is_empty()) {
            self.view_seeds.lock().unwrap().index_seeded_scans += 1;
            if recovering {
                self.view_recovery.lock().unwrap().base_scans += 1;
            }
            return Ok(true);
        }

        let mut ranges = Vec::new();
        for (index_id, part) in parts {
            let index = match self.get_index_handle(index_id) {
                Ok(h) => h,
                Err(Error::IndexIdNotFound(_)) => return Ok(false),
                Err(err) => return Err(err),
            };
            ranges.extend(part.into_iter().map(|range| (Arc::clone(&index), range)));
        }
        let table_handle = self.get_table_handle(table_id)?;
        let table_schema = table_handle.schema_snapshot();
        let proj_fields: Vec<(&str, DataType, bool)> = projection
            .iter()
            .map(|&ci| {
                let c = &table_schema.columns[ci];
                (c.name.as_str(), c.data_type, c.nullable)
            })
            .collect();
        let arrow_schema = arrow_schema_from_types(&proj_fields);

        let batch_cap = self.config.exec.target_batch_size.clamp(256, 4096);
        let max_candidates = ((plan.cost.table_rows as usize) / 4).max(4096);

        let mut seen = HashSet::<RowId>::new();
        let mut seen_res =
            self.memory_mgr
                .reserve_with_kind("view_seed_index_dedup", ReservationKind::Olap, None);
        let mut reserved_cap = 0usize;
        let mut batch_rids: Vec<RowId> = Vec::with_capacity(batch_cap.min(1024));
        let mut rows_buf: Vec<Vec<Value>> = Vec::with_capacity(batch_cap.min(1024));
        let mut fallback = false;

        let flush_batch = |batch_rids: &mut Vec<RowId>,
                           rows_buf: &mut Vec<Vec<Value>>,
                           emit: &mut dyn FnMut(arrow_array::RecordBatch) -> Result<()>|
         -> Result<()> {
            if batch_rids.is_empty() {
                return Ok(());
            }
            // Sort by RowId so adjacent lookups share PAX leaf pages.
            batch_rids.sort_unstable();
            if projection.is_empty() {
                let mut visible_count = 0usize;
                for &rid in batch_rids.iter() {
                    if cancelled.load(AtomicOrdering::Acquire) {
                        return Err(Error::Cancelled);
                    }
                    stop::check()?;
                    if point_get_with_sweeper(
                        &self.bp,
                        &self.txn_mgr,
                        &table_handle,
                        rid,
                        Some(projection),
                        snap,
                        None,
                    )?
                    .is_some()
                    {
                        visible_count += 1;
                    }
                }
                batch_rids.clear();
                if visible_count > 0 {
                    let batch = zero_col_record_batch(Arc::clone(&arrow_schema), visible_count)?;
                    if recovering {
                        self.view_recovery.lock().unwrap().base_rows += visible_count as u64;
                    }
                    emit(batch)?;
                }
            } else {
                rows_buf.clear();
                for &rid in batch_rids.iter() {
                    if cancelled.load(AtomicOrdering::Acquire) {
                        return Err(Error::Cancelled);
                    }
                    stop::check()?;
                    if let Some(row) = point_get_with_sweeper(
                        &self.bp,
                        &self.txn_mgr,
                        &table_handle,
                        rid,
                        Some(projection),
                        snap,
                        None,
                    )? {
                        rows_buf.push(row.values);
                    }
                }
                batch_rids.clear();
                if !rows_buf.is_empty() {
                    let batch = rows_to_record_batch(&arrow_schema, rows_buf)?;
                    if recovering {
                        self.view_recovery.lock().unwrap().base_rows += batch.num_rows() as u64;
                    }
                    emit(batch)?;
                    rows_buf.clear();
                }
            }
            Ok(())
        };

        for (index, (lower, upper)) in &ranges {
            index_scan_range(&self.bp, index, lower, upper.as_deref(), |rid| {
                if cancelled.load(AtomicOrdering::Acquire) {
                    return Err(Error::Cancelled);
                }
                stop::check()?;
                if !seen.insert(rid) {
                    return Ok(true);
                }
                if seen.len() > max_candidates {
                    fallback = true;
                    return Ok(false);
                }
                let cap = seen.capacity();
                if cap > reserved_cap {
                    let delta = (cap - reserved_cap).saturating_mul(size_of::<RowId>() * 2);
                    if seen_res.try_grow(delta).is_err() {
                        fallback = true;
                        return Ok(false);
                    }
                    reserved_cap = cap;
                }
                batch_rids.push(rid);
                if batch_rids.len() >= batch_cap {
                    flush_batch(&mut batch_rids, &mut rows_buf, emit)?;
                }
                Ok(true)
            })?;
            if fallback {
                return Ok(false);
            }
        }

        flush_batch(&mut batch_rids, &mut rows_buf, emit)?;
        self.view_seeds.lock().unwrap().index_seeded_scans += 1;
        if recovering {
            self.view_recovery.lock().unwrap().base_scans += 1;
        }
        Ok(true)
    }

    /// One sampled frontier per round. Between bursts the cursor is always the last
    /// applied boundary. No lookahead or private output survives a failed preparation.
    fn replay_view_seed_tail(
        &self,
        view_name: &str,
        circuit: &mut DbspCircuit,
        reader: &mut CdcReader,
        tables: &BTreeMap<TableId, u32>,
        through: u64,
        subscriptions: &mut HashMap<ViewId, ViewCdcSubscription>,
    ) -> Result<usize> {
        let memory = &self.memory_mgr;
        let byte_cap = cdc_burst_byte_cap(memory);
        let row_cap = self.config.exec.target_batch_size.max(1).saturating_mul(16);
        let mut applied = 0;
        let mut merged = false;
        let mut frame_cap = VIEW_SEED_STEP_FRAMES;
        while reader.position() < through {
            let start = reader.position().saturating_add(1);
            let mut metadata =
                memory.reserve_with_kind("seed_metadata", ReservationKind::ViewCdc, None);
            metadata.try_grow(
                subscriptions
                    .len()
                    .saturating_mul(4 * size_of::<(ViewId, SpineSnapshot)>()),
            )?;
            let mut deltas_by_view = HashMap::new();
            let mut boundary = through;
            for (&id, sub) in subscriptions.iter() {
                if let Some((ts, delta)) = sub.seed_head(boundary)? {
                    if ts < boundary {
                        deltas_by_view.clear();
                        boundary = ts;
                    }
                    deltas_by_view.insert(id, delta);
                }
            }
            // Do not coalesce a base-only prefix with an upstream commit.
            let prefix = !deltas_by_view.is_empty() && start < boundary;
            if prefix {
                boundary -= 1;
                deltas_by_view.clear();
            }
            let mut burst = Vec::new();
            let mut rows = 0usize;
            let mut bytes = 0usize;
            let read = (|| {
                while reader.position() < boundary
                    && burst.len() < frame_cap
                    && rows < row_cap
                    && bytes < byte_cap
                {
                    if circuit.cancellation().load(AtomicOrdering::Acquire) {
                        return Err(Error::Cancelled);
                    }
                    let next = reader.position().saturating_add(1);
                    let frame = match reader.next_batch_through(memory, boundary)? {
                        AdmittedReadOutcome::Batch(frame) => frame,
                        AdmittedReadOutcome::Empty => break,
                        AdmittedReadOutcome::TemporaryPressure { .. } if !burst.is_empty() => break,
                        AdmittedReadOutcome::TemporaryPressure {
                            needed,
                            observed_used,
                        } => {
                            return Err(Error::MemoryLimitExceeded {
                                requested: observed_used.saturating_add(needed),
                                limit: memory.limit_bytes(),
                                scope: memory.scope(),
                            });
                        }
                        AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                            return Err(Error::MemoryLimitExceeded {
                                requested: needed,
                                limit,
                                scope: memory.scope(),
                            });
                        }
                    };
                    for entry in &frame.batch.entries {
                        if let CdcEntry::ZSetDelta {
                            table_id,
                            schema_version,
                            ..
                        } = entry
                            && tables.get(table_id) != Some(schema_version)
                        {
                            return Err(Error::SqlPlan(
                                "stale materialized view table schema".into(),
                            ));
                        }
                    }
                    let retained = frame.reservation.reserved();
                    // Allow for Vec growth, entry storage, per-table input lists, the
                    // estimator and output maps, and temporary RecordBatch descriptors.
                    let overhead = (4 * size_of::<AdmittedCdcBatch>()).saturating_add(
                        frame
                            .batch
                            .entries
                            .capacity()
                            .saturating_mul(8 * size_of::<ExecBatch>() + 256),
                    );
                    if !burst.is_empty() && bytes.saturating_add(retained) > byte_cap {
                        reader.rewind_to(next);
                        break;
                    }
                    if let Err(err) = metadata.try_grow(overhead) {
                        reader.rewind_to(next);
                        if burst.is_empty() || !matches!(err, Error::MemoryLimitExceeded { .. }) {
                            return Err(err);
                        }
                        break;
                    }
                    bytes = bytes.saturating_add(retained).saturating_add(overhead);
                    rows = rows.saturating_add(count_cdc_batch_rows(&frame.batch));
                    burst.push(frame);
                    #[cfg(test)]
                    if let Some(hook) = self.test_seed_read_hook.lock().unwrap().take() {
                        hook(circuit.cancellation());
                    }
                }
                Ok(())
            })();
            if let Err(err) = read {
                // The burst is lost. The caller may go on with this reader, so it must not
                // skip these commits.
                reader.rewind_to(start);
                return Err(err);
            }
            if burst.is_empty() && deltas_by_view.is_empty() {
                if prefix {
                    reader.advance_past_empty(boundary);
                    continue;
                }
                break;
            }
            let count = burst.len();
            let result = (|| {
                let mut concat =
                    memory.reserve_with_kind("seed_concat", ReservationKind::ViewCdc, None);
                concat.try_grow(estimate_burst_concat_bytes(&burst))?;
                let (deltas, charge) = build_burst_table_deltas(burst, Some(concat), memory)?;
                if !deltas.is_empty() || !deltas_by_view.is_empty() {
                    let _udf_ctx = crate::udf::with_view_call_context(
                        crate::udf::CallOptions {
                            last_use: false,
                            deadline: None,
                            retry_on_worker_fault: true,
                        },
                        None,
                    );
                    let step = circuit
                        .prepare_step(&deltas, &deltas_by_view)
                        .map_err(|err| {
                            match err {
                                // Only the view's own limit or its user pool maps to
                                // `ViewMemoryExceeded`; `GlobalViewPool` stays scoped.
                                Error::MemoryLimitExceeded {
                                    requested,
                                    limit,
                                    scope: MemoryLimitScope::View | MemoryLimitScope::UserViewPool,
                                } if circuit.is_ram_only() => Error::ViewMemoryExceeded {
                                    view: view_name.to_string(),
                                    requested,
                                    limit,
                                },
                                err => err,
                            }
                        })?;
                    drop(deltas);
                    drop(charge);
                    drop(circuit.apply_prepared(step));
                }
                Ok(())
            })();
            if let Err(err) = result {
                reader.rewind_to(start);
                let full = matches!(
                    err,
                    Error::ViewMemoryExceeded { .. }
                        | Error::MemoryLimitExceeded {
                            scope: MemoryLimitScope::GlobalViewPool,
                            ..
                        }
                );
                if count > 1 && (full || matches!(err, Error::MemoryLimitExceeded { .. })) {
                    frame_cap = count / 2;
                    continue;
                }
                if full && !std::mem::replace(&mut merged, true) {
                    circuit.flush_all_spines_to_disk(false)?;
                    continue;
                }
                return Err(err);
            }
            merged = false;
            if !deltas_by_view.is_empty() {
                for id in deltas_by_view.keys() {
                    let sub = subscriptions.get_mut(id).unwrap();
                    let event = sub.next_batch()?;
                    if event.is_none_or(|b| b.commit_ts != boundary) {
                        return Err(Error::SqlPlan("upstream seed discontinuity".into()));
                    }
                }
                reader.advance_past_empty(boundary);
            }
            let mut stats = self.view_seeds.lock().unwrap();
            stats.replay_frames = stats.replay_frames.saturating_add(count);
            stats.replay_bytes = stats.replay_bytes.saturating_add(bytes);
            applied += count;
        }
        Ok(applied)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_materialized_view(
        &self,
        view_id: ViewId,
        name: &str,
        sql_definition: String,
        options: ViewOptions,
        direct_source_view_ids: Vec<ViewId>,
        table_bindings: Vec<ViewTableBinding>,
        function_ids: Vec<crate::exec::udf::FunctionId>,
        graph: PlanGraph,
        circuit: DbspCircuit,
        pool: Option<Arc<MemoryManager>>,
        step_limit: Option<StepLimit>,
        seed_ts: u64,
        stats: Option<&AtomicExecutionStats>,
    ) -> Arc<MaterializedView> {
        let view = Arc::new(MaterializedView::new(
            view_id,
            name.to_string(),
            sql_definition,
            options.refresh_mode,
            direct_source_view_ids,
            table_bindings,
            function_ids,
            Arc::new(graph),
            circuit,
            Arc::clone(&self.memory_mgr),
            pool.map(|pool| InMemoryPool {
                pool,
                budget: Arc::clone(&self.view_memory),
                step_limit,
            }),
            self.config.exec.target_batch_size,
            ViewUsage::new(Arc::clone(self.views.usage_clock()), options.ttl_secs),
        ));
        view.finish_seeding(seed_ts);
        if let Some(st) = stats {
            st.add_spine_compactions(view.spine_stats().compactions);
        }
        view
    }
}

fn table_has_name(name: &str) -> Error {
    Error::SqlPlan(format!(
        "cannot create materialized view '{name}': a table with that name already exists"
    ))
}

thread_local! {
    /// The spare rows of `LIMIT` views in the databases that this thread opens.
    static TOPK_SPARE: std::cell::Cell<usize> = const { std::cell::Cell::new(1000) };
}

pub(super) fn topk_spare_for_open() -> usize {
    TOPK_SPARE.get()
}

impl Database {
    /// Opening plans the stored views, so for these the number must be known before.
    #[doc(hidden)]
    pub fn set_test_topk_spare_for_opens(n: usize) {
        TOPK_SPARE.set(n);
    }
    #[doc(hidden)]
    pub fn set_test_topk_spare(&self, n: usize) {
        self.topk_spare.store(n, AtomicOrdering::Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn test_refill(&self) {
        let hook = self.test_view_seed_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Cost of a row that [`Database::seed_scan_via_index`] reads, in the unit of `AccessCost`: about a
/// microsecond.
const SEED_ROW_FETCH: f64 = 7.0;

pub(crate) struct ViewRows<'a> {
    pub db: &'a Database,
    pub graph: &'a PlanGraph,
    pub snapshot: Option<&'a Snapshot>,
    pub recovering: bool,
    pub pin: std::cell::OnceCell<PrefixSnapshot<'a>>,
}

impl ViewRows<'_> {
    fn snapshot(&self) -> &Snapshot {
        self.snapshot.unwrap_or_else(|| {
            &self
                .pin
                .get_or_init(|| {
                    self.db.view_seeds.lock().unwrap().commit_refills += 1;
                    PrefixSnapshot::new(self.db)
                })
                .snap
        })
    }

    /// The index for the rows of the `LIMIT` at `node`, if one is selective enough. Chosen now, like
    /// for all views, because their plans do not name indexes.
    fn index_plan(&self, node: crate::sql::ir::NodeId) -> Option<SeedIndexPlan> {
        use crate::sql::ir::RelNode;
        let mut scan = node;
        while let RelNode::TopK { input, .. }
        | RelNode::Project { input, .. }
        | RelNode::Filter { input, .. } = self.graph.node(scan)
        {
            scan = *input;
        }
        extract_seed_index_plans(self.graph, self.db).remove(&scan)
    }
}

impl crate::dbsp::circuit::FirstRows for ViewRows<'_> {
    fn query(
        &self,
        node: crate::sql::ir::NodeId,
        table: TableId,
        count: usize,
        cancelled: &AtomicBool,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        // `scan` uses the index, and can give up if that is dropped meanwhile. It is slower than an
        // index scan of a query, which the costs are made for.
        let seeds_faster =
            |plan: SeedIndexPlan| plan.est_matches * SEED_ROW_FETCH <= plan.cost.scan;
        if self.index_plan(node).is_some_and(seeds_faster) {
            return Ok(false);
        }
        let db = self.db;
        let catalog = crate::sql::temp_store::SessionCatalog::permanent(db);
        let Some(plan) = crate::sql::planner::prefix_plan(self.graph, node, count, &catalog)?
        else {
            return Ok(false);
        };
        let snapshot = self.snapshot();
        let tables = crate::exec::storage::SnapshotTable {
            table: db.get_table_handle(table)?,
            bp: db.bp.clone(),
            manager: db.txn_mgr.clone(),
            snapshot: snapshot.clone(),
        };
        let stats = crate::exec::AtomicExecutionStats::default();
        let ctx =
            crate::exec::ExecContext::new(db, &tables, &[], &db.config.exec, &stats, cancelled);
        let mut stream = crate::exec::pipeline::plan::open_pipeline_plan_stream(&plan, &ctx)?;
        while let Some(batch) = stream.next_batch(&ctx)? {
            if !emit(batch)? {
                break;
            }
        }
        db.view_seeds.lock().unwrap().full_seeded_scans += 1;
        if self.recovering {
            let mut stats_guard = db.view_recovery.lock().unwrap();
            stats_guard.base_scans += 1;
            stats_guard.base_rows += stats.snapshot().rows_scanned;
        }
        Ok(true)
    }

    fn scan(
        &self,
        node: crate::sql::ir::NodeId,
        table: TableId,
        projection: &[usize],
        emit: &mut dyn FnMut(Option<RecordBatch>) -> Result<()>,
    ) -> Result<()> {
        let db = self.db;
        // The fallback lock excludes commits to this view. begin() atomically pins
        // latest_commit_ts for vacuum, even when the view frontier still lags.
        let snap = self.snapshot();
        if let Some(plan) = self.index_plan(node) {
            if db.seed_scan_via_index(
                &plan,
                table,
                projection,
                snap,
                self.recovering,
                &AtomicBool::new(false),
                &mut |batch| emit(Some(batch)),
            )? {
                return Ok(());
            }
            // Index probing may have emitted a partial result before hitting its cap.
            emit(None)?;
        }
        let handle = db.get_table_handle(table)?;
        db.view_seeds.lock().unwrap().full_seeded_scans += 1;
        if self.recovering {
            db.view_recovery.lock().unwrap().base_scans += 1;
        }
        scan_arrow_batches_streaming_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            RowId(0)..RowId(u64::MAX),
            Some(projection),
            false,
            snap,
            None,
            db.config.exec.pax_scan_config(),
            None,
            |pax| {
                let batch = pax.filter_visible()?;
                if self.recovering {
                    db.view_recovery.lock().unwrap().base_rows += batch.num_rows() as u64;
                }
                emit(Some(batch))?;
                Ok(true)
            },
        )
    }
}

pub(crate) struct PrefixSnapshot<'a> {
    db: &'a Database,
    pub snap: Snapshot,
}
impl<'a> PrefixSnapshot<'a> {
    pub fn new(db: &'a Database) -> Self {
        Self {
            db,
            snap: db.txn_mgr.begin(),
        }
    }
}
impl Drop for PrefixSnapshot<'_> {
    fn drop(&mut self) {
        self.db.txn_mgr.finish_readonly(self.snap.own_txn_id)
    }
}

impl CircuitCatalog for Database {
    fn topk_spare_rows(&self) -> Option<usize> {
        Some(self.topk_spare.load(AtomicOrdering::Relaxed))
    }
    fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema> {
        self.table_schema(table_id)
    }

    fn lookup_view_info(&self, view_name: &str) -> Option<ViewLookupInfo> {
        let view = self.views.get_view(view_name)?;
        Some(ViewLookupInfo {
            view_id: view.view_id(),
            registration_id: view.registration_id(),
            refresh_mode: view.refresh_mode(),
            output_schema: Arc::clone(view.output_schema()),
        })
    }
}
