use super::*;
use crate::dbsp::checkpoint::{ViewCapture, ViewStore};
use crate::dbsp::view::ParkedAsyncWorker;

/// The store of a view that is not registered yet. Its files go with it unless it is kept.
struct DraftStore {
    store: Arc<ViewStore>,
    kept: bool,
}

/// A view that is cancelled and out of the durable catalog, but still registered.
pub(super) struct PendingViewDrop {
    pub(super) view: Arc<MaterializedView>,
    lsn: Lsn,
    /// Whether the catalog image reached the page and the log. The drop happens either way.
    installed: Result<()>,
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

impl Drop for DraftStore {
    fn drop(&mut self) {
        if !self.kept {
            self.store.destroy();
        }
    }
}

impl Database {
    pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>> {
        self.views.get_view(name)
    }

    pub fn list_views(&self) -> Vec<String> {
        self.views.list_views()
    }

    /// Drop a registered materialized view by name.
    ///
    /// Returns `Ok(true)` if dropped, `Ok(false)` if not found, or `Err(Error::SqlExec)` if
    /// another materialized view depends on it. Stops and joins any background `Async` worker
    /// outside DDL and registry locks.
    pub fn drop_view(&self, name: &str) -> Result<bool> {
        match self.begin_view_drop(name)? {
            Some(pending) => self.finish_view_drop(pending),
            None => Ok(false),
        }
    }

    /// Commit to dropping `name`. `None` if there is no such view or it is being dropped.
    ///
    /// The catalog without the view is queued in the WAL before anything else changes, under
    /// the same registry lock. If that fails, nothing has happened. Once it is queued, recovery
    /// may apply it, so the drop goes through whatever happens next.
    pub(super) fn begin_view_drop(&self, name: &str) -> Result<Option<PendingViewDrop>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let logged = self.views.begin_drop(name, |view| {
            let id = view.view_id();
            if self.cdc.references_view(id) {
                return Err(Error::SqlExec(format!(
                    "drop CDC slots for view '{name}' first"
                )));
            }
            let image = self.catalog_page_with_views(None, Some(id))?;
            let lsn = self.log_catalog_image(&image)?;
            let mut cat = self.catalog.write().unwrap();
            cat.views_catalog.retain(|e| e.view_id != id);
            cat.cdc_config.remove_view(id);
            Ok((image, lsn))
        })?;
        Ok(logged.map(|(view, (image, lsn))| PendingViewDrop {
            view,
            lsn,
            installed: self.install_logged_catalog_image(image, lsn),
        }))
    }

    pub(super) fn finish_view_drop(&self, pending: PendingViewDrop) -> Result<bool> {
        let PendingViewDrop {
            view: target,
            lsn,
            installed,
        } = pending;
        // Phase 1: unregister under `checkpoint_gate.read() -> commit_ddl_gate.write()`.
        let removed = {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            self.views.finish_drop(&target)?
        };
        let Some(view) = removed else {
            return Ok(false);
        };
        view.mark_dropped_and_close_cdc();
        self.wake_view_barriers();
        // Join any background async worker BEFORE releasing pins so an exiting worker cannot
        // call `update_view_watermark` afterwards and resurrect recording for a dropped view.
        view.stop_and_join_async_worker(&self.cdc);
        // Phase 2: until the drop is certain to survive a crash, a reopen may bring the view back
        // and need its files and base CDC history. An error here leaves both in place.
        installed.and_then(|()| self.wal.sync_up_to(lsn))?;
        // Phase 3: release pins and persist cleared coverage floors under
        // `checkpoint_gate.read() -> commit_ddl_gate.write() -> view_checkpoints.publish`.
        let released = {
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit_order = self.commit_ddl_gate.write().unwrap();
            let _publish = self.view_checkpoints.lock_publish();
            let cfg = self.cdc_config();
            self.cdc.apply_config(cfg);
            self.catalog
                .write()
                .unwrap()
                .event_time
                .remove(&view.view_id());
            self.cdc.release_view(view.view_id())
        };
        // Phase 4: reclaim sealed segments owned solely by newly disabled tables off-gate.
        if released.is_ok() {
            let _ = self.cdc.collect_garbage();
        }
        if let Some(store) = view.store() {
            store.destroy();
        }
        Ok(true)
    }

    /// Create, seed, and register a live spine-backed DBSP materialized view from a SQL query.
    pub fn create_materialized_view(
        &self,
        name: &str,
        sql_query: &str,
        refresh_mode: ViewRefreshMode,
    ) -> Result<Arc<MaterializedView>> {
        let graph = crate::stack::preparing(self.memory_manager(), || {
            let stmt = crate::sql::binder::parse_and_bind(self, sql_query)?;
            let crate::sql::binder::BoundStatement::Query(query) = stmt else {
                return Err(Error::SqlPlan(
                    "create_materialized_view requires a SQL SELECT/query".into(),
                ));
            };
            BoundViewPlan::bind(self, &query, refresh_mode)
        })?;
        self.create_materialized_view_from_graph(
            name,
            sql_query.trim().trim_end_matches(';').trim().to_string(),
            graph,
            refresh_mode,
            false,
            None,
        )
    }

    /// Return the highest `commit_ts` applied to materialized view `name`.
    pub fn view_applied_commit_ts(&self, name: &str) -> Result<u64> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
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
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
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

    /// Open a live [`CdcReader`] streaming future [`CdcEntry::ViewZSetDelta`] changes emitted by
    /// materialized view `name`.
    pub fn open_view_cdc_reader(&self, name: &str) -> Result<CdcReader> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        Ok(CdcReader::from_view_subscription(
            view.open_cdc_subscription()?,
        ))
    }

    /// Atomically capture materialized view `name`'s current [`SpineSnapshot`] and subscribe a
    /// [`CdcReader`] at the exact same published commit boundary (zero gap, zero duplicate).
    pub fn open_view_cdc_reader_with_snapshot(
        &self,
        name: &str,
    ) -> Result<(CdcReader, SpineSnapshot)> {
        let view = self
            .views
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("materialized view '{name}' not found")))?;
        let (sub, snap) = view.open_cdc_subscription_with_snapshot()?;
        Ok((CdcReader::from_view_subscription(sub), snap))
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
    /// Chained Sync inputs enroll snapshot-plus-delta readers at the same cut.
    pub(crate) fn create_materialized_view_from_graph(
        &self,
        name: &str,
        sql_definition: String,
        plan: BoundViewPlan,
        refresh_mode: ViewRefreshMode,
        if_not_exists: bool,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<Arc<MaterializedView>> {
        let BoundViewPlan {
            graph,
            tables: table_stamps,
            views: view_stamps,
        } = plan;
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
        self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;
        let effective_graph = if refresh_mode == ViewRefreshMode::Async {
            self.inline_async_view_scans(graph)?
        } else {
            graph
        };
        let meta = compute_meta(&effective_graph, &CatalogStats(self))?;
        validate_dbsp_plan(&effective_graph, &meta, self, refresh_mode)?;
        let view_id = self.allocate_view_id()?;
        let mut entry = self.draft_view_entry(
            view_id,
            name,
            &sql_definition,
            refresh_mode,
            &effective_graph,
            &table_stamps,
            &view_stamps,
        )?;
        // Plan the stored form as a reopen would, and refuse a view it could not bring back.
        let reloaded = self.plan_saved_view(&entry)?;
        let mut circuit =
            self.lower_view_circuit(&effective_graph, &meta, refresh_mode, &table_stamps)?;
        let layout = circuit.describe_layout(&effective_graph)?;
        if reloaded.layout != layout {
            return Err(Error::SqlPlan(format!(
                "materialized view '{name}' cannot be reloaded from its definition"
            )));
        }
        drop(reloaded);
        entry.source_table_ids = circuit.source_table_ids().to_vec();
        // Find out that the catalog page is full before the scan rather than after it.
        self.catalog_page_with_views(Some(&entry), None)?;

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
                let (sub, snap) = match view.open_cdc_subscription_with_snapshot() {
                    Ok(pair) => pair,
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        drop((upstream, subscriptions));
                        self.view_seeds.lock().unwrap().gated_enrollment_failures += 1;
                        let seed_ts = self.seed_view_circuit_locked(&mut circuit, false)?;
                        entry.created_at_commit_ts = seed_ts;
                        let store = DraftStore::new(self.view_store(&entry, layout));
                        let view = self.new_materialized_view(
                            view_id,
                            name,
                            sql_definition,
                            refresh_mode,
                            direct_source_view_ids,
                            effective_graph,
                            circuit,
                            seed_ts,
                            stats,
                        );
                        self.publish_view(&view, entry, store, None)?;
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
            self.bootstrap_view_circuit(&mut circuit, &snapshot, &upstream, false)?;
            drop(upstream);
            pin.finish_txn();
            entry.created_at_commit_ts = seed_ts;
            let store = DraftStore::new(self.view_store(&entry, layout.clone()));
            let capture = ViewCapture {
                checkpoint_ts: seed_ts,
                slots: circuit.capture_slots()?,
            };
            match self.view_checkpoints.write_initial(&store.store, capture) {
                // Registration asks the maintenance thread for a first checkpoint instead.
                Ok(()) | Err(Error::MemoryLimitExceeded { .. }) => {}
                Err(err) => return Err(err),
            }
            let mut complete = true;
            let (mut rounds, mut stalled, mut pressure_rounds) = (0, 0, 0);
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
                        match self.replay_view_seed_tail(
                            &mut circuit,
                            &mut reader,
                            &table_stamps,
                            cut,
                            &mut subscriptions,
                        ) {
                            Ok(_) => {
                                applied_ts = cut;
                                applied_bytes = logged_bytes;
                                previous_pressure = None;
                            }
                            Err(Error::CdcSlotExpired { .. }) => complete = false,
                            Err(err @ Error::MemoryLimitExceeded { .. })
                                if pressure_rounds < VIEW_SEED_PRESSURE_ROUNDS =>
                            {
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
                self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;

                if refresh_mode == ViewRefreshMode::Async {
                    let view = self.new_materialized_view(
                        view_id,
                        name,
                        sql_definition,
                        refresh_mode,
                        direct_source_view_ids,
                        effective_graph,
                        circuit,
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
                    )?;
                    self.publish_view(&view, entry, store, Some(worker))?;
                    return Ok(view);
                }

                let latest = self.latest_commit_ts();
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
                    match self.replay_view_seed_tail(
                        &mut circuit,
                        &mut reader,
                        &table_stamps,
                        latest,
                        &mut subscriptions,
                    ) {
                        Ok(_) => {
                            applied_ts = latest;
                            self.view_seeds.lock().unwrap().gated_tail_replays += 1;
                        }
                        Err(Error::CdcSlotExpired { .. }) => complete = false,
                        Err(Error::MemoryLimitExceeded { .. }) => {}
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
                        self.validate_view_plan_stamps(&table_stamps, &view_stamps)?;
                        circuit = self.lower_view_circuit(
                            &effective_graph,
                            &meta,
                            refresh_mode,
                            &table_stamps,
                        )?;
                        continue 'snapshot;
                    }
                    if long_tail {
                        self.view_seeds.lock().unwrap().gated_long_tails += 1;
                    } else {
                        self.view_seeds.lock().unwrap().gated_history_gaps += 1;
                    }
                    circuit = self.lower_view_circuit(
                        &effective_graph,
                        &meta,
                        refresh_mode,
                        &table_stamps,
                    )?;
                    let seed_ts = self.seed_view_circuit_locked(&mut circuit, false)?;
                    entry.created_at_commit_ts = seed_ts;
                    (seed_ts, DraftStore::new(self.view_store(&entry, layout)))
                };
                let view = self.new_materialized_view(
                    view_id,
                    name,
                    sql_definition,
                    refresh_mode,
                    direct_source_view_ids,
                    effective_graph,
                    circuit,
                    seeded_at,
                    stats,
                );
                self.publish_view(&view, entry, store, None)?;
                return Ok(view);
            }
        }
    }

    /// Make a seeded view durable and visible. Every path of CREATE ends here, with
    /// `checkpoint_gate.read()` and `commit_ddl_gate.write()` held.
    ///
    /// Everything that can fail cleanly comes before the catalog image is queued. An error after
    /// that leaves the outcome to recovery: the image may or may not survive a crash, so the
    /// view stays registered with its files and history, and the error is reported.
    fn publish_view(
        &self,
        view: &Arc<MaterializedView>,
        entry: ViewCatalogEntry,
        store: DraftStore,
        worker: Option<ParkedAsyncWorker>,
    ) -> Result<()> {
        let id = view.view_id();
        let seeded_at = view.applied_commit_ts();
        self.view_checkpoints.ensure_running()?;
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
        let logged = self.views.register_with(Arc::clone(view), || {
            let image = self.catalog_page_with_views(Some(&entry), None)?;
            let lsn = self.log_catalog_image(&image)?;
            self.catalog.write().unwrap().views_catalog.push(entry);
            Ok((image, lsn))
        });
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
        self.install_logged_catalog_image(image, lsn)?;
        self.wal.sync_up_to(lsn)
    }

    /// `Some(existing)` when `if_not_exists` and a view named `name` already exists; an error
    /// when the name is taken otherwise.
    fn check_new_view_name(
        &self,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Option<Arc<MaterializedView>>> {
        if self.table_exists(name) {
            return Err(Error::SqlPlan(format!(
                "cannot create materialized view '{name}': a table with that name already exists"
            )));
        }
        if let Some(existing) = self.views.get_view(name) {
            if if_not_exists {
                return Ok(Some(existing));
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
        Ok(())
    }

    pub(super) fn lower_view_circuit(
        &self,
        graph: &PlanGraph,
        meta: &crate::sql::ir::PlanMeta,
        refresh_mode: ViewRefreshMode,
        tables: &BTreeMap<TableId, u32>,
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
        #[cfg(test)]
        let factory = {
            let mut factory = factory;
            factory.test_op_hooks = self.test_op_hooks.lock().unwrap().clone();
            factory
        };
        let mut circuit = lower_plan_graph_to_circuit(graph, meta, self, refresh_mode, factory)?;
        circuit.retain_dependencies(tables.keys().copied());
        #[cfg(test)]
        {
            *self.test_seed_cancel.lock().unwrap() = Some(Arc::clone(circuit.cancellation()));
        }
        Ok(circuit)
    }

    fn allocate_view_id(&self) -> Result<ViewId> {
        let mut cat = self.catalog.write().unwrap();
        let id = ViewId(cat.next_view_id);
        cat.next_view_id = cat
            .next_view_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidSchema("materialized view ID space exhausted".into()))?;
        Ok(id)
    }

    /// Seed `circuit` at the latest commit with `commit_ddl_gate.write()` held by the caller,
    /// reading upstream `Sync` views' published outputs. Returns the seed `commit_ts`.
    pub(super) fn seed_view_circuit_locked(
        &self,
        circuit: &mut DbspCircuit,
        recovering: bool,
    ) -> Result<u64> {
        let seed_ts = self.latest_commit_ts();
        let mut upstream = HashMap::new();
        for id in circuit.source_view_ids() {
            let v = self
                .views
                .get_view_by_id(*id)
                .ok_or_else(|| Error::SqlPlan("missing upstream materialized view".into()))?;
            upstream.insert(*id, v.snapshot_output());
        }
        let snap = self.txn_mgr.snapshot_at(seed_ts);
        self.bootstrap_view_circuit(circuit, &snap, &upstream, recovering)?;
        Ok(seed_ts)
    }

    /// The only place that reads base tables for a view.
    fn bootstrap_view_circuit(
        &self,
        circuit: &mut DbspCircuit,
        snap: &Snapshot,
        upstream: &HashMap<ViewId, SpineSnapshot>,
        recovering: bool,
    ) -> Result<()> {
        circuit.bootstrap_from_snapshot(
            |id, projection, emit| {
                let handle = self.get_table_handle(id)?;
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
        )
    }

    /// One sampled frontier per round. Between bursts the cursor is always the last
    /// applied boundary. No lookahead or private output survives a failed preparation.
    fn replay_view_seed_tail(
        &self,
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
                        });
                    }
                    AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                        return Err(Error::MemoryLimitExceeded {
                            requested: needed,
                            limit,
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
                    let step = circuit.prepare_step(&deltas, &deltas_by_view)?;
                    drop(deltas);
                    drop(charge);
                    drop(circuit.apply_prepared(step));
                }
                Ok(())
            })();
            if let Err(err) = result {
                reader.rewind_to(start);
                if count > 1 && matches!(err, Error::MemoryLimitExceeded { .. }) {
                    frame_cap = count / 2;
                    continue;
                }
                return Err(err);
            }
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
        refresh_mode: ViewRefreshMode,
        direct_source_view_ids: Vec<ViewId>,
        graph: PlanGraph,
        circuit: DbspCircuit,
        seed_ts: u64,
        stats: Option<&AtomicExecutionStats>,
    ) -> Arc<MaterializedView> {
        let view = Arc::new(MaterializedView::new(
            view_id,
            name.to_string(),
            sql_definition,
            refresh_mode,
            direct_source_view_ids,
            Arc::new(graph),
            circuit,
            Arc::clone(&self.memory_mgr),
            self.config.exec.target_batch_size,
        ));
        view.finish_seeding(seed_ts);
        if let Some(st) = stats {
            st.add_spine_compactions(view.spine_stats().compactions);
        }
        view
    }
}

impl CircuitCatalog for Database {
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
