//! Bringing the catalog's materialized views back before the database is handed out.
//!
//! The catalog says which views exist. Each is planned again from its stored text, its saved
//! state is restored at the checkpoint cut `C`, and the CDC log supplies the changes of
//! `(C, H]`, where `H` is the last recovered commit. `Sync` views are replayed here, commit by
//! commit. `Async` views start their worker after `C`. Only a view without a usable checkpoint,
//! or whose history is gone, is computed from its base tables again.

use super::view_replication::Backlog;
use super::*;
use crate::cdc::view_log::{Epoch, Output};
use crate::dbsp::checkpoint::{ViewManifest, ViewStore, sweep_dropped_views};
use crate::dbsp::usage::ViewUsage;
use crate::error::MemoryLimitScope;
use crate::ingest::RelationId;
use crate::page::meta::ViewTableBinding;
use crate::sql::binder::{SavedCatalog, bind_view_definition};
use crate::types::UserId;

/// What opening this database handle did to bring its materialized views back.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ViewRecoveryStats {
    /// Views restored from their checkpoint.
    pub restored: u64,
    /// CDC frames, and their payload bytes, read to bring `Sync` views up to date. `Async` workers read theirs
    /// after the open.
    pub replayed_frames: u64,
    pub replayed_bytes: u64,
    /// Steps of `Sync` circuits during that replay.
    pub replay_steps: u64,
    /// Views computed again because they had no checkpoint.
    pub reseeded_no_checkpoint: u64,
    /// Views computed again because changes after their checkpoint were no longer retained.
    pub reseeded_missing_history: u64,
    /// Views computed again because the WAL tail could not be projected into the CDC log.
    pub reseeded_unprojected_wal: u64,
    /// `Sync` views computed again because an upstream view could not supply the changes after
    /// their checkpoint.
    pub reseeded_upstream: u64,
    /// Base table scans, and the rows they returned, for the views computed again.
    pub base_scans: u64,
    pub base_rows: u64,
}

#[derive(Debug, Clone, Copy)]
enum Reseed {
    NoCheckpoint,
    MissingHistory,
    UnprojectedWal,
    Upstream,
}

/// A view planned from its catalog entry.
pub(super) struct PlannedView {
    pub graph: PlanGraph,
    pub circuit: DbspCircuit,
    pub layout: Vec<u8>,
}

struct RecoveringView {
    view: Arc<MaterializedView>,
    store: Arc<ViewStore>,
    manifest: Option<ViewManifest>,
    reseed: Option<Reseed>,
}

impl RecoveringView {
    fn cut(&self) -> Option<u64> {
        self.manifest.as_ref().map(|m| m.checkpoint_ts)
    }

    fn is_sync(&self) -> bool {
        self.view.refresh_mode() == ViewRefreshMode::Sync
    }
}

fn unusable(entry: &ViewCatalogEntry, reason: impl std::fmt::Display) -> Error {
    Error::InvalidSchema(format!(
        "cannot reload materialized view '{}' (ID {}): {reason}",
        entry.name, entry.view_id.0
    ))
}

/// Recovery steps the private circuit of the unopened view. Repair restores a separate
/// circuit so it never touches the live one. Only the epochs being rebuilt get output.
pub(super) struct ReplayView<'a, E> {
    pub view: &'a MaterializedView,
    pub cut: u64,
    pub bindings: &'a [ViewTableBinding],
    pub circuit: Option<Box<DbspCircuit>>,
    pub output: Option<(E, Backlog)>,
}

/// Keep a permanently inadmissible frame distinguishable from ordinary memory pressure.
pub(super) enum ReplayError {
    PermanentlyOversized { needed: usize, limit: usize },
    Other(Error),
}

impl From<Error> for ReplayError {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

impl From<ReplayError> for Error {
    fn from(error: ReplayError) -> Self {
        match error {
            ReplayError::PermanentlyOversized { needed, limit } => Error::MemoryLimitExceeded {
                requested: needed,
                limit,
                scope: MemoryLimitScope::Global,
            },
            ReplayError::Other(error) => error,
        }
    }
}

/// Only runs being installed by restore_slots are known to belong to the checkpoint.
pub(super) fn restore_error(view: &str, error: Error) -> Error {
    match error {
        Error::SpillCorrupt { path, reason } => Error::ViewCheckpointCorrupt {
            view: view.to_owned(),
            path,
            reason,
        },
        other => other,
    }
}

/// Apply each commit to every reached circuit in dependency order before reading another.
/// Empty output still certifies progress through the cut.
pub(super) fn replay_through<E: std::ops::Deref<Target = Epoch>>(
    reader: &mut CdcReader,
    memory: &Arc<MemoryManager>,
    through: u64,
    views: &mut [ReplayView<'_, E>],
    stats: &mut ViewRecoveryStats,
    stopped: impl Fn() -> bool,
) -> std::result::Result<(), ReplayError> {
    while !stopped() {
        let frame = match reader.next_batch_through(memory, through)? {
            AdmittedReadOutcome::Batch(frame) => frame,
            AdmittedReadOutcome::Empty => break,
            AdmittedReadOutcome::TemporaryPressure {
                needed,
                observed_used,
            } => {
                return Err(Error::MemoryLimitExceeded {
                    requested: observed_used.saturating_add(needed),
                    limit: memory.limit_bytes(),
                    scope: memory.scope(),
                }
                .into());
            }
            AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                return Err(ReplayError::PermanentlyOversized { needed, limit });
            }
        };
        let ts = frame.batch.commit_ts;
        let txn = frame.batch.txn_id;
        let mut versions = HashMap::<TableId, u32>::new();
        for entry in &frame.batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                ..
            } = entry
            {
                let version = versions.entry(*table_id).or_insert(*schema_version);
                *version = (*version).min(*schema_version);
            }
        }
        let (deltas, _charge) = build_burst_table_deltas(vec![frame], None, memory)?;
        let mut outputs = HashMap::new();
        for replay in &mut *views {
            let view = replay.view;
            let reached = view
                .source_table_ids()
                .iter()
                .any(|t| deltas.contains_key(t))
                || view
                    .source_view_ids()
                    .iter()
                    .any(|u| outputs.contains_key(u));
            if ts <= replay.cut || !reached {
                continue;
            }
            // Columns are only ever added, so a later version still has the ones bound.
            if let Some(b) = replay.bindings.iter().find(|b| {
                versions
                    .get(&b.table_id)
                    .is_some_and(|v| *v < b.schema_version)
            }) {
                return Err(Error::InvalidSchema(format!(
                    "cannot reload materialized view '{}' (ID {}): the CDC frame of commit_ts {ts} \
                     has an older schema of table ID {} than the view was created with",
                    view.name(),
                    view.view_id().0,
                    b.table_id.0
                ))
                .into());
            }
            let step = |c: &mut DbspCircuit| {
                let prepared = c.prepare_step(&deltas, &outputs)?;
                Ok::<_, Error>(c.apply_prepared(prepared).0)
            };
            let delta = match replay.circuit.as_deref_mut() {
                Some(circuit) => step(circuit)?,
                None => view.with_private_circuit(step)?,
            };
            stats.replay_steps += 1;
            if !delta.is_physically_empty() {
                outputs.insert(view.view_id(), delta);
            }
        }
        stats.replayed_frames += 1;
        stats.replayed_bytes += reader.last_frame_bytes();
        for replay in &mut *views {
            if let Some((epoch, backlog)) = &mut replay.output
                && let Some(delta) = outputs.remove(&replay.view.view_id())
            {
                backlog.push(epoch, Output { ts, txn, delta })?;
            }
        }
    }
    for replay in views {
        if let Some((epoch, backlog)) = &mut replay.output {
            backlog.flush(epoch, through)?;
        }
    }
    Ok(())
}

impl Database {
    /// Plan the view `entry` describes exactly as a reopen will: from the stored text, against
    /// the columns its tables had then, with the rights that `creator` has now.
    pub(super) fn plan_saved_view(
        &self,
        entry: &ViewCatalogEntry,
        creator: Option<UserId>,
    ) -> Result<PlannedView> {
        let plan = crate::stack::preparing(&self.memory_mgr, || {
            let catalog = SavedCatalog::new(self, entry, creator)?;
            let mut query = bind_view_definition(&catalog, &entry.sql_definition)?;
            if query.output_columns.len() != entry.output_names.len() {
                return Err(Error::InvalidSchema(format!(
                    "the definition has {} output columns, the catalog names {}",
                    query.output_columns.len(),
                    entry.output_names.len()
                )));
            }
            for (column, name) in query.output_columns.iter_mut().zip(&entry.output_names) {
                column.name.clone_from(name);
            }
            BoundViewPlan::bind(self, &query, entry.refresh_mode.into())
        })?;
        if !plan.views.keys().eq(&entry.source_view_ids)
            || !plan
                .tables
                .iter()
                .map(|(&id, &version)| (id, version))
                .eq(entry
                    .table_bindings
                    .iter()
                    .map(|b| (b.table_id, b.schema_version)))
            || plan.functions != entry.function_ids
        {
            return Err(Error::InvalidSchema(
                "the definition reads other tables, views or functions than the catalog lists"
                    .into(),
            ));
        }
        let graph = match entry.refresh_mode {
            ViewRefreshMode::Async => self.inline_async_view_scans(plan.graph)?,
            ViewRefreshMode::Sync => plan.graph,
        };
        let meta = check_view_graph(&graph, &CatalogStats(self), self, entry.refresh_mode)?;
        let circuit =
            self.lower_view_circuit(&graph, &meta, entry.refresh_mode, &plan.tables, None)?;
        let layout = circuit.describe_layout(&graph)?;
        Ok(PlannedView {
            graph,
            circuit,
            layout,
        })
    }

    /// Catalog entry of a view about to be created, without its creation cut. Call under
    /// `commit_ddl_gate` once the plan's table versions are known to be current.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn draft_view_entry(
        &self,
        view_id: ViewId,
        name: &str,
        sql_definition: &str,
        refresh_mode: ViewRefreshMode,
        graph: &PlanGraph,
        table_bindings: Vec<ViewTableBinding>,
        views: &BTreeMap<ViewId, u64>,
        function_ids: Vec<crate::exec::udf::FunctionId>,
    ) -> Result<ViewCatalogEntry> {
        Ok(ViewCatalogEntry {
            view_id,
            name: name.to_string(),
            sql_definition: sql_definition.to_string(),
            refresh_mode,
            source_table_ids: Vec::new(),
            created_at_commit_ts: 0,
            output_names: graph
                .output_cols
                .iter()
                .map(|&c| graph.col_info(c).name.clone())
                .collect(),
            source_view_ids: views.keys().copied().collect(),
            table_bindings,
            function_ids,
        })
    }

    /// What a view about to be created sees of the tables it names. Call under
    /// `commit_ddl_gate` once `tables`, the plan's versions, are known to be current.
    pub(super) fn view_table_bindings(
        &self,
        tables: &BTreeMap<TableId, u32>,
    ) -> Result<Vec<ViewTableBinding>> {
        tables
            .iter()
            .map(|(&table_id, &schema_version)| {
                Ok(ViewTableBinding {
                    table_id,
                    schema_version,
                    visible_columns: self.table_schema(table_id)?.columns.len() as u32,
                })
            })
            .collect()
    }

    pub(super) fn view_store(&self, entry: &ViewCatalogEntry, layout: Vec<u8>) -> Arc<ViewStore> {
        let mut definition = Vec::new();
        entry.encode(&mut definition);
        Arc::new(ViewStore::new(
            &self.dir,
            entry.view_id,
            &entry.name,
            entry.created_at_commit_ts,
            definition,
            layout,
        ))
    }

    /// Runs last in `open`, on a database nobody else can see yet.
    pub(super) fn recover_views(&self) -> Result<()> {
        let mut entries = self.catalog.read().unwrap().views_catalog.clone();
        let slots = self.cdc.list_slots();
        for slot in &slots {
            if let Some(id) = slot.view_id()
                && !entries.iter().any(|e| e.view_id == id)
            {
                return Err(Error::CdcCorrupt {
                    path: self.cdc.cdc_dir().join("manifest.current"),
                    offset: 0,
                    reason: format!("missing registered view for slot {}", slot.name),
                });
            }
        }
        if entries.is_empty() {
            sweep_dropped_views(&self.dir, &HashSet::new())?;
            return Ok(());
        }
        // A view can only name views that existed before it, so IDs order the dependencies.
        entries.sort_by_key(|e| e.view_id);
        let head = self.committed_ts();
        self.check_view_entries(&entries, head)?;

        let mut views = Vec::with_capacity(entries.len());
        let mut stale = Vec::new();
        for entry in &entries {
            // The rights to the views before it are loaded, because it can depend on them.
            if self.is_stale_view(entry, &stale) {
                stale.push(entry.view_id);
                continue;
            }
            let planned = self.replan_view(entry, head)?;
            self.load_rights_to(entry.view_id);
            if let Some(floor) = self.catalog.read().unwrap().event_time.get(&entry.view_id)
                && (floor.cut > head || planned.view.event_sources(floor.micros)? != floor.sources)
            {
                return Err(Error::InvalidSchema(
                    "event-time cut or source binding mismatch".into(),
                ));
            }
            views.push(planned);
        }
        // Before anything of these views is checked, because nobody will read them.
        self.drop_stale_views(&stale)?;
        entries.retain(|entry| !stale.contains(&entry.view_id));
        let slots = self.cdc.list_slots();
        // Resolve all referenced epochs before deleting any private files or
        // allowing a reseed to replace the only replay baseline.
        for (v, entry) in views.iter().zip(&entries) {
            let mut definition = Vec::new();
            entry.encode(&mut definition);
            for slot in slots.iter().filter(|s| s.view_id() == Some(entry.view_id)) {
                if slot.definition != definition
                    || slot.schemas != [super::view_replication::output_binding(&v.view)]
                {
                    return Err(Error::CdcCorrupt {
                        path: self.cdc.cdc_dir().join("manifest.current"),
                        offset: 0,
                        reason: format!("view binding mismatch for slot {}", slot.name),
                    });
                }
                crate::stack::preparing(&self.memory_mgr, || {
                    crate::cdc::subscription::Predicates::compile(slot)
                })?;
                if slot.expired_at.is_some() {
                    continue;
                }
                let epoch = match v.view.epoch() {
                    Some(e) => e,
                    None => self.prepare_epoch(&v.view, slot, true)?,
                };
                epoch.validate(slot, v.cut(), head)?;
                v.view.set_epoch(Some(epoch));
            }
        }
        self.choose_reseeds(&mut views, head);
        for v in &views {
            if let Some(epoch) = v.view.epoch() {
                // A seed at `head` needs no history if the output already got there.
                let behind = epoch.durable() < head;
                if behind && matches!(v.reseed, Some(Reseed::UnprojectedWal)) {
                    return Err(Error::CdcRepairRequired {
                        at_commit_ts: v.cut().unwrap_or(0) + 1,
                        reason: "cannot replay view while WAL projection is incomplete".into(),
                    });
                }
                if v.reseed.is_some() && behind {
                    epoch.expire(head)?;
                    v.view.set_epoch(None);
                }
            }
        }
        sweep_dropped_views(&self.dir, &entries.iter().map(|e| e.view_id).collect())?;
        for v in &views {
            let epoch = v.view.epoch();
            crate::cdc::view_log::sweep_epochs(
                &v.store.dir().join("cdc"),
                epoch.as_ref().map(|e| e.id()),
            )?;
            if let Some(epoch) = epoch {
                epoch.clean_tail()?;
                epoch.collect()?;
            }
        }
        for v in views.iter().filter(|v| v.reseed.is_none()) {
            self.restore_view(v)?;
        }
        self.replay_sync_views(&views, &entries, head)?;
        for v in &views {
            match v.cut() {
                Some(cut) if v.reseed.is_none() => {
                    v.view.finish_seeding(if v.is_sync() { head } else { cut });
                }
                _ => self.reseed_view(v, head)?,
            }
            v.store.sweep()?;
        }
        // Replay and any reseed first need the complete historical inputs.
        let floors = self.catalog.read().unwrap().event_time.clone();
        for v in &views {
            if let Some(f) = floors.get(&v.view.view_id()) {
                v.view.request_reclaim(f.micros, f.cut);
                let _ = v.view.try_reclaim();
            }
        }
        self.start_recovered_views(&views, head)
    }

    fn check_view_entries(&self, entries: &[ViewCatalogEntry], head: u64) -> Result<()> {
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        for entry in entries {
            if !names.insert(entry.name.as_str()) || ids.contains(&entry.view_id) {
                return Err(unusable(entry, "its name or ID is used twice"));
            }
            if self.table_exists(&entry.name) {
                return Err(unusable(entry, "a table has the same name"));
            }
            if entry.created_at_commit_ts > head {
                return Err(unusable(
                    entry,
                    format!(
                        "it was created at commit_ts {}, after the last commit {head}",
                        entry.created_at_commit_ts
                    ),
                ));
            }
            // Also rules out cycles.
            if let Some(source) = entry.source_view_ids.iter().find(|id| !ids.contains(*id)) {
                return Err(unusable(
                    entry,
                    format!("it reads view ID {}, which does not precede it", source.0),
                ));
            }
            for table in &entry.source_table_ids {
                self.table_schema(*table)
                    .map_err(|err| unusable(entry, err))?;
            }
            ids.insert(entry.view_id);
        }
        Ok(())
    }

    /// Plan one view, register it without state and read its manifest.
    fn replan_view(&self, entry: &ViewCatalogEntry, head: u64) -> Result<RecoveringView> {
        let creator = self.relation_creator(RelationId::View(entry.view_id));
        let planned = self
            .plan_saved_view(entry, creator)
            .map_err(|err| match err {
                // Not a statement about the definition.
                Error::Io(_) | Error::MemoryLimitExceeded { .. } => err,
                err => unusable(entry, err),
            })?;
        if planned.circuit.source_table_ids() != entry.source_table_ids {
            return Err(unusable(
                entry,
                "its circuit reads other tables than the catalog lists",
            ));
        }
        let store = self.view_store(entry, planned.layout);
        let view = Arc::new(MaterializedView::new(
            entry.view_id,
            entry.name.clone(),
            entry.sql_definition.clone(),
            entry.refresh_mode,
            entry.source_view_ids.clone(),
            entry.table_bindings.clone(),
            entry.function_ids.clone(),
            Arc::new(planned.graph),
            planned.circuit,
            Arc::clone(&self.memory_mgr),
            None,
            self.config.exec.target_batch_size,
            ViewUsage::new(
                Arc::clone(self.views.usage_clock()),
                self.catalog
                    .read()
                    .unwrap()
                    .view_ttl
                    .get(&entry.view_id)
                    .copied(),
            ),
        ));
        view.attach_store(Arc::clone(&store));
        // Downstream definitions are planned against the registry.
        self.views.register(Arc::clone(&view))?;
        let manifest = store.load()?;
        if let Some(m) = &manifest
            && m.checkpoint_ts > head
        {
            return Err(Error::ViewCheckpointCorrupt {
                view: entry.name.clone(),
                path: store.dir().to_path_buf(),
                reason: format!(
                    "the checkpoint covers commit_ts {}, after the last recovered commit {head}",
                    m.checkpoint_ts
                ),
            });
        }
        Ok(RecoveringView {
            view,
            store,
            manifest,
            reseed: None,
        })
    }

    /// Decide which views cannot go from their checkpoint to `head` through the log.
    fn choose_reseeds(&self, views: &mut [RecoveringView], head: u64) {
        let unprojected = self.cdc.requires_wal_repair();
        // Cuts of the `Sync` views decided so far. Upstream comes first.
        let mut cuts: HashMap<ViewId, Option<u64>> = HashMap::new();
        for v in views {
            let transitive_tables = self.views.transitive_source_table_ids(v.view.view_id());
            let is_constant = transitive_tables.is_empty();
            v.reseed = match v.cut() {
                None => Some(Reseed::NoCheckpoint),
                Some(cut) if cut == head => None,
                Some(_) if !is_constant && unprojected => Some(Reseed::UnprojectedWal),
                Some(cut)
                    if !is_constant
                        && (self
                            .cdc
                            .history_available_from_tables(&transitive_tables, head)
                            > cut + 1
                            || self.cdc.observed_frontier().resolve(cut).1.is_some()) =>
                {
                    Some(Reseed::MissingHistory)
                }
                // The upstream output between the two cuts is in neither checkpoint.
                Some(cut)
                    if v.is_sync()
                        && v.view
                            .source_view_ids()
                            .iter()
                            .any(|id| cuts[id].is_none_or(|upstream| upstream > cut)) =>
                {
                    Some(Reseed::Upstream)
                }
                Some(_) => None,
            };
            cuts.insert(v.view.view_id(), v.cut().filter(|_| v.reseed.is_none()));
        }
    }

    fn restore_view(&self, v: &RecoveringView) -> Result<()> {
        let manifest = v.manifest.as_ref().expect("restored from a manifest");
        let slots: Vec<_> = v
            .view
            .with_private_circuit(|c| Ok(c.slots().into_iter().map(|(id, _)| id).collect()))?;
        let runs = v.store.open_runs(
            manifest,
            &slots,
            &self.memory_mgr,
            self.spill_mgr.fd_pool(),
            &self.directory_lock,
        )?;
        let readers = runs
            .iter()
            .map(|(&id, run)| (id, Arc::downgrade(run)))
            .collect();
        v.view
            .with_private_circuit(|c| c.restore_slots(runs))
            .map_err(|err| restore_error(v.view.name(), err))?;
        v.store.adopt(manifest, Some(&readers));
        let tables = self.views.transitive_source_table_ids(v.view.view_id());
        self.cdc
            .pin_view_checkpoint(v.view.view_id(), manifest.checkpoint_ts, &tables);
        self.view_recovery.lock().unwrap().restored += 1;
        Ok(())
    }

    /// Apply the log to the restored `Sync` views, one commit at a time, each commit to every
    /// view it reaches before the next. Nothing is published, so an error discards the work.
    fn replay_sync_views(
        &self,
        views: &[RecoveringView],
        entries: &[ViewCatalogEntry],
        head: u64,
    ) -> Result<()> {
        let mut behind: Vec<_> = views
            .iter()
            .zip(entries)
            .filter(|(v, _)| v.is_sync() && v.reseed.is_none())
            .filter_map(|(v, entry)| {
                Some(ReplayView {
                    view: &v.view,
                    cut: v.cut()?,
                    bindings: &entry.table_bindings,
                    circuit: None,
                    output: v
                        .view
                        .epoch()
                        .map(|epoch| (epoch, Backlog::new(&self.memory_mgr))),
                })
            })
            .collect();
        let Some(from) = behind.iter().map(|v| v.cut + 1).min() else {
            return Ok(());
        };
        if from > head {
            return Ok(());
        }
        let mut tables: Vec<TableId> = behind
            .iter()
            .flat_map(|v| v.view.source_table_ids().iter().copied())
            .collect();
        tables.sort_unstable();
        tables.dedup();
        let mut reader = CdcReader::new(
            Arc::clone(&self.cdc),
            from,
            Some("view recovery".into()),
            Some(tables),
        )?;
        let mut stats = *self.view_recovery.lock().unwrap();
        replay_through(
            &mut reader,
            &self.memory_mgr,
            head,
            &mut behind,
            &mut stats,
            || false,
        )?;
        self.view_checkpoints.note_replayed(stats.replayed_bytes);
        *self.view_recovery.lock().unwrap() = stats;
        Ok(())
    }

    /// Compute a view from its base tables and upstream views at `head`.
    fn reseed_view(&self, v: &RecoveringView, head: u64) -> Result<()> {
        {
            let mut stats = self.view_recovery.lock().unwrap();
            match v.reseed.expect("chosen for reseeding") {
                Reseed::NoCheckpoint => stats.reseeded_no_checkpoint += 1,
                Reseed::MissingHistory => stats.reseeded_missing_history += 1,
                Reseed::UnprojectedWal => stats.reseeded_unprojected_wal += 1,
                Reseed::Upstream => stats.reseeded_upstream += 1,
            }
        }
        let graph = Arc::clone(v.view.optimized_graph());
        v.view
            .with_private_circuit(|c| self.seed_view_circuit_locked(c, &graph, true))?;
        v.view.finish_seeding(head);
        // The old checkpoint stays current until a new one replaces it. After another crash it
        // is judged again, and may be usable then.
        if let Some(manifest) = &v.manifest {
            v.store.adopt(manifest, None);
        }
        let tables = self.views.transitive_source_table_ids(v.view.view_id());
        self.cdc
            .pin_view_checkpoint(v.view.view_id(), v.cut().unwrap_or(head), &tables);
        Ok(())
    }

    fn start_recovered_views(&self, views: &[RecoveringView], head: u64) -> Result<()> {
        for v in views {
            if let Some(epoch) = v.view.epoch() {
                if v.is_sync() {
                    epoch.append(&[], head)?;
                }
                if epoch.stopped() {
                    v.view.set_epoch(None);
                } else {
                    self.start_output(&v.view, &epoch)?;
                }
            }
        }
        for v in views.iter().filter(|v| !v.is_sync()) {
            let position = v.view.applied_commit_ts();
            let tables = self.views.transitive_source_table_ids(v.view.view_id());
            self.cdc
                .update_view_watermark(v.view.view_id(), position, &tables);
            let reader = CdcReader::new(
                Arc::clone(&self.cdc),
                position + 1,
                Some(format!("view:{}", v.view.name())),
                Some(v.view.source_table_ids().to_vec()),
            )?;
            park_async_view_worker(
                Arc::clone(&v.view),
                Arc::clone(&self.cdc),
                reader,
                Arc::clone(self.views.async_gate()),
                Arc::clone(&self.spill_mgr),
                Arc::clone(&self.commit_ddl_gate),
            )?
            .start();
        }
        debug_assert!(
            views
                .iter()
                .all(|v| !v.is_sync() || v.view.applied_commit_ts() == head)
        );
        self.view_checkpoints.ensure_running()?;
        let reseeded: Vec<_> = views
            .iter()
            .filter(|v| v.reseed.is_some())
            .map(|v| Arc::clone(&v.view))
            .collect();
        if !reseeded.is_empty() {
            // The views are correct without this. It only spares the next open the same work,
            // so a failure is recorded and left to the maintenance thread.
            let pass = self.view_checkpoints.lock_pass();
            let saved = self.view_checkpoints.checkpoint_views(&pass, &reseeded);
            drop(pass);
            if let Err(err) = saved {
                self.view_checkpoints.note_background_error(&err);
                self.view_checkpoints.poke();
            }
        }
        Ok(())
    }
}
