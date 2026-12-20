//! Bringing the catalog's materialized views back before the database is handed out.
//!
//! The catalog says which views exist. Each is planned again from its stored text, its saved
//! state is restored at the checkpoint cut `C`, and the CDC log supplies the changes of
//! `(C, H]`, where `H` is the last recovered commit. `Sync` views are replayed here, commit by
//! commit. `Async` views start their worker after `C`. Only a view without a usable checkpoint,
//! or whose history is gone, is computed from its base tables again.

use super::view_replication::Backlog;
use super::*;
use crate::cdc::view_log::Output;
use crate::dbsp::checkpoint::{ViewManifest, ViewStore, sweep_dropped_views};
use crate::page::meta::ViewTableBinding;
use crate::sql::binder::{SavedCatalog, bind_view_definition};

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

impl Database {
    /// Plan the view `entry` describes exactly as a reopen will: from the stored text, against
    /// the columns its tables had then.
    pub(super) fn plan_saved_view(&self, entry: &ViewCatalogEntry) -> Result<PlannedView> {
        let plan = crate::stack::preparing(&self.memory_mgr, || {
            let mut query =
                bind_view_definition(&SavedCatalog::new(self, entry), &entry.sql_definition)?;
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
            BoundViewPlan::bind(self, &query, entry.refresh_mode)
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
        {
            return Err(Error::InvalidSchema(
                "the definition reads other tables or views than the catalog lists".into(),
            ));
        }
        let graph = match entry.refresh_mode {
            ViewRefreshMode::Async => self.inline_async_view_scans(plan.graph)?,
            ViewRefreshMode::Sync => plan.graph,
        };
        let meta = compute_meta(&graph, &CatalogStats(self))?;
        validate_dbsp_plan(&graph, &meta, self, entry.refresh_mode)?;
        let circuit = self.lower_view_circuit(&graph, &meta, entry.refresh_mode, &plan.tables)?;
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
        tables: &BTreeMap<TableId, u32>,
        views: &BTreeMap<ViewId, u64>,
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
            table_bindings: tables
                .iter()
                .map(|(&table_id, &schema_version)| {
                    Ok(ViewTableBinding {
                        table_id,
                        schema_version,
                        visible_columns: self.table_schema(table_id)?.columns.len() as u32,
                    })
                })
                .collect::<Result<_>>()?,
        })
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
        let head = self.latest_commit_ts();
        self.check_view_entries(&entries, head)?;

        let mut views = Vec::with_capacity(entries.len());
        for entry in &entries {
            views.push(self.replan_view(entry, head)?);
        }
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
        let planned = self.plan_saved_view(entry).map_err(|err| match err {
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
            Arc::new(planned.graph),
            planned.circuit,
            Arc::clone(&self.memory_mgr),
            self.config.exec.target_batch_size,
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
            .with_private_circuit(|c| c.slots().into_iter().map(|(id, _)| id).collect());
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
            .map_err(|err| match err {
                Error::SpillCorrupt { path, reason } => Error::ViewCheckpointCorrupt {
                    view: v.view.name().to_string(),
                    path,
                    reason,
                },
                err => err,
            })?;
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
        let behind: Vec<(&Arc<MaterializedView>, u64, &ViewCatalogEntry)> = views
            .iter()
            .zip(entries)
            .filter(|(v, _)| v.is_sync() && v.reseed.is_none())
            .filter_map(|(v, entry)| Some((&v.view, v.cut()?, entry)))
            .collect();
        let Some(from) = behind.iter().map(|&(_, cut, _)| cut + 1).min() else {
            return Ok(());
        };
        if from > head {
            return Ok(());
        }
        let mut tables: Vec<TableId> = behind
            .iter()
            .flat_map(|(v, ..)| v.source_table_ids().iter().copied())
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
        let mut backlogs: HashMap<ViewId, Backlog> = HashMap::new();
        loop {
            let frame = match reader.next_batch_through(&self.memory_mgr, head)? {
                AdmittedReadOutcome::Batch(frame) => frame,
                AdmittedReadOutcome::Empty => break,
                AdmittedReadOutcome::TemporaryPressure {
                    needed,
                    observed_used,
                } => {
                    return Err(Error::MemoryLimitExceeded {
                        requested: observed_used.saturating_add(needed),
                        limit: self.memory_mgr.limit_bytes(),
                    });
                }
                AdmittedReadOutcome::PermanentlyOversized { needed, limit } => {
                    return Err(Error::MemoryLimitExceeded {
                        requested: needed,
                        limit,
                    });
                }
            };
            let ts = frame.batch.commit_ts;
            let txn = frame.batch.txn_id;
            stats.replayed_frames += 1;
            stats.replayed_bytes += reader.last_frame_bytes();
            let versions: HashMap<TableId, u32> = frame
                .batch
                .entries
                .iter()
                .filter_map(|e| match e {
                    CdcEntry::ZSetDelta {
                        table_id,
                        schema_version,
                        ..
                    } => Some((*table_id, *schema_version)),
                    _ => None,
                })
                .collect();
            let (deltas, charge) = build_burst_table_deltas(vec![frame], None, &self.memory_mgr)?;
            let mut outputs: HashMap<ViewId, SpineSnapshot> = HashMap::new();
            for &(view, cut, entry) in &behind {
                let reached = view
                    .source_table_ids()
                    .iter()
                    .any(|t| deltas.contains_key(t))
                    || view
                        .source_view_ids()
                        .iter()
                        .any(|u| outputs.contains_key(u));
                if ts <= cut || !reached {
                    continue;
                }
                // Columns are only ever added, so a later version still has the ones bound.
                if let Some(b) = entry.table_bindings.iter().find(|b| {
                    versions
                        .get(&b.table_id)
                        .is_some_and(|v| *v < b.schema_version)
                }) {
                    return Err(unusable(
                        entry,
                        format!(
                            "the CDC frame of commit_ts {ts} has an older schema of table ID {} \
                             than the view was created with",
                            b.table_id.0
                        ),
                    ));
                }
                let output = view.with_private_circuit(|c| {
                    let step = c.prepare_step(&deltas, &outputs)?;
                    Ok::<_, Error>(c.apply_prepared(step).0)
                })?;
                stats.replay_steps += 1;
                if !output.is_physically_empty() {
                    if let Some(epoch) = view.epoch() {
                        let delta = output.clone();
                        backlogs
                            .entry(view.view_id())
                            .or_default()
                            .push(&epoch, Output { ts, txn, delta })?;
                    }
                    outputs.insert(view.view_id(), output);
                }
            }
            drop(deltas);
            drop(charge);
        }
        for &(view, ..) in &behind {
            if let Some(epoch) = view.epoch() {
                backlogs
                    .remove(&view.view_id())
                    .unwrap_or_default()
                    .flush(&epoch, head)?;
            }
        }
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
        v.view
            .with_private_circuit(|c| self.seed_view_circuit_locked(c, true))?;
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
