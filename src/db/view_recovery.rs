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
use crate::dbsp::checkpoint::{
    Saved, ViewManifest, ViewStore, peek_view_checkpoint_ts, sweep_dropped_views,
};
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
    /// Views computed again because another build of fdb saved them with another circuit.
    pub reseeded_other_layout: u64,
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
    OtherLayout,
    MissingHistory,
    UnprojectedWal,
    TooFewRows,
    Upstream,
}

/// A view planned from its catalog entry.
pub(super) struct PlannedView {
    pub graph: PlanGraph,
    pub circuit: DbspCircuit,
    pub layout: Vec<u8>,
}

struct RecoveringView {
    entry: ViewCatalogEntry,
    view: Arc<MaterializedView>,
    store: Arc<ViewStore>,
    manifest: Option<ViewManifest>,
    /// There is a manifest, but of another circuit.
    other_layout: bool,
    reseed: Option<Reseed>,
}

/// Errors that belong to native UDF execution/availability during view recovery (NU-27).
/// Catalog, schema, checkpoint, WAL, CDC, memory, and I/O errors remain fatal on open.
pub(super) fn is_udf_recovery_error(err: &Error) -> bool {
    matches!(
        err,
        Error::UdfFailed { .. } | Error::UdfUnavailable { .. } | Error::InvalidFunction { .. }
    )
}

#[cfg(test)]
type BlockedPersistHook = Box<dyn FnMut(&'static str) -> Result<()>>;

#[cfg(test)]
thread_local! {
    static BLOCKED_PERSIST_HOOK: std::cell::RefCell<Option<BlockedPersistHook>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) struct BlockedPersistHookGuard;

#[cfg(test)]
impl Drop for BlockedPersistHookGuard {
    fn drop(&mut self) {
        BLOCKED_PERSIST_HOOK.set(None);
    }
}

#[cfg(test)]
pub(crate) fn install_blocked_persist_hook(
    hook: impl FnMut(&'static str) -> Result<()> + 'static,
) -> BlockedPersistHookGuard {
    BLOCKED_PERSIST_HOOK.set(Some(Box::new(hook)));
    BlockedPersistHookGuard
}

#[cfg(test)]
fn run_blocked_persist_hook(stage: &'static str) -> Result<()> {
    BLOCKED_PERSIST_HOOK.with_borrow_mut(|slot| {
        if let Some(hook) = slot.as_mut() {
            hook(stage)
        } else {
            Ok(())
        }
    })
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
    replay_through_with_isolation(
        reader,
        memory,
        through,
        views,
        stats,
        stopped,
        None,
        &mut HashSet::new(),
    )
}

#[allow(clippy::too_many_arguments)]
fn replay_through_with_isolation<E: std::ops::Deref<Target = Epoch>>(
    reader: &mut CdcReader,
    memory: &Arc<MemoryManager>,
    through: u64,
    views: &mut [ReplayView<'_, E>],
    stats: &mut ViewRecoveryStats,
    stopped: impl Fn() -> bool,
    mut isolated_udf_failures: Option<&mut BTreeMap<ViewId, String>>,
    too_few: &mut HashSet<ViewId>,
) -> std::result::Result<(), ReplayError> {
    let mut failed_ids: HashSet<ViewId> = HashSet::new();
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
            if failed_ids.contains(&view.view_id()) {
                continue;
            }
            if view
                .source_view_ids()
                .iter()
                .any(|u| failed_ids.contains(u))
            {
                // Exclude descendants of a view that failed at or before this frame before
                // stepping them so no partial/stale delta propagates (N8c.2).
                failed_ids.insert(view.view_id());
                continue;
            }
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
                let _udf_ctx = crate::udf::with_view_call_context(
                    crate::udf::CallOptions {
                        last_use: false,
                        deadline: None,
                        retry_on_worker_fault: true,
                    },
                    None,
                );
                let prepared = c.prepare_step(&deltas, &outputs)?;
                Ok::<_, Error>(c.apply_prepared(prepared).0)
            };
            let delta = match replay.circuit.as_deref_mut() {
                Some(circuit) => step(circuit),
                None => view.with_private_circuit(step),
            };
            let delta = match delta {
                Ok(delta) => delta,
                Err(Error::TopKNeedsRows) if isolated_udf_failures.is_some() => {
                    too_few.insert(view.view_id());
                    failed_ids.insert(view.view_id());
                    continue;
                }
                Err(err) if isolated_udf_failures.is_some() && is_udf_recovery_error(&err) => {
                    failed_ids.insert(view.view_id());
                    if let Some(map) = isolated_udf_failures.as_deref_mut() {
                        map.entry(view.view_id()).or_insert_with(|| err.to_string());
                    }
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            stats.replay_steps += 1;
            if !delta.is_physically_empty() {
                outputs.insert(view.view_id(), delta);
            }
        }
        stats.replayed_frames += 1;
        stats.replayed_bytes += reader.last_frame_bytes();
        for replay in &mut *views {
            if failed_ids.contains(&replay.view.view_id()) {
                continue;
            }
            if let Some((epoch, backlog)) = &mut replay.output
                && let Some(delta) = outputs.remove(&replay.view.view_id())
            {
                backlog.push(epoch, Output { ts, txn, delta })?;
            }
        }
    }
    for replay in views {
        if failed_ids.contains(&replay.view.view_id()) {
            continue;
        }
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

    /// Return `Error::ViewBlocked` if `name` is a stored materialized view blocked on this open.
    pub(crate) fn blocked_view_error(&self, name: &str) -> Option<Error> {
        let cat = self.catalog.read().unwrap();
        let id = cat.blocked_runtime.by_name.get(name)?;
        let info = cat.blocked_runtime.by_id.get(id)?;
        Some(Error::ViewBlocked {
            view: info.name.clone(),
            reason: info.reason.clone(),
        })
    }

    pub(crate) fn blocked_view_error_by_id(&self, id: ViewId) -> Option<Error> {
        let cat = self.catalog.read().unwrap();
        let info = cat.blocked_runtime.by_id.get(&id)?;
        Some(Error::ViewBlocked {
            view: info.name.clone(),
            reason: info.reason.clone(),
        })
    }

    pub(crate) fn blocked_view_id(&self, name: &str) -> Option<ViewId> {
        self.catalog
            .read()
            .unwrap()
            .blocked_runtime
            .by_name
            .get(name)
            .copied()
    }

    pub(crate) fn is_blocked_view_name(&self, name: &str) -> bool {
        self.catalog
            .read()
            .unwrap()
            .blocked_runtime
            .by_name
            .contains_key(name)
    }

    /// Return `Error::ViewBlocked` if any base table in `tables` is referenced (directly or
    /// transitively) by a blocked materialized view.
    pub(crate) fn blocked_view_for_tables(
        &self,
        tables: impl IntoIterator<Item = TableId>,
    ) -> Option<Error> {
        let cat = self.catalog.read().unwrap();
        if cat.blocked_runtime.by_table.is_empty() {
            return None;
        }
        let mut found: Option<(TableId, &str, &str)> = None;
        for tid in tables {
            if let Some((view, reason)) = cat.blocked_runtime.by_table.get(&tid)
                && found.is_none_or(|(prev, _, _)| tid < prev)
            {
                found = Some((tid, view.as_str(), reason.as_str()));
            }
        }
        found.map(|(_, view, reason)| Error::ViewBlocked {
            view: view.to_string(),
            reason: reason.to_string(),
        })
    }

    /// Persist newly discovered durable blocked-view flags via the catalog WAL path. Because each
    /// stored view reserves its 1-byte status slot at creation, this never grows the catalog page.
    fn persist_blocked_views(&self, newly_blocked: &BTreeMap<ViewId, String>) -> Result<()> {
        if newly_blocked.is_empty() {
            return Ok(());
        }
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let mut next_blocked = self.catalog.read().unwrap().blocked_views.clone();
        let before_len = next_blocked.len();
        for &id in newly_blocked.keys() {
            next_blocked.insert(id);
        }
        if next_blocked.len() == before_len {
            return Ok(());
        }
        let image = self.view_dropper.writer.page(&CatalogChange {
            blocked_views: Some(&next_blocked),
            ..CatalogChange::default()
        })?;
        #[cfg(test)]
        run_blocked_persist_hook("before_log")?;
        let lsn = self.view_dropper.writer.log(&image)?;
        {
            let mut cat = self.catalog.write().unwrap();
            cat.blocked_views = next_blocked;
            for (&id, reason) in newly_blocked {
                cat.blocked_reasons.insert(id, (reason.clone(), true));
            }
            cat.blocked_runtime = BlockedViews::rebuild(&cat.views_catalog, &cat.blocked_reasons);
        }
        self.install_logged_catalog_image(image, lsn)?;
        self.wal.sync_up_to(lsn)?;
        #[cfg(test)]
        run_blocked_persist_hook("after_sync")?;
        Ok(())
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

        let persisted_blocked = self.catalog.read().unwrap().blocked_views.clone();
        let mut block_reasons: BTreeMap<ViewId, (String, bool)> = persisted_blocked
            .iter()
            .map(|&id| (id, ("previous recovery failure".to_string(), true)))
            .collect();
        let mut blocked_ids: HashSet<ViewId> = persisted_blocked.into_iter().collect();
        let mut new_durable_blocks: BTreeMap<ViewId, String> = BTreeMap::new();
        let fn_snapshot = self.function_snapshot();
        let udf_enabled = self.udf_runtime().is_enabled();

        let mut views = Vec::with_capacity(entries.len());
        let mut stale = Vec::new();
        for entry in &entries {
            // Run UP-21 stale-view checks BEFORE UDF availability checks (N8a.1): a creator's
            // lost right drops the view rather than blocking it, even after a crash. Dependents of
            // non-stale blocked views are NOT falsely dropped because their upstream is unloaded.
            if self.is_stale_view(entry, &stale, &blocked_ids) {
                stale.push(entry.view_id);
                blocked_ids.remove(&entry.view_id);
                block_reasons.remove(&entry.view_id);
                continue;
            }
            if blocked_ids.contains(&entry.view_id)
                || entry
                    .source_view_ids
                    .iter()
                    .any(|id| blocked_ids.contains(id))
            {
                blocked_ids.insert(entry.view_id);
                continue;
            }
            if !entry.function_ids.is_empty() {
                if !udf_enabled {
                    // Disabled UDFs (NU-27/NU-28): temporarily block from stored bindings alone
                    // without launching workers or persisting a durable failure flag.
                    blocked_ids.insert(entry.view_id);
                    block_reasons.insert(
                        entry.view_id,
                        ("native functions are disabled for this open".into(), false),
                    );
                    continue;
                }
                if let Some(missing_id) = entry
                    .function_ids
                    .iter()
                    .copied()
                    .find(|fid| fn_snapshot.get_by_id(*fid).is_none())
                {
                    let reason = format!("missing native function ID {}", missing_id.0);
                    blocked_ids.insert(entry.view_id);
                    block_reasons.insert(entry.view_id, (reason.clone(), true));
                    new_durable_blocks.insert(entry.view_id, reason);
                    continue;
                }
            }
            let planned = match self.replan_view(entry, head) {
                Ok(planned) => planned,
                Err(err) if is_udf_recovery_error(&err) => {
                    let reason = err.to_string();
                    blocked_ids.insert(entry.view_id);
                    block_reasons.insert(entry.view_id, (reason.clone(), true));
                    new_durable_blocks.insert(entry.view_id, reason);
                    continue;
                }
                Err(err) => return Err(err),
            };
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
        // Validate slot bindings for blocked views against their persisted catalog entries so
        // corrupt slot manifests remain fatal without starting epochs or workers for them.
        for entry in entries.iter().filter(|e| blocked_ids.contains(&e.view_id)) {
            let mut definition = Vec::new();
            entry.encode(&mut definition);
            for slot in slots.iter().filter(|s| s.view_id() == Some(entry.view_id)) {
                if slot.definition != definition {
                    return Err(Error::CdcCorrupt {
                        path: self.cdc.cdc_dir().join("manifest.current"),
                        offset: 0,
                        reason: format!("view binding mismatch for slot {}", slot.name),
                    });
                }
            }
        }
        // Resolve all referenced epochs for healthy views before deleting any private files or
        // allowing a reseed to replace the only replay baseline.
        for v in &views {
            let entry = &v.entry;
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
        // Keep checkpoint directories of BOTH healthy and blocked views (N8c.4).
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
        let replay_failures = self.replay_sync_views(&mut views, head)?;
        if !replay_failures.is_empty() {
            self.exclude_failed_recovering_views(
                &mut views,
                &replay_failures,
                &mut blocked_ids,
                &mut block_reasons,
                &mut new_durable_blocks,
            );
        }

        let mut reseed_failed: HashSet<ViewId> = HashSet::new();
        let mut reseed_failures: BTreeMap<ViewId, String> = BTreeMap::new();
        for v in &views {
            let vid = v.view.view_id();
            if v.view
                .source_view_ids()
                .iter()
                .any(|u| reseed_failed.contains(u))
            {
                reseed_failed.insert(vid);
                continue;
            }
            match v.cut() {
                Some(cut) if v.reseed.is_none() => {
                    v.view.finish_seeding(if v.is_sync() { head } else { cut });
                    v.store.sweep()?;
                }
                _ => match self.reseed_view(v, head) {
                    Ok(()) => v.store.sweep()?,
                    Err(err) if is_udf_recovery_error(&err) => {
                        reseed_failed.insert(vid);
                        reseed_failures.insert(vid, err.to_string());
                    }
                    Err(err) => return Err(err),
                },
            }
        }
        if !reseed_failures.is_empty() {
            self.exclude_failed_recovering_views(
                &mut views,
                &reseed_failures,
                &mut blocked_ids,
                &mut block_reasons,
                &mut new_durable_blocks,
            );
        }

        // Persist any newly discovered durable blocks before publishing runtime state or starting
        // healthy views (N8c.3). Temporary disabled blocks are NEVER persisted.
        if !new_durable_blocks.is_empty() {
            self.persist_blocked_views(&new_durable_blocks)?;
        }
        {
            let mut cat = self.catalog.write().unwrap();
            cat.blocked_reasons = block_reasons;
            cat.blocked_runtime = BlockedViews::rebuild(&cat.views_catalog, &cat.blocked_reasons);
        }
        // Pin base CDC history for every blocked view at its saved checkpoint cut (or creation cut)
        // so temporarily disabled views can catch up on a later enabled open and blocked views
        // neither lose history nor silently advance output watermarks (N8c.4).
        if !blocked_ids.is_empty() {
            let transitive_tables = transitive_tables_from_entries(&entries);
            for entry in entries.iter().filter(|e| blocked_ids.contains(&e.view_id)) {
                let pin_ts = peek_view_checkpoint_ts(&self.dir, entry.view_id)
                    .unwrap_or(entry.created_at_commit_ts);
                let tables = transitive_tables
                    .get(&entry.view_id)
                    .cloned()
                    .unwrap_or_default();
                self.cdc.pin_view_checkpoint(entry.view_id, pin_ts, &tables);
            }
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

    /// Remove views that failed UDF replay/reseed (and all their downstream dependents) from the
    /// live registry and `views`, shut down any attached output epochs without advancing cuts,
    /// and record root failures for durable persistence.
    fn exclude_failed_recovering_views(
        &self,
        views: &mut Vec<RecoveringView>,
        root_failures: &BTreeMap<ViewId, String>,
        blocked_ids: &mut HashSet<ViewId>,
        block_reasons: &mut BTreeMap<ViewId, (String, bool)>,
        new_durable_blocks: &mut BTreeMap<ViewId, String>,
    ) {
        let mut to_remove: HashSet<ViewId> = root_failures.keys().copied().collect();
        for v in views.iter() {
            let vid = v.view.view_id();
            if v.view
                .source_view_ids()
                .iter()
                .any(|u| to_remove.contains(u))
            {
                to_remove.insert(vid);
            }
        }
        // Unregister dependents before their upstreams so `ViewRegistry::drop_view` succeeds.
        for v in views.iter().rev() {
            let vid = v.view.view_id();
            if !to_remove.contains(&vid) {
                continue;
            }
            if let Some(epoch) = v.view.epoch() {
                epoch.shutdown();
                v.view.set_epoch(None);
            }
            let _ = self.views.drop_view(v.view.name());
            blocked_ids.insert(vid);
        }
        for (&vid, reason) in root_failures {
            block_reasons.insert(vid, (reason.clone(), true));
            new_durable_blocks.insert(vid, reason.clone());
        }
        views.retain(|v| !to_remove.contains(&v.view.view_id()));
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
                // Not a statement about the definition, and preserve typed UDF recovery errors
                // before `unusable()` wrapping (N8c.1).
                Error::Io(_)
                | Error::MemoryLimitExceeded { .. }
                | Error::UdfFailed { .. }
                | Error::UdfUnavailable { .. }
                | Error::InvalidFunction { .. } => err,
                err => unusable(entry, err),
            })?;
        // A later version may need fewer tables, since it removes a join that changes nothing. The layout of
        // the saved state differs then, so the view is computed again.
        if !(planned.circuit.source_table_ids().iter()).all(|t| entry.source_table_ids.contains(t))
        {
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
        let saved = store.load()?;
        let other_layout = matches!(saved, Saved::OtherLayout);
        let manifest = match saved {
            Saved::State(manifest) => Some(manifest),
            Saved::Nothing | Saved::OtherLayout => None,
        };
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
            entry: entry.clone(),
            view,
            store,
            manifest,
            other_layout,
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
                None if v.other_layout => Some(Reseed::OtherLayout),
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
            .with_private_circuit(|c| c.restore_prefixes(runs, &manifest.partial))
            .map_err(|err| restore_error(v.view.name(), err))?;
        v.store.adopt(manifest, Some(&readers));
        let tables = self.views.transitive_source_table_ids(v.view.view_id());
        self.cdc
            .pin_view_checkpoint(v.view.view_id(), manifest.checkpoint_ts, &tables);
        self.view_recovery.lock().unwrap().restored += 1;
        Ok(())
    }

    /// Apply the log to the restored `Sync` views, one commit at a time, each commit to every
    /// view it reaches before the next. UDF failures are isolated per view so healthy siblings
    /// finish recovery exactly once; non-UDF errors fail opening as before (N8c.2).
    fn replay_sync_views(
        &self,
        views: &mut [RecoveringView],
        head: u64,
    ) -> Result<BTreeMap<ViewId, String>> {
        let mut behind: Vec<_> = views
            .iter()
            .filter(|v| v.is_sync() && v.reseed.is_none())
            .filter_map(|v| {
                Some(ReplayView {
                    view: &v.view,
                    cut: v.cut()?,
                    bindings: &v.entry.table_bindings,
                    circuit: None,
                    output: v
                        .view
                        .epoch()
                        .map(|epoch| (epoch, Backlog::new(&self.memory_mgr))),
                })
            })
            .collect();
        let Some(from) = behind.iter().map(|v| v.cut + 1).min() else {
            return Ok(BTreeMap::new());
        };
        if from > head {
            return Ok(BTreeMap::new());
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
        let mut isolated_failures = BTreeMap::new();
        let mut too_few = HashSet::new();
        replay_through_with_isolation(
            &mut reader,
            &self.memory_mgr,
            head,
            &mut behind,
            &mut stats,
            || false,
            Some(&mut isolated_failures),
            &mut too_few,
        )?;
        drop(behind);
        if !too_few.is_empty() {
            self.view_seeds.lock().unwrap().replay_refills += too_few.len() as u64;
            for v in views.iter_mut().filter(|v| v.reseed.is_none()) {
                if too_few.contains(&v.view.view_id()) {
                    v.reseed = Some(Reseed::TooFewRows);
                } else if v.is_sync()
                    && v.view
                        .source_view_ids()
                        .iter()
                        .any(|id| too_few.contains(id))
                {
                    too_few.insert(v.view.view_id());
                    v.reseed = Some(Reseed::Upstream);
                } else {
                    continue;
                }
                // As above, the output may already be at `head`.
                if let Some(epoch) = v.view.epoch()
                    && epoch.durable() < head
                {
                    epoch.expire(head)?;
                    v.view.set_epoch(None);
                }
                let graph = v.view.optimized_graph();
                let mode = v.view.refresh_mode();
                let meta = check_view_graph(graph, &CatalogStats(self), self, mode)?;
                v.view.with_private_circuit(|c| {
                    *c = c.fresh(graph, &meta, self, mode)?;
                    Ok(())
                })?;
            }
        }
        self.view_checkpoints.note_replayed(stats.replayed_bytes);
        *self.view_recovery.lock().unwrap() = stats;
        Ok(isolated_failures)
    }

    /// Compute a view from its base tables and upstream views at `head`.
    fn reseed_view(&self, v: &RecoveringView, head: u64) -> Result<()> {
        {
            let mut stats = self.view_recovery.lock().unwrap();
            match v.reseed.expect("chosen for reseeding") {
                Reseed::TooFewRows => {}
                Reseed::NoCheckpoint => stats.reseeded_no_checkpoint += 1,
                Reseed::OtherLayout => stats.reseeded_other_layout += 1,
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
        if views.is_empty() {
            return Ok(());
        }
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

/// Compute sorted, deduplicated transitive base `TableId` lists from persisted `ViewCatalogEntry`
/// bindings alone (sorted ascending by `ViewId`), without requiring live circuits.
fn transitive_tables_from_entries(entries: &[ViewCatalogEntry]) -> HashMap<ViewId, Vec<TableId>> {
    let mut map: HashMap<ViewId, BTreeSet<TableId>> = HashMap::new();
    for entry in entries {
        let mut tables: BTreeSet<TableId> = entry
            .source_table_ids
            .iter()
            .copied()
            .chain(entry.table_bindings.iter().map(|b| b.table_id))
            .collect();
        for dep in &entry.source_view_ids {
            if let Some(dep_tables) = map.get(dep) {
                tables.extend(dep_tables.iter().copied());
            }
        }
        map.insert(entry.view_id, tables);
    }
    map.into_iter()
        .map(|(vid, set)| (vid, set.into_iter().collect()))
        .collect()
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests {
    use super::*;
    use crate::sql::{SqlResult, SqlSession};
    use crate::types::DataType;
    use crate::udf::{FunctionSpec, Launcher, WorkerLauncher};
    use std::process::Command;
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;

    fn worker_binary() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join("fdb-udf-worker");
            if candidate.is_file() {
                return candidate;
            }
        }
        panic!("missing fdb-udf-worker binary above {}", exe.display());
    }

    fn c_fixture() -> &'static Vec<u8> {
        static BIN: OnceLock<Vec<u8>> = OnceLock::new();
        BIN.get_or_init(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR"));
            let out = std::env::temp_dir().join(format!("fdb_view_rec_fix_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&out);
            crate::private_fs::create_dir_all(&out).unwrap();
            assert!(
                Command::new("sh")
                    .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                    .arg(&out)
                    .arg("x86-64")
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = std::fs::read(out.join("c.so")).unwrap();
            let _ = std::fs::remove_dir_all(&out);
            bytes
        })
    }

    fn open_udf_db(
        dir: &Path,
        page_size: usize,
        launcher: Arc<dyn WorkerLauncher>,
    ) -> Arc<Database> {
        let mut cfg = DbConfig {
            page_size,
            ..Default::default()
        };
        cfg.udf.enabled = true;
        cfg.udf.workers = 2;
        cfg.udf.launcher = Some(launcher);
        Arc::new(Database::open(dir, cfg).unwrap())
    }

    struct ToggleLauncher {
        fail: Arc<AtomicBool>,
        inner: Launcher,
    }

    impl WorkerLauncher for ToggleLauncher {
        fn launch(
            &self,
            handles: fdb_udf_worker::WorkerHandles,
        ) -> fdb_udf_worker::Result<Box<dyn fdb_udf_worker::WorkerProcess>> {
            if self.fail.load(AtomicOrdering::Acquire) {
                return Err(fdb_udf_worker::Error::UdfUnavailable);
            }
            self.inner.launch(handles)
        }
    }

    #[test]
    fn blocked_view_persist_crash_on_both_sides_and_missing_function_and_full_catalog() {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let dir = std::env::temp_dir().join(format!(
            "fdb_n8c_recovery_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, AtomicOrdering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let fail_launch = Arc::new(AtomicBool::new(false));
        let launcher: Arc<dyn WorkerLauncher> = Arc::new(ToggleLauncher {
            fail: Arc::clone(&fail_launch),
            inner: Launcher {
                executable: Some(worker_binary()),
            },
        });

        // 1. Create a database with an 8 KiB catalog page, healthy sibling view, UDF view, and
        //    dependent chain, then fill the catalog page near capacity so adding a new table fails
        //    with `PageFull` (proving toggling the reserved 1-byte blocked flag adds 0 bytes!).
        let (fn_table_id, fn_row_id) = {
            let db = open_udf_db(&dir, 8192, Arc::clone(&launcher));
            let mut s = SqlSession::new(Arc::clone(&db));
            let mut spec = FunctionSpec::new(
                "reject_eq",
                vec![DataType::Int64, DataType::Int64],
                DataType::Int64,
            );
            spec.immutable = true;
            db.create_function(&spec, c_fixture()).unwrap();

            s.execute_batch(
                "CREATE TABLE t_ok (id BIGINT PRIMARY KEY, v BIGINT);
                 CREATE TABLE t_bad (id BIGINT PRIMARY KEY, v BIGINT);
                 INSERT INTO t_ok VALUES (1, 10);
                 INSERT INTO t_bad VALUES (1, 10);
                 CREATE MATERIALIZED VIEW mv_ok AS SELECT id, v FROM t_ok;
                 CREATE MATERIALIZED VIEW mv_bad AS SELECT id, reject_eq(v, 999) AS r FROM t_bad;
                 CREATE MATERIALIZED VIEW mv_child AS SELECT id, r FROM mv_bad;",
            )
            .unwrap();
            db.checkpoint().unwrap();

            // Pack dummy tables into Page 1 until the next table fails with `PageFull`.
            let mut pad = 0usize;
            loop {
                let name = format!("pad_tbl_{pad:04}");
                match s.execute(&format!(
                    "CREATE TABLE {name} (c0 BIGINT, c1 BIGINT, c2 BIGINT, c3 BIGINT, c4 BIGINT, c5 BIGINT, c6 BIGINT, c7 BIGINT)"
                )) {
                    Ok(_) => pad += 1,
                    Err(Error::PageFull { .. }) => break,
                    Err(err) => panic!("unexpected error while filling catalog page: {err:?}"),
                }
            }
            assert!(
                pad > 0,
                "expected to pack padding tables into 8 KiB catalog page"
            );

            // Drop checkpoint manifest of mv_bad so reopen must reseed it!
            let bad_vid = db.get_view("mv_bad").unwrap().view_id();
            let _ = std::fs::remove_dir_all(dir.join("views").join(format!("v_{}", bad_vid.0)));
            let txn = db.begin_txn();
            let fn_rid = txn
                .system_row_ids(TableId::FUNCTIONS)
                .unwrap()
                .into_iter()
                .find(|&rid| {
                    txn.get_system(TableId::FUNCTIONS, rid)
                        .unwrap()
                        .is_some_and(|r| r.values.first() == Some(&Value::Int64(1)))
                })
                .expect("expected live function definition row in fdb_functions");
            (TableId::FUNCTIONS, fn_rid)
        };

        // 2. Crash BEFORE logging the blocked-view catalog image (launcher unavailable on reseed).
        fail_launch.store(true, AtomicOrdering::Release);
        {
            let _guard = install_blocked_persist_hook(|stage| {
                if stage == "before_log" {
                    return Err(Error::Io(std::io::Error::other(
                        "simulated crash before_log",
                    )));
                }
                Ok(())
            });
            let mut cfg = DbConfig {
                page_size: 8192,
                ..Default::default()
            };
            cfg.udf.enabled = true;
            cfg.udf.launcher = Some(Arc::clone(&launcher));
            let err = Database::open(&dir, cfg)
                .err()
                .expect("must fail at before_log hook");
            assert!(matches!(err, Error::Io(_)), "got {err:?}");
        }

        // 3. Crash AFTER syncing the blocked-view catalog image -> flag IS durable even on the
        //    100%-full 8 KiB catalog page (zero PageFull!).
        {
            let _guard = install_blocked_persist_hook(|stage| {
                if stage == "after_sync" {
                    return Err(Error::Io(std::io::Error::other(
                        "simulated crash after_sync",
                    )));
                }
                Ok(())
            });
            let mut cfg = DbConfig {
                page_size: 8192,
                ..Default::default()
            };
            cfg.udf.enabled = true;
            cfg.udf.launcher = Some(Arc::clone(&launcher));
            let err = Database::open(&dir, cfg)
                .err()
                .expect("must fail at after_sync hook");
            assert!(matches!(err, Error::Io(_)), "got {err:?}");
        }

        // 4. Reopen with healthy launcher: mv_bad & mv_child MUST remain durably blocked from the
        //    synced catalog flag, while mv_ok stays live!
        fail_launch.store(false, AtomicOrdering::Release);
        {
            let db = open_udf_db(&dir, 8192, Arc::clone(&launcher));
            let mut s = SqlSession::new(Arc::clone(&db));
            let SqlResult::Query { rows, .. } = s.execute("SELECT id, v FROM mv_ok").unwrap()
            else {
                panic!()
            };
            assert_eq!(rows, vec![vec![Value::Int64(1), Value::Int64(10)]]);
            assert!(matches!(
                s.execute("SELECT * FROM mv_bad"),
                Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
            ));
            assert!(matches!(
                s.execute("SELECT * FROM mv_child"),
                Err(Error::ViewBlocked { ref view, .. }) if view == "mv_child"
            ));
            assert!(matches!(
                s.execute("INSERT INTO t_bad VALUES (2, 20)"),
                Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
            ));
            // Drop dependent then root -> writes to t_bad resume!
            s.execute("DROP MATERIALIZED VIEW mv_child").unwrap();
            s.execute("DROP MATERIALIZED VIEW mv_bad").unwrap();
            s.execute("INSERT INTO t_bad VALUES (2, 20)").unwrap();

            // Recreate mv_bad, then delete its row directly from `fdb_functions` to simulate a
            // missing function on reopen!
            s.execute(
                "CREATE MATERIALIZED VIEW mv_bad AS SELECT id, reject_eq(v, 999) AS r FROM t_bad",
            )
            .unwrap();
            let mut txn = db.begin_txn();
            assert!(txn.delete_system(fn_table_id, fn_row_id).unwrap());
            txn.commit().unwrap();
        }

        // 5. Reopen with missing function -> database opens cleanly, mv_bad is durably blocked,
        //    mv_ok stays healthy, and host drop unblocks t_bad!
        {
            let db = open_udf_db(&dir, 8192, Arc::clone(&launcher));
            let mut s = SqlSession::new(Arc::clone(&db));
            assert!(matches!(
                s.execute("SELECT * FROM mv_bad"),
                Err(Error::ViewBlocked { ref view, ref reason })
                    if view == "mv_bad" && reason.contains("missing native function")
            ));
            assert!(matches!(
                s.execute("INSERT INTO t_bad VALUES (3, 30)"),
                Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
            ));
            s.execute("INSERT INTO t_ok VALUES (2, 20)").unwrap();
            let SqlResult::Query { rows, .. } = s.execute("SELECT COUNT(*) FROM mv_ok").unwrap()
            else {
                panic!()
            };
            assert_eq!(rows, vec![vec![Value::Int64(2)]]);
            s.execute("DROP MATERIALIZED VIEW mv_bad").unwrap();
            s.execute("INSERT INTO t_bad VALUES (3, 30)").unwrap();
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn creator_execute_revocation_triggers_up21_drop_on_reopen_even_after_crash() {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let dir = std::env::temp_dir().join(format!(
            "fdb_n8c_up21_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, AtomicOrdering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let launcher: Arc<dyn WorkerLauncher> = Arc::new(Launcher {
            executable: Some(worker_binary()),
        });

        // 1. Create user `alice` with EXECUTE on `reject_eq` and durable view `v_alice`,
        //    then simulate a crash right after persisting `REVOKE EXECUTE` before live drop runs.
        {
            let db = open_udf_db(&dir, 8192, Arc::clone(&launcher));
            let mut host = SqlSession::new(Arc::clone(&db));
            let mut spec = FunctionSpec::new(
                "reject_eq",
                vec![DataType::Int64, DataType::Int64],
                DataType::Int64,
            );
            spec.immutable = true;
            db.create_function(&spec, c_fixture()).unwrap();
            host.execute_batch(
                "CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT);
                 INSERT INTO t VALUES (1, 10);
                 CREATE USER alice;
                 GRANT CREATE VIEW ON DATABASE TO alice;
                 GRANT SELECT ON t TO alice;
                 GRANT EXECUTE ON FUNCTION reject_eq TO alice;",
            )
            .unwrap();
            let mut alice = SqlSession::new(Arc::clone(&db));
            alice.set_user(Some("alice")).unwrap();
            alice
                .execute(
                    "CREATE MATERIALIZED VIEW v_alice AS SELECT id, reject_eq(x, 99) AS r FROM t",
                )
                .unwrap();

            // Intercept right after the revoke commits to `fdb_rights` and before live view
            // revocation drops `v_alice` — mimicking a crash in between.
            let aborted = Arc::new(AtomicBool::new(false));
            let aborted_c = Arc::clone(&aborted);
            *db.test_rights_hook.lock().unwrap() = Some(Box::new(move |step| {
                if step == "ordinary views dropped" && !aborted_c.swap(true, AtomicOrdering::SeqCst)
                {
                    panic!("simulated crash before live view revocation");
                }
            }));
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.change_rights(&["REVOKE EXECUTE ON FUNCTION reject_eq FROM alice"])
            }));
            assert!(res.is_err(), "hook must have aborted before live view drop");
            // `v_alice` is still in `views_catalog` on disk!
            assert!(
                db.catalog
                    .read()
                    .unwrap()
                    .views_catalog
                    .iter()
                    .any(|e| e.name == "v_alice")
            );
        }

        // 2. Reopen EVEN WITH `udf.enabled = false`: UP-21 runs BEFORE UDF availability checks
        //    so `v_alice` is dropped as stale (NOT blocked!), and `t` remains writable!
        {
            let mut cfg = DbConfig {
                page_size: 8192,
                ..Default::default()
            };
            cfg.udf.enabled = false;
            let db = Arc::new(Database::open(&dir, cfg).unwrap());
            assert!(db.get_view("v_alice").is_none());
            assert!(!db.is_blocked_view_name("v_alice"));
            assert!(db.catalog.read().unwrap().views_catalog.is_empty());
            let mut host = SqlSession::new(Arc::clone(&db));
            host.execute("INSERT INTO t VALUES (2, 20)").unwrap();
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
