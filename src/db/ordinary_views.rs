//! Ordinary views live entirely in the catalog. Only DDL writes their definitions.
use super::*;
use crate::page::meta::{TriggerEvent, ViewCheckOption, ViewTrigger};
use crate::rights::{ViewSources, rights_changed};
use crate::sql::binder::TriggerStamp;

/// How often a trigger was created or dropped on one view, for each event. Prepared statements
/// compare it, and cannot outlive the database handle, so it is not stored.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TriggerGenerations([u64; 3]);

impl TriggerGenerations {
    pub(crate) fn of(self, event: TriggerEvent) -> u64 {
        self.0[event as usize]
    }
}

impl Database {
    pub(crate) fn ordinary_view(&self, name: &str) -> Option<OrdinaryViewEntry> {
        self.catalog
            .read()
            .unwrap()
            .ordinary_views
            .iter()
            .find(|v| v.name == name)
            .cloned()
    }

    pub(crate) fn ordinary_view_id(&self, name: &str) -> Option<ViewId> {
        self.catalog
            .read()
            .unwrap()
            .ordinary_views
            .iter()
            .find(|v| v.name == name)
            .map(|v| v.view_id)
    }

    /// A view and the generations of the triggers it has at the same moment.
    pub(crate) fn ordinary_view_state(
        &self,
        id: ViewId,
    ) -> Option<(OrdinaryViewEntry, TriggerGenerations)> {
        let catalog = self.catalog.read().unwrap();
        let entry = catalog.ordinary_views.iter().find(|v| v.view_id == id)?;
        let generations = catalog.trigger_generations.get(&id).copied();
        Some((entry.clone(), generations.unwrap_or_default()))
    }

    /// The generations alone. `None` if the view does not exist.
    pub(crate) fn trigger_generations(&self, id: ViewId) -> Option<TriggerGenerations> {
        let catalog = self.catalog.read().unwrap();
        let exists = catalog.ordinary_views.iter().any(|v| v.view_id == id);
        exists.then(|| {
            let generations = catalog.trigger_generations.get(&id).copied();
            generations.unwrap_or_default()
        })
    }

    /// Fail if a trigger was created or dropped since `stamps` were taken, or a view is gone.
    pub(crate) fn validate_trigger_stamps(&self, stamps: &[TriggerStamp]) -> Result<()> {
        if stamps.is_empty() {
            return Ok(());
        }
        let catalog = self.catalog.read().unwrap();
        for stamp in stamps {
            let Some(view) = catalog
                .ordinary_views
                .iter()
                .find(|v| v.view_id == stamp.view)
            else {
                return Err(Error::StatementInvalidated(
                    "a view it writes through was dropped".into(),
                ));
            };
            let now = catalog.trigger_generations.get(&stamp.view);
            if now.copied().unwrap_or_default().of(stamp.event) != stamp.generation {
                return Err(Error::StatementInvalidated(format!(
                    "{} triggers of view '{}' changed",
                    stamp.event.name(),
                    view.name
                )));
            }
        }
        Ok(())
    }

    /// `(view, trigger, event)` ordered by view and trigger name.
    pub(crate) fn view_triggers(&self, view: Option<&str>) -> Vec<(String, String, TriggerEvent)> {
        let mut triggers: Vec<_> = self
            .catalog
            .read()
            .unwrap()
            .ordinary_views
            .iter()
            .filter(|v| view.is_none_or(|name| v.name == name))
            .flat_map(|v| (v.triggers.iter()).map(|t| (v.name.clone(), t.name.clone(), t.event)))
            .collect();
        triggers.sort();
        triggers
    }

    pub(crate) fn ordinary_view_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .catalog
            .read()
            .unwrap()
            .ordinary_views
            .iter()
            .map(|v| v.name.clone())
            .collect();
        names.sort();
        names
    }

    pub(super) fn check_no_ordinary_view(&self, name: &str) -> Result<()> {
        if self.ordinary_view_id(name).is_some() {
            return Err(Error::SqlPlan(format!("view '{name}' already exists")));
        }
        Ok(())
    }

    pub(super) fn validate_ordinary_views(&self) -> Result<()> {
        let entries = self.catalog.read().unwrap().ordinary_views.clone();
        for entry in entries {
            let valid = crate::stack::preparing(self.memory_manager(), || {
                crate::sql::binder::validate_ordinary_view_metadata(self, &entry)
            });
            if matches!(valid, Err(Error::RightsChanged(_))) {
                // Every use fails until the creator has its rights back.
                continue;
            }
            valid.map_err(|e| {
                Error::InvalidSchema(format!("cannot restore view '{}': {e}", entry.name))
            })?;
        }
        Ok(())
    }

    /// Returns the name of any ordinary, durable (including blocked), or live in-memory view that
    /// directly references `function_id`.
    pub(crate) fn view_using_function(
        &self,
        function_id: crate::exec::udf::FunctionId,
    ) -> Option<String> {
        {
            let cat = self.catalog.read().unwrap();
            if let Some(v) = cat
                .ordinary_views
                .iter()
                .find(|v| v.function_ids.contains(&function_id))
            {
                return Some(v.name.clone());
            }
            if let Some(v) = cat
                .views_catalog
                .iter()
                .find(|v| v.function_ids.contains(&function_id))
            {
                return Some(v.name.clone());
            }
        }
        self.views
            .views_in_order()
            .into_iter()
            .find(|v| v.function_ids().contains(&function_id))
            .map(|v| v.name().to_string())
    }

    pub(crate) fn create_ordinary_view(
        &self,
        mut entry: OrdinaryViewEntry,
        if_not_exists: bool,
    ) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let name = &entry.name;
        if self.table_exists(name)
            || self.get_view(name).is_some()
            || self.is_blocked_view_name(name)
        {
            return Err(Error::SqlPlan(format!("relation '{name}' already exists")));
        }
        if if_not_exists && self.ordinary_view_id(name).is_some() {
            return Ok(());
        }
        self.check_no_ordinary_view(name)?;
        let rights = self.rights().current();
        if entry
            .creator
            .is_some_and(|user| !rights.creates_views(user))
        {
            return Err(rights_changed(name));
        }
        let sources = ViewSources::new(
            &entry.table_bindings,
            &entry.source_view_ids,
            &entry.function_ids,
        );
        self.check_view_creator(&sources, name, None)?;
        // Recheck the stored text, including unused CTEs, under the same gates
        // as publication. Do not let a concurrent DROP/CREATE redirect it.
        for b in &entry.table_bindings {
            if self.table_schema_version(b.table_id).ok() != Some(b.schema_version) {
                return Err(Error::SqlExec(format!(
                    "schema changed while creating view '{name}'"
                )));
            }
        }
        if !entry.function_ids.is_empty() {
            let funcs = self.function_snapshot();
            for &fid in &entry.function_ids {
                if funcs.get_by_id(fid).is_none() || self.functions().is_being_dropped(fid) {
                    return Err(Error::SqlExec(format!(
                        "function changed while creating view '{name}'"
                    )));
                }
            }
        }
        crate::sql::binder::validate_ordinary_view(self, &entry).map_err(|e| match e {
            Error::InvalidSchema(e) => {
                Error::SqlExec(format!("sources of view '{name}' changed: {e}"))
            }
            e => e,
        })?;
        let mut entries = {
            let mut catalog = self.catalog.write().unwrap();
            entry.view_id = ViewId(catalog::take_permanent_id(
                &mut catalog.next_view_id,
                "view",
            )?);
            catalog.ordinary_views.clone()
        };
        entries.push(entry);
        self.publish_ordinary_views(entries, None)
    }

    pub(crate) fn create_view_trigger(
        &self,
        view_id: ViewId,
        view: &str,
        trigger: ViewTrigger,
    ) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let mut entries = self.catalog.read().unwrap().ordinary_views.clone();
        let Some(pos) = entries.iter().position(|v| v.view_id == view_id) else {
            return Err(Error::SqlExec(format!(
                "view '{view}' was dropped while creating trigger '{}'",
                trigger.name
            )));
        };
        let event = trigger.event;
        if entries[pos].triggers.iter().any(|t| t.name == trigger.name) {
            return Err(Error::SqlPlan(format!(
                "trigger '{}' on view '{view}' already exists",
                trigger.name
            )));
        }
        if let Some(other) = entries[pos].trigger(event) {
            return Err(Error::SqlPlan(format!(
                "view '{view}' already has the {} trigger '{}'",
                event.name(),
                other.name
            )));
        }
        if event != TriggerEvent::Delete
            && let Some(checked) = checked_view_over(&entries, view_id)
        {
            return Err(Error::SqlPlan(format!(
                "cannot create an {} trigger on view '{view}': writes that WITH CHECK OPTION of \
                 view '{checked}' covers pass through it",
                event.name()
            )));
        }
        // As for the sources of a view: bind the stored text again now that nothing can change.
        for action in &trigger.actions {
            if self.table_schema_version(action.table_id).ok() != Some(action.schema_version) {
                return Err(Error::SqlExec(format!(
                    "schema changed while creating trigger '{}'",
                    trigger.name
                )));
            }
        }
        crate::sql::binder::validate_trigger(self, &entries[pos], &trigger).map_err(
            |e| match e {
                Error::InvalidSchema(e) => Error::SqlExec(format!(
                    "tables changed while creating a trigger on view '{view}': {e}"
                )),
                e => e,
            },
        )?;
        entries[pos].triggers.push(trigger);
        self.publish_ordinary_views(entries, Some((view_id, event)))
    }

    /// Returns whether the trigger existed.
    pub(crate) fn drop_view_trigger(&self, view: &str, name: &str) -> Result<bool> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let mut entries = self.catalog.read().unwrap().ordinary_views.clone();
        let Some(owner) = entries.iter_mut().find(|v| v.name == view) else {
            return Ok(false);
        };
        let Some(pos) = owner.triggers.iter().position(|t| t.name == name) else {
            return Ok(false);
        };
        let changed = (owner.view_id, owner.triggers.remove(pos).event);
        self.publish_ordinary_views(entries, Some(changed))?;
        Ok(true)
    }

    /// With `expected`, fails if `name` is another view.
    pub(crate) fn drop_ordinary_view(
        &self,
        name: &str,
        expected: Option<ViewId>,
        if_exists: bool,
    ) -> Result<()> {
        self.drop_ordinary_view_locked(name, expected, if_exists)?;
        self.remove_rights_to_dropped();
        Ok(())
    }

    fn drop_ordinary_view_locked(
        &self,
        name: &str,
        expected: Option<ViewId>,
        if_exists: bool,
    ) -> Result<()> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.table_exists(name) || self.get_view(name).is_some() {
            return Err(Error::SqlPlan(format!("'{name}' is not an ordinary view")));
        }
        let mut entries = self.catalog.read().unwrap().ordinary_views.clone();
        let Some(pos) = entries.iter().position(|v| v.name == name) else {
            if if_exists {
                return Ok(());
            }
            return Err(Error::SqlPlan(format!("view '{name}' not found")));
        };
        let id = entries.remove(pos).view_id;
        if expected.is_some_and(|expected| expected != id) {
            return Err(Error::SqlPlan(format!("view '{name}' was created again")));
        }
        if let Some(dep) = entries.iter().find(|v| v.source_view_ids.contains(&id)) {
            return Err(Error::SqlExec(format!(
                "cannot drop view '{name}' because view '{}' depends on it",
                dep.name
            )));
        }
        self.publish_ordinary_views(entries, None)
    }

    /// `trigger` is the event of a view that gains or loses a trigger.
    pub(super) fn publish_ordinary_views(
        &self,
        entries: Vec<OrdinaryViewEntry>,
        trigger: Option<(ViewId, TriggerEvent)>,
    ) -> Result<()> {
        let writer = &self.view_dropper.writer;
        let image = writer.page(&CatalogChange {
            ordinary_views: Some(&entries),
            ..CatalogChange::default()
        })?;
        let lsn = writer.log(&image)?;
        {
            let mut catalog = self.catalog.write().unwrap();
            if let Some((view, event)) = trigger {
                let generations = catalog.trigger_generations.entry(view).or_default();
                generations.0[event as usize] += 1;
            }
            catalog
                .trigger_generations
                .retain(|id, _| entries.iter().any(|v| v.view_id == *id));
            catalog.ordinary_views = entries;
        }
        writer.install_logged(image, lsn)
    }
}

/// A view with a check option whose automatic writes pass through `id`. Such a view reads one
/// table or one other view.
fn checked_view_over(entries: &[OrdinaryViewEntry], id: ViewId) -> Option<&str> {
    let find = |id: ViewId| entries.iter().find(|v| v.view_id == id);
    entries
        .iter()
        .filter(|v| v.check_option != ViewCheckOption::None)
        .find(|checked| {
            let mut level = Some(*checked);
            while let Some(view) = level {
                if view.view_id == id {
                    return true;
                }
                level = view.source_view_ids.first().and_then(|&id| find(id));
            }
            false
        })
        .map(|v| v.name.as_str())
}
