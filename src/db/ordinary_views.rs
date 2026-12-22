//! Ordinary views live entirely in the catalog. Only DDL writes their definitions.
use super::*;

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
            crate::stack::preparing(self.memory_manager(), || {
                crate::sql::binder::validate_ordinary_view(self, &entry)
            })
            .map_err(|e| {
                Error::InvalidSchema(format!("cannot restore view '{}': {e}", entry.name))
            })?;
        }
        Ok(())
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
        if self.table_exists(name) || self.get_view(name).is_some() {
            return Err(Error::SqlPlan(format!("relation '{name}' already exists")));
        }
        if if_not_exists && self.ordinary_view_id(name).is_some() {
            return Ok(());
        }
        self.check_no_ordinary_view(name)?;
        // Recheck the stored text, including unused CTEs, under the same gates
        // as publication. Do not let a concurrent DROP/CREATE redirect it.
        for b in &entry.table_bindings {
            if self.table_schema_version(b.table_id).ok() != Some(b.schema_version) {
                return Err(Error::SqlExec(format!(
                    "schema changed while creating view '{name}'"
                )));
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
        self.publish_ordinary_views(entries)
    }

    pub(crate) fn drop_ordinary_view(&self, name: &str, if_exists: bool) -> Result<()> {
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
        if let Some(dep) = entries.iter().find(|v| v.source_view_ids.contains(&id)) {
            return Err(Error::SqlExec(format!(
                "cannot drop view '{name}' because view '{}' depends on it",
                dep.name
            )));
        }
        self.publish_ordinary_views(entries)
    }

    fn publish_ordinary_views(&self, entries: Vec<OrdinaryViewEntry>) -> Result<()> {
        let writer = &self.view_dropper.writer;
        let image = writer.page(&CatalogChange {
            ordinary_views: Some(&entries),
            ..CatalogChange::default()
        })?;
        let lsn = writer.log(&image)?;
        self.catalog.write().unwrap().ordinary_views = entries;
        writer.install_logged(image, lsn)
    }
}
