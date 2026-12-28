//! What users and rights need from the catalog, see [`crate::rights`].

use super::*;
use crate::ingest::RelationId;
use crate::page::meta::ViewCreator;
use crate::rights::{RightsStore, rights_changed};
use crate::types::UserId;

impl Database {
    pub(crate) fn rights(&self) -> &RightsStore {
        &self.rights
    }

    pub(crate) fn view_by_id(&self, id: ViewId) -> Option<Arc<MaterializedView>> {
        self.views.get_view_by_id(id)
    }

    /// The permanent table, ordinary view or materialized view of this name.
    pub(crate) fn relation_id(&self, name: &str) -> Result<RelationId> {
        if let Ok(id) = self.table_id(name) {
            return Ok(RelationId::Table(id));
        }
        let view = self.ordinary_view_id(name);
        let view = view
            .or_else(|| self.get_view(name).map(|view| view.view_id()))
            .or_else(|| self.blocked_view_id(name));
        view.map(RelationId::View)
            .ok_or_else(|| Error::TableNotFound(name.into()))
    }

    /// `None` if there is no such relation. Also finds views that are not loaded yet.
    pub(crate) fn relation_name(&self, id: RelationId) -> Option<String> {
        let id = match id {
            RelationId::Table(id) => return self.table_schema(id).ok().map(|schema| schema.name),
            RelationId::View(id) => id,
        };
        {
            let catalog = self.catalog.read().unwrap();
            if let Some(view) = catalog.ordinary_views.iter().find(|v| v.view_id == id) {
                return Some(view.name.clone());
            }
            if let Some(view) = catalog.views_catalog.iter().find(|v| v.view_id == id) {
                return Some(view.name.clone());
            }
        }
        self.view_by_id(id).map(|view| view.name().into())
    }

    /// `None` if the host created the relation, or if it is gone.
    pub(crate) fn relation_creator(&self, id: RelationId) -> Option<UserId> {
        let id = match id {
            RelationId::Table(id) => return self.get_table_handle(id).ok()?.creator(),
            RelationId::View(id) => id,
        };
        let catalog = self.catalog.read().unwrap();
        match catalog.ordinary_views.iter().find(|v| v.view_id == id) {
            Some(view) => view.creator,
            None => catalog.view_creators.get(&id).map(|creator| creator.user),
        }
    }

    /// Who created a materialized view, with which rights. `None` for one of the host, or if it is
    /// gone.
    pub(crate) fn view_creator(&self, id: ViewId) -> Option<ViewCreator> {
        self.catalog.read().unwrap().view_creators.get(&id).copied()
    }

    /// Fail if a revoked right ended this registration of a materialized view.
    pub(crate) fn check_view_not_revoked(&self, name: &str, registration_id: u64) -> Result<()> {
        if self.views.was_revoked(registration_id) {
            return Err(rights_changed(name));
        }
        Ok(())
    }

    /// The highest ID of a user, dropped or not, that the catalog mentions. 0 if there is none.
    pub(crate) fn max_creator(&self) -> u32 {
        let catalog = self.catalog.read().unwrap();
        let tables = catalog.tables_by_id.values().filter_map(|t| t.creator());
        let ordinary = catalog.ordinary_views.iter().filter_map(|v| v.creator);
        let views = catalog.view_creators.values().map(|c| c.user);
        tables
            .chain(ordinary)
            .chain(views)
            .map(|user| user.0)
            .max()
            .unwrap_or(0)
    }
}
