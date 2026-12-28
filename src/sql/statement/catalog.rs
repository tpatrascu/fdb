//! What a name refers to in the database.

use super::*;
use crate::dbsp::view::MaterializedView;
use crate::rights::{Caller, Creator};
use crate::types::UserId;

/// For the host.
impl RelationCatalog for Database {
    fn lookup_udf(
        &self,
        name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        use crate::udf::{UdfCallable, WorkerKey};
        let snapshot = self.function_snapshot();
        let Some(def) = snapshot.get_by_name(name) else {
            return Ok(None);
        };
        if !self.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: crate::error::UdfUnavailableReason::Disabled,
            });
        }
        let key = WorkerKey::host(self, def.id);
        Ok(Some(
            UdfCallable::new(self.udf_runtime().clone(), key, def.clone()).into_resolved(),
        ))
    }

    fn ordinary_views(&self) -> Option<&dyn OrdinaryViews> {
        Some(self)
    }
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        let view = self.view_by_id(id)?;
        Some(view.registration_id())
    }
    fn read_access(&self, _name: &str) -> Result<Option<ReadAccess>> {
        Ok(None)
    }
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        SessionCatalog::permanent(self).relation_table(name)
    }
    fn relation_view(&self, name: &str) -> Option<RelationView> {
        SessionCatalog::permanent(self).relation_view(name)
    }
}

impl RelationCatalog for SessionCatalog<'_> {
    fn lookup_udf(
        &self,
        name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        use crate::udf::{UdfCallable, WorkerKey};
        let snapshot = self.db.function_snapshot();
        let Some(def) = snapshot.get_by_name(name) else {
            return Ok(None);
        };
        let key = match self.caller {
            Some(caller) => {
                // Check EXECUTE before enablement or argument validation so hidden and
                // nonexistent functions produce the exact same error (NU-16, NU-28).
                if !caller.can_execute(def.id) {
                    return Ok(None);
                }
                let stamp = caller.stamp();
                WorkerKey::for_call(self.db, def.id, Some(stamp), Some(stamp))
            }
            None => WorkerKey::host(self.db, def.id),
        };
        if !self.db.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: crate::error::UdfUnavailableReason::Disabled,
            });
        }
        Ok(Some(
            UdfCallable::new(self.db.udf_runtime().clone(), key, def.clone()).into_resolved(),
        ))
    }

    fn ordinary_views(&self) -> Option<&dyn OrdinaryViews> {
        Some(self)
    }
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        self.db.registered_view(id)
    }
    fn view_boundaries(&self) -> bool {
        self.view_boundaries
    }
    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |caller: Caller<'_>| caller.read(self.db, name);
        self.caller.map(read).transpose()
    }
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let Ok(table_id) = self.table_id(name) else {
            if let Some(err) = self.db.blocked_view_error(name) {
                return Err(err);
            }
            return Ok(None);
        };
        self.check_complete_table(table_id)?;
        Ok(Some(RelationTable {
            table_id,
            schema: self.table_schema(table_id)?,
            indexes: self.list_indexes(table_id)?,
        }))
    }

    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.get_view(name).map(|view| RelationView {
            registration_id: view.registration_id(),
            columns: view_columns(&view),
            has_contents: view.has_contents(),
        })
    }
}

/// The relations one stored view definition was created against: each base table cut to the
/// columns it had then, and only the upstream views the catalog entry names.
///
/// Binding against the current schema instead would let a later `ADD COLUMN` change `SELECT *`,
/// make an unqualified name ambiguous, or move the `_row_id` column that follows the user
/// columns.
pub(crate) struct SavedCatalog<'a> {
    db: &'a Database,
    tables: &'a [ViewTableBinding],
    views: &'a [ViewId],
    functions: &'a [crate::exec::udf::FunctionId],
    creator: Option<Creator>,
}

impl<'a> SavedCatalog<'a> {
    /// The view need not be in the catalog yet. Fails if `creator` no longer exists.
    pub(crate) fn new(
        db: &'a Database,
        entry: &'a ViewCatalogEntry,
        creator: Option<UserId>,
    ) -> Result<Self> {
        Ok(Self {
            db,
            tables: &entry.table_bindings,
            views: &entry.source_view_ids,
            functions: &entry.function_ids,
            creator: Creator::of(db, creator, &entry.name)?,
        })
    }

    /// The same for a registered view. An in-memory view has no catalog entry.
    pub(super) fn of_view(db: &'a Database, view: &'a MaterializedView) -> Result<Self> {
        let creator = db.relation_creator(RelationId::View(view.view_id()));
        Ok(Self {
            db,
            tables: view.table_bindings(),
            views: view.source_view_ids(),
            functions: view.function_ids(),
            creator: Creator::of(db, creator, view.name())?,
        })
    }
}

impl RelationCatalog for SavedCatalog<'_> {
    fn lookup_udf(
        &self,
        name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        use crate::udf::{UdfCallable, WorkerKey};
        let snapshot = self.db.function_snapshot();
        let Some(def) = snapshot.get_by_name(name) else {
            return Ok(None);
        };
        if let Some(creator) = &self.creator
            && !creator.can_execute(def.id)
        {
            return Ok(None);
        }
        if !self.functions.contains(&def.id) {
            return Err(Error::InvalidSchema(format!(
                "stored view definition names function '{name}', which its catalog entry does not list"
            )));
        }
        if !self.db.udf_runtime().is_enabled() {
            return Err(Error::UdfUnavailable {
                reason: crate::error::UdfUnavailableReason::Disabled,
            });
        }
        // Materialized views execute with their creator's principal (Host for host views),
        // independent of whoever commits to the base tables (NU-1, NU-16).
        let effective = self.creator.as_ref().map(Creator::stamp);
        let key = WorkerKey::for_call(self.db, def.id, effective, effective);
        Ok(Some(
            UdfCallable::new(self.db.udf_runtime().clone(), key, def.clone()).into_resolved(),
        ))
    }

    fn registered_view(&self, id: ViewId) -> Option<u64> {
        self.db.registered_view(id)
    }

    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let read = |creator: &Creator| creator.read(self.db, name);
        self.creator.as_ref().map(read).transpose()
    }

    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let Some(mut table) = self.db.relation_table(name)? else {
            return Ok(None);
        };
        let Some(binding) = self.tables.iter().find(|b| b.table_id == table.table_id) else {
            return Err(Error::InvalidSchema(format!(
                "stored view definition names table '{name}', which its catalog entry does not list"
            )));
        };
        let visible = binding.visible_columns as usize;
        if visible > table.schema.columns.len() || binding.schema_version > table.schema.version {
            return Err(Error::InvalidSchema(format!(
                "stored view definition expects {visible} columns of table '{name}' at schema \
                 version {}, but the catalog has {} at version {}",
                binding.schema_version,
                table.schema.columns.len(),
                table.schema.version
            )));
        }
        table.schema.columns.truncate(visible);
        table.schema.version = binding.schema_version;
        table.indexes.clear();
        Ok(Some(table))
    }

    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.db
            .get_view(name)
            .filter(|view| self.views.contains(&view.view_id()))
            .map(|view| RelationView {
                registration_id: view.registration_id(),
                columns: view_columns(&view),
                has_contents: view.has_contents(),
            })
    }
}
