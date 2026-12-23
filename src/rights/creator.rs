//! The rights of the users that created views (UP-17, UP-18 and UP-21).
//!
//! The definition of a view runs with the rights that its creator has now. An ordinary view is
//! bound at every use. A materialized view holds rows that were computed with these rights, so
//! its catalog entry says which they were. If they change, the view is dropped.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{Access, Action, Caller, ReadAccess, Rights, WriteAccess};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::xxh3::xxh3_64;
use crate::ingest::RelationId;
use crate::page::meta::{ViewCreator, ViewTableBinding};
use crate::types::{TableId, UserId, ViewId};

/// The creator of a view and its current rights.
pub(crate) struct Creator {
    user: UserId,
    rights: Arc<Rights>,
}

impl Creator {
    /// `None` for a view of the host, which reads everything. Fails if the user no longer exists.
    pub(crate) fn of(db: &Database, user: Option<UserId>, view: &str) -> Result<Option<Self>> {
        let Some(user) = user else {
            return Ok(None);
        };
        let rights = db.rights().current();
        if !rights.users.contains_key(&user) {
            return Err(rights_changed(view));
        }
        Ok(Some(Self { user, rights }))
    }

    fn caller(&self) -> Caller<'_> {
        Caller {
            user: self.user,
            rights: &self.rights,
        }
    }

    pub(crate) fn read(&self, db: &Database, name: &str) -> Result<ReadAccess> {
        self.caller().read(db, name)
    }

    pub(crate) fn write(&self, db: &Database, name: &str) -> Result<WriteAccess> {
        self.caller().write(db, name)
    }
}

/// The error of every use of a view whose creator lost a right that it needs.
pub(crate) fn rights_changed(view: &str) -> Error {
    Error::RightsChanged(format!("view '{view}'"))
}

/// The error for a definition that does not bind with the rights of its creator. The original
/// could name what the creator must not know anymore.
pub(crate) fn unbound(view: &str, error: Error) -> Error {
    match error {
        // Not a statement about the definition.
        Error::Io(_) | Error::MemoryLimitExceeded { .. } | Error::Cancelled => error,
        _ => rights_changed(view),
    }
}

/// The relations that a materialized view names.
pub(crate) struct ViewSources(BTreeSet<RelationId>);

impl ViewSources {
    pub(crate) fn new(tables: &[ViewTableBinding], views: &[ViewId]) -> Self {
        Self::of(tables.iter().map(|table| &table.table_id), views)
    }

    pub(crate) fn of<'a>(
        tables: impl IntoIterator<Item = &'a TableId>,
        views: impl IntoIterator<Item = &'a ViewId>,
    ) -> Self {
        let tables = tables.into_iter().map(|id| RelationId::Table(*id));
        let views = views.into_iter().map(|id| RelationId::View(*id));
        Self(tables.chain(views).collect())
    }

    pub(crate) fn views(&self) -> impl Iterator<Item = RelationId> {
        let views = self.0.iter().copied();
        views.filter(|id| matches!(id, RelationId::View(_)))
    }
}

impl Rights {
    /// The stored entry for a view over `sources` that `user` creates with these rights.
    ///
    /// The hash covers the columns and the texts of the conditions that apply to each source.
    /// **If it is computed differently, the next open drops all materialized views of users.**
    pub(crate) fn view_creator(
        &self,
        db: &Database,
        user: UserId,
        sources: &ViewSources,
    ) -> ViewCreator {
        let mut bytes = Vec::new();
        for &relation in &sources.0 {
            let (kind, id) = match relation {
                RelationId::Table(id) => (0, id.0),
                RelationId::View(id) => (1, id.0),
            };
            bytes.push(kind);
            bytes.extend(id.to_le_bytes());
            let creator = db.relation_creator(relation);
            let right = match self.access(user, relation, creator, Action::Select) {
                Access::Denied | Access::Hidden => {
                    bytes.push(0);
                    continue;
                }
                Access::Granted(None) => {
                    bytes.push(1);
                    continue;
                }
                Access::Granted(Some(right)) => right,
            };
            bytes.push(2);
            // Without a list, the number of columns is 0, which no list has.
            let columns = right.columns.as_deref().unwrap_or_default();
            bytes.extend((columns.len() as u64).to_le_bytes());
            bytes.extend(columns.iter().flat_map(|column| column.to_le_bytes()));
            let condition = right.condition.as_ref();
            bytes.push(u8::from(condition.is_some()));
            for text in condition.iter().flat_map(|c| [&c.relation_name, &c.sql]) {
                bytes.extend((text.len() as u64).to_le_bytes());
                bytes.extend(text.as_bytes());
            }
        }
        ViewCreator {
            user,
            rights_hash: xxh3_64(&bytes),
        }
    }

    /// Whether `user` may create views.
    pub(crate) fn creates_views(&self, user: UserId) -> bool {
        let right = self.rights.get(&(user, None, Action::CreateView));
        self.users.contains_key(&user) && right.is_some_and(|right| right.problem.is_none())
    }
}

impl Caller<'_> {
    /// Fail unless the user may create views.
    pub(crate) fn check_create_view(&self) -> Result<()> {
        if self.rights.creates_views(self.user) {
            return Ok(());
        }
        Err(Error::AccessDenied {
            action: Action::CreateView.name().into(),
            relation: None,
        })
    }

    /// The view `name` if the user created it and may drop it. `None` if there is no such view that
    /// it knows. If it only has rights to the relation, `action` is denied.
    pub(crate) fn droppable(
        &self,
        db: &Database,
        name: &str,
        action: &str,
    ) -> Result<Option<ViewId>> {
        let Ok(relation) = db.relation_id(name) else {
            return Ok(None);
        };
        let creator = db.relation_creator(relation);
        if creator == Some(self.user) {
            return Ok(match relation {
                RelationId::View(id) => Some(id),
                RelationId::Table(_) => None,
            });
        }
        match (self.rights).access(self.user, relation, creator, Action::Select) {
            Access::Hidden => Ok(None),
            Access::Granted(_) | Access::Denied => Err(Error::AccessDenied {
                action: action.into(),
                relation: Some(name.into()),
            }),
        }
    }
}
