//! The rights of the users that created views (UP-17, UP-18 and UP-21).
//!
//! The definition of a view runs with the rights that its creator has now. An ordinary view is
//! bound at every use. A materialized view holds rows that were computed with these rights, so
//! its catalog entry says which they were. If they change, the view is dropped.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{Access, Action, Caller, Right, Rights, RightsStamp, WriteAccess};
use crate::db::Database;
use crate::dbsp::view::MaterializedView;
use crate::error::{Error, Result};
use crate::exec::xxh3::xxh3_64;
use crate::ingest::RelationId;
use crate::page::meta::{ViewCreator, ViewTableBinding};
use crate::sql::binder::ReadAccess;
use crate::types::{IndexId, TableId, UserId, ViewId};

thread_local! {
    /// The creators whose rights the current [`recording_creators`] has used.
    static USED: RefCell<Option<Vec<RightsStamp>>> = const { RefCell::new(None) };
}

/// Run `bind` and also return the creators of all views that were bound with their rights, also of
/// those below other views. The result of `bind` is only valid
/// [as long as they are unchanged](super::RightsStore::are_unchanged).
///
/// [`Creator::of`] is the only way to these rights, so none can be missing. If they change
/// meanwhile, the result has both versions, and is never valid.
pub(crate) fn recording_creators<R>(bind: impl FnOnce() -> R) -> (R, Vec<RightsStamp>) {
    /// Restores what an enclosing call has recorded, also after a panic.
    struct Enclosing(Option<Vec<RightsStamp>>);
    impl Drop for Enclosing {
        fn drop(&mut self) {
            USED.set(self.0.take());
        }
    }
    let mut enclosing = Enclosing(USED.replace(Some(Vec::new())));
    let result = bind();
    let used = USED.take().unwrap_or_default();
    if let Some(outer) = &mut enclosing.0 {
        outer.extend(&used);
    }
    (result, used)
}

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
        let stamp = rights.stamp(user).ok_or_else(|| rights_changed(view))?;
        USED.with_borrow_mut(|used| {
            if let Some(used) = used
                && !used.contains(&stamp)
            {
                used.push(stamp);
            }
        });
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
    /// The hash covers the columns and the texts of the conditions that apply to each source. It does
    /// not cover why the user has the right: a source that it created counts like one that it may
    /// read without limits. So the views of two users with equal hashes have the same contents if
    /// both read all sources, see [`Self::reads_like`].
    ///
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
                Access::Granted(right) => right,
            };
            let limited = |right: &Arc<Right>| right.columns.is_some() || right.condition.is_some();
            let Some(right) = right.filter(limited) else {
                bytes.push(1);
                continue;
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

    /// Whether `user` reads all `sources` of a view, and of each the same columns and rows as
    /// `creator` did when it created the view.
    pub(crate) fn reads_like(
        &self,
        db: &Database,
        user: UserId,
        sources: &ViewSources,
        creator: &ViewCreator,
    ) -> bool {
        let reads = |source: &RelationId| {
            let of = db.relation_creator(*source);
            matches!(
                self.access(user, *source, of, Action::Select),
                Access::Granted(_)
            )
        };
        self.users.contains_key(&user)
            && sources.0.iter().all(reads)
            && self.view_creator(db, user, sources).rights_hash == creator.rights_hash
    }

    /// Whether `user` may create views.
    pub(crate) fn creates_views(&self, user: UserId) -> bool {
        self.creates(user, Action::CreateView)
    }

    /// `action` is one of those for the database.
    pub(crate) fn creates(&self, user: UserId, action: Action) -> bool {
        let right = self.rights.get(&(user, None, action));
        self.users.contains_key(&user) && right.is_some_and(|right| right.problem.is_none())
    }
}

/// A user that reads the same as the creator of a view, see [`Rights::reads_like`].
pub(crate) struct SameReads {
    user: UserId,
    sources: ViewSources,
    creator: ViewCreator,
    /// The version of the last rights for which this was true.
    checked: AtomicU64,
}

impl SameReads {
    /// Fail if it is not true anymore. `view` is the name of the view.
    pub(crate) fn check(&self, db: &Database, view: &str) -> Result<()> {
        let rights = db.rights().current();
        if self.checked.load(Ordering::Relaxed) == rights.version {
            return Ok(());
        }
        if !rights.reads_like(db, self.user, &self.sources, &self.creator) {
            return Err(rights_changed(view));
        }
        self.checked.store(rights.version, Ordering::Relaxed);
        Ok(())
    }
}

impl Caller<'_> {
    /// Fail unless the user reads the same as the creator of `view`. If it has no right to the view
    /// either, this fails as if there were no such view. A view of the host has no creator, so it is
    /// refused.
    pub(crate) fn reads_like_creator(
        &self,
        db: &Database,
        view: &MaterializedView,
    ) -> Result<SameReads> {
        let id = view.view_id();
        let sources = ViewSources::new(view.table_bindings(), view.source_view_ids());
        let creator = db.view_creator(id);
        if let Some(creator) = creator
            && (self.rights).reads_like(db, self.user, &sources, &creator)
        {
            return Ok(SameReads {
                user: self.user,
                sources,
                creator,
                checked: AtomicU64::new(self.rights.version),
            });
        }
        let creator = creator.map(|creator| creator.user);
        let relation = RelationId::View(id);
        match (self.rights).access(self.user, relation, creator, Action::Select) {
            Access::Hidden => Err(Error::TableNotFound(view.name().into())),
            Access::Granted(_) | Access::Denied => Err(Error::AccessDenied {
                action: "view reader".into(),
                relation: Some(view.name().into()),
            }),
        }
    }

    /// Fail unless the user may create views.
    pub(crate) fn check_create_view(&self) -> Result<()> {
        self.check_creates(Action::CreateView)
    }

    /// Fail unless the user may create tables.
    pub(crate) fn check_create_table(&self) -> Result<()> {
        self.check_creates(Action::CreateTable)
    }

    fn check_creates(&self, action: Action) -> Result<()> {
        if self.rights.creates(self.user, action) {
            return Ok(());
        }
        Err(Error::AccessDenied {
            action: action.name().into(),
            relation: None,
        })
    }

    /// The view `name` if the user created it and may drop it, see [`Self::own`].
    pub(crate) fn droppable(
        &self,
        db: &Database,
        name: &str,
        action: &str,
    ) -> Result<Option<ViewId>> {
        Ok(match self.own(db, name, action)? {
            Some(RelationId::View(id)) => Some(id),
            Some(RelationId::Table(_)) | None => None,
        })
    }

    /// The relation `name` if the user created it, so that it may drop it and change its schema
    /// (UP-7). `None` if there is no such relation that it knows. If it only has rights to the
    /// relation, `action` is denied.
    pub(crate) fn own(
        &self,
        db: &Database,
        name: &str,
        action: &str,
    ) -> Result<Option<RelationId>> {
        let Ok(relation) = db.relation_id(name) else {
            return Ok(None);
        };
        let creator = db.relation_creator(relation);
        if creator == Some(self.user) {
            return Ok(Some(relation));
        }
        match (self.rights).access(self.user, relation, creator, Action::Select) {
            Access::Hidden => Ok(None),
            Access::Granted(_) | Access::Denied => Err(Error::AccessDenied {
                action: action.into(),
                relation: Some(name.into()),
            }),
        }
    }

    /// The table `name`, which the user must have created. Another relation fails like a missing
    /// one, unless the user has rights to it.
    pub(crate) fn own_table(&self, db: &Database, name: &str, action: &str) -> Result<TableId> {
        match self.own(db, name, action)? {
            Some(RelationId::Table(id)) => Ok(id),
            Some(RelationId::View(_)) | None => Err(Error::TableNotFound(name.into())),
        }
    }

    /// The index `name`, which must belong to a table that the user created. It is only known to a
    /// user that reads all its columns, as in `SHOW INDEXES`.
    pub(crate) fn own_index(&self, db: &Database, name: &str, action: &str) -> Result<IndexId> {
        let missing = || Error::IndexNotFound(name.into());
        let def = db.index_by_name(name)?;
        let table = RelationId::Table(def.table_id);
        if db.relation_creator(table) == Some(self.user) {
            return Ok(def.index_id);
        }
        let table = db.relation_name(table).ok_or_else(missing)?;
        if self.can_read_index(db, &table, &def) {
            return Err(Error::AccessDenied {
                action: action.into(),
                relation: Some(table),
            });
        }
        Err(missing())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqlSession;
    use crate::db::DdlCaller;
    use crate::types::{ColumnDef, DataType};

    /// These changes can come between the check of a statement and what it does.
    #[test]
    fn ddl_of_a_user_only_changes_the_table_that_was_checked() {
        let dir = std::env::temp_dir().join(format!("fdb_creator_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, crate::DbConfig::default()).unwrap());
        let mut host = SqlSession::new(Arc::clone(&db));
        let create = "CREATE TABLE t (a BIGINT PRIMARY KEY); CREATE INDEX i ON t (a)";
        host.execute_batch(create).unwrap();
        let (table, index) = (db.table_id("t").unwrap(), db.index_by_name("i").unwrap());
        host.execute_batch(&format!("DROP TABLE t; {create}"))
            .unwrap();

        let dropped = db.drop_index_if("i", Some(index.index_id));
        assert!(matches!(dropped, Err(Error::IndexNotFound(_))));
        let dropped = db.drop_table_as("t", DdlCaller::Local, Some(table));
        assert!(matches!(dropped, Err(Error::TableNotFound(_))));
        assert!(db.table_exists("t") && db.index_exists("i"));

        host.execute_batch("CREATE USER u; GRANT CREATE TABLE ON DATABASE TO u")
            .unwrap();
        let user = db.rights().current().user("u").unwrap();
        let columns = || vec![ColumnDef::new("a", DataType::Int64, true)];
        let create = |name: &str| {
            let caller = DdlCaller::User(user);
            db.create_table_as(name.into(), columns(), Vec::new(), caller)
        };
        create("theirs").unwrap();
        let theirs = RelationId::Table(db.table_id("theirs").unwrap());
        assert_eq!(db.relation_creator(theirs), Some(user));
        for change in ["REVOKE CREATE TABLE ON DATABASE FROM u", "DROP USER u"] {
            host.execute(change).unwrap();
            assert!(matches!(create("late"), Err(Error::RightsChanged(_))));
        }
        assert!(!db.table_exists("late"));
        drop((host, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
