//! Users and what they may do.
//!
//! All users and rights are in one immutable [`Rights`], which every change replaces. `store.rs`
//! loads and changes them, `condition.rs` checks the row conditions, `policy.rs` decides which
//! rows a user may write, `creator.rs` with which rights a view runs, and `scope.rs` what a
//! subscription of a user copies.

mod condition;
mod creator;
mod errors;
mod policy;
mod scope;
mod store;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) use creator::{
    Creator, SameReads, ViewSources, recording_creators, rights_changed, unbound,
};
pub(crate) use errors::{Call, LastOriginalError, UserErrors, Written};
pub(crate) use policy::{WriteAccess, WritePolicies, WritePolicy, row_condition};
pub use scope::{RestrictedScope, SlotRights};
pub(crate) use store::RightsStore;
pub use store::{TABLE_NAME, describe_row};

use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::udf::FunctionId;
use crate::ingest::RelationId;
use crate::sql::binder::{ReadAccess, has_column};
use crate::sql::ir::MirExpr;
use crate::types::{IndexDef, UserId};

/// What a right allows. The discriminants are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Action {
    Select = 0,
    Insert = 1,
    Update = 2,
    Delete = 3,
    /// Apply to the database.
    CreateTable = 4,
    CreateView = 5,
    /// Applies to a native scalar function.
    Execute = 6,
}

impl Action {
    pub(crate) const ALL: [Self; 7] = [
        Self::Select,
        Self::Insert,
        Self::Update,
        Self::Delete,
        Self::CreateTable,
        Self::CreateView,
        Self::Execute,
    ];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
            Self::CreateTable => "CREATE TABLE",
            Self::CreateView => "CREATE VIEW",
            Self::Execute => "EXECUTE",
        }
    }

    pub(crate) fn is_for_database(self) -> bool {
        matches!(self, Self::CreateTable | Self::CreateView)
    }

    pub(crate) fn is_for_function(self) -> bool {
        matches!(self, Self::Execute)
    }

    pub(crate) fn is_for_relation(self) -> bool {
        !self.is_for_database() && !self.is_for_function()
    }
}

/// Object that a right applies to. Functions have their own namespace and are not ingest relations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RightTarget {
    Database,
    Relation(RelationId),
    Function(FunctionId),
}

/// Every user has at most one right for each target and action.
pub(crate) type RightKey = (UserId, RightTarget, Action);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Right {
    /// Ascending positions, which stay valid because relations only grow at the end. `None` for
    /// all columns, also those added later.
    pub(crate) columns: Option<Vec<u32>>,
    pub(crate) condition: Option<Condition>,
    /// Why the right grants nothing, if something is wrong with it.
    pub(crate) problem: Option<String>,
}

impl Right {
    /// Whether the right covers the column at `position` of the relation.
    fn has_column(&self, position: usize) -> bool {
        has_column(self.columns.as_deref(), position)
    }

    /// The bound condition. The right covers the rows for which it is `TRUE`.
    fn condition(&self) -> Result<Option<Arc<MirExpr>>> {
        let bound = |condition: &Condition| {
            // A right whose condition was not bound has a problem and grants nothing.
            let expr = condition.expr.clone();
            expr.ok_or_else(|| Error::InvalidSchema("a condition is not bound".into()))
        };
        self.condition.as_ref().map(bound).transpose()
    }
}

/// Only rows for which the condition is `TRUE` may be used.
#[derive(Debug, Clone)]
pub(crate) struct Condition {
    pub(crate) sql: String,
    /// The name of the relation when the condition was written. It stays an alias after a rename.
    pub(crate) relation_name: String,
    /// The condition over the columns of the relation, where `ColId(i)` is column `i`. It stays
    /// valid like the positions of columns. `None` until it was bound.
    pub(crate) expr: Option<Arc<MirExpr>>,
}

/// The bound form follows from the text.
impl PartialEq for Condition {
    fn eq(&self, other: &Self) -> bool {
        self.sql == other.sql && self.relation_name == other.relation_name
    }
}

impl Eq for Condition {}

#[derive(Debug, Clone)]
pub(crate) struct Rights {
    /// No other rights in this process have it, also not those of another database or of the same
    /// one after it was opened again. So a program cannot use a target from there. 0 means that
    /// there have never been any users.
    pub(crate) version: u64,
    pub(crate) users: BTreeMap<UserId, String>,
    /// For each user, the version of the first rights with exactly these rights of the user. What was
    /// made for a user stays valid until this changes, see [`RightsStamp`].
    versions: BTreeMap<UserId, u64>,
    pub(crate) rights: BTreeMap<RightKey, Arc<Right>>,
    /// The ID of the next user. The IDs of dropped users are below it.
    next_user: u32,
}

impl Default for Rights {
    fn default() -> Self {
        Self {
            version: 0,
            users: BTreeMap::new(),
            versions: BTreeMap::new(),
            rights: BTreeMap::new(),
            next_user: 1,
        }
    }
}

impl Rights {
    pub(crate) fn user(&self, name: &str) -> Result<UserId> {
        let mut users = self.users.iter();
        let user = users.find(|(_, n)| *n == name).map(|(id, _)| *id);
        user.ok_or_else(|| Error::UserNotFound(name.into()))
    }

    /// The rights of `user`. Those for the same target are next to each other.
    fn of(&self, user: UserId) -> impl Iterator<Item = (&RightKey, &Arc<Right>)> {
        let first = (user, RightTarget::Database, Action::ALL[0]);
        let rights = self.rights.range(first..);
        rights.take_while(move |((owner, _, _), _)| *owner == user)
    }

    /// `None` if there is no such user (anymore).
    pub(crate) fn stamp(&self, user: UserId) -> Option<RightsStamp> {
        let version = *self.versions.get(&user)?;
        Some(RightsStamp { user, version })
    }

    /// Give a new version to the users that `before` does not have with the same rights. Those to the
    /// objects in `gone`, which no longer exist, do not count: whatever used one ends with the
    /// object, and its ID is never used again.
    fn set_versions(&mut self, before: &Self, gone: &BTreeSet<RightTarget>) {
        let version = |(user, name): (&UserId, &String)| {
            let known = before.versions.get(user);
            let left = before
                .of(*user)
                .filter(|((_, target, _), _)| !gone.contains(target));
            let same = before.users.get(user) == Some(name) && left.eq(self.of(*user));
            (
                *user,
                known.copied().filter(|_| same).unwrap_or(self.version),
            )
        };
        self.versions = self.users.iter().map(version).collect();
    }

    /// Whether `user` holds an undamaged `EXECUTE` right on `function`.
    pub(crate) fn can_execute(&self, user: UserId, function: FunctionId) -> bool {
        self.users.contains_key(&user)
            && self
                .rights
                .get(&(user, RightTarget::Function(function), Action::Execute))
                .is_some_and(|right| right.problem.is_none())
    }

    /// What `user` may do to `relation`. Its creator may do everything (UP-6).
    fn access(
        &self,
        user: UserId,
        relation: RelationId,
        creator: Option<UserId>,
        action: Action,
    ) -> Access {
        if creator == Some(user) {
            return Access::Granted(None);
        }
        let right = |action| {
            let right = self
                .rights
                .get(&(user, RightTarget::Relation(relation), action));
            right.filter(|right| right.problem.is_none())
        };
        if let Some(right) = right(action) {
            return Access::Granted(Some(Arc::clone(right)));
        }
        if Action::ALL
            .into_iter()
            .filter(|action| action.is_for_relation())
            .any(|action| right(action).is_some())
        {
            Access::Denied
        } else {
            Access::Hidden
        }
    }
}

enum Access {
    /// Without a right, there is no limit.
    Granted(Option<Arc<Right>>),
    /// The user has another right to the relation, so it may know that it exists.
    Denied,
    Hidden,
}

/// The user that a session or a source works for. A new user with the same name is somebody else.
#[derive(Debug, Clone)]
pub(crate) struct NamedUser {
    pub(crate) id: UserId,
    pub(crate) name: String,
}

impl NamedUser {
    pub(crate) fn find(db: &Database, name: &str) -> Result<Self> {
        Ok(Self {
            id: db.rights().current().user(name)?,
            name: name.into(),
        })
    }

    /// The rights of now. Fails if the user was dropped.
    pub(crate) fn rights(&self, db: &Database) -> Result<Arc<Rights>> {
        let rights = db.rights().current();
        if !rights.users.contains_key(&self.id) {
            return Err(Error::UserNotFound(self.name.clone()));
        }
        Ok(rights)
    }
}

/// A user and the rights that apply to one call.
#[derive(Clone, Copy)]
pub(crate) struct Caller<'a> {
    pub(crate) user: UserId,
    pub(crate) rights: &'a Rights,
}

/// A user that something was made for or with whose rights a view was bound, and the version of the
/// rights of this user. It stays valid if only the rights of others change, and no stamp is valid
/// for two different states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RightsStamp {
    pub(crate) user: UserId,
    pub(crate) version: u64,
}

/// The right of a user to read one relation. The binder gets a [`ReadAccess`].
pub(crate) struct ReadRight {
    pub(crate) relation: RelationId,
    /// `None` if the user may read everything.
    right: Option<Arc<Right>>,
}

impl ReadRight {
    fn access(&self) -> Result<ReadAccess> {
        Ok(ReadAccess {
            relation: self.relation,
            columns: self.right.as_ref().and_then(|right| right.columns.clone()),
            condition: self.condition()?,
        })
    }

    pub(crate) fn shows_column(&self, position: usize) -> bool {
        let right = self.right.as_ref();
        right.is_none_or(|right| right.has_column(position))
    }

    /// The rows for which this is `TRUE` are readable.
    pub(crate) fn condition(&self) -> Result<Option<Arc<MirExpr>>> {
        let right = self.right.as_ref();
        Ok(right.map(|right| right.condition()).transpose()?.flatten())
    }

    pub(crate) fn right(&self) -> Option<&Right> {
        self.right.as_deref()
    }
}

impl Caller<'_> {
    pub(crate) fn stamp(&self) -> RightsStamp {
        let stamp = self.rights.stamp(self.user);
        // Without the user, it never matches.
        stamp.unwrap_or(RightsStamp {
            user: self.user,
            version: 0,
        })
    }

    /// How the user reads the permanent relation `name`. A hidden relation fails like a missing
    /// one.
    pub(crate) fn read(&self, db: &Database, name: &str) -> Result<ReadAccess> {
        self.read_right(db, name)?.access()
    }

    pub(crate) fn read_right(&self, db: &Database, name: &str) -> Result<ReadRight> {
        let relation = db.relation_id(name)?;
        let creator = db.relation_creator(relation);
        match (self.rights).access(self.user, relation, creator, Action::Select) {
            Access::Granted(right) => Ok(ReadRight { relation, right }),
            Access::Denied => Err(Error::AccessDenied {
                action: Action::Select.name().into(),
                relation: Some(name.into()),
            }),
            Access::Hidden => Err(Error::TableNotFound(name.into())),
        }
    }

    pub(crate) fn can_execute(&self, function: FunctionId) -> bool {
        self.rights.can_execute(self.user, function)
    }

    pub(crate) fn can_read(&self, db: &Database, name: &str) -> bool {
        self.read_right(db, name).is_ok()
    }

    /// Whether the user reads all columns of an index on `table`.
    pub(crate) fn can_read_index(&self, db: &Database, table: &str, def: &IndexDef) -> bool {
        self.read_right(db, table).is_ok_and(|access| {
            access.relation == RelationId::Table(def.table_id)
                && def.column_indices.iter().all(|&c| access.shows_column(c))
        })
    }
}

/// Grants of a user on one permanent table or view, passed to [`Database::set_user_grants`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableGrantSpec {
    /// Permanent table or view name.
    pub relation: String,
    /// Actions to grant on `relation`, each optionally limited to a list of column names.
    pub actions: Vec<(Action, Option<Vec<String>>)>,
    /// Optional SQL row predicate expression, parsed strictly as a single expression rather than
    /// spliced into a `GRANT` statement.
    pub condition: Option<String>,
}

/// A statement that changes users or rights. Names and conditions are not checked yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RightsStatement {
    CreateUser(String),
    DropUser(String),
    Grant {
        /// Each action once, with the columns that it is limited to.
        actions: Vec<(Action, Option<Vec<String>>)>,
        /// `None` for the database.
        relation: Option<String>,
        user: String,
        condition: Option<String>,
    },
    Revoke {
        actions: Vec<Action>,
        relation: Option<String>,
        user: String,
    },
    GrantFunction {
        function: String,
        user: String,
    },
    RevokeFunction {
        function: String,
        user: String,
    },
}

impl RightsStatement {
    pub(crate) fn tag(&self) -> &'static str {
        match self {
            Self::CreateUser(_) => "CREATE USER",
            Self::DropUser(_) => "DROP USER",
            Self::Grant { .. } | Self::GrantFunction { .. } => "GRANT",
            Self::Revoke { .. } | Self::RevokeFunction { .. } => "REVOKE",
        }
    }
}
