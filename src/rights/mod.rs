//! Users and what they may do.
//!
//! All users and rights are in one immutable [`Rights`], which every change replaces. `store.rs`
//! loads and changes them, `condition.rs` checks the row conditions.

mod condition;
mod store;

use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) use store::RightsStore;
pub use store::{TABLE_NAME, describe_row};

use crate::error::{Error, Result};
use crate::ingest::RelationId;
use crate::types::UserId;

/// What a right allows. The discriminants are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Action {
    Select = 0,
    Insert = 1,
    Update = 2,
    Delete = 3,
    /// The last two apply to the database, the others to a relation.
    CreateTable = 4,
    CreateView = 5,
}

impl Action {
    pub(crate) const ALL: [Self; 6] = [
        Self::Select,
        Self::Insert,
        Self::Update,
        Self::Delete,
        Self::CreateTable,
        Self::CreateView,
    ];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
            Self::CreateTable => "CREATE TABLE",
            Self::CreateView => "CREATE VIEW",
        }
    }

    pub(crate) fn is_for_database(self) -> bool {
        matches!(self, Self::CreateTable | Self::CreateView)
    }
}

/// Every user has at most one right for each relation and action. The relation is `None` for a
/// right to the database.
pub(crate) type RightKey = (UserId, Option<RelationId>, Action);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Right {
    /// Ascending positions, which stay valid because relations only grow at the end. `None` for
    /// all columns, also those added later.
    pub(crate) columns: Option<Vec<u32>>,
    pub(crate) condition: Option<Condition>,
    /// Why the right grants nothing, if something is wrong with it.
    pub(crate) problem: Option<String>,
}

/// Only rows for which the condition is `TRUE` may be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Condition {
    pub(crate) sql: String,
    /// The name of the relation when the condition was written. It stays an alias after a rename.
    pub(crate) relation_name: String,
}

#[derive(Debug, Clone)]
pub(crate) struct Rights {
    /// Incremented by every change since the database was opened.
    pub(crate) version: u64,
    pub(crate) users: BTreeMap<UserId, String>,
    pub(crate) rights: BTreeMap<RightKey, Arc<Right>>,
    /// The ID of the next user. The IDs of dropped users are below it.
    next_user: u32,
}

impl Default for Rights {
    fn default() -> Self {
        Self {
            version: 0,
            users: BTreeMap::new(),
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
}

impl RightsStatement {
    pub(crate) fn tag(&self) -> &'static str {
        match self {
            Self::CreateUser(_) => "CREATE USER",
            Self::DropUser(_) => "DROP USER",
            Self::Grant { .. } => "GRANT",
            Self::Revoke { .. } => "REVOKE",
        }
    }
}
