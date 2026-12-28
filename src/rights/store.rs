//! Loading and changing users and rights.
//!
//! They are the rows of [`TableId::RIGHTS`], a system table that is created on first use. Every
//! user and every right is one row, and one more row holds the ID of the next user: without it,
//! the ID of a dropped user could be used again.
//!
//! A row that makes no sense grants nothing. It never keeps a database from opening.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use super::{
    Action, Condition, Right, RightKey, RightTarget, Rights, RightsStamp, RightsStatement,
    TableGrantSpec, condition,
};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::exec::udf::FunctionId;
use crate::ingest::RelationId;
use crate::sql::binder::parse_rights_statement;
use crate::sql::types::ColumnMeta;
use crate::sql::views::view_columns;
use crate::types::{ColumnDef, DataType, RowId, TableId, TableSchema, UserId, Value, ViewId};
use crate::udf::{MAX_FUNCTION_ID, normalize_function_name};

/// The name of the table in the catalog. No statement finds it.
pub const TABLE_NAME: &str = "fdb_rights";

const NEXT_USER: i64 = 0;
const USER: i64 = 1;
const RIGHT: i64 = 2;

const VIEW_NOT_LOADED: &str = "the materialized view is not loaded";

/// The users and rights of a database.
#[derive(Default)]
pub(crate) struct RightsStore {
    /// Replaced as a whole.
    current: RwLock<Arc<Rights>>,
    /// Locked during a change, also while conditions are bound. A relation that is dropped
    /// meanwhile loses its rights afterwards. Lock order: this lock, then the locks of DDL.
    stored: Mutex<Stored>,
    /// Users that a change is about to drop. Nobody may create a view over one of theirs anymore.
    dropping: Mutex<Vec<UserId>>,
}

/// What the table holds.
#[derive(Default)]
struct Stored {
    rights: Arc<Rights>,
    /// More than one row only after damage.
    rows: BTreeMap<RowKey, Vec<RowId>>,
    /// Nobody knows what the table holds, for this reason.
    unknown: Option<String>,
    /// Some rows could not be read, so a user can be missing that was never dropped.
    damaged: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RowKey {
    NextUser,
    User(UserId),
    Right(RightKey),
}

impl RowKey {
    /// Rights to an in-memory view end with the view, at the latest when the database closes.
    fn is_stored(&self) -> bool {
        !matches!(
            self,
            Self::Right((_, RightTarget::Relation(RelationId::View(id)), _)) if id.is_in_memory()
        )
    }
}

/// The locks protect values that are replaced as a whole or marked as unknown before a change, so
/// a panic leaves nothing half done.
fn lock(stored: &Mutex<Stored>) -> MutexGuard<'_, Stored> {
    stored.lock().unwrap_or_else(|e| e.into_inner())
}

impl RightsStore {
    pub(crate) fn current(&self) -> Arc<Rights> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    #[cfg(test)]
    pub(crate) fn version(&self) -> u64 {
        self.current().version
    }

    /// Whether these users still exist and still have the same rights.
    pub(crate) fn are_unchanged<'a>(
        &self,
        stamps: impl IntoIterator<Item = &'a RightsStamp>,
    ) -> bool {
        let mut stamps = stamps.into_iter().peekable();
        // Most statements depend on nobody's.
        if stamps.peek().is_none() {
            return true;
        }
        let current = self.current.read().unwrap_or_else(|e| e.into_inner());
        stamps.all(|stamp| current.stamp(stamp.user) == Some(*stamp))
    }

    /// Whether a change is about to drop this user. `None` is the host.
    pub(crate) fn is_being_dropped(&self, user: Option<UserId>) -> bool {
        let dropping = self.dropping.lock().unwrap_or_else(|e| e.into_inner());
        user.is_some_and(|user| dropping.contains(&user))
    }

    fn set_dropping(&self, users: Vec<UserId>) {
        *self.dropping.lock().unwrap_or_else(|e| e.into_inner()) = users;
    }

    #[cfg(test)]
    pub(crate) fn user_id(&self, name: &str) -> Option<u32> {
        self.current().user(name).ok().map(|id| id.0)
    }

    /// The number of rights.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.current().rights.len()
    }

    /// Put `rights` into effect unless nothing changed. They have no rights to `gone`, the objects
    /// that no longer exist. Returns the new rights and `(user, min_valid_version)` pairs for every
    /// user whose rights changed or who was dropped (`u64::MAX`).
    fn replace(
        &self,
        mut rights: Rights,
        gone: &BTreeSet<RightTarget>,
    ) -> (Arc<Rights>, Vec<(UserId, u64)>) {
        let mut current = self.current.write().unwrap_or_else(|e| e.into_inner());
        let mut changed = Vec::new();
        if current.next_user != rights.next_user
            || current.users != rights.users
            || current.rights != rights.rights
        {
            static LAST: AtomicU64 = AtomicU64::new(0);
            rights.version = LAST.fetch_add(1, Ordering::Relaxed) + 1;
            rights.set_versions(&current, gone);
            for (&user, &old_ver) in &current.versions {
                match rights.versions.get(&user) {
                    None => changed.push((user, u64::MAX)),
                    Some(&new_ver) if new_ver != old_ver => changed.push((user, new_ver)),
                    Some(_) => {}
                }
            }
            *current = Arc::new(rights);
        }
        (Arc::clone(&current), changed)
    }
}

fn unreadable(reason: &str) -> Error {
    Error::InvalidSchema(format!("table of users and rights: {reason}"))
}

fn schema() -> TableSchema {
    let column = |name: &str, ty, nullable| ColumnDef::new(name, ty, nullable);
    TableSchema {
        table_id: TableId::RIGHTS,
        name: TABLE_NAME.into(),
        version: 1,
        columns: vec![
            column("kind", DataType::Int64, false),
            column("user_id", DataType::Int64, false),
            column("name", DataType::VarChar, true),
            column("relation_kind", DataType::Int64, true),
            column("relation_id", DataType::Int64, true),
            column("action", DataType::Int64, true),
            column("columns", DataType::VarBytes, true),
            column("condition", DataType::VarChar, true),
        ],
    }
}

/// A row of the table.
enum StoredRow {
    /// Holds the ID.
    NextUser(u32),
    User(UserId, String),
    /// The names of the columns are not checked yet, nor is the condition.
    Right(RightKey, Right),
}

fn encode_user(id: UserId, name: &str) -> Vec<Value> {
    let mut row = vec![
        Value::Int64(USER),
        Value::Int64(id.0.into()),
        Value::VarChar(name.into()),
    ];
    row.resize(8, Value::Null);
    row
}

fn encode_next_user(id: u32) -> Vec<Value> {
    let mut row = vec![Value::Int64(NEXT_USER), Value::Int64(id.into())];
    row.resize(8, Value::Null);
    row
}

fn encode_right((user, target, action): RightKey, right: &Right) -> Vec<Value> {
    let (kind, id) = match target {
        RightTarget::Database => (Value::Null, Value::Null),
        RightTarget::Relation(RelationId::Table(id)) => {
            (Value::Int64(0), Value::Int64(id.0.into()))
        }
        RightTarget::Relation(RelationId::View(id)) => (Value::Int64(1), Value::Int64(id.0.into())),
        RightTarget::Function(id) => (Value::Int64(2), Value::Int64(id.0 as i64)),
    };
    let columns = right.columns.as_ref().map(|columns| {
        let bytes = columns.iter().flat_map(|c| c.to_le_bytes()).collect();
        Value::VarBytes(bytes)
    });
    let (name, sql) = right.condition.as_ref().map_or_else(
        || (Value::Null, Value::Null),
        |c| {
            let name = Value::VarChar(c.relation_name.clone());
            (name, Value::VarChar(c.sql.clone()))
        },
    );
    vec![
        Value::Int64(RIGHT),
        Value::Int64(user.0.into()),
        name,
        kind,
        id,
        Value::Int64(action as i64),
        columns.unwrap_or(Value::Null),
        sql,
    ]
}

/// `None` if the row does not even say what it is about.
fn decode(row: &[Value]) -> Option<StoredRow> {
    let id = |value: &Value| match value {
        Value::Int64(id) => u32::try_from(*id).ok().filter(|id| *id != 0),
        _ => None,
    };
    let func_id = |value: &Value| match value {
        Value::Int64(id) if *id > 0 && (*id as u64) <= MAX_FUNCTION_ID => Some(*id as u64),
        _ => None,
    };
    let [
        Value::Int64(row_kind),
        user,
        name,
        kind,
        relation,
        action,
        columns,
        sql,
    ] = row
    else {
        return None;
    };
    let user = id(user)?;
    match (*row_kind, name) {
        (NEXT_USER, _) => return Some(StoredRow::NextUser(user)),
        (USER, Value::VarChar(name)) if !name.is_empty() => {
            return Some(StoredRow::User(UserId(user), name.clone()));
        }
        (RIGHT, _) => {}
        _ => return None,
    }
    let target = match kind {
        Value::Null => RightTarget::Database,
        Value::Int64(0) => RightTarget::Relation(RelationId::Table(TableId(id(relation)?))),
        Value::Int64(1) => RightTarget::Relation(RelationId::View(ViewId(id(relation)?))),
        Value::Int64(2) => RightTarget::Function(FunctionId(func_id(relation)?)),
        _ => return None,
    };
    let Value::Int64(action) = action else {
        return None;
    };
    let action = Action::ALL.into_iter().find(|a| *a as i64 == *action)?;
    let matches_scope = match target {
        RightTarget::Database => action.is_for_database(),
        RightTarget::Relation(_) => action.is_for_relation(),
        RightTarget::Function(_) => action.is_for_function(),
    };
    if !matches_scope {
        return None;
    }
    let mut damaged = false;
    let columns = match columns {
        Value::Null => None,
        Value::VarBytes(bytes) => {
            let (positions, rest) = bytes.as_chunks::<4>();
            let positions: Vec<_> = positions.iter().map(|p| u32::from_le_bytes(*p)).collect();
            damaged |= positions.is_empty()
                || !rest.is_empty()
                || !positions.is_sorted_by(|a, b| a < b)
                || action == Action::Delete;
            Some(positions)
        }
        _ => {
            damaged = true;
            None
        }
    };
    let condition = match (name, sql) {
        (Value::Null, Value::Null) => None,
        (Value::VarChar(name), Value::VarChar(sql)) => Some(Condition {
            sql: sql.clone(),
            relation_name: name.clone(),
            expr: None,
        }),
        _ => {
            damaged = true;
            None
        }
    };
    damaged |=
        !matches!(target, RightTarget::Relation(_)) && (columns.is_some() || condition.is_some());
    let right = Right {
        columns,
        condition,
        problem: damaged.then(|| "the stored right is damaged".into()),
    };
    Some(StoredRow::Right((UserId(user), target, action), right))
}

/// What `pax-inspect` prints about a row of the table.
pub fn describe_row(row: &[Value]) -> String {
    let (key, right) = match decode(row) {
        None => return "damaged row".into(),
        Some(StoredRow::NextUser(id)) => return format!("next user ID {id}"),
        Some(StoredRow::User(id, name)) => return format!("user '{name}' (id={})", id.0),
        Some(StoredRow::Right(key, right)) => (key, right),
    };
    let (user, target, action) = key;
    let mut text = format!("user {} may {}", user.0, action.name());
    if let Some(columns) = right.columns {
        text += &format!(" columns {columns:?}");
    }
    text += &match target {
        RightTarget::Database => String::new(),
        RightTarget::Relation(RelationId::Table(id)) => format!(" on table {}", id.0),
        RightTarget::Relation(RelationId::View(id)) => format!(" on view {}", id.0),
        RightTarget::Function(id) => format!(" on function {}", id.0),
    };
    if let Some(condition) = right.condition {
        text += &format!(" where {} [{}]", condition.sql, condition.relation_name);
    }
    if let Some(problem) = right.problem {
        text += &format!(" ({problem})");
    }
    text
}

/// One row of `SHOW GRANTS`.
pub(crate) struct GrantInfo {
    pub(crate) user: String,
    /// `None` for the database.
    pub(crate) relation: Option<String>,
    pub(crate) action: Action,
    /// `None` for all.
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) condition: Option<String>,
    pub(crate) problem: Option<String>,
}

impl Database {
    /// Run `CREATE USER`, `DROP USER`, `GRANT` and `REVOKE` statements as one change. If one
    /// fails, none applies.
    ///
    /// When this returns, the change is durable, also if `sync_on_commit` is off. It applies to
    /// every later call, also in a transaction that is already open.
    ///
    /// A materialized view that a user created contains what this user could read. If a change
    /// affects that, it drops the view, its durable slots and all materialized views above it.
    /// Their readers get [`Error::RightsChanged`]. `DROP USER` also drops the views of the user, and
    /// fails if somebody else has a view over one of them.
    ///
    /// After [`Error::CommitOutcomeUnknown`] or a failure to sync the log, the old rights stay
    /// in effect and further changes are refused. Reopening the database shows whether the change
    /// was stored.
    pub fn change_rights(&self, statements: &[&str]) -> Result<()> {
        let statements = statements.iter().map(|sql| parse_rights_statement(sql));
        self.apply_rights_statements(&statements.collect::<Result<Vec<_>>>()?)
    }

    /// Apply structured [`RightsStatement`] values as one durable, atomic change, without parsing
    /// `GRANT`/`REVOKE`/`CREATE USER`/`DROP USER` SQL strings.
    ///
    /// Semantics and durability match [`Self::change_rights`]. Any `condition` on a `Grant` is
    /// still parsed strictly as a single row-predicate expression.
    pub fn apply_rights(&self, statements: &[RightsStatement]) -> Result<()> {
        self.apply_rights_statements(statements)
    }

    /// Atomically replace all grants of `user` with `database_actions` and `grants`, creating
    /// `user` if it does not yet exist.
    ///
    /// If the resulting set of rights for `user` is identical to before, the user's rights stamp
    /// stays unchanged and existing materialized views are kept. Otherwise, any view whose source
    /// rights changed is dropped, matching [`Self::change_rights`]. Each [`TableGrantSpec`] may
    /// target a distinct `(relation, action)` pair; its `condition` is parsed strictly as a single
    /// row-predicate expression and never spliced into SQL.
    pub fn set_user_grants(
        &self,
        user: &str,
        database_actions: &[Action],
        grants: &[TableGrantSpec],
    ) -> Result<()> {
        if user.is_empty() {
            return Err(Error::SqlPlan("user name cannot be empty".into()));
        }
        let mut stored = lock(&self.rights().stored);
        stored.check_known()?;
        let before = self.rights().current();
        let mut rights = Rights::clone(&before);
        let gone = self.forget_dropped(&mut rights);
        crate::stack::preparing(self.memory_manager(), || {
            let user_id = match rights.user(user) {
                Ok(id) => id,
                Err(Error::UserNotFound(_)) => {
                    let id = rights.next_user;
                    rights.next_user = id
                        .checked_add(1)
                        .ok_or_else(|| Error::SqlPlan("user IDs are exhausted".into()))?;
                    let uid = UserId(id);
                    rights.users.insert(uid, user.to_string());
                    uid
                }
                Err(err) => return Err(err),
            };
            rights.rights.retain(|(owner, _, _), _| *owner != user_id);
            if !database_actions.is_empty() {
                validate_actions(database_actions.iter().copied(), true)?;
                for &action in database_actions {
                    let right = Right {
                        columns: None,
                        condition: None,
                        problem: None,
                    };
                    rights
                        .rights
                        .insert((user_id, RightTarget::Database, action), Arc::new(right));
                }
            }
            let mut seen_grants = BTreeSet::new();
            for spec in grants {
                validate_grant_actions(&spec.actions, false)?;
                let id = self.relation_id(&spec.relation)?;
                let all = self
                    .relation_columns(id)
                    .ok_or_else(|| Error::TableNotFound(spec.relation.clone()))?;
                let condition = match &spec.condition {
                    Some(sql) => {
                        let mut condition = Condition {
                            sql: sql.clone(),
                            relation_name: spec.relation.clone(),
                            expr: None,
                        };
                        condition.expr = Some(Arc::new(condition::bind(&condition, &all)?));
                        Some(condition)
                    }
                    None => None,
                };
                for (action, columns) in &spec.actions {
                    if !seen_grants.insert((id, *action)) {
                        return Err(Error::SqlPlan(format!(
                            "{} on '{}' is listed twice",
                            action.name(),
                            spec.relation
                        )));
                    }
                    let right = Right {
                        columns: columns
                            .as_ref()
                            .map(|names| positions(names, &all))
                            .transpose()?,
                        condition: condition.clone(),
                        problem: None,
                    };
                    rights.rights.insert(
                        (user_id, RightTarget::Relation(id), *action),
                        Arc::new(right),
                    );
                }
            }
            Ok(())
        })?;
        self.store_rights(&mut stored, &rights)?;
        self.replace_rights(rights, &gone);
        if self.drop_views_without_rights() {
            self.forget_rights_to_dropped(&mut stored);
        }
        Ok(())
    }

    fn replace_rights(&self, rights: Rights, gone: &BTreeSet<RightTarget>) -> Arc<Rights> {
        let (published, changed) = self.rights().replace(rights, gone);
        if !changed.is_empty()
            && self.udf_runtime().is_enabled()
            && !self.function_snapshot().is_empty()
        {
            self.udf_runtime().invalidate_user_rights(&changed);
        }
        published
    }

    pub(crate) fn apply_rights_statements(&self, statements: &[RightsStatement]) -> Result<()> {
        let mut stored = lock(&self.rights().stored);
        stored.check_known()?;
        let before = self.rights().current();
        let mut rights = Rights::clone(&before);
        let gone = self.forget_dropped(&mut rights);
        crate::stack::preparing(self.memory_manager(), || {
            let mut statements = statements.iter();
            statements.try_for_each(|statement| self.apply(&mut rights, statement))
        })?;
        struct Dropping<'a>(&'a RightsStore);
        impl Drop for Dropping<'_> {
            fn drop(&mut self) {
                self.0.set_dropping(Vec::new());
            }
        }
        let mut dropped = before.users.keys().copied().collect::<Vec<_>>();
        dropped.retain(|user| !rights.users.contains_key(user));
        // First, so that no such view appears after the check.
        self.rights().set_dropping(dropped.clone());
        let _dropping = Dropping(self.rights());
        if !dropped.is_empty()
            && let Some((view, below)) = self.view_over_views_of(&dropped)
        {
            return Err(Error::SqlExec(format!(
                "cannot drop the user who created view '{below}' because view '{view}' of somebody \
                 else depends on it"
            )));
        }
        #[cfg(test)]
        self.run_test_rights_hook("users checked");
        self.store_rights(&mut stored, &rights)?;
        self.replace_rights(rights, &gone);
        #[cfg(test)]
        self.run_test_rights_hook("rights replaced");
        if self.drop_views_without_rights() {
            self.forget_rights_to_dropped(&mut stored);
        }
        Ok(())
    }

    /// Change `rights` in memory.
    fn apply(&self, rights: &mut Rights, statement: &RightsStatement) -> Result<()> {
        match statement {
            RightsStatement::CreateUser(name) => {
                if name.is_empty() {
                    return Err(Error::SqlPlan("user name cannot be empty".into()));
                }
                if rights.user(name).is_ok() {
                    return Err(Error::SqlPlan(format!("user '{name}' already exists")));
                }
                let id = rights.next_user;
                rights.next_user = id
                    .checked_add(1)
                    .ok_or_else(|| Error::SqlPlan("user IDs are exhausted".into()))?;
                rights.users.insert(UserId(id), name.clone());
            }
            RightsStatement::DropUser(name) => {
                let user = rights.user(name)?;
                rights.users.remove(&user);
                rights.rights.retain(|(owner, _, _), _| *owner != user);
            }
            RightsStatement::Grant {
                actions,
                relation,
                user,
                condition,
            } => {
                validate_grant_actions(actions, relation.is_none())?;
                if relation.is_none() && condition.is_some() {
                    return Err(Error::SqlPlan(
                        "a right to the database cannot have a condition".into(),
                    ));
                }
                let user = rights.user(user)?;
                let (relation, all) = match relation {
                    Some(name) => {
                        let id = self.relation_id(name)?;
                        let columns = self.relation_columns(id);
                        let columns = columns.ok_or_else(|| Error::TableNotFound(name.clone()))?;
                        (Some((id, name)), columns)
                    }
                    None => (None, Vec::new()),
                };
                let condition = match (condition, relation) {
                    (Some(sql), Some((_, name))) => {
                        let mut condition = Condition {
                            sql: sql.clone(),
                            relation_name: name.clone(),
                            expr: None,
                        };
                        condition.expr = Some(Arc::new(condition::bind(&condition, &all)?));
                        Some(condition)
                    }
                    _ => None,
                };
                for (action, columns) in actions {
                    let columns = columns.as_ref();
                    let right = Right {
                        columns: columns.map(|names| positions(names, &all)).transpose()?,
                        condition: condition.clone(),
                        problem: None,
                    };
                    let target = match relation {
                        Some((id, _)) => RightTarget::Relation(id),
                        None => RightTarget::Database,
                    };
                    rights
                        .rights
                        .insert((user, target, *action), Arc::new(right));
                }
            }
            RightsStatement::Revoke {
                actions,
                relation,
                user,
            } => {
                if actions.is_empty() {
                    return Err(Error::SqlPlan("REVOKE requires at least one action".into()));
                }
                validate_actions(actions.iter().copied(), relation.is_none())?;
                let user = rights.user(user)?;
                let target = match relation.as_ref() {
                    Some(name) => RightTarget::Relation(self.relation_id(name)?),
                    None => RightTarget::Database,
                };
                for action in actions {
                    rights.rights.remove(&(user, target, *action));
                }
            }
            RightsStatement::GrantFunction { function, user } => {
                let user = rights.user(user)?;
                let name = normalize_function_name(function)?;
                let snap = self.function_snapshot();
                let def = snap
                    .get_by_name(&name)
                    .filter(|d| !self.functions().is_being_dropped(d.id))
                    .ok_or_else(|| Error::SqlPlan(format!("function '{name}' does not exist")))?;
                let right = Right {
                    columns: None,
                    condition: None,
                    problem: None,
                };
                rights.rights.insert(
                    (user, RightTarget::Function(def.id), Action::Execute),
                    Arc::new(right),
                );
            }
            RightsStatement::RevokeFunction { function, user } => {
                let user = rights.user(user)?;
                let name = normalize_function_name(function)?;
                let snap = self.function_snapshot();
                let def = snap
                    .get_by_name(&name)
                    .ok_or_else(|| Error::SqlPlan(format!("function '{name}' does not exist")))?;
                rights
                    .rights
                    .remove(&(user, RightTarget::Function(def.id), Action::Execute));
            }
        }
        Ok(())
    }

    /// Make the table hold `rights`, durably. If this fails, it still holds the old rights, unless
    /// `stored` is marked as unknown.
    fn store_rights(&self, stored: &mut Stored, rights: &Rights) -> Result<()> {
        let old = Arc::clone(&stored.rights);
        let deleted: Vec<RowKey> = (stored.rows.keys().copied())
            .filter(|key| match key {
                RowKey::NextUser => rights.next_user != old.next_user,
                RowKey::User(id) => match (rights.users.get(id), old.users.get(id)) {
                    (Some(new), Some(old)) => new != old,
                    _ => true,
                },
                RowKey::Right(key) => match (rights.rights.get(key), old.rights.get(key)) {
                    (Some(new), Some(old)) => new != old,
                    _ => true,
                },
            })
            .collect();
        let mut inserted = Vec::new();
        let mut insert = |key: RowKey, row: &dyn Fn() -> Vec<Value>| {
            let missing = !stored.rows.contains_key(&key) || deleted.binary_search(&key).is_ok();
            if missing && key.is_stored() {
                inserted.push((key, row()));
            }
        };
        if !rights.users.is_empty() || rights.next_user != 1 {
            insert(RowKey::NextUser, &|| encode_next_user(rights.next_user));
        }
        for (&id, name) in &rights.users {
            insert(RowKey::User(id), &|| encode_user(id, name));
        }
        for (&key, right) in &rights.rights {
            insert(RowKey::Right(key), &|| encode_right(key, right));
        }
        if deleted.is_empty() && inserted.is_empty() {
            return Ok(());
        }
        if !self.system_table_exists(TableId::RIGHTS) {
            self.create_system_table(schema())?;
        }

        let mut txn = self.begin_txn();
        for row_id in deleted.iter().flat_map(|key| &stored.rows[key]) {
            if !txn.delete_system(TableId::RIGHTS, *row_id)? {
                return Err(unreadable("a stored row disappeared"));
            }
        }
        let mut rows = Vec::with_capacity(inserted.len());
        for (key, row) in inserted {
            rows.push((key, txn.insert_system(TableId::RIGHTS, row)?));
        }
        // Stays if the commit panics.
        stored.unknown = Some("a change was interrupted, reopen the database".into());
        match txn.commit() {
            Ok(_) | Err(Error::CommittedWithDegradedCdc { .. }) => {}
            Err(err) => {
                if !matches!(err, Error::CommitOutcomeUnknown { .. }) {
                    stored.unknown = None;
                }
                return Err(err);
            }
        }
        // Also if commits do not wait for it.
        self.sync_commits()?;
        stored.unknown = None;
        for key in &deleted {
            stored.rows.remove(key);
        }
        let rows = rows.into_iter().map(|(key, row_id)| (key, vec![row_id]));
        stored.rows.extend(rows);
        stored.rights = Arc::new(rights.clone());
        Ok(())
    }

    /// Remove the rights to relations that no longer exist. Call without any DDL lock.
    ///
    /// An error is not reported, because the relation is gone in any case. Its ID is never used
    /// again, so what stays in the table is harmless, and the next change removes it.
    pub(crate) fn remove_rights_to_dropped(&self) {
        self.forget_rights_to_dropped(&mut lock(&self.rights().stored));
    }

    fn forget_rights_to_dropped(&self, stored: &mut Stored) {
        let mut rights = Rights::clone(&self.rights().current());
        let gone = self.forget_dropped(&mut rights);
        let rights = self.replace_rights(rights, &gone);
        if stored.check_known().is_ok() {
            let _ = self.store_rights(stored, &rights);
        }
    }

    /// Returns the dropped relations and functions whose rights were removed.
    fn forget_dropped(&self, rights: &mut Rights) -> BTreeSet<RightTarget> {
        let functions = self.function_snapshot();
        let mut last = (RightTarget::Database, true);
        let mut gone = BTreeSet::new();
        rights.rights.retain(|(_, target, _), _| {
            if last.0 != *target {
                let exists = match *target {
                    RightTarget::Database => true,
                    RightTarget::Relation(id) => self.relation_name(id).is_some(),
                    RightTarget::Function(id) => functions.get_by_id(id).is_some(),
                };
                last = (*target, exists);
                if !exists {
                    gone.insert(*target);
                }
            }
            last.1
        });
        gone
    }

    /// Read users and rights. Those to materialized views, and to relations that no longer exist,
    /// grant nothing before [`Self::finish_loading_rights`] binds or removes them.
    pub(crate) fn load_rights(&self) -> Result<()> {
        if !self.system_table_exists(TableId::RIGHTS) {
            return Ok(());
        }
        let mut stored = lock(&self.rights().stored);
        let txn = self.begin_txn();
        let row_ids = match txn.system_row_ids(TableId::RIGHTS) {
            Err(err @ (Error::CorruptPage { .. } | Error::InvalidSchema(_))) => {
                stored.unknown = Some(err.to_string());
                return Ok(());
            }
            row_ids => row_ids?,
        };
        let mut rights = Rights::default();
        for row_id in row_ids {
            let row = match txn.get_system(TableId::RIGHTS, row_id) {
                Err(Error::CorruptPage { .. } | Error::InvalidSchema(_)) => {
                    stored.damaged = true;
                    continue;
                }
                row => row?,
            };
            let Some(row) = row.and_then(|row| decode(&row.values)) else {
                stored.damaged = true;
                continue;
            };
            let (key, user) = match row {
                StoredRow::NextUser(id) => {
                    rights.next_user = rights.next_user.max(id);
                    (RowKey::NextUser, None)
                }
                StoredRow::User(id, name) => {
                    if rights.user(&name).is_err() {
                        rights.users.entry(id).or_insert(name);
                    }
                    (RowKey::User(id), Some(id))
                }
                StoredRow::Right(key, mut right) => {
                    if rights.rights.contains_key(&key) {
                        right.problem = Some("the right is stored twice".into());
                    }
                    rights.rights.insert(key, Arc::new(right));
                    (RowKey::Right(key), Some(key.0))
                }
            };
            // In case the counter is damaged.
            if let Some(id) = user {
                rights.next_user = rights.next_user.max(id.0.saturating_add(1));
            }
            stored.rows.entry(key).or_default().push(row_id);
        }
        rights.next_user = rights.next_user.max(self.max_creator().saturating_add(1));
        drop(txn);

        let users = &rights.users;
        rights
            .rights
            .retain(|(user, ..), _| users.contains_key(user));
        self.check_loaded(&mut rights, |_, _| true);
        stored.rights = Arc::new(rights.clone());
        let _ = self.rights().replace(rights, &BTreeSet::new());
        Ok(())
    }

    /// Whether every user that exists was loaded.
    pub(crate) fn knows_all_users(&self) -> bool {
        let stored = lock(&self.rights().stored);
        stored.unknown.is_none() && !stored.damaged
    }

    /// Bind the rights to a materialized view that was just registered, so that the views above it
    /// can be restored with them.
    pub(crate) fn load_rights_to(&self, view: ViewId) {
        let mut stored = lock(&self.rights().stored);
        let mut rights = Rights::clone(&self.rights().current());
        self.check_loaded(&mut rights, |relation, right| {
            relation == RelationId::View(view) && right.problem.as_deref() == Some(VIEW_NOT_LOADED)
        });
        stored.rights = self.rights().replace(rights, &BTreeSet::new()).0;
    }

    /// The part of [`Self::load_rights`] that needs the materialized views.
    pub(crate) fn finish_loading_rights(&self) {
        let mut stored = lock(&self.rights().stored);
        let mut rights = Rights::clone(&self.rights().current());
        self.check_loaded(&mut rights, |_, right| {
            right.problem.as_deref() == Some(VIEW_NOT_LOADED)
        });
        stored.rights = self.rights().replace(rights, &BTreeSet::new()).0;
        if self.system_table_exists(TableId::RIGHTS) && stored.check_known().is_ok() {
            // Later changes reuse the space of deleted rows once a page is full.
            let _ = self.vacuum_system_table(TableId::RIGHTS);
        }
        drop(stored);
        self.remove_rights_to_dropped();
    }

    /// Set the problems of the rights that `select` accepts.
    fn check_loaded(&self, rights: &mut Rights, select: impl Fn(RelationId, &Right) -> bool) {
        for ((_, target, _), right) in &mut rights.rights {
            let RightTarget::Relation(relation) = *target else {
                continue;
            };
            if !select(relation, right) {
                continue;
            }
            let right = Arc::make_mut(right);
            let Some(columns) = self.relation_columns(relation) else {
                right.problem = Some(VIEW_NOT_LOADED.into());
                continue;
            };
            if right.problem.as_deref() == Some(VIEW_NOT_LOADED) {
                right.problem = None;
            }
            if right.problem.is_some() {
                continue;
            }
            let last = right.columns.as_ref().and_then(|columns| columns.last());
            if last.is_some_and(|last| *last as usize >= columns.len()) {
                right.problem = Some("a column does not exist".into());
            } else if let Some(condition) = &mut right.condition {
                let bound = crate::stack::preparing(self.memory_manager(), || {
                    condition::bind(condition, &columns)
                });
                match bound {
                    Ok(expr) => condition.expr = Some(Arc::new(expr)),
                    Err(err) => {
                        right.problem = Some(format!("the condition cannot be bound: {err}"));
                    }
                }
            }
        }
    }

    /// The names of all users, sorted.
    pub(crate) fn list_users(&self) -> Result<Vec<String>> {
        self.check_rights_known()?;
        let mut names: Vec<_> = self.rights().current().users.values().cloned().collect();
        names.sort();
        Ok(names)
    }

    /// The rights to one relation, one function, or of one user, if given, sorted by user and
    /// target name.
    pub(crate) fn list_grants(
        &self,
        relation: Option<&str>,
        function: Option<&str>,
        user: Option<&str>,
    ) -> Result<Vec<GrantInfo>> {
        self.check_rights_known()?;
        let rights = self.rights().current();
        let functions = self.function_snapshot();
        let filter_target = if let Some(name) = relation {
            Some(RightTarget::Relation(self.relation_id(name)?))
        } else if let Some(name) = function {
            let norm = normalize_function_name(name)?;
            let def = functions
                .get_by_name(&norm)
                .ok_or_else(|| Error::SqlPlan(format!("function '{norm}' does not exist")))?;
            Some(RightTarget::Function(def.id))
        } else {
            None
        };
        let user = user.map(|name| rights.user(name)).transpose()?;
        let mut grants = Vec::new();
        for ((owner, target, action), right) in &rights.rights {
            if filter_target.is_some_and(|want| want != *target)
                || user.is_some_and(|user| user != *owner)
            {
                continue;
            }
            let (name, all) = match *target {
                RightTarget::Database => (None, None),
                RightTarget::Relation(id) => {
                    let Some(rel_name) = self.relation_name(id) else {
                        continue;
                    };
                    (Some(rel_name), self.relation_columns(id))
                }
                RightTarget::Function(id) => {
                    let Some(def) = functions.get_by_id(id) else {
                        continue;
                    };
                    (Some(def.name.to_string()), None)
                }
            };
            let columns = right.columns.as_ref().map(|columns| {
                let name = |c: &u32| {
                    let column = all.as_ref().and_then(|all| all.get(*c as usize));
                    column.map_or_else(|| format!("?{c}"), |column| column.name.clone())
                };
                columns.iter().map(name).collect()
            });
            grants.push(GrantInfo {
                user: rights.users[owner].clone(),
                relation: name,
                action: *action,
                columns,
                condition: right.condition.as_ref().map(|c| c.sql.clone()),
                problem: right.problem.clone(),
            });
        }
        // Stable, so the actions keep their order.
        grants.sort_by(|a, b| (&a.user, &a.relation).cmp(&(&b.user, &b.relation)));
        Ok(grants)
    }

    fn check_rights_known(&self) -> Result<()> {
        lock(&self.rights().stored).check_known()
    }

    pub(crate) fn relation_columns(&self, id: RelationId) -> Option<Vec<ColumnMeta>> {
        match id {
            RelationId::Table(id) => {
                let columns = self.table_schema(id).ok()?.columns.into_iter();
                let columns = columns.map(|c| ColumnMeta::new(c.name, c.data_type, c.nullable));
                Some(columns.collect())
            }
            RelationId::View(id) => match self.ordinary_view_state(id) {
                Some((view, _)) => Some(view.columns),
                None => self.view_by_id(id).map(|view| view_columns(&view)),
            },
        }
    }
}

impl Stored {
    fn check_known(&self) -> Result<()> {
        match &self.unknown {
            Some(reason) => Err(unreadable(reason)),
            None => Ok(()),
        }
    }
}

/// Validate actions and column lists for a `GRANT` or [`TableGrantSpec`].
fn validate_grant_actions(actions: &[(Action, Option<Vec<String>>)], database: bool) -> Result<()> {
    if actions.is_empty() {
        return Err(Error::SqlPlan("GRANT requires at least one action".into()));
    }
    validate_actions(actions.iter().map(|(a, _)| *a), database)?;
    for (action, columns) in actions {
        if let Some(cols) = columns {
            if *action == Action::Delete || action.is_for_database() {
                return Err(Error::SqlPlan(format!(
                    "{} cannot be limited to columns",
                    action.name()
                )));
            }
            if cols.is_empty() {
                return Err(Error::SqlPlan(format!(
                    "column list for {} cannot be empty",
                    action.name()
                )));
            }
        }
    }
    Ok(())
}

/// Reject duplicate actions and actions that belong to the wrong scope (database vs relation).
fn validate_actions(actions: impl Iterator<Item = Action>, database: bool) -> Result<()> {
    let mut seen = Vec::new();
    for action in actions {
        let name = action.name();
        if seen.contains(&action) {
            return Err(Error::SqlPlan(format!("{name} is listed twice")));
        }
        if action.is_for_function() {
            return Err(Error::SqlPlan(format!(
                "{name} is a right to a function, use ON FUNCTION"
            )));
        }
        if action.is_for_database() != database {
            return Err(Error::SqlPlan(if database {
                format!("{name} is a right to a table or view, not to the database")
            } else {
                format!("{name} is a right to the database, use ON DATABASE")
            }));
        }
        seen.push(action);
    }
    Ok(())
}

/// The sorted positions of `names`.
fn positions(names: &[String], columns: &[ColumnMeta]) -> Result<Vec<u32>> {
    let mut positions = Vec::with_capacity(names.len());
    for name in names {
        let mut found = (0..).zip(columns).filter(|(_, c)| c.name == *name);
        let position = match (found.next(), found.next()) {
            (Some((position, _)), None) => position,
            (None, _) => return Err(Error::SqlPlan(format!("unknown column '{name}'"))),
            _ => return Err(Error::SqlPlan(format!("column '{name}' is ambiguous"))),
        };
        if positions.contains(&position) {
            return Err(Error::SqlPlan(format!("column '{name}' is listed twice")));
        }
        positions.push(position);
    }
    positions.sort_unstable();
    Ok(positions)
}
