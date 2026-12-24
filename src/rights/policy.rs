//! What a user may write to one table (UP-12).
//!
//! A [`WritePolicy`] is in terms of the table's own columns, also if the user writes through a
//! view. `TxnState` checks every row against it, and `check_zset` the rows it would write.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::{Access, Action, Caller, ReadRight, Right, RightsStamp};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::ingest::RelationId;
use crate::sql::expr::{BoundExpr, eval_predicate};
use crate::sql::ir::{ColId, ColInfo, MirExpr};
use crate::sql::types::ColumnMeta;
use crate::types::{TableId, TableSchema, Value, same_values};

/// The tables that a call may write. Every other table is refused.
pub(crate) type WritePolicies = HashMap<TableId, Arc<WritePolicy>>;

/// The rights of a user to a relation that it wants to write.
pub(crate) struct WriteAccess {
    pub(crate) relation: RelationId,
    /// `None` if the user may not read the relation, but only insert into it.
    read: Option<ReadRight>,
    pub(crate) stamp: RightsStamp,
    /// The granted actions. Without a right, there is no limit.
    actions: Vec<(Action, Option<Arc<Right>>)>,
}

impl Caller<'_> {
    /// How the user writes the permanent relation `name` with Z-sets, or the creator of a view what
    /// the view reads. This needs `SELECT` (UP-14). Whether there is any right to write is decided
    /// when it is used.
    pub(crate) fn write(&self, db: &Database, name: &str) -> Result<WriteAccess> {
        let read = self.read_right(db, name)?;
        Ok(self.write_access(db, read.relation, Some(read)))
    }

    /// The rights for a statement that writes to the permanent relation `name`, which needs all of
    /// `actions`. `SELECT` is only optional if the statement just inserts and `reads` nothing of the
    /// relation (UP-12). A hidden relation fails like a missing one.
    pub(crate) fn write_with(
        &self,
        db: &Database,
        name: &str,
        actions: &[Action],
        reads: bool,
    ) -> Result<WriteAccess> {
        let relation = db.relation_id(name)?;
        let creator = db.relation_creator(relation);
        for &action in actions {
            match (self.rights).access(self.user, relation, creator, action) {
                Access::Granted(_) => {}
                Access::Denied => return Err(denied(action, name)),
                Access::Hidden => return Err(Error::TableNotFound(name.into())),
            }
        }
        let select = (self.rights).access(self.user, relation, creator, Action::Select);
        let read = match select {
            Access::Granted(right) => Some(ReadRight { relation, right }),
            Access::Hidden => return Err(Error::TableNotFound(name.into())),
            Access::Denied if reads || actions != [Action::Insert] => {
                return Err(denied(Action::Select, name));
            }
            Access::Denied => None,
        };
        Ok(self.write_access(db, relation, read))
    }

    fn write_access(
        &self,
        db: &Database,
        relation: RelationId,
        read: Option<ReadRight>,
    ) -> WriteAccess {
        let creator = db.relation_creator(relation);
        let granted = |action| match (self.rights).access(self.user, relation, creator, action) {
            Access::Granted(right) => Some((action, right)),
            Access::Denied | Access::Hidden => None,
        };
        let actions = [Action::Insert, Action::Update, Action::Delete];
        WriteAccess {
            relation,
            read,
            stamp: self.stamp(),
            actions: actions.into_iter().filter_map(granted).collect(),
        }
    }
}

fn denied(action: Action, relation: &str) -> Error {
    Error::AccessDenied {
        action: action.name().into(),
        relation: Some(relation.into()),
    }
}

impl WriteAccess {
    /// The right to read. `None` if there is no limit, or no right at all.
    pub(crate) fn read_right(&self) -> Option<&Right> {
        self.read.as_ref()?.right()
    }

    /// The rows that the user reads. Only call this if it [can](Self::can_read) read at all.
    pub(crate) fn read_condition(&self) -> Result<Option<Arc<MirExpr>>> {
        match &self.read {
            Some(read) => read.condition(),
            None => Err(Error::SqlExec("the relation is not readable".into())),
        }
    }

    pub(crate) fn can_read(&self) -> bool {
        self.read.is_some()
    }

    pub(crate) fn shows_column(&self, position: usize) -> bool {
        let read = self.read.as_ref();
        read.is_some_and(|read| read.shows_column(position))
    }

    /// Whether `action` may set the column at `position`.
    pub(crate) fn may_set(&self, action: Action, position: usize) -> bool {
        let mut actions = self.actions.iter();
        let granted = actions.find(|(granted, _)| *granted == action);
        granted.is_some_and(|(_, right)| {
            let right = right.as_ref();
            right.is_none_or(|right| right.has_column(position))
        })
    }

    /// Whether some right of the user tells it that the column at `position` exists.
    pub(crate) fn knows_column(&self, position: usize) -> bool {
        self.shows_column(position)
            || self.may_set(Action::Insert, position)
            || self.may_set(Action::Update, position)
    }

    /// The stored rows that the user can see, over the `columns` of the relation. `None` for all.
    pub(crate) fn visible_rows(&self, columns: &[ColumnMeta]) -> Result<Option<BoundExpr>> {
        match self.can_read() {
            true => row_condition(self.read_right(), columns),
            false => Ok(Some(BoundExpr::Literal(Value::Bool(false)))),
        }
    }
}

/// The condition of a right over the columns of its relation.
pub(crate) fn row_condition(
    right: Option<&Right>,
    columns: &[ColumnMeta],
) -> Result<Option<BoundExpr>> {
    let Some(expr) = right.map(Right::condition).transpose()?.flatten() else {
        return Ok(None);
    };
    let slots: BTreeMap<_, _> = (0..columns.len()).map(|i| (ColId(i as u32), i)).collect();
    let columns: Vec<_> = (columns.iter())
        .map(|c| ColInfo {
            name: c.name.clone(),
            data_type: c.data_type,
            nullable: c.nullable,
        })
        .collect();
    expr.to_bound_expr(&slots, &columns).map(Some)
}

/// The rights that a write needs. Through views, these can be the rights of several users: of the one
/// that writes to the view, and of the creator of each view to what this view reads (UP-17).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WritePolicy {
    /// The relation that the statement names. The others may be hidden.
    relation: String,
    limits: Vec<WriteLimit>,
}

/// What one user may write.
#[derive(Debug, Clone, PartialEq)]
struct WriteLimit {
    /// The user reads the rows for which this is `TRUE`: the filters of all views below its
    /// relation and the condition of its `SELECT` right.
    readable: Option<BoundExpr>,
    allowed: Vec<(Action, Allowed)>,
}

#[derive(Debug, Clone, PartialEq)]
struct Allowed {
    /// For each column of the table, whether the action may set it.
    columns: Vec<bool>,
    condition: Option<BoundExpr>,
}

impl WritePolicy {
    /// Without a limit, everything is allowed.
    pub(crate) fn new(relation: &str) -> Self {
        Self {
            relation: relation.into(),
            limits: Vec::new(),
        }
    }

    /// The policy of a user that names the table itself, or a view whose rows a trigger gets. The
    /// view is described like a table then.
    pub(crate) fn direct(access: &WriteAccess, table: &TableSchema) -> Result<Self> {
        let columns: Vec<_> = (table.columns.iter())
            .map(|c| ColumnMeta::new(c.name.clone(), c.data_type, c.nullable))
            .collect();
        let writable: Vec<_> = (0..columns.len()).map(Some).collect();
        let readable = row_condition(access.read_right(), &columns)?;
        let mut policy = Self::new(&table.name);
        policy.limit(access, &columns, &writable, readable, table, Ok)?;
        Ok(policy)
    }

    /// Also require the rights in `access` to a relation with these `columns`. `writable` has the
    /// table column that each of them writes, and `compose` turns an expression over them into one
    /// over the table.
    pub(crate) fn limit(
        &mut self,
        access: &WriteAccess,
        columns: &[ColumnMeta],
        writable: &[Option<usize>],
        readable: Option<BoundExpr>,
        table: &TableSchema,
        compose: impl Fn(BoundExpr) -> Result<BoundExpr>,
    ) -> Result<()> {
        let allow = |(action, right): &(Action, Option<Arc<Right>>)| {
            let right = right.as_deref();
            let mut set = vec![false; table.columns.len()];
            for (position, column) in writable.iter().enumerate() {
                if let Some(column) = column {
                    set[*column] |= right.is_none_or(|right| right.has_column(position));
                }
            }
            let condition = row_condition(right, columns)?.map(&compose).transpose()?;
            Ok((
                *action,
                Allowed {
                    columns: set,
                    condition,
                },
            ))
        };
        self.limits.push(WriteLimit {
            readable,
            allowed: access.actions.iter().map(allow).collect::<Result<_>>()?,
        });
        Ok(())
    }

    pub(crate) fn has_limits(&self) -> bool {
        !self.limits.is_empty()
    }

    pub(crate) fn denied(&self, action: Action) -> Error {
        denied(action, &self.relation)
    }

    /// Fail unless `holds` is true for the rights of every user to `action`.
    fn require(&self, action: Action, holds: impl Fn(&WriteLimit, &Allowed) -> bool) -> Result<()> {
        let granted = |limit: &WriteLimit| {
            let mut allowed = limit.allowed.iter();
            let found = allowed.find(|(granted, _)| *granted == action);
            found.is_some_and(|(_, allowed)| holds(limit, allowed))
        };
        if self.limits.iter().all(granted) {
            Ok(())
        } else {
            Err(self.denied(action))
        }
    }

    /// Fail unless there is some right to `action`. The rows can still be refused.
    pub(crate) fn check_granted(&self, action: Action) -> Result<()> {
        self.require(action, |_, _| true)
    }

    /// Columns without the right must hold their defaults.
    pub(crate) fn check_insert(&self, table: &TableSchema, new: &[Value]) -> Result<()> {
        self.check_new(new, |c| {
            table.columns[c].default.as_ref().unwrap_or(&Value::Null)
        })
    }

    /// [`Self::check_insert`] for the row that a trigger gets. There, no column has a default.
    pub(crate) fn check_insert_image(&self, new: &[Value]) -> Result<()> {
        self.check_new(new, |_| &Value::Null)
    }

    fn check_new<'v>(&self, new: &[Value], default: impl Fn(usize) -> &'v Value) -> Result<()> {
        let is_default = |c: usize| same_values(&new[c..=c], std::slice::from_ref(default(c)));
        self.require(Action::Insert, |limit, allowed| {
            (0..new.len()).all(|c| allowed.may_set(c) || is_default(c))
                && limit.admits(allowed, new)
        })
    }

    /// Only columns with the right may differ.
    pub(crate) fn check_update(&self, old: &[Value], new: &[Value]) -> Result<()> {
        self.require(Action::Update, |limit, allowed| {
            old.len() == new.len()
                && (0..new.len())
                    .all(|c| allowed.may_set(c) || same_values(&old[c..=c], &new[c..=c]))
                && limit.admits(allowed, old)
                && limit.admits(allowed, new)
        })
    }

    pub(crate) fn check_delete(&self, old: &[Value]) -> Result<()> {
        self.require(Action::Delete, |limit, allowed| limit.admits(allowed, old))
    }
}

impl WriteLimit {
    /// Whether the user reads `row` and the condition of the action holds. An expression of a view
    /// can fail, which counts as no.
    fn admits(&self, allowed: &Allowed, row: &[Value]) -> bool {
        let conditions = [&self.readable, &allowed.condition];
        (conditions.into_iter().flatten()).all(|c| eval_predicate(c, row, &[]).unwrap_or(false))
    }
}

impl Allowed {
    fn may_set(&self, column: usize) -> bool {
        self.columns.get(column).copied().unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::binder::resolve_view_chain;
    use crate::types::RowId;
    use crate::{OwnedTransaction, SqlSession};

    fn database(name: &str, sql: &str) -> (std::path::PathBuf, Arc<Database>) {
        let dir = std::env::temp_dir().join(format!("fdb_policy_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, crate::DbConfig::default()).unwrap());
        SqlSession::new(Arc::clone(&db)).execute_batch(sql).unwrap();
        (dir, db)
    }

    /// The policy of the user `u` for writes through `relation`, as a target gets it.
    fn policies(db: &Database, relation: &str) -> Option<Arc<WritePolicies>> {
        let rights = db.rights().current();
        let caller = Caller {
            user: rights.user("u").unwrap(),
            rights: &rights,
        };
        let access = caller.write(db, relation).unwrap();
        let chain = resolve_view_chain(db, relation, Some(&access)).unwrap();
        let chain = chain.unwrap();
        let policy = Arc::new(chain.policy.unwrap());
        Some(Arc::new(HashMap::from([(chain.table.table_id, policy)])))
    }

    fn row(id: i64, kind: i64, n: i64) -> Vec<Value> {
        [id, kind, n].map(Value::Int64).to_vec()
    }

    fn denied<T: std::fmt::Debug>(result: Result<T>, action: &str) {
        match result {
            Err(Error::AccessDenied { action: found, .. }) => assert_eq!(found, action),
            other => panic!("{action}: {other:?}"),
        }
    }

    const SETUP: &str = "
        CREATE TABLE t (id BIGINT PRIMARY KEY, kind BIGINT NOT NULL, n BIGINT NOT NULL DEFAULT 7);
        CREATE TABLE other (id BIGINT);
        INSERT INTO t VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 1, 99);
        INSERT INTO other VALUES (1);
        CREATE VIEW v AS SELECT id, n AS amount, kind FROM t WHERE kind = 1;
        CREATE USER u;
        GRANT SELECT ON t TO u WHERE kind = 1;
        GRANT INSERT (id, kind) ON t TO u;
        GRANT UPDATE (n) ON t TO u WHERE n < 50;
        GRANT DELETE ON t TO u WHERE n < 15;
        GRANT SELECT ON v TO u; GRANT INSERT (id, kind) ON v TO u;
        GRANT UPDATE (amount) ON v TO u WHERE amount < 50;
        GRANT DELETE ON v TO u WHERE amount < 15";

    /// Nothing in front of the transaction checks here.
    #[test]
    fn a_transaction_refuses_every_forbidden_row_by_itself() {
        let (dir, db) = database("rows", SETUP);
        let t = db.table_id("t").unwrap();
        let other = db.table_id("other").unwrap();
        for relation in ["t", "v"] {
            let mut txn = db.begin_owned_txn();
            let set = |n| [(2, Value::Int64(n))];
            let forbidden = |txn: &mut OwnedTransaction| -> Result<()> {
                // Another kind is not readable, and the user may not choose `n`.
                denied(txn.insert(t, row(9, 2, 7)), "INSERT");
                denied(txn.insert(t, row(9, 1, 8)), "INSERT");
                // Hidden, not updatable before or after, or another column.
                denied(txn.update(t, RowId(3), &set(1)), "UPDATE");
                denied(txn.update(t, RowId(4), &set(1)), "UPDATE");
                denied(txn.update(t, RowId(1), &set(50)), "UPDATE");
                denied(txn.update(t, RowId(1), &[(1, Value::Int64(2))]), "UPDATE");
                denied(txn.replace(t, vec![(RowId(1), row(5, 1, 10))]), "UPDATE");
                denied(txn.replace(t, vec![(RowId(3), row(3, 2, 31))]), "UPDATE");
                // The first one is allowed, but must not be written either.
                let rows = vec![(RowId(1), row(1, 1, 11)), (RowId(3), row(3, 2, 31))];
                denied(txn.replace(t, rows), "UPDATE");
                assert_eq!(txn.get(t, RowId(1))?.unwrap().values, row(1, 1, 10));
                denied(txn.delete(t, RowId(2)), "DELETE");
                denied(txn.delete(t, RowId(3)), "DELETE");
                // A table without a policy.
                let unknown = "a write to another table";
                denied(txn.insert(other, vec![Value::Int64(2)]), unknown);
                denied(txn.update(other, RowId(1), &[]), unknown);
                denied(txn.delete(other, RowId(1)), unknown);
                denied(txn.replace(other, Vec::new()), unknown);
                assert!(!txn.delete(t, RowId(77))?);
                Ok(())
            };
            txn.with_policies(policies(&db, relation), forbidden)
                .unwrap();
            // A refused row changes nothing, so the transaction is still usable.
            txn.with_policies(policies(&db, relation), |txn| {
                txn.insert(t, row(9, 1, 7))?;
                assert!(txn.update(t, RowId(2), &set(21))?);
                assert_eq!(txn.replace(t, vec![(RowId(2), row(2, 1, 22))])?, None);
                assert!(txn.delete(t, RowId(1))?);
                Ok(())
            })
            .unwrap();
            // The limits end with the call, also if it fails or panics.
            let failed = txn.with_policies(policies(&db, relation), |_| -> Result<()> {
                Err(Error::Cancelled)
            });
            assert!(failed.is_err());
            txn.insert(other, vec![Value::Int64(2)]).unwrap();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                txn.with_policies(policies(&db, relation), |_| -> Result<()> {
                    panic!("test")
                })
            }));
            assert!(panicked.is_err());
            assert!(txn.delete(t, RowId(3)).unwrap());
            txn.abort().unwrap();
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_transaction_with_policies_refuses_temporary_tables() {
        let (dir, db) = database("temp", SETUP);
        let mut session = SqlSession::new(Arc::clone(&db));
        session
            .execute_batch("CREATE TEMP TABLE x (id BIGINT); INSERT INTO x VALUES (1); BEGIN")
            .unwrap();
        let txn = session.active_txn_mut().unwrap();
        let x = txn.catalog().table_id("x").unwrap();
        txn.with_policies(policies(&db, "t"), |txn| {
            let unknown = "a write to another table";
            denied(txn.insert(x, vec![Value::Int64(2)]), unknown);
            denied(txn.delete(x, RowId(1)), unknown);
            Ok(())
        })
        .unwrap();
        txn.insert(x, vec![Value::Int64(2)]).unwrap();
        drop(session);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
