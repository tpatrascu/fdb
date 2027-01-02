//! What a statement of a user may do with the relation that it writes to (UP-15).
//!
//! Every column that the statement reads needs `SELECT`. The others are [hidden](ScopeColumn::hidden)
//! in the target, so that a name for one of them fails like an unknown name. A column that the
//! statement sets needs the right to the action instead. Rows are first cut to those that the user
//! reads, and then checked by the [`WritePolicy`](crate::rights::WritePolicy) while they are written.

use super::*;
use crate::rights::{Action, WriteAccess, WritePolicies, WritePolicy, Written};
use crate::sql::expr::combine_conjuncts;
use std::sync::Arc;

/// The rights of the user of a session to the relation `name`.
pub(super) struct UserWrite {
    pub(super) name: String,
    pub(super) access: WriteAccess,
    /// All columns of the relation.
    pub(super) columns: Vec<ColumnMeta>,
}

impl UserWrite {
    /// Fails if the user of the session lacks one of the rights. `None` for the host. Call this
    /// before anything else can fail because of the relation. For `reads`, see
    /// [`Caller::write_with`](crate::rights::Caller::write_with).
    pub(super) fn new(
        db: &SessionCatalog<'_>,
        name: &str,
        actions: &[Action],
        reads: bool,
    ) -> Result<Option<Self>> {
        let Some(caller) = &db.caller else {
            return Ok(None);
        };
        let access = caller.write_with(db.db, name, actions, reads)?;
        let columns = db.db.relation_columns(access.relation);
        Ok(Some(Self {
            columns: columns.ok_or_else(|| Error::TableNotFound(name.into()))?,
            name: name.into(),
            access,
        }))
    }

    /// Hide the columns that the user may not read, and `_row_id`, whose gaps show how many hidden
    /// rows there are.
    pub(super) fn hide(&self, columns: &mut [ScopeColumn]) {
        for (position, column) in columns.iter_mut().enumerate() {
            column.hidden = column.is_system || !self.access.shows_column(position);
        }
    }

    fn denied(&self, action: Action) -> Error {
        Error::AccessDenied {
            action: action.name().into(),
            relation: Some(self.name.clone()),
        }
    }

    /// Whether `action` may set the column at `position`. `None` if the user must not learn that it
    /// exists.
    fn sets(&self, action: Action, position: usize) -> Option<Result<()>> {
        if self.access.may_set(action, position) {
            Some(Ok(()))
        } else {
            let known = self.access.knows_column(position);
            known.then(|| Err(self.denied(action)))
        }
    }

    /// The columns of an `INSERT` without a list: those of `SELECT *`, or without the right to
    /// read, those that the user may set.
    fn insert_columns(&self) -> Result<Vec<usize>> {
        let all = 0..self.columns.len();
        if !self.access.can_read() {
            let may_set = |c: &usize| self.access.may_set(Action::Insert, *c);
            return Ok(all.filter(may_set).collect());
        }
        let shown: Vec<_> = all.filter(|c| self.access.shows_column(*c)).collect();
        for &column in &shown {
            self.sets(Action::Insert, column).expect("it is shown")?;
        }
        Ok(shown)
    }

    /// The error for an `INSERT` that does not set the column at `position`, which must have a
    /// value.
    pub(super) fn missing_value(&self, position: Option<usize>) -> Error {
        match position.filter(|c| self.access.knows_column(*c)) {
            Some(position) => Error::NotNullViolation {
                column: self.columns[position].name.clone(),
            },
            None => self.denied(Action::Insert),
        }
    }
}

/// The position of the column `name` that `action` sets. `rel` is the target, as `user` sees it.
pub(super) fn written_column(
    rel: &BoundRelation,
    user: Option<&UserWrite>,
    action: Action,
    kind: &str,
    name: &str,
) -> Result<usize> {
    let position = (rel.columns.iter()).position(|c| !c.is_system && c.name == name);
    let allowed = |position| match user {
        Some(user) => user.sets(action, position),
        None => Some(Ok(())),
    };
    match position.and_then(|position| Some((position, allowed(position)?))) {
        Some((position, allowed)) => allowed.map(|()| position),
        None => Err(Error::SqlPlan(format!(
            "unknown column '{name}' in {kind} '{}'",
            rel.name
        ))),
    }
}

/// The columns of an `INSERT` without a list.
pub(super) fn insert_columns(width: usize, user: Option<&UserWrite>) -> Result<Vec<usize>> {
    match user {
        Some(user) => user.insert_columns(),
        None => Ok((0..width).collect()),
    }
}

#[cfg(test)]
thread_local! {
    /// What a test lets happen between the two looks at a table, once.
    static BETWEEN_READS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[inline]
fn between_reads() {
    #[cfg(test)]
    if let Some(action) = BETWEEN_READS.take() {
        action();
    }
}

/// The table that a statement names as its target.
pub(super) struct TableTarget {
    pub(super) relation: BoundRelation,
    pub(super) table_id: TableId,
    pub(super) schema: TableSchema,
    /// `None` for the host.
    pub(super) user: Option<UserWrite>,
}

impl TableTarget {
    /// `verb` is for the error if `name` is not a table.
    pub(super) fn new(
        db: &SessionCatalog<'_>,
        name: &str,
        alias: Option<&ast::Ident>,
        verb: &str,
        actions: &[Action],
        reads: bool,
    ) -> Result<Self> {
        let user = UserWrite::new(db, name, actions, reads)?;
        reject_view_target(db, name)?;
        if let Ok(table_id) = db.table_id(name) {
            db.check_local_write(table_id)?;
        }
        let (mut relation, table_id, schema) = loop {
            let relation = bind_relation(db, name, alias, 0)?;
            let BoundSource::Table(table_id) = relation.source else {
                return Err(Error::SqlPlan(format!("cannot {verb} '{}'", relation.name)));
            };
            between_reads();
            let schema = db.table_schema(table_id)?;
            // If a column was added in between, the two have different columns. The expressions of
            // the statement would then read the neighbours of their columns.
            if relation.schema_version == Some(schema.version) {
                break (relation, table_id, schema);
            }
        };
        if let Some(user) = &user {
            // The name was looked up more than once.
            if user.access.relation != RelationId::Table(table_id)
                || user.columns.len() != relation.user_col_count
            {
                return Err(Error::SqlPlan(format!(
                    "relation '{name}' changed during binding"
                )));
            }
            user.hide(&mut relation.columns);
        }
        Ok(Self {
            relation,
            table_id,
            schema,
            user,
        })
    }

    /// The target of an `UPDATE`, `DELETE` or `MERGE`.
    pub(super) fn of_factor(
        db: &SessionCatalog<'_>,
        factor: ast::TableFactor,
        verb: &str,
        actions: &[Action],
    ) -> Result<Self> {
        let (name, alias) = dml_table_factor(factor)?;
        Self::new(
            db,
            &name,
            alias.as_ref().map(|a| &a.name),
            verb,
            actions,
            true,
        )
    }

    /// `predicate` after the condition of the user, which hides the other rows from it.
    pub(super) fn visible(&self, predicate: Option<BoundExpr>) -> Result<Option<BoundExpr>> {
        let condition = match &self.user {
            Some(user) => user.access.visible_rows(&user.columns)?,
            None => None,
        };
        Ok(combine_conjuncts(
            condition.into_iter().chain(predicate).collect(),
        ))
    }

    /// The target as one side of a join that starts at `offset`. For a user, it only has the rows
    /// that the user reads. It keeps all columns, so that `_row_id` stays where it is.
    pub(super) fn joined(&self, offset: usize) -> Result<BoundRelation> {
        let mut relation = self.relation.clone();
        let Some(user) = &self.user else {
            relation.offset = offset;
            return Ok(relation);
        };
        Ok(BoundRelation {
            offset,
            boundary: true,
            schema_version: None,
            indexes: Vec::new(),
            source: BoundSource::Restricted(Box::new(RestrictedRelation {
                columns: (0..relation.width).collect(),
                condition: user.access.read_condition()?,
                relation: relation.clone(),
            })),
            ..relation
        })
    }

    pub(super) fn column(&self, action: Action, name: &str) -> Result<usize> {
        written_column(&self.relation, self.user.as_ref(), action, "table", name)
    }

    /// See [`insert_mapping`].
    pub(super) fn insert_mapping(&self, ordinals: &[usize]) -> Result<Vec<Option<usize>>> {
        insert_mapping(&self.schema, ordinals, &|column| self.missing_value(column))
    }

    pub(super) fn missing_value(&self, column: usize) -> Error {
        match &self.user {
            Some(user) => user.missing_value(Some(column)),
            None => Error::NotNullViolation {
                column: self.schema.columns[column].name.clone(),
            },
        }
    }

    /// The statement that runs `statement`, which writes to this table, with the rights of the user.
    pub(super) fn finish(self, statement: BoundStatement) -> Result<BoundStatement> {
        let Some(user) = &self.user else {
            return Ok(statement);
        };
        let policy = WritePolicy::direct(&user.access, &self.schema)?;
        let policies: WritePolicies = [(self.table_id, Arc::new(policy))].into();
        let columns: Vec<_> = (0..user.columns.len()).map(Some).collect();
        Ok(BoundStatement::ViewWrite(Box::new(BoundViewWrite {
            view: user.name.clone(),
            event: match &statement {
                BoundStatement::Update(_) => TriggerEvent::Update,
                BoundStatement::Delete(_) => TriggerEvent::Delete,
                _ => TriggerEvent::Insert,
            },
            bindings: statement.query_bindings().cloned().unwrap_or_default(),
            stamps: Vec::new(),
            policies: Some(Arc::new(policies)),
            written: Some(Arc::new(user.written(&self.schema, &columns))),
            route: BoundViewRoute::Table {
                statement: Box::new(statement),
            },
        })))
    }
}

impl UserWrite {
    /// What errors may say about the table below the relation, whose columns show those of
    /// `table`.
    pub(super) fn written(&self, table: &TableSchema, shown: &[Option<usize>]) -> Written {
        let position = |column: usize| {
            let mut shown = (0..).zip(shown).filter(|(_, c)| **c == Some(column));
            shown.find(|(position, _)| self.access.knows_column(*position))
        };
        Written {
            relation: self.name.clone(),
            table: table.table_id,
            table_name: table.name.clone(),
            columns: (table.columns.iter().enumerate())
                .map(|(i, column)| {
                    let known = position(i).map(|(p, _)| self.columns[p].name.clone());
                    (column.name.clone(), known)
                })
                .collect(),
            readable: (0..table.columns.len())
                .map(|column| {
                    let mut shown = (0..).zip(shown);
                    shown.any(|(p, c)| *c == Some(column) && self.access.shows_column(p))
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::db::{Database, DbConfig};
    use crate::sql::{SqlResult, SqlSession};
    use crate::types::{ColumnDef, DataType, Value};

    use super::*;

    /// A statement must not see the columns from before in one place and the new ones in another.
    #[test]
    fn a_column_added_while_a_write_is_bound_does_not_move_the_others() {
        let dir = std::env::temp_dir().join(format!("fdb_bind_target_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, qty BIGINT, other BIGINT);
             CREATE TABLE source (id BIGINT PRIMARY KEY, qty BIGINT);
             INSERT INTO t VALUES (1, 10, -1), (2, 20, -2); INSERT INTO source VALUES (1, 70)",
        )
        .unwrap();
        let table = db.table_id("t").unwrap();
        let numbers = |result: SqlResult| -> Vec<Vec<i64>> {
            let SqlResult::Query { rows, .. } = result else {
                panic!("{result:?}");
            };
            let number = |value: &Value| match value {
                Value::Int64(n) => *n,
                other => panic!("{other:?}"),
            };
            rows.iter()
                .map(|row| row.iter().map(number).collect())
                .collect()
        };
        for (at, (sql, found)) in [
            (
                "INSERT INTO t (id, qty, other) VALUES (1, 50, 0)
                 ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty",
                [1, 50, -1],
            ),
            (
                "INSERT INTO t (id, qty, other) SELECT id, qty + 10, 0 FROM t WHERE id = 1
                 ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty + t.qty",
                [1, 110, -1],
            ),
            ("UPDATE t SET qty = other WHERE id = 1", [1, -1, -1]),
            (
                "UPDATE t SET qty = s.qty FROM source s WHERE s.id = t.id",
                [1, 70, -1],
            ),
            (
                "MERGE INTO t USING source s ON s.id = t.id WHEN MATCHED THEN UPDATE SET qty = s.qty + t.other",
                [1, 69, -1],
            ),
            ("DELETE FROM t WHERE id = 1", [1, 69, -1]),
        ]
        .into_iter()
        .enumerate()
        {
            let other = Arc::clone(&db);
            BETWEEN_READS.set(Some(Box::new(move || {
                let column = ColumnDef::new(format!("c{at}"), DataType::Int64, true);
                other.alter_table_add_column(table, column).unwrap();
            })));
            let returned = s.execute(&format!("{sql} RETURNING t.id, t.qty, t.other"));
            assert!(BETWEEN_READS.take().is_none(), "{sql}");
            assert_eq!(numbers(returned.expect(sql)), [found], "{sql}");
            let mut rows = vec![vec![2, 20, -2]];
            if !sql.starts_with("DELETE") {
                rows.insert(0, found.to_vec());
            }
            let now = s.execute("SELECT id, qty, other FROM t ORDER BY id");
            assert_eq!(numbers(now.unwrap()), rows, "{sql}");
        }
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
