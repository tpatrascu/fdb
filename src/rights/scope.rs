//! Subscriptions with the rights of a user (UP-23).
//!
//! The predicate of a slot never changes. So the condition of a right becomes a part of it once,
//! and the slot must not be used anymore when the condition that applies has changed.
//!
//! Every such predicate begins with [`restriction`], also if the right has no condition. After a
//! restart, this is how a slot still says which rights it was created with.

use std::sync::Arc;

use super::{Access, Action, Caller, NamedUser, Rights};
use crate::cdc::{CdcSlot, CdcSubscription};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::ingest::{RelationId, ReplicationScope};
use crate::sql::binder::bind_cdc_predicate;
use crate::types::{ColumnDef, TableId, TableSchema};

/// A [`ReplicationScope`] that contains only what a user may read, see
/// [`Database::restrict_scope`].
pub struct RestrictedScope {
    scope: ReplicationScope,
    /// The names in the scope and what they meant.
    names: Vec<(String, RelationId)>,
    rights: SlotRights,
}

impl RestrictedScope {
    /// The scope to create the slot with.
    pub fn scope(&self) -> &ReplicationScope {
        &self.scope
    }

    /// Fail with [`Error::RightsChanged`] if the user has other rights to the relations now, or if
    /// one of their names belongs to another relation. Once the slot exists, use
    /// [`Database::slot_rights`], which does not depend on names.
    pub fn check(&self) -> Result<()> {
        let db = &self.rights.db;
        let mut names = self.names.iter();
        if names.all(|(name, id)| db.relation_id(name).is_ok_and(|now| now == *id)) {
            self.rights.check()
        } else {
            Err(self.rights.changed())
        }
    }
}

/// The rights that a CDC slot was created with, see [`Database::slot_rights`].
pub struct SlotRights {
    db: Arc<Database>,
    user: NamedUser,
    /// What an error calls it.
    what: String,
    /// Each relation with the condition for its rows.
    relations: Vec<(RelationId, String)>,
}

impl SlotRights {
    /// Fail with [`Error::RightsChanged`] once the user has other rights to one of the relations, or
    /// one of them or the user was dropped. Other changes of rights do not matter.
    ///
    /// Call this **after** an event was read from the slot and before it is handed out.
    pub fn check(&self) -> Result<()> {
        let rights = self.db.rights().current();
        let mut relations = self.relations.iter();
        let same = relations.all(|(relation, condition)| {
            condition_for_rows(&self.db, &rights, &self.user, *relation).as_ref() == Some(condition)
        });
        if same { Ok(()) } else { Err(self.changed()) }
    }

    fn changed(&self) -> Error {
        Error::RightsChanged(self.what.clone())
    }

    /// The rights of `user` if `slot` was created with them.
    pub(crate) fn of_slot(db: &Arc<Database>, user: &NamedUser, slot: &CdcSlot) -> Result<Self> {
        let rights = user.rights(db)?;
        let mut of_slot = Self {
            db: Arc::clone(db),
            user: user.clone(),
            what: format!("slot '{}'", slot.name),
            relations: Vec::new(),
        };
        let relations: Vec<_> = match &slot.subscription {
            CdcSubscription::AllTables => return Err(of_slot.changed()),
            CdcSubscription::Tables(tables) => (tables.iter())
                .map(|table| (RelationId::Table(table.table_id), &table.predicate))
                .collect(),
            CdcSubscription::View { view_id, predicate } => {
                vec![(RelationId::View(*view_id), predicate)]
            }
        };
        if relations.len() != slot.schemas.len() {
            return Err(of_slot.changed());
        }
        for ((relation, predicate), schema) in relations.into_iter().zip(&slot.schemas) {
            let condition = condition_for_rows(db, &rights, user, relation).filter(|condition| {
                let predicate = predicate.as_deref().unwrap_or_default();
                is_restricted_by(db, schema, predicate, condition)
            });
            let condition = condition.ok_or_else(|| of_slot.changed())?;
            of_slot.relations.push((relation, condition));
        }
        Ok(of_slot)
    }
}

/// The condition for the rows that `user` reads of `relation`, `TRUE` for all rows. `None` if it
/// does not read all columns, also those added later.
fn condition_for_rows(
    db: &Database,
    rights: &Rights,
    user: &NamedUser,
    relation: RelationId,
) -> Option<String> {
    // The rights to a relation are removed shortly after it was dropped.
    if !rights.users.contains_key(&user.id) || db.relation_name(relation).is_none() {
        return None;
    }
    let creator = db.relation_creator(relation);
    match rights.access(user.id, relation, creator, Action::Select) {
        Access::Granted(None) => Some("TRUE".into()),
        Access::Granted(Some(right)) if right.columns.is_none() => Some(
            (right.condition.as_ref())
                .map_or_else(|| "TRUE".into(), |condition| condition.sql.clone()),
        ),
        Access::Granted(Some(_)) | Access::Denied | Access::Hidden => None,
    }
}

/// How the predicate of a slot begins that contains only rows for which `condition` is `TRUE`.
///
/// `AND` evaluates its right side for `NULL` too. With `COALESCE`, what comes after it sees no
/// hidden row and cannot show one by failing (UP-10). The line break ends a `--` comment.
fn restriction(condition: &str) -> String {
    format!("COALESCE(({condition}\n), FALSE)")
}

/// `requested` must be a complete expression on its own. Otherwise it could close the parenthesis
/// and continue with `OR`.
fn restricted(condition: &str, requested: Option<&str>) -> String {
    let restriction = restriction(condition);
    match requested {
        None => restriction,
        Some(requested) => format!("{restriction} AND ({requested}\n)"),
    }
}

/// Whether `predicate` is what [`restricted`] returns for `condition`.
///
/// It cannot be the result for another condition: `GRANT` accepts only complete expressions, and
/// none of them goes on after a closing parenthesis that it did not open.
fn is_restricted_by(db: &Database, schema: &TableSchema, predicate: &str, condition: &str) -> bool {
    let Some(rest) = predicate.strip_prefix(&restriction(condition)) else {
        return false;
    };
    let requested = rest
        .strip_prefix(" AND (")
        .and_then(|r| r.strip_suffix("\n)"));
    rest.is_empty() || requested.is_some_and(|sql| check_predicate(db, schema, sql).is_ok())
}

/// Fail unless `sql` is a single expression that a slot over `schema` accepts.
fn check_predicate(db: &Database, schema: &TableSchema, sql: &str) -> Result<()> {
    crate::stack::preparing(db.memory_manager(), || bind_cdc_predicate(schema, sql)).map(|_| ())
}

impl Database {
    /// Add the rights of `user` to `scope`, or refuse it.
    ///
    /// The user needs the right to `SELECT` without a list of columns, because a subscription copies
    /// whole rows and follows `ADD COLUMN`. To leave out columns, create a view for the user.
    /// [`ReplicationScope::AllTables`] is refused, because it would include future tables.
    ///
    /// [`DatabaseSource::with_user`](crate::DatabaseSource::with_user) does all of this by itself. If
    /// you create the slot yourself, pass it to [`Self::slot_rights`] **before you hand out any row**.
    pub fn restrict_scope(
        self: &Arc<Self>,
        user: &str,
        scope: &ReplicationScope,
    ) -> Result<RestrictedScope> {
        self.restrict_scope_for(&NamedUser::find(self, user)?, scope)
    }

    /// The rights that `slot` was created with, to be [checked](SlotRights::check) for each of its
    /// events. Call this after creating the slot, and again after a restart.
    ///
    /// Fails with [`Error::RightsChanged`] if the user has other rights now, or if the slot was not
    /// created with the result of [`Self::restrict_scope`].
    pub fn slot_rights(self: &Arc<Self>, user: &str, slot: &CdcSlot) -> Result<SlotRights> {
        SlotRights::of_slot(self, &NamedUser::find(self, user)?, slot)
    }

    pub(crate) fn restrict_scope_for(
        self: &Arc<Self>,
        user: &NamedUser,
        scope: &ReplicationScope,
    ) -> Result<RestrictedScope> {
        let rights = user.rights(self)?;
        let mut names = Vec::new();
        let mut relations = Vec::new();
        let mut restrict = |name: &String, requested: Option<&String>, is_view: bool| {
            let caller = Caller {
                user: user.id,
                rights: &rights,
            };
            let relation = caller.read_right(self, name)?.relation;
            match relation {
                RelationId::Table(_) if !is_view => {}
                RelationId::View(id) if is_view && self.view_by_id(id).is_some() => {}
                _ if is_view => {
                    let reason = format!("no durable view '{name}'");
                    return Err(Error::CdcInvalidSubscription(reason));
                }
                _ => return Err(Error::TableNotFound(name.clone())),
            }
            let condition = condition_for_rows(self, &rights, user, relation);
            let condition = condition.ok_or_else(|| Error::AccessDenied {
                action: "whole-row SELECT".into(),
                relation: Some(name.clone()),
            })?;
            let columns = self.relation_columns(relation);
            let columns = columns.ok_or_else(|| Error::TableNotFound(name.clone()))?;
            let columns = columns.into_iter();
            let schema = TableSchema {
                table_id: TableId::default(),
                name: name.clone(),
                version: 1,
                columns: columns
                    .map(|c| ColumnDef::new(c.name, c.data_type, c.nullable))
                    .collect(),
            };
            let invalid = |what: &str, e: Error| {
                e.explained(|e| Error::CdcInvalidSubscription(format!("{what} for '{name}': {e}")))
            };
            if let Some(requested) = requested {
                check_predicate(self, &schema, requested)
                    .map_err(|e| invalid("the predicate", e))?;
            }
            // The condition may use an older name of the relation.
            let predicate = restricted(&condition, requested.map(String::as_str));
            check_predicate(self, &schema, &predicate).map_err(|e| {
                invalid(
                    "the condition of the right cannot be used, grant it again",
                    e,
                )
            })?;
            names.push((name.clone(), relation));
            relations.push((relation, condition));
            Ok(Some(predicate))
        };
        let scope = match scope {
            ReplicationScope::AllTables => {
                return Err(Error::AccessDenied {
                    action: "a subscription to all tables".into(),
                    relation: None,
                });
            }
            ReplicationScope::Tables(tables) => ReplicationScope::Tables(
                (tables.iter())
                    .map(|(name, sql)| Ok((name.clone(), restrict(name, sql.as_ref(), false)?)))
                    .collect::<Result<_>>()?,
            ),
            ReplicationScope::View {
                name,
                predicate,
                key,
            } => ReplicationScope::View {
                name: name.clone(),
                predicate: restrict(name, predicate.as_ref(), true)?,
                key: key.clone(),
            },
        };
        Ok(RestrictedScope {
            scope,
            names,
            rights: SlotRights {
                db: Arc::clone(self),
                user: user.clone(),
                what: format!("the scope of a subscription for user '{}'", user.name),
                relations,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DataType;

    /// Conditions that begin or end like others, and texts that try to look like a condition.
    #[test]
    fn a_predicate_belongs_to_one_condition() {
        let dir = std::env::temp_dir().join(format!("fdb_scope_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(&dir, crate::DbConfig::default()).unwrap();
        let schema = TableSchema {
            table_id: TableId::default(),
            name: "t".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("a", DataType::Int64, true),
                ColumnDef::new("s", DataType::VarChar, true),
            ],
        };
        let texts = [
            "TRUE",
            "a = 1",
            "a = 1 ",
            "(a = 1)",
            "a = 1 -- )",
            "a = 1 -- ), FALSE) AND (TRUE",
            "a = 1 /* ), FALSE) */",
            "a = 1\n AND a = 2",
            "a = 1 OR s = '\n), FALSE) AND ('",
            "a = 1 OR s = ''')'",
            "COALESCE((a = 1\n), FALSE)",
            "COALESCE((a = 1\n), FALSE) AND (a = 2\n)",
        ];
        for condition in texts {
            for requested in std::iter::once(None).chain(texts.map(Some)) {
                let predicate = restricted(condition, requested);
                check_predicate(&db, &schema, &predicate).unwrap();
                for other in texts {
                    let same = is_restricted_by(&db, &schema, &predicate, other);
                    assert_eq!(same, other == condition, "{other} in {predicate}");
                }
            }
        }
        for tail in [
            " OR (TRUE\n)",
            " AND (TRUE",
            " AND (TRUE\n) OR (TRUE\n)",
            " AND (TRUE) OR (TRUE\n)",
            " AND (\n)",
            " ",
        ] {
            let predicate = restriction("a = 1") + tail;
            assert!(
                !is_restricted_by(&db, &schema, &predicate, "a = 1"),
                "{tail}"
            );
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
