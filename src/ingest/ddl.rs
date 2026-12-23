//! Repeats changes of the schema of a source on its copies.

use super::frame::RelationShape;
use super::subscription::{RelationId, RelationMapping, ReplicationScope, SubscriptionEntry};
use crate::cdc::CdcDdlEvent;
use crate::db::{Database, DdlCaller};
use crate::error::{Error, Result};
use crate::types::TableId;

fn invalid(what: String) -> Error {
    Error::SubscriptionInvalid(what)
}

/// The copy of a table. Fails unless `version` is the next one of the source, if it is given.
fn copy_of(
    entry: &SubscriptionEntry,
    table: TableId,
    version: Option<u32>,
) -> Result<&RelationMapping> {
    let mut relations = entry.relations.iter();
    let copy = relations
        .find(|r| r.source == RelationId::Table(table))
        .ok_or_else(|| {
            invalid(format!(
                "the source changed table ID {}, which is not copied",
                table.0
            ))
        })?;
    if version.is_some_and(|version| copy.source_version.checked_add(1) != Some(version)) {
        return Err(invalid(format!(
            "changes of the schema of table ID {} are missing",
            table.0
        )));
    }
    Ok(copy)
}

impl Database {
    /// Apply `event`, which the source committed at `commit_ts`. The new mapping and position are
    /// in the same catalog image as the change itself, so after a crash all of them are there or
    /// none.
    ///
    /// The caller must have no open transaction, because dropping a table waits for a moment
    /// without any. It must not hold up the source either.
    pub(super) fn apply_ddl(
        &self,
        entry: &SubscriptionEntry,
        event: CdcDdlEvent,
        commit_ts: u64,
    ) -> Result<()> {
        // Changes the mapping of the copy and the position.
        let update = |version: Option<u32>| {
            move |entry: &mut SubscriptionEntry, copy: TableId| {
                let mut relations = entry.relations.iter_mut();
                if let Some(relation) = relations.find(|r| r.local_table == copy)
                    && let Some(version) = version
                {
                    relation.source_version = version;
                }
                entry.ddl_applied_ts = commit_ts;
            }
        };
        let id = entry.id;
        match event {
            CdcDdlEvent::CreateTable {
                table_id,
                schema,
                primary_key,
            } => {
                let known = |r: &RelationMapping| r.source == RelationId::Table(table_id);
                if entry.scope != ReplicationScope::AllTables
                    || schema.table_id != table_id
                    || entry.relations.iter().any(known)
                {
                    return Err(invalid(format!(
                        "the source created table ID {}, which is already copied or not in the scope",
                        table_id.0
                    )));
                }
                let shape = RelationShape::of_table(&schema, &primary_key);
                self.create_copy(entry, shape, Some(commit_ts)).map(drop)
            }
            CdcDdlEvent::AddColumn {
                table_id,
                schema_version,
                column,
            } => {
                let copy = copy_of(entry, table_id, Some(schema_version))?.local_table;
                let update = &update(Some(schema_version));
                self.add_column_as(copy, column, DdlCaller::Applier { id, update })
                    .map(drop)
            }
            CdcDdlEvent::RenameTable {
                table_id,
                schema_version,
                new_name,
                ..
            } => {
                let copy = copy_of(entry, table_id, Some(schema_version))?.local_table;
                let name = format!("{}{new_name}", entry.name_prefix);
                let update = &update(Some(schema_version));
                self.rename_table_as(copy, name, DdlCaller::Applier { id, update })
            }
            CdcDdlEvent::DropTable { table_id } => {
                let copy = copy_of(entry, table_id, None)?.local_table;
                let name = self.table_schema(copy)?.name;
                // The mapping goes along with the table.
                let update = &update(None);
                self.drop_table_as(&name, DdlCaller::Applier { id, update }, None)
            }
        }
    }
}
