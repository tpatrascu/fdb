//! Deltas for views that show a projection and filter of one table.
//!
//! [`ViewTarget`] knows which column of the table each output shows and evaluates the view for
//! single rows. [`translate`] turns the rows of a delta into rows of the table, which are then
//! checked and written like those of any table. The stored contents of a materialized view are
//! never read: the snapshot of the transaction decides what the view contains.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema as ArrowSchema, SchemaRef};
use arrow_select::filter::filter_record_batch;

use super::ConflictKind;
use super::apply::{CHUNK_ROWS, Conflicts, ENTRY_BYTES, TableDelta};
use super::locate::{Located, key_holder, locate};
use crate::db::{Database, OwnedTransaction};
use crate::dbsp::usage::ViewUses;
use crate::error::{Error, Result};
use crate::exec::batch::rows_to_record_batch;
use crate::exec::vec_expr::VecExpr;
use crate::exec::{ExecBatch, MemoryReservation};
use crate::index::key::encode_row_key_prefix;
use crate::sql::binder::{ViewChain, ViewIdentity, resolve_view_chain};
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, TableSchema, Value, row_bytes, same_values,
};

/// What a view shows for a row of its table: a row, or the name of the view whose filter
/// excludes it.
type Image<'v> = std::result::Result<Vec<Value>, &'v str>;

/// A resolved view, ready to translate rows.
#[derive(Debug)]
pub(super) struct ViewTarget {
    /// From the view that reads the table up to the target.
    levels: Vec<Level>,
    /// The columns of the table, all nullable: rows are evaluated before they are validated.
    table_columns: SchemaRef,
    /// The table column each output writes, unless it is read-only.
    writable: Vec<Option<usize>>,
    /// The table column each output shows unchanged. Without a key, this covers all of them.
    bare: Vec<Option<usize>>,
    key: Option<ViewKey>,
}

/// A unique index that identifies the stored row behind a row of the view.
#[derive(Debug)]
struct ViewKey {
    index_id: IndexId,
    index_name: String,
    /// The outputs that show the columns of the index, in its order.
    outputs: Vec<usize>,
}

#[derive(Debug)]
struct Level {
    name: String,
    identity: ViewIdentity,
    filter: Option<VecExpr>,
    outputs: Vec<(VecExpr, DataType)>,
    columns: SchemaRef,
}

/// Targets are equal if they were resolved from the same views.
impl PartialEq for ViewTarget {
    fn eq(&self, other: &Self) -> bool {
        let identities = |target: &Self| -> Vec<ViewIdentity> {
            let levels = target.levels.iter();
            levels.map(|level| level.identity.clone()).collect()
        };
        identities(self) == identities(other)
    }
}

impl Eq for ViewTarget {}

/// A resolved view with the current state of its table.
pub(super) struct ResolvedView {
    pub(super) target: ViewTarget,
    pub(super) columns: SchemaRef,
    pub(super) table: TableSchema,
    pub(super) indexes: Vec<IndexDef>,
}

impl ViewTarget {
    /// `None` if there is no view `name`.
    pub(super) fn resolve(db: &Database, name: &str) -> Result<Option<ResolvedView>> {
        let chain = crate::stack::preparing(db.memory_manager(), || resolve_view_chain(db, name))
            .map_err(|err| match err {
            Error::SqlPlan(reason) => Error::IngestTargetInvalid(reason),
            err => err,
        })?;
        let Some(ViewChain {
            columns,
            table,
            levels,
            writable,
            bare,
        }) = chain
        else {
            return Ok(None);
        };
        let indexes = db.list_indexes(table.table_id)?;
        let key = find_key(&table, &indexes, &bare);
        if key.is_none() && !(0..table.columns.len()).all(|column| bare.contains(&Some(column))) {
            return Err(Error::IngestTargetInvalid(format!(
                "view '{name}' does not identify the rows of table '{0}': it must show the \
                 primary key, a unique index over NOT NULL columns, or every column of '{0}'",
                table.name
            )));
        }

        let nullable = |types: &mut dyn Iterator<Item = (String, DataType)>| {
            let fields: Vec<Field> = types
                .map(|(name, data_type)| ColumnDef::new(name, data_type, true).to_arrow_field())
                .collect();
            Arc::new(ArrowSchema::new(fields))
        };
        let levels = levels
            .into_iter()
            .map(|level| {
                let outputs: Vec<_> = level
                    .outputs
                    .iter()
                    .map(|expr| {
                        let data_type = expr.inferred_type().ok_or_else(|| {
                            Error::IngestTargetInvalid(format!(
                                "view '{}' has an untyped column",
                                level.name
                            ))
                        })?;
                        Ok((VecExpr::from_bound(expr), data_type))
                    })
                    .collect::<Result<_>>()?;
                let types = outputs.iter().enumerate();
                Ok(Level {
                    columns: nullable(&mut types.map(|(i, (_, ty))| (format!("c{i}"), *ty))),
                    filter: level.filter.as_ref().map(VecExpr::from_bound),
                    name: level.name,
                    identity: level.identity,
                    outputs,
                })
            })
            .collect::<Result<_>>()?;
        let types = table.columns.iter();
        let shown: Vec<Field> = columns
            .into_iter()
            .map(|c| ColumnDef::new(c.name, c.data_type, c.nullable).to_arrow_field())
            .collect();
        Ok(Some(ResolvedView {
            target: Self {
                levels,
                table_columns: nullable(&mut types.map(|c| (c.name.clone(), c.data_type))),
                writable,
                bare,
                key,
            },
            columns: Arc::new(ArrowSchema::new(shown)),
            table,
            indexes,
        }))
    }

    /// Fail if a view of the chain is not the one the target was resolved from.
    pub(super) fn check(&self, db: &Database) -> Result<()> {
        for level in &self.levels {
            let change = match &level.identity {
                ViewIdentity::Ordinary { id, generations } => match db.trigger_generations(*id) {
                    Some(now) if now == *generations => continue,
                    Some(_) => "has other triggers",
                    None => "no longer exists",
                },
                ViewIdentity::Materialized {
                    name,
                    registration_id,
                } => match db.get_view(name) {
                    Some(view) if view.registration_id() == *registration_id => continue,
                    Some(_) => "was created again",
                    None => "no longer exists",
                },
            };
            return Err(Error::IngestTargetInvalid(format!(
                "view '{}' {change}",
                level.name
            )));
        }
        Ok(())
    }

    /// Keep the materialized views of the chain from expiring until the result drops.
    pub(super) fn begin_use(&self, db: &Database) -> Result<ViewUses> {
        let stamps: Vec<_> = self
            .levels
            .iter()
            .filter_map(|level| match &level.identity {
                ViewIdentity::Ordinary { .. } => None,
                ViewIdentity::Materialized {
                    name,
                    registration_id,
                } => Some((name.clone(), *registration_id)),
            })
            .collect();
        db.use_views(&stamps).map_err(|_| {
            Error::IngestTargetInvalid(
                "a materialized view of the target was dropped or created again".into(),
            )
        })
    }

    pub(super) fn has_key(&self) -> bool {
        self.key.is_some()
    }

    /// What the view shows for rows of the table. Uses the evaluator of the circuits, so that
    /// computed values are the same bit by bit, and like them evaluates no output for a row that
    /// a filter excludes.
    fn images(&self, rows: &[Vec<Value>]) -> Result<Vec<Image<'_>>> {
        let mut images: Vec<Image<'_>> = vec![Ok(Vec::new()); rows.len()];
        let mut kept: Vec<usize> = (0..rows.len()).collect();
        let mut batch = rows_to_record_batch(&self.table_columns, rows)?;
        for level in &self.levels {
            if let Some(filter) = &level.filter {
                let passes = filter.eval_bool_mask(&batch, &[])?;
                batch = filter_record_batch(&batch, &passes)?;
                let mut passes = passes.values().iter();
                kept.retain(|&image| {
                    let passes = passes.next().expect("a value for each row");
                    if !passes {
                        images[image] = Err(&level.name);
                    }
                    passes
                });
            }
            let columns = level
                .outputs
                .iter()
                .map(|(expr, data_type)| expr.eval_array(&batch, &[], *data_type))
                .collect::<Result<_>>()?;
            batch = RecordBatch::try_new(Arc::clone(&level.columns), columns)?;
        }
        let mut shown = Vec::with_capacity(kept.len());
        ExecBatch::new(batch).append_rows(&mut shown)?;
        for (image, row) in kept.into_iter().zip(shown) {
            images[image] = Ok(row);
        }
        Ok(images)
    }

    /// [`Self::images`] for rows the table contains. An expression can fail for them in an ordinary
    /// view, which a query of the view would report too. Leaves out the cause, which could contain
    /// a value that the view hides.
    fn stored_images(&self, rows: &[Vec<Value>]) -> Result<Vec<Image<'_>>> {
        self.images(rows).map_err(|err| match err {
            Error::SqlExec(_) | Error::Arrow(_) => {
                Error::SqlExec("an expression of the view fails for a stored row".into())
            }
            err => err,
        })
    }

    /// What the view shows for one stored row, if it shows the row.
    pub(super) fn image(&self, row: &[Value]) -> Result<Option<Vec<Value>>> {
        let mut images = self.stored_images(&[row.to_vec()])?;
        Ok(images.pop().and_then(|image| image.ok()))
    }
}

/// The primary key, or else another unique index, if the view shows all its columns and none can
/// be `NULL`.
fn find_key(table: &TableSchema, indexes: &[IndexDef], bare: &[Option<usize>]) -> Option<ViewKey> {
    let key = |index: &IndexDef| {
        let output = |column: &usize| {
            (!table.columns[*column].nullable)
                .then(|| bare.iter().position(|shown| *shown == Some(*column)))
                .flatten()
        };
        Some(ViewKey {
            index_id: index.index_id,
            index_name: index.name.clone(),
            outputs: index
                .column_indices
                .iter()
                .map(output)
                .collect::<Option<_>>()?,
        })
    };
    let primary = indexes.iter().filter(|index| index.is_primary);
    let others = indexes
        .iter()
        .filter(|index| index.unique && !index.is_primary);
    primary.chain(others).find_map(key)
}

/// Replace the rows of the view in `table` by rows of the table, and find the retracted ones.
///
/// A retraction and an insertion with the same key belong to one stored row: the insertion keeps
/// the columns that the view does not show. Any other inserted row gets their defaults.
pub(super) fn translate(
    txn: &OwnedTransaction,
    table: &mut TableDelta,
    conflicts: &mut Conflicts,
    memory: &mut MemoryReservation,
) -> Result<Located> {
    let view = Arc::clone(table.view.as_ref().expect("delta for a view"));
    let old = std::mem::take(&mut table.old);
    let new = std::mem::take(&mut table.new);
    // The stored row that each inserted row changes, as a position in `table.old`.
    let mut changes: Vec<Option<usize>> = vec![None; new.len()];
    // Insertions that belong to a conflicting retraction. One edit is reported once.
    let mut skipped = vec![false; new.len()];
    let mut located = Located::default();

    if let Some(key) = &view.key {
        let mut new_keys = HashMap::with_capacity(new.len());
        for (position, (row, _)) in new.iter().enumerate() {
            let contents = encode_row_key_prefix(row, &key.outputs);
            memory.try_grow(ENTRY_BYTES + contents.capacity())?;
            if new_keys.insert(contents, position).is_some() {
                return Err(table.rejected(format!(
                    "two inserted rows have the same key in unique index '{}'",
                    key.index_name
                )));
            }
        }
        let mut old_keys: BTreeMap<Vec<u8>, Vec<usize>> = BTreeMap::new();
        for (position, (row, _)) in old.iter().enumerate() {
            let contents = encode_row_key_prefix(row, &key.outputs);
            memory.try_grow(ENTRY_BYTES + contents.capacity())?;
            old_keys.entry(contents).or_default().push(position);
        }
        let mut old_keys = old_keys.into_iter();
        loop {
            let mut holders = Vec::new();
            let mut stored = Vec::new();
            for (contents, positions) in old_keys.by_ref().take(CHUNK_ROWS) {
                let mut holder = None;
                if let Some(row) = key_holder(txn, table, key.index_id, &contents)? {
                    memory.try_grow(ENTRY_BYTES + row_bytes(&row.values))?;
                    stored.push(row.values);
                    holder = Some(row.row_id);
                }
                holders.push((new_keys.get(&contents).copied(), positions, holder));
            }
            if holders.is_empty() {
                break;
            }
            let images = view.stored_images(&stored)?;
            let mut stored = stored.into_iter().zip(images);
            for (inserted, positions, holder) in holders {
                let found = holder.map(|row_id| {
                    let (row, image) = stored.next().expect("a row for each holder");
                    (row_id, row, image)
                });
                let mut unchanged = None;
                for position in positions {
                    let expected = &old[position].0;
                    match &found {
                        Some((_, _, Ok(image))) if same_values(image, expected) => {
                            unchanged = Some(position);
                        }
                        Some((_, _, Ok(image))) => {
                            conflicts.add(
                                table,
                                ConflictKind::RowChanged,
                                Some(expected),
                                Some(image),
                            );
                        }
                        _ => conflicts.add(table, ConflictKind::RowMissing, Some(expected), None),
                    }
                }
                match (unchanged, found) {
                    (Some(_), Some((row_id, row, _))) => {
                        if let Some(inserted) = inserted {
                            changes[inserted] = Some(table.old.len());
                        }
                        located.rows.push((table.old.len(), row_id));
                        table.old.push((row, 1));
                    }
                    (_, found) => {
                        located.changed.extend(found.map(|(row_id, ..)| row_id));
                        if let Some(inserted) = inserted {
                            skipped[inserted] = true;
                        }
                    }
                }
            }
        }
    } else {
        // Every column is shown, so the row of the view contains the whole stored row.
        for chunk in old.chunks(CHUNK_ROWS) {
            let mut stored = Vec::with_capacity(chunk.len());
            for (row, _) in chunk {
                let mut whole = vec![Value::Null; table.schema.columns.len()];
                overlay(&mut whole, row, &view.bare);
                memory.try_grow(ENTRY_BYTES + row_bytes(&whole))?;
                stored.push(whole);
            }
            let images = view
                .images(&stored)
                .map_err(|err| failed(table, err, "a retracted"))?;
            for (((expected, copies), whole), image) in chunk.iter().zip(stored).zip(images) {
                if image.is_ok_and(|image| same_values(&image, expected)) {
                    table.old.push((whole, *copies));
                } else {
                    // The view never shows such a row.
                    conflicts.add(table, ConflictKind::RowMissing, Some(expected), None);
                }
            }
        }
        located = locate(txn, table, conflicts, memory)?;
    }

    let defaults: Vec<Value> = (table.schema.columns.iter())
        .map(|column| column.default.clone().unwrap_or(Value::Null))
        .collect();
    let mut inserted = (new.iter().zip(&changes).zip(&skipped))
        .filter(|(_, skipped)| !**skipped)
        .map(|(row, _)| row);
    loop {
        let mut pushed = Vec::new();
        let mut rows = Vec::new();
        for ((row, copies), change) in inserted.by_ref().take(CHUNK_ROWS) {
            let mut whole = match change {
                Some(position) => table.old[*position].0.clone(),
                None => defaults.clone(),
            };
            overlay(&mut whole, row, &view.writable);
            table.schema.validate_row(&whole)?;
            memory.try_grow(ENTRY_BYTES + row_bytes(&whole))?;
            pushed.push((row, *copies));
            rows.push(whole);
        }
        if rows.is_empty() {
            break;
        }
        let images = view
            .images(&rows)
            .map_err(|err| failed(table, err, "an inserted"))?;
        for ((expected, _), image) in pushed.iter().zip(images) {
            check_image(table, expected, image)?;
        }
        let rows = rows.into_iter().zip(pushed);
        table
            .new
            .extend(rows.map(|(row, (_, copies))| (row, copies)));
    }
    Ok(located)
}

/// The error for a row whose image cannot be computed. Leaves out the cause, which could contain a
/// value that the view hides.
fn failed(table: &TableDelta, err: Error, row: &str) -> Error {
    match err {
        Error::SqlExec(_) | Error::Arrow(_) => {
            table.rejected(format!("an expression of the view fails for {row} row"))
        }
        err => err,
    }
}

/// Copy the values of `row`, a row of the view, to their columns in a row of the table.
fn overlay(whole: &mut [Value], row: &[Value], columns: &[Option<usize>]) {
    for (value, column) in row.iter().zip(columns) {
        if let Some(column) = column {
            whole[*column] = value.clone();
        }
    }
}

/// Fail unless the view will show the inserted row as it was pushed.
fn check_image(table: &TableDelta, pushed: &[Value], image: Image<'_>) -> Result<()> {
    let image = image.map_err(|view| {
        table.rejected(format!(
            "the filter of view '{view}' excludes an inserted row"
        ))
    })?;
    let differs = (0..image.len()).find(|&c| !same_values(&image[c..=c], &pushed[c..=c]));
    match differs {
        None => Ok(()),
        Some(column) => Err(table.rejected(format!(
            "read-only column '{}' of an inserted row does not have the value the view computes",
            table.shown_columns.field(column).name()
        ))),
    }
}
