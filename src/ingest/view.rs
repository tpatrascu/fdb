//! Deltas for views that show a projection and filter of one table.
//!
//! [`ViewTarget`] knows which column of the table each output shows and evaluates the view for
//! single rows. [`translate`] turns the rows of a delta into rows of the table, which are then
//! checked and written like those of any table. The stored contents of a materialized view are
//! never read: the snapshot of the transaction decides what the view contains.
//!
//! What a user may read of a table or view is one more view on top of it. [`translate`] then also
//! checks each row against the rights of the user, before anything tells whether its key is taken.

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
use crate::exec::{ExecBatch, MemoryReservation, stop};
use crate::index::key::encode_row_key_prefix;
use crate::rights::{Action, RightsStamp, WriteAccess, WritePolicy, recording_creators};
use crate::sql::binder::{ViewChain, ViewIdentity, resolve_view_chain};
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, TableSchema, Value, row_bytes, same_values,
};

/// What a view shows for a row of its table: a row, or the level whose filter excludes it.
type Image<'v> = std::result::Result<Vec<Value>, &'v Level>;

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
    /// Set if the target belongs to a user. The last level is then what the user reads.
    pub(super) user: Option<RightsStamp>,
    /// What the user and the creators of the views may write. `None` without either.
    pub(super) policy: Option<Arc<WritePolicy>>,
    /// The creators of the views, whose rights are in `policy`.
    creators: Vec<RightsStamp>,
    /// Native scalar functions referenced directly or transitively by views in the chain.
    functions: Vec<crate::exec::udf::FunctionId>,
}

/// A unique index that identifies the stored row behind a row of the view.
#[derive(Debug)]
struct ViewKey {
    index_id: IndexId,
    /// The outputs that show the columns of the index, in its order.
    outputs: Vec<usize>,
}

#[derive(Debug)]
struct Level {
    name: String,
    /// `None` for the right of a user or a creator.
    identity: Option<ViewIdentity>,
    filter: Option<VecExpr>,
    outputs: Vec<(VecExpr, DataType)>,
    columns: SchemaRef,
}

/// Targets are equal if they were resolved from the same views, for the same user and rights.
impl PartialEq for ViewTarget {
    fn eq(&self, other: &Self) -> bool {
        let identities = |target: &Self| -> Vec<Option<ViewIdentity>> {
            let levels = target.levels.iter();
            levels.map(|level| level.identity.clone()).collect()
        };
        identities(self) == identities(other)
            && self.user == other.user
            && self.creators == other.creators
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
    /// `None` if there is no view `name`. With `access`, `name` can also be a table.
    pub(super) fn resolve(
        db: &Database,
        name: &str,
        access: Option<&WriteAccess>,
    ) -> Result<Option<ResolvedView>> {
        let resolve = || resolve_view_chain(db, name, access);
        let (chain, creators) =
            recording_creators(|| crate::stack::preparing(db.memory_manager(), resolve));
        let chain = chain.map_err(|err| match err {
            Error::SqlPlan(reason) => Error::IngestTargetInvalid(reason),
            err => err,
        })?;
        let Some(ViewChain {
            columns,
            table,
            levels,
            writable,
            bare,
            policy,
            functions,
        }) = chain
        else {
            return Ok(None);
        };
        let indexes = db.list_indexes(table.table_id)?;
        let key = find_key(&table, &indexes, &bare);
        if key.is_none() && !(0..table.columns.len()).all(|column| bare.contains(&Some(column))) {
            return Err(Error::IngestTargetInvalid(format!(
                "{} '{name}' does not identify the rows of table '{1}': it must show the \
                 primary key, a unique index over NOT NULL columns, or every column of '{1}'",
                if access.is_some() {
                    "what the user reads of"
                } else {
                    "view"
                },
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
                user: access.map(|access| access.stamp),
                policy: policy.map(Arc::new),
                creators,
                functions,
            },
            columns: Arc::new(ArrowSchema::new(shown)),
            table,
            indexes,
        }))
    }

    /// Fail if a view of the chain is not the one the target was resolved from, or if rights that
    /// it depends on may have changed.
    pub(super) fn check(&self, db: &Database) -> Result<()> {
        if !(db.rights()).are_unchanged(self.user.iter().chain(&self.creators)) {
            return Err(Error::IngestTargetInvalid("the rights changed".into()));
        }
        if !self.functions.is_empty() {
            let catalog = db.function_snapshot();
            if self
                .functions
                .iter()
                .any(|&id| catalog.get_by_id(id).is_none())
            {
                return Err(Error::IngestTargetInvalid(
                    "a native function referenced by the view was dropped".into(),
                ));
            }
            if !db.udf_runtime().is_enabled() {
                return Err(Error::UdfUnavailable {
                    reason: crate::error::UdfUnavailableReason::Disabled,
                });
            }
        }
        for level in &self.levels {
            let Some(identity) = &level.identity else {
                continue;
            };
            let change = match identity {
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
            .filter_map(|level| match level.identity.as_ref()? {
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

    pub(super) fn shows_index(&self, index: &IndexDef) -> bool {
        let mut columns = index.column_indices.iter();
        columns.all(|column| self.bare.contains(&Some(*column)))
    }

    /// Whether the target is a table itself, as a user sees it.
    pub(super) fn is_table(&self) -> bool {
        self.levels.iter().all(|level| level.identity.is_none())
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
                        images[image] = Err(level);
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
/// the columns that the view does not show. Any other inserted row gets their defaults. For the
/// rights of a user, the first is an update.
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
    let policy = view.policy.as_deref();
    #[cfg(test)]
    let policy = policy.filter(|_| !tests::UNCHECKED.get());
    // Missing rights are reported before anything is read.
    let require = |action| policy.map_or(Ok(()), |policy| policy.check_granted(action));

    if let Some(key) = &view.key {
        let mut new_keys = HashMap::with_capacity(new.len());
        for (position, (row, _)) in new.iter().enumerate() {
            stop::check()?;
            let contents = encode_row_key_prefix(row, &key.outputs);
            memory.try_grow(ENTRY_BYTES + contents.capacity())?;
            if new_keys.insert(contents, position).is_some() {
                return Err(table.duplicate_key(key.index_id));
            }
        }
        let mut old_keys: BTreeMap<Vec<u8>, Vec<usize>> = BTreeMap::new();
        for (position, (row, _)) in old.iter().enumerate() {
            stop::check()?;
            let contents = encode_row_key_prefix(row, &key.outputs);
            memory.try_grow(ENTRY_BYTES + contents.capacity())?;
            old_keys.entry(contents).or_default().push(position);
        }
        for contents in old_keys.keys() {
            require(match new_keys.contains_key(contents) {
                true => Action::Update,
                false => Action::Delete,
            })?;
        }
        if new_keys.keys().any(|key| !old_keys.contains_key(key)) {
            require(Action::Insert)?;
        }
        let mut old_keys = old_keys.into_iter();
        loop {
            let mut holders = Vec::new();
            let mut stored = Vec::new();
            for (contents, positions) in old_keys.by_ref().take(CHUNK_ROWS) {
                stop::check()?;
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
                        } else if let Some(policy) = policy {
                            policy.check_delete(&row)?;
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
        if !old.is_empty() {
            require(Action::Delete)?;
        }
        if !new.is_empty() {
            require(Action::Insert)?;
        }
        // Every column is shown, so the row of the view contains the whole stored row.
        for chunk in old.chunks(CHUNK_ROWS) {
            stop::check()?;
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
        if let Some(policy) = policy {
            for (position, _) in &located.rows {
                stop::check()?;
                policy.check_delete(&table.old[*position].0)?;
            }
        }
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
            stop::check()?;
            let mut whole = match change {
                Some(position) => table.old[*position].0.clone(),
                None => defaults.clone(),
            };
            overlay(&mut whole, row, &view.writable);
            let valid = table.schema.validate_row(&whole);
            valid.map_err(|err| invalid(table, &view, err))?;
            memory.try_grow(2 * ENTRY_BYTES + row_bytes(&whole))?;
            pushed.push((row, *copies, *change));
            rows.push(whole);
        }
        if rows.is_empty() {
            break;
        }
        let images = view
            .images(&rows)
            .map_err(|err| failed(table, err, "an inserted"))?;
        for ((expected, _, change), image) in pushed.iter().zip(images) {
            let action = match change {
                Some(_) => Action::Update,
                None => Action::Insert,
            };
            check_image(table, action, expected, image)?;
        }
        for (row, (_, copies, change)) in rows.into_iter().zip(pushed) {
            stop::check()?;
            match (policy, change) {
                (Some(policy), Some(old)) => policy.check_update(&table.old[old].0, &row)?,
                (Some(policy), None) => policy.check_insert(&table.schema, &row)?,
                (None, _) => {}
            }
            if let Some(old) = change {
                table.pairs.insert(old, table.new.len());
            }
            table.new.push((row, copies));
        }
    }
    Ok(located)
}

/// The error for an inserted row that the table cannot store. A user only learns about columns of
/// the target.
fn invalid(table: &TableDelta, view: &ViewTarget, err: Error) -> Error {
    let (Some(_), Some(policy)) = (view.user, &view.policy) else {
        return err;
    };
    let Error::NotNullViolation { column } = &err else {
        return err;
    };
    let columns = &table.schema.columns;
    let shown = (view.writable.iter())
        .position(|written| written.is_some_and(|written| columns[written].name == *column));
    match shown {
        Some(shown) => Error::NotNullViolation {
            column: table.shown_columns.field(shown).name().clone(),
        },
        None => policy.denied(Action::Insert),
    }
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
fn check_image(
    table: &TableDelta,
    action: Action,
    pushed: &[Value],
    image: Image<'_>,
) -> Result<()> {
    let image = image.map_err(|level| match table.policy() {
        // The user, or the creator of a view, could not read its own row.
        Some(policy) if level.identity.is_none() => policy.denied(action),
        // The view can be a hidden one below the target.
        _ if table.user_view().is_some() => {
            table.rejected("the filter of a view excludes an inserted row")
        }
        _ => table.rejected(format!(
            "the filter of view '{}' excludes an inserted row",
            level.name
        )),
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

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::SqlSession;
    use crate::ingest::{IngestCounts, IngestDelta};

    thread_local! {
        /// Let [`translate`] pass rows without comparing them with the rights.
        pub(super) static UNCHECKED: Cell<bool> = const { Cell::new(false) };
    }

    /// The transaction has to refuse what the first check misses, and in the next call as well.
    #[test]
    fn a_session_hands_the_rights_to_the_transaction() {
        let dir = std::env::temp_dir().join(format!("fdb_unchecked_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, crate::DbConfig::default()).unwrap());
        let mut session = SqlSession::new(Arc::clone(&db));
        session
            .execute_batch(
                "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, code BIGINT);
                 CREATE UNIQUE INDEX t_code ON t (code);
                 CREATE MATERIALIZED VIEW m AS SELECT id AS i, a AS x, code AS c FROM t;
                 INSERT INTO t VALUES (1, 1, 1), (2, 2, 2);
                 CREATE USER u;
                 GRANT SELECT, INSERT (id), UPDATE (a), DELETE ON t TO u WHERE id <> 2;
                 GRANT SELECT, INSERT (i), UPDATE (x), DELETE ON m TO u;
                 GRANT UPDATE (x), DELETE ON m TO u WHERE i <> 2",
            )
            .unwrap();
        let row = |id, a, code: Option<i64>| {
            vec![
                Value::Int64(id),
                Value::Int64(a),
                code.map_or(Value::Null, Value::Int64),
            ]
        };
        let new = row(3, 1, None);
        let old = row(1, 1, Some(1));
        let forbidden = [
            ("INSERT", vec![(new, 1)]),
            // Once in place, and once with another unique key.
            ("UPDATE", vec![(old.clone(), -1), (row(1, 1, None), 1)]),
            ("UPDATE", vec![(old.clone(), -1), (row(1, 5, Some(9)), 1)]),
        ];
        let hidden = [("DELETE", vec![(row(2, 2, Some(2)), -1)])];
        session.set_user(Some("u")).unwrap();
        for relation in ["t", "m"] {
            // The table hides the second row from the user, so only the view gets this far.
            let more = if relation == "m" { &hidden[..] } else { &[] };
            for (action, rows) in forbidden.iter().chain(more) {
                let target = session.ingest_target(relation).unwrap();
                let (values, weights): (Vec<_>, Vec<i64>) = rows.iter().cloned().unzip();
                let batch = rows_to_record_batch(target.schema(), &values).unwrap();
                let rows = ExecBatch::with_weights(batch, weights.into()).unwrap();
                let delta = [IngestDelta { target, rows }];
                let denied = |result: Result<IngestCounts>| match result {
                    Err(Error::AccessDenied { action: found, .. }) => assert_eq!(found, *action),
                    other => panic!("{relation} {action}: {other:?}"),
                };
                denied(session.apply_zset(&delta));
                UNCHECKED.set(true);
                let passed = session.check_zset(&delta);
                let result = session.apply_zset(&delta);
                UNCHECKED.set(false);
                passed.unwrap();
                denied(result);
            }
        }
        session.set_user(None).unwrap();
        let rows = session.execute("SELECT * FROM t WHERE a = id AND code = id");
        let crate::SqlResult::Query { rows, .. } = rows.unwrap() else {
            unreachable!();
        };
        assert_eq!(rows.len(), 2);
        drop(session);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
