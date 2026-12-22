//! Check a delta against the snapshot of a transaction, then write it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{Field, Schema as ArrowSchema, SchemaRef};

use super::locate::{Located, locate};
use super::view::{ViewTarget, translate};
use super::{ConflictKind, IngestCounts, IngestTarget, MAX_REPORTED_CONFLICTS, RowConflict};
use crate::cdc::fold_weighted_rows;
use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::{ExecBatch, MemoryReservation};
use crate::index::key::{
    encode_row_index_entry, encode_row_key_prefix, row_key_has_null, strip_row_id,
};
use crate::types::{
    DataType, IndexDef, IndexId, OrdValue, RowId, RowTuple, TableId, TableSchema, Value, Weight,
    row_bytes, same_values, values_to_tuple,
};

/// Input rows converted at a time.
pub(super) const CHUNK_ROWS: usize = 1024;
/// Approximate bytes a stored row or key needs in a map besides its own contents.
pub(super) const ENTRY_BYTES: usize = 64;

/// The changes for one target, which may be split over several batches.
pub(super) struct TargetRows<'a> {
    pub(super) target: &'a IngestTarget,
    pub(super) batches: &'a [ExecBatch],
}

/// A folded delta for one table and how it will be written.
///
/// The rows of a delta for a view are those of the view until [`translate`] has replaced them.
pub(super) struct TableDelta {
    relation: String,
    pub(super) id: TableId,
    pub(super) schema: TableSchema,
    pub(super) view: Option<Arc<ViewTarget>>,
    /// The columns of the relation that the delta names.
    pub(super) shown_columns: SchemaRef,
    /// The positions of all columns of the target. Reads use it as their projection, so that a
    /// column added during the call cannot make a stored row look different.
    pub(super) columns: Vec<usize>,
    pub(super) indexes: Vec<IndexDef>,
    /// Retracted rows and their number of copies.
    pub(super) old: Vec<(Vec<Value>, u64)>,
    /// Inserted rows and their number of copies.
    pub(super) new: Vec<(Vec<Value>, u64)>,
    /// For every unique index, the keys without `NULL` of the inserted rows.
    new_keys: Vec<(IndexId, BTreeMap<Vec<u8>, usize>)>,
    /// Retracted rows that turn into an inserted row in place. Positions in `old` and `new`.
    updates: HashMap<usize, usize>,
}

impl TableDelta {
    pub(super) fn primary_key(&self) -> Option<&IndexDef> {
        self.indexes.iter().find(|index| index.is_primary)
    }

    pub(super) fn index_columns(&self, id: IndexId) -> &[usize] {
        let index = self.indexes.iter().find(|index| index.index_id == id);
        &index.expect("index of this table").column_indices
    }

    pub(super) fn rejected(&self, reason: impl Into<String>) -> Error {
        rejected(&self.relation, reason)
    }

    /// A stored row as the relation shows it. `None` if a filter of the view excludes it.
    fn shown(&self, row: &[Value]) -> Result<Option<Vec<Value>>> {
        match &self.view {
            Some(view) => view.image(row),
            None => Ok(Some(row.to_vec())),
        }
    }

    /// Check everything about the inserted rows that does not depend on stored rows, and pair
    /// the rows to update in place.
    fn plan_new_rows(&mut self, page_size: usize, memory: &mut MemoryReservation) -> Result<()> {
        let has_key = self.primary_key().is_some();
        if has_key
            && self
                .old
                .iter()
                .chain(&self.new)
                .any(|(_, copies)| *copies > 1)
        {
            return Err(self.rejected("a row of a table with a primary key has a weight above 1"));
        }
        for index in &self.indexes {
            let mut keys = BTreeMap::new();
            for (position, (row, copies)) in self.new.iter().enumerate() {
                // The same limit applies to every row ID, so this fails before the first write.
                let entry =
                    encode_row_index_entry(row, &index.column_indices, RowId(0), page_size)?;
                if !index.unique || row_key_has_null(row, &index.column_indices) {
                    continue;
                }
                let key = strip_row_id(&entry).to_vec();
                memory.try_grow(ENTRY_BYTES + key.capacity())?;
                if *copies > 1 || keys.insert(key, position).is_some() {
                    return Err(self.rejected(format!(
                        "two inserted rows have the same key in unique index '{}'",
                        index.name
                    )));
                }
            }
            if index.unique {
                self.new_keys.push((index.index_id, keys));
            }
        }

        let Some(key) = self.primary_key() else {
            return Ok(());
        };
        let (_, new_keys) = self
            .new_keys
            .iter()
            .find(|(id, _)| *id == key.index_id)
            .expect("primary keys are unique");
        let mut updates = HashMap::new();
        for (old_position, (old, _)) in self.old.iter().enumerate() {
            let old_key = encode_row_key_prefix(old, &key.column_indices);
            let Some(&new_position) = new_keys.get(&old_key) else {
                continue;
            };
            let new = &self.new[new_position].0;
            let same_key = |index: &IndexDef| {
                index
                    .column_indices
                    .iter()
                    .all(|&c| same_values(&old[c..=c], &new[c..=c]))
            };
            if self.indexes.iter().filter(|i| i.unique).all(same_key) {
                memory.try_grow(ENTRY_BYTES)?;
                updates.insert(old_position, new_position);
            }
        }
        self.updates = updates;
        Ok(())
    }
}

fn rejected(relation: &str, reason: impl Into<String>) -> Error {
    Error::IngestRejected {
        relation: relation.into(),
        reason: reason.into(),
    }
}

/// Counts all conflicts of a call and keeps the first ones.
#[derive(Default)]
pub(super) struct Conflicts {
    total: usize,
    rows: Vec<RowConflict>,
}

impl Conflicts {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// Add a conflict with rows as the relation shows them.
    pub(super) fn add(
        &mut self,
        table: &TableDelta,
        kind: ConflictKind,
        expected: Option<&[Value]>,
        current: Option<&[Value]>,
    ) {
        self.total += 1;
        if self.rows.len() < MAX_REPORTED_CONFLICTS {
            self.rows.push(RowConflict {
                relation: table.relation.clone(),
                kind,
                expected: expected.map(values_to_tuple),
                current: current.map(values_to_tuple),
            });
        }
    }

    /// Add a conflict of a retracted row, with rows as they are stored.
    pub(super) fn add_old(
        &mut self,
        table: &TableDelta,
        kind: ConflictKind,
        expected: &[Value],
        current: Option<&[Value]>,
    ) -> Result<()> {
        if self.rows.len() >= MAX_REPORTED_CONFLICTS {
            self.total += 1;
            return Ok(());
        }
        let expected = table.shown(expected)?;
        let shown = match current {
            Some(row) => table.shown(row)?,
            None => None,
        };
        let kind = match kind {
            // The view does not show the changed row.
            ConflictKind::RowChanged if shown.is_none() => ConflictKind::RowMissing,
            kind => kind,
        };
        self.add(table, kind, expected.as_deref(), shown.as_deref());
        Ok(())
    }

    fn add_new(
        &mut self,
        txn: &OwnedTransaction,
        table: &TableDelta,
        index: &IndexDef,
        holder: RowId,
    ) -> Result<()> {
        let mut current = None;
        if self.rows.len() < MAX_REPORTED_CONFLICTS
            && let Some(row) = txn.get_projected(table.id, holder, Some(&table.columns))?
        {
            current = table.shown(&row.values)?;
        }
        let kind = if index.is_primary {
            ConflictKind::KeyExists
        } else {
            ConflictKind::UniqueTaken(index.name.clone())
        };
        self.add(table, kind, None, current.as_deref());
        Ok(())
    }
}

pub(super) fn apply(txn: &mut OwnedTransaction, delta: &[TargetRows<'_>]) -> Result<IngestCounts> {
    let manager = Arc::clone(txn.db().memory_manager());
    let mut memory = manager.reserve("ingest", None);
    let result = crate::stack::charging(Some(manager), || apply_checked(txn, delta, &mut memory));
    result.map_err(|err| {
        // A schema change does not wait for this transaction. If one caused the error, say so
        // instead of blaming the rows.
        let may_be_stale = matches!(
            err,
            Error::IngestConflict { .. }
                | Error::InvalidSchema(_)
                | Error::TypeMismatch { .. }
                | Error::NotNullViolation { .. }
                | Error::UniqueViolation { .. }
                | Error::TableIdNotFound(_)
                | Error::IndexIdNotFound(_)
        );
        let stale = may_be_stale
            .then(|| delta.iter().find_map(|d| d.target.check(txn.db()).err()))
            .flatten();
        stale.unwrap_or(err)
    })
}

fn apply_checked(
    txn: &mut OwnedTransaction,
    delta: &[TargetRows<'_>],
    memory: &mut MemoryReservation,
) -> Result<IngestCounts> {
    for delta in delta {
        txn.check_write(delta.target.table_id)?;
    }
    let mut tables = fold_input(txn.db(), delta, memory)?;
    // Until the rows are written.
    let _uses = delta
        .iter()
        .filter_map(|delta| delta.target.view.as_ref())
        .map(|view| view.begin_use(txn.db()))
        .collect::<Result<Vec<_>>>()?;

    let mut conflicts = Conflicts::default();
    let mut concurrent = None;
    let mut located = Vec::with_capacity(tables.len());
    for table in &mut tables {
        let found = if table.view.is_some() {
            let found = translate(txn, table, &mut conflicts, memory)?;
            table.plan_new_rows(txn.db().config().page_size, memory)?;
            found
        } else {
            locate(txn, table, &mut conflicts, memory)?
        };
        concurrent = concurrent.or(probe_new_keys(txn, table, &found, &mut conflicts)?);
        located.push(found);
    }
    if conflicts.total > 0 {
        return Err(Error::IngestConflict {
            read_ts: txn.read_ts(),
            total: conflicts.total,
            rows: conflicts.rows,
        });
    }
    if let Some(err) = concurrent {
        return Err(err);
    }

    let mut counts = IngestCounts::default();
    for (table, found) in tables.into_iter().zip(located) {
        write(txn, table, &found, &mut counts)?;
    }
    Ok(counts)
}

/// Fold and check the input without reading any row from storage.
fn fold_input(
    db: &Database,
    delta: &[TargetRows<'_>],
    memory: &mut MemoryReservation,
) -> Result<Vec<TableDelta>> {
    let limit = match db.config().ingest.max_rows_per_txn {
        0 => u64::MAX,
        rows => rows as u64,
    };
    let mut total = 0u64;
    let mut seen = HashSet::new();
    let mut tables = Vec::with_capacity(delta.len());
    for TargetRows { target, batches } in delta {
        let (schema, indexes) = target.check(db)?;
        let relation = target.relation();
        if !seen.insert(target.table_id) {
            return Err(rejected(
                relation,
                format!("the call has two deltas for table '{}'", schema.name),
            ));
        }
        for rows in *batches {
            check_shape(relation, &target.schema, rows)?;
        }
        let checked = target.view.is_none().then_some(&schema);

        let folded = fold_weighted_rows(
            batches.iter().flat_map(|rows| input_rows(checked, rows)),
            |row| {
                let bytes = ENTRY_BYTES + row_bytes(row.iter().map(|value| &value.0));
                memory.try_grow(bytes).map(|_| ())
            },
            || rejected(relation, "the weights of a row overflow"),
        )?;
        let mut table = TableDelta {
            relation: relation.into(),
            id: target.table_id,
            view: target.view.clone(),
            shown_columns: Arc::clone(&target.schema),
            columns: (0..schema.columns.len()).collect(),
            schema,
            indexes,
            old: Vec::new(),
            new: Vec::new(),
            new_keys: Vec::new(),
            updates: HashMap::new(),
        };
        let keyed_view = table.view.as_ref().is_some_and(|view| view.has_key());
        for (row, weight) in folded {
            let copies = weight.unsigned_abs();
            if keyed_view && copies > 1 {
                return Err(table.rejected("a row of a view with a key has a weight above 1"));
            }
            total = match total.checked_add(copies) {
                Some(total) if total <= limit => total,
                _ => {
                    return Err(table.rejected(format!(
                        "the call changes more than {limit} rows (ingest.max_rows_per_txn)"
                    )));
                }
            };
            let row = row.into_iter().map(|value| value.0).collect();
            let side = if weight < 0 {
                &mut table.old
            } else {
                &mut table.new
            };
            side.push((row, copies));
        }
        if table.view.is_none() {
            table.plan_new_rows(db.config().page_size, memory)?;
        }
        tables.push(table);
    }
    Ok(tables)
}

fn check_shape(relation: &str, schema: &ArrowSchema, rows: &ExecBatch) -> Result<()> {
    let batch = rows.batch.schema();
    if batch.fields().len() != schema.fields().len() {
        return Err(rejected(
            relation,
            format!(
                "the delta has {} columns, the target has {}",
                batch.fields().len(),
                schema.fields().len()
            ),
        ));
    }
    for (field, column) in batch.fields().iter().zip(schema.fields()) {
        let fdb_type = |field: &Field| DataType::from_arrow_type(field.data_type());
        if field.name() != column.name() || fdb_type(field) != fdb_type(column) {
            return Err(rejected(
                relation,
                format!(
                    "column '{}' of type {} does not match column '{}' of type {}",
                    field.name(),
                    field.data_type(),
                    column.name(),
                    fdb_type(column).map_or("unknown", DataType::name)
                ),
            ));
        }
    }
    // The fields of a batch are public, so its constructor may not have checked the weights.
    if let Some(weights) = &rows.weights
        && (weights.len() != rows.num_rows() || weights.null_count() > 0)
    {
        return Err(rejected(relation, "a row has no weight"));
    }
    Ok(())
}

/// The rows of a batch with their weights, checked against the columns of `schema` if given.
fn input_rows<'a>(
    schema: Option<&'a TableSchema>,
    rows: &'a ExecBatch,
) -> impl Iterator<Item = Result<(RowTuple, Weight)>> + 'a {
    let weights = rows.weights_slice();
    (0..rows.num_rows())
        .step_by(CHUNK_ROWS)
        .flat_map(move |start| {
            let len = CHUNK_ROWS.min(rows.num_rows() - start);
            let mut values = Vec::with_capacity(len);
            let read = rows.slice(start, len).append_rows(&mut values);
            read.err()
                .map(Err)
                .into_iter()
                .chain(values.into_iter().enumerate().map(move |(row, values)| {
                    if let Some(schema) = schema {
                        schema.validate_row(&values)?;
                    }
                    let weight = weights.map_or(1, |weights| weights[start + row]);
                    Ok((values.into_iter().map(OrdValue).collect(), weight))
                }))
        })
}

/// Report inserted rows whose unique key is held by a row that stays.
///
/// Returns the first `WriteConflict` with a concurrent transaction instead of failing, because
/// a conflict that is visible in this snapshot tells the caller more.
fn probe_new_keys(
    txn: &OwnedTransaction,
    table: &TableDelta,
    located: &Located,
    conflicts: &mut Conflicts,
) -> Result<Option<Error>> {
    // A changed row was meant to be retracted and is reported already. Its key is not a second
    // conflict.
    let leaving: HashSet<RowId> = located
        .rows
        .iter()
        .map(|&(_, row_id)| row_id)
        .chain(located.changed.iter().copied())
        .collect();
    let updated: HashSet<usize> = table.updates.values().copied().collect();
    let mut concurrent = None;
    for (index_id, keys) in &table.new_keys {
        for (key, position) in keys {
            // An update in place keeps all its unique keys.
            if updated.contains(position) {
                continue;
            }
            match txn.unique_key_holder(*index_id, key, |row_id| leaving.contains(&row_id)) {
                Ok(None) => {}
                Ok(Some(holder)) => {
                    let index = table.indexes.iter().find(|i| i.index_id == *index_id);
                    conflicts.add_new(txn, table, index.expect("index of this table"), holder)?;
                }
                Err(err @ Error::WriteConflict { .. }) => {
                    concurrent.get_or_insert(err);
                }
                Err(err) => return Err(err),
            }
        }
    }
    Ok(concurrent)
}

/// Delete first, so that an inserted row can take over a unique key of a deleted one.
fn write(
    txn: &mut OwnedTransaction,
    table: TableDelta,
    located: &Located,
    counts: &mut IngestCounts,
) -> Result<()> {
    let gone = |row_id: RowId| {
        Error::SqlExec(format!(
            "row {} of '{}' disappeared from the snapshot",
            row_id.0, table.relation
        ))
    };
    for &(position, row_id) in &located.rows {
        if !table.updates.contains_key(&position) {
            if !txn.delete(table.id, row_id)? {
                return Err(gone(row_id));
            }
            counts.deleted += 1;
        }
    }
    let mut updated = HashSet::with_capacity(table.updates.len());
    for &(position, row_id) in &located.rows {
        let Some(&new_position) = table.updates.get(&position) else {
            continue;
        };
        let (old, new) = (&table.old[position].0, &table.new[new_position].0);
        let changes: Vec<(usize, Value)> = (0..new.len())
            .filter(|&c| !same_values(&old[c..=c], &new[c..=c]))
            .map(|c| (c, new[c].clone()))
            .collect();
        if !txn.update(table.id, row_id, &changes)? {
            return Err(gone(row_id));
        }
        updated.insert(new_position);
        counts.updated += 1;
    }
    for (position, (row, copies)) in table.new.into_iter().enumerate() {
        if updated.contains(&position) {
            continue;
        }
        for _ in 1..copies {
            txn.insert(table.id, row.clone())?;
        }
        txn.insert(table.id, row)?;
        counts.inserted += copies;
    }
    Ok(())
}

/// The folded delta for table `relation`.
#[cfg(test)]
pub(super) fn table_delta(
    db: &Database,
    relation: &str,
    rows: impl IntoIterator<Item = (Vec<Value>, Weight)>,
    memory: &mut MemoryReservation,
) -> TableDelta {
    let target = db.ingest_target(relation).unwrap();
    let (schema, _) = target.check(db).unwrap();
    let (rows, weights): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let schema = schema.to_arrow_schema(None, false);
    let batch = crate::exec::batch::rows_to_record_batch(&schema, &rows).unwrap();
    let rows = ExecBatch::with_weights(batch, weights.into()).unwrap();
    let delta = [TargetRows {
        target: &target,
        batches: &[rows],
    }];
    fold_input(db, &delta, memory).unwrap().remove(0)
}
