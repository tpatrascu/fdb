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
use crate::dbsp::usage::ViewUses;
use crate::error::{Error, Result};
use crate::exec::spill::MemoryManager;
use crate::exec::{ExecBatch, MemoryReservation, stop};
use crate::index::key::{
    encode_row_index_entry, encode_row_key_prefix, row_key_has_null, strip_row_id,
};
use crate::rights::{RightsStamp, WritePolicy};
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, OrdValue, RowId, RowTuple, TableId, TableSchema, Value,
    Weight, row_bytes, same_values, values_to_tuple,
};

/// Input rows converted at a time.
pub(super) const CHUNK_ROWS: usize = 1024;
/// Approximate bytes a stored row or key needs in a map besides its own contents.
pub(super) const ENTRY_BYTES: usize = 64;

/// How a delta supplies its weighted rows for one target.
pub(super) enum TargetInput<'a> {
    Batches(&'a [ExecBatch]),
    Rows(&'a [(Vec<Value>, Weight)]),
}

/// The changes for one target, supplied either as Arrow batches or as direct row slices.
pub(super) struct TargetRows<'a> {
    pub(super) target: &'a IngestTarget,
    pub(super) input: TargetInput<'a>,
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
    /// Retracted rows and the inserted rows that they turn into, which have the same key. Positions
    /// in `old` and `new`.
    pub(super) pairs: HashMap<usize, usize>,
    /// Those of `pairs` that are updated in place. The others change a unique key.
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

    /// What the user of the call and the creators of the views may write.
    pub(super) fn policy(&self) -> Option<&Arc<WritePolicy>> {
        self.view.as_ref()?.policy.as_ref()
    }

    /// The target as the user of the call sees it. `None` for the host.
    pub(super) fn user_view(&self) -> Option<&ViewTarget> {
        self.view.as_deref().filter(|view| view.user.is_some())
    }

    /// The name of an index for an error. A user only learns it if the target is the table itself
    /// and shows all columns of the index.
    fn index_name<'i>(&self, index: &'i IndexDef) -> Option<&'i str> {
        let known =
            (self.user_view()).is_none_or(|view| view.is_table() && view.shows_index(index));
        known.then_some(index.name.as_str())
    }

    /// The error for two inserted rows that exclude each other.
    pub(super) fn duplicate_key(&self, id: IndexId) -> Error {
        let index = self.indexes.iter().find(|index| index.index_id == id);
        match index.and_then(|index| self.index_name(index)) {
            Some(name) => self.rejected(format!(
                "two inserted rows have the same key in unique index '{name}'"
            )),
            None => self.rejected("two inserted rows have the same key in a unique index"),
        }
    }

    /// The length of a key can depend on columns that a user does not see.
    fn key_too_large(&self, index: &IndexDef, err: Error) -> Error {
        match err {
            Error::IndexKeyTooLarge { .. } if self.index_name(index).is_none() => {
                self.rejected("an inserted row is too large for an index")
            }
            err => err,
        }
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
                stop::check()?;
                // The same limit applies to every row ID, so this fails before the first write.
                let entry = encode_row_index_entry(row, &index.column_indices, RowId(0), page_size)
                    .map_err(|err| self.key_too_large(index, err))?;
                if !index.unique || row_key_has_null(row, &index.column_indices) {
                    continue;
                }
                let key = strip_row_id(&entry).to_vec();
                memory.try_grow(ENTRY_BYTES + key.capacity())?;
                if *copies > 1 || keys.insert(key, position).is_some() {
                    return Err(self.duplicate_key(index.index_id));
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
        let mut pairs = HashMap::new();
        let mut updates = HashMap::new();
        for (old_position, (old, _)) in self.old.iter().enumerate() {
            stop::check()?;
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
            if self.view.is_none() {
                memory.try_grow(ENTRY_BYTES)?;
                pairs.insert(old_position, new_position);
            }
            if self.indexes.iter().filter(|i| i.unique).all(same_key) {
                memory.try_grow(ENTRY_BYTES)?;
                updates.insert(old_position, new_position);
            }
        }
        if self.view.is_none() {
            self.pairs = pairs;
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
        let known = table.user_view().is_none_or(|v| v.shows_index(index));
        let kind = if index.is_primary && known {
            ConflictKind::KeyExists
        } else {
            ConflictKind::UniqueTaken(table.index_name(index).unwrap_or_default().into())
        };
        self.add(table, kind, None, current.as_deref());
        Ok(())
    }
}

/// For whom a delta is applied, and what it may use.
#[derive(Clone)]
pub(crate) struct ApplyContext {
    /// The user of the call and its rights. `None` for the host.
    pub(crate) caller: Option<RightsStamp>,
    pub(crate) memory: Arc<MemoryManager>,
}

impl ApplyContext {
    pub(super) fn host(db: &Database) -> Self {
        Self {
            caller: None,
            memory: Arc::clone(db.memory_manager()),
        }
    }
}

pub(super) fn apply(
    txn: &mut OwnedTransaction,
    delta: &[TargetRows<'_>],
    context: ApplyContext,
) -> Result<IngestCounts> {
    let db = Arc::clone(txn.db());
    let caller = context.caller;
    checked(&db, delta, context, |memory| {
        for delta in delta {
            txn.check_write(delta.target.table_id)?;
        }
        let planned = plan(txn, delta, memory)?;
        let policy = |(table, _): &(TableDelta, Located)| {
            let policy = match (table.policy(), caller) {
                (Some(policy), _) => Arc::clone(policy),
                // The host may write this table, and another one through a view of a user.
                (None, None) => Arc::new(WritePolicy::new(&table.relation)),
                (None, Some(_)) => return None,
            };
            Some((table.id, policy))
        };
        let limited = |(table, _): &(TableDelta, Located)| table.policy().is_some();
        // Every row was checked already. The transaction checks again what is really written.
        let policies = (caller.is_some() || planned.tables.iter().any(limited))
            .then(|| Arc::new(planned.tables.iter().filter_map(policy).collect()));
        txn.with_policies(policies, |txn| planned.write(txn))
    })
}

/// Everything [`apply`] does before its first write, with the counts it would return. Accepts
/// tables that a subscription owns.
pub(super) fn check(
    txn: &OwnedTransaction,
    delta: &[TargetRows<'_>],
    context: ApplyContext,
) -> Result<IngestCounts> {
    checked(txn.db(), delta, context, |memory| {
        Ok(plan(txn, delta, memory)?.counts())
    })
}

fn checked<T>(
    db: &Database,
    delta: &[TargetRows<'_>],
    context: ApplyContext,
    run: impl FnOnce(&mut MemoryReservation) -> Result<T>,
) -> Result<T> {
    // A target contains what its user reads, so nobody else can use it, not even the host.
    for TargetRows { target, .. } in delta {
        if target.stamp() != context.caller {
            return Err(Error::IngestTargetInvalid(format!(
                "'{}' was resolved for another user or with other rights",
                target.relation
            )));
        }
    }
    let mut memory = context.memory.reserve("ingest", None);
    let result = crate::stack::charging(Some(context.memory), || run(&mut memory));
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
            .then(|| {
                delta
                    .iter()
                    .find_map(|d| d.target.check(db, u64::MAX).err())
            })
            .flatten();
        stale.unwrap_or(err)
    })
}

/// Rows to write that have no conflict and that the user may write.
struct Planned {
    tables: Vec<(TableDelta, Located)>,
    /// Until the rows are written.
    _uses: Vec<ViewUses>,
}

impl Planned {
    fn counts(&self) -> IngestCounts {
        let mut counts = IngestCounts::default();
        for (table, found) in &self.tables {
            let updated = table.updates.len() as u64;
            counts.updated += updated;
            counts.deleted += found.rows.len() as u64 - updated;
            counts.inserted += table.new.iter().map(|(_, copies)| copies).sum::<u64>() - updated;
        }
        counts
    }

    fn write(self, txn: &mut OwnedTransaction) -> Result<IngestCounts> {
        let counts = self.counts();
        for (table, found) in self.tables {
            write(txn, table, &found)?;
        }
        Ok(counts)
    }
}

fn plan(
    txn: &OwnedTransaction,
    delta: &[TargetRows<'_>],
    memory: &mut MemoryReservation,
) -> Result<Planned> {
    let mut tables = fold_input(txn.db(), txn.read_ts(), delta, memory)?;
    let uses = delta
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

    Ok(Planned {
        tables: tables.into_iter().zip(located).collect(),
        _uses: uses,
    })
}

/// Fold and check the input without reading any row from storage.
fn fold_input(
    db: &Database,
    read_ts: u64,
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
    for TargetRows { target, input } in delta {
        let (schema, indexes) = target.check(db, read_ts)?;
        let relation = target.relation();
        if !seen.insert(target.table_id) {
            return Err(rejected(
                relation,
                match target.stamp() {
                    // The table may be hidden behind two views.
                    Some(_) => "the call has two deltas for the same table".into(),
                    None => format!("the call has two deltas for table '{}'", schema.name),
                },
            ));
        }
        let checked = target.view.is_none().then_some(&schema);
        let folded = match *input {
            TargetInput::Batches(batches) => {
                for rows in batches {
                    check_shape(relation, &target.schema, rows)?;
                }
                fold_weighted_rows(
                    batches.iter().flat_map(|rows| input_rows(checked, rows)),
                    |row| {
                        let bytes = ENTRY_BYTES + row_bytes(row.iter().map(|value| &value.0));
                        memory.try_grow(bytes).map(|_| ())
                    },
                    || rejected(relation, "the weights of a row overflow"),
                )?
            }
            TargetInput::Rows(rows) => {
                fold_row_slices(relation, &target.schema, checked, rows, memory)?
            }
        };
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
            pairs: HashMap::new(),
            updates: HashMap::new(),
        };
        let keyed_view = table.view.as_ref().is_some_and(|view| view.has_key());
        let view_is_table = table.view.as_ref().is_some_and(|view| view.is_table());
        for (row, weight) in folded {
            stop::check()?;
            let copies = weight.unsigned_abs();
            if keyed_view && copies > 1 {
                let what = if view_is_table { "table" } else { "view" };
                return Err(
                    table.rejected(format!("a row of a {what} with a key has a weight above 1"))
                );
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

/// Fold and validate direct `(row, weight)` slices without constructing an Arrow `RecordBatch`.
fn fold_row_slices(
    relation: &str,
    target_schema: &ArrowSchema,
    table_schema: Option<&TableSchema>,
    rows: &[(Vec<Value>, Weight)],
    memory: &mut MemoryReservation,
) -> Result<BTreeMap<RowTuple, Weight>> {
    let expected_cols = target_schema.fields().len();
    let shown_cols: Option<Vec<ColumnDef>> = match table_schema {
        Some(_) => None,
        None => {
            let mut cols = Vec::with_capacity(expected_cols);
            for field in target_schema.fields() {
                let dt = DataType::from_arrow_type(field.data_type()).ok_or_else(|| {
                    rejected(
                        relation,
                        format!(
                            "column '{}' has unsupported Arrow type {}",
                            field.name(),
                            field.data_type()
                        ),
                    )
                })?;
                // Views and user-scoped targets validate NOT NULL during `translate()` so hidden
                // columns map to `AccessDenied` identically to `apply_zset`.
                cols.push(ColumnDef::new(field.name(), dt, true));
            }
            Some(cols)
        }
    };
    let iter = rows.iter().map(|(values, weight)| {
        stop::check()?;
        if values.len() != expected_cols {
            return Err(rejected(
                relation,
                format!(
                    "a row has {} columns, the target has {expected_cols}",
                    values.len()
                ),
            ));
        }
        if let Some(schema) = table_schema {
            schema.validate_row(values)?;
        } else if let Some(cols) = &shown_cols {
            for (val, col) in values.iter().zip(cols) {
                val.validate_for_column(col).map_err(|err| match err {
                    Error::TypeMismatch {
                        column,
                        expected,
                        actual,
                    } => rejected(
                        relation,
                        format!("column '{column}' expected {expected}, got {actual}"),
                    ),
                    other => other,
                })?;
            }
        }
        Ok((values.iter().cloned().map(OrdValue).collect(), *weight))
    });
    fold_weighted_rows(
        iter,
        |row| {
            let bytes = ENTRY_BYTES + row_bytes(row.iter().map(|value| &value.0));
            memory.try_grow(bytes).map(|_| ())
        },
        || rejected(relation, "the weights of a row overflow"),
    )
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
            stop::check()?;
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
fn write(txn: &mut OwnedTransaction, mut table: TableDelta, located: &Located) -> Result<()> {
    let relation = table.relation.clone();
    let gone = |row_id: RowId| {
        Error::SqlExec(format!(
            "row {} of '{}' disappeared from the snapshot",
            row_id.0, relation
        ))
    };
    let mut updated = HashSet::with_capacity(table.pairs.len());
    let mut replaced = Vec::new();
    for &(position, row_id) in &located.rows {
        if table.updates.contains_key(&position) {
            continue;
        }
        if let Some(&new_position) = table.pairs.get(&position) {
            let new = std::mem::take(&mut table.new[new_position].0);
            replaced.push((row_id, new));
            updated.insert(new_position);
        } else if !txn.delete(table.id, row_id)? {
            return Err(gone(row_id));
        }
    }
    if let Some(row_id) = txn.replace(table.id, replaced)? {
        return Err(gone(row_id));
    }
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
    }
    for (position, (row, copies)) in table.new.into_iter().enumerate() {
        if updated.contains(&position) {
            continue;
        }
        for _ in 1..copies {
            txn.insert(table.id, row.clone())?;
        }
        txn.insert(table.id, row)?;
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
    let (schema, _) = target.check(db, u64::MAX).unwrap();
    let (rows, weights): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let schema = schema.to_arrow_schema(None, false);
    let batch = crate::exec::batch::rows_to_record_batch(&schema, &rows).unwrap();
    let rows = ExecBatch::with_weights(batch, weights.into()).unwrap();
    let delta = [TargetRows {
        target: &target,
        input: TargetInput::Batches(&[rows]),
    }];
    fold_input(db, u64::MAX, &delta, memory).unwrap().remove(0)
}
