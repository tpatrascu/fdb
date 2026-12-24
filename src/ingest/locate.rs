//! Find the stored rows that a delta retracts by their contents.

use std::collections::{BTreeMap, HashMap};

use arrow_array::{Array, UInt64Array};

use super::ConflictKind;
use super::apply::{Conflicts, TableDelta};
use crate::db::OwnedTransaction;
use crate::error::{Error, Result};
use crate::exec::{MemoryReservation, stop};
use crate::index::key::{
    encode_key_prefix, encode_row_key_prefix, encode_sort_key_columns_flat, prefix_successor,
    row_key_has_null,
};
use crate::types::{IndexDef, IndexId, Row, RowId, Value, same_values};

/// Approximate bytes of one entry of [`Located::rows`] and of the row ID set built from it.
const LOCATED_ROW_BYTES: usize = 48;
/// Approximate bytes of a [`Wanted`] entry without its key.
const WANTED_ROW_BYTES: usize = 64;
/// Candidates to visit before asking how many rows the table has.
const FREE_CANDIDATES: usize = 64;
/// Rows that a scan reads in the time it takes to look up one index candidate. Measured: 7 to 11.
const SCANNED_ROWS_PER_CANDIDATE: usize = 10;

#[derive(Default)]
pub(super) struct Located {
    /// Position in [`TableDelta::old`] and the row found for it, once per copy.
    pub(super) rows: Vec<(usize, RowId)>,
    /// Rows that hold the key of a retracted row but are not equal to it.
    pub(super) changed: Vec<RowId>,
    #[cfg(test)]
    pub(super) scanned: bool,
}

/// Retracted rows that are searched together, by their encoded contents.
///
/// Encoded rows are equal exactly if the rows are, see [`crate::index::key`].
struct Wanted {
    /// Positions in [`TableDelta::old`] and how many copies are still missing.
    rows: Vec<(usize, u64)>,
    by_contents: HashMap<Vec<u8>, usize>,
    /// Entries of `rows` with missing copies.
    open: usize,
    found: Vec<(usize, RowId)>,
    bytes: usize,
}

impl Wanted {
    fn new(table: &TableDelta, old: &[usize], memory: &mut MemoryReservation) -> Result<Self> {
        let mut wanted = Self {
            rows: Vec::with_capacity(old.len()),
            by_contents: HashMap::with_capacity(old.len()),
            open: old.len(),
            found: Vec::new(),
            bytes: 0,
        };
        for &position in old {
            stop::check()?;
            let (row, copies) = &table.old[position];
            let contents = encode_key_prefix(row);
            let bytes = WANTED_ROW_BYTES + contents.capacity();
            memory.try_grow(bytes)?;
            wanted.bytes += bytes;
            wanted.by_contents.insert(contents, wanted.rows.len());
            wanted.rows.push((position, *copies));
        }
        Ok(wanted)
    }

    /// Use `row_id` if a copy of its contents is missing. Row IDs must arrive in ascending
    /// order: a repeated one is ignored.
    fn offer(
        &mut self,
        contents: &[u8],
        row_id: RowId,
        memory: &mut MemoryReservation,
    ) -> Result<()> {
        let Some(&entry) = self.by_contents.get(contents) else {
            return Ok(());
        };
        let (position, missing) = &mut self.rows[entry];
        if *missing == 0 || self.found.last().is_some_and(|&(_, last)| last >= row_id) {
            return Ok(());
        }
        memory.try_grow(LOCATED_ROW_BYTES)?;
        self.found.push((*position, row_id));
        *missing -= 1;
        self.open -= usize::from(*missing == 0);
        Ok(())
    }

    fn finish(
        self,
        table: &TableDelta,
        located: &mut Located,
        conflicts: &mut Conflicts,
        memory: &mut MemoryReservation,
    ) -> Result<()> {
        for &(position, missing) in &self.rows {
            stop::check()?;
            let (row, copies) = &table.old[position];
            if missing == *copies {
                conflicts.add_old(table, ConflictKind::RowMissing, row, None)?;
            } else if missing > 0 {
                conflicts.add_old(table, ConflictKind::TooFewCopies, row, Some(row))?;
            }
        }
        memory.shrink(self.bytes);
        located.rows.extend(self.found);
        Ok(())
    }

    fn discard(self, memory: &mut MemoryReservation) {
        memory.shrink(self.bytes + self.found.len() * LOCATED_ROW_BYTES);
    }
}

/// Find a stored row for every copy of every row in `table.old`, and report the others.
///
/// Uses the primary key, else a unique index without `NULL` in the row's key, else another
/// index, else one scan for all rows that are left. A scan also takes over once the non-unique
/// lookups have taken as long as a scan would: many rows can share a key, and indexes keep the
/// entries of deleted rows until `VACUUM`.
pub(super) fn locate(
    txn: &OwnedTransaction,
    table: &TableDelta,
    conflicts: &mut Conflicts,
    memory: &mut MemoryReservation,
) -> Result<Located> {
    let mut located = Located::default();
    let mut unique: BTreeMap<(IndexId, Vec<u8>), Vec<usize>> = BTreeMap::new();
    let mut other: BTreeMap<(IndexId, Vec<u8>), Vec<usize>> = BTreeMap::new();
    let mut scan = Vec::new();
    let mut key_bytes = 0;
    for (position, (row, _)) in table.old.iter().enumerate() {
        stop::check()?;
        let (groups, index) = if let Some(index) = unique_index(table, row) {
            (&mut unique, index)
        } else if let Some(index) = narrowest_index(txn, table, row)? {
            (&mut other, index)
        } else {
            scan.push(position);
            continue;
        };
        let key = encode_row_key_prefix(row, &index.column_indices);
        let bytes = WANTED_ROW_BYTES + key.capacity();
        memory.try_grow(bytes)?;
        key_bytes += bytes;
        groups
            .entry((index.index_id, key))
            .or_default()
            .push(position);
    }

    for ((index_id, key), old) in unique {
        stop::check()?;
        let holder = key_holder(txn, table, index_id, &key)?;
        for position in old {
            let (row, copies) = &table.old[position];
            let Some(holder) = &holder else {
                conflicts.add_old(table, ConflictKind::RowMissing, row, None)?;
                continue;
            };
            memory.try_grow(LOCATED_ROW_BYTES)?;
            if !same_values(&holder.values, row) {
                conflicts.add_old(table, ConflictKind::RowChanged, row, Some(&holder.values))?;
                located.changed.push(holder.row_id);
            } else if *copies > 1 {
                conflicts.add_old(table, ConflictKind::TooFewCopies, row, Some(row))?;
                located.changed.push(holder.row_id);
            } else {
                located.rows.push((position, holder.row_id));
            }
        }
    }

    let mut visited = 0;
    let mut table_rows = None;
    let mut too_many = false;
    for ((index_id, key), old) in other {
        stop::check()?;
        if too_many {
            scan.extend(old);
            continue;
        }
        let mut wanted = Wanted::new(table, &old, memory)?;
        let upper = prefix_successor(&key);
        txn.index_scan_range(index_id, &key, upper.as_deref(), |row_id| {
            stop::check()?;
            visited += 1;
            if visited > FREE_CANDIDATES {
                let rows = match table_rows {
                    Some(rows) => rows,
                    None => *table_rows.insert(estimated_rows(txn, table)?),
                };
                if visited > rows / SCANNED_ROWS_PER_CANDIDATE {
                    too_many = true;
                    return Ok(false);
                }
            }
            if let Some(row) = txn.get_projected(table.id, row_id, Some(&table.columns))? {
                wanted.offer(&encode_key_prefix(&row.values), row_id, memory)?;
            }
            Ok(wanted.open > 0)
        })?;
        if too_many {
            wanted.discard(memory);
            scan.extend(old);
        } else {
            wanted.finish(table, &mut located, conflicts, memory)?;
        }
    }
    memory.shrink(key_bytes);

    if !scan.is_empty() {
        scan.sort_unstable();
        let mut wanted = Wanted::new(table, &scan, memory)?;
        scan_table(txn, table, &mut wanted, memory)?;
        wanted.finish(table, &mut located, conflicts, memory)?;
        #[cfg(test)]
        {
            located.scanned = true;
        }
    }
    Ok(located)
}

/// The visible row with the complete key `key` in a unique index. There is at most one.
pub(super) fn key_holder(
    txn: &OwnedTransaction,
    table: &TableDelta,
    index_id: IndexId,
    key: &[u8],
) -> Result<Option<Row>> {
    let columns = table.index_columns(index_id);
    let mut holder = None;
    let upper = prefix_successor(key);
    txn.index_scan_range(index_id, key, upper.as_deref(), |row_id| {
        let row = txn.get_projected(table.id, row_id, Some(&table.columns))?;
        // The entry may belong to an older version of the row.
        holder = row.filter(|row| encode_row_key_prefix(&row.values, columns) == key);
        Ok(holder.is_none())
    })?;
    Ok(holder)
}

/// The primary key, or else a unique index in which the key of `row` has no `NULL`. At most one
/// visible row has that key.
fn unique_index<'t>(table: &'t TableDelta, row: &[Value]) -> Option<&'t IndexDef> {
    let usable = |i: &&IndexDef| i.unique && !row_key_has_null(row, &i.column_indices);
    table
        .primary_key()
        .or_else(|| table.indexes.iter().find(usable))
}

/// The index with the fewest entries for the key of `row`.
fn narrowest_index<'t>(
    txn: &OwnedTransaction,
    table: &'t TableDelta,
    row: &[Value],
) -> Result<Option<&'t IndexDef>> {
    if let [] | [_] = table.indexes.as_slice() {
        return Ok(table.indexes.first());
    }
    let mut best: Option<(f64, &IndexDef)> = None;
    for index in &table.indexes {
        let key = encode_row_key_prefix(row, &index.column_indices);
        let upper = prefix_successor(&key);
        let entries = txn
            .db()
            .estimate_index_range(index.index_id, &key, upper.as_deref())?;
        if best.is_none_or(|(fewest, _)| entries < fewest) {
            best = Some((entries, index));
        }
    }
    Ok(best.map(|(_, index)| index))
}

fn estimated_rows(txn: &OwnedTransaction, table: &TableDelta) -> Result<usize> {
    let all = RowId(0)..RowId(u64::MAX);
    Ok(txn
        .db()
        .split_table_morsels(table.id, all, 1)?
        .est_row_count)
}

fn scan_table(
    txn: &OwnedTransaction,
    table: &TableDelta,
    wanted: &mut Wanted,
    memory: &mut MemoryReservation,
) -> Result<()> {
    let all = RowId(0)..RowId(u64::MAX);
    let mut cursor = txn.pax_cursor(table.id, all, Some(&table.columns), true)?;
    while wanted.open > 0
        && let Some(batch) = cursor.next_batch()?
    {
        stop::check()?;
        let (row_ids, columns) = batch.columns().split_first().expect("row ID column");
        let row_ids = row_ids
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| Error::InvalidSchema("row IDs are not UInt64".into()))?;
        let columns: Vec<(&dyn Array, bool, bool)> =
            columns.iter().map(|c| (c.as_ref(), true, false)).collect();
        let rows = encode_sort_key_columns_flat(&columns, 0, batch.num_rows())?;
        for (row, &row_id) in row_ids.values().iter().enumerate() {
            let contents = &rows.bytes[rows.offsets[row] as usize..rows.offsets[row + 1] as usize];
            wanted.offer(contents, RowId(row_id), memory)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::apply::table_delta;
    use super::*;
    use crate::{Database, DbConfig, SqlSession};

    /// Locate one `(1, n)` row for each `n` and return whether that needed a scan.
    fn scans(db: &Arc<Database>, rows: std::ops::Range<i64>) -> bool {
        let txn = db.begin_owned_txn();
        let mut memory = db.memory_manager().reserve("test", None);
        let old = rows.map(|n| (vec![Value::Int64(1), Value::Int64(n)], -1));
        let table = table_delta(db, "t", old, &mut memory);
        let before = memory.reserved();
        let mut conflicts = Conflicts::default();
        let located = locate(&txn, &table, &mut conflicts, &mut memory).unwrap();
        assert!(conflicts.is_empty());
        assert_eq!(located.rows.len(), table.old.len());
        for &(position, row_id) in &located.rows {
            let row = txn.get(table.id, row_id).unwrap().unwrap();
            assert_eq!(row.values, table.old[position].0);
        }
        // Lookup tables are released, located rows stay charged.
        let kept = memory.reserved() - before;
        assert_eq!(kept, located.rows.len() * LOCATED_ROW_BYTES);
        located.scanned
    }

    #[test]
    fn a_scan_takes_over_when_an_index_has_too_many_candidates() {
        let dir = std::env::temp_dir().join(format!("fdb_ingest_scan_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));
        // 2,000 rows, 10 of them with key 1.
        sql.execute_batch("CREATE TABLE t (k BIGINT, n BIGINT); CREATE INDEX t_k ON t (k)")
            .unwrap();
        sql.execute("INSERT INTO t SELECT 1000 + n, n FROM generate_series(10, 1999) AS g(n)")
            .unwrap();
        let load = "INSERT INTO t SELECT 1, n FROM generate_series(0, 9) AS g(n)";
        sql.execute(load).unwrap();
        assert!(!scans(&db, 0..10));

        // Entries of deleted rows count until they are vacuumed.
        for _ in 0..50 {
            sql.execute("DELETE FROM t WHERE k = 1").unwrap();
            sql.execute(load).unwrap();
        }
        assert!(scans(&db, 0..10));
        assert!(scans(&db, 9..10));
        db.vacuum(db.table_id("t").unwrap()).unwrap();
        assert!(!scans(&db, 0..10));

        // So do other rows with the same key.
        sql.execute("UPDATE t SET k = 1").unwrap();
        db.vacuum(db.table_id("t").unwrap()).unwrap();
        assert!(scans(&db, 1999..2000));
        assert!(scans(&db, 0..2000));
        drop((sql, db));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
