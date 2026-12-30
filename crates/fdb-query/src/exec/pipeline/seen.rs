//! The rows that a recursive `UNION` has seen.
//!
//! [`KeyedStateStore`] can hold any rows and spill them, but it encodes and sorts them, and all
//! workers wait for one lock. So rows of one or two integers go into a [`NumberSet`], until it gets
//! too large.

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType as ArrowDataType, SchemaRef, TimeUnit};
use hashbrown::HashTable;

use super::ExecContext;
use super::keyed_state::KeyedStateStore;
use super::spool::SpoolBuffer;
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::spill::{MemoryPressure, MemoryReservation};

const PARTS: usize = 32;

/// With fewer rows than this, the part of each row is locked on its own.
const SORT_BY_PART: usize = 64;

/// An integer type. Its values are kept in 64 bits, where different ones stay different.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumberKind {
    Int32,
    Int64,
    UInt64,
    Timestamp,
}

impl NumberKind {
    fn of(data_type: &ArrowDataType) -> Option<Self> {
        match data_type {
            ArrowDataType::Int32 => Some(Self::Int32),
            ArrowDataType::Int64 => Some(Self::Int64),
            ArrowDataType::UInt64 => Some(Self::UInt64),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => Some(Self::Timestamp),
            _ => None,
        }
    }

    /// Put the values into `column` of the rows. Those that are `NULL` get any number.
    fn read(self, values: &dyn Array, rows: &mut [[u64; 2]], column: usize) {
        fn copy<T: Copy>(from: &[T], to: &mut [[u64; 2]], column: usize, wide: fn(T) -> u64) {
            for (row, &value) in to.iter_mut().zip(from) {
                row[column] = wide(value);
            }
        }
        match self {
            Self::Int32 => {
                let values = values.as_primitive::<Int32Type>().values();
                copy(values, rows, column, |v| i64::from(v) as u64);
            }
            Self::Int64 => {
                let values = values.as_primitive::<Int64Type>().values();
                copy(values, rows, column, |v| v as u64);
            }
            Self::UInt64 => {
                let values = values.as_primitive::<UInt64Type>().values();
                copy(values, rows, column, |v| v);
            }
            Self::Timestamp => {
                let values = values.as_primitive::<TimestampMicrosecondType>().values();
                copy(values, rows, column, |v| v as u64);
            }
        }
    }

    fn write(self, rows: &[[u64; 2]], column: usize) -> ArrayRef {
        let values = rows.iter().map(|row| row[column]);
        match self {
            Self::Int32 => Arc::new(Int32Array::from_iter_values(values.map(|v| v as i32))),
            Self::Int64 => Arc::new(Int64Array::from_iter_values(values.map(|v| v as i64))),
            Self::UInt64 => Arc::new(UInt64Array::from_iter_values(values)),
            Self::Timestamp => Arc::new(TimestampMicrosecondArray::from_iter_values(
                values.map(|v| v as i64),
            )),
        }
    }
}

/// Rows of one or two integer columns, without `NULL`.
///
/// It has 32 parts with a lock each, and a row belongs to the part that its hash says. So workers
/// rarely wait for each other, and no two can add the same row.
struct NumberSet {
    parts: [Mutex<HashTable<[u64; 2]>>; PARTS],
    kinds: Vec<NumberKind>,
    seed: u64,
    /// For all parts. A part only needs it when it grows, which is rare.
    charge: Mutex<MemoryReservation>,
    limit: usize,
}

impl NumberSet {
    /// `None` if the columns have other types, or if there are more than two.
    fn new(schema: &SchemaRef, charge: MemoryReservation) -> Option<Self> {
        let kinds = schema
            .fields()
            .iter()
            .map(|f| NumberKind::of(f.data_type()));
        let kinds: Vec<_> = kinds.collect::<Option<_>>()?;
        if !(1..=2).contains(&kinds.len()) {
            return None;
        }
        Some(Self {
            parts: std::array::from_fn(|_| Mutex::default()),
            kinds,
            // Values come from users. Without a seed, somebody could choose them to collide.
            seed: RandomState::new().hash_one(0),
            limit: charge.spill_trigger_bytes() / 4,
            charge: Mutex::new(charge),
        })
    }

    fn hash(&self, [a, b]: [u64; 2]) -> u64 {
        fn mix(mut x: u64) -> u64 {
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            x ^ (x >> 31)
        }
        mix(mix(a ^ self.seed).wrapping_add(b))
    }

    /// The table inside a part uses the lowest bits for the place, and the highest 7 to compare.
    fn part_of(hash: u64) -> usize {
        (hash >> 40) as usize % PARTS
    }

    fn numbers(&self, batch: &RecordBatch) -> Vec<[u64; 2]> {
        let mut rows = vec![[0; 2]; batch.num_rows()];
        for (column, kind) in self.kinds.iter().enumerate() {
            kind.read(batch.column(column), &mut rows, column);
        }
        rows
    }

    /// Add the rows that `wanted` selects, and note in `added` which of them are new.
    ///
    /// Returns `false` if there is not enough memory for all of them. Then some rows may have been
    /// added, and exactly those are noted.
    fn admit(
        &self,
        rows: &[[u64; 2]],
        wanted: Option<&BooleanBuffer>,
        added: &mut [bool],
        cancelled: &AtomicBool,
    ) -> Result<bool> {
        let hashes: Vec<u64> = rows.iter().map(|&row| self.hash(row)).collect();
        let is_wanted = |i: usize| wanted.is_none_or(|wanted| wanted.value(i));
        if rows.len() < SORT_BY_PART {
            for i in (0..rows.len()).filter(|&i| is_wanted(i)) {
                let mut part = lock(&self.parts[Self::part_of(hashes[i])]);
                match self.insert(&mut part, hashes[i], rows[i]) {
                    Some(is_new) => added[i] = is_new,
                    None => return Ok(false),
                }
            }
            return Ok(true);
        }
        // Sort the rows by part: first count, then place.
        let mut ends = [0usize; PARTS];
        for i in (0..rows.len()).filter(|&i| is_wanted(i)) {
            ends[Self::part_of(hashes[i])] += 1;
        }
        let mut sum = 0;
        for end in &mut ends {
            sum += *end;
            *end = sum;
        }
        let mut starts = ends;
        let mut order = vec![0u32; sum];
        for i in (0..rows.len()).rev().filter(|&i| is_wanted(i)) {
            let start = &mut starts[Self::part_of(hashes[i])];
            *start -= 1;
            order[*start] = i as u32;
        }
        // Workers begin with different parts, so that they do not follow each other.
        let first = hashes[0] as usize % PARTS;
        for part in (first..PARTS).chain(0..first) {
            if cancelled.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            if starts[part] == ends[part] {
                continue;
            }
            let mut table = lock(&self.parts[part]);
            for &i in &order[starts[part]..ends[part]] {
                let i = i as usize;
                match self.insert(&mut table, hashes[i], rows[i]) {
                    Some(is_new) => added[i] = is_new,
                    None => return Ok(false),
                }
            }
        }
        Ok(true)
    }

    /// Whether the row is new. `None` if there is no memory for it.
    fn insert(&self, part: &mut HashTable<[u64; 2]>, hash: u64, row: [u64; 2]) -> Option<bool> {
        if part.find(hash, |&other| other == row).is_some() {
            return Some(false);
        }
        if part.len() == part.capacity() && !self.grow(part) {
            return None;
        }
        part.insert_unique(hash, row, |&row| self.hash(row));
        Some(true)
    }

    /// Double the size of a part, if the memory for that is there.
    fn grow(&self, part: &mut HashTable<[u64; 2]>) -> bool {
        let old = part.allocation_size();
        // Both tables exist while the rows are moved.
        let new = (2 * old).max(256);
        let mut charge = lock(&self.charge);
        let before = charge.reserved();
        if before + new > self.limit
            || !matches!(charge.try_grow_optional(new), Ok(MemoryPressure::Ok))
        {
            let grown = charge.reserved() - before;
            charge.shrink(grown);
            return false;
        }
        drop(charge);
        part.reserve(1, |&row| self.hash(row));
        let actual = part.allocation_size();
        debug_assert!(actual <= new, "{actual} > {new}");
        lock(&self.charge).shrink(old + new - actual);
        true
    }

    /// Take all rows out in batches, one part after the other.
    fn drain(
        mut self,
        schema: &SchemaRef,
        batch_size: usize,
        mut emit: impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let mut rows = Vec::with_capacity(batch_size);
        let batch = |rows: &mut Vec<[u64; 2]>, kinds: &[NumberKind]| {
            let columns = kinds.iter().enumerate();
            let columns = columns.map(|(i, kind)| kind.write(rows, i)).collect();
            rows.clear();
            Ok::<_, Error>(ExecBatch::new(RecordBatch::try_new(
                schema.clone(),
                columns,
            )?))
        };
        for part in &mut self.parts {
            let part = std::mem::take(unpoisoned(part.get_mut()));
            let bytes = part.allocation_size();
            for row in part {
                rows.push(row);
                if rows.len() == batch_size {
                    emit(batch(&mut rows, &self.kinds)?)?;
                }
            }
            unpoisoned(self.charge.get_mut()).shrink(bytes);
        }
        if !rows.is_empty() {
            emit(batch(&mut rows, &self.kinds)?)?;
        }
        Ok(())
    }
}

fn unpoisoned<T>(result: std::sync::LockResult<T>) -> T {
    result.unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    unpoisoned(mutex.lock())
}

/// All rows that a member of a recursion has returned so far. Many workers add rows at once, and
/// each row is new for only one of them.
pub(super) struct Seen {
    schema: SchemaRef,
    /// Read by every worker while it adds rows. Written once, to give the set up.
    numbers: RwLock<Option<NumberSet>>,
    /// Rows with `NULL`, all rows of other schemas, and all rows after the set was given up.
    rows: Mutex<KeyedStateStore>,
}

impl Seen {
    pub(super) fn new(schema: SchemaRef, ctx: &ExecContext<'_>) -> Result<Self> {
        let columns = (0..schema.fields().len()).collect();
        Ok(Self {
            numbers: RwLock::new(NumberSet::new(&schema, ctx.reserve_memory("recursive_set"))),
            rows: Mutex::new(KeyedStateStore::new(schema.clone(), columns, ctx)?),
            schema,
        })
    }

    /// Add the rows of a batch, and pass on those that are new.
    pub(super) fn admit(
        &self,
        batch: ExecBatch,
        ctx: &ExecContext<'_>,
        mut new: impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let n = batch.num_rows();
        // `new` can spill as well. It runs under the same lock, so that only one worker at a time
        // needs memory for that, because by then there is little left.
        let mut admit_rows = |rows: ExecBatch| {
            let mut store = lock(&self.rows);
            match store.upsert(rows, None, ctx)? {
                Some(rows) => new(rows),
                None => Ok(()),
            }
        };
        let numbers = unpoisoned(self.numbers.read());
        let Some(set) = &*numbers else {
            drop(numbers);
            return admit_rows(batch);
        };
        let mut scratch = ctx.reserve_memory("recursive_diff");
        // Values, hash, order, and what is new.
        scratch.try_grow(n * (16 + 8 + 4 + 2))?;
        let rows = set.numbers(&batch.batch);
        let nulls = batch.batch.columns().iter().fold(None, |nulls, column| {
            arrow_buffer::NullBuffer::union(nulls.as_ref(), column.nulls())
        });
        // A row either has a `NULL` or not. So no row can be in both the set and the store.
        let nulls = nulls.filter(|nulls| nulls.null_count() > 0);
        let mut added = vec![false; n];
        let wanted = nulls.as_ref().map(|nulls| nulls.inner());
        let is_complete = set.admit(&rows, wanted, &mut added, ctx.cancelled)?;
        drop(numbers);
        let added = BooleanBuffer::from(added);
        // The store knows the rows that the set has already seen, once it was given up.
        let rest = match (is_complete, &nulls) {
            (true, None) => None,
            (true, Some(nulls)) => Some(!nulls.inner()),
            (false, _) => {
                self.give_up_set(ctx)?;
                Some(!&added)
            }
        };
        if let Some(rest) = rest {
            admit_rows(batch.filter(&BooleanArray::new(rest, None))?)?;
        }
        if added.count_set_bits() > 0 {
            new(batch.into_filtered(&BooleanArray::new(added, None))?)?;
        }
        Ok(())
    }

    /// Move all rows of the set to the store, which can spill.
    fn give_up_set(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut numbers = unpoisoned(self.numbers.write());
        // Another worker may have been faster.
        let Some(set) = numbers.take() else {
            return Ok(());
        };
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("recursive_sets_given_up", 1);
        let mut store = lock(&self.rows);
        set.drain(&self.schema, ctx.target_batch_size(), |batch| {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            store.insert_new(&batch, ctx)
        })
    }

    /// Write all rows to `out`, once the recursion is over.
    pub(super) fn finish(&self, out: &SpoolBuffer, ctx: &ExecContext<'_>) -> Result<()> {
        if let Some(set) = unpoisoned(self.numbers.write()).take() {
            set.drain(&self.schema, ctx.target_batch_size(), |batch| {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                out.push_batch_checked(batch, ctx)
            })?;
        }
        lock(&self.rows).scan_all(out, ctx)
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Schema};

    use super::*;
    use crate::exec::spill::MemoryManager;

    static NEVER: AtomicBool = AtomicBool::new(false);

    fn set(types: &[ArrowDataType], memory: &Arc<MemoryManager>) -> Option<NumberSet> {
        let fields = types.iter().map(|t| Field::new("c", t.clone(), true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        NumberSet::new(&schema, memory.reserve("test", None))
    }

    fn admit(set: &NumberSet, rows: &[[u64; 2]]) -> (Vec<bool>, bool) {
        let mut added = vec![false; rows.len()];
        let complete = set.admit(rows, None, &mut added, &NEVER).unwrap();
        (added, complete)
    }

    #[test]
    fn equal_rows_are_new_only_once() {
        let memory = Arc::new(MemoryManager::new(64 << 20, 0.5));
        let set = set(&[ArrowDataType::Int64, ArrowDataType::Int64], &memory).unwrap();
        // Few rows, and enough to sort them by part. Each value is there twice.
        for (n, from) in [(20, 0), (4000, 100)] {
            let rows: Vec<_> = (0..n).map(|i| [from + i % (n / 2), i % 2]).collect();
            let expected: Vec<_> = (0..n).map(|i| i < n / 2).collect();
            assert_eq!(admit(&set, &rows), (expected, true));
            assert_eq!(admit(&set, &rows), (vec![false; n as usize], true));
        }
        assert!(memory.used_bytes() > 2010 * 16);
        drop(set);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn threads_that_add_the_same_rows_get_each_once() {
        let memory = Arc::new(MemoryManager::new(64 << 20, 0.5));
        let set = set(&[ArrowDataType::Int64, ArrowDataType::Int32], &memory).unwrap();
        let counts = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8u64)
                .map(|worker| {
                    let set = &set;
                    scope.spawn(move || {
                        let mut new = 0;
                        for batch in 0..100u64 {
                            let first = (batch * (worker + 1)) % 100 * 512;
                            let rows: Vec<_> = (first..first + 512).map(|i| [i, i / 7]).collect();
                            new += admit(set, &rows).0.iter().filter(|&&new| new).count();
                        }
                        new
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|w| w.join().unwrap())
                .sum::<usize>()
        });
        let all: usize = set.parts.iter().map(|part| lock(part).len()).sum();
        assert_eq!((counts, all), (51_200, 51_200));
    }

    #[test]
    fn values_of_all_types_come_back_and_other_types_are_refused() {
        let memory = Arc::new(MemoryManager::new(64 << 20, 0.5));
        let time = ArrowDataType::Timestamp(TimeUnit::Microsecond, None);
        let int32 = [i32::MIN, -1, 0, 1, i32::MAX];
        let int64 = [i64::MIN, -1, 0, 1, i64::MAX];
        let columns: [ArrayRef; 4] = [
            Arc::new(Int32Array::from(int32.to_vec())),
            Arc::new(Int64Array::from(int64.to_vec())),
            Arc::new(UInt64Array::from(vec![0, 1, 2, u64::MAX - 1, u64::MAX])),
            Arc::new(TimestampMicrosecondArray::from(int64.to_vec())),
        ];
        for column in &columns {
            let kind = NumberKind::of(column.data_type()).unwrap();
            for place in 0..2 {
                let mut rows = vec![[0; 2]; 5];
                kind.read(column, &mut rows, place);
                assert_eq!(&kind.write(&rows, place), column);
                let set = set(&[column.data_type().clone()], &memory).unwrap();
                assert_eq!(admit(&set, &rows), (vec![true; 5], true));
            }
        }
        use ArrowDataType::*;
        for types in [vec![], vec![Int64; 3], vec![Int64, Utf8View], vec![Float64]] {
            assert!(set(&types, &memory).is_none());
        }
        assert!(set(&[time, Int32], &memory).is_some());
    }

    #[test]
    fn a_full_set_has_exactly_the_rows_that_it_reported() {
        // A quarter of the trigger is 64 KiB, enough for some 2,000 rows.
        let memory = Arc::new(MemoryManager::new(1 << 20, 0.25));
        let set = set(&[ArrowDataType::Int64], &memory).unwrap();
        let mut reported = Vec::new();
        let mut complete = true;
        for batch in 0..100u64 {
            let rows: Vec<_> = (batch * 300..(batch + 1) * 300).map(|i| [i, 0]).collect();
            let (added, all) = admit(&set, &rows);
            reported.extend(
                rows.iter()
                    .zip(added)
                    .filter(|(_, new)| *new)
                    .map(|(r, _)| r[0]),
            );
            complete = all;
            if !complete {
                break;
            }
        }
        assert!(!complete && reported.len() > 500, "{}", reported.len());
        assert!(memory.used_bytes() <= 64 << 10);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            ArrowDataType::Int64,
            true,
        )]));
        let mut rows = Vec::new();
        set.drain(&schema, 128, |batch| {
            assert!(batch.num_rows() <= 128);
            let values = batch.batch.column(0).as_primitive::<Int64Type>().values();
            rows.extend(values.iter().map(|&v| v as u64));
            Ok(())
        })
        .unwrap();
        rows.sort();
        reported.sort();
        assert_eq!(rows, reported);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_cancelled_statement_stops_before_the_next_part() {
        let memory = Arc::new(MemoryManager::new(64 << 20, 0.5));
        let set = set(&[ArrowDataType::Int64], &memory).unwrap();
        let rows: Vec<_> = (0..100).map(|i| [i, 0]).collect();
        let result = set.admit(&rows, None, &mut [false; 100], &AtomicBool::new(true));
        assert!(matches!(result, Err(Error::Cancelled)));
    }
}
