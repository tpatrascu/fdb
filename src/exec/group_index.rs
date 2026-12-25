//! Dense ids for the distinct keys of a hash aggregate or a DISTINCT set.
//!
//! The index owns each key once and stores no per-key heap allocation. A single Int32, Int64
//! or UInt64 column keeps its native values and never encodes. Any other key keeps its
//! canonical sort bytes in an arena of append-only chunks, so growing the arena never copies
//! keys that are already stored. Ids are assigned in first-seen order.
//!
//! Every allocation is sized by [`GroupIndex::fixed_bytes`] and [`GroupIndex::arena_growth`],
//! so a caller can admit the growth before [`GroupIndex::reserve`] performs it.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};

use arrow_array::types::{ArrowPrimitiveType, Int32Type, Int64Type, UInt64Type};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, UInt64Array};

use crate::error::{Error, Result};
use crate::exec::block::EncodedKeys;
use crate::exec::spill::run_file::{hash_bytes_seeded, splitmix64};
use crate::index::key::{encode_sort_key_columns_flat, encode_value_ordered};
use crate::types::{DataType, Value};

/// Largest slack an arena chunk adds beyond the keys it was requested for.
const MAX_ARENA_SLACK: usize = 64 * 1024;

/// How an index stores its keys. Fixed by the key schema, so all workers and partitions of one
/// operator agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyKind {
    /// Canonical ascending `NULLS LAST` sort bytes.
    Bytes,
    /// One nullable Int32, Int64 or UInt64 column, widened to 64 bits.
    Fixed,
}

impl KeyKind {
    pub(crate) fn for_types(types: &[DataType]) -> Self {
        #[cfg(any(test, feature = "test-hooks"))]
        if super::profile::reference() {
            return Self::Bytes;
        }
        match types {
            [DataType::Int32 | DataType::Int64 | DataType::UInt64] => Self::Fixed,
            _ => Self::Bytes,
        }
    }
}

/// Integer columns whose values widen to 64 bits. Widening keeps equality within the signed
/// types and within the unsigned type, not between the two.
pub(crate) trait FixedKey: ArrowPrimitiveType {
    fn widen(value: Self::Native) -> u64;
}

impl FixedKey for Int32Type {
    #[inline]
    fn widen(value: i32) -> u64 {
        i64::from(value) as u64
    }
}

impl FixedKey for Int64Type {
    #[inline]
    fn widen(value: i64) -> u64 {
        value as u64
    }
}

impl FixedKey for UInt64Type {
    #[inline]
    fn widen(value: u64) -> u64 {
        value
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum KeyRef<'a> {
    Bytes(&'a [u8]),
    Fixed(u64),
    Null,
}

impl KeyRef<'_> {
    /// The typed key of a decoded Int32, Int64 or UInt64 value.
    pub(crate) fn from_value(value: &Value) -> Result<Self> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Int32(v) => Ok(Self::Fixed(i64::from(*v) as u64)),
            Value::Int64(v) => Ok(Self::Fixed(*v as u64)),
            Value::UInt64(v) => Ok(Self::Fixed(*v)),
            other => Err(Error::InvalidSchema(format!(
                "typed group key cannot hold {other:?}"
            ))),
        }
    }

    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Fixed(_) | Self::Null => 0,
        }
    }

    /// The key's canonical sort bytes, encoded into `out` for a typed key of type `data_type`.
    pub(crate) fn canonical<'b>(&'b self, data_type: DataType, out: &'b mut Vec<u8>) -> &'b [u8] {
        let value = match self {
            Self::Bytes(bytes) => return bytes,
            Self::Null => Value::Null,
            Self::Fixed(v) => match data_type {
                DataType::Int32 => Value::Int32(*v as i64 as i32),
                DataType::UInt64 => Value::UInt64(*v),
                _ => Value::Int64(*v as i64),
            },
        };
        out.clear();
        encode_value_ordered(&value, true, false, out);
        out
    }
}

/// The keys of one input batch. Typed keys borrow the Arrow buffers.
#[derive(Debug)]
pub(crate) enum BatchKeys {
    /// Every row has the empty key (an aggregate without GROUP BY).
    Ungrouped(usize),
    Bytes(EncodedKeys),
    Int32(Int32Array),
    Int64(Int64Array),
    UInt64(UInt64Array),
}

impl BatchKeys {
    /// Keys of `columns`, which are coerced to the operator's key types already.
    pub(crate) fn new(kind: KeyKind, columns: &[ArrayRef], rows: usize) -> Result<Self> {
        if columns.is_empty() {
            return Ok(Self::Ungrouped(rows));
        }
        if kind == KeyKind::Fixed
            && let [column] = columns
        {
            let any = column.as_any();
            if let Some(a) = any.downcast_ref::<Int64Array>() {
                return Ok(Self::Int64(a.clone()));
            }
            if let Some(a) = any.downcast_ref::<Int32Array>() {
                return Ok(Self::Int32(a.clone()));
            }
            if let Some(a) = any.downcast_ref::<UInt64Array>() {
                return Ok(Self::UInt64(a.clone()));
            }
            return Err(Error::InvalidSchema(format!(
                "typed group key cannot read a {} column",
                column.data_type()
            )));
        }
        let columns: Vec<_> = columns
            .iter()
            .map(|column| (column.as_ref(), true, false))
            .collect();
        let keys = encode_sort_key_columns_flat(&columns, 0, rows)?;
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::observe(|p| p.encoded_rows += rows);
        Ok(Self::Bytes(keys))
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Ungrouped(rows) => *rows,
            Self::Bytes(keys) => keys.offsets.len() - 1,
            Self::Int32(a) => a.len(),
            Self::Int64(a) => a.len(),
            Self::UInt64(a) => a.len(),
        }
    }

    #[inline]
    pub(crate) fn key(&self, row: usize) -> KeyRef<'_> {
        match self {
            Self::Ungrouped(_) => KeyRef::Bytes(&[]),
            Self::Bytes(keys) => KeyRef::Bytes(
                &keys.bytes[keys.offsets[row] as usize..keys.offsets[row + 1] as usize],
            ),
            Self::Int32(a) if a.is_valid(row) => KeyRef::Fixed(i64::from(a.value(row)) as u64),
            Self::Int64(a) if a.is_valid(row) => KeyRef::Fixed(a.value(row) as u64),
            Self::UInt64(a) if a.is_valid(row) => KeyRef::Fixed(a.value(row)),
            _ => KeyRef::Null,
        }
    }

    /// Rows whose key is absent from `present` and from every earlier selected row.
    pub(crate) fn new_keys<'a>(
        &'a self,
        present: impl Fn(KeyRef<'a>) -> bool + 'a,
        contributes: impl Fn(usize) -> bool + 'a,
    ) -> impl Iterator<Item = (usize, KeyRef<'a>)> {
        let mut new = HashSet::with_hasher(KeyHash::random());
        (0..self.len()).filter_map(move |row| {
            if !contributes(row) {
                return None;
            }
            let key = self.key(row);
            (!present(key) && new.insert(key)).then_some((row, key))
        })
    }
}

/// Seeded hashing for in-memory key tables. The seed is private to one table, so input cannot
/// be chosen to collide and replaying one table's order into another does not cluster slots.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeyHash(u64);

impl KeyHash {
    pub(crate) fn random() -> Self {
        Self(RandomState::new().hash_one(0x6772_6F75_7069_6478u64))
    }

    #[inline]
    pub(crate) fn fixed(self, value: u64) -> u64 {
        splitmix64(value ^ self.0)
    }

    #[inline]
    fn bytes(self, bytes: &[u8]) -> u64 {
        hash_bytes_seeded(bytes, self.0)
    }
}

impl BuildHasher for KeyHash {
    type Hasher = KeyHasher;

    fn build_hasher(&self) -> KeyHasher {
        KeyHasher(self.0)
    }
}

pub(crate) struct KeyHasher(u64);

impl Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0 = hash_bytes_seeded(bytes, self.0);
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = splitmix64(value ^ self.0);
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    fn write_isize(&mut self, value: isize) {
        self.write_u64(value as u64);
    }
}

#[derive(Debug, Clone, Copy)]
struct Span {
    chunk: u32,
    start: u32,
    len: u32,
}

/// Append-only key bytes. Chunks never move, so growth needs no room for a second copy.
#[derive(Debug, Default)]
struct KeyArena {
    chunks: Vec<Vec<u8>>,
    /// Chunk receiving keys. A reserved chunk may already follow it.
    current: usize,
    capacity: usize,
    len: usize,
    spans: Vec<Span>,
}

impl KeyArena {
    fn free(&self) -> usize {
        self.chunks[self.current.min(self.chunks.len())..]
            .iter()
            .map(|chunk| chunk.capacity() - chunk.len())
            .sum()
    }

    fn chunk_for(&self, bytes: usize) -> usize {
        bytes.max((self.capacity / 2).min(MAX_ARENA_SLACK))
    }

    /// Capacity `reserve` allocates before `bytes` more key bytes, none longer than `widest`.
    fn growth(&self, bytes: usize, widest: usize) -> usize {
        let free = self.free();
        // A key that does not fit a chunk's tail skips less than `widest` bytes of it. Keys
        // can cross every open chunk but the last before they need a new one.
        let open = self.chunks.len().saturating_sub(self.current);
        let skipped = |tails: usize| widest.saturating_mul(tails).min(free);
        if bytes == 0 || bytes.saturating_add(skipped(open.saturating_sub(1))) <= free {
            return 0;
        }
        self.chunk_for(bytes - bytes.min(free - skipped(open)))
    }

    fn add_chunk(&mut self, capacity: usize) {
        let mut chunk = Vec::new();
        chunk.reserve_exact(capacity);
        self.capacity += chunk.capacity();
        self.chunks.push(chunk);
    }

    fn push(&mut self, key: &[u8]) -> Result<()> {
        while self
            .chunks
            .get(self.current)
            .is_some_and(|chunk| chunk.capacity() - chunk.len() < key.len())
        {
            self.current += 1;
        }
        if self.current == self.chunks.len() {
            self.add_chunk(self.chunk_for(key.len()));
        }
        let too_large = || Error::SqlExec("hash key arena exceeds its 32-bit offsets".into());
        let chunk = &mut self.chunks[self.current];
        let span = Span {
            chunk: u32::try_from(self.current).map_err(|_| too_large())?,
            start: u32::try_from(chunk.len()).map_err(|_| too_large())?,
            len: u32::try_from(key.len()).map_err(|_| too_large())?,
        };
        chunk.extend_from_slice(key);
        self.len += key.len();
        self.spans.push(span);
        Ok(())
    }

    #[inline]
    fn get(&self, id: usize) -> &[u8] {
        let span = self.spans[id];
        &self.chunks[span.chunk as usize][span.start as usize..][..span.len as usize]
    }
}

#[derive(Debug)]
enum Keys {
    Bytes {
        arena: KeyArena,
        hashes: Vec<u64>,
    },
    /// The NULL key has an id and a placeholder value, and no slot.
    Fixed {
        values: Vec<u64>,
        null: Option<u32>,
    },
}

/// Maps canonical keys to ids `0..len`.
#[derive(Debug)]
pub(crate) struct GroupIndex {
    hash: KeyHash,
    /// `id + 1` per slot, zero when empty. A power of two at least twice the id capacity.
    slots: Vec<u32>,
    keys: Keys,
}

/// Id capacity allocated for `rows` ids. Also bounds the doubling growth of a plain `Vec`.
pub(crate) fn id_capacity(rows: usize) -> usize {
    if rows == 0 {
        0
    } else {
        rows.max(4)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
    }
}

impl GroupIndex {
    pub(crate) fn new(kind: KeyKind) -> Self {
        Self {
            hash: KeyHash::random(),
            slots: Vec::new(),
            keys: match kind {
                KeyKind::Bytes => Keys::Bytes {
                    arena: KeyArena::default(),
                    hashes: Vec::new(),
                },
                KeyKind::Fixed => Keys::Fixed {
                    values: Vec::new(),
                    null: None,
                },
            },
        }
    }

    pub(crate) fn kind(&self) -> KeyKind {
        match self.keys {
            Keys::Bytes { .. } => KeyKind::Bytes,
            Keys::Fixed { .. } => KeyKind::Fixed,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match &self.keys {
            Keys::Bytes { arena, .. } => arena.spans.len(),
            Keys::Fixed { values, .. } => values.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn capacity(&self) -> usize {
        match &self.keys {
            Keys::Bytes { hashes, .. } => hashes.capacity(),
            Keys::Fixed { values, .. } => values.capacity(),
        }
    }

    /// Bytes of slots and per-id arrays for `rows` ids, excluding the arena.
    pub(crate) fn fixed_bytes(&self, rows: usize) -> usize {
        let per_id = 2 * size_of::<u32>()
            + size_of::<u64>()
            + match self.keys {
                Keys::Bytes { .. } => size_of::<Span>(),
                Keys::Fixed { .. } => 0,
            };
        id_capacity(rows).saturating_mul(per_id)
    }

    /// Allocated key bytes, used or not.
    pub(crate) fn arena_bytes(&self) -> usize {
        match &self.keys {
            Keys::Bytes { arena, .. } => arena.capacity,
            Keys::Fixed { .. } => 0,
        }
    }

    /// Arena bytes [`Self::reserve`] allocates for `bytes` of new keys, none over `widest`.
    pub(crate) fn arena_growth(&self, bytes: usize, widest: usize) -> usize {
        match &self.keys {
            Keys::Bytes { arena, .. } => arena.growth(bytes, widest),
            Keys::Fixed { .. } => 0,
        }
    }

    /// Bound on the arena growth from absorbing all of `other` key by key.
    pub(crate) fn arena_merge_growth(&self, other: &Self) -> usize {
        match (&self.keys, &other.keys) {
            // Each skipped chunk tail is shorter than the key that skipped it, so full chunks
            // take at most twice the key bytes. The last one adds its slack.
            (Keys::Bytes { arena, .. }, Keys::Bytes { arena: other, .. }) => other
                .len
                .saturating_mul(2)
                .saturating_add((arena.capacity / 2 + other.len).min(MAX_ARENA_SLACK)),
            _ => 0,
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.slots
            .capacity()
            .saturating_mul(size_of::<u32>())
            .saturating_add(match &self.keys {
                Keys::Bytes { arena, hashes } => hashes
                    .capacity()
                    .saturating_mul(size_of::<u64>())
                    .saturating_add(arena.spans.capacity().saturating_mul(size_of::<Span>()))
                    .saturating_add(arena.capacity),
                Keys::Fixed { values, .. } => values.capacity().saturating_mul(size_of::<u64>()),
            })
    }

    /// Allocate for `ids` more ids and `bytes` more key bytes, none longer than `widest`.
    pub(crate) fn reserve(&mut self, ids: usize, bytes: usize, widest: usize) -> Result<()> {
        if let Keys::Bytes { arena, .. } = &mut self.keys {
            let growth = arena.growth(bytes, widest);
            if growth > 0 {
                arena.add_chunk(growth);
            }
        }
        let len = self.len();
        let total = len.saturating_add(ids);
        if total <= self.capacity() && self.slots.len() >= total.saturating_mul(2) {
            return Ok(());
        }
        if total >= u32::MAX as usize {
            return Err(Error::SqlExec("hash table exceeds u32::MAX keys".into()));
        }
        let capacity = id_capacity(total);
        match &mut self.keys {
            Keys::Bytes { arena, hashes } => {
                hashes.reserve_exact(capacity - len);
                arena.spans.reserve_exact(capacity - len);
            }
            Keys::Fixed { values, .. } => values.reserve_exact(capacity - len),
        }
        let mask = capacity * 2 - 1;
        self.slots = Vec::new();
        let mut slots = vec![0u32; capacity * 2];
        let mut place = |hash: u64, id: usize| {
            let mut slot = hash as usize & mask;
            while slots[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            slots[slot] = id as u32 + 1;
        };
        match &self.keys {
            Keys::Bytes { hashes, .. } => {
                for (id, &hash) in hashes.iter().enumerate() {
                    place(hash, id);
                }
            }
            Keys::Fixed { values, null } => {
                for (id, &value) in values.iter().enumerate() {
                    if *null != Some(id as u32) {
                        place(self.hash.fixed(value), id);
                    }
                }
            }
        }
        self.slots = slots;
        Ok(())
    }

    pub(crate) fn get(&self, key: KeyRef<'_>) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        self.find(key).ok()
    }

    /// The id of `key`, or the slot it belongs in.
    #[inline]
    fn find(&self, key: KeyRef<'_>) -> std::result::Result<usize, usize> {
        let mask = self.slots.len() - 1;
        match (&self.keys, key) {
            (Keys::Fixed { values, .. }, KeyRef::Fixed(value)) => {
                let mut slot = self.hash.fixed(value) as usize & mask;
                loop {
                    match self.slots[slot] {
                        0 => return Err(slot),
                        id if values[id as usize - 1] == value => return Ok(id as usize - 1),
                        _ => slot = (slot + 1) & mask,
                    }
                }
            }
            (Keys::Fixed { null, .. }, KeyRef::Null) => null.map(|id| id as usize).ok_or(0),
            (Keys::Bytes { arena, hashes }, KeyRef::Bytes(bytes)) => {
                let hash = self.hash.bytes(bytes);
                let mut slot = hash as usize & mask;
                loop {
                    match self.slots[slot] {
                        0 => return Err(slot),
                        id if hashes[id as usize - 1] == hash
                            && arena.get(id as usize - 1) == bytes =>
                        {
                            return Ok(id as usize - 1);
                        }
                        _ => slot = (slot + 1) & mask,
                    }
                }
            }
            _ => unreachable!("key representation does not match its index"),
        }
    }

    /// The id of `key` and whether this call created it.
    #[inline]
    pub(crate) fn insert(&mut self, key: KeyRef<'_>) -> Result<(usize, bool)> {
        let len = self.len();
        // Look up before growing: a full index must not allocate for a key it already has.
        let mut slot = match self.slots.is_empty() {
            true => 0,
            false => match self.find(key) {
                Ok(id) => return Ok((id, false)),
                Err(slot) => slot,
            },
        };
        if len == self.capacity() || self.slots.len() < 2 * (len + 1) {
            self.reserve(1, 0, 0)?;
            slot = match self.find(key) {
                Ok(id) => return Ok((id, false)),
                Err(slot) => slot,
            };
        }
        let id = len as u32;
        match (&mut self.keys, key) {
            (Keys::Fixed { values, .. }, KeyRef::Fixed(value)) => {
                values.push(value);
                self.slots[slot] = id + 1;
            }
            (Keys::Fixed { values, null }, KeyRef::Null) => {
                values.push(0);
                *null = Some(id);
            }
            (Keys::Bytes { arena, hashes }, KeyRef::Bytes(bytes)) => {
                arena.push(bytes)?;
                hashes.push(self.hash.bytes(bytes));
                self.slots[slot] = id + 1;
            }
            _ => unreachable!("key representation does not match its index"),
        }
        Ok((len, true))
    }

    /// Append the id of every row of `keys` to `ids`, calling `on_new(row)` for a row that
    /// creates one.
    pub(crate) fn assign(
        &mut self,
        keys: &BatchKeys,
        ids: &mut Vec<usize>,
        mut on_new: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        // Dispatch once per batch, not per row.
        macro_rules! rows {
            ($key:expr) => {{
                for row in 0..keys.len() {
                    let key = $key(row);
                    let (id, new) = self.insert(key)?;
                    if new {
                        on_new(row)?;
                    }
                    ids.push(id);
                }
            }};
        }
        ids.reserve(keys.len());
        match keys {
            BatchKeys::Int64(a) if a.null_count() == 0 => {
                let values = a.values();
                rows!(|row: usize| KeyRef::Fixed(values[row] as u64));
            }
            BatchKeys::Int32(a) if a.null_count() == 0 => {
                let values = a.values();
                rows!(|row: usize| KeyRef::Fixed(i64::from(values[row]) as u64));
            }
            BatchKeys::UInt64(a) if a.null_count() == 0 => {
                let values = a.values();
                rows!(|row: usize| KeyRef::Fixed(values[row]));
            }
            _ => rows!(|row| keys.key(row)),
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if matches!(self.keys, Keys::Fixed { .. }) {
            super::profile::observe(|p| p.typed_rows += keys.len());
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn key(&self, id: usize) -> KeyRef<'_> {
        match &self.keys {
            Keys::Bytes { arena, .. } => KeyRef::Bytes(arena.get(id)),
            Keys::Fixed { null, .. } if *null == Some(id as u32) => KeyRef::Null,
            Keys::Fixed { values, .. } => KeyRef::Fixed(values[id]),
        }
    }

    /// Release the lookup slots and keep the keys. Only [`Self::key`] works afterwards.
    /// Returns the bytes released.
    pub(crate) fn release_slots(&mut self) -> usize {
        std::mem::take(&mut self.slots).capacity() * size_of::<u32>()
    }

    /// Release the arena chunks that only hold ids below `id`. Their keys must not be read
    /// again. Returns the bytes released.
    pub(crate) fn release_keys_before(&mut self, id: usize) -> usize {
        let Keys::Bytes { arena, .. } = &mut self.keys else {
            return 0;
        };
        let live = arena
            .spans
            .get(id)
            .map_or(arena.chunks.len(), |span| span.chunk as usize);
        let mut released = 0;
        for chunk in arena.chunks[..live].iter_mut().rev() {
            if chunk.capacity() == 0 {
                break;
            }
            released += std::mem::take(chunk).capacity();
        }
        arena.capacity -= released;
        released
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::key::encode_row_key_columns;
    use arrow_array::{RecordBatch, StringViewArray};
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Group ids from a map over the independently encoded row keys.
    fn oracle(columns: &[ArrayRef]) -> (Vec<usize>, Vec<Vec<u8>>) {
        let batch = RecordBatch::try_from_iter(
            columns
                .iter()
                .enumerate()
                .map(|(i, c)| (i.to_string(), Arc::clone(c))),
        )
        .unwrap();
        let mut ids = HashMap::new();
        let mut order = Vec::new();
        let gids = encode_row_key_columns(&batch)
            .unwrap()
            .into_iter()
            .map(|key| {
                *ids.entry(key.clone()).or_insert_with(|| {
                    order.push(key);
                    order.len() - 1
                })
            })
            .collect();
        (gids, order)
    }

    fn check(types: &[DataType], kind: KeyKind, batches: &[Vec<ArrayRef>]) {
        assert_eq!(KeyKind::for_types(types), kind);
        let mut index = GroupIndex::new(kind);
        let mut actual = Vec::new();
        for columns in batches {
            let keys = BatchKeys::new(kind, columns, columns[0].len()).unwrap();
            let before = index.len();
            let mut created = Vec::new();
            let expected_new: Vec<_> = keys
                .new_keys(|key| index.get(key).is_some(), |_| true)
                .map(|(row, _)| row)
                .collect();
            index
                .assign(&keys, &mut actual, |row| {
                    created.push(row);
                    Ok(())
                })
                .unwrap();
            assert_eq!(created, expected_new);
            assert_eq!(index.len(), before + created.len());
        }
        let columns: Vec<ArrayRef> = (0..types.len())
            .map(|c| {
                let parts: Vec<_> = batches.iter().map(|b| b[c].as_ref()).collect();
                arrow_select::concat::concat(&parts).unwrap()
            })
            .collect();
        let (gids, order) = oracle(&columns);
        assert_eq!(actual, gids);
        let mut typed = Vec::new();
        for (id, key) in order.iter().enumerate() {
            assert_eq!(
                index.key(id).canonical(types[0], &mut typed),
                key.as_slice()
            );
            assert_eq!(index.get(index.key(id)), Some(id));
        }
        let fixed = index.fixed_bytes(index.len()) + index.arena_bytes();
        assert!(index.memory_bytes() <= fixed);
    }

    #[test]
    fn typed_and_encoded_keys_number_groups_in_first_seen_order() {
        let ints: Vec<Option<i64>> = (0..5_000i64)
            .map(|i| match i % 11 {
                0 => None,
                1 => Some(i64::MIN),
                2 => Some(i64::MAX),
                3 => Some(0),
                _ => Some((i * 7919) % 1_700 - 800),
            })
            .collect();
        let batches = |make: &dyn Fn(&[Option<i64>]) -> ArrayRef| -> Vec<Vec<ArrayRef>> {
            ints.chunks(700).map(|chunk| vec![make(chunk)]).collect()
        };
        check(
            &[DataType::Int64],
            KeyKind::Fixed,
            &batches(&|c| Arc::new(Int64Array::from(c.to_vec()))),
        );
        check(
            &[DataType::Int32],
            KeyKind::Fixed,
            &batches(&|c| Arc::new(Int32Array::from_iter(c.iter().map(|v| v.map(|v| v as i32))))),
        );
        check(
            &[DataType::UInt64],
            KeyKind::Fixed,
            &batches(&|c| {
                Arc::new(UInt64Array::from_iter(
                    c.iter().map(|v| v.map(|v| v as u64)),
                ))
            }),
        );
        let text = |c: &[Option<i64>]| -> ArrayRef {
            Arc::new(StringViewArray::from_iter(c.iter().map(|v| {
                v.map(|v| format!("{v}\0{}", "x".repeat(v.unsigned_abs() as usize % 40)))
            })))
        };
        check(&[DataType::VarChar], KeyKind::Bytes, &batches(&text));
        let pairs: Vec<Vec<ArrayRef>> = ints
            .chunks(700)
            .map(|c| vec![text(c), Arc::new(Int64Array::from(c.to_vec())) as ArrayRef])
            .collect();
        check(
            &[DataType::VarChar, DataType::Int64],
            KeyKind::Bytes,
            &pairs,
        );
    }

    #[test]
    fn reserve_allocates_exactly_the_announced_bytes() {
        let mut index = GroupIndex::new(KeyKind::Bytes);
        let mut next = 0u32;
        for step in 0..60usize {
            let keys: Vec<Vec<u8>> = (0..1 + step * 7 % 90)
                .map(|i| {
                    next += 1;
                    let mut key = next.to_be_bytes().to_vec();
                    key.resize(4 + (i * 37 + step * 101) % 600, 7);
                    key
                })
                .collect();
            let bytes = keys.iter().map(Vec::len).sum();
            let widest = keys.iter().map(Vec::len).max().unwrap();
            let arena = index.arena_bytes() + index.arena_growth(bytes, widest);
            index.reserve(keys.len(), bytes, widest).unwrap();
            let reserved = index.memory_bytes();
            assert_eq!(index.arena_bytes(), arena);
            assert_eq!(
                reserved,
                arena + index.fixed_bytes(index.len() + keys.len())
            );
            for key in &keys {
                assert!(index.insert(KeyRef::Bytes(key)).unwrap().1);
            }
            assert_eq!(
                index.memory_bytes(),
                reserved,
                "insert allocated past the reservation"
            );
        }
        // Unreserved growth from absorbing another index stays inside its bound.
        let mut other = GroupIndex::new(KeyKind::Bytes);
        for i in 0..900u32 {
            let key = vec![i as u8; 5 + i as usize * 13 % 4_000];
            other.insert(KeyRef::Bytes(&key)).unwrap();
        }
        let bound = index.arena_bytes() + index.arena_merge_growth(&other);
        for id in 0..other.len() {
            index.insert(other.key(id)).unwrap();
        }
        assert!(
            index.arena_bytes() <= bound,
            "{} > {bound}",
            index.arena_bytes()
        );
    }

    #[test]
    fn a_full_index_does_not_grow_for_keys_it_has() {
        for kind in [KeyKind::Fixed, KeyKind::Bytes] {
            let bytes: Vec<[u8; 8]> = (0..64u64).map(u64::to_be_bytes).collect();
            let key = |i: usize| match kind {
                KeyKind::Fixed => KeyRef::Fixed(i as u64),
                KeyKind::Bytes => KeyRef::Bytes(&bytes[i]),
            };
            let mut index = GroupIndex::new(kind);
            index.reserve(64, 64 * 8, 8).unwrap();
            let full = index.memory_bytes();
            for round in 0..2 {
                for i in 0..64 {
                    assert_eq!(index.insert(key(i)).unwrap(), (i, round == 0));
                }
                assert_eq!(index.memory_bytes(), full);
            }
        }
    }

    /// Two partly filled chunks can hold the new bytes in total and still not fit every key.
    #[test]
    fn arena_growth_covers_tails_that_keys_skip() {
        let mut arena = KeyArena::default();
        arena.add_chunk(50);
        arena.add_chunk(100);
        let growth = arena.growth(120, 60);
        assert!(growth > 0);
        arena.add_chunk(growth);
        let reserved = arena.capacity;
        arena.push(&[1; 60]).unwrap();
        arena.push(&[2; 60]).unwrap();
        assert_eq!(arena.capacity, reserved);
        assert_eq!((arena.get(0), arena.get(1)), (&[1; 60][..], &[2; 60][..]));
    }

    #[test]
    fn keys_release_in_id_order_and_lookups_survive_hash_collisions() {
        let mut index = GroupIndex::new(KeyKind::Bytes);
        let keys: Vec<String> = (0..4_000)
            .map(|i| format!("key-{i:05}-{}", "y".repeat(i % 50)))
            .collect();
        for key in &keys {
            index.insert(KeyRef::Bytes(key.as_bytes())).unwrap();
        }
        // Give every key the same hash: equality alone must separate them.
        if let Keys::Bytes { hashes, .. } = &mut index.keys {
            hashes.truncate(64);
            hashes.fill(index.hash.bytes(b"probe"));
        }
        let Keys::Bytes { arena, hashes } = &mut index.keys else {
            unreachable!()
        };
        arena.spans.truncate(hashes.len());
        index.slots = Vec::new();
        index.reserve(64, 0, 0).unwrap();
        assert_eq!(index.get(KeyRef::Bytes(b"probe")), None);
        assert_eq!(index.insert(KeyRef::Bytes(b"probe")).unwrap(), (64, true));
        assert_eq!(index.insert(KeyRef::Bytes(b"probe")).unwrap(), (64, false));

        let before = index.memory_bytes();
        let mut released = index.release_slots();
        for id in 0..index.len() {
            assert!(matches!(index.key(id), KeyRef::Bytes(bytes) if !bytes.is_empty()));
            released += index.release_keys_before(id + 1);
        }
        assert_eq!(index.arena_bytes(), 0);
        assert_eq!(before - index.memory_bytes(), released);
    }
}
