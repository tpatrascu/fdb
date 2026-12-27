//! The sort keys of the rows of a batch.
//!
//! They are in one buffer. With an allocation for each key, freeing the keys of a large sort would
//! take tens of milliseconds, and nothing can cancel that.

use std::ops::Range;

use arrow_array::Array;

use super::*;
use crate::exec::batch::{array_long_bytes, has_long_columns, row_long_bytes};
use crate::index::key::{encode_sort_key_column, encoded_sort_key_column_total_bytes};

/// How the value of a column becomes a part of a key.
#[derive(Clone, Copy)]
enum Encoding {
    /// All values have the same type.
    Plain,
    /// Numbers of different types compare by value.
    Numeric,
    /// Types that cannot be compared are ordered by their family. This only brings together what
    /// [`SortKeyValidator`] looks at.
    Family,
    /// Equal only if the types are, too.
    Typed,
}

/// A column of a key.
pub(crate) struct KeyColumn<'a> {
    values: &'a ColumnarValue,
    asc: bool,
    nulls_first: bool,
    encoding: Encoding,
}

impl<'a> KeyColumn<'a> {
    /// For keys that are only compared with those of the same batch. `values` have one type.
    pub(crate) fn plain(values: &'a ColumnarValue, spec: &SortKeySpec) -> Self {
        Self {
            values,
            asc: spec.asc,
            nulls_first: spec.nulls_first,
            encoding: Encoding::Plain,
        }
    }

    pub(super) fn order(
        values: &'a ColumnarValue,
        spec: &SortKeySpec,
        key_type: SortKeyType,
    ) -> Self {
        let dynamic = matches!(values, ColumnarValue::Dynamic(_));
        Self {
            encoding: match key_type {
                SortKeyType::Unknown => Encoding::Family,
                SortKeyType::Fixed(_) | SortKeyType::Null => Encoding::Plain,
                _ if dynamic || values.data_type().is_some_and(is_numeric) => Encoding::Numeric,
                _ => Encoding::Plain,
            },
            ..Self::plain(values, spec)
        }
    }

    pub(super) fn partition(values: &'a ColumnarValue, key_type: SortKeyType) -> Self {
        Self {
            values,
            asc: true,
            nulls_first: true,
            encoding: match key_type {
                SortKeyType::Fixed(_) | SortKeyType::Null => Encoding::Plain,
                SortKeyType::LosslessNumeric(_) => Encoding::Numeric,
                // Preserve OrdValue's type-sensitive partition identity, including
                // when this expression is concrete in the current batch.
                SortKeyType::Numeric | SortKeyType::Unknown => Encoding::Typed,
            },
        }
    }

    /// Append the values of `rows` to `keys`.
    fn append(&self, rows: Range<usize>, keys: &mut [Vec<u8>]) -> Result<()> {
        match (self.values, self.encoding) {
            (ColumnarValue::Array(array), Encoding::Plain) => encode_sort_key_column(
                array.slice(rows.start, rows.len()).as_ref(),
                self.asc,
                self.nulls_first,
                keys,
            )?,
            (ColumnarValue::Array(_), _) => {
                for (row, key) in rows.zip(keys) {
                    self.append_value(&self.values.value_at(row)?, key);
                }
            }
            (ColumnarValue::Scalar(value), _) => {
                for key in keys {
                    self.append_value(value, key);
                }
            }
            (ColumnarValue::Dynamic(values), _) => {
                let count = values.len();
                let values = values.get(rows.clone()).ok_or_else(|| {
                    Error::SqlExec(format!(
                        "sort expression returned {count} keys for {} rows",
                        rows.end,
                    ))
                })?;
                for (value, key) in values.iter().zip(keys) {
                    self.append_value(value, key);
                }
            }
        }
        Ok(())
    }

    fn append_value(&self, value: &Value, key: &mut Vec<u8>) {
        let number = match self.encoding {
            Encoding::Plain | Encoding::Typed => None,
            Encoding::Numeric | Encoding::Family => SqlNumber::from_value(value),
        };
        if let Some(ty) = value_data_type(value) {
            match self.encoding {
                Encoding::Plain | Encoding::Numeric => {}
                Encoding::Family => {
                    key.push(TAG_NON_NULL);
                    order_family(ty).encode(key);
                }
                Encoding::Typed => {
                    key.push(TAG_NON_NULL);
                    ty.encode(key);
                }
            }
        }
        match number {
            Some(number) => encode_number(number, self.asc, key),
            None => encode_value_ordered(value, self.asc, self.nulls_first, key),
        }
    }

    /// Whether the values can have more than a few bytes.
    fn is_long(&self) -> bool {
        match self.values {
            ColumnarValue::Array(array) => matches!(
                array.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView | ArrowDataType::List(_)
            ),
            ColumnarValue::Scalar(_) | ColumnarValue::Dynamic(_) => true,
        }
    }

    /// The bytes of the longest value that [`Self::append`] clones, and at least those of the
    /// column in all keys together.
    fn bytes(&self, rows: usize) -> Result<(usize, usize)> {
        /// A number with its type.
        const SHORT: usize = 18;
        let short = rows.saturating_mul(SHORT);
        match self.values {
            ColumnarValue::Array(array) => {
                let bytes = encoded_sort_key_column_total_bytes(array.as_ref(), 0, rows)?;
                if matches!(self.encoding, Encoding::Plain) {
                    return Ok((0, bytes));
                }
                let clone = match self.is_long() {
                    true => max_value_heap_bytes(std::slice::from_ref(self.values), rows)?,
                    false => 0,
                };
                Ok((clone, bytes.saturating_add(short)))
            }
            ColumnarValue::Scalar(value) => {
                let bytes = value_heap_bytes(value).saturating_mul(2);
                Ok((0, short.saturating_add(bytes.saturating_mul(rows))))
            }
            ColumnarValue::Dynamic(values) => {
                let mut poller = Poller::default();
                let mut bytes = short;
                for value in values {
                    poller.spend(0)?;
                    bytes = bytes.saturating_add(value_heap_bytes(value).saturating_mul(2));
                }
                Ok((0, bytes))
            }
        }
    }
}

/// The keys of `rows` rows, made of `columns` and of all columns of `ties`. Admits its memory
/// before it allocates any. What `memory` holds in the end belongs to the result.
pub(crate) fn encode_keys(
    columns: &[KeyColumn<'_>],
    ties: Option<&RecordBatch>,
    rows: usize,
    memory: Option<&mut MemoryReservation>,
) -> Result<EncodedKeys> {
    let mut keys = EncodedKeys {
        offsets: Vec::new(),
        bytes: Vec::new(),
    };
    append_keys(&mut keys, columns, ties, rows, rows, memory)?;
    Ok(keys)
}

/// Append the keys of the next `rows` of `total` rows to `keys`, which has no offset yet if these
/// are the first ones.
fn append_keys(
    keys: &mut EncodedKeys,
    columns: &[KeyColumn<'_>],
    ties: Option<&RecordBatch>,
    rows: usize,
    total: usize,
    memory: Option<&mut MemoryReservation>,
) -> Result<()> {
    /// Rows that are encoded together.
    const ROWS: usize = 256;
    /// The size of their long values, unless it is a single row.
    const BYTES: usize = 16 * 1024;

    let mut clones = 0usize;
    let mut bytes = 0usize;
    for column in columns {
        let (clone, column) = column.bytes(rows)?;
        clones = clones.max(clone);
        bytes = bytes.saturating_add(column);
    }
    if let Some(ties) = ties {
        for column in ties.columns() {
            let column = encoded_sort_key_column_total_bytes(column.as_ref(), 0, rows)?;
            bytes = bytes.saturating_add(column);
        }
    }
    // The rows that are still missing are probably like those before them.
    let needed = keys.bytes.len().saturating_add(bytes);
    let old_capacity = keys.bytes.capacity();
    let mut capacity = needed.max(old_capacity);
    let done = keys.len() + rows;
    if needed > old_capacity && done < total {
        let expected = needed as u128 * total as u128 / done as u128;
        capacity = usize::try_from(expected + expected / 32).unwrap_or(needed);
    }
    let width = columns.len() + ties.map_or(0, RecordBatch::num_columns);
    let most_scratch = 4 * BYTES + width * ROWS * 32;
    if let Some(memory) = memory {
        // The offsets of the keys have 32 bits. Whoever has a limit can sort in parts.
        if needed > u32::MAX as usize && total > 1 {
            return Err(Error::MemoryLimitExceeded {
                requested: needed,
                limit: u32::MAX as usize,
                scope: memory.manager().scope(),
            });
        }
        let scratch = match rows {
            // Written to the result directly.
            0 | 1 => 0,
            _ => bytes.saturating_mul(2).min(most_scratch) + rows.min(ROWS) * size_of::<Vec<u8>>(),
        };
        let scratch = scratch.saturating_add(clones);
        let offsets = match keys.offsets.is_empty() {
            true => total.saturating_add(1).saturating_mul(size_of::<u32>()),
            false => 0,
        };
        // A new buffer exists next to the old one.
        let grown = |capacity: usize| if capacity > old_capacity { capacity } else { 0 };
        let mut admit = |capacity: usize| {
            memory.try_grow(
                offsets
                    .saturating_add(scratch)
                    .saturating_add(grown(capacity)),
            )
        };
        match admit(capacity) {
            Err(Error::MemoryLimitExceeded { .. }) if capacity > needed.max(old_capacity) => {
                capacity = needed.max(old_capacity);
                admit(capacity)?;
            }
            result => _ = result?,
        }
        let freed = if capacity > old_capacity {
            old_capacity
        } else {
            0
        };
        memory.shrink(scratch.saturating_add(freed));
    }
    if keys.offsets.is_empty() {
        keys.offsets.reserve_exact(total.saturating_add(1));
        keys.offsets.push(0);
    }
    keys.bytes.reserve_exact(capacity - keys.bytes.len());

    let long = columns.iter().any(KeyColumn::is_long) || ties.is_some_and(has_long_columns);
    let row_bytes = |row: usize| {
        let of_columns = columns
            .iter()
            .fold(0usize, |total, column| match column.values {
                ColumnarValue::Array(array) => {
                    total.saturating_add(array_long_bytes(array.as_ref(), row))
                }
                values => total.saturating_add(cloned_value_heap_bytes(values, row)),
            });
        of_columns.saturating_add(ties.map_or(0, |ties| row_long_bytes(ties, row)))
    };
    let append = |range: Range<usize>, keys: &mut [Vec<u8>]| -> Result<()> {
        for column in columns {
            column.append(range.clone(), keys)?;
        }
        for column in ties.iter().flat_map(|ties| ties.columns()) {
            let column = column.slice(range.start, range.len());
            encode_sort_key_column(column.as_ref(), true, false, keys)?;
        }
        Ok(())
    };

    let mut scratch: Vec<Vec<u8>> = Vec::new();
    let mut start = 0;
    while start < rows {
        stop::check()?;
        let mut end = rows.min(start + ROWS);
        if long {
            let mut bytes = row_bytes(start);
            end = (start + 1..end)
                .find(|&row| {
                    bytes = bytes.saturating_add(row_bytes(row));
                    bytes > BYTES
                })
                .unwrap_or(end);
        }
        if end - start == 1 {
            append(start..end, std::slice::from_mut(&mut keys.bytes))?;
            keys.push_key(&[])?;
        } else {
            scratch.resize_with(scratch.len().max(end - start), Vec::new);
            let scratch_keys = &mut scratch[..end - start];
            scratch_keys.iter_mut().for_each(Vec::clear);
            append(start..end, scratch_keys)?;
            for key in scratch_keys {
                keys.push_key(key)?;
            }
            if long && scratch.iter().map(Vec::capacity).sum::<usize>() > most_scratch / 2 {
                scratch.clear();
            }
        }
        start = end;
    }
    Ok(())
}

pub(crate) fn encode_partition_keys(
    batch: &RecordBatch,
    partition_by: &[VecExpr],
    params: &[Value],
    memory: Option<&mut MemoryReservation>,
) -> Result<EncodedKeys> {
    encode_expr_keys(batch, partition_by, &[], None, false, params, memory)
}

pub(crate) fn encode_order_keys(
    batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
    memory: Option<&mut MemoryReservation>,
) -> Result<EncodedKeys> {
    encode_expr_keys(batch, &[], order_by, None, false, params, memory)
}

/// The keys of a view that keeps its rows in this order. All columns decide between equal rows.
pub(crate) fn encode_view_keys(
    batch: &RecordBatch,
    partition_by: &[VecExpr],
    order_by: &[SortKeySpec],
) -> Result<EncodedKeys> {
    let mut keys = encode_expr_keys(batch, partition_by, order_by, None, true, &[], None)?;
    keys.bytes.shrink_to_fit();
    Ok(keys)
}

/// Keys that can be compared with those of other batches.
pub(super) fn encode_expr_keys(
    batch: &RecordBatch,
    partition_by: &[VecExpr],
    order_by: &[SortKeySpec],
    order_families: Option<&Mutex<SpillKeyFamilies>>,
    tie_rows: bool,
    params: &[Value],
    mut memory: Option<&mut MemoryReservation>,
) -> Result<EncodedKeys> {
    // Computed values can need far more memory than the keys, and as much time to free as to
    // compute. So they exist only for a part of the rows.
    let exprs = || partition_by.iter().chain(order_by.iter().map(|o| &o.expr));
    let parts = exprs().find_map(|expr| expr.stoppable_parts(batch));
    let parts = parts.unwrap_or_else(|| vec![batch.clone()]);
    let mut keys = EncodedKeys {
        offsets: Vec::new(),
        bytes: Vec::new(),
    };
    for part in parts {
        let mut values = Vec::with_capacity(partition_by.len() + order_by.len());
        let mut value_bytes = 0usize;
        for expr in exprs() {
            let column = expr.eval_non_empty(&part, params)?;
            if let Some(memory) = memory.as_deref_mut() {
                let bytes = owned_column_bytes(&column, &part);
                memory.try_grow(bytes)?;
                value_bytes = value_bytes.saturating_add(bytes);
            }
            values.push(column);
        }
        let (partition_values, order_values) = values.split_at(partition_by.len());
        let mut columns = Vec::with_capacity(values.len());
        for (expr, values) in partition_by.iter().zip(partition_values) {
            columns.push(KeyColumn::partition(values, expr.sort_key_type(params)));
        }
        for (idx, (spec, values)) in order_by.iter().zip(order_values).enumerate() {
            let key_type = spec.expr.sort_key_type(params);
            if matches!(key_type, SortKeyType::Unknown)
                && let Some(families) = order_families
            {
                families.lock().unwrap().observe(values, idx);
            }
            columns.push(KeyColumn::order(values, spec, key_type));
        }
        let ties = tie_rows.then_some(&part);
        let (rows, total) = (part.num_rows(), batch.num_rows());
        let memory_of_keys = memory.as_deref_mut();
        append_keys(&mut keys, &columns, ties, rows, total, memory_of_keys)?;
        if let Some(memory) = memory.as_deref_mut() {
            memory.shrink(value_bytes);
        }
    }
    Ok(keys)
}
