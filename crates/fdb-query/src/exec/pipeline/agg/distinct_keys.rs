use std::borrow::Cow;
use std::collections::HashSet;

use super::*;
use crate::exec::batch::extract_value_at;
use crate::exec::spill::run_file::BlockIndexEntry;
use crate::types::encode_bytes;

const KEY_BUCKET_BYTES: usize = 2 * (size_of::<Vec<u8>>() + 1) + 4;

/// One key per non-NULL (group, aggregate position, typed argument).
/// All group columns have already been coerced to their declared types.
#[derive(Default)]
pub(super) struct DistinctAggregateKeys {
    keys: HashSet<Vec<u8>>,
    memory: Option<MemoryReservation>,
    bucket_bytes: usize,
    spill_memory: Option<MemoryReservation>,
}

impl DistinctAggregateKeys {
    #[cfg(test)]
    pub(super) fn take_drain_credit(&mut self) -> Option<MemoryReservation> {
        self.spill_memory.take()
    }

    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub(super) fn reserved(&self) -> usize {
        self.memory.as_ref().map_or(0, MemoryReservation::reserved)
    }

    pub(super) fn insert(&mut self, key: &[u8], ctx: &ExecContext<'_>) -> Result<()> {
        self.insert_key(Cow::Borrowed(key), None, ctx)?;
        Ok(())
    }

    pub(super) fn insert_owned(
        &mut self,
        key: Vec<u8>,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        self.insert_key(Cow::Owned(key), Some(memory), ctx)
    }

    fn insert_key(
        &mut self,
        key: Cow<'_, [u8]>,
        owned_memory: Option<MemoryReservation>,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if self.keys.contains(key.as_ref()) {
            return Ok(true);
        }
        if owned_memory.is_some() {
            // An admitted table must retain enough scratch to begin draining if
            // the next allocation is rejected by the database-wide hard cap.
            let spill = self
                .spill_memory
                .get_or_insert_with(|| ctx.reserve_memory("hash_agg_distinct_drain"));
            let bytes = distinct_chunk_workspace(1, key.len());
            spill.try_grow(bytes.saturating_sub(spill.reserved()))?;
        }
        let memory = self
            .memory
            .get_or_insert_with(|| ctx.reserve_memory("hash_agg_distinct_keys"));
        let reallocating = self.keys.len() == self.keys.capacity();
        let next = id_capacity(self.keys.len() + 1).saturating_mul(KEY_BUCKET_BYTES);
        let growth = if reallocating {
            next
        } else {
            next.saturating_sub(self.bucket_bytes)
        };
        let payload = if owned_memory.is_some() { 0 } else { key.len() };
        let extra = payload.saturating_add(growth);
        let pressure = memory.try_grow(extra)?;
        if owned_memory.is_some()
            && !self.keys.is_empty()
            && growth != 0
            && pressure == MemoryPressure::ShouldSpill
        {
            // Keep the old bucket allocation for the drain. A geometric
            // resize can otherwise leave almost no room for spill staging.
            memory.shrink(extra);
            return Ok(false);
        }
        if let Some(mut reservation) = owned_memory {
            memory.absorb(&mut reservation);
        }
        self.keys.insert(key.into_owned());
        if reallocating {
            memory.shrink(self.bucket_bytes);
            self.bucket_bytes = next;
        } else {
            self.bucket_bytes = self.bucket_bytes.max(next);
        }
        Ok(true)
    }

    /// Reserve the destination allocation while both existing tables are still charged.
    pub(super) fn admit_merge(&mut self, src: &Self) -> Result<()> {
        if self.is_empty() || src.is_empty() {
            return Ok(());
        }
        let total = self.keys.len().saturating_add(src.keys.len());
        let next = id_capacity(total).saturating_mul(KEY_BUCKET_BYTES);
        let growth = if total > self.keys.capacity() {
            next
        } else {
            next.saturating_sub(self.bucket_bytes)
        };
        self.memory.as_mut().unwrap().try_grow(growth)?;
        Ok(())
    }

    pub(super) fn merge_admitted(&mut self, src: Self, ctx: &ExecContext<'_>) -> Result<()> {
        if self.is_empty() {
            *self = src;
            return Ok(());
        }
        if src.is_empty() {
            return Ok(());
        }
        let dst = self.memory.as_mut().unwrap();
        let total = self.keys.len() + src.keys.len();
        self.bucket_bytes = self.bucket_bytes.max(id_capacity(total) * KEY_BUCKET_BYTES);
        let Self {
            keys,
            mut memory,
            spill_memory,
            ..
        } = src;
        dst.absorb(memory.as_mut().unwrap());
        // Retain the charge for the larger bucket array even if the input overlaps.
        self.keys.reserve(keys.len());
        for (i, key) in keys.into_iter().enumerate() {
            if i.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                check_aggregate_spill_cancellation(ctx)?;
            }
            self.keys.insert(key);
        }
        let live = self.keys.iter().fold(self.bucket_bytes, |total, key| {
            total.saturating_add(key.capacity())
        });
        dst.shrink(dst.reserved().saturating_sub(live));
        if spill_memory.as_ref().map_or(0, MemoryReservation::reserved)
            > self
                .spill_memory
                .as_ref()
                .map_or(0, MemoryReservation::reserved)
        {
            self.spill_memory = spill_memory;
        }
        Ok(())
    }

    pub(super) fn into_keys(
        self,
        ctx: &ExecContext<'_>,
    ) -> (
        std::collections::hash_set::IntoIter<Vec<u8>>,
        MemoryReservation,
    ) {
        (
            self.keys.into_iter(),
            self.memory
                .unwrap_or_else(|| ctx.reserve_memory("hash_agg_distinct_keys")),
        )
    }

    /// Drop the keys and return every byte charged for them, drain headroom included.
    pub(super) fn into_memory(self, ctx: &ExecContext<'_>) -> MemoryReservation {
        let mut spill_memory = self.spill_memory;
        let mut memory = self
            .memory
            .unwrap_or_else(|| ctx.reserve_memory("hash_agg_distinct_keys"));
        drop(self.keys);
        if let Some(spill_memory) = spill_memory.as_mut() {
            memory.absorb(spill_memory);
        }
        memory
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.iter().map(Vec::as_slice)
    }

    pub(super) fn spill(
        mut self,
        writer: &mut RadixPartitionWriter,
        schema: &SchemaRef,
        hasher: PartitionHasher,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let max_key = self.keys.iter().map(Vec::len).max().unwrap_or_default();
        let mut workspace = self
            .spill_memory
            .take()
            .unwrap_or_else(|| ctx.reserve_memory("hash_agg_distinct_drain"));
        let (mut keys, mut key_memory) = self.into_keys(ctx);
        while keys.len() != 0 {
            check_aggregate_spill_cancellation(ctx)?;
            // A scatter may fall back to writing borrowed rows separately.
            // Account for their persistent block indexes as well as builder data.
            let mut rows = keys.len().min(ctx.target_batch_size()).min(512);
            loop {
                let bytes = distinct_chunk_workspace(rows, max_key);
                // Radix scatter uses at most a quarter of free space for
                // routing. Leave it enough room to route and gather a chunk.
                let routing = writer.num_partitions() * (size_of::<Vec<u32>>() + 16) + rows * 8;
                let gather = 2 * 384 + max_key.saturating_add(48);
                let slack = routing
                    .saturating_mul(4)
                    .max(routing.saturating_add(gather));
                if rows > 1
                    && bytes
                        .saturating_sub(workspace.reserved())
                        .saturating_add(slack)
                        > workspace.available_bytes()
                {
                    rows = rows.div_ceil(2);
                    continue;
                }
                match workspace.resize(bytes) {
                    Ok(_) => break,
                    Err(_) if rows > 1 => rows = rows.div_ceil(2),
                    Err(error) => {
                        if !writer.flush_all_staged(ctx.stats)? {
                            return Err(error);
                        }
                        workspace.resize(bytes)?;
                        break;
                    }
                }
            }
            let block_size = max_key.saturating_mul(rows).clamp(1, 8192) as u32;
            let mut vals = BinaryViewBuilder::with_capacity(rows).with_fixed_block_size(block_size);
            let mut pids = Vec::with_capacity(rows);
            for key in keys.by_ref().take(rows) {
                vals.append_value(&key);
                pids.push(hasher.partition_of(&key, writer.num_partitions()) as u16);
                let bytes = key.capacity();
                drop(key);
                workspace.absorb(&mut key_memory.split_off(bytes));
            }
            let batch = ExecBatch::new(RecordBatch::try_new(
                Arc::clone(schema),
                vec![Arc::new(vals.finish())],
            )?);
            let live = exec_batch_memory_bytes(&batch) + pids.capacity() * size_of::<u16>();
            debug_assert!(live <= workspace.reserved());
            let write_bytes = distinct_chunk_write_bytes(rows, max_key);
            debug_assert!(live.saturating_add(write_bytes) <= workspace.reserved());
            let write_memory = workspace.split_off(write_bytes);
            check_aggregate_spill_cancellation(ctx)?;
            writer.write_batch_by_partitions_with_workspace(
                &batch,
                &pids,
                ctx.stats,
                write_memory,
            )?;
        }
        Ok(())
    }
}

fn distinct_chunk_write_bytes(rows: usize, max_key: usize) -> usize {
    // The F-015 writer can stream a borrowed row at the hard limit. Its
    // encoding buffer holds one row and a block can add one index entry.
    spill_write_row_headroom(1, max_key.saturating_add(48))
        .saturating_add(rows.saturating_mul(size_of::<BlockIndexEntry>()))
}

fn distinct_chunk_workspace(rows: usize, max_key: usize) -> usize {
    // View descriptors, partition IDs, and a possibly partially filled block.
    384usize
        .saturating_add(rows.saturating_mul(24))
        .saturating_add(rows.saturating_mul(max_key).saturating_mul(2))
        .saturating_add(distinct_chunk_write_bytes(rows, max_key))
}

fn encode_array_value(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    // Borrow variable-width input directly while constructing the owned key.
    if array.is_null(row) {
        Value::Null.encode(out);
    } else if let Some(array) = array.as_any().downcast_ref::<StringViewArray>() {
        out.push(8);
        encode_bytes(array.value(row).as_bytes(), out);
    } else if let Some(array) = array.as_any().downcast_ref::<BinaryViewArray>() {
        out.push(9);
        encode_bytes(array.value(row), out);
    } else {
        extract_value_at(array, row)?.encode(out);
    }
    Ok(())
}

pub(super) fn value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(value) => value.len(),
        Value::VarBytes(value) => value.len(),
        _ => 0,
    }
}

pub(super) fn columnar_payload_bytes(value: &ColumnarValue, row: usize) -> usize {
    match value {
        ColumnarValue::Array(array) => spill_view_value(array.as_ref(), row).len(),
        ColumnarValue::Scalar(value) => value_payload_bytes(value),
        ColumnarValue::Dynamic(values) => value_payload_bytes(&values[row]),
    }
}

pub(super) fn columnar_is_valid(value: &ColumnarValue, row: usize) -> bool {
    match value {
        ColumnarValue::Array(array) => {
            array.data_type() != &arrow_schema::DataType::Null && array.is_valid(row)
        }
        ColumnarValue::Scalar(value) => !matches!(value, Value::Null),
        ColumnarValue::Dynamic(values) => !matches!(values[row], Value::Null),
    }
}

pub(super) fn encode_distinct_key(
    group_columns: &[ArrayRef],
    argument: &ColumnarValue,
    spec: &VecAggSpec,
    index: u32,
    group_row: usize,
    arg_row: usize,
    ctx: &ExecContext<'_>,
) -> Result<(Vec<u8>, MemoryReservation)> {
    // Fixed values need up to nine bytes, and view values carry a tag and u32 length.
    let bytes = group_columns.iter().fold(
        17usize.saturating_add(columnar_payload_bytes(argument, arg_row)),
        |bytes, column| {
            bytes
                .saturating_add(9)
                .saturating_add(spill_view_value(column.as_ref(), group_row).len())
        },
    );
    if bytes > u32::MAX as usize {
        return Err(Error::Unsupported(
            "DISTINCT aggregate key exceeds the spill row size".into(),
        ));
    }
    let mut memory = ctx.reserve_memory("hash_agg_distinct_key");
    memory.try_grow(bytes)?;
    let mut key = Vec::with_capacity(bytes);
    key.extend_from_slice(&0u32.to_le_bytes());
    for column in group_columns {
        encode_array_value(column.as_ref(), group_row, &mut key)?;
    }
    let group_bytes = (key.len() - 4) as u32;
    key[..4].copy_from_slice(&group_bytes.to_le_bytes());
    key.extend_from_slice(&index.to_le_bytes());
    match argument {
        _ if spec.mixes_types() => {
            let value = argument.value_at(arg_row)?;
            spec.distinct_value(value).encode(&mut key);
        }
        ColumnarValue::Array(array) => encode_array_value(array.as_ref(), arg_row, &mut key)?,
        ColumnarValue::Scalar(value) => value.encode(&mut key),
        ColumnarValue::Dynamic(values) => values[arg_row].encode(&mut key),
    }
    Ok((key, memory))
}
