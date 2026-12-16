//! Seeded HashDoS-resistant deterministic radix hash partitioner (`PartitionHasher` &
//! `RadixPartitionWriter`), shared by Grace `HashJoin`, partitioned `HashAggregate`, and
//! partitioned `Distinct`.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::run_file::{
    BlockIndexEntry, RunFileReader, RunFileWriter, RunWriteOptions, hash_bytes_seeded,
    spill_gather_row_bytes, spill_schema_bytes, spill_write_row_headroom, splitmix64,
};

/// Deterministic seeded hash function mapping canonical key bytes to a partition in `0..P`.
///
/// Seeded once per execution via `RandomState` to resist deterministic hash-collision attacks,
/// while remaining 100% deterministic between build/probe sides and across recursion depths.
#[derive(Debug, Clone, Copy)]
pub struct PartitionHasher {
    seed: u64,
}

impl PartitionHasher {
    /// Generate a fresh randomized per-execution seed.
    pub fn random() -> Self {
        let seed = RandomState::new().hash_one(0xA5A5_5A5A_1234_5678u64);
        Self { seed }
    }

    #[inline]
    pub const fn from_seed(seed: u64) -> Self {
        Self { seed }
    }

    #[inline]
    pub const fn seed(&self) -> u64 {
        self.seed
    }

    /// Derive an independent deterministic hasher for recursive re-partitioning at `depth`.
    #[inline]
    pub fn next_depth(&self, depth: u32) -> Self {
        Self {
            seed: splitmix64(self.seed ^ (u64::from(depth).wrapping_mul(0x9E37_79B9_7F4A_7C15))),
        }
    }

    /// Map `key_bytes` into `[0, num_partitions)`. `num_partitions` must be a power of 2.
    #[inline]
    pub fn partition_of(&self, key_bytes: &[u8], num_partitions: usize) -> usize {
        debug_assert!(num_partitions.is_power_of_two());
        let h = hash_bytes_seeded(key_bytes, self.seed);
        (h as usize) & (num_partitions - 1)
    }
}

struct PartitionBuf {
    batches: Vec<StagedBatch>,
    staged_bytes: usize,
    write_headroom: usize,
    writer: Option<RunFileWriter>,
}

impl PartitionBuf {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
            write_headroom: 0,
            writer: None,
        }
    }
}

/// Memory-bounded radix partition writer creating `.run` files lazily only for non-empty partitions.
pub struct RadixPartitionWriter {
    schema: SchemaRef,
    has_weights: bool,
    num_partitions: usize,
    query_id: u64,
    spill: Arc<SpillManager>,
    reservation: MemoryReservation,
    write_memory: MemoryReservation,
    /// Scratch already admitted by the caller for the current scatter operation.
    write_memory_floor: usize,
    /// Per-partition staging flush threshold before writing a block to disk.
    part_flush_bytes: usize,
    /// Soft cap on total staged bytes across all partitions inside this writer.
    total_stage_cap: usize,
    flush_on_global_pressure: bool,
    compact_index: bool,
    partitions: Vec<PartitionBuf>,
}

impl RadixPartitionWriter {
    pub fn new(
        schema: SchemaRef,
        has_weights: bool,
        num_partitions: usize,
        query_id: u64,
        spill: Arc<SpillManager>,
        reservation: MemoryReservation,
        budget_bytes: usize,
    ) -> Self {
        let num_partitions = num_partitions.clamp(2, 256).next_power_of_two();
        let total_stage_cap = budget_bytes.min(reservation.limit_bytes() / 4).max(1);
        let part_flush_bytes = (total_stage_cap / num_partitions).clamp(1, 128 * 1024);
        let partitions = (0..num_partitions).map(|_| PartitionBuf::new()).collect();
        let write_memory = reservation.sibling("radix_write_workspace");
        Self {
            schema,
            has_weights,
            num_partitions,
            query_id,
            spill,
            reservation,
            write_memory,
            write_memory_floor: 0,
            part_flush_bytes,
            total_stage_cap,
            flush_on_global_pressure: true,
            compact_index: false,
            partitions,
        }
    }

    /// Coalesce inputs to an already-spilled aggregate stream. The local staging
    /// cap and the hard-limit retry still flush staging when space is needed.
    pub(crate) fn with_coalesced_blocks(mut self) -> Self {
        self.flush_on_global_pressure = false;
        self
    }

    pub(crate) fn with_compact_index(mut self) -> Self {
        self.compact_index = true;
        self
    }

    #[inline]
    pub fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    pub(crate) fn write_batch_by_partitions_with_workspace(
        &mut self,
        batch: &ExecBatch,
        part_ids: &[u16],
        stats: &AtomicExecutionStats,
        mut workspace: MemoryReservation,
    ) -> Result<()> {
        self.write_memory_floor = workspace.reserved();
        self.write_memory.absorb(&mut workspace);
        let result = self.write_batch_by_partitions(batch, part_ids, stats);
        self.write_memory_floor = 0;
        self.trim_write_memory();
        result
    }

    /// Scatter `batch` rows into partitions according to `part_ids` (`part_ids.len() == batch.num_rows()`).
    ///
    /// A row with `part_ids[i] == u16::MAX` is skipped (e.g., filtered-out NULL join keys).
    pub fn write_batch_by_partitions(
        &mut self,
        batch: &ExecBatch,
        part_ids: &[u16],
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        let _phase = crate::exec::spill::workspace::phase_scope("radix_scatter");
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if part_ids.len() != n {
            return Err(Error::InvalidSchema(format!(
                "RadixPartitionWriter part_ids len {} != batch rows {n}",
                part_ids.len()
            )));
        }
        if self.has_weights != batch.weights.is_some() {
            return Err(Error::InvalidSchema(
                "RadixPartitionWriter weights presence mismatch".into(),
            ));
        }

        let n_u32 = u32::try_from(n)
            .map_err(|_| Error::Unsupported("radix input row count exceeds u32::MAX".into()))?;
        if let Some(&pid) = part_ids
            .iter()
            .find(|&&pid| pid != u16::MAX && usize::from(pid) >= self.num_partitions)
        {
            return Err(Error::InvalidSchema(format!(
                "RadixPartitionWriter partition id {pid} >= {}",
                self.num_partitions
            )));
        }
        let max_row_bound = part_ids
            .iter()
            .enumerate()
            .filter(|&(_, &pid)| pid != u16::MAX)
            .map(|(row, _)| spill_gather_row_bytes(&batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or_default();
        let one_row_write = spill_write_row_headroom(batch.num_columns(), max_row_bound)
            .max(spill_schema_bytes(&self.schema));
        let routing_index_margin = self
            .num_partitions
            .saturating_mul(size_of::<BlockIndexEntry>());
        let mut offset = 0;
        while offset < n_u32 {
            let mut rows = (n_u32 - offset).min(4096);
            let mut routing = self.reservation.sibling("radix_scatter_indices");
            while rows > 1 {
                let bytes = self
                    .num_partitions
                    .saturating_mul(size_of::<Vec<u32>>() + 16)
                    .saturating_add((rows as usize).saturating_mul(8));
                let write_reserve = one_row_write
                    .saturating_sub(self.write_memory.reserved())
                    .saturating_add(routing_index_margin);
                if bytes <= self.reservation.available_bytes() / 4
                    && routing
                        .try_grow(bytes.saturating_add(write_reserve))
                        .is_ok()
                {
                    routing.shrink(write_reserve);
                    break;
                }
                if self.flush_largest_partition(stats)? {
                    continue;
                }
                rows = if rows > 2 { rows.div_ceil(2) } else { 1 };
            }
            if rows == 1 {
                let pid = part_ids[offset as usize];
                if pid != u16::MAX {
                    self.gather_partition(batch, pid as usize, &[offset], stats)?;
                }
                offset += 1;
                continue;
            }
            let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); self.num_partitions];
            for idx in offset..offset + rows {
                let pid = part_ids[idx as usize];
                if pid != u16::MAX {
                    buckets[pid as usize].push(idx);
                }
            }
            let bucket_bytes = buckets.iter().fold(
                buckets.capacity().saturating_mul(size_of::<Vec<u32>>()),
                |bytes, indices| {
                    bytes.saturating_add(indices.capacity().saturating_mul(size_of::<u32>()))
                },
            );
            routing.resize(bucket_bytes)?;
            for (p, indices) in buckets.into_iter().enumerate() {
                self.gather_partition(batch, p, &indices, stats)?;
                let bytes = indices.capacity().saturating_mul(size_of::<u32>());
                drop(indices);
                routing.shrink(bytes);
            }
            offset += rows;
        }
        Ok(())
    }

    fn gather_partition(
        &mut self,
        batch: &ExecBatch,
        p: usize,
        mut indices: &[u32],
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        let overhead = batch.num_columns().saturating_add(1).saturating_mul(384);
        let gather_cap = self
            .total_stage_cap
            .min(self.reservation.limit_bytes() / 16)
            .max(self.part_flush_bytes);
        while !indices.is_empty() {
            let mut gathered = self.reservation.sibling("radix_scatter_batch");
            let mut len = 0usize;
            let mut bytes = overhead;
            for &idx in indices {
                let width = spill_gather_row_bytes(&batch.batch, idx as usize).saturating_add(8);
                if len > 0 && bytes.saturating_add(width) > gather_cap {
                    break;
                }
                bytes = bytes.saturating_add(width);
                len += 1;
            }
            let write_headroom = loop {
                let row_bound = indices[..len]
                    .iter()
                    .map(|&row| {
                        spill_gather_row_bytes(&batch.batch, row as usize).saturating_add(8)
                    })
                    .max()
                    .unwrap_or_default();
                let write_headroom = self.write_headroom(p, batch.num_columns(), row_bound);
                let additional = write_headroom.saturating_sub(self.write_memory.reserved());
                // Staging can immediately flush at the spill trigger. Ensure adding
                // a copy still lets the writer encode at least one indivisible row.
                match gathered.try_grow(bytes.saturating_add(additional)) {
                    Ok(_) => break Some((write_headroom, additional)),
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        if self.flush_largest_partition(stats)? {
                            continue;
                        }
                        if len == 1 {
                            let created_writer = self.partitions[p].writer.is_none();
                            self.ensure_writer(p, stats)?;
                            let result = self.partitions[p]
                                .writer
                                .as_mut()
                                .unwrap()
                                .append_borrowed_row(
                                    batch,
                                    indices[0] as usize,
                                    stats,
                                    &mut self.write_memory,
                                );
                            if result.is_err() && created_writer {
                                self.partitions[p].writer = None;
                            }
                            self.trim_write_memory();
                            result?;
                            break None;
                        }
                        let keep = len.div_ceil(2);
                        for &idx in &indices[keep..len] {
                            bytes -= spill_gather_row_bytes(&batch.batch, idx as usize)
                                .saturating_add(8);
                        }
                        len = keep;
                    }
                    Err(error) => return Err(error),
                }
            };
            if let Some((write_headroom, additional)) = write_headroom {
                let idx_arr = UInt32Array::from(indices[..len].to_vec());
                let sub = self.normalize_partition_batch(batch.take_detached(&idx_arr)?)?;
                drop(idx_arr);
                gathered.resize(exec_batch_memory_bytes(&sub).saturating_add(additional))?;
                self.write_memory
                    .absorb(&mut gathered.split_off(additional));
                let staged = StagedBatch::from_parts(sub, gathered);
                self.stage_partition_batch(p, staged, write_headroom, stats)?;
            }
            indices = &indices[len..];
        }
        Ok(())
    }

    /// Append a pre-sliced batch directly to partition `p`, using transactional [`StagedBatch`]
    /// staging so incoming `Charged` batches transfer zero-copy without double-counting and
    /// shared/pinned/foreign-manager inputs admit independent copies cleanly (F-012).
    pub fn push_partition_batch(
        &mut self,
        p: usize,
        batch: ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        if p >= self.num_partitions {
            return Err(Error::InvalidSchema(format!("unknown radix partition {p}")));
        }
        let mut batch = self.normalize_partition_batch(batch)?;
        let row_bound = (0..batch.num_rows())
            .map(|row| spill_gather_row_bytes(&batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or_default();
        let write_headroom = self.write_headroom(p, batch.num_columns(), row_bound);

        // First stage `batch` (preserving original on refusal while flushing largest partitions).
        let staged = loop {
            match StagedBatch::prepare(batch, &self.reservation, self.total_staged_bytes(), None)? {
                PrepareStage::Ready { staged, .. } => break staged,
                PrepareStage::NeedCapacity {
                    batch: returned,
                    needed,
                } => {
                    batch = returned;
                    if !self.flush_largest_partition(stats)? {
                        return Err(Error::MemoryLimitExceeded {
                            requested: self
                                .reservation
                                .manager()
                                .used_bytes()
                                .saturating_add(needed),
                            limit: self.reservation.limit_bytes(),
                        });
                    }
                }
            }
        };

        // Ensure writer headroom is admitted while `staged` stays fully covered.
        loop {
            let additional = write_headroom.saturating_sub(self.write_memory.reserved());
            if additional == 0 {
                break;
            }
            match self.write_memory.try_grow(additional) {
                Ok(_) => break,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    if !self.flush_largest_partition(stats)? {
                        // Drop `staged` automatically on error return (releasing its charge).
                        return Err(Error::MemoryLimitExceeded {
                            requested: self
                                .reservation
                                .manager()
                                .used_bytes()
                                .saturating_add(additional),
                            limit: self.reservation.limit_bytes(),
                        });
                    }
                }
                Err(err) => return Err(err),
            }
        }
        self.stage_partition_batch(p, staged, write_headroom, stats)
    }

    fn total_staged_bytes(&self) -> usize {
        self.partitions
            .iter()
            .fold(0usize, |acc, part| acc.saturating_add(part.staged_bytes))
    }

    fn normalize_partition_batch(&self, mut batch: ExecBatch) -> Result<ExecBatch> {
        // A projected input can have stricter nullability than the partition schema.
        // Apply the target schema consistently before staging or concatenating it.
        if batch.batch.schema_ref() != &self.schema {
            let (_, columns, rows) = batch.batch.into_parts();
            batch.batch = RecordBatch::try_new_with_options(
                Arc::clone(&self.schema),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
        }
        Ok(batch)
    }

    fn stage_partition_batch(
        &mut self,
        p: usize,
        staged: StagedBatch,
        write_headroom: usize,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        let bytes = staged.reserved_bytes();
        let part = &mut self.partitions[p];
        part.batches.push(staged);
        part.staged_bytes = part.staged_bytes.saturating_add(bytes);
        part.write_headroom = part.write_headroom.max(write_headroom);

        if part.staged_bytes >= self.part_flush_bytes {
            self.flush_partition(p, stats)?;
        }
        while self.total_staged_bytes() >= self.total_stage_cap
            || (self.flush_on_global_pressure
                && (self.reservation.should_spill()
                    || self.reservation.available_bytes() < self.reservation.limit_bytes() / 4))
        {
            if !self.flush_largest_partition(stats)? {
                break;
            }
        }
        Ok(())
    }

    fn ensure_writer(&mut self, p: usize, stats: &AtomicExecutionStats) -> Result<()> {
        if self.partitions[p].writer.is_none() {
            let opts = RunWriteOptions::unsorted(self.has_weights);
            let mut w = RunFileWriter::create_budgeted_spill_with_workspace(
                &self.spill,
                self.query_id,
                Arc::clone(&self.schema),
                opts,
                stats,
                self.reservation.sibling("radix_run_index"),
                &mut self.write_memory,
            )?;
            if self.compact_index {
                w.use_compact_index();
            }
            self.partitions[p].writer = Some(w);
        }
        Ok(())
    }

    fn write_headroom(&self, p: usize, columns: usize, row_bound: usize) -> usize {
        let write = spill_write_row_headroom(columns, row_bound);
        if self.partitions[p].writer.is_none() {
            write.max(spill_schema_bytes(&self.schema))
        } else {
            write
        }
    }

    fn flush_partition(&mut self, p: usize, stats: &AtomicExecutionStats) -> Result<bool> {
        if self.partitions[p].batches.is_empty() {
            return Ok(false);
        }
        self.ensure_writer(p, stats)?;
        let write_headroom = self.write_memory.reserved();
        let staged_batches = std::mem::take(&mut self.partitions[p].batches);
        let held = std::mem::take(&mut self.partitions[p].staged_bytes);
        self.partitions[p].write_headroom = 0;
        let writer = self.partitions[p].writer.as_mut().unwrap();
        let mut concat_res = self.reservation.sibling("radix_concat");
        let result: Result<()> = (|| {
            if staged_batches.len() > 1 && concat_res.try_grow(held.saturating_mul(2)).is_ok() {
                let raw: Vec<ExecBatch> =
                    staged_batches.iter().map(|s| s.batch().clone()).collect();
                let merged = ExecBatch::concat(&self.schema, &raw)?;
                drop(raw);
                // Dropping `staged_batches` frees both input payloads and their exact charges.
                drop(staged_batches);
                concat_res.resize(exec_batch_memory_bytes(&merged))?;
                writer.append_bounded_with_workspace(&merged, stats, &mut self.write_memory)?;
                drop(merged);
                let bytes = concat_res.reserved();
                retire_write_input(
                    &mut concat_res,
                    &mut self.write_memory,
                    write_headroom,
                    bytes,
                );
                Ok(())
            } else {
                for staged in staged_batches {
                    writer.append_bounded_with_workspace(
                        staged.batch(),
                        stats,
                        &mut self.write_memory,
                    )?;
                    // Absorb into a local temp reservation and retire/restore write headroom
                    // cleanly AFTER dropping the payload.
                    let mut batch_res = self.reservation.sibling("radix_retire");
                    let (payload, bytes) = staged.absorb_into(&mut batch_res);
                    drop(payload);
                    retire_write_input(
                        &mut batch_res,
                        &mut self.write_memory,
                        write_headroom,
                        bytes,
                    );
                }
                Ok(())
            }
        })();
        self.trim_write_memory();
        result?;
        Ok(true)
    }

    fn trim_write_memory(&mut self) {
        let needed = self
            .partitions
            .iter()
            .map(|partition| partition.write_headroom)
            .max()
            .unwrap_or_default()
            .max(self.write_memory_floor);
        self.write_memory
            .shrink(self.write_memory.reserved().saturating_sub(needed));
    }

    fn flush_largest_partition(&mut self, stats: &AtomicExecutionStats) -> Result<bool> {
        let _phase = crate::exec::spill::workspace::phase_scope("radix_flush");
        let largest = self
            .partitions
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.batches.is_empty())
            .max_by_key(|(_, p)| p.staged_bytes)
            .map(|(idx, _)| idx);
        match largest {
            Some(idx) => self.flush_partition(idx, stats),
            None => Ok(false),
        }
    }

    /// Flush all currently staged partition batches without sealing the underlying writers.
    pub(crate) fn flush_all_staged(&mut self, stats: &AtomicExecutionStats) -> Result<bool> {
        let mut flushed = false;
        while self.flush_largest_partition(stats)? {
            flushed = true;
        }
        Ok(flushed)
    }

    /// Flush all non-empty partitions, finalize their `.run` files, release staging memory,
    /// and return `P` optional partition readers (`None` for empty partitions).
    pub fn finish(self, stats: &AtomicExecutionStats) -> Result<Vec<Option<Arc<RunFileReader>>>> {
        self.finish_readers(stats, |writer| writer.finish(Some(stats)))
    }

    fn finish_readers<R>(
        mut self,
        stats: &AtomicExecutionStats,
        mut seal: impl FnMut(RunFileWriter) -> Result<R>,
    ) -> Result<Vec<Option<R>>> {
        for p in 0..self.num_partitions {
            self.flush_partition(p, stats)?;
        }
        self.reservation.release_all();
        let mut out = Vec::with_capacity(self.num_partitions);
        for part in self.partitions {
            match part.writer {
                Some(w) => {
                    let rows = w.row_count();
                    let reader = seal(w)?;
                    if rows > 0 {
                        out.push(Some(reader));
                    } else {
                        out.push(None);
                    }
                }
                None => out.push(None),
            }
        }
        Ok(out)
    }
}

fn retire_write_input(
    input: &mut MemoryReservation,
    workspace: &mut MemoryReservation,
    target: usize,
    bytes: usize,
) {
    let refill = bytes.min(target.saturating_sub(workspace.reserved()));
    workspace.absorb(&mut input.split_off(refill));
    input.shrink(bytes - refill);
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::memory::{MemoryManager, QueryMemoryAccount};

    #[test]
    fn radix_writes_borrowed_rows_when_gather_does_not_fit() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Utf8View,
            false,
        )]));
        let values = ["a".repeat(1024), "b".repeat(1024), "c".repeat(1024)];
        let batch = ExecBatch::with_weights(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringViewArray::from(
                    values.iter().map(String::as_str).collect::<Vec<_>>(),
                ))],
            )
            .unwrap(),
            Int64Array::from(vec![-3, 5, 7]),
        )
        .unwrap();
        let mut input_memory = memory.reserve("test_input", None);
        input_memory
            .try_grow(exec_batch_memory_bytes(&batch))
            .unwrap();
        let mut competing = memory.reserve("test_competing", None);
        competing.try_grow(memory.available_bytes() - 1700).unwrap();
        let mut gather = memory.reserve("test_gather", None);
        let one_row_gather = 2 * 384 + spill_gather_row_bytes(&batch.batch, 0) + 8;
        assert!(matches!(
            gather.try_grow(one_row_gather),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        let mut writer = RadixPartitionWriter::new(
            schema,
            true,
            2,
            1,
            Arc::clone(&spill),
            memory.reserve("test_partition", None),
            16 * 1024,
        );
        writer
            .write_batch_by_partitions(&batch, &[0, u16::MAX, 0], &stats)
            .unwrap();
        drop(batch);
        drop(input_memory);
        drop(competing);
        let readers = writer.finish(&stats).unwrap();
        assert!(readers[1].is_none());
        let reader = readers[0].as_ref().unwrap();
        assert_eq!(reader.block_count(), 2);
        for (index, (row, weight)) in [(0, -3), (2, 7)].into_iter().enumerate() {
            let batch = reader
                .read_batch_retained(index, memory.reserve("test_read", None))
                .unwrap();
            let column = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(column.value(0), values[row]);
            assert_eq!(batch.weights_slice(), Some([weight].as_slice()));
        }
        drop(readers);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn coalesced_radix_keeps_small_batches_together_under_global_pressure() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let mut competing = memory.reserve("test_competing", None);
        competing
            .try_grow(memory.spill_trigger_bytes() + 1)
            .unwrap();
        let mut writer = RadixPartitionWriter::new(
            Arc::clone(&schema),
            false,
            2,
            1,
            Arc::clone(&spill),
            memory.reserve("test_partition", None),
            16 * 1024,
        )
        .with_coalesced_blocks();
        for value in 0i64..4 {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value]))],
            )
            .unwrap();
            writer
                .push_partition_batch(0, ExecBatch::new(batch), &stats)
                .unwrap();
        }
        assert_eq!(spill.active_file_count(), 0);
        let readers = writer.finish(&stats).unwrap();
        let reader = readers[0].as_ref().unwrap();
        assert_eq!(reader.block_count(), 1);
        let (batch, _) = reader.read_block(0).unwrap();
        let values = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values().as_ref(), &[0, 1, 2, 3]);
        assert!(readers[1].is_none());
        drop(readers);
        drop(competing);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn radix_flush_uses_workspace_held_before_competing_admission() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let batch = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![7]))],
            )
            .unwrap(),
        );
        let mut writer = RadixPartitionWriter::new(
            schema,
            false,
            2,
            1,
            Arc::clone(&spill),
            memory.reserve("test_partition", None),
            16 * 1024,
        );
        writer
            .write_batch_by_partitions(&batch, &[0], &stats)
            .unwrap();
        assert_eq!(writer.partitions[0].batches.len(), 1);
        let mut competing = memory.reserve("test_competing", None);
        competing.try_grow(memory.available_bytes()).unwrap();
        let readers = writer.finish(&stats).unwrap();
        drop(competing);
        let reader = readers[0].as_ref().unwrap();
        let result = reader
            .read_batch_retained(0, memory.reserve("test_read", None))
            .unwrap();
        assert_eq!(result.batch.column(0), batch.batch.column(0));
        drop(result);
        drop(readers);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn radix_flush_combines_inputs_with_stricter_nullability() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let nullable = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            true,
        )]));
        let required = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let mut writer = RadixPartitionWriter::new(
            Arc::clone(&nullable),
            false,
            2,
            1,
            Arc::clone(&spill),
            memory.reserve("test_partition", None),
            16 * 1024,
        );
        for value in [7, 9] {
            let batch = ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&required),
                    vec![Arc::new(Int64Array::from(vec![value]))],
                )
                .unwrap(),
            );
            writer
                .write_batch_by_partitions(&batch, &[0], &stats)
                .unwrap();
        }
        let readers = writer.finish(&stats).unwrap();
        let run = readers[0].as_ref().unwrap();
        assert_eq!(run.block_count(), 1);
        let (batch, _) = run.read_block(0).unwrap();
        assert_eq!(batch.schema(), nullable);
        assert_eq!(
            batch.batch.column(0).as_ref(),
            &Int64Array::from(vec![7, 9])
        );
        drop(readers);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn invalid_radix_schema_releases_gather_charge() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = |nullable| {
            Arc::new(Schema::new(vec![Field::new(
                "k",
                ArrowDataType::Int64,
                nullable,
            )]))
        };
        let batch = ExecBatch::new(
            RecordBatch::try_new(schema(true), vec![Arc::new(Int64Array::from(vec![None]))])
                .unwrap(),
        );
        let mut writer = RadixPartitionWriter::new(
            schema(false),
            false,
            2,
            1,
            Arc::clone(&spill),
            memory.reserve("test_partition", None),
            16 * 1024,
        );
        assert!(
            writer
                .write_batch_by_partitions(&batch, &[0], &stats)
                .is_err()
        );
        assert!(writer.push_partition_batch(0, batch, &stats).is_err());
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn radix_partition_writer_scatters_lazily_and_stays_under_budget() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(256 * 1024, 0.75));
        let account = Arc::new(QueryMemoryAccount::new());
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let hasher = PartitionHasher::from_seed(42);
        let mut pw = RadixPartitionWriter::new(
            Arc::clone(&schema),
            false,
            16,
            1,
            Arc::clone(&mgr),
            mem.reserve("part", Some(Arc::clone(&account))),
            128 * 1024,
        );

        let n = 4096usize;
        let ids: Vec<i64> = (0..n as i64).collect();
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
            .unwrap();
        let mut expected = [(); 16].map(|_| Vec::new());
        let part_ids: Vec<u16> = (0..n as i64)
            .map(|row| {
                let part = hasher.partition_of(&row.to_le_bytes(), 16);
                if part == 3 || row % 17 == 0 {
                    return u16::MAX;
                }
                expected[part].push(row);
                part as u16
            })
            .collect();
        pw.write_batch_by_partitions(&ExecBatch::new(rb), &part_ids, &stats)
            .unwrap();
        let parts = pw.finish(&stats).unwrap();
        assert_eq!(parts.len(), 16);
        assert!(
            mem.used_bytes() > 0,
            "sealed readers still own their indexes"
        );
        assert_eq!(mgr.active_file_count(), 15);
        assert_eq!(stats.snapshot().spill_files_created, 15);

        for (partition, (reader, expected)) in parts.into_iter().zip(expected).enumerate() {
            let Some(r) = reader else {
                assert!(expected.is_empty(), "missing partition {partition}");
                continue;
            };
            assert!(
                !expected.is_empty(),
                "spilled an empty partition {partition}"
            );
            let mut seen = Vec::new();
            for b in 0..r.block_count() {
                let (eb, _) = r.read_block(b).unwrap();
                let col = eb
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                seen.extend(col.values().iter().copied());
            }
            assert_eq!(seen, expected, "partition {partition}");
        }
        assert_eq!(mgr.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(account.used_bytes(), 0);
        assert!(mem.peak_bytes() > 0 && mem.peak_bytes() <= mem.limit_bytes());
        assert_eq!(account.peak_bytes(), mem.peak_bytes());
    }

    #[test]
    fn radix_global_pressure_flushes_the_largest_staged_partition_first() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(128 * 1024, 0.5));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let batch = |rows| {
            ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![0; rows]))],
                )
                .unwrap(),
            )
        };
        let mut writer = RadixPartitionWriter::new(
            Arc::clone(&schema),
            false,
            4,
            1,
            Arc::clone(&mgr),
            mem.reserve("radix", None),
            mem.limit_bytes(),
        );
        writer.push_partition_batch(0, batch(32), &stats).unwrap();
        writer.push_partition_batch(3, batch(512), &stats).unwrap();
        assert_eq!(mgr.active_file_count(), 0);
        assert!(writer.partitions[3].staged_bytes > writer.partitions[0].staged_bytes);

        let mut competitor = mem.reserve("competing query", None);
        competitor
            .try_grow(mem.spill_trigger_bytes() - mem.used_bytes())
            .unwrap();
        assert!(!mem.should_spill());
        writer.push_partition_batch(1, batch(16), &stats).unwrap();

        assert!(mem.peak_bytes() > mem.spill_trigger_bytes());
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        assert_eq!(mgr.active_file_count(), 1);
        assert!(writer.partitions[3].writer.is_some());
        assert_eq!(writer.partitions[3].staged_bytes, 0);
        for part in [0, 1] {
            assert!(writer.partitions[part].writer.is_none());
            assert!(writer.partitions[part].staged_bytes > 0);
        }

        drop(competitor);
        let readers = writer.finish(&stats).unwrap();
        assert_eq!(readers[0].as_ref().unwrap().row_count(), 32);
        assert_eq!(readers[1].as_ref().unwrap().row_count(), 16);
        assert!(readers[2].is_none());
        assert_eq!(readers[3].as_ref().unwrap().row_count(), 512);
        drop(readers);
        assert_eq!(mgr.active_file_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn radix_leaves_no_spill_file_when_gather_cannot_be_admitted() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(4096, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let batch = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap(),
        );
        let mut competing = mem.reserve("test_competing", None);
        competing.try_grow(4050).unwrap();
        let mut writer = RadixPartitionWriter::new(
            schema,
            false,
            2,
            1,
            Arc::clone(&spill),
            mem.reserve("test_partition", None),
            1024,
        );
        assert!(matches!(
            writer.write_batch_by_partitions(&batch, &[0], &stats),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(mem.used_bytes(), 4050);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn radix_routing_drops_to_single_row_instead_of_starving_write_headroom() {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Utf8View,
            false,
        )]));
        let num_parts = 16usize;
        let values: Vec<String> = (0..num_parts)
            .map(|i| format!("r{i:02}_{}", "X".repeat(1_500)))
            .collect();
        let batch = ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringViewArray::from(
                    values.iter().map(String::as_str).collect::<Vec<_>>(),
                ))],
            )
            .unwrap(),
        );
        let part_ids: Vec<u16> = (0..num_parts as u16).collect();
        let max_row_bound = spill_gather_row_bytes(&batch.batch, 0).saturating_add(8);
        let one_row_write = spill_write_row_headroom(1, max_row_bound);
        let all_index_entries = num_parts * size_of::<BlockIndexEntry>();

        // Leave enough room for single-row writes plus all 16 permanent BlockIndexEntry
        // charges, but NOT enough if `radix_scatter_indices` retains its bucket header vec.
        let mut competing = mem.reserve("test_competing", None);
        let leave = one_row_write + all_index_entries + 64;
        competing
            .try_grow(mem.available_bytes().saturating_sub(leave))
            .unwrap();

        let mut writer = RadixPartitionWriter::new(
            Arc::clone(&schema),
            false,
            num_parts,
            1,
            Arc::clone(&spill),
            mem.reserve("test_partition", None),
            16 * 1024,
        );
        writer
            .write_batch_by_partitions(&batch, &part_ids, &stats)
            .unwrap();
        drop(competing);
        let readers = writer.finish(&stats).unwrap();
        assert_eq!(readers.len(), num_parts);
        for (p, reader) in readers.iter().enumerate() {
            let reader = reader.as_ref().expect("every partition received one row");
            assert_eq!(reader.row_count(), 1);
            let (decoded, _) = reader.read_block(0).unwrap();
            let col = decoded
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(col.value(0), values[p]);
        }
        drop(readers);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }
}
