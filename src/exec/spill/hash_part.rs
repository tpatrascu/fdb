//! Seeded HashDoS-resistant deterministic radix hash partitioner (`PartitionHasher` &
//! `RadixPartitionWriter`), shared by Grace `HashJoin`, partitioned `HashAggregate`, and
//! partitioned `Distinct`.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use arrow_array::UInt32Array;
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::ExecBatch;
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{MemoryPressure, MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::run_file::{
    RunFileReader, RunFileWriter, RunWriteOptions, hash_bytes_seeded, splitmix64,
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
    batches: Vec<ExecBatch>,
    staged_bytes: usize,
    writer: Option<RunFileWriter>,
}

impl PartitionBuf {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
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
    /// Per-partition staging flush threshold before writing a block to disk.
    part_flush_bytes: usize,
    /// Soft cap on total staged bytes across all partitions inside this writer.
    total_stage_cap: usize,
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
        let num_partitions = num_partitions.max(2).next_power_of_two().min(256);
        let total_stage_cap = budget_bytes.max(64 * 1024);
        let part_flush_bytes =
            (total_stage_cap / num_partitions.saturating_mul(2)).clamp(8 * 1024, 128 * 1024);
        let partitions = (0..num_partitions).map(|_| PartitionBuf::new()).collect();
        Self {
            schema,
            has_weights,
            num_partitions,
            query_id,
            spill,
            reservation,
            part_flush_bytes,
            total_stage_cap,
            partitions,
        }
    }

    #[inline]
    pub fn num_partitions(&self) -> usize {
        self.num_partitions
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

        let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); self.num_partitions];
        for (i, &pid) in part_ids.iter().enumerate() {
            if pid == u16::MAX {
                continue;
            }
            let p = pid as usize;
            if p >= self.num_partitions {
                return Err(Error::InvalidSchema(format!(
                    "RadixPartitionWriter partition id {p} >= {}",
                    self.num_partitions
                )));
            }
            buckets[p].push(i as u32);
        }

        for (p, indices) in buckets.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let sub = if indices.len() == n {
                batch.clone().compact_sparse_views()?
            } else {
                let idx_arr = UInt32Array::from(indices);
                batch.take(&idx_arr)?.compact_sparse_views()?
            };
            self.push_partition_batch(p, sub, stats)?;
        }
        Ok(())
    }

    /// Append a pre-sliced batch directly to partition `p`.
    pub fn push_partition_batch(
        &mut self,
        p: usize,
        batch: ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let bytes = exec_batch_memory_bytes(&batch);

        // If adding `bytes` would cross our staging cap or global memory limit, flush largest
        // staged partitions first so we never OOM on staging buffers.
        loop {
            match self.reservation.try_grow(bytes) {
                Ok(MemoryPressure::Ok) => break,
                Ok(MemoryPressure::ShouldSpill) => {
                    // Accepted under hard limit; flush largest staged partition afterwards if needed.
                    break;
                }
                Err(_) => {
                    if !self.flush_largest_partition(stats)? {
                        // Nothing staged to free; write this single batch directly to disk.
                        self.write_direct_to_partition(p, &batch, stats)?;
                        return Ok(());
                    }
                }
            }
        }

        let part = &mut self.partitions[p];
        part.batches.push(batch);
        part.staged_bytes = part.staged_bytes.saturating_add(bytes);

        if part.staged_bytes >= self.part_flush_bytes {
            self.flush_partition(p, stats)?;
        }
        while self.reservation.reserved() >= self.total_stage_cap || self.reservation.should_spill()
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
            let w = RunFileWriter::create_spill(
                &self.spill,
                self.query_id,
                Arc::clone(&self.schema),
                opts,
                stats,
            )?;
            self.partitions[p].writer = Some(w);
        }
        Ok(())
    }

    fn write_direct_to_partition(
        &mut self,
        p: usize,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        self.ensure_writer(p, stats)?;
        self.partitions[p]
            .writer
            .as_mut()
            .unwrap()
            .append_block(batch, None, Some(stats))
    }

    fn flush_partition(&mut self, p: usize, stats: &AtomicExecutionStats) -> Result<bool> {
        if self.partitions[p].batches.is_empty() {
            return Ok(false);
        }
        self.ensure_writer(p, stats)?;
        let batches = std::mem::take(&mut self.partitions[p].batches);
        let freed = std::mem::take(&mut self.partitions[p].staged_bytes);
        let writer = self.partitions[p].writer.as_mut().unwrap();
        // Coalesce small staged chunks of this partition into one clean block when > 1 batch.
        if batches.len() == 1 {
            writer.append_block(&batches[0], None, Some(stats))?;
        } else {
            let merged = concat_partition_batches(&self.schema, &batches)?;
            writer.append_block(&merged, None, Some(stats))?;
        }
        drop(batches);
        self.reservation.shrink(freed);
        Ok(true)
    }

    fn flush_largest_partition(&mut self, stats: &AtomicExecutionStats) -> Result<bool> {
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

    /// Flush all non-empty partitions, finalize their `.run` files, release staging memory,
    /// and return `P` optional partition readers (`None` for empty partitions).
    pub fn finish(
        mut self,
        stats: &AtomicExecutionStats,
    ) -> Result<Vec<Option<Arc<RunFileReader>>>> {
        for p in 0..self.num_partitions {
            self.flush_partition(p, stats)?;
        }
        self.reservation.release_all();
        let mut out = Vec::with_capacity(self.num_partitions);
        for part in self.partitions {
            match part.writer {
                Some(w) => {
                    let reader = w.finish(Some(stats))?;
                    if reader.row_count() > 0 {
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

fn concat_partition_batches(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<ExecBatch> {
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    let rbs: Vec<&arrow_array::RecordBatch> = batches.iter().map(|b| &b.batch).collect();
    let rb = if schema.fields().is_empty() {
        let total: usize = batches.iter().map(ExecBatch::num_rows).sum();
        crate::exec::batch::zero_col_record_batch(Arc::clone(schema), total)?
    } else {
        arrow_select::concat::concat_batches(schema, rbs)?
    };
    if batches[0].weights.is_some() {
        let total: usize = batches.iter().map(ExecBatch::num_rows).sum();
        let mut ws = Vec::with_capacity(total);
        for b in batches {
            ws.extend_from_slice(b.weights_slice().ok_or_else(|| {
                Error::InvalidSchema(
                    "mixed weighted/unweighted batches in RadixPartitionWriter".into(),
                )
            })?);
        }
        ExecBatch::with_weights(rb, arrow_array::Int64Array::from(ws))
    } else {
        Ok(ExecBatch::new(rb))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::memory::MemoryManager;

    #[test]
    fn radix_partition_writer_scatters_lazily_and_stays_under_budget() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(256 * 1024, 0.75));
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
            mem.reserve("part", None),
            128 * 1024,
        );

        let n = 4096usize;
        let ids: Vec<i64> = (0..n as i64).collect();
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
            .unwrap();
        let part_ids: Vec<u16> = (0..n)
            .map(|i| hasher.partition_of(&(i as i64).to_le_bytes(), 16) as u16)
            .collect();
        pw.write_batch_by_partitions(&ExecBatch::new(rb), &part_ids, &stats)
            .unwrap();
        let parts = pw.finish(&stats).unwrap();
        assert_eq!(parts.len(), 16);
        assert_eq!(mem.used_bytes(), 0);

        let mut seen = Vec::new();
        for r in parts.into_iter().flatten() {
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
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..n as i64).collect::<Vec<_>>());
        assert_eq!(mgr.active_file_count(), 0);
    }
}
