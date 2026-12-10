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
use crate::exec::batch::ExecBatch;
use crate::exec::spill::manager::SpillManager;
use crate::exec::spill::memory::{MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::run_file::{
    RunFileReader, RunFileWriter, RunWriteOptions, hash_bytes_seeded, spill_gather_row_bytes,
    splitmix64,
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
        let num_partitions = num_partitions.clamp(2, 256).next_power_of_two();
        let total_stage_cap = budget_bytes.min(reservation.limit_bytes() / 4).max(1);
        let part_flush_bytes = (total_stage_cap / num_partitions).clamp(1, 128 * 1024);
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
        let mut offset = 0;
        while offset < n_u32 {
            let mut rows = (n_u32 - offset).min(4096);
            let mut routing = self.reservation.sibling("radix_scatter_indices");
            loop {
                let bytes = self
                    .num_partitions
                    .saturating_mul(size_of::<Vec<u32>>() + 16)
                    .saturating_add((rows as usize).saturating_mul(8));
                match routing.try_grow(bytes) {
                    Ok(_) => break,
                    Err(error) => {
                        if self.flush_largest_partition(stats)? {
                            continue;
                        }
                        if rows == 1 {
                            return Err(error);
                        }
                        rows = rows.div_ceil(2);
                    }
                }
            }
            let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); self.num_partitions];
            for idx in offset..offset + rows {
                let pid = part_ids[idx as usize];
                if pid != u16::MAX {
                    buckets[pid as usize].push(idx);
                }
            }
            for (p, indices) in buckets.into_iter().enumerate() {
                self.gather_partition(batch, p, &indices, stats)?;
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
        while !indices.is_empty() {
            let mut gathered = self.reservation.sibling("radix_scatter_batch");
            let mut len = 0usize;
            let mut bytes = overhead;
            for &idx in indices {
                let width = spill_gather_row_bytes(&batch.batch, idx as usize).saturating_add(8);
                if len > 0 && bytes.saturating_add(width) > self.total_stage_cap {
                    break;
                }
                bytes = bytes.saturating_add(width);
                len += 1;
            }
            loop {
                match gathered.try_grow(bytes) {
                    Ok(_) => break,
                    Err(error) => {
                        if self.flush_largest_partition(stats)? {
                            continue;
                        }
                        if len == 1 {
                            return Err(error);
                        }
                        let keep = len.div_ceil(2);
                        for &idx in &indices[keep..len] {
                            bytes -= spill_gather_row_bytes(&batch.batch, idx as usize)
                                .saturating_add(8);
                        }
                        len = keep;
                    }
                }
            }
            let idx_arr = UInt32Array::from(indices[..len].to_vec());
            let sub = self.normalize_partition_batch(batch.take(&idx_arr)?.compact_views()?)?;
            drop(idx_arr);
            gathered.resize(exec_batch_memory_bytes(&sub))?;
            self.reservation.absorb(&mut gathered);
            self.stage_partition_batch(p, sub, stats)?;
            indices = &indices[len..];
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
        if p >= self.num_partitions {
            return Err(Error::InvalidSchema(format!("unknown radix partition {p}")));
        }
        let batch = self.normalize_partition_batch(batch)?;
        let bytes = exec_batch_memory_bytes(&batch);
        while let Err(error) = self.reservation.try_grow(bytes) {
            if !self.flush_largest_partition(stats)? {
                return Err(error);
            }
        }
        self.stage_partition_batch(p, batch, stats)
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
        batch: ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        let bytes = exec_batch_memory_bytes(&batch);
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
            let w = RunFileWriter::create_budgeted_spill(
                &self.spill,
                self.query_id,
                Arc::clone(&self.schema),
                opts,
                stats,
                self.reservation.sibling("radix_run_index"),
            )?;
            self.partitions[p].writer = Some(w);
        }
        Ok(())
    }

    fn flush_partition(&mut self, p: usize, stats: &AtomicExecutionStats) -> Result<bool> {
        if self.partitions[p].batches.is_empty() {
            return Ok(false);
        }
        self.ensure_writer(p, stats)?;
        let batches = std::mem::take(&mut self.partitions[p].batches);
        let mut held = std::mem::take(&mut self.partitions[p].staged_bytes);
        let writer = self.partitions[p].writer.as_mut().unwrap();
        let mut concat_res = self.reservation.sibling("radix_concat");
        let result = (|| {
            if batches.len() > 1 && concat_res.try_grow(held.saturating_mul(2)).is_ok() {
                let merged = ExecBatch::concat(&self.schema, &batches)?;
                drop(batches);
                self.reservation.shrink(std::mem::take(&mut held));
                concat_res.resize(exec_batch_memory_bytes(&merged))?;
                writer.append_bounded(&merged, None, stats)
            } else {
                for batch in batches {
                    writer.append_bounded(&batch, None, stats)?;
                    let bytes = exec_batch_memory_bytes(&batch);
                    drop(batch);
                    self.reservation.shrink(bytes);
                    held -= bytes;
                }
                Ok(())
            }
        })();
        self.reservation.shrink(held);
        result?;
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

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::memory::MemoryManager;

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
        assert!(
            mem.used_bytes() > 0,
            "sealed readers still own their indexes"
        );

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
}
