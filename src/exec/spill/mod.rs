//! Unified out-of-core execution subsystem: lock-free [`MemoryManager`], ephemeral
//! [`SpillManager`], shared Format v1 `.run`/`.spine` files, streaming k-way [`MergeCursor`],
//! and seeded [`RadixPartitionWriter`].

pub mod hash_part;
pub mod manager;
pub mod memory;
pub mod merge;
pub mod run_file;

pub use hash_part::{PartitionHasher, RadixPartitionWriter};
pub use manager::{SpillFile, SpillManager, sweep_orphan_spill_files};
pub use memory::{
    MemoryManager, MemoryPressure, MemoryReservation, QueryMemoryAccount, exec_batch_memory_bytes,
    record_batch_memory_bytes,
};
pub use merge::{MergeCursor, MergeMode, MergeRunSource, reduce_sorted_runs};
pub use run_file::{
    BlockIndexEntry, BlockedBloomFilter, RUN_FLAG_HAS_BLOOM, RUN_FLAG_HAS_WEIGHTS, RUN_FLAG_SORTED,
    RUN_FOOTER_LEN, RUN_HEADER_LEN, RUN_MAGIC, RUN_VERSION, RunFileReader, RunFileWriter,
    RunWriteOptions, SortKeyDir,
};

/// Choose a power-of-2 radix partition count scaled cleanly to `budget_bytes`.
#[inline]
pub fn choose_partition_count(budget_bytes: usize) -> usize {
    if budget_bytes >= 8 * 1024 * 1024 {
        64
    } else if budget_bytes >= 2 * 1024 * 1024 {
        32
    } else if budget_bytes >= 512 * 1024 {
        16
    } else {
        8
    }
}

/// Choose a safe k-way merge fan-in that keeps `fanin * est_block_bytes` within `budget_bytes`.
#[inline]
pub fn choose_merge_fanin(budget_bytes: usize, est_block_bytes: usize) -> usize {
    let blk = est_block_bytes.max(16 * 1024);
    (budget_bytes / blk).clamp(2, 64)
}
