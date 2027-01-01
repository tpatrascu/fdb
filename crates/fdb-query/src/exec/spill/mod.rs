//! Unified out-of-core execution subsystem: lock-free [`MemoryManager`], ephemeral
//! [`SpillManager`], shared Format v1 `.run`/`.spine` files, streaming k-way [`MergeCursor`],
//! and seeded [`RadixPartitionWriter`].

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{Error, Result};
use crate::exec::{
    AtomicExecutionStats, DEFAULT_TARGET_BATCH_BYTES, DEFAULT_TARGET_BATCH_SIZE,
    MIN_TARGET_BATCH_BYTES,
};

mod accounting;
mod closer;
pub mod hash_part;
pub mod manager;
pub mod memory;
pub mod merge;
pub mod run_file;
pub(crate) mod run_index;
pub mod spine;
pub mod workspace;

pub use accounting::SpillAccounting;
pub use hash_part::{PartitionHasher, RadixPartitionWriter};
pub use manager::{SpillFile, SpillManager, sweep_orphan_spill_files};
#[doc(hidden)]
pub use memory::ViewMemoryBudget;
pub use memory::{
    MemoryManager, MemoryPressure, MemoryReservation, OwnedEncodedKeys, QueryMemoryAccount,
    ReservationKind, ViewPoolStats, exec_batch_memory_bytes, record_batch_memory_bytes,
};
pub(crate) use memory::{
    added_batch_memory_bytes, logical_exec_batch_bytes, logical_record_batch_bytes,
};
pub use merge::{
    MergeCursor, MergeMode, MergeRunSource, PredecessorHit, ReverseMergeCursor, reduce_sorted_runs,
};
pub use run_file::{
    BlockIndexEntry, BlockedBloomFilter, BloomKeyExtractor, DEFAULT_MAX_OPEN_RUN_FDS,
    JOIN_NULL_SENTINEL, RUN_FLAG_HAS_BLOOM, RUN_FLAG_HAS_DESCRIPTOR_CRC, RUN_FLAG_HAS_WEIGHTS,
    RUN_FLAG_SORTED, RUN_FOOTER_LEN, RUN_HEADER_LEN, RUN_MAGIC, RUN_VERSION, RunFdPool,
    RunFdPoolStats, RunFileReader, RunFileWriter, RunWriteOptions, SortKeyDir,
};
pub use spine::{
    ColumnarSpine, IntoSpineRunList, LEVEL_FANOUT, MemSpineRun, PreparedSpineUpdate,
    RetiredSpineResources, SpineBacking, SpineKeySpec, SpinePositiveRangeIter, SpineRun,
    SpineRunList, SpineRuns, SpineScanIter, SpineSnapshot, SpineStats,
};
#[doc(hidden)]
pub use spine::{CommitMergeBudget, SpineCapture};
pub(crate) use spine::{SpinePrefixCursor, SpineRunStager, SpineWeightProbe};
pub use workspace::{ADMISSION_TRACE_CAPACITY, AdmissionEvent, AdmissionOutcome, RefusalCause};

/// Shared bounded-execution context threaded across spillable storage, pipeline operators,
/// and DBSP operators.
///
/// Carries the shared [`MemoryManager`], [`SpillManager`], optional execution telemetry stats,
/// the caller's cooperative cancellation flag, and the configured batch row and byte targets.
#[derive(Clone, Copy)]
pub struct OpContext<'a> {
    pub memory: &'a Arc<MemoryManager>,
    pub spill: &'a Arc<SpillManager>,
    pub stats: Option<&'a AtomicExecutionStats>,
    pub cancelled: &'a AtomicBool,
    pub target_batch_size: usize,
    pub target_batch_bytes: usize,
    pub query_id: u64,
}

impl<'a> OpContext<'a> {
    /// Construct a validated [`OpContext`], rejecting `target_batch_bytes < MIN_TARGET_BATCH_BYTES`.
    pub fn new(
        memory: &'a Arc<MemoryManager>,
        spill: &'a Arc<SpillManager>,
        stats: Option<&'a AtomicExecutionStats>,
        cancelled: &'a AtomicBool,
        target_batch_size: usize,
        target_batch_bytes: usize,
        query_id: u64,
    ) -> Result<Self> {
        if target_batch_size == 0 {
            return Err(Error::InvalidConfig("target_batch_size must be > 0".into()));
        }
        if target_batch_bytes < MIN_TARGET_BATCH_BYTES {
            return Err(Error::InvalidConfig(format!(
                "target_batch_bytes must be >= {MIN_TARGET_BATCH_BYTES}, got {target_batch_bytes}"
            )));
        }
        Ok(Self {
            memory,
            spill,
            stats,
            cancelled,
            target_batch_size,
            target_batch_bytes,
            query_id,
        })
    }

    /// Construct from already-validated or internal engine settings, clamping row/byte targets
    /// to safe minimums (`>= 1` row, `>= MIN_TARGET_BATCH_BYTES` bytes).
    #[inline]
    pub(crate) fn from_engine(
        memory: &'a Arc<MemoryManager>,
        spill: &'a Arc<SpillManager>,
        stats: Option<&'a AtomicExecutionStats>,
        cancelled: &'a AtomicBool,
        target_batch_size: usize,
        target_batch_bytes: usize,
        query_id: u64,
    ) -> Self {
        Self {
            memory,
            spill,
            stats,
            cancelled,
            target_batch_size: target_batch_size.max(1),
            target_batch_bytes: target_batch_bytes.max(MIN_TARGET_BATCH_BYTES),
            query_id,
        }
    }

    /// Construct an [`OpContext`] with default 4,096-row / 4 MiB batch targets.
    #[inline]
    pub fn with_defaults(
        memory: &'a Arc<MemoryManager>,
        spill: &'a Arc<SpillManager>,
        stats: Option<&'a AtomicExecutionStats>,
        cancelled: &'a AtomicBool,
        query_id: u64,
    ) -> Self {
        Self {
            memory,
            spill,
            stats,
            cancelled,
            target_batch_size: DEFAULT_TARGET_BATCH_SIZE,
            target_batch_bytes: DEFAULT_TARGET_BATCH_BYTES,
            query_id,
        }
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn check_cancelled(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    #[inline]
    pub fn query_account(&self) -> Option<Arc<QueryMemoryAccount>> {
        self.stats.map(|s| Arc::clone(s.query_memory_account()))
    }

    #[inline]
    pub fn reserve_memory(&self, label: &'static str, kind: ReservationKind) -> MemoryReservation {
        self.memory
            .reserve_with_kind(label, kind, self.query_account())
    }

    #[inline]
    pub fn reserve_olap(&self, label: &'static str) -> MemoryReservation {
        self.reserve_memory(label, ReservationKind::Olap)
    }

    #[inline]
    pub fn reserve_spine(&self, label: &'static str) -> MemoryReservation {
        self.reserve_memory(label, ReservationKind::Spine)
    }

    #[inline]
    pub fn reserve_view_cdc(&self, label: &'static str) -> MemoryReservation {
        self.reserve_memory(label, ReservationKind::ViewCdc)
    }

    /// Unified chunk byte target capped both by `target_batch_bytes` and by
    /// `memory.limit_bytes() / overhead_factor`.
    ///
    /// A single row may exceed this target only if its full working set still fits within the
    /// manager's hard cap (`memory.available_bytes()`).
    #[inline]
    pub fn chunk_budget_bytes(&self, overhead_factor: usize) -> usize {
        let cap_share = (self.memory.limit_bytes() / overhead_factor.max(1)).max(1);
        self.target_batch_bytes.min(cap_share)
    }

    /// Live chunk byte budget narrowed further under current memory pressure so concurrent
    /// operators scale down smoothly instead of overshooting available headroom.
    #[inline]
    pub fn live_chunk_budget_bytes(&self, overhead_factor: usize) -> usize {
        let static_cap = self.chunk_budget_bytes(overhead_factor);
        let avail_share = (self.memory.available_bytes() / overhead_factor.max(1)).max(1);
        static_cap.min(avail_share)
    }
}

/// Report a spill format or codec violation for the given file.
pub fn spill_corrupt(path: &Path, reason: impl Into<String>) -> Error {
    Error::SpillCorrupt {
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

/// Classify a failed read of expected spill bytes. EOF indicates truncation.
/// Other I/O errors retain their original kind and OS diagnostics.
pub fn map_spill_read_error(path: &Path, context: impl fmt::Display, error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        spill_corrupt(path, format!("unexpected EOF {context}: {error}"))
    } else {
        Error::Io(error)
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_read_error_distinguishes_truncation_from_io_failure() {
        let path = Path::new("test.run");
        let context = "reading 16 bytes at offset 128";
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "short read");
        match map_spill_read_error(path, context, eof) {
            Error::SpillCorrupt {
                path: actual,
                reason,
            } => {
                assert_eq!(actual.as_path(), path);
                assert_eq!(
                    reason,
                    "unexpected EOF reading 16 bytes at offset 128: short read"
                );
            }
            other => panic!("expected a corrupt spill, got {other:?}"),
        }

        let denied = io::Error::new(io::ErrorKind::PermissionDenied, "read access denied");
        match map_spill_read_error(path, context, denied) {
            Error::Io(error) => {
                assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
                assert_eq!(error.to_string(), "read access denied");
            }
            other => panic!("expected an I/O failure, got {other:?}"),
        }
    }
}
