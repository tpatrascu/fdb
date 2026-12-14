//! Unified out-of-core execution subsystem: lock-free [`MemoryManager`], ephemeral
//! [`SpillManager`], shared Format v1 `.run`/`.spine` files, streaming k-way [`MergeCursor`],
//! and seeded [`RadixPartitionWriter`].

use std::fmt;
use std::io;
use std::path::Path;

use crate::error::Error;

pub mod hash_part;
pub mod manager;
pub mod memory;
pub mod merge;
pub mod run_file;
pub mod spine;

pub use hash_part::{PartitionHasher, RadixPartitionWriter};
pub use manager::{SpillFile, SpillManager, sweep_orphan_spill_files};
pub use memory::{
    MemoryManager, MemoryPressure, MemoryReservation, OwnedEncodedKeys, QueryMemoryAccount,
    ReservationKind, exec_batch_memory_bytes, record_batch_memory_bytes,
};
pub(crate) use memory::{logical_exec_batch_bytes, logical_record_batch_bytes};
pub use merge::{MergeCursor, MergeMode, MergeRunSource, reduce_sorted_runs};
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
pub(crate) use spine::{SpinePrefixCursor, SpineWeightProbe};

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
