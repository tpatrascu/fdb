//! Shared Format v1 sorted/sequential columnar run file (`.run` / `.spine`).
//!
//! Layout (`"FDBR"`, updated Format v1):
//! ```text
//!   1. File Header (64 B):
//!        [0..4]   magic: "FDBR"
//!        [4..8]   version: u32 (= 1)
//!        [8..12]  flags: u32 (SORTED | HAS_WEIGHTS | HAS_BLOOM | HAS_DESCRIPTOR_CRC)
//!        [12..16] block_count: u32
//!        [16..24] row_count: u64
//!        [24..32] index_offset: u64
//!        [32..40] bloom_offset: u64 (0 if absent)
//!        [40..48] schema_offset: u64 (= 64)
//!        [48..52] schema_len: u32
//!        [52..56] schema_crc32c: u32 (CRC32C over [64 .. 64 + schema_len])
//!        [56..60] reserved: [u8; 4] (zeros)
//!        [60..64] header_crc32c: u32 (CRC32C over [4..60], transitively covering schema_crc32c)
//!   2. Schema, Sort, Bloom Policy & Run-Stats Descriptor (starts at byte 64, length `schema_len`)
//!   3. Data Blocks 0..M-1 (each a verbatim `ColumnarBlock` "FDBB" with its own CRC32C)
//!   4. Sparse Block Index (at `index_offset`, trailing CRC32C)
//!   5. [Optional] Blocked Bloom Filter (at `bloom_offset`, trailing CRC32C)
//!   6. File Footer (16 B at EOF - 16):
//!        [0..8]   index_offset: u64
//!        [8..12]  magic: "FDBR"
//!        [12..16] footer_crc32c: u32 (CRC32C over [0..12])
//! ```
//!
//! Every `.run` and `.spine` writer sets `RUN_FLAG_HAS_DESCRIPTOR_CRC` and writes
//! `schema_crc32c`. Readers require the flag and reject previous layouts deterministically.
//! `RunFileReader` uses positional `pread` (`FileExt::read_exact_at`) for lock-free concurrent
//! block reads.

use std::any::Any;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Seek, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use arrow_array::{Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};

use crate::checksum::{crc32c, crc32c_update};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb};
use crate::exec::block::{
    BLOCK_HEADER_LEN, EncodedKeys, decode_keyed_exec_batch, encode_keyed_exec_batch,
    keyed_exec_batch_len,
};
use crate::exec::spill::manager::{SpillFile, SpillManager};
use crate::exec::spill::memory::{
    MemoryManager, MemoryReservation, ReservationKind, exec_batch_memory_bytes,
};
use crate::exec::spill::run_index::{
    self, AnchorSampler, BlockLocation, Fence, IndexSpool, IndexStream, Locations, PagedLoc,
    anchor_budget, compare_fence, paged_index_bytes, resident_index_budget,
};
use crate::exec::spill::{SpillAccounting, map_spill_read_error, spill_corrupt as corrupt};
use crate::exec::{AtomicExecutionStats, stop};
use crate::index::key::{TAG_NON_NULL, TAG_NULL, TAG_NULL_FIRST, prefix_successor};
use crate::types::{DataType, read_slice, read_u8, read_u32, read_u64};

pub const RUN_MAGIC: [u8; 4] = *b"FDBR";
pub const RUN_VERSION: u32 = 1;
pub const RUN_HEADER_LEN: usize = 64;
pub const RUN_FOOTER_LEN: usize = 16;

pub const RUN_FLAG_SORTED: u32 = 1 << 0;
pub const RUN_FLAG_HAS_WEIGHTS: u32 = 1 << 1;
pub const RUN_FLAG_HAS_BLOOM: u32 = 1 << 2;
pub const RUN_FLAG_HAS_DESCRIPTOR_CRC: u32 = 1 << 3;

const KNOWN_RUN_FLAGS: u32 =
    RUN_FLAG_SORTED | RUN_FLAG_HAS_WEIGHTS | RUN_FLAG_HAS_BLOOM | RUN_FLAG_HAS_DESCRIPTOR_CRC;

/// Reserved single-byte prefix sentinel for non-matching NULL join keys retained on the left
/// side of `LEFT` / `ANTI` DBSP joins. Distinct from every encoded join-key component tag
/// (`0x00`, `0x10`, `0x11`, `0x12`, `0x20`).
pub const JOIN_NULL_SENTINEL: u8 = 0xFF;

/// The sum of the weights of `rows` rows. Without weights, each counts once.
pub(crate) fn sum_of_weights(weights: Option<&[i64]>, rows: usize) -> i128 {
    match weights {
        // More than 2^64 rows would be needed to overflow.
        Some(weights) => weights.iter().map(|&weight| i128::from(weight)).sum(),
        None => rows as i128,
    }
}

const BLOOM_POLICY_TAG_FULL_KEY: u8 = 0;
const BLOOM_POLICY_TAG_SORT_PREFIX: u8 = 1;
const BLOOM_POLICY_TAG_JOIN_PREFIX: u8 = 2;

/// Fixed-size run-statistics trailer appended to the checksummed schema descriptor:
/// `meta_flags(1) + total_abs_weight(16) + max_key_abs_weight(16) + distinct_prefixes(8)
/// + net_weight(16) = 57B`.
const RUN_STATS_TRAILER_LEN: usize = 57;
const META_FLAG_HAS_SPLIT_PIECES: u8 = 1 << 0;
const META_FLAG_HAS_DISTINCT_PREFIXES: u8 = 1 << 1;
const KNOWN_META_FLAGS: u8 = META_FLAG_HAS_SPLIT_PIECES | META_FLAG_HAS_DISTINCT_PREFIXES;

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    // Per-thread so a concurrent OLAP reader cannot contaminate the publisher's probe.
    #[doc(hidden)]
    pub static MANAGED_RUN_ACCESSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    #[doc(hidden)]
    pub static READ_ONLY_SPINE_WRITE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RUN_WRITES_BEFORE_FAILURE: std::cell::Cell<Option<usize>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static RUN_WRITE_PAUSE: std::cell::RefCell<Option<Box<dyn Fn()>>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Run `run` with `pause` called before each run-file block write on this thread, standing in
/// for slow physical I/O.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn pause_run_writes<T>(pause: impl Fn() + 'static, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Box<dyn Fn()>>);

    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            RUN_WRITE_PAUSE.with(|slot| *slot.borrow_mut() = previous);
        }
    }

    let _restore = Restore(RUN_WRITE_PAUSE.with(|slot| slot.replace(Some(Box::new(pause)))));
    run()
}

/// Count one write to a run, its temporary index or its location file, failing it when due.
#[cfg(any(test, feature = "test-hooks"))]
pub(super) fn injected_run_write() -> std::io::Result<()> {
    let due = RUN_WRITES_BEFORE_FAILURE.with(|counter| {
        let Some(left) = counter.get() else {
            return false;
        };
        counter.set(Some(left.saturating_sub(1)));
        left == 0
    });
    if due {
        return Err(std::io::Error::other("injected run write failure"));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn fail_run_write_after<T>(writes: usize, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<usize>);

    impl Drop for Restore {
        fn drop(&mut self) {
            RUN_WRITES_BEFORE_FAILURE.with(|counter| counter.set(self.0));
        }
    }

    let _restore = Restore(RUN_WRITES_BEFORE_FAILURE.with(|counter| counter.replace(Some(writes))));
    run()
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static RUN_READS_BEFORE_FAILURE: std::cell::Cell<Option<usize>> = const {
        std::cell::Cell::new(None)
    };
}

/// Count one read of a run file, failing it when due.
#[cfg(any(test, feature = "test-hooks"))]
fn injected_run_read() -> std::io::Result<()> {
    match RUN_READS_BEFORE_FAILURE.get() {
        Some(0) => Err(std::io::Error::other("injected run read failure")),
        left => {
            RUN_READS_BEFORE_FAILURE.set(left.map(|left| left - 1));
            Ok(())
        }
    }
}

/// Run `run` with all reads of run files on this thread failing after the first `reads`. Also
/// returns how many reads there were before the first failure.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn fail_run_reads_after<T>(reads: usize, run: impl FnOnce() -> T) -> (T, usize) {
    struct Restore(Option<usize>);

    impl Drop for Restore {
        fn drop(&mut self) {
            RUN_READS_BEFORE_FAILURE.set(self.0);
        }
    }

    let _restore = Restore(RUN_READS_BEFORE_FAILURE.replace(Some(reads)));
    let value = run();
    (value, reads - RUN_READS_BEFORE_FAILURE.get().unwrap())
}

/// Run `run` and count the run-file block writes it made on this thread.
#[cfg(test)]
pub(crate) fn count_run_writes<T>(run: impl FnOnce() -> T) -> (T, usize) {
    fail_run_write_after(usize::MAX, || {
        let value = run();
        let left = RUN_WRITES_BEFORE_FAILURE.with(|counter| counter.get().unwrap());
        (value, usize::MAX - left)
    })
}

/// Retained descriptor plus the run-list slots, including Vec's minimum
/// growth and overlap while transferring a run between worker and shared lists.
pub(crate) const RUN_FIXED_BYTES: usize =
    size_of::<RunFileReader>() + size_of::<SpillFile>() + 4 * size_of::<Arc<RunFileReader>>();

/// Append-style access to a run being sealed. Each operation takes its own lease, so copying
/// between two files never holds two handles. A standalone writer uses its caller's handle.
struct SealFile<'a> {
    standalone: Option<File>,
    run: Option<&'a WritableRun>,
    path: &'a Path,
    pos: u64,
}

impl SealFile<'_> {
    fn with<T>(&self, run: impl FnOnce(&File) -> std::io::Result<T>) -> std::io::Result<T> {
        match &self.standalone {
            Some(file) => run(file),
            None => run(&*self.run.expect("managed writer").lease(self.path)?),
        }
    }
}

impl Write for SealFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.with(|file| file.write_at(bytes, self.pos))?;
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Evicts a reopened run from the pool unless opening it succeeded.
struct OpenGuard<'a> {
    pool: &'a RunFdPool,
    uid: u64,
    armed: bool,
}

impl Drop for OpenGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.pool.evict(self.uid);
        }
    }
}

/// RAII staging guard that unlinks an uncommitted durable `.spine.tmp` file on failure or drop.
#[derive(Debug)]
struct PendingFileGuard {
    path: PathBuf,
    armed: bool,
}

impl PendingFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// The caller must hold no lease of `pool`.
fn sync_parent_dir(path: &Path, pool: &RunFdPool) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _permit = pool.permit();
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

fn staging_tmp_path(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

/// Sort-key direction persisted in a `.run` / `.spine` schema descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeyDir {
    pub asc: bool,
    pub nulls_first: bool,
}

impl SortKeyDir {
    #[inline]
    pub const fn asc() -> Self {
        Self {
            asc: true,
            nulls_first: false,
        }
    }
}

/// Sparse index entry describing one `ColumnarBlock` inside a `.run` / `.spine` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockIndexEntry {
    pub file_offset: u64,
    pub block_len: u32,
    pub row_count: u32,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
}

/// Options controlling `.run` / `.spine` creation.
#[derive(Debug, Clone)]
pub struct RunWriteOptions {
    pub sorted: bool,
    pub has_weights: bool,
    pub sort_dirs: Vec<SortKeyDir>,
    pub enable_bloom: bool,
    /// Upper bound on the distinct Bloom keys (prefixes under the run's
    /// [`BloomKeyExtractor`]) the run will hold; sizes the filter at ~10 bits per key.
    pub expected_rows: usize,
    pub bloom_extractor: BloomKeyExtractor,
    /// Largest size of a block with several rows, by the bytes that its rows take in memory.
    /// Limits only the methods of the writer that divide a batch into blocks.
    pub block_bytes: usize,
}

impl RunWriteOptions {
    pub fn unsorted(has_weights: bool) -> Self {
        Self {
            sorted: false,
            has_weights,
            sort_dirs: Vec::new(),
            enable_bloom: false,
            expected_rows: 0,
            bloom_extractor: BloomKeyExtractor::FullKey,
            block_bytes: usize::MAX,
        }
    }

    pub fn sorted(sort_dirs: Vec<SortKeyDir>, has_weights: bool) -> Self {
        Self {
            sorted: true,
            has_weights,
            sort_dirs,
            enable_bloom: false,
            expected_rows: 0,
            bloom_extractor: BloomKeyExtractor::FullKey,
            block_bytes: usize::MAX,
        }
    }
}

/// Byte estimate for copying one row into an Arrow spill batch. Byte views need a descriptor
/// and may copy non-inline payload. Fixed-width columns use at most eight bytes plus validity.
pub(crate) fn spill_gather_row_bytes(batch: &RecordBatch, row: usize) -> usize {
    batch.columns().iter().fold(
        spill_gather_row_base_bytes(batch.num_columns()),
        |total, column| total.saturating_add(view_row_payload_bytes(column.as_ref(), row)),
    )
}

/// Scratch and the mandatory index entry for writing one unsorted row. The row bound
/// includes the payload and per-column bytes. A slice and the codec may coexist.
pub(crate) fn spill_write_row_headroom(columns: usize, row_bound: usize) -> usize {
    row_bound
        .saturating_add(crate::exec::block::BLOCK_HEADER_LEN)
        .saturating_add(columns.saturating_mul(256))
        .saturating_add(size_of::<BlockIndexEntry>())
}

pub(crate) fn spill_schema_bytes(schema: &SchemaRef) -> usize {
    // 4B col_count + 4B sort_count + 1B FullKey bloom policy tag + 57B run-stats trailer = 66B base.
    schema
        .fields()
        .iter()
        .fold(9usize + RUN_STATS_TRAILER_LEN, |len, field| {
            let dt_bytes = arrow_type_to_fdb(field.data_type()).map_or(2, DataType::encoded_len);
            len.saturating_add(5 + dt_bytes)
                .saturating_add(field.name().len())
        })
}

pub(crate) fn spill_gather_row_base_bytes(columns: usize) -> usize {
    columns.saturating_mul(32).saturating_add(8)
}

/// Largest [`spool_block_row_bytes`] over the rows of `batch`, computed in one pass over the
/// byte-view lengths (the fixed part is the same for every row).
pub(crate) fn spool_max_row_bytes(batch: &ExecBatch) -> usize {
    if batch.num_rows() == 0 {
        return 0;
    }
    let fixed = batch.batch.columns().iter().fold(
        usize::from(batch.weights.is_some()) * size_of::<i64>(),
        |total, column| {
            total
                .saturating_add(match column.data_type() {
                    ArrowDataType::Boolean => 1,
                    ArrowDataType::Utf8View | ArrowDataType::BinaryView => 20,
                    data_type => data_type.primitive_width().unwrap_or(32),
                })
                .saturating_add(usize::from(column.null_count() > 0))
        },
    );
    fixed
        .saturating_add(max_view_row_payload_bytes(&batch.batch, None))
        .max(1)
}

/// Largest [`spill_gather_row_bytes`] over the rows of `batch`, in one pass over the byte-view
/// lengths.
pub(crate) fn spill_gather_max_row_bytes(batch: &RecordBatch) -> usize {
    if batch.num_rows() == 0 {
        return 0;
    }
    spill_gather_row_base_bytes(batch.num_columns())
        .saturating_add(max_view_row_payload_bytes(batch, None))
}

/// Largest per-row sum of byte-view payload lengths over `columns` (every column when `None`;
/// a repeated index counts twice). Each column's views are extracted once, so the cost is one
/// length load per row per byte-view column, and `O(columns)` for fixed-width batches. Up to
/// eight byte-view columns are held inline, so sizing does not allocate.
pub(crate) fn max_view_row_payload_bytes(batch: &RecordBatch, columns: Option<&[usize]>) -> usize {
    type Views<'a> = (&'a [u128], Option<&'a NullBuffer>);
    const INLINE: usize = 8;
    let mut inline: [Option<Views<'_>>; INLINE] = [None; INLINE];
    let mut count = 0usize;
    let mut overflow = false;
    let mut visit = |index: usize| {
        let column = batch.column(index);
        if matches!(column.data_type(), ArrowDataType::List(_)) {
            overflow = true;
            return;
        }
        let views = if let Some(array) = column.as_any().downcast_ref::<StringViewArray>() {
            (array.views().as_ref(), array.nulls())
        } else if let Some(array) = column.as_any().downcast_ref::<BinaryViewArray>() {
            (array.views().as_ref(), array.nulls())
        } else {
            return;
        };
        if count < INLINE {
            inline[count] = Some(views);
            count += 1;
        } else {
            overflow = true;
        }
    };
    match columns {
        Some(columns) => columns.iter().copied().for_each(&mut visit),
        None => (0..batch.num_columns()).for_each(&mut visit),
    }
    if overflow {
        // More than eight byte-view columns: fall back to the per-row scan.
        let payload = |row: usize, index: usize| view_row_payload_bytes(batch.column(index), row);
        return (0..batch.num_rows())
            .map(|row| match columns {
                Some(columns) => columns.iter().map(|&i| payload(row, i)).sum::<usize>(),
                None => (0..batch.num_columns()).map(|i| payload(row, i)).sum(),
            })
            .max()
            .unwrap_or(0);
    }
    if count == 0 {
        return 0;
    }
    let views = &inline[..count];
    (0..batch.num_rows())
        .map(|row| {
            views
                .iter()
                .flatten()
                .fold(0usize, |total, &(views, nulls)| {
                    if nulls.is_none_or(|nulls| nulls.is_valid(row)) {
                        total.saturating_add((views[row] as u32) as usize)
                    } else {
                        total
                    }
                })
        })
        .max()
        .unwrap_or(0)
}

fn spool_block_row_bytes(batch: &ExecBatch, row: usize) -> usize {
    let weights = usize::from(batch.weights.is_some()) * size_of::<i64>();
    batch
        .batch
        .columns()
        .iter()
        .fold(weights, |total, column| {
            let width = match column.data_type() {
                ArrowDataType::Boolean => 1,
                ArrowDataType::Utf8View | ArrowDataType::BinaryView => {
                    // Allow for on-disk offsets and Arrow's decoded 16-byte views.
                    20usize.saturating_add(view_row_payload_bytes(column.as_ref(), row))
                }
                ArrowDataType::List(_) => {
                    16usize.saturating_add(view_row_payload_bytes(column.as_ref(), row))
                }
                data_type => data_type.primitive_width().unwrap_or(32),
            };
            total
                .saturating_add(width)
                .saturating_add(usize::from(column.null_count() > 0))
        })
        .max(1)
}

fn view_row_payload_bytes(column: &dyn Array, row: usize) -> usize {
    if column.is_null(row) {
        0
    } else if let Some(column) = column.as_any().downcast_ref::<StringViewArray>() {
        column.value(row).len()
    } else if let Some(column) = column.as_any().downcast_ref::<BinaryViewArray>() {
        column.value(row).len()
    } else if let Some(list) = column.as_any().downcast_ref::<arrow_array::ListArray>() {
        let offsets = list.value_offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let child = list.values().as_ref();
        let count = end - start;
        match child.data_type() {
            ArrowDataType::Boolean => count.div_ceil(8).saturating_add(count.div_ceil(8)),
            ArrowDataType::Int32 | ArrowDataType::Float32 => count.saturating_mul(5),
            ArrowDataType::Int64
            | ArrowDataType::UInt64
            | ArrowDataType::Float64
            | ArrowDataType::Timestamp(_, _) => count.saturating_mul(9),
            ArrowDataType::Utf8View | ArrowDataType::BinaryView => {
                let mut total = count.saturating_mul(20);
                for i in start..end {
                    total = total.saturating_add(view_row_payload_bytes(child, i));
                }
                total
            }
            ArrowDataType::List(_) => {
                let mut total = count.saturating_mul(8);
                for i in start..end {
                    total = total.saturating_add(view_row_payload_bytes(child, i));
                }
                total
            }
            _ => count.saturating_mul(32),
        }
    } else {
        0
    }
}

mod fd_pool;
pub use fd_pool::*;
mod bloom;
pub use bloom::*;
mod descriptor;
use descriptor::*;
mod writer;
pub use writer::*;
mod index;
use index::*;
mod reader;
pub use reader::*;
#[cfg(test)]
mod paged_index_tests;
#[cfg(test)]
mod tests;
