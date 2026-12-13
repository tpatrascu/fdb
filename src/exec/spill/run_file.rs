//! Shared Format v1 sorted/sequential columnar run file (`.run` / `.spine`).
//!
//! Layout (`"FDBR"`, version 1):
//! ```text
//!   1. File Header (64 B):
//!        [0..4]   magic: "FDBR"
//!        [4..8]   version: u32 (= 1)
//!        [8..12]  flags: u32 (SORTED | HAS_WEIGHTS | HAS_BLOOM)
//!        [12..16] block_count: u32
//!        [16..24] row_count: u64
//!        [24..32] index_offset: u64
//!        [32..40] bloom_offset: u64 (0 if absent)
//!        [40..48] schema_offset: u64 (= 64)
//!        [48..52] schema_len: u32
//!        [52..60] reserved: [u8; 8] (zeros)
//!        [60..64] header_crc32c: u32 (CRC32C over [4..60])
//!   2. Schema & Sort Descriptor (starts at byte 64, length `schema_len`)
//!   3. Data Blocks 0..M-1 (each a verbatim `ColumnarBlock` "FDBB" with its own CRC32C)
//!   4. Sparse Block Index (at `index_offset`, trailing CRC32C)
//!   5. [Optional] Blocked Bloom Filter (at `bloom_offset`, trailing CRC32C)
//!   6. File Footer (16 B at EOF - 16):
//!        [0..8]   index_offset: u64
//!        [8..12]  magic: "FDBR"
//!        [12..16] footer_crc32c: u32 (CRC32C over [0..12])
//! ```
//!
//! Phase 4B ephemeral OLAP spills (`.run`) use this layout. Durable `ColumnarSpine` runs
//! (`.spine`) need a version with checksum coverage for the schema and sort descriptor.
//! `RunFileReader` uses positional `pread` (`FileExt::read_exact_at`) for lock-free concurrent
//! block reads.

use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};

use crate::cdc::codec::{
    BLOCK_HEADER_LEN, EncodedKeys, decode_keyed_exec_batch, encode_keyed_exec_batch,
    keyed_exec_batch_len,
};
use crate::checksum::{crc32c, crc32c_update};
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb};
use crate::exec::spill::manager::{SpillFile, SpillManager};
use crate::exec::spill::memory::{MemoryReservation, exec_batch_memory_bytes};
use crate::exec::spill::{map_spill_read_error, spill_corrupt as corrupt};
use crate::types::{DataType, read_slice, read_u8, read_u32, read_u64};

pub const RUN_MAGIC: [u8; 4] = *b"FDBR";
pub const RUN_VERSION: u32 = 1;
pub const RUN_HEADER_LEN: usize = 64;
pub const RUN_FOOTER_LEN: usize = 16;

pub const RUN_FLAG_SORTED: u32 = 1 << 0;
pub const RUN_FLAG_HAS_WEIGHTS: u32 = 1 << 1;
pub const RUN_FLAG_HAS_BLOOM: u32 = 1 << 2;

const KNOWN_RUN_FLAGS: u32 = RUN_FLAG_SORTED | RUN_FLAG_HAS_WEIGHTS | RUN_FLAG_HAS_BLOOM;

/// Sort-key direction persisted in a `.run` / `.spine` schema descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeyDir {
    pub asc: bool,
    pub nulls_first: bool,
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
    pub expected_rows: usize,
}

impl RunWriteOptions {
    pub fn unsorted(has_weights: bool) -> Self {
        Self {
            sorted: false,
            has_weights,
            sort_dirs: Vec::new(),
            enable_bloom: false,
            expected_rows: 0,
        }
    }

    pub fn sorted(sort_dirs: Vec<SortKeyDir>, has_weights: bool) -> Self {
        Self {
            sorted: true,
            has_weights,
            sort_dirs,
            enable_bloom: false,
            expected_rows: 0,
        }
    }
}

/// Cache-line-aligned (64B = 512-bit) blocked Bloom filter for fast key-absence rejection.
#[derive(Debug, Clone)]
pub struct BlockedBloomFilter {
    num_blocks: u32,
    hash_seed: u64,
    data: Vec<u8>,
}

impl BlockedBloomFilter {
    const BITS_PER_KEY: usize = 10;
    const NUM_PROBES: usize = 8;
    const BLOCK_BYTES: usize = 64;
    const BLOCK_BITS: u64 = 512;

    fn block_count(expected_keys: usize) -> usize {
        let total_bits = expected_keys.max(64).saturating_mul(Self::BITS_PER_KEY);
        total_bits
            .div_ceil(Self::BLOCK_BITS as usize)
            .clamp(1, (1 << 22) as usize)
    }

    pub fn new(expected_keys: usize, hash_seed: u64) -> Self {
        let num_blocks = Self::block_count(expected_keys);
        Self {
            num_blocks: num_blocks as u32,
            hash_seed,
            data: vec![0u8; num_blocks * Self::BLOCK_BYTES],
        }
    }

    #[inline]
    fn hash_pair(&self, key: &[u8]) -> (u64, u64) {
        let h1 = hash_bytes_seeded(key, self.hash_seed);
        let h2 = splitmix64(h1 ^ 0x9E37_79B9_7F4A_7C15);
        (h1, h2 | 1)
    }

    #[inline]
    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = self.hash_pair(key);
        let block_idx = (h1 % u64::from(self.num_blocks)) as usize;
        let base = block_idx * Self::BLOCK_BYTES;
        let mut bit = h1;
        for _ in 0..Self::NUM_PROBES {
            let pos = (bit & (Self::BLOCK_BITS - 1)) as usize;
            self.data[base + (pos >> 3)] |= 1u8 << (pos & 7);
            bit = bit.wrapping_add(h2);
        }
    }

    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = self.hash_pair(key);
        let block_idx = (h1 % u64::from(self.num_blocks)) as usize;
        let base = block_idx * Self::BLOCK_BYTES;
        let mut bit = h1;
        for _ in 0..Self::NUM_PROBES {
            let pos = (bit & (Self::BLOCK_BITS - 1)) as usize;
            if (self.data[base + (pos >> 3)] & (1u8 << (pos & 7))) == 0 {
                return false;
            }
            bit = bit.wrapping_add(h2);
        }
        true
    }

    fn write_to(&self, out: &mut File) -> std::io::Result<u64> {
        let mut header = [0; 12];
        header[..4].copy_from_slice(&self.num_blocks.to_le_bytes());
        header[4..].copy_from_slice(&self.hash_seed.to_le_bytes());
        out.write_all(&header)?;
        out.write_all(&self.data)?;
        out.write_all(&crc32c_update(crc32c(&header), &self.data).to_le_bytes())?;
        Ok(16 + self.data.len() as u64)
    }

    fn decode(bytes: &[u8], path: &Path) -> Result<Self> {
        if bytes.len() < 16 {
            return Err(corrupt(path, "bloom filter section truncated"));
        }
        let body = &bytes[..bytes.len() - 4];
        let expected_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        let actual_crc = crc32c(body);
        if actual_crc != expected_crc {
            return Err(corrupt(
                path,
                format!(
                    "bloom filter CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
                ),
            ));
        }
        let mut cur = body;
        let num_blocks = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        let hash_seed = read_u64(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if num_blocks == 0 {
            return Err(corrupt(path, "bloom filter num_blocks is 0"));
        }
        let expected_len = (num_blocks as usize)
            .checked_mul(Self::BLOCK_BYTES)
            .ok_or_else(|| corrupt(path, "bloom filter byte length overflow"))?;
        if cur.len() != expected_len {
            return Err(corrupt(
                path,
                format!(
                    "bloom filter length mismatch: expected {expected_len}, got {}",
                    cur.len()
                ),
            ));
        }
        Ok(Self {
            num_blocks,
            hash_seed,
            data: cur.to_vec(),
        })
    }
}

#[inline]
pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Fast deterministic seeded 64-bit byte hash (used by `BlockedBloomFilter` and `PartitionHasher`).
#[inline]
pub(crate) fn hash_bytes_seeded(bytes: &[u8], seed: u64) -> u64 {
    let mut h = seed ^ ((bytes.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let v = u64::from_le_bytes(chunk.try_into().unwrap());
        h = splitmix64(h ^ v);
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            tail |= u64::from(b) << (i * 8);
        }
        h = splitmix64(h ^ tail);
    }
    splitmix64(h)
}

fn read_exact_at(file: &File, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, offset).map_err(|error| {
        map_spill_read_error(
            path,
            format_args!("reading {len} bytes at offset {offset}"),
            error,
        )
    })?;
    Ok(buf)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    fn of(file: &File) -> std::io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    fn reopen(self, path: &Path, write: bool) -> std::io::Result<File> {
        let file = OpenOptions::new().read(true).write(write).open(path)?;
        if Self::of(&file)? != self {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("managed spill path '{}' changed", path.display()),
            ));
        }
        Ok(file)
    }
}

fn encode_schema_descriptor(
    schema: &SchemaRef,
    sort_dirs: &[SortKeyDir],
    capacity: usize,
) -> Result<Vec<u8>> {
    let col_count = u32::try_from(schema.fields().len())
        .map_err(|_| Error::Unsupported("run file schema column count exceeds u32::MAX".into()))?;
    let sort_count = u32::try_from(sort_dirs.len())
        .map_err(|_| Error::Unsupported("run file sort key count exceeds u32::MAX".into()))?;
    let mut buf = Vec::with_capacity(capacity);
    buf.extend_from_slice(&col_count.to_le_bytes());
    for field in schema.fields() {
        let dt = arrow_type_to_fdb(field.data_type())?;
        let name_bytes = field.name().as_bytes();
        let name_len = u32::try_from(name_bytes.len())
            .map_err(|_| Error::Unsupported("column name length exceeds u32::MAX".into()))?;
        buf.push(dt as u8);
        buf.push(u8::from(field.is_nullable()));
        buf.extend_from_slice(&name_len.to_le_bytes());
        buf.extend_from_slice(name_bytes);
    }
    buf.extend_from_slice(&sort_count.to_le_bytes());
    for dir in sort_dirs {
        let mut flags = 0u8;
        if dir.asc {
            flags |= 1 << 0;
        }
        if dir.nulls_first {
            flags |= 1 << 1;
        }
        buf.push(flags);
    }
    Ok(buf)
}

fn decode_schema_descriptor(bytes: &[u8], path: &Path) -> Result<(SchemaRef, Vec<SortKeyDir>)> {
    let mut cur = bytes;
    let col_count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
    // Each column consumes at least 6 bytes (dt + nullable + name_len).
    if col_count > cur.len() / 6 {
        return Err(corrupt(
            path,
            format!("schema col_count {col_count} exceeds descriptor bounds"),
        ));
    }
    let mut fields = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let dt_tag = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        let dt = DataType::from_u8(dt_tag).map_err(|e| corrupt(path, e.to_string()))?;
        let nullable_byte = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if nullable_byte > 1 {
            return Err(corrupt(
                path,
                format!("invalid nullable flag {nullable_byte}"),
            ));
        }
        let name_len = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
        let name_bytes =
            read_slice(&mut cur, name_len).map_err(|e| corrupt(path, e.to_string()))?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|e| corrupt(path, format!("invalid column name UTF-8: {e}")))?;
        fields.push(Field::new(name, dt.to_arrow_type(), nullable_byte != 0));
    }
    let sort_count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
    if sort_count > cur.len() {
        return Err(corrupt(
            path,
            format!("sort_key_count {sort_count} exceeds descriptor bounds"),
        ));
    }
    let mut sort_dirs = Vec::with_capacity(sort_count);
    for _ in 0..sort_count {
        let f = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if (f & !0x03) != 0 {
            return Err(corrupt(path, format!("unknown sort key flags 0x{f:02x}")));
        }
        sort_dirs.push(SortKeyDir {
            asc: (f & 1) != 0,
            nulls_first: (f & 2) != 0,
        });
    }
    if !cur.is_empty() {
        return Err(corrupt(
            path,
            format!("schema descriptor has {} trailing bytes", cur.len()),
        ));
    }
    Ok((Arc::new(Schema::new(fields)), sort_dirs))
}

// Callers have validated packed offsets through the block codec before inspecting rows.
fn keys_are_sorted(keys: &EncodedKeys) -> bool {
    (1..keys.len()).all(|i| keys.key_at(i - 1) <= keys.key_at(i))
}

fn validate_index_entry(
    entry: &BlockIndexEntry,
    next_offset: u64,
    index_offset: u64,
    previous_max: Option<&[u8]>,
    sorted: bool,
    path: &Path,
) -> Result<u64> {
    let end_offset = entry
        .file_offset
        .checked_add(u64::from(entry.block_len))
        .ok_or_else(|| corrupt(path, "block end offset overflow"))?;
    if entry.file_offset != next_offset
        || end_offset > index_offset
        || (entry.block_len as usize) < BLOCK_HEADER_LEN
        || entry.row_count == 0
    {
        return Err(corrupt(
            path,
            format!(
                "invalid block range [{}..{end_offset}), expected a nonempty block at {next_offset} ending by {index_offset}",
                entry.file_offset
            ),
        ));
    }
    if sorted {
        if entry.min_key > entry.max_key
            || previous_max.is_some_and(|max| max > entry.min_key.as_slice())
        {
            return Err(corrupt(
                path,
                "sparse block index key fences are out of order",
            ));
        }
    } else if !entry.min_key.is_empty() || !entry.max_key.is_empty() {
        return Err(corrupt(
            path,
            "unsorted run has sparse block index key fences",
        ));
    }
    Ok(end_offset)
}

fn validate_block_keys(
    keys: Option<&EncodedKeys>,
    entry: &BlockIndexEntry,
    sorted: bool,
    path: &Path,
    block_idx: usize,
) -> Result<()> {
    if sorted != keys.is_some() {
        return Err(corrupt(
            path,
            format!("block {block_idx} FLAG_HAS_KEYS disagrees with run header"),
        ));
    }
    if let Some(keys) = keys {
        if keys.is_empty() || !keys_are_sorted(keys) {
            return Err(corrupt(
                path,
                format!("block {block_idx} keys are empty or out of order"),
            ));
        }
        if keys.key_at(0) != entry.min_key.as_slice()
            || keys.key_at(keys.len() - 1) != entry.max_key.as_slice()
        {
            return Err(corrupt(
                path,
                format!("block {block_idx} keys disagree with sparse block index fences"),
            ));
        }
    }
    Ok(())
}

/// Sequential writer producing a checksummed Format v1 `.run` or `.spine` file.
pub struct RunFileWriter {
    spill_file: Option<Arc<SpillFile>>,
    spill_mgr: Option<Arc<SpillManager>>,
    path: PathBuf,
    /// Managed spill files stay closed between appends. Standalone callers supply their handle.
    file: Option<File>,
    identity: Option<FileIdentity>,
    schema: SchemaRef,
    options: RunWriteOptions,
    schema_len: u32,
    write_offset: u64,
    row_count: u64,
    index: Vec<BlockIndexEntry>,
    compact_index: Option<Vec<BlockLocation>>,
    bloom: Option<BlockedBloomFilter>,
    reservation: Option<MemoryReservation>,
    workspace: Option<MemoryReservation>,
}

impl RunFileWriter {
    /// Create a new ephemeral `.run` writer managed by `spill_mgr`.
    pub fn create_spill(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
    ) -> Result<Self> {
        Self::create_managed(spill_mgr, query_id, schema, options, stats, None, None)
    }

    pub(crate) fn create_budgeted_spill(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::create_managed(
            spill_mgr,
            query_id,
            schema,
            options,
            stats,
            Some(reservation),
            None,
        )
    }

    pub(crate) fn create_budgeted_spill_with_workspace(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: MemoryReservation,
        workspace: &mut MemoryReservation,
    ) -> Result<Self> {
        Self::create_managed(
            spill_mgr, query_id, schema, options, stats, Some(reservation), Some(workspace),
        )
    }

    fn create_managed(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: Option<MemoryReservation>,
        workspace: Option<&mut MemoryReservation>,
    ) -> Result<Self> {
        let (spill_file, file) = spill_mgr.create_spill_file(query_id, stats)?;
        let path = spill_file.path().to_path_buf();
        Self::new_inner(
            Some(spill_file),
            Some(Arc::clone(spill_mgr)),
            path,
            file,
            schema,
            options,
            Some(stats),
            reservation,
            workspace,
        )
    }

    /// Create a `.spine` / `.run` writer over an empty, read-write file positioned at offset zero.
    ///
    /// The caller must open the file without append mode and grant this writer exclusive access
    /// until sealing completes. To replace a file, truncate it when opening it.
    pub fn create_file(
        path: PathBuf,
        mut file: File,
        schema: SchemaRef,
        options: RunWriteOptions,
    ) -> Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != 0 || file.stream_position()? != 0 {
            return Err(Error::InvalidSchema(
                "RunFileWriter requires an empty regular file positioned at offset zero".into(),
            ));
        }
        // A newly sealed run must support positional reads. Check that the handle can read
        // before writing anything, without changing its position.
        file.read_at(&mut [0u8; 1], 0)?;
        Self::new_inner(None, None, path, file, schema, options, None, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        spill_file: Option<Arc<SpillFile>>,
        spill_mgr: Option<Arc<SpillManager>>,
        path: PathBuf,
        mut file: File,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: Option<&AtomicExecutionStats>,
        mut reservation: Option<MemoryReservation>,
        mut workspace: Option<&mut MemoryReservation>,
    ) -> Result<Self> {
        let schema_bytes = spill_schema_bytes(&schema).saturating_add(options.sort_dirs.len());
        let schema_len = u32::try_from(schema_bytes).map_err(|_| {
            Error::Unsupported("run file schema descriptor exceeds u32::MAX".into())
        })?;
        let mut schema_scratch = if let Some(workspace) = workspace.as_deref_mut() {
            workspace.try_grow(schema_bytes.saturating_sub(workspace.reserved()))?;
            Some(workspace.split_off(schema_bytes))
        } else if let Some(reservation) = &reservation {
            let mut scratch = reservation.sibling("spill_schema");
            scratch.try_grow(schema_bytes)?;
            Some(scratch)
        } else {
            None
        };
        let write_offset = (|| -> Result<u64> {
            let schema_desc = encode_schema_descriptor(&schema, &options.sort_dirs, schema_bytes)?;
            file.write_all(&[0u8; RUN_HEADER_LEN])?;
            file.write_all(&schema_desc)?;
            Ok((RUN_HEADER_LEN + schema_desc.len()) as u64)
        })();
        if let (Some(workspace), Some(schema_scratch)) = (workspace, schema_scratch.as_mut()) {
            workspace.absorb(schema_scratch);
        }
        let write_offset = write_offset?;
        if let (Some(mgr), Some(st)) = (&spill_mgr, stats) {
            mgr.record_bytes_spilled(write_offset, st);
        }
        let bloom = if options.enable_bloom && options.sorted {
            if let Some(res) = reservation.as_mut() {
                res.try_grow(BlockedBloomFilter::block_count(options.expected_rows) * 64)?;
            }
            Some(BlockedBloomFilter::new(
                options.expected_rows,
                0x517C_C1B7_2722_0A95,
            ))
        } else {
            None
        };
        let identity = spill_file
            .as_ref()
            .map(|_| FileIdentity::of(&file))
            .transpose()?;
        let file = spill_file.is_none().then_some(file);
        Ok(Self {
            spill_file,
            spill_mgr,
            path,
            file,
            identity,
            schema,
            options,
            schema_len,
            write_offset,
            row_count: 0,
            index: Vec::new(),
            compact_index: None,
            bloom,
            reservation,
            workspace: None,
        })
    }

    pub(crate) fn use_compact_index(&mut self) {
        assert!(!self.options.sorted && self.row_count == 0);
        self.compact_index = Some(Vec::new());
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    #[inline]
    pub fn bytes_written(&self) -> u64 {
        self.write_offset
    }

    /// Limit query spill blocks by decoded row width so that multiple run heads, I/O scratch,
    /// and an output batch can be admitted together during a later merge.
    pub(crate) fn append_bounded(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        let divisor = if self.options.sorted { 8 } else { 16 };
        self.append_sized_blocks(batch, keys, stats, divisor, |batch, row| {
            spill_gather_row_bytes(&batch.batch, row)
        })
    }

    pub(crate) fn append_bounded_with_workspace(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
        workspace: &mut MemoryReservation,
    ) -> Result<()> {
        self.with_workspace(workspace, |writer| {
            writer.append_bounded(batch, None, stats)
        })
    }

    fn with_workspace<T>(
        &mut self,
        workspace: &mut MemoryReservation,
        write: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        debug_assert!(self.workspace.is_none());
        self.workspace = Some(workspace.split_off(workspace.reserved()));
        let result = write(self);
        workspace.absorb(&mut self.workspace.take().unwrap());
        result
    }

    fn reserve_write_scratch(
        &mut self,
        label: &'static str,
        bytes: usize,
    ) -> Result<Option<MemoryReservation>> {
        if let Some(workspace) = self.workspace.as_mut() {
            workspace.try_grow(bytes.saturating_sub(workspace.reserved()))?;
            Ok(Some(workspace.split_off(bytes)))
        } else if let Some(index) = &self.reservation {
            let mut reservation = index.sibling(label);
            reservation.try_grow(bytes)?;
            Ok(Some(reservation))
        } else {
            Ok(None)
        }
    }

    fn restore_write_scratch(&mut self, reservation: &mut Option<MemoryReservation>) {
        if let (Some(workspace), Some(reservation)) = (self.workspace.as_mut(), reservation) {
            workspace.absorb(reservation);
        }
    }

    /// Leave space for spool consumers' working sets without fragmenting narrow physical rows.
    pub(crate) fn append_spool_batch(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        self.append_sized_blocks(batch, None, stats, 32, spool_block_row_bytes)
    }

    /// Encode a borrowed row without making a gathered Arrow copy first.
    pub(crate) fn append_borrowed_row(
        &mut self,
        batch: &ExecBatch,
        row: usize,
        stats: &AtomicExecutionStats,
        workspace: &mut MemoryReservation,
    ) -> Result<()> {
        self.with_workspace(workspace, |writer| {
            writer.append_range(batch, None, row, 1, stats)
        })
    }

    fn append_sized_blocks(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: &AtomicExecutionStats,
        divisor: usize,
        row_size: impl Fn(&ExecBatch, usize) -> usize,
    ) -> Result<()> {
        let Some(reservation) = &self.reservation else {
            return self.append_block(batch, keys, Some(stats));
        };
        let block_target = reservation.limit_bytes() / divisor;
        if let Some(keys) = keys {
            keys.validate_for_rows(batch.num_rows())?;
        }
        let mut bytes = 0usize;
        let mut offset = 0;
        for row in 0..batch.num_rows() {
            let row_bytes = row_size(batch, row)
                .saturating_add(keys.map_or(0, |keys| keys.key_at(row).len().saturating_add(4)));
            if row > offset && bytes.saturating_add(row_bytes) > block_target {
                self.append_range(batch, keys, offset, row - offset, stats)?;
                offset = row;
                bytes = 0;
            }
            bytes = bytes.saturating_add(row_bytes);
        }
        self.append_range(batch, keys, offset, batch.num_rows() - offset, stats)
    }

    fn append_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        match self.try_append_range(batch, keys, offset, len, stats) {
            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                let first = len / 2;
                self.append_range(batch, keys, offset, first, stats)?;
                self.append_range(batch, keys, offset + first, len - first, stats)
            }
            result => result,
        }
    }

    fn try_append_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        if offset == 0 && len == batch.num_rows() {
            return self.append_block(batch, keys, Some(stats));
        }
        let mut slice_bytes = batch.num_columns().saturating_mul(256);
        if let Some(keys) = keys {
            let key_bytes = (keys.offsets[offset + len] - keys.offsets[offset]) as usize;
            slice_bytes = slice_bytes
                .saturating_add(key_bytes)
                .saturating_add(len.saturating_add(1).saturating_mul(4));
        }
        let mut range_memory = self.reserve_write_scratch("spill_write_slice", slice_bytes)?;
        let keys = keys.map(|keys| keys.slice(offset, len));
        let result = self.append_block(&batch.slice(offset, len), keys.as_ref(), Some(stats));
        drop(keys);
        self.restore_write_scratch(&mut range_memory);
        result
    }

    /// Append one non-empty `ExecBatch` block (with encoded keys iff `options.sorted`).
    pub fn append_block(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if self.schema.fields().len() != batch.num_columns() {
            return Err(Error::InvalidSchema(format!(
                "RunFileWriter expected {} columns, got {}",
                self.schema.fields().len(),
                batch.num_columns()
            )));
        }
        for (i, (field, col)) in self
            .schema
            .fields()
            .iter()
            .zip(batch.batch.columns())
            .enumerate()
        {
            if field.data_type() != col.data_type() {
                return Err(Error::InvalidSchema(format!(
                    "RunFileWriter column {i} type {:?} != expected {:?}",
                    col.data_type(),
                    field.data_type()
                )));
            }
            if !field.is_nullable() && col.null_count() != 0 {
                return Err(Error::InvalidSchema(format!(
                    "RunFileWriter non-nullable column {i} contains NULL"
                )));
            }
        }
        if self.options.sorted && keys.is_none() {
            return Err(Error::InvalidSchema(
                "sorted RunFileWriter requires EncodedKeys for every block".into(),
            ));
        }
        if !self.options.sorted && keys.is_some() {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot accept EncodedKeys".into(),
            ));
        }
        if self.options.has_weights != batch.weights.is_some() {
            return Err(Error::InvalidSchema(format!(
                "RunFileWriter weight mode mismatch: writer has_weights={}, batch has weights={}",
                self.options.has_weights,
                batch.weights.is_some()
            )));
        }

        let encoded_len = keyed_exec_batch_len(batch, keys)?;
        let bytes = encoded_len.saturating_add(batch.num_columns().saturating_mul(3));
        let mut scratch_memory = self.reserve_write_scratch("spill_encode", bytes)?;
        let result = (|| {
            let mut scratch = Vec::with_capacity(encoded_len);
            encode_keyed_exec_batch(batch, keys, &mut scratch)?;
            debug_assert_eq!(encoded_len, scratch.len());
            self.write_encoded_block(scratch, keys, n, stats)
        })();
        self.restore_write_scratch(&mut scratch_memory);
        result
    }

    fn write_encoded_block(
        &mut self,
        scratch: Vec<u8>,
        keys: Option<&EncodedKeys>,
        n: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        let (min_key, max_key) = if let Some(k) = keys {
            let min = k.key_at(0);
            if !keys_are_sorted(k)
                || self
                    .index
                    .last()
                    .is_some_and(|prev| prev.max_key.as_slice() > min)
            {
                return Err(Error::InvalidSchema(
                    "RunFileWriter keys must be appended in non-decreasing order".into(),
                ));
            }
            (min, k.key_at(n - 1))
        } else {
            (&[][..], &[][..])
        };
        let block_len = u32::try_from(scratch.len())
            .map_err(|_| Error::Unsupported("ColumnarBlock exceeds u32::MAX bytes".into()))?;
        let row_count_u32 = u32::try_from(n)
            .map_err(|_| Error::Unsupported("ColumnarBlock row count exceeds u32::MAX".into()))?;

        let file_offset = self.write_offset;
        let next_offset = self
            .write_offset
            .checked_add(u64::from(block_len))
            .ok_or_else(|| Error::Unsupported("run file offset overflow".into()))?;
        let next_row_count = self
            .row_count
            .checked_add(u64::from(row_count_u32))
            .ok_or_else(|| Error::Unsupported("run file row count overflow".into()))?;
        let fence_bytes = min_key.len().saturating_add(max_key.len());
        let (index_len, index_capacity, entry_bytes) = self.compact_index.as_ref().map_or_else(
            || {
                (
                    self.index.len(),
                    self.index.capacity(),
                    size_of::<BlockIndexEntry>(),
                )
            },
            |index| (index.len(), index.capacity(), size_of::<BlockLocation>()),
        );
        let mut extra_entries = if index_len == index_capacity {
            index_len.max(1)
        } else {
            0
        };
        if self.reservation.is_some() {
            let mut admit = |entries: usize| {
                let bytes = fence_bytes.saturating_add(entries.saturating_mul(entry_bytes));
                let mut index_bytes = if entries > 1 {
                    // A borrowed write workspace covers the required next index entry.
                    // Optional capacity for future blocks must come from free headroom.
                    let mut extra = self
                        .reservation
                        .as_ref()
                        .unwrap()
                        .sibling("spill_index_entry");
                    extra.try_grow(bytes)?;
                    extra
                } else {
                    self.reserve_write_scratch("spill_index_entry", bytes)?
                        .unwrap()
                };
                self.reservation.as_mut().unwrap().absorb(&mut index_bytes);
                Ok::<_, Error>(())
            };
            let admission = admit(extra_entries);
            match admission {
                Err(Error::MemoryLimitExceeded { .. }) if extra_entries > 1 => {
                    // Encoding already holds its scratch reservation. Only one more
                    // index entry is required to publish this block.
                    admit(1)?;
                    extra_entries = 1;
                }
                result => {
                    result?;
                }
            }
        }
        if let Some(index) = &mut self.compact_index {
            index.reserve_exact(extra_entries);
        } else {
            self.index.reserve_exact(extra_entries);
        }
        let write = match &self.file {
            Some(file) => file.write_all_at(&scratch, file_offset),
            None => self
                .identity
                .unwrap()
                .reopen(&self.path, true)
                .and_then(|file| file.write_all_at(&scratch, file_offset)),
        };
        if let Err(error) = write {
            if let Some(reservation) = self.reservation.as_mut() {
                reservation.shrink(fence_bytes);
            }
            return Err(error.into());
        }
        drop(scratch);
        self.write_offset = next_offset;
        self.row_count = next_row_count;
        if let (Some(bloom), Some(keys)) = (&mut self.bloom, keys) {
            for row in 0..n {
                bloom.insert(keys.key_at(row));
            }
        }
        if let Some(index) = &mut self.compact_index {
            index.push(BlockLocation {
                file_offset,
                block_len,
                row_count: row_count_u32,
            });
        } else {
            self.index.push(BlockIndexEntry {
                file_offset,
                block_len,
                row_count: row_count_u32,
                min_key: min_key.to_vec(),
                max_key: max_key.to_vec(),
            });
        }

        if let (Some(mgr), Some(st)) = (&self.spill_mgr, stats) {
            mgr.record_bytes_spilled(u64::from(block_len), st);
        }
        Ok(())
    }

    /// Finalize the run file (Sparse Block Index, optional Bloom Filter, Footer, patched Header)
    /// and return an immutable, `pread`-based [`RunFileReader`].
    pub fn finish(self, stats: Option<&AtomicExecutionStats>) -> Result<Arc<RunFileReader>> {
        if self.compact_index.is_some() {
            return Err(Error::InvalidSchema(
                "aggregate runs require an aggregate reader".into(),
            ));
        }
        self.seal(stats).map(|run| run.reader)
    }

    pub(crate) fn finish_aggregate(self, stats: &AtomicExecutionStats) -> Result<AggregateRun> {
        self.seal(Some(stats))
    }

    fn seal(mut self, stats: Option<&AtomicExecutionStats>) -> Result<AggregateRun> {
        let entries = self
            .compact_index
            .as_ref()
            .map_or(self.index.len(), Vec::len);
        let block_count = u32::try_from(entries)
            .map_err(|_| Error::Unsupported("run file block count exceeds u32::MAX".into()))?;

        let mut file = match self.file.take() {
            Some(file) => file,
            None => self.identity.unwrap().reopen(&self.path, true)?,
        };
        let index_offset = self.write_offset;
        file.seek(SeekFrom::Start(index_offset))?;
        let count = block_count.to_le_bytes();
        let mut idx_crc = crc32c(&count);
        file.write_all(&count)?;
        self.write_offset += count.len() as u64;
        let index = self
            .index
            .iter()
            .map(|entry| {
                (
                    entry.file_offset,
                    entry.block_len,
                    entry.row_count,
                    entry.min_key.as_slice(),
                    entry.max_key.as_slice(),
                )
            })
            .chain(self.compact_index.iter().flatten().map(|entry| {
                (
                    entry.file_offset,
                    entry.block_len,
                    entry.row_count,
                    &[][..],
                    &[][..],
                )
            }));
        for (file_offset, block_len, row_count, min_key, max_key) in index {
            let min_len = u32::try_from(min_key.len())
                .map_err(|_| Error::Unsupported("min_key exceeds u32::MAX".into()))?;
            let max_len = u32::try_from(max_key.len())
                .map_err(|_| Error::Unsupported("max_key exceeds u32::MAX".into()))?;
            let mut prefix = [0; 20];
            prefix[..8].copy_from_slice(&file_offset.to_le_bytes());
            prefix[8..12].copy_from_slice(&block_len.to_le_bytes());
            prefix[12..16].copy_from_slice(&row_count.to_le_bytes());
            prefix[16..20].copy_from_slice(&min_len.to_le_bytes());
            for bytes in [prefix.as_slice(), min_key, &max_len.to_le_bytes(), max_key] {
                file.write_all(bytes)?;
                idx_crc = crc32c_update(idx_crc, bytes);
                self.write_offset += bytes.len() as u64;
            }
        }
        file.write_all(&idx_crc.to_le_bytes())?;
        self.write_offset += 4;

        let mut flags = 0u32;
        if self.options.sorted {
            flags |= RUN_FLAG_SORTED;
        }
        if self.options.has_weights {
            flags |= RUN_FLAG_HAS_WEIGHTS;
        }
        let bloom_offset = if let Some(bloom) = &self.bloom {
            flags |= RUN_FLAG_HAS_BLOOM;
            let off = self.write_offset;
            self.write_offset += bloom.write_to(&mut file)?;
            off
        } else {
            0u64
        };

        // 16-byte checksummed footer
        let mut footer = [0u8; RUN_FOOTER_LEN];
        footer[0..8].copy_from_slice(&index_offset.to_le_bytes());
        footer[8..12].copy_from_slice(&RUN_MAGIC);
        let footer_crc = crc32c(&footer[0..12]);
        footer[12..16].copy_from_slice(&footer_crc.to_le_bytes());
        file.write_all(&footer)?;
        self.write_offset += RUN_FOOTER_LEN as u64;

        let tail_bytes = self.write_offset - index_offset;
        if let (Some(mgr), Some(st)) = (&self.spill_mgr, stats) {
            mgr.record_bytes_spilled(tail_bytes, st);
        }

        // Patch the 64-byte header at offset 0.
        let mut header = [0u8; RUN_HEADER_LEN];
        header[0..4].copy_from_slice(&RUN_MAGIC);
        header[4..8].copy_from_slice(&RUN_VERSION.to_le_bytes());
        header[8..12].copy_from_slice(&flags.to_le_bytes());
        header[12..16].copy_from_slice(&block_count.to_le_bytes());
        header[16..24].copy_from_slice(&self.row_count.to_le_bytes());
        header[24..32].copy_from_slice(&index_offset.to_le_bytes());
        header[32..40].copy_from_slice(&bloom_offset.to_le_bytes());
        header[40..48].copy_from_slice(&(RUN_HEADER_LEN as u64).to_le_bytes());
        header[48..52].copy_from_slice(&self.schema_len.to_le_bytes());
        // [52..60] reserved zeros
        let header_crc = crc32c(&header[4..60]);
        header[60..64].copy_from_slice(&header_crc.to_le_bytes());

        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header)?;
        file.flush()?;
        if self.spill_file.is_none() && file.metadata()?.len() != self.write_offset {
            return Err(Error::InvalidSchema(
                "RunFileWriter file length changed while sealing; use an exclusive non-append handle"
                    .into(),
            ));
        }

        let file = self.spill_file.is_none().then_some(file);
        Ok(AggregateRun {
            compact: self.compact_index,
            reader: Arc::new(RunFileReader {
                _spill_file: self.spill_file,
                path: self.path,
                file,
                identity: self.identity,
                schema: self.schema,
                sort_dirs: self.options.sort_dirs,
                flags,
                row_count: self.row_count,
                file_bytes: self.write_offset,
                index: self.index,
                bloom: self.bloom,
                _reservation: self.reservation,
            }),
        })
    }
}

/// Immutable, lock-free (`pread`) reader for a finalized `.run` or `.spine` file.
#[derive(Debug)]
pub struct RunFileReader {
    _spill_file: Option<Arc<SpillFile>>,
    path: PathBuf,
    file: Option<File>,
    identity: Option<FileIdentity>,
    schema: SchemaRef,
    sort_dirs: Vec<SortKeyDir>,
    flags: u32,
    row_count: u64,
    file_bytes: u64,
    index: Vec<BlockIndexEntry>,
    bloom: Option<BlockedBloomFilter>,
    _reservation: Option<MemoryReservation>,
}

/// Private aggregate replay reader. Unsorted runs have no fence keys, so a
/// replay stack need only retain the physical locations of their blocks.
pub(crate) struct AggregateRun {
    compact: Option<Vec<BlockLocation>>,
    reader: Arc<RunFileReader>,
}

struct BlockLocation {
    file_offset: u64,
    block_len: u32,
    row_count: u32,
}

impl AggregateRun {
    #[cfg(test)]
    pub(crate) fn from_reader(reader: Arc<RunFileReader>) -> Self {
        Self {
            reader,
            compact: None,
        }
    }

    pub(crate) fn block_count(&self) -> usize {
        self.compact
            .as_ref()
            .map_or_else(|| self.reader.block_count(), Vec::len)
    }

    pub(crate) fn has_weights(&self) -> bool {
        self.reader.has_weights()
    }

    #[cfg(test)]
    pub(crate) fn row_count(&self) -> u64 {
        self.reader.row_count()
    }

    pub(crate) fn read_block_reserved(
        &self,
        block_idx: usize,
        reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let Some(index) = &self.compact else {
            return self.reader.read_block_reserved(block_idx, reservation);
        };
        let location = index.get(block_idx).ok_or_else(|| {
            corrupt(
                &self.reader.path,
                format!("block_idx {block_idx} out of range"),
            )
        })?;
        let entry = BlockIndexEntry {
            file_offset: location.file_offset,
            block_len: location.block_len,
            row_count: location.row_count,
            min_key: Vec::new(),
            max_key: Vec::new(),
        };
        self.reader
            .read_block_reserved_entry(block_idx, &entry, reservation)
    }
}

pub(crate) struct DecodedRunBlock {
    pub batch: ExecBatch,
    pub keys: Option<EncodedKeys>,
    pub reservation: MemoryReservation,
}

/// Keep the charge with Arrow buffers through projection, slices, and batch clones.
pub(crate) fn retain_batch_reservation(
    batch: ExecBatch,
    mut reservation: MemoryReservation,
) -> Result<ExecBatch> {
    reservation.try_grow(batch_reservation_overhead(
        batch.num_columns(),
        batch.weights.is_some(),
    ))?;
    retain_shared_batch_reservation(batch, Arc::new(reservation))
}

pub(crate) fn batch_reservation_overhead(columns: usize, has_weights: bool) -> usize {
    columns
        .saturating_add(usize::from(has_weights))
        .saturating_mul(512)
}

pub(crate) fn retain_shared_batch_reservation(
    batch: ExecBatch,
    reservation: Arc<MemoryReservation>,
) -> Result<ExecBatch> {
    #[derive(Debug)]
    struct Allocation {
        _buffer: Buffer,
        _reservation: Arc<MemoryReservation>,
    }

    let wrap = |buffer: &Buffer| {
        let owner = Allocation {
            _buffer: buffer.clone(),
            _reservation: Arc::clone(&reservation),
        };
        let ptr = std::ptr::NonNull::from(buffer.as_slice()).cast();
        // SAFETY: the owner holds the original Arrow allocation and the exact immutable
        // slice at this address alive for the lifetime of the replacement buffer.
        unsafe { Buffer::from_custom_allocation(ptr, buffer.len(), Arc::new(owner)) }
    };
    let wrap_array = |array: &dyn Array| -> Result<_> {
        let data = array.to_data();
        let buffers = data.buffers().iter().map(&wrap).collect();
        let nulls = data.nulls().map(|nulls| {
            NullBuffer::new(BooleanBuffer::new(
                wrap(nulls.buffer()),
                nulls.offset(),
                nulls.len(),
            ))
        });
        Ok(make_array(
            data.into_builder().buffers(buffers).nulls(nulls).build()?,
        ))
    };
    let columns = batch
        .batch
        .columns()
        .iter()
        .map(|column| wrap_array(column.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let weights = batch
        .weights
        .as_ref()
        .map(|weights| {
            let arr = wrap_array(weights)?;
            Ok::<_, Error>(Int64Array::from(arr.to_data()))
        })
        .transpose()?;
    let record = if columns.is_empty() {
        batch.batch
    } else {
        RecordBatch::try_new(batch.schema(), columns)?
    };
    match weights {
        Some(weights) => ExecBatch::with_weights(record, weights),
        None => Ok(ExecBatch::new(record)),
    }
}

impl RunFileReader {
    /// Open and validate an existing `.run` or `.spine` file from disk.
    pub fn open_path(path: PathBuf) -> Result<Arc<Self>> {
        let file = File::open(&path)?;
        Self::open_file(None, path, file)
    }

    /// Open and validate a `.run` or `.spine` file from an open `File` handle.
    pub fn open_file(
        spill_file: Option<Arc<SpillFile>>,
        path: PathBuf,
        file: File,
    ) -> Result<Arc<Self>> {
        let file_bytes = file.metadata()?.len();
        let min_len = (RUN_HEADER_LEN + RUN_FOOTER_LEN) as u64;
        if file_bytes < min_len {
            return Err(corrupt(
                &path,
                format!("run file too short ({file_bytes} bytes, minimum {min_len})"),
            ));
        }

        // 1. Validate 16B Footer first.
        let footer = read_exact_at(
            &file,
            &path,
            file_bytes - RUN_FOOTER_LEN as u64,
            RUN_FOOTER_LEN,
        )?;
        if footer[8..12] != RUN_MAGIC {
            return Err(corrupt(
                &path,
                format!("invalid run footer magic: {:?}", &footer[8..12]),
            ));
        }
        let expected_footer_crc = u32::from_le_bytes(footer[12..16].try_into().unwrap());
        let actual_footer_crc = crc32c(&footer[0..12]);
        if actual_footer_crc != expected_footer_crc {
            return Err(corrupt(
                &path,
                format!(
                    "run footer CRC32C mismatch (expected 0x{expected_footer_crc:08x}, got 0x{actual_footer_crc:08x})"
                ),
            ));
        }
        let footer_index_offset = u64::from_le_bytes(footer[0..8].try_into().unwrap());

        // 2. Validate 64B Header.
        let header = read_exact_at(&file, &path, 0, RUN_HEADER_LEN)?;
        if header[0..4] != RUN_MAGIC {
            return Err(corrupt(
                &path,
                format!("invalid run header magic: {:?}", &header[0..4]),
            ));
        }
        let expected_header_crc = u32::from_le_bytes(header[60..64].try_into().unwrap());
        let actual_header_crc = crc32c(&header[4..60]);
        if actual_header_crc != expected_header_crc {
            return Err(corrupt(
                &path,
                format!(
                    "run header CRC32C mismatch (expected 0x{expected_header_crc:08x}, got 0x{actual_header_crc:08x})"
                ),
            ));
        }
        let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if version != RUN_VERSION {
            return Err(corrupt(
                &path,
                format!("unsupported run file version {version} (expected {RUN_VERSION})"),
            ));
        }
        let flags = u32::from_le_bytes(header[8..12].try_into().unwrap());
        if (flags & !KNOWN_RUN_FLAGS) != 0 {
            return Err(corrupt(
                &path,
                format!("unknown run file flags: 0x{flags:08x}"),
            ));
        }
        if header[52..60] != [0u8; 8] {
            return Err(corrupt(&path, "non-zero reserved bytes in run header"));
        }
        let block_count = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
        let row_count = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let index_offset = u64::from_le_bytes(header[24..32].try_into().unwrap());
        let bloom_offset = u64::from_le_bytes(header[32..40].try_into().unwrap());
        let schema_offset = u64::from_le_bytes(header[40..48].try_into().unwrap());
        let schema_len = u32::from_le_bytes(header[48..52].try_into().unwrap()) as u64;

        if index_offset != footer_index_offset {
            return Err(corrupt(
                &path,
                format!(
                    "header index_offset ({index_offset}) != footer index_offset ({footer_index_offset})"
                ),
            ));
        }
        if schema_offset != RUN_HEADER_LEN as u64 {
            return Err(corrupt(
                &path,
                format!("unexpected schema_offset {schema_offset}"),
            ));
        }
        let data_start = schema_offset
            .checked_add(schema_len)
            .ok_or_else(|| corrupt(&path, "schema_len overflow"))?;
        let footer_start = file_bytes - RUN_FOOTER_LEN as u64;
        if data_start > index_offset || index_offset > footer_start {
            return Err(corrupt(&path, "invalid section offsets in run header"));
        }

        let has_bloom = (flags & RUN_FLAG_HAS_BLOOM) != 0;
        let index_end = if has_bloom {
            if bloom_offset < index_offset || bloom_offset > footer_start {
                return Err(corrupt(&path, "invalid bloom_offset in run header"));
            }
            bloom_offset
        } else {
            if bloom_offset != 0 {
                return Err(corrupt(
                    &path,
                    "bloom_offset must be 0 when RUN_FLAG_HAS_BLOOM is unset",
                ));
            }
            footer_start
        };

        // 3. Decode Schema & Sort Descriptor.
        let schema_bytes = read_exact_at(
            &file,
            &path,
            schema_offset,
            usize::try_from(schema_len).map_err(|_| corrupt(&path, "schema_len overflow"))?,
        )?;
        let (schema, sort_dirs) = decode_schema_descriptor(&schema_bytes, &path)?;

        // 4. Decode & validate Sparse Block Index.
        let index_len = usize::try_from(index_end - index_offset)
            .map_err(|_| corrupt(&path, "index section length overflow"))?;
        if index_len < 8 {
            return Err(corrupt(&path, "sparse block index truncated"));
        }
        let idx_raw = read_exact_at(&file, &path, index_offset, index_len)?;
        let idx_body = &idx_raw[..idx_raw.len() - 4];
        let expected_idx_crc = u32::from_le_bytes(idx_raw[idx_raw.len() - 4..].try_into().unwrap());
        let actual_idx_crc = crc32c(idx_body);
        if actual_idx_crc != expected_idx_crc {
            return Err(corrupt(
                &path,
                format!(
                    "sparse block index CRC32C mismatch (expected 0x{expected_idx_crc:08x}, got 0x{actual_idx_crc:08x})"
                ),
            ));
        }

        let mut cur = idx_body;
        let idx_count = read_u32(&mut cur).map_err(|e| corrupt(&path, e.to_string()))? as usize;
        if idx_count != block_count {
            return Err(corrupt(
                &path,
                format!("index entry_count ({idx_count}) != header block_count ({block_count})"),
            ));
        }
        // Minimum bytes per entry: file_offset(8) + block_len(4) + row_count(4) + min_len(4) + max_len(4) = 24.
        if idx_count > cur.len() / 24 {
            return Err(corrupt(
                &path,
                format!("index entry_count {idx_count} exceeds section bounds"),
            ));
        }
        let mut index: Vec<BlockIndexEntry> = Vec::with_capacity(idx_count);
        let mut total_rows_check = 0u64;
        let mut next_offset = data_start;
        let sorted = (flags & RUN_FLAG_SORTED) != 0;
        for _ in 0..idx_count {
            let file_offset = read_u64(&mut cur).map_err(|e| corrupt(&path, e.to_string()))?;
            let block_len = read_u32(&mut cur).map_err(|e| corrupt(&path, e.to_string()))?;
            let b_rows = read_u32(&mut cur).map_err(|e| corrupt(&path, e.to_string()))?;
            let min_len = read_u32(&mut cur).map_err(|e| corrupt(&path, e.to_string()))? as usize;
            let min_key = read_slice(&mut cur, min_len)
                .map_err(|e| corrupt(&path, e.to_string()))?
                .to_vec();
            let max_len = read_u32(&mut cur).map_err(|e| corrupt(&path, e.to_string()))? as usize;
            let max_key = read_slice(&mut cur, max_len)
                .map_err(|e| corrupt(&path, e.to_string()))?
                .to_vec();
            let entry = BlockIndexEntry {
                file_offset,
                block_len,
                row_count: b_rows,
                min_key,
                max_key,
            };
            next_offset = validate_index_entry(
                &entry,
                next_offset,
                index_offset,
                index.last().map(|previous| previous.max_key.as_slice()),
                sorted,
                &path,
            )?;
            total_rows_check = total_rows_check
                .checked_add(u64::from(b_rows))
                .ok_or_else(|| corrupt(&path, "row count sum overflow"))?;
            index.push(entry);
        }
        if !cur.is_empty() {
            return Err(corrupt(
                &path,
                format!("sparse block index has {} trailing bytes", cur.len()),
            ));
        }
        if total_rows_check != row_count {
            return Err(corrupt(
                &path,
                format!("header row_count ({row_count}) != index sum ({total_rows_check})"),
            ));
        }
        if next_offset != index_offset {
            return Err(corrupt(
                &path,
                "indexed blocks do not fill the run data section",
            ));
        }

        // 5. Optional Blocked Bloom Filter.
        let bloom = if has_bloom {
            let bloom_len = usize::try_from(footer_start - bloom_offset)
                .map_err(|_| corrupt(&path, "bloom section length overflow"))?;
            let bloom_raw = read_exact_at(&file, &path, bloom_offset, bloom_len)?;
            Some(BlockedBloomFilter::decode(&bloom_raw, &path)?)
        } else {
            None
        };

        Ok(Arc::new(Self {
            _spill_file: spill_file,
            path,
            file: Some(file),
            identity: None,
            schema,
            sort_dirs,
            flags,
            row_count,
            file_bytes,
            index,
            bloom,
            _reservation: None,
        }))
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[inline]
    pub fn sort_dirs(&self) -> &[SortKeyDir] {
        &self.sort_dirs
    }

    #[inline]
    pub fn is_sorted(&self) -> bool {
        (self.flags & RUN_FLAG_SORTED) != 0
    }

    #[inline]
    pub fn has_weights(&self) -> bool {
        (self.flags & RUN_FLAG_HAS_WEIGHTS) != 0
    }

    #[inline]
    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    #[inline]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    #[inline]
    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    #[inline]
    pub fn index_entries(&self) -> &[BlockIndexEntry] {
        &self.index
    }

    #[inline]
    pub fn min_key(&self) -> Option<&[u8]> {
        self.index.first().map(|e| e.min_key.as_slice())
    }

    #[inline]
    pub fn max_key(&self) -> Option<&[u8]> {
        self.index.last().map(|e| e.max_key.as_slice())
    }

    /// Largest encoded block length in bytes.
    pub fn max_block_bytes(&self) -> usize {
        self.index
            .iter()
            .map(|e| e.block_len as usize)
            .max()
            .unwrap_or(0)
    }

    fn decoded_block_bound(&self, entry: &BlockIndexEntry) -> usize {
        // Fixed-width values, encoded keys, and exact-size view data total at most the encoded
        // length. Each view also builds 16 bytes per row and a validity bitmap. Arrow rounds
        // bitmap allocations, and each column has array and shared-buffer metadata.
        let rows = entry.row_count as usize;
        let view_columns = self
            .schema
            .fields()
            .iter()
            .filter(|f| {
                matches!(
                    f.data_type(),
                    ArrowDataType::Utf8View | ArrowDataType::BinaryView
                )
            })
            .count();
        let views = rows
            .saturating_mul(16)
            .saturating_add(rows.div_ceil(8))
            .saturating_mul(view_columns);
        let metadata = self
            .schema
            .fields()
            .len()
            .saturating_add(usize::from(self.has_weights()))
            .saturating_mul(384);
        let zero_col_estimate = if self.schema.fields().is_empty() {
            rows.saturating_mul(8).max(64)
        } else {
            0
        };
        (entry.block_len as usize)
            .saturating_add(views)
            .saturating_add(metadata)
            .saturating_add(zero_col_estimate)
    }

    pub(crate) fn max_block_read_bytes(&self) -> usize {
        self.index
            .iter()
            .map(|entry| self.block_read_bound(entry))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn max_retained_block_read_bytes(&self) -> usize {
        self.index
            .iter()
            .map(|entry| self.retained_block_headroom(entry, 0))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn retained_block_read_bytes(&self, block_idx: usize) -> Option<usize> {
        self.index
            .get(block_idx)
            .map(|entry| self.retained_block_headroom(entry, 0))
    }

    pub(crate) fn retained_block_headroom(
        &self,
        entry: &BlockIndexEntry,
        after_read: usize,
    ) -> usize {
        let wrappers = batch_reservation_overhead(self.schema.fields().len(), self.has_weights());
        // The serialized buffer is released before wrapping the decoded arrays or gathering
        // output. Both phases need room for the decoded block.
        self.decoded_block_bound(entry)
            .saturating_add((entry.block_len as usize).max(wrappers.saturating_add(after_read)))
    }

    pub(crate) fn block_gather_row_bound(&self, entry: &BlockIndexEntry) -> usize {
        let payload = if self.schema.fields().iter().any(|field| {
            matches!(
                field.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        }) {
            // A row's byte-view payload is at most the encoded size of the whole block.
            entry.block_len as usize
        } else {
            0
        };
        spill_gather_row_base_bytes(self.schema.fields().len()).saturating_add(payload)
    }

    fn block_read_bound(&self, entry: &BlockIndexEntry) -> usize {
        self.decoded_block_bound(entry)
            .saturating_add(entry.block_len as usize)
    }

    pub(crate) fn read_block_reserved(
        &self,
        block_idx: usize,
        reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let entry = self.block_entry(block_idx)?;
        self.read_block_reserved_entry(block_idx, entry, reservation)
    }

    fn read_block_reserved_entry(
        &self,
        block_idx: usize,
        entry: &BlockIndexEntry,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        reservation.try_grow(self.block_read_bound(entry))?;
        let (batch, keys) = self.read_block_entry(block_idx, entry)?;
        let live = exec_batch_memory_bytes(&batch)
            .saturating_add(keys.as_ref().map_or(0, EncodedKeys::memory_bytes));
        reservation.resize(live)?;
        Ok(DecodedRunBlock {
            batch,
            keys,
            reservation,
        })
    }

    pub(crate) fn read_batch_retained(
        &self,
        block_idx: usize,
        reservation: MemoryReservation,
    ) -> Result<ExecBatch> {
        let DecodedRunBlock {
            batch,
            keys,
            mut reservation,
        } = self.read_block_reserved(block_idx, reservation)?;
        drop(keys);
        reservation.resize(exec_batch_memory_bytes(&batch))?;
        retain_batch_reservation(batch, reservation)
    }

    /// Read and CRC-verify block `block_idx` via lock-free positional `pread`.
    pub fn read_block(&self, block_idx: usize) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let entry = self.block_entry(block_idx)?;
        self.read_block_entry(block_idx, entry)
    }

    fn read_block_entry(
        &self,
        block_idx: usize,
        entry: &BlockIndexEntry,
    ) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let read = |file| {
            read_exact_at(
                file,
                &self.path,
                entry.file_offset,
                entry.block_len as usize,
            )
        };
        let raw = match &self.file {
            Some(file) => read(file)?,
            None => read(&self.identity.unwrap().reopen(&self.path, false)?)?,
        };
        // The index was validated on open. Reject a disagreeing row count before the decoder
        // allocates buffers sized using the block header.
        if raw[4..8] != entry.row_count.to_le_bytes() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} row_count disagrees with index"),
            ));
        }
        let mut slice = raw.as_slice();
        let (batch, keys) = decode_keyed_exec_batch(&mut slice, Some(&self.schema))
            .map_err(|e| corrupt(&self.path, format!("block {block_idx} decode failed: {e}")))?;
        if !slice.is_empty() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} had {} trailing bytes", slice.len()),
            ));
        }
        if batch.num_rows() != entry.row_count as usize {
            return Err(corrupt(
                &self.path,
                format!(
                    "block {block_idx} row_count {} != index {}",
                    batch.num_rows(),
                    entry.row_count
                ),
            ));
        }
        validate_block_keys(
            keys.as_ref(),
            entry,
            self.is_sorted(),
            &self.path,
            block_idx,
        )?;
        if self.has_weights() != batch.weights.is_some() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} weights presence disagrees with run header"),
            ));
        }
        Ok((batch, keys))
    }

    fn block_entry(&self, block_idx: usize) -> Result<&BlockIndexEntry> {
        self.index.get(block_idx).ok_or_else(|| {
            corrupt(
                &self.path,
                format!(
                    "block_idx {block_idx} out of range (block_count={})",
                    self.index.len()
                ),
            )
        })
    }

    /// Fast O(1) key-absence check using global fence keys and optional `BlockedBloomFilter`.
    pub fn may_contain_key(&self, encoded_key: &[u8]) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        if encoded_key < self.index[0].min_key.as_slice()
            || encoded_key > self.index[self.index.len() - 1].max_key.as_slice()
        {
            return false;
        }
        match &self.bloom {
            Some(b) => b.may_contain(encoded_key),
            None => true,
        }
    }

    /// Binary search the Sparse Block Index for the first block whose `max_key >= encoded_key`.
    pub fn seek_block(&self, encoded_key: &[u8]) -> Option<usize> {
        if !self.is_sorted() || self.index.is_empty() {
            return None;
        }
        let idx = self
            .index
            .partition_point(|e| e.max_key.as_slice() < encoded_key);
        (idx < self.index.len()).then_some(idx)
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
        .saturating_add(crate::cdc::codec::BLOCK_HEADER_LEN)
        .saturating_add(columns.saturating_mul(256))
        .saturating_add(size_of::<BlockIndexEntry>())
}

pub(crate) fn spill_schema_bytes(schema: &SchemaRef) -> usize {
    schema.fields().iter().fold(8usize, |len, field| {
        len.saturating_add(6).saturating_add(field.name().len())
    })
}

fn spill_gather_row_base_bytes(columns: usize) -> usize {
    columns.saturating_mul(32).saturating_add(8)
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
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
    use arrow_array::{
        BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
        RecordBatchOptions, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_schema::{DataType as ArrowDataType, TimeUnit};

    use super::*;
    use crate::cdc::codec::{decode_exec_batch, decode_exec_batch_with_names};
    use crate::index::key::encode_sort_key_column;

    #[test]
    fn managed_run_closes_handles_and_keeps_budget_with_weighted_view_slices() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let (schema, batch, keys) = sample_all_types_batch();
        let options = RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            true,
        );
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            schema,
            options,
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        assert!(writer.file.is_none());
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
        let writer_bytes = memory.used_bytes();
        assert!(writer_bytes >= size_of::<BlockIndexEntry>());
        let reader = writer.finish(Some(&stats)).unwrap();
        assert!(reader.file.is_none());
        assert_eq!(memory.used_bytes(), writer_bytes);
        let DecodedRunBlock {
            batch: read,
            keys: read_keys,
            reservation,
        } = reader
            .read_block_reserved(0, memory.reserve("test_block", None))
            .unwrap();
        assert_eq!(read_keys.as_ref(), Some(&keys));
        let charged = retain_batch_reservation(read, reservation).unwrap();
        let slice = charged.slice(1, 2);
        drop(charged);
        let mut competing = memory.reserve("test_competing", None);
        competing
            .try_grow(memory.available_bytes() - reader.max_block_read_bytes() + 1)
            .unwrap();
        assert!(matches!(
            reader.read_block_reserved(0, memory.reserve("test_block", None)),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        drop(competing);
        drop(reader);
        assert_eq!(spill.active_file_count(), 0);
        assert!(memory.used_bytes() > 0);
        assert_eq!(slice.weights_slice(), batch.slice(1, 2).weights_slice());
        for column in [0, 7, 8] {
            assert_eq!(
                slice.batch.column(column),
                batch.slice(1, 2).batch.column(column)
            );
        }
        drop(slice);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn budgeted_spill_admits_one_index_entry_when_geometric_growth_will_not_fit() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let (schema, batch, keys) = sample_all_types_batch();
        let batch = batch.slice(0, 1);
        let keys = keys.slice(0, 1);
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            schema,
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                true,
            ),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        for _ in 0..8 {
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        assert_eq!(writer.index.capacity(), 8);
        let one_block = keyed_exec_batch_len(&batch, Some(&keys)).unwrap()
            + batch.num_columns() * 3
            + 2 * keys.key_at(0).len()
            + size_of::<BlockIndexEntry>();
        let mut competing = memory.reserve("test_competing", None);
        competing
            .try_grow(memory.available_bytes() - one_block)
            .unwrap();
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
        assert_eq!(writer.index.capacity(), 9);
        drop(competing);
        let reader = writer.finish(Some(&stats)).unwrap();
        assert_eq!(reader.row_count(), 9);
        assert_eq!(reader.max_key(), Some(keys.key_at(0)));
        drop(reader);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn aggregate_run_charges_compact_locations_and_reopens_as_format_v1() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let (schema, batch, _) = sample_all_types_batch();
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            schema,
            RunWriteOptions::unsorted(batch.weights.is_some()),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        writer.use_compact_index();
        let before = memory.used_bytes();
        for _ in 0..8 {
            writer.append_block(&batch, None, Some(&stats)).unwrap();
        }
        assert_eq!(memory.used_bytes() - before, 8 * size_of::<BlockLocation>());
        let run = writer.finish_aggregate(&stats).unwrap();
        assert_eq!(run.block_count(), 8);
        assert_eq!(run.row_count(), 8 * batch.num_rows() as u64);
        let reopened = RunFileReader::open_path(run.reader.path.clone()).unwrap();
        assert_eq!(reopened.block_count(), run.block_count());
        for block in 0..run.block_count() {
            let decoded = run
                .read_block_reserved(block, memory.reserve("test_read", None))
                .unwrap();
            assert_eq!(decoded.batch.batch, batch.batch);
            assert_eq!(decoded.batch.weights_slice(), batch.weights_slice());
            let (on_disk, _) = reopened.read_block(block).unwrap();
            assert_eq!(on_disk.batch, batch.batch);
            assert_eq!(on_disk.weights_slice(), batch.weights_slice());
        }
        drop(reopened);
        drop(run);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    #[test]
    fn borrowed_write_workspace_preserves_required_indexes_for_later_blocks() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
        let stats = AtomicExecutionStats::default();
        let (schema, batch, _) = sample_all_types_batch();
        let batch = batch.slice(0, 1);
        let new_writer = || {
            RunFileWriter::create_budgeted_spill(
                &spill,
                1,
                Arc::clone(&schema),
                RunWriteOptions::unsorted(batch.weights.is_some()),
                &stats,
                memory.reserve("test_index", None),
            )
            .unwrap()
        };
        let mut writer = new_writer();
        let mut other = new_writer();
        for _ in 0..2 {
            writer.append_block(&batch, None, Some(&stats)).unwrap();
        }
        other.append_block(&batch, None, Some(&stats)).unwrap();
        assert_eq!(writer.index.capacity(), 2);
        assert_eq!(other.index.capacity(), 1);

        let codec = keyed_exec_batch_len(&batch, None).unwrap() + batch.num_columns() * 3;
        let mut workspace = memory.reserve("test_write", None);
        workspace
            .try_grow(codec + 2 * size_of::<BlockIndexEntry>())
            .unwrap();
        let mut competing = memory.reserve("test_competing", None);
        competing.try_grow(memory.available_bytes()).unwrap();

        for writer in [&mut writer, &mut other] {
            writer
                .append_borrowed_row(&batch, 0, &stats, &mut workspace)
                .unwrap();
        }
        assert_eq!(workspace.reserved(), codec);
        assert_eq!(writer.index.len(), 3);
        assert_eq!(other.index.len(), 2);
        drop(workspace);
        drop(competing);
        let reader = writer.finish(Some(&stats)).unwrap();
        let other_reader = other.finish(Some(&stats)).unwrap();
        assert_eq!(reader.row_count(), 3);
        assert_eq!(other_reader.row_count(), 2);
        drop(reader);
        drop(other_reader);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    fn sample_all_types_batch() -> (SchemaRef, ExecBatch, EncodedKeys) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", ArrowDataType::Boolean, true),
            Field::new("i32", ArrowDataType::Int32, true),
            Field::new("i64", ArrowDataType::Int64, false),
            Field::new("u64", ArrowDataType::UInt64, true),
            Field::new("f32", ArrowDataType::Float32, true),
            Field::new("f64", ArrowDataType::Float64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("s", ArrowDataType::Utf8View, true),
            Field::new("bin", ArrowDataType::BinaryView, true),
        ]));
        let mut sb = StringViewBuilder::new();
        sb.append_value("short");
        sb.append_null();
        sb.append_value("a very long string view payload exceeding 12 bytes with\0nul");
        let mut bb = BinaryViewBuilder::new();
        bb.append_value(b"\x00\x01\xff");
        bb.append_value(b"binary payload\0longer than twelve bytes!");
        bb.append_null();

        let f64_vals = vec![
            Some(-0.0f64),
            Some(0.0f64),
            Some(f64::from_bits(0x7ff8_0000_0000_0001)),
        ];
        let f32_vals = vec![
            Some(-0.0f32),
            Some(0.0f32),
            Some(f32::from_bits(0x7fc0_0001)),
        ];
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
                Arc::new(Int32Array::from(vec![Some(-10), Some(0), None])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(UInt64Array::from(vec![Some(0), None, Some(u64::MAX)])),
                Arc::new(Float32Array::from(f32_vals)),
                Arc::new(Float64Array::from(f64_vals)),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(-5),
                    Some(100),
                    None,
                ])),
                Arc::new(sb.finish()),
                Arc::new(bb.finish()),
            ],
        )
        .unwrap();
        let weights = Int64Array::from(vec![1, -2, 5]);
        let eb = ExecBatch::with_weights(rb, weights).unwrap();
        let mut row_keys = vec![Vec::new(); 3];
        encode_sort_key_column(eb.batch.column(2).as_ref(), true, false, &mut row_keys).unwrap();
        let keys = EncodedKeys::from_row_keys(&row_keys).unwrap();
        (schema, eb, keys)
    }

    fn assert_decoded_batch(actual: &ExecBatch, expected: &ExecBatch) {
        assert_eq!(actual.schema(), expected.schema());
        assert_eq!(actual.num_rows(), expected.num_rows());
        assert_eq!(actual.weights_slice(), expected.weights_slice());
        for (index, (actual, expected)) in actual
            .batch
            .columns()
            .iter()
            .zip(expected.batch.columns())
            .enumerate()
        {
            match expected.data_type() {
                ArrowDataType::Float32 => {
                    let bits = |array: &dyn Array| {
                        array
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .unwrap()
                            .iter()
                            .map(|value| value.map(f32::to_bits))
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(bits(actual.as_ref()), bits(expected.as_ref()));
                }
                ArrowDataType::Float64 => {
                    let bits = |array: &dyn Array| {
                        array
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .unwrap()
                            .iter()
                            .map(|value| value.map(f64::to_bits))
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(bits(actual.as_ref()), bits(expected.as_ref()));
                }
                _ => assert!(actual.as_ref() == expected.as_ref(), "column {index}"),
            }
        }
    }

    #[test]
    fn keyed_columnar_block_roundtrip_and_cdc_rejection() {
        let (schema, eb, keys) = sample_all_types_batch();
        let mut buf = Vec::new();
        encode_keyed_exec_batch(&eb, Some(&keys), &mut buf).unwrap();

        // Keyless CDC decoder must reject FLAG_HAS_KEYS.
        let mut s_cdc = buf.as_slice();
        assert!(decode_exec_batch(&mut s_cdc, Some(&schema)).is_err());
        let mut s_cdc = buf.as_slice();
        assert!(decode_exec_batch_with_names(&mut s_cdc, None).is_err());

        // Keyed run decoder must round-trip losslessly (including -0.0 / +0.0 / NaN bits).
        let mut s_run = buf.as_slice();
        let (dec_eb, dec_keys) = decode_keyed_exec_batch(&mut s_run, Some(&schema)).unwrap();
        assert!(s_run.is_empty());
        assert_eq!(dec_keys.as_ref(), Some(&keys));
        assert_decoded_batch(&dec_eb, &eb);
    }

    #[test]
    fn encoder_and_writer_reject_invalid_packed_offsets() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, batch, valid_keys) = sample_all_types_batch();
        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            schema,
            RunWriteOptions::sorted(vec![], true),
            &stats,
        )
        .unwrap();
        let initial_offset = writer.bytes_written();
        for offsets in [
            vec![0, 1, 2],
            vec![1, 1, 2, 3],
            vec![0, 2, 1, 3],
            vec![0, 1, 2, 2],
        ] {
            let keys = EncodedKeys {
                offsets,
                bytes: b"abc".to_vec(),
            };
            let mut out = Vec::new();
            assert!(matches!(
                encode_keyed_exec_batch(&batch, Some(&keys), &mut out),
                Err(Error::InvalidSchema(_))
            ));
            assert!(out.is_empty());
            assert!(matches!(
                writer.append_block(&batch, Some(&keys), Some(&stats)),
                Err(Error::InvalidSchema(_))
            ));
            assert_eq!(writer.bytes_written(), initial_offset);
        }
        writer
            .append_block(&batch, Some(&valid_keys), Some(&stats))
            .unwrap();
        assert_eq!(writer.finish(Some(&stats)).unwrap().block_count(), 1);
    }

    #[test]
    fn writer_rejects_unordered_keys_within_and_across_blocks() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, batch, valid_keys) = sample_all_types_batch();
        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            schema,
            RunWriteOptions::sorted(vec![], true),
            &stats,
        )
        .unwrap();
        let unordered = valid_keys.take(&[1, 0, 2]).unwrap();
        assert!(matches!(
            writer.append_block(&batch, Some(&unordered), Some(&stats)),
            Err(Error::InvalidSchema(_))
        ));
        writer
            .append_block(&batch, Some(&valid_keys), Some(&stats))
            .unwrap();
        assert!(matches!(
            writer.append_block(&batch, Some(&valid_keys), Some(&stats)),
            Err(Error::InvalidSchema(_))
        ));
        let reader = writer.finish(Some(&stats)).unwrap();
        assert_eq!(reader.block_count(), 1);
        assert_eq!(reader.row_count(), 3);
    }

    #[test]
    fn index_and_block_validators_check_ranges_and_fences() {
        let path = Path::new("test.run");
        let entry = BlockIndexEntry {
            file_offset: 100,
            block_len: 32,
            row_count: 2,
            min_key: b"b".to_vec(),
            max_key: b"c".to_vec(),
        };
        assert_eq!(
            validate_index_entry(&entry, 100, 132, Some(b"b"), true, path).unwrap(),
            132
        );
        for (next_offset, section_end, previous_max, sorted) in [
            (99, 132, None, true),
            (101, 132, None, true),
            (100, 131, None, true),
            (100, 132, Some(&b"c"[..]), true),
            (100, 132, None, false),
        ] {
            assert!(matches!(
                validate_index_entry(&entry, next_offset, section_end, previous_max, sorted, path),
                Err(Error::SpillCorrupt { .. })
            ));
        }
        for invalid in [
            BlockIndexEntry {
                row_count: 0,
                ..entry.clone()
            },
            BlockIndexEntry {
                block_len: 0,
                ..entry.clone()
            },
            BlockIndexEntry {
                block_len: u32::MAX,
                ..entry.clone()
            },
            BlockIndexEntry {
                min_key: b"d".to_vec(),
                ..entry.clone()
            },
        ] {
            assert!(matches!(
                validate_index_entry(&invalid, 100, 132, None, true, path),
                Err(Error::SpillCorrupt { .. })
            ));
        }

        let keys = EncodedKeys::from_row_keys(&[b"b".to_vec(), b"c".to_vec()]).unwrap();
        let reversed = keys.take(&[1, 0]).unwrap();
        let wrong_fence = BlockIndexEntry {
            min_key: b"a".to_vec(),
            ..entry.clone()
        };
        validate_block_keys(Some(&keys), &entry, true, path, 0).unwrap();
        for (block_keys, index_entry, sorted) in [
            (None, &entry, true),
            (Some(&keys), &entry, false),
            (Some(&reversed), &entry, true),
            (Some(&keys), &wrong_fence, true),
        ] {
            assert!(matches!(
                validate_block_keys(block_keys, index_entry, sorted, path, 0),
                Err(Error::SpillCorrupt { .. })
            ));
        }
    }

    #[test]
    fn schema_descriptor_validator_rejects_counts_beyond_its_bounds() {
        let path = Path::new("test.run");
        assert!(matches!(
            decode_schema_descriptor(&u32::MAX.to_le_bytes(), path),
            Err(Error::SpillCorrupt { reason, .. }) if reason.contains("col_count")
        ));
        let mut descriptor = 0u32.to_le_bytes().to_vec();
        descriptor.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            decode_schema_descriptor(&descriptor, path),
            Err(Error::SpillCorrupt { reason, .. }) if reason.contains("sort_key_count")
        ));
    }

    #[test]
    fn standalone_weighted_sorted_run_reopens_across_equal_boundary_keys() {
        let mgr = SpillManager::ephemeral();
        let stats = AtomicExecutionStats::default();
        let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
        let path = handle.path().to_path_buf();
        let (schema, batch, keys) = sample_all_types_batch();
        let dirs = vec![SortKeyDir {
            asc: true,
            nulls_first: false,
        }];
        let mut options = RunWriteOptions::sorted(dirs.clone(), true);
        options.enable_bloom = true;
        options.expected_rows = 4;
        let mut writer =
            RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options).unwrap();
        for offset in 0..2 {
            writer
                .append_block(&batch.slice(offset, 2), Some(&keys.slice(offset, 2)), None)
                .unwrap();
        }
        drop(writer.finish(None).unwrap());

        let reader = RunFileReader::open_path(path).unwrap();
        assert_eq!(reader.schema(), &schema);
        assert_eq!(reader.sort_dirs(), dirs.as_slice());
        assert!(reader.is_sorted() && reader.has_weights());
        assert!(reader.bloom.is_some());
        assert_eq!(reader.block_count(), 2);
        assert_eq!(reader.row_count(), 4);
        for row in 0..batch.num_rows() {
            assert!(reader.may_contain_key(keys.key_at(row)));
        }
        assert_eq!(reader.seek_block(keys.key_at(0)), Some(0));
        assert_eq!(reader.seek_block(keys.key_at(1)), Some(0));
        assert_eq!(reader.seek_block(keys.key_at(2)), Some(1));
        assert!(!reader.may_contain_key(&[0xFF; 16]));
        assert_eq!(reader.seek_block(&[0xFF; 16]), None);
        for offset in 0..2 {
            let (decoded, decoded_keys) = reader.read_block(offset).unwrap();
            assert_eq!(decoded_keys, Some(keys.slice(offset, 2)));
            assert_decoded_batch(&decoded, &batch.slice(offset, 2));
        }
    }

    #[test]
    fn unsorted_unweighted_run_reopens_in_append_order() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, batch, _) = sample_all_types_batch();
        let batch = ExecBatch::new(batch.batch);
        let blocks = [batch.slice(2, 1), batch.slice(0, 2)];
        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            Arc::clone(&schema),
            RunWriteOptions::unsorted(false),
            &stats,
        )
        .unwrap();
        for block in &blocks {
            writer.append_block(block, None, Some(&stats)).unwrap();
        }
        let sealed = writer.finish(Some(&stats)).unwrap();
        let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
        assert_eq!(reader.schema(), &schema);
        assert!(!reader.is_sorted() && !reader.has_weights());
        assert!(reader.sort_dirs().is_empty());
        assert_eq!(reader.block_count(), blocks.len());
        assert_eq!(reader.row_count(), 3);
        assert_eq!(reader.seek_block(b"key"), None);
        for (index, expected) in blocks.iter().enumerate() {
            let (decoded, keys) = reader.read_block(index).unwrap();
            assert!(keys.is_none());
            assert_decoded_batch(&decoded, expected);
        }
    }

    #[test]
    fn empty_and_zero_column_runs_reopen_with_their_row_counts() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::empty());
        for weights in [vec![], vec![1, -3, 5]] {
            let options = RecordBatchOptions::new().with_row_count(Some(weights.len()));
            let rb =
                RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options).unwrap();
            let batch = ExecBatch::with_weights(rb, Int64Array::from(weights)).unwrap();
            let mut writer = RunFileWriter::create_spill(
                &mgr,
                1,
                Arc::clone(&schema),
                RunWriteOptions::unsorted(true),
                &stats,
            )
            .unwrap();
            writer.append_block(&batch, None, Some(&stats)).unwrap();
            let sealed = writer.finish(Some(&stats)).unwrap();
            let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
            assert_eq!(reader.schema(), &schema);
            assert_eq!(reader.row_count(), batch.num_rows() as u64);
            assert_eq!(reader.block_count(), usize::from(!batch.is_empty()));
            assert!(reader.has_weights());
            if !batch.is_empty() {
                let (decoded, keys) = reader.read_block(0).unwrap();
                assert!(keys.is_none());
                assert_decoded_batch(&decoded, &batch);
            }
        }
    }

    #[test]
    fn standalone_writer_checks_position_and_preserves_existing_run() {
        let mgr = SpillManager::ephemeral();
        let stats = AtomicExecutionStats::default();
        let (handle, mut file) = mgr.create_spill_file(1, &stats).unwrap();
        let path = handle.path().to_path_buf();
        let (schema, batch, _) = sample_all_types_batch();
        let options = RunWriteOptions::unsorted(true);
        file.seek(SeekFrom::Start(1)).unwrap();
        assert!(matches!(
            RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options.clone()),
            Err(Error::InvalidSchema(_))
        ));
        let read_write = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let file = read_write();
        assert_eq!(file.metadata().unwrap().len(), 0);
        let mut writer =
            RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options.clone())
                .unwrap();
        writer.append_block(&batch, None, None).unwrap();
        drop(writer.finish(None).unwrap());
        let bytes = std::fs::read(&path).unwrap();

        assert!(matches!(
            RunFileWriter::create_file(path.clone(), read_write(), schema, options),
            Err(Error::InvalidSchema(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(RunFileReader::open_path(path).unwrap().row_count(), 3);
    }

    #[test]
    fn standalone_writer_cannot_seal_with_an_append_handle() {
        let mgr = SpillManager::ephemeral();
        let stats = AtomicExecutionStats::default();
        let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
        drop(file);
        let path = handle.path().to_path_buf();
        let append = OpenOptions::new()
            .read(true)
            .append(true)
            .open(&path)
            .unwrap();
        let schema = Arc::new(Schema::empty());
        let writer =
            RunFileWriter::create_file(path, append, schema, RunWriteOptions::unsorted(false))
                .unwrap();
        assert!(matches!(writer.finish(None), Err(Error::InvalidSchema(_))));
    }

    #[test]
    fn writer_checks_column_types_and_nullable_values_before_append() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            Arc::clone(&schema),
            RunWriteOptions::unsorted(false),
            &stats,
        )
        .unwrap();
        let batch = |col: arrow_array::ArrayRef| {
            let field = Field::new("source", col.data_type().clone(), true);
            ExecBatch::new(
                RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col]).unwrap(),
            )
        };
        let initial_offset = writer.bytes_written();
        assert!(matches!(
            writer.append_block(
                &batch(Arc::new(Int32Array::from(vec![1]))),
                None,
                Some(&stats)
            ),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            writer.append_block(
                &batch(Arc::new(Int64Array::from(vec![None]))),
                None,
                Some(&stats)
            ),
            Err(Error::InvalidSchema(_))
        ));
        assert_eq!(writer.bytes_written(), initial_offset);
        writer
            .append_block(
                &batch(Arc::new(Int64Array::from(vec![1]))),
                None,
                Some(&stats),
            )
            .unwrap();
        let (read, _) = writer.finish(Some(&stats)).unwrap().read_block(0).unwrap();
        assert_eq!(read.schema(), schema);
        assert_eq!(read.num_rows(), 1);
    }

    #[test]
    fn truncated_block_reports_spill_path_and_read_range() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, batch, _) = sample_all_types_batch();
        let mut writer =
            RunFileWriter::create_spill(&mgr, 1, schema, RunWriteOptions::unsorted(true), &stats)
                .unwrap();
        writer.append_block(&batch, None, Some(&stats)).unwrap();
        let sealed = writer.finish(Some(&stats)).unwrap();
        let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
        let entry = &reader.index_entries()[0];

        // Simulate ordinary data loss after the reader has loaded the sparse index.
        OpenOptions::new()
            .write(true)
            .open(reader.path())
            .unwrap()
            .set_len(entry.file_offset + u64::from(entry.block_len) - 1)
            .unwrap();

        match reader.read_block(0).unwrap_err() {
            Error::SpillCorrupt { path, reason } => {
                assert_eq!(path.as_path(), reader.path());
                assert!(reason.contains(&format!(
                    "unexpected EOF reading {} bytes at offset {}",
                    entry.block_len, entry.file_offset
                )));
            }
            other => panic!("expected a corrupt spill, got {other:?}"),
        }
    }

    #[test]
    fn run_file_reports_crc_failures_for_each_damaged_region() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, eb, keys) = sample_all_types_batch();
        let opts = RunWriteOptions {
            sorted: true,
            has_weights: true,
            sort_dirs: vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            enable_bloom: true,
            expected_rows: 3,
        };
        let mut w =
            RunFileWriter::create_spill(&mgr, 1, Arc::clone(&schema), opts, &stats).unwrap();
        w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
        let sealed = w.finish(Some(&stats)).unwrap();
        let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
        reader.read_block(0).unwrap();
        let orig_bytes = std::fs::read(reader.path()).unwrap();
        let entry = &reader.index_entries()[0];
        let block_start = usize::try_from(entry.file_offset).unwrap();
        let block_end = block_start + entry.block_len as usize;
        let index_start = u64::from_le_bytes(orig_bytes[24..32].try_into().unwrap()) as usize;
        let bloom_start = u64::from_le_bytes(orig_bytes[32..40].try_into().unwrap()) as usize;
        let footer_start = orig_bytes.len() - RUN_FOOTER_LEN;
        assert_eq!(&orig_bytes[block_start..block_start + 4], b"FDBB");
        assert_eq!(block_end, index_start);
        assert!(block_start + BLOCK_HEADER_LEN < block_end);
        assert!(index_start + 4 < bloom_start && bloom_start + 12 < footer_start);

        // Flip one bit in each checksum's covered data, leaving its stored CRC intact.
        for (flip_pos, block_damage, message) in [
            (59, false, "run header CRC32C mismatch"),
            (block_start + 12, true, "ColumnarBlock CRC32C mismatch"),
            (block_end - 1, true, "ColumnarBlock CRC32C mismatch"),
            (index_start + 4, false, "sparse block index CRC32C mismatch"),
            (bloom_start + 12, false, "bloom filter CRC32C mismatch"),
            (footer_start, false, "run footer CRC32C mismatch"),
        ] {
            let mut corrupted = orig_bytes.clone();
            corrupted[flip_pos] ^= 1;
            let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
            drop(file);
            std::fs::write(handle.path(), &corrupted).unwrap();
            let open = RunFileReader::open_path(handle.path().to_path_buf());
            let error = if block_damage {
                open.expect("damaged block should leave file metadata readable")
                    .read_block(0)
                    .unwrap_err()
            } else {
                open.unwrap_err()
            };
            assert!(
                matches!(&error, Error::SpillCorrupt { path, reason }
                    if path.as_path() == handle.path() && reason.contains(message)),
                "expected {message} for bit flip at {flip_pos}, got {error:?}"
            );
        }
    }
}
