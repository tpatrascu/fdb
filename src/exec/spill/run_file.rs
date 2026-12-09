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
//! Used by Phase 4B ephemeral OLAP spills (`.run`) and Phase 5 durable `ColumnarSpine` runs
//! (`.spine`). `RunFileReader` uses positional `pread` (`FileExt::read_at`) for lock-free
//! concurrent block reads.

use std::fs::File;
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};

use crate::cdc::codec::{EncodedKeys, decode_keyed_exec_batch, encode_keyed_exec_batch};
use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb};
use crate::exec::spill::manager::{SpillFile, SpillManager};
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

    pub fn new(expected_keys: usize, hash_seed: u64) -> Self {
        let total_bits = expected_keys.max(64).saturating_mul(Self::BITS_PER_KEY);
        let num_blocks = total_bits
            .div_ceil(Self::BLOCK_BITS as usize)
            .clamp(1, (1 << 22) as usize) as u32;
        Self {
            num_blocks,
            hash_seed,
            data: vec![0u8; (num_blocks as usize) * Self::BLOCK_BYTES],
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

    fn encode(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&self.num_blocks.to_le_bytes());
        out.extend_from_slice(&self.hash_seed.to_le_bytes());
        out.extend_from_slice(&self.data);
        let checksum = crc32c(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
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

#[inline]
fn corrupt(path: &Path, reason: impl Into<String>) -> Error {
    Error::SpillCorrupt {
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

fn read_exact_at(file: &File, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    let mut pos = 0usize;
    while pos < len {
        let n = file.read_at(&mut buf[pos..], offset + pos as u64)?;
        if n == 0 {
            return Err(corrupt(
                path,
                format!("unexpected EOF reading {len} bytes at offset {offset} (read {pos})"),
            ));
        }
        pos += n;
    }
    Ok(buf)
}

fn encode_schema_descriptor(schema: &SchemaRef, sort_dirs: &[SortKeyDir]) -> Result<Vec<u8>> {
    let col_count = u32::try_from(schema.fields().len())
        .map_err(|_| Error::Unsupported("run file schema column count exceeds u32::MAX".into()))?;
    let sort_count = u32::try_from(sort_dirs.len())
        .map_err(|_| Error::Unsupported("run file sort key count exceeds u32::MAX".into()))?;
    let mut buf = Vec::new();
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

/// Sequential writer producing a checksummed Format v1 `.run` or `.spine` file.
pub struct RunFileWriter {
    spill_file: Option<Arc<SpillFile>>,
    spill_mgr: Option<Arc<SpillManager>>,
    path: PathBuf,
    writer: BufWriter<File>,
    schema: SchemaRef,
    options: RunWriteOptions,
    schema_len: u32,
    write_offset: u64,
    row_count: u64,
    index: Vec<BlockIndexEntry>,
    bloom: Option<BlockedBloomFilter>,
    scratch_block: Vec<u8>,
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
        )
    }

    /// Create a durable `.spine` / `.run` writer over an arbitrary `File` (used in Phase 5 and tests).
    pub fn create_file(
        path: PathBuf,
        file: File,
        schema: SchemaRef,
        options: RunWriteOptions,
    ) -> Result<Self> {
        Self::new_inner(None, None, path, file, schema, options, None)
    }

    fn new_inner(
        spill_file: Option<Arc<SpillFile>>,
        spill_mgr: Option<Arc<SpillManager>>,
        path: PathBuf,
        file: File,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<Self> {
        let schema_desc = encode_schema_descriptor(&schema, &options.sort_dirs)?;
        let schema_len = u32::try_from(schema_desc.len()).map_err(|_| {
            Error::Unsupported("run file schema descriptor exceeds u32::MAX".into())
        })?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let placeholder_header = [0u8; RUN_HEADER_LEN];
        writer.write_all(&placeholder_header)?;
        writer.write_all(&schema_desc)?;
        let write_offset = (RUN_HEADER_LEN + schema_desc.len()) as u64;
        if let (Some(mgr), Some(st)) = (&spill_mgr, stats) {
            mgr.record_bytes_spilled(write_offset, st);
        }
        let bloom = if options.enable_bloom && options.sorted {
            Some(BlockedBloomFilter::new(
                options.expected_rows,
                0x517C_C1B7_2722_0A95,
            ))
        } else {
            None
        };
        Ok(Self {
            spill_file,
            spill_mgr,
            path,
            writer,
            schema,
            options,
            schema_len,
            write_offset,
            row_count: 0,
            index: Vec::new(),
            bloom,
            scratch_block: Vec::new(),
        })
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

        let (min_key, max_key) = if let Some(k) = keys {
            if k.len() != n {
                return Err(Error::InvalidSchema(format!(
                    "EncodedKeys len {} != batch row count {n}",
                    k.len()
                )));
            }
            if let Some(prev) = self.index.last() {
                debug_assert!(
                    prev.max_key.as_slice() <= k.key_at(0),
                    "RunFileWriter blocks must be appended in non-decreasing key order"
                );
            }
            if let Some(bloom) = &mut self.bloom {
                for r in 0..n {
                    bloom.insert(k.key_at(r));
                }
            }
            (k.key_at(0).to_vec(), k.key_at(n - 1).to_vec())
        } else {
            (Vec::new(), Vec::new())
        };

        self.scratch_block.clear();
        encode_keyed_exec_batch(batch, keys, &mut self.scratch_block)?;
        let block_len = u32::try_from(self.scratch_block.len())
            .map_err(|_| Error::Unsupported("ColumnarBlock exceeds u32::MAX bytes".into()))?;
        let row_count_u32 = u32::try_from(n)
            .map_err(|_| Error::Unsupported("ColumnarBlock row count exceeds u32::MAX".into()))?;

        let file_offset = self.write_offset;
        self.writer.write_all(&self.scratch_block)?;
        self.write_offset = self
            .write_offset
            .checked_add(u64::from(block_len))
            .ok_or_else(|| Error::Unsupported("run file offset overflow".into()))?;
        self.row_count = self
            .row_count
            .checked_add(n as u64)
            .ok_or_else(|| Error::Unsupported("run file row count overflow".into()))?;
        self.index.push(BlockIndexEntry {
            file_offset,
            block_len,
            row_count: row_count_u32,
            min_key,
            max_key,
        });

        if let (Some(mgr), Some(st)) = (&self.spill_mgr, stats) {
            mgr.record_bytes_spilled(u64::from(block_len), st);
        }
        Ok(())
    }

    /// Finalize the run file (Sparse Block Index, optional Bloom Filter, Footer, patched Header)
    /// and return an immutable, `pread`-based [`RunFileReader`].
    pub fn finish(mut self, stats: Option<&AtomicExecutionStats>) -> Result<Arc<RunFileReader>> {
        let block_count = u32::try_from(self.index.len())
            .map_err(|_| Error::Unsupported("run file block count exceeds u32::MAX".into()))?;

        let index_offset = self.write_offset;
        let mut idx_buf = Vec::new();
        idx_buf.extend_from_slice(&block_count.to_le_bytes());
        for entry in &self.index {
            let min_len = u32::try_from(entry.min_key.len())
                .map_err(|_| Error::Unsupported("min_key exceeds u32::MAX".into()))?;
            let max_len = u32::try_from(entry.max_key.len())
                .map_err(|_| Error::Unsupported("max_key exceeds u32::MAX".into()))?;
            idx_buf.extend_from_slice(&entry.file_offset.to_le_bytes());
            idx_buf.extend_from_slice(&entry.block_len.to_le_bytes());
            idx_buf.extend_from_slice(&entry.row_count.to_le_bytes());
            idx_buf.extend_from_slice(&min_len.to_le_bytes());
            idx_buf.extend_from_slice(&entry.min_key);
            idx_buf.extend_from_slice(&max_len.to_le_bytes());
            idx_buf.extend_from_slice(&entry.max_key);
        }
        let idx_crc = crc32c(&idx_buf);
        idx_buf.extend_from_slice(&idx_crc.to_le_bytes());
        self.writer.write_all(&idx_buf)?;
        self.write_offset += idx_buf.len() as u64;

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
            let mut bloom_buf = Vec::new();
            bloom.encode(&mut bloom_buf);
            self.writer.write_all(&bloom_buf)?;
            self.write_offset += bloom_buf.len() as u64;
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
        self.writer.write_all(&footer)?;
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

        self.writer.flush()?;
        let mut file = self.writer.into_inner().map_err(|e| e.into_error())?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header)?;
        file.flush()?;

        Ok(Arc::new(RunFileReader {
            _spill_file: self.spill_file,
            path: self.path,
            file,
            schema: self.schema,
            sort_dirs: self.options.sort_dirs,
            flags,
            row_count: self.row_count,
            file_bytes: self.write_offset,
            index: self.index,
            bloom: self.bloom,
        }))
    }
}

/// Immutable, lock-free (`pread`) reader for a finalized `.run` or `.spine` file.
#[derive(Debug)]
pub struct RunFileReader {
    _spill_file: Option<Arc<SpillFile>>,
    path: PathBuf,
    file: File,
    schema: SchemaRef,
    sort_dirs: Vec<SortKeyDir>,
    flags: u32,
    row_count: u64,
    file_bytes: u64,
    index: Vec<BlockIndexEntry>,
    bloom: Option<BlockedBloomFilter>,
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
        let mut index = Vec::with_capacity(idx_count);
        let mut total_rows_check = 0u64;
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
            let end_off = file_offset
                .checked_add(u64::from(block_len))
                .ok_or_else(|| corrupt(&path, "block end offset overflow"))?;
            if file_offset < data_start || end_off > index_offset {
                return Err(corrupt(
                    &path,
                    format!(
                        "block range [{file_offset}..{end_off}) outside data region [{data_start}..{index_offset})"
                    ),
                ));
            }
            total_rows_check = total_rows_check
                .checked_add(u64::from(b_rows))
                .ok_or_else(|| corrupt(&path, "row count sum overflow"))?;
            index.push(BlockIndexEntry {
                file_offset,
                block_len,
                row_count: b_rows,
                min_key,
                max_key,
            });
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
            file,
            schema,
            sort_dirs,
            flags,
            row_count,
            file_bytes,
            index,
            bloom,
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

    /// Estimate the largest single block's decoded memory footprint in bytes.
    pub fn max_block_bytes(&self) -> usize {
        self.index
            .iter()
            .map(|e| e.block_len as usize)
            .max()
            .unwrap_or(0)
    }

    /// Read and CRC-verify block `block_idx` via lock-free positional `pread`.
    pub fn read_block(&self, block_idx: usize) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let entry = self.index.get(block_idx).ok_or_else(|| {
            corrupt(
                &self.path,
                format!(
                    "block_idx {block_idx} out of range (block_count={})",
                    self.index.len()
                ),
            )
        })?;
        let raw = read_exact_at(
            &self.file,
            &self.path,
            entry.file_offset,
            entry.block_len as usize,
        )?;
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
        if self.is_sorted() && keys.is_none() {
            return Err(corrupt(
                &self.path,
                format!("sorted run block {block_idx} missing FLAG_HAS_KEYS"),
            ));
        }
        if self.has_weights() != batch.weights.is_some() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} weights presence disagrees with run header"),
            ));
        }
        Ok((batch, keys))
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

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write;

    use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
    use arrow_array::{
        BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
        TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_schema::{DataType as ArrowDataType, TimeUnit};

    use super::*;
    use crate::cdc::codec::decode_exec_batch;
    use crate::index::key::encode_sort_key_column;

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
        bb.append_value(b"binary payload longer than twelve bytes!");
        bb.append_null();

        let f64_vals = vec![
            Some(-0.0f64),
            Some(0.0f64),
            Some(f64::from_bits(0x7ff8_0000_0000_0001)),
        ];
        let f32_vals = vec![Some(-0.0f32), Some(0.0f32), Some(f32::NAN)];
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

    #[test]
    fn keyed_columnar_block_roundtrip_and_cdc_rejection() {
        let (schema, eb, keys) = sample_all_types_batch();
        let mut buf = Vec::new();
        encode_keyed_exec_batch(&eb, Some(&keys), &mut buf).unwrap();

        // Keyless CDC decoder must reject FLAG_HAS_KEYS.
        let mut s_cdc = buf.as_slice();
        assert!(decode_exec_batch(&mut s_cdc, Some(&schema)).is_err());

        // Keyed run decoder must round-trip losslessly (including -0.0 / +0.0 / NaN bits).
        let mut s_run = buf.as_slice();
        let (dec_eb, dec_keys) = decode_keyed_exec_batch(&mut s_run, Some(&schema)).unwrap();
        assert!(s_run.is_empty());
        assert_eq!(dec_keys.as_ref(), Some(&keys));
        assert_eq!(dec_eb.weights_slice(), eb.weights_slice());
        let f64_orig = eb
            .batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let f64_dec = dec_eb
            .batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..3 {
            assert_eq!(f64_orig.value(i).to_bits(), f64_dec.value(i).to_bits());
        }
    }

    #[test]
    fn run_file_roundtrip_bloom_seek_and_corruption_detection() {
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
        let reader = w.finish(Some(&stats)).unwrap();
        assert_eq!(reader.block_count(), 1);
        assert_eq!(reader.row_count(), 3);
        assert!(reader.may_contain_key(keys.key_at(1)));
        assert_eq!(reader.seek_block(keys.key_at(0)), Some(0));
        assert_eq!(reader.seek_block(keys.key_at(2)), Some(0));
        assert_eq!(reader.seek_block(&[0xFF; 16]), None);

        let (rb, rkeys) = reader.read_block(0).unwrap();
        assert_eq!(rb.num_rows(), 3);
        assert_eq!(rkeys.unwrap(), keys);

        // Corruption checks: copy file, flip bytes in header / block / footer -> SpillCorrupt.
        let orig_bytes = std::fs::read(reader.path()).unwrap();
        for &flip_pos in &[10usize, orig_bytes.len() - 2, RUN_HEADER_LEN + 20] {
            let mut corrupted = orig_bytes.clone();
            corrupted[flip_pos] ^= 0xFF;
            let cpath = mgr.dir().join(format!("corrupt_{flip_pos}.run"));
            {
                let mut f = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&cpath)
                    .unwrap();
                f.write_all(&corrupted).unwrap();
            }
            let res =
                RunFileReader::open_path(cpath.clone()).and_then(|r| r.read_block(0).map(|_| ()));
            assert!(
                matches!(res, Err(Error::SpillCorrupt { .. })),
                "expected SpillCorrupt for bit flip at {flip_pos}, got {res:?}"
            );
            let _ = std::fs::remove_file(&cpath);
        }
    }
}
