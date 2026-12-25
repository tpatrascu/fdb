//! Bounded block-index metadata for `.run` / `.spine` files (A1.2.5).
//!
//! The persisted sparse block index keeps its current layout: a `u32` entry count, then per
//! block `file_offset: u64, block_len: u32, row_count: u32, min_len: u32, min_key, max_len: u32,
//! max_key`, then a CRC32C over the count and entries. Only its resident representation changes:
//!
//! - Writers keep full entries in memory while they fit a small budget. Past it, existing and
//!   following entries stream to a managed temporary file in serialized order. Seal copies that
//!   file into the run at the normal index offset with an incremental CRC; the temporary file is
//!   then discarded, so a sealed run reopens independently.
//! - Large directories page fixed-width records into a temporary file with one cached page
//!   and a budgeted sample of fence anchors. Exact fence comparisons read the
//!   sealed index itself through bounded stack scratch.
//! - Reopen streams the index through a bounded chunk buffer and validates every entry before
//!   exposing the reader.

use std::cmp::Ordering;
use std::fs::File;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::run_file::{LeasedFile, RunFdPool, WritableRun};
use crate::checksum::crc32c_update;
use crate::error::{Error, Result};
use crate::exec::spill::manager::{SpillFile, SpillManager};
use crate::exec::spill::memory::MemoryReservation;
use crate::exec::spill::{map_spill_read_error, spill_corrupt as corrupt};
use crate::exec::stop;

/// Serialized prefix of one entry: `file_offset`, `block_len`, `row_count`, `min_len`.
pub(crate) const ENTRY_PREFIX_LEN: usize = 20;
/// Smallest serialized entry (two empty fences).
pub(crate) const MIN_ENTRY_LEN: usize = ENTRY_PREFIX_LEN + 4;

/// Resident full-entry budget before a writer or reader pages its index. Every retained run holds
/// this much, so under a small limit a larger floor lets wide fences starve the next flush.
#[inline]
pub(crate) fn resident_index_budget(limit_bytes: Option<usize>) -> usize {
    limit_bytes.map_or(1024 * 1024, |limit| {
        (limit / 64).clamp(4 * 1024, 1024 * 1024)
    })
}

/// Budget for sampled fence anchors retained beside paged locations.
#[inline]
pub(crate) fn anchor_budget(limit_bytes: Option<usize>) -> usize {
    limit_bytes.map_or(16 * 1024, |limit| (limit / 256).clamp(2 * 1024, 16 * 1024))
}

#[cfg(test)]
pub(crate) fn serialized_entry_len(min_len: usize, max_len: usize) -> usize {
    MIN_ENTRY_LEN
        .saturating_add(min_len)
        .saturating_add(max_len)
}

const UNMANAGED_PREFIX: &str = "l_";
const UNMANAGED_SUFFIX: &str = ".loc";

/// The process id and sequence of an unmanaged [`IndexSpool`] file name.
pub(super) fn parse_unmanaged_file_name(name: &str) -> Option<(&str, &str)> {
    name.strip_prefix(UNMANAGED_PREFIX)?
        .strip_suffix(UNMANAGED_SUFFIX)?
        .split_once('_')
}

/// One block's location in the data section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockLocation {
    pub(crate) file_offset: u64,
    pub(crate) block_len: u32,
    pub(crate) row_count: u32,
}

/// A block location plus the offset of its entry within the serialized index (relative to the
/// first entry, after the `u32` count). Readers add the index body offset.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PagedLoc {
    pub(crate) loc: BlockLocation,
    pub(crate) entry_offset: u64,
}

/// Once the location vector would outgrow its independent budget, write
/// fixed-width records. All clones of the reader share one charged page.
/// The on-disk V1 index remains the only source of truth on reopen.
#[derive(Debug, Default)]
pub(super) struct Locations {
    resident: Vec<PagedLoc>,
    storage: Option<Box<LocationFile>>,
    count: usize,
    max_rows: u32,
    max_len: u32,
    pub(super) base: u64,
}

const LOCATION_BYTES: usize = 24;
const PAGE_RECORDS: usize = 32;

#[derive(Debug)]
struct LocationFile {
    spool: IndexSpool,
    page: std::sync::Mutex<(Option<usize>, [u8; LOCATION_BYTES * PAGE_RECORDS])>,
}

impl Locations {
    pub(super) const PAGE_CHARGE: usize =
        size_of::<LocationFile>().div_ceil(LOCATION_BYTES) * LOCATION_BYTES;

    pub(super) fn len(&self) -> usize {
        self.count
    }

    pub(super) fn capacity(&self) -> usize {
        if self.storage.is_some() {
            Self::PAGE_CHARGE / LOCATION_BYTES
        } else {
            self.resident.capacity()
        }
    }

    pub(super) fn on_disk(&self) -> bool {
        self.storage.is_some()
    }

    pub(super) fn reserve_exact(&mut self, n: usize) {
        if !self.on_disk() {
            self.resident.reserve_exact(n);
        }
    }

    pub(super) fn page(
        &mut self,
        mgr: Option<&Arc<SpillManager>>,
        run_path: &Path,
        pool: &Arc<RunFdPool>,
    ) -> Result<()> {
        let mut spool = IndexSpool::create(mgr, run_path, pool)?;
        for entry in &self.resident {
            Self::append(&mut spool, *entry)?;
        }
        self.resident = Vec::new();
        self.storage = Some(Box::new(LocationFile {
            spool,
            page: std::sync::Mutex::new((None, [0; LOCATION_BYTES * PAGE_RECORDS])),
        }));
        Ok(())
    }

    /// Path of the temporary location file, once the directory is paged.
    #[cfg(test)]
    pub(super) fn path(&self) -> Option<&Path> {
        self.storage.as_ref().map(|file| file.spool.path.as_path())
    }

    fn append(spool: &mut IndexSpool, entry: PagedLoc) -> Result<()> {
        #[cfg(any(test, feature = "test-hooks"))]
        super::run_file::injected_run_write()?;
        let mut bytes = [0; LOCATION_BYTES];
        bytes[..8].copy_from_slice(&entry.loc.file_offset.to_le_bytes());
        bytes[8..12].copy_from_slice(&entry.loc.block_len.to_le_bytes());
        bytes[12..16].copy_from_slice(&entry.loc.row_count.to_le_bytes());
        bytes[16..].copy_from_slice(&entry.entry_offset.to_le_bytes());
        let _growth = spool
            .fd_pool
            .grow_run(spool.spill_file.as_ref(), LOCATION_BYTES as u64)?;
        spool
            .file
            .lease(&spool.path)?
            .write_all_at(&bytes, spool.len)?;
        spool.len += LOCATION_BYTES as u64;
        Ok(())
    }

    pub(super) fn push(&mut self, entry: PagedLoc) -> Result<()> {
        match &mut self.storage {
            Some(storage) => Self::append(&mut storage.spool, entry)?,
            None => self.resident.push(entry),
        }
        self.count += 1;
        self.max_rows = self.max_rows.max(entry.loc.row_count);
        self.max_len = self.max_len.max(entry.loc.block_len);
        Ok(())
    }

    pub(super) fn get(&self, block: usize) -> Result<Option<PagedLoc>> {
        if block >= self.count {
            return Ok(None);
        }
        let mut entry = if let Some(storage) = &self.storage {
            let start = block / PAGE_RECORDS * PAGE_RECORDS;
            let mut page = storage.page.lock().unwrap();
            if page.0 != Some(start) {
                let spool = &storage.spool;
                let len = (self.count - start).min(PAGE_RECORDS) * LOCATION_BYTES;
                page.0 = None;
                let offset = start as u64 * LOCATION_BYTES as u64;
                spool
                    .file
                    .lease(&spool.path)?
                    .read_exact_at(&mut page.1[..len], offset)
                    .map_err(|err| {
                        map_spill_read_error(
                            &spool.path,
                            format_args!("location page at {offset}"),
                            err,
                        )
                    })?;
                page.0 = Some(start);
            }
            let bytes = &page.1[(block - start) * LOCATION_BYTES..];
            PagedLoc {
                loc: BlockLocation {
                    file_offset: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
                    block_len: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
                    row_count: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
                },
                entry_offset: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            }
        } else {
            self.resident[block]
        };
        entry.entry_offset = entry
            .entry_offset
            .checked_add(self.base)
            .ok_or_else(|| Error::InvalidSchema("location offset overflow".into()))?;
        Ok(Some(entry))
    }

    /// The bounds used in fan-in planning are monotone in both dimensions.
    pub(super) fn max_metric(&self, f: impl Fn(BlockLocation) -> usize) -> usize {
        if self.on_disk() {
            f(BlockLocation {
                file_offset: 0,
                block_len: self.max_len,
                row_count: self.max_rows,
            })
        } else {
            self.resident.iter().map(|p| f(p.loc)).max().unwrap_or(0)
        }
    }
}

pub(crate) type Anchor = (usize, Vec<u8>, Vec<u8>);

#[inline]
pub(crate) fn anchor_cost(min: &[u8], max: &[u8]) -> usize {
    size_of::<Anchor>()
        .saturating_add(min.len())
        .saturating_add(max.len())
}

/// Online fence-anchor sampler with a hard byte budget. When the budget fills, the stride
/// doubles and anchors off the new stride are dropped, so density falls as the run grows. A
/// single pair larger than the budget contributes no anchor.
#[derive(Debug)]
pub(crate) struct AnchorSampler {
    pub(crate) anchors: Vec<Anchor>,
    stride: usize,
    bytes: usize,
    budget: usize,
}

impl AnchorSampler {
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            anchors: Vec::new(),
            stride: 1,
            bytes: 0,
            budget,
        }
    }

    /// Bytes charged for retained anchors (keys plus tuple slots, excluding spare capacity).
    #[inline]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Offer block `block`'s fences. `take` produces owned keys only when the anchor is kept.
    pub(crate) fn offer(
        &mut self,
        block: usize,
        min: &[u8],
        max: &[u8],
        take: impl FnOnce() -> (Vec<u8>, Vec<u8>),
    ) {
        let cost = anchor_cost(min, max);
        if cost > self.budget {
            return;
        }
        while block.is_multiple_of(self.stride) && self.bytes.saturating_add(cost) > self.budget {
            self.stride = self.stride.saturating_mul(2);
            let stride = self.stride;
            let mut bytes = 0usize;
            self.anchors.retain(|(b, min, max)| {
                let keep = b.is_multiple_of(stride);
                if keep {
                    bytes = bytes.saturating_add(anchor_cost(min, max));
                }
                keep
            });
            self.anchors.shrink_to_fit();
            self.bytes = bytes;
        }
        if !block.is_multiple_of(self.stride) {
            return;
        }
        let (min, max) = take();
        self.bytes = self.bytes.saturating_add(cost);
        self.anchors.reserve_exact(1);
        self.anchors.push((block, min, max));
    }

    pub(crate) fn finish(mut self) -> Vec<Anchor> {
        self.anchors.shrink_to_fit();
        self.anchors
    }
}

/// Exact resident bytes of a paged index (locations and anchors with their key capacities).
pub(crate) fn paged_index_bytes(locs_capacity: usize, anchors: &[Anchor]) -> usize {
    locs_capacity
        .saturating_mul(size_of::<PagedLoc>())
        .saturating_add(anchors.capacity_bytes())
}

trait AnchorBytes {
    fn capacity_bytes(&self) -> usize;
}

impl AnchorBytes for [Anchor] {
    fn capacity_bytes(&self) -> usize {
        self.iter().fold(
            self.len().saturating_mul(size_of::<Anchor>()),
            |total, (_, min, max)| {
                total
                    .saturating_add(min.capacity())
                    .saturating_add(max.capacity())
            },
        )
    }
}

// =========================================================================
// Writer-side temporary index storage
// =========================================================================

/// Managed temporary file holding serialized index entries for one writer. Unlinked on drop.
#[derive(Debug)]
pub(crate) struct IndexSpool {
    file: WritableRun,
    path: PathBuf,
    spill_file: Option<Arc<SpillFile>>,
    fd_pool: Arc<RunFdPool>,
    unmanaged: bool,
    len: u64,
}

impl Drop for IndexSpool {
    fn drop(&mut self) {
        if self.unmanaged {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl IndexSpool {
    /// Create the temporary index file under `spill_mgr` (swept as an orphan after a crash), or
    /// beside `run_path` without one. A spill directory sweeps both after a crash.
    pub(crate) fn create(
        spill_mgr: Option<&Arc<SpillManager>>,
        run_path: &Path,
        pool: &Arc<RunFdPool>,
    ) -> Result<Self> {
        match spill_mgr {
            Some(mgr) => {
                let (handle, file) = pool.open_new(|| mgr.create_index_file())?;
                Ok(Self {
                    path: handle.path().to_path_buf(),
                    file: WritableRun::new(pool, file)?,
                    spill_file: Some(handle),
                    fd_pool: Arc::clone(pool),
                    unmanaged: false,
                    len: 0,
                })
            }
            None => {
                // Unique, since one run may be open several times.
                let path = run_path.with_file_name(format!(
                    "{UNMANAGED_PREFIX}{}_{}{UNMANAGED_SUFFIX}",
                    std::process::id(),
                    super::run_file::next_run_uid(),
                ));
                let ((), file) =
                    pool.open_new(|| Ok(((), crate::private_fs::create_new(&path)?)))?;
                let file = WritableRun::new(pool, file).inspect_err(|_| {
                    let _ = std::fs::remove_file(&path);
                })?;
                Ok(Self {
                    file,
                    path,
                    spill_file: None,
                    fd_pool: Arc::clone(pool),
                    unmanaged: true,
                    len: 0,
                })
            }
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Append one serialized entry without heap scratch. Returns its offset.
    pub(crate) fn append(
        &mut self,
        file_offset: u64,
        block_len: u32,
        row_count: u32,
        min_key: &[u8],
        max_key: &[u8],
    ) -> Result<u64> {
        let min_len = u32::try_from(min_key.len())
            .map_err(|_| Error::Unsupported("min_key exceeds u32::MAX".into()))?;
        let max_len = u32::try_from(max_key.len())
            .map_err(|_| Error::Unsupported("max_key exceeds u32::MAX".into()))?;
        let mut prefix = [0u8; ENTRY_PREFIX_LEN];
        prefix[..8].copy_from_slice(&file_offset.to_le_bytes());
        prefix[8..12].copy_from_slice(&block_len.to_le_bytes());
        prefix[12..16].copy_from_slice(&row_count.to_le_bytes());
        prefix[16..20].copy_from_slice(&min_len.to_le_bytes());
        let _growth = self.fd_pool.grow_run(
            self.spill_file.as_ref(),
            (ENTRY_PREFIX_LEN + 4) as u64 + u64::from(min_len) + u64::from(max_len),
        )?;
        let start = self.len;
        let mut at = start;
        #[cfg(any(test, feature = "test-hooks"))]
        super::run_file::injected_run_write()?;
        let file = self.file.lease(&self.path)?;
        for bytes in [&prefix[..], min_key, &max_len.to_le_bytes(), max_key] {
            file.write_all_at(bytes, at)?;
            at += bytes.len() as u64;
        }
        self.len = at;
        Ok(start)
    }

    /// Copy every entry to `out`, updating `crc`. Uses stack scratch, and releases its lease
    /// before each write, so `out` may lease from the same pool.
    pub(crate) fn copy_into(&self, out: &mut impl std::io::Write, mut crc: u32) -> Result<u32> {
        let mut buf = [0u8; 8192];
        let mut pos = 0u64;
        while pos < self.len {
            stop::check()?;
            let n = (self.len - pos).min(buf.len() as u64) as usize;
            let file = self.file.lease(&self.path)?;
            file.read_exact_at(&mut buf[..n], pos).map_err(|error| {
                map_spill_read_error(&self.path, format_args!("copying index at {pos}"), error)
            })?;
            drop(file);
            out.write_all(&buf[..n])?;
            crc = crc32c_update(crc, &buf[..n]);
            pos += n as u64;
        }
        Ok(crc)
    }
}

// =========================================================================
// Exact on-disk fence access
// =========================================================================

/// Which fence of an entry to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fence {
    Min,
    Max,
}

/// Locate a fence of the entry at absolute `entry_offset` bounded by `max_end` (exclusive):
/// returns `(offset, len)` of its bytes, rejecting length overflow or spans past `max_end`.
pub(crate) fn fence_span(
    file: &File,
    path: &Path,
    entry_offset: u64,
    max_end: u64,
    fence: Fence,
) -> Result<(u64, usize)> {
    let mut len_buf = [0u8; 4];
    let read = |buf: &mut [u8], at: u64| {
        file.read_exact_at(buf, at).map_err(|error| {
            map_spill_read_error(path, format_args!("reading index fence at {at}"), error)
        })
    };
    let min_len_at = entry_offset
        .checked_add(16)
        .ok_or_else(|| corrupt(path, "index fence entry offset overflow"))?;
    let min_at = entry_offset
        .checked_add(ENTRY_PREFIX_LEN as u64)
        .ok_or_else(|| corrupt(path, "index fence min_key offset overflow"))?;
    if min_at > max_end {
        return Err(corrupt(path, "index fence prefix exceeds index bounds"));
    }
    read(&mut len_buf, min_len_at)?;
    let min_len = u32::from_le_bytes(len_buf) as u64;
    let max_len_at = min_at
        .checked_add(min_len)
        .ok_or_else(|| corrupt(path, "index min_key length overflow"))?;
    let max_at = max_len_at
        .checked_add(4)
        .ok_or_else(|| corrupt(path, "index max_key offset overflow"))?;
    if max_at > max_end {
        return Err(corrupt(path, "index min_key exceeds index bounds"));
    }
    match fence {
        Fence::Min => Ok((min_at, min_len as usize)),
        Fence::Max => {
            read(&mut len_buf, max_len_at)?;
            let max_len = u32::from_le_bytes(len_buf) as u64;
            let max_end_pos = max_at
                .checked_add(max_len)
                .ok_or_else(|| corrupt(path, "index max_key length overflow"))?;
            if max_end_pos > max_end {
                return Err(corrupt(path, "index max_key exceeds index bounds"));
            }
            Ok((max_at, max_len as usize))
        }
    }
}

/// Compare the on-disk key at `(offset, len)` with `target` using bounded stack scratch.
pub(crate) fn compare_disk_key(
    file: &File,
    path: &Path,
    offset: u64,
    len: usize,
    target: &[u8],
) -> Result<Ordering> {
    let mut buf = [0u8; 512];
    let mut pos = 0usize;
    while pos < len {
        let n = (len - pos).min(buf.len());
        file.read_exact_at(&mut buf[..n], offset + pos as u64)
            .map_err(|error| {
                map_spill_read_error(path, format_args!("reading index key at {offset}"), error)
            })?;
        let rest = target.get(pos..).unwrap_or(&[]);
        let cmp_len = n.min(rest.len());
        match buf[..cmp_len].cmp(&rest[..cmp_len]) {
            Ordering::Equal if cmp_len < n => return Ok(Ordering::Greater),
            Ordering::Equal => {}
            other => return Ok(other),
        }
        pos += n;
    }
    Ok(len.cmp(&target.len()))
}

/// Compare one fence of the entry at `entry_offset` (bounded by `max_end`) with `target`.
pub(crate) fn compare_fence(
    file: &File,
    path: &Path,
    entry_offset: u64,
    max_end: u64,
    fence: Fence,
    target: &[u8],
) -> Result<Ordering> {
    let (offset, len) = fence_span(file, path, entry_offset, max_end, fence)?;
    compare_disk_key(file, path, offset, len, target)
}

// =========================================================================
// Streaming index reads on reopen
// =========================================================================

/// Bounded sequential reader over the serialized index body with an incremental CRC.
pub(crate) struct IndexStream<'a> {
    lease: &'a dyn Fn() -> std::io::Result<Arc<LeasedFile>>,
    path: &'a Path,
    /// Absolute file position of the next unread byte.
    pos: u64,
    /// Absolute end of the body (exclusive, before the trailing CRC).
    end: u64,
    buf: Vec<u8>,
    buf_start: usize,
    buf_end: usize,
    crc: u32,
}

impl<'a> IndexStream<'a> {
    /// `chunk` bytes of scratch must already be admitted by the caller.
    pub(super) fn new(
        lease: &'a dyn Fn() -> std::io::Result<Arc<LeasedFile>>,
        path: &'a Path,
        start: u64,
        end: u64,
        chunk: usize,
    ) -> Self {
        Self {
            lease,
            path,
            pos: start,
            end,
            buf: vec![0u8; chunk.max(64)],
            buf_start: 0,
            buf_end: 0,
            crc: 0,
        }
    }

    /// Bytes of the body not yet consumed.
    #[inline]
    pub(crate) fn remaining(&self) -> u64 {
        self.end - self.pos + (self.buf_end - self.buf_start) as u64
    }

    /// Absolute offset of the next byte returned by [`Self::read_into`].
    #[inline]
    pub(crate) fn position(&self) -> u64 {
        self.pos - (self.buf_end - self.buf_start) as u64
    }

    #[inline]
    pub(crate) fn crc(&self) -> u32 {
        self.crc
    }

    fn refill(&mut self) -> Result<()> {
        let n = (self.end - self.pos).min(self.buf.len() as u64) as usize;
        if n == 0 {
            return Err(corrupt(self.path, "sparse block index truncated"));
        }
        let at = self.pos;
        (self.lease)()?
            .read_exact_at(&mut self.buf[..n], at)
            .map_err(|error| {
                map_spill_read_error(self.path, format_args!("reading index at {at}"), error)
            })?;
        self.pos += n as u64;
        self.buf_start = 0;
        self.buf_end = n;
        Ok(())
    }

    /// Fill `out` from the stream, failing as corruption past the end of the body.
    pub(crate) fn read_into(&mut self, mut out: &mut [u8]) -> Result<()> {
        if (out.len() as u64) > self.remaining() {
            return Err(corrupt(
                self.path,
                "sparse block index entry exceeds section bounds",
            ));
        }
        while !out.is_empty() {
            if self.buf_start == self.buf_end {
                self.refill()?;
            }
            let n = out.len().min(self.buf_end - self.buf_start);
            let src = &self.buf[self.buf_start..self.buf_start + n];
            out[..n].copy_from_slice(src);
            self.crc = crc32c_update(self.crc, src);
            self.buf_start += n;
            out = &mut out[n..];
        }
        Ok(())
    }

    /// Consume the rest of the body, returning the CRC32C over everything consumed.
    pub(crate) fn checksum_rest(&mut self) -> Result<u32> {
        loop {
            if self.buf_start < self.buf_end {
                self.crc = crc32c_update(self.crc, &self.buf[self.buf_start..self.buf_end]);
                self.buf_start = self.buf_end;
            }
            if self.pos == self.end {
                return Ok(self.crc);
            }
            self.refill()?;
        }
    }

    /// Reuse this stream's scratch to read the body again from `start`.
    pub(crate) fn restart(mut self, start: u64) -> Self {
        self.pos = start;
        self.buf_start = 0;
        self.buf_end = 0;
        self.crc = 0;
        self
    }

    pub(crate) fn read_u32(&mut self) -> Result<u32> {
        let mut b = [0u8; 4];
        self.read_into(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64> {
        let mut b = [0u8; 8];
        self.read_into(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }

    /// Read a `len`-byte key into `out`, growing it under `scratch` admission first.
    pub(crate) fn read_key(
        &mut self,
        len: usize,
        out: &mut Vec<u8>,
        scratch: Option<&mut MemoryReservation>,
    ) -> Result<()> {
        if (len as u64) > self.remaining() {
            return Err(corrupt(
                self.path,
                "sparse block index key exceeds section bounds",
            ));
        }
        if len > out.capacity()
            && let Some(scratch) = scratch
        {
            scratch.try_grow(len - out.capacity())?;
        }
        out.clear();
        out.reserve_exact(len);
        out.resize(len, 0);
        self.read_into(out)
    }
}

#[cfg(test)]
#[test]
fn index_spools_share_the_database_live_spill_limit() {
    let dir = std::env::temp_dir().join(format!("fdb_index_cap_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mgr = Arc::new(SpillManager::open_for_database(&dir, None, Some(24)).unwrap());
    let mut spool = IndexSpool::create(Some(&mgr), &dir, mgr.fd_pool()).unwrap();
    spool.append(1, 1, 1, &[], &[]).unwrap();
    assert!(matches!(
        spool.append(1, 1, 1, &[], &[]),
        Err(crate::error::Error::SpillLimitExceeded {
            active: 24,
            requested: 24,
            limit: 24
        })
    ));
    let mut locs = Locations::default();
    locs.page(Some(&mgr), &dir, mgr.fd_pool()).unwrap();
    let loc = PagedLoc {
        loc: BlockLocation {
            file_offset: 1,
            block_len: 1,
            row_count: 1,
        },
        entry_offset: 0,
    };
    assert!(matches!(
        locs.push(loc),
        Err(crate::error::Error::SpillLimitExceeded { active: 24, .. })
    ));
    drop(spool);
    locs.push(loc).unwrap();
    drop(locs);
    assert_eq!(mgr.active_spill_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
    drop(mgr);
    std::fs::remove_dir_all(dir).unwrap();
}
