//! Apache Arrow Copy-on-Write (CoW) Buffer Pool.
//!
//! Each frame owns a 64-byte aligned `PageBuf` backed directly by an `arrow_buffer::Buffer`.
//! - `fetch_arrow_snapshot(page_id)` briefly acquires the frame's shared latch, clones the
//!   `arrow_buffer::Buffer` in O(1), and immediately drops the latch so Arrow `RecordBatch` /
//!   `ArrowZSetBatch` scans execute completely wait-free without blocking OLTP writers.
//! - `fetch_write(page_id)` mutates the Arrow buffer in-place via `Buffer::into_mutable()`
//!   whenever uniquely owned (zero copies), transparently copying on write only if an active
//!   scan still holds a snapshot of that exact page.
//! - Eviction uses Clock-Sweep and enforces WAL-before-data (`wal.sync_up_to(page.lsn)`).

use std::collections::{HashMap, HashSet};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use arrow_buffer::Buffer;

use crate::error::{Error, Result};
use crate::page::pax_leaf::{OverflowReader, OverflowWriter, PaxLeafMut};
use crate::page::varlen::{overflow_page_capacity, read_overflow_page, write_overflow_page};
use crate::page::{PageBuf, PageHeader, PageType, stamp_page_checksum};
use crate::storage::disk::DiskManager;
use crate::types::{Lsn, PageId, TableId};
use crate::wal::manager::WalManager;
use crate::wal::record::WalRecord;

const INVALID_PAGE_RAW: u32 = u32::MAX;

struct Frame {
    data: RwLock<PageBuf>,
    page_id: AtomicU32,
    pin_count: AtomicU32,
    dirty: AtomicBool,
    ref_bit: AtomicBool,
    lsn: AtomicU64,
}

impl Frame {
    fn new(page_size: usize) -> Self {
        Self {
            data: RwLock::new(PageBuf::new(page_size)),
            page_id: AtomicU32::new(INVALID_PAGE_RAW),
            pin_count: AtomicU32::new(0),
            dirty: AtomicBool::new(false),
            ref_bit: AtomicBool::new(false),
            lsn: AtomicU64::new(0),
        }
    }
}

struct PoolState {
    page_table: HashMap<PageId, usize>,
    free_frames: Vec<usize>,
    clock_hand: usize,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BufferPoolStats {
    pub capacity_pages: usize,
    pub resident_pages: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub arrow_snapshots: u64,
    pub inplace_mutations: u64,
    pub cow_clones: u64,
}

pub struct BufferPool {
    disk: Arc<DiskManager>,
    wal: Arc<WalManager>,
    frames: Vec<Frame>,
    state: Mutex<PoolState>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    arrow_snapshots: AtomicU64,
    inplace_mutations: AtomicU64,
    cow_clones: AtomicU64,
}

impl BufferPool {
    pub fn new(capacity_pages: usize, disk: Arc<DiskManager>, wal: Arc<WalManager>) -> Self {
        let cap = capacity_pages.max(16);
        let page_size = disk.page_size();
        let frames = (0..cap).map(|_| Frame::new(page_size)).collect();
        let free_frames = (0..cap).rev().collect();
        Self {
            disk,
            wal,
            frames,
            state: Mutex::new(PoolState {
                page_table: HashMap::with_capacity(cap),
                free_frames,
                clock_hand: 0,
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            arrow_snapshots: AtomicU64::new(0),
            inplace_mutations: AtomicU64::new(0),
            cow_clones: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn page_size(&self) -> usize {
        self.disk.page_size()
    }

    #[inline]
    pub fn disk(&self) -> &Arc<DiskManager> {
        &self.disk
    }

    #[inline]
    pub fn wal(&self) -> &Arc<WalManager> {
        &self.wal
    }

    pub fn stats(&self) -> BufferPoolStats {
        let resident = self.state.lock().unwrap().page_table.len();
        BufferPoolStats {
            capacity_pages: self.frames.len(),
            resident_pages: resident,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            arrow_snapshots: self.arrow_snapshots.load(Ordering::Relaxed),
            inplace_mutations: self.inplace_mutations.load(Ordering::Relaxed),
            cow_clones: self.cow_clones.load(Ordering::Relaxed),
        }
    }

    /// Pin a frame containing `page_id` (loading from disk on miss).
    fn pin_frame(&self, page_id: PageId, load_from_disk: bool) -> Result<usize> {
        let mut st = self.state.lock().unwrap();
        if let Some(&fid) = st.page_table.get(&page_id) {
            self.frames[fid].pin_count.fetch_add(1, Ordering::AcqRel);
            self.frames[fid].ref_bit.store(true, Ordering::Release);
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(fid);
        }

        self.misses.fetch_add(1, Ordering::Relaxed);
        let fid = self.acquire_victim_frame(&mut st)?;

        // Evict old resident if any (flush dirty page under WAL-before-data rule).
        let old_pid_raw = self.frames[fid].page_id.load(Ordering::Acquire);
        if old_pid_raw != INVALID_PAGE_RAW {
            let old_pid = PageId(old_pid_raw);
            self.flush_victim(fid, old_pid)?;
            st.page_table.remove(&old_pid);
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }

        let loaded = if load_from_disk {
            self.disk.read_page(page_id)?
        } else {
            PageBuf::new(self.disk.page_size())
        };
        let lsn = if load_from_disk {
            PageHeader::read_lsn(&loaded)
        } else {
            Lsn::ZERO
        };

        let frame = &self.frames[fid];
        let mut data = frame.data.write().unwrap();
        *data = loaded;
        // Flush-all snapshots can outlive an eviction. Publish the contents
        // and frame identity under the same latch used to recheck those snapshots.
        frame.page_id.store(page_id.0, Ordering::Release);
        frame.pin_count.store(1, Ordering::Release);
        frame.dirty.store(!load_from_disk, Ordering::Release);
        frame.ref_bit.store(true, Ordering::Release);
        frame.lsn.store(lsn.0, Ordering::Release);
        st.page_table.insert(page_id, fid);

        Ok(fid)
    }

    fn flush_victim(&self, fid: usize, page_id: PageId) -> Result<()> {
        let frame = &self.frames[fid];
        // The pool state lock prevents new hint latches while choosing and
        // replacing a victim. An in-flight stamp on an initially clean frame
        // can be discarded with the old buffer. A dirty victim is written
        // only after acquiring its latch and observing its WAL watermark.
        if frame.dirty.load(Ordering::Acquire) {
            let mut page = frame.data.write().unwrap();
            self.wal
                .sync_up_to(Lsn(frame.lsn.load(Ordering::Acquire)))?;
            self.disk.write_page(page_id, &mut page)?;
            frame.dirty.store(false, Ordering::Release);
        }
        Ok(())
    }

    fn acquire_victim_frame(&self, st: &mut PoolState) -> Result<usize> {
        if let Some(fid) = st.free_frames.pop() {
            return Ok(fid);
        }
        let n = self.frames.len();
        // Up to 2 full clock sweeps (first pass clears ref_bit, second pass evicts).
        for _ in 0..(2 * n) {
            let fid = st.clock_hand;
            st.clock_hand = (st.clock_hand + 1) % n;
            if self.frames[fid].pin_count.load(Ordering::Acquire) == 0 {
                if self.frames[fid].ref_bit.swap(false, Ordering::AcqRel) {
                    continue;
                }
                return Ok(fid);
            }
        }
        Err(Error::BufferPoolFull)
    }

    /// Pin and acquire a shared read latch on `page_id`.
    pub fn fetch_read(&self, page_id: PageId) -> Result<PageReadGuard<'_>> {
        let fid = self.pin_frame(page_id, true)?;
        let guard = self.frames[fid].data.read().unwrap();
        Ok(PageReadGuard {
            pool: self,
            frame_id: fid,
            guard,
        })
    }

    /// Wait-free Arrow snapshot: briefly acquires the shared latch, clones the 64-byte aligned
    /// `arrow_buffer::Buffer` in O(1), and immediately releases the latch and pin.
    pub fn fetch_arrow_snapshot(&self, page_id: PageId) -> Result<Buffer> {
        let guard = self.fetch_read(page_id)?;
        let buf = guard.arrow_buffer();
        self.arrow_snapshots.fetch_add(1, Ordering::Relaxed);
        Ok(buf)
    }

    /// Pin and acquire an exclusive write latch on `page_id`.
    pub fn fetch_write(&self, page_id: PageId) -> Result<PageWriteGuard<'_>> {
        let fid = self.pin_frame(page_id, true)?;
        let guard = self.frames[fid].data.write().unwrap();
        Ok(PageWriteGuard {
            pool: self,
            frame_id: fid,
            guard,
            pinned: true,
        })
    }

    /// Non-blocking quiet write latch for a page that is ALREADY resident and unpinned.
    ///
    /// Returns `None` immediately (without disk I/O, without touching `ref_bit`, and without
    /// blocking) if the page is not resident, is pinned by any other reader/writer, or its frame
    /// latch is currently held (e.g. by `flush_all` or a writer).
    pub fn try_fetch_write_if_quiet(&self, page_id: PageId) -> Option<PageWriteGuard<'_>> {
        self.try_fetch_quiet(page_id, false, true)
    }

    /// Acquire a quiet resident PAX leaf without ever pinning non-leaf pages. Stale
    /// sweeper candidates may have been recycled as overflow pages being reclaimed.
    pub fn try_fetch_leaf_write_if_quiet(&self, page_id: PageId) -> Option<PageWriteGuard<'_>> {
        self.try_fetch_quiet(page_id, true, true)
    }

    /// Inspect or stamp optional WAL-free hints under a frame latch without
    /// competing with ordinary pins for eviction capacity.
    ///
    /// The callback may inspect the leaf and its transaction statuses and stamp
    /// hints. It must not perform I/O or call into the pool. Eviction takes the
    /// frame latch while holding pool state and can discard optional hints if it
    /// selected a frame while it was still marked clean.
    pub(crate) fn with_quiet_leaf_for_hint<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&mut PageWriteGuard<'_>) -> R,
    ) -> Option<R> {
        let mut guard = self.try_fetch_quiet(page_id, true, false)?;
        Some(f(&mut guard))
    }

    fn try_fetch_quiet(
        &self,
        page_id: PageId,
        leaf_only: bool,
        pinned: bool,
    ) -> Option<PageWriteGuard<'_>> {
        let st = self.state.try_lock().ok()?;
        let &fid = st.page_table.get(&page_id)?;
        let frame = &self.frames[fid];
        if frame.pin_count.load(Ordering::Acquire) != 0 {
            return None;
        }
        // Only try-lock while holding PoolState: blocking here would invert the
        // frame/PoolState lock order used by overflow allocation and reclamation.
        // Probe with a shared latch first so stale candidates never take an
        // exclusive latch on another page type. PoolState prevents frame reuse
        // or a new pin between this check and the write latch acquisition.
        if leaf_only && !Self::is_resident_leaf(frame, page_id) {
            return None;
        }
        let guard = frame.data.try_write().ok()?;
        if pinned {
            frame.pin_count.fetch_add(1, Ordering::AcqRel);
        }
        Some(PageWriteGuard {
            pool: self,
            frame_id: fid,
            guard,
            pinned,
        })
    }

    fn is_resident_leaf(frame: &Frame, page_id: PageId) -> bool {
        frame.data.try_read().is_ok_and(|data| {
            PageHeader::read_from(&data, Some(page_id))
                .is_ok_and(|hdr| hdr.page_type == PageType::PaxLeaf)
        })
    }

    /// Sample up to `max_count` currently-resident `PageId`s starting from `*cursor`, advancing
    /// `*cursor` clock-style across buffer pool frames without holding `PoolState` across I/O.
    pub fn sample_resident_pages(&self, cursor: &mut usize, max_count: usize) -> Vec<PageId> {
        self.sample_resident(cursor, max_count, false)
    }

    pub(crate) fn sample_resident_leaf_pages(
        &self,
        cursor: &mut usize,
        max_count: usize,
    ) -> Vec<PageId> {
        self.sample_resident(cursor, max_count, true)
    }

    fn sample_resident(
        &self,
        cursor: &mut usize,
        max_count: usize,
        leaf_only: bool,
    ) -> Vec<PageId> {
        let n = self.frames.len();
        let scan_len = max_count.min(n);
        let mut out = Vec::with_capacity(scan_len);
        for _ in 0..scan_len {
            let idx = *cursor % n;
            *cursor = (idx + 1) % n;
            let frame = &self.frames[idx];
            let raw = frame.page_id.load(Ordering::Acquire);
            if raw != INVALID_PAGE_RAW
                && raw >= 2
                && frame.pin_count.load(Ordering::Acquire) == 0
                && (!leaf_only || Self::is_resident_leaf(frame, PageId(raw)))
            {
                out.push(PageId(raw));
            }
        }
        out
    }

    /// Allocate a brand-new page in the buffer pool (without reading from disk).
    pub fn new_page(&self, page_id: PageId) -> Result<PageWriteGuard<'_>> {
        let fid = self.pin_frame(page_id, false)?;
        let guard = self.frames[fid].data.write().unwrap();
        self.frames[fid].dirty.store(true, Ordering::Release);
        Ok(PageWriteGuard {
            pool: self,
            frame_id: fid,
            guard,
            pinned: true,
        })
    }

    /// Replace a page's entire Arrow-backed `PageBuf` (e.g. after compaction or leaf split).
    pub fn replace_page(&self, page_id: PageId, new_buf: PageBuf, lsn: Lsn) -> Result<()> {
        let fid = {
            let mut st = self.state.lock().unwrap();
            if let Some(&existing) = st.page_table.get(&page_id) {
                self.frames[existing].pin_count.fetch_add(1, Ordering::AcqRel);
                self.frames[existing].ref_bit.store(true, Ordering::Release);
                existing
            } else {
                let fid = match self.acquire_victim_frame(&mut st) {
                    Ok(fid) => fid,
                    Err(Error::BufferPoolFull) => {
                        // This page is not resident. Write through without waiting for a frame.
                        self.wal.sync_up_to(lsn)?;
                        self.disk.write_page_prechecksummed(page_id, &new_buf)?;
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                };
                let frame = &self.frames[fid];
                let old_pid_raw = frame.page_id.load(Ordering::Acquire);
                if old_pid_raw != INVALID_PAGE_RAW {
                    let old_pid = PageId(old_pid_raw);
                    self.flush_victim(fid, old_pid)?;
                    st.page_table.remove(&old_pid);
                    self.evictions.fetch_add(1, Ordering::Relaxed);
                }
                let mut data = frame.data.write().unwrap();
                *data = new_buf;
                frame.lsn.store(lsn.0, Ordering::Release);
                frame.dirty.store(true, Ordering::Release);
                frame.page_id.store(page_id.0, Ordering::Release);
                frame.ref_bit.store(true, Ordering::Release);
                st.page_table.insert(page_id, fid);
                return Ok(());
            }
        };

        {
            let frame = &self.frames[fid];
            let mut guard = frame.data.write().unwrap();
            *guard = new_buf;
            frame.lsn.fetch_max(lsn.0, Ordering::AcqRel);
            frame.dirty.store(true, Ordering::Release);
        }
        self.frames[fid].pin_count.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    /// Flush all dirty pages in the buffer pool to `data.pax` (enforcing WAL-before-data) and fsync.
    pub fn flush_all(&self) -> Result<()> {
        let entries: Vec<(PageId, usize)> = {
            let st = self.state.lock().unwrap();
            st.page_table.iter().map(|(&p, &f)| (p, f)).collect()
        };

        // First flush WAL up to the max LSN across all dirty frames.
        let mut max_dirty_lsn = Lsn::ZERO;
        for &(_, fid) in &entries {
            if self.frames[fid].dirty.load(Ordering::Acquire) {
                let lsn = Lsn(self.frames[fid].lsn.load(Ordering::Acquire));
                if lsn > max_dirty_lsn {
                    max_dirty_lsn = lsn;
                }
            }
        }
        if max_dirty_lsn > Lsn::ZERO {
            self.wal.sync_up_to(max_dirty_lsn)?;
        }

        for (pid, fid) in entries {
            if self.frames[fid].page_id.load(Ordering::Acquire) != pid.0 {
                continue;
            }
            if !self.frames[fid].dirty.load(Ordering::Acquire) {
                continue;
            }
            let mut guard = self.frames[fid].data.write().unwrap();
            if self.frames[fid].page_id.load(Ordering::Acquire) == pid.0
                && self.frames[fid].dirty.load(Ordering::Acquire)
            {
                self.wal
                    .sync_up_to(Lsn(self.frames[fid].lsn.load(Ordering::Acquire)))?;
                self.disk.write_page(pid, &mut guard)?;
                self.frames[fid].dirty.store(false, Ordering::Release);
            }
        }

        self.disk.sync()?;
        Ok(())
    }

    /// Write a multi-page overflow chain for `data`, logging each overflow page to WAL.
    pub fn write_overflow_chain(
        &self,
        table_id: TableId,
        data: &[u8],
    ) -> Result<PageId> {
        let cap = overflow_page_capacity(self.page_size());
        let chunks: Vec<&[u8]> = data.chunks(cap).collect();
        let mut page_ids = Vec::with_capacity(chunks.len());
        for _ in 0..chunks.len() {
            page_ids.push(self.disk.allocate_page()?);
        }

        for (i, chunk) in chunks.iter().enumerate() {
            let pid = page_ids[i];
            let next = if i + 1 < page_ids.len() {
                page_ids[i + 1]
            } else {
                PageId::NONE
            };
            let mut buf = PageBuf::new(self.page_size());
            buf.with_mut(|b| {
                write_overflow_page(b, pid, table_id, next, Lsn::ZERO, chunk)?;
                stamp_page_checksum(b);
                Ok::<(), Error>(())
            })?;
            let lsn = self.wal.append(
                crate::types::TxnId::NONE,
                WalRecord::PageImage {
                    page_id: pid,
                    image: buf.as_slice().to_vec(),
                },
            )?;
            buf.with_mut(|b| {
                PageHeader::write_lsn(b, lsn);
                stamp_page_checksum(b);
            });
            self.replace_page(pid, buf, lsn)?;
        }

        Ok(page_ids[0])
    }

    /// Read an entire overflow page chain starting at `first_page`.
    pub fn read_overflow_chain(&self, first_page: PageId, total_len: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(total_len);
        let mut cur = first_page;
        let mut hops = 0usize;
        while !cur.is_none() {
            hops += 1;
            if hops > 1_000_000 {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: "cycle detected in overflow page chain".into(),
                });
            }
            let guard = self.fetch_read(cur)?;
            let (next, chunk) = read_overflow_page(&guard, cur)?;
            out.extend_from_slice(chunk);
            cur = next;
        }
        if out.len() != total_len {
            return Err(Error::CorruptPage {
                page_id: first_page,
                reason: format!(
                    "overflow chain byte length mismatch: expected {total_len}, got {}",
                    out.len()
                ),
            });
        }
        Ok(out)
    }

    /// Evict an unpinned page and return it to the disk free list.
    pub fn free_page(&self, page_id: PageId, lsn: Lsn) -> Result<()> {
        self.free_pages(&[page_id], lsn)
    }

    pub(crate) fn free_pages(&self, pages: &[PageId], lsn: Lsn) -> Result<()> {
        self.free_pages_with_wal(pages, || Ok(lsn)).map(|_| ())
    }

    /// Check for pins before logging a retirement, keeping new pins out through reclamation.
    pub(crate) fn free_pages_with_wal(
        &self,
        pages: &[PageId],
        log_retirement: impl FnOnce() -> Result<Lsn>,
    ) -> Result<Lsn> {
        let mut state = self.state.lock().unwrap();
        for &page_id in pages {
            self.ensure_unpinned(&state, page_id)?;
        }
        let lsn = log_retirement()?;
        self.reclaim_pages_locked(&mut state, pages, lsn)?;
        Ok(lsn)
    }

    fn ensure_unpinned(&self, state: &PoolState, page_id: PageId) -> Result<()> {
        if let Some(&fid) = state.page_table.get(&page_id)
            && self.frames[fid].pin_count.load(Ordering::Acquire) != 0
        {
            return Err(Error::PagePinned(page_id));
        }
        Ok(())
    }

    fn reclaim_pages_locked(
        &self,
        state: &mut PoolState,
        pages: &[PageId],
        lsn: Lsn,
    ) -> Result<()> {
        self.wal.sync_up_to(lsn)?;
        for &page_id in pages {
            if let Some(&fid) = state.page_table.get(&page_id) {
                let frame = &self.frames[fid];
                // Flush-all can latch a frame without a pin. Exclude its write-back
                // until the disk page is free and the cache entry is retired.
                let _data = frame.data.write().unwrap();
                self.disk.free_page(page_id, lsn)?;
                frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                frame.dirty.store(false, Ordering::Release);
                state.page_table.remove(&page_id);
                state.free_frames.push(fid);
            } else {
                self.disk.free_page(page_id, lsn)?;
            }
        }
        Ok(())
    }

    /// Return an overflow chain to the free list after checking every page for pins.
    pub fn free_overflow_chain(&self, first_page: PageId, lsn: Lsn) -> Result<()> {
        let mut pages = Vec::new();
        self.collect_overflow_chain(first_page, &mut pages)?;
        self.free_pages(&pages, lsn)
    }

    /// Append every page of the chain starting at `first_page` to `out`.
    ///
    /// A caller that logs the chain's retirement needs the whole list up front: reclamation
    /// reformats each page as a free-list entry, so the `next` links are gone by the time
    /// recovery would want to walk them.
    pub(crate) fn collect_overflow_chain(
        &self,
        first_page: PageId,
        out: &mut Vec<PageId>,
    ) -> Result<()> {
        let state = self.state.lock().unwrap();
        let mut seen = HashSet::new();
        let mut cur = first_page;
        while !cur.is_none() {
            if !seen.insert(cur) {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: "cycle detected in overflow page chain".into(),
                });
            }
            // A pinned page cannot be retired, so reject the chain before latching it: the
            // pin holder may be the one blocking on this page's data latch.
            self.ensure_unpinned(&state, cur)?;
            let next = if let Some(&fid) = state.page_table.get(&cur) {
                let data = self.frames[fid].data.read().unwrap();
                read_overflow_page(&data, cur)?.0
            } else {
                let data = self.disk.read_page(cur)?;
                read_overflow_page(&data, cur)?.0
            };
            out.push(cur);
            cur = next;
        }
        Ok(())
    }

    /// Create an `OverflowReader` / `OverflowWriter` adapter backed by this buffer pool.
    pub fn overflow_store(&self) -> BufferPoolOverflow<'_> {
        BufferPoolOverflow { pool: self }
    }
}

pub struct PageReadGuard<'a> {
    pool: &'a BufferPool,
    frame_id: usize,
    guard: RwLockReadGuard<'a, PageBuf>,
}

impl<'a> PageReadGuard<'a> {
    #[inline]
    pub fn arrow_buffer(&self) -> Buffer {
        self.guard.arrow_buffer()
    }
}

impl Deref for PageReadGuard<'_> {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl Drop for PageReadGuard<'_> {
    fn drop(&mut self) {
        self.pool.frames[self.frame_id]
            .pin_count
            .fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct PageWriteGuard<'a> {
    pool: &'a BufferPool,
    frame_id: usize,
    guard: RwLockWriteGuard<'a, PageBuf>,
    pinned: bool,
}

impl<'a> PageWriteGuard<'a> {
    #[inline]
    pub fn arrow_buffer(&self) -> Buffer {
        self.guard.arrow_buffer()
    }

    /// Mutate the pinned page bytes via CoW `arrow_buffer::Buffer::into_mutable()`.
    /// Automatically marks the frame dirty and records in-place vs CoW clone metrics.
    pub fn with_mut<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> R {
        let (res, did_cow) = self.guard.with_mut_tracked(f);
        if did_cow {
            self.pool.cow_clones.fetch_add(1, Ordering::Relaxed);
        } else {
            self.pool.inplace_mutations.fetch_add(1, Ordering::Relaxed);
        }
        self.mark_dirty();
        res
    }

    /// Mutate the pinned page bytes in-place ONLY if uniquely owned (no active Arrow snapshot
    /// shares this buffer). Returns `None` without copying or dirtying the frame when shared.
    ///
    /// An executed callback marks the frame dirty because it may have changed
    /// bytes regardless of its return value. Does not increment the OLTP
    /// `inplace_mutations` or `cow_clones` counters.
    pub fn try_with_mut_inplace<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> Option<R> {
        let res = self.guard.try_with_mut_inplace(f)?;
        self.mark_dirty();
        Some(res)
    }

    /// Validate before changing any bytes. Only a successful stamp dirties the
    /// frame and installs its WAL dependency, while the latch is still held.
    pub(crate) fn try_apply_xmin_hints(
        &mut self,
        hint_words: &[u64],
        max_commit_ts: u64,
        max_commit_lsn: Lsn,
    ) -> Option<Result<()>> {
        let result = self.guard.try_with_mut_inplace(|bytes| {
            PaxLeafMut::open(bytes)?.apply_xmin_hints(hint_words, max_commit_ts);
            Ok(())
        })?;
        if result.is_ok() {
            self.bump_wal_lsn(max_commit_lsn);
            self.mark_dirty();
        }
        Some(result)
    }

    fn mark_dirty(&self) {
        self.pool.frames[self.frame_id]
            .dirty
            .store(true, Ordering::Release);
    }

    /// Set the page header's redo LSN and retain any newer frame WAL dependency.
    pub fn set_lsn(&mut self, lsn: Lsn) {
        self.with_mut(|b| PageHeader::write_lsn(b, lsn));
        self.bump_wal_lsn(lsn);
    }

    /// Advance only the in-memory frame WAL LSN watermark (`max(frame.lsn, lsn)`) without
    /// modifying `PageHeader::lsn` on the page bytes.
    ///
    /// Enforces WAL-before-data for WAL-free hint-bit updates: before the frame can be flushed to
    /// `data.pax`, `BufferPool` will sync `wal.log` through `lsn` (making every referenced
    /// `TxnCommit` durable) while leaving `PageHeader::lsn` untouched for physiological WAL redo.
    pub fn bump_wal_lsn(&mut self, lsn: Lsn) {
        if lsn > Lsn::ZERO {
            self.pool.frames[self.frame_id]
                .lsn
                .fetch_max(lsn.0, Ordering::AcqRel);
        }
    }

    /// Replace the entire `PageBuf` while holding the exclusive latch.
    pub fn replace_buf(&mut self, buf: PageBuf, lsn: Lsn) {
        *self.guard = buf;
        self.bump_wal_lsn(lsn);
        self.mark_dirty();
    }
}

impl Deref for PageWriteGuard<'_> {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl Drop for PageWriteGuard<'_> {
    fn drop(&mut self) {
        if self.pinned {
            self.pool.frames[self.frame_id]
                .pin_count
                .fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Adapter implementing `OverflowReader` and `OverflowWriter` via `BufferPool`.
pub struct BufferPoolOverflow<'a> {
    pool: &'a BufferPool,
}

impl OverflowReader for BufferPoolOverflow<'_> {
    fn read_overflow(&self, first_page: PageId, total_len: usize) -> Result<Vec<u8>> {
        self.pool.read_overflow_chain(first_page, total_len)
    }
}

impl OverflowWriter for BufferPoolOverflow<'_> {
    fn write_overflow(&mut self, table_id: TableId, data: &[u8]) -> Result<PageId> {
        self.pool.write_overflow_chain(table_id, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::btree::init_empty_table_root;
    use crate::types::{ColumnDef, DataType, TableSchema, TxnId};

    fn test_leaf_schema() -> TableSchema {
        TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("v", DataType::Int64, false)],
        }
    }

    fn test_pool(name: &str) -> (std::path::PathBuf, BufferPool) {
        let dir = std::env::temp_dir().join(format!("fdb_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        (dir, BufferPool::new(16, Arc::new(disk), Arc::new(wal)))
    }

    #[test]
    fn reclamation_preserves_pinned_pages_and_reuses_them_after_release() {
        let dir = std::env::temp_dir().join(format!("fdb_pinned_reclaim_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), true).unwrap());
        let pool = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));

        let head = pool
            .write_overflow_chain(TableId(1), b"first owner")
            .unwrap();
        let pinned = pool.fetch_read(head).unwrap();
        assert!(matches!(
            pool.free_page(head, wal.current_lsn()),
            Err(Error::PagePinned(id)) if id == head
        ));
        assert_eq!(disk.alloc_state().1, PageId::NONE);
        assert_eq!(read_overflow_page(&pinned, head).unwrap().1, b"first owner");
        drop(pinned);
        pool.free_page(head, wal.current_lsn()).unwrap();

        let value = vec![b'x'; disk.page_size()];
        let head = pool.write_overflow_chain(TableId(2), &value).unwrap();
        let tail = read_overflow_page(&pool.fetch_read(head).unwrap(), head)
            .unwrap()
            .0;
        assert!(!tail.is_none());
        let pinned_tail = pool.fetch_write(tail).unwrap();
        assert!(matches!(
            pool.free_overflow_chain(head, wal.current_lsn()),
            Err(Error::PagePinned(id)) if id == tail
        ));
        assert_eq!(disk.alloc_state().1, PageId::NONE);
        drop(pinned_tail);
        assert_eq!(pool.read_overflow_chain(head, value.len()).unwrap(), value);
        pool.free_overflow_chain(head, wal.current_lsn()).unwrap();

        assert_eq!(
            PageHeader::read_from(&disk.read_page(tail).unwrap(), Some(tail))
                .unwrap()
                .page_type,
            PageType::Free
        );
        let reused = pool.write_overflow_chain(TableId(3), b"new owner").unwrap();
        assert_eq!(reused, tail);
        let guard = pool.fetch_read(reused).unwrap();
        assert_eq!(
            PageHeader::read_from(&guard, Some(reused))
                .unwrap()
                .table_id,
            TableId(3)
        );
        assert_eq!(read_overflow_page(&guard, reused).unwrap().1, b"new owner");
        drop(guard);
        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn quiet_leaf_write_rejects_recycled_overflow_candidates_before_pinning() {
        let dir = std::env::temp_dir().join(format!("fdb_quiet_leaf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));
        let candidate = init_empty_table_root(&pool, &test_leaf_schema(), 32).unwrap();
        assert_eq!(pool.sample_resident_leaf_pages(&mut 0, 16), vec![candidate]);

        // The leaf-specific path still supports quiet PAX writes and excludes readers.
        assert!(pool.try_fetch_leaf_write_if_quiet(candidate).is_some());
        let reader = pool.fetch_read(candidate).unwrap();
        assert!(pool.try_fetch_leaf_write_if_quiet(candidate).is_none());
        drop(reader);
        let snapshot = pool.fetch_arrow_snapshot(candidate).unwrap();
        let before = pool.stats();
        {
            let mut writer = pool.try_fetch_leaf_write_if_quiet(candidate).unwrap();
            assert!(writer.try_with_mut_inplace(|_| ()).is_none());
        }
        assert_eq!(pool.stats().cow_clones, before.cow_clones);
        drop(snapshot);

        // A flush can hold the data latch without a pin; acquiring it must remain
        // non-blocking while PoolState is held, and failure must not leave a pin.
        let frame_id = pool.state.lock().unwrap().page_table[&candidate];
        let data = pool.frames[frame_id].data.read().unwrap();
        assert!(pool.try_fetch_leaf_write_if_quiet(candidate).is_none());
        assert_eq!(pool.frames[frame_id].pin_count.load(Ordering::Acquire), 0);
        drop(data);
        let state = pool.state.lock().unwrap();
        assert!(pool.try_fetch_leaf_write_if_quiet(candidate).is_none());
        drop(state);

        // Model a queued leaf PageId surviving DROP and being reused as an overflow
        // chain. Both queue and resident-sampling inputs must be safe to inspect.
        pool.free_page(candidate, wal.current_lsn()).unwrap();
        let value = vec![0xAA; 16_000];
        let head = pool.write_overflow_chain(TableId(2), &value).unwrap();
        assert_eq!(head, candidate);
        let tail = read_overflow_page(&pool.fetch_read(head).unwrap(), head)
            .unwrap()
            .0;
        assert!(!tail.is_none());
        let sampled = pool.sample_resident_pages(&mut 0, 16);
        assert!(sampled.contains(&head));
        assert!(sampled.contains(&tail));
        let leaf = init_empty_table_root(&pool, &test_leaf_schema(), 32).unwrap();
        assert_eq!(pool.sample_resident_leaf_pages(&mut 0, 16), vec![leaf]);
        for pid in [head, tail] {
            assert!(pool.try_fetch_leaf_write_if_quiet(pid).is_none());
            assert!(pool.with_quiet_leaf_for_hint(pid, |_| ()).is_none());
            let state = pool.state.lock().unwrap();
            let fid = state.page_table[&pid];
            assert_eq!(pool.frames[fid].pin_count.load(Ordering::Acquire), 0);
        }
        pool.free_overflow_chain(head, wal.current_lsn()).unwrap();
        for pid in [head, tail] {
            assert_eq!(
                PageHeader::read_from(&disk.read_page(pid).unwrap(), Some(pid))
                    .unwrap()
                    .page_type,
                PageType::Free
            );
        }
        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejected_hint_stamp_leaves_a_clean_frame_unchanged() {
        let (dir, pool) = test_pool("rejected_hint_stamp");
        let leaf = init_empty_table_root(&pool, &test_leaf_schema(), 32).unwrap();
        pool.fetch_write(leaf).unwrap().with_mut(|b| {
            // An invalid zero slot capacity with a valid leaf header and checksum.
            b[56..58].copy_from_slice(&0u16.to_le_bytes());
        });
        pool.flush_all().unwrap();
        let before = pool.fetch_read(leaf).unwrap().to_vec();
        let fid = pool.state.lock().unwrap().page_table[&leaf];
        let frame = &pool.frames[fid];
        let old_lsn = frame.lsn.load(Ordering::Acquire);

        let result = pool.with_quiet_leaf_for_hint(leaf, |guard| {
            guard.try_apply_xmin_hints(&[], 1, Lsn(old_lsn + 1))
        });
        assert!(matches!(result, Some(Some(Err(Error::CorruptPage { .. })))));
        assert!(!frame.dirty.load(Ordering::Acquire));
        assert_eq!(frame.lsn.load(Ordering::Acquire), old_lsn);
        assert_eq!(&*pool.fetch_read(leaf).unwrap(), before.as_slice());

        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn quiet_stamp_preserves_the_last_victim_for_demand_reads() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let (dir, pool) = test_pool("hint_eviction");
        let schema = test_leaf_schema();
        let pages: Vec<_> = (0..=pool.frames.len())
            .map(|_| init_empty_table_root(&pool, &schema, 32).unwrap())
            .collect();
        // Initializing one more root than fits evicts the first root onto disk.
        let missing = pages[0];
        let candidate = pages[1];
        assert!(!pool.state.lock().unwrap().page_table.contains_key(&missing));
        let pinned: Vec<_> = pages[2..]
            .iter()
            .map(|&pid| pool.fetch_read(pid).unwrap())
            .collect();
        {
            let normal_pin = pool.fetch_read(candidate).unwrap();
            assert!(matches!(
                pool.fetch_read(missing),
                Err(Error::BufferPoolFull)
            ));
            drop(normal_pin);
        }

        let (latched_tx, latched_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        thread::scope(|scope| {
            let pool_ref = &pool;
            let sweep = scope.spawn(move || {
                pool_ref
                    .with_quiet_leaf_for_hint(candidate, |_| {
                        latched_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    })
                    .unwrap();
            });
            latched_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let victim_still_available = {
                let mut state = pool.state.lock().unwrap();
                let candidate_frame = state.page_table[&candidate];
                pool.acquire_victim_frame(&mut state).ok() == Some(candidate_frame)
            };
            let fetch = scope.spawn(|| {
                pool.fetch_read(missing)
                    .map(|p| PageHeader::read_page_id(&p))
            });
            release_tx.send(()).unwrap();
            sweep.join().unwrap();
            assert!(victim_still_available);
            assert_eq!(fetch.join().unwrap().unwrap(), missing);
        });

        drop(pinned);
        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn setting_redo_lsn_preserves_a_newer_wal_flush_watermark() {
        let (dir, pool) = test_pool("hint_wal_watermark");
        let leaf = init_empty_table_root(&pool, &test_leaf_schema(), 32).unwrap();
        let redo_lsn = pool.wal().current_lsn();
        pool.flush_all().unwrap();
        let txn = TxnId(7);
        let commit_lsn = pool
            .wal()
            .append(
                txn,
                WalRecord::TxnCommit {
                    txn_id: txn,
                    commit_ts: 1,
                },
            )
            .unwrap();
        assert!(pool.wal().durable_lsn() < commit_lsn);
        {
            let mut guard = pool.fetch_write(leaf).unwrap();
            guard.bump_wal_lsn(commit_lsn);
            guard.set_lsn(redo_lsn);
            assert_eq!(PageHeader::read_lsn(&guard), redo_lsn);
        }

        pool.flush_all().unwrap();
        assert_eq!(pool.wal().durable_lsn(), commit_lsn);
        assert_eq!(
            PageHeader::read_lsn(&pool.disk().read_page(leaf).unwrap()),
            redo_lsn
        );

        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn quiet_write_skips_pinned_shared_and_tracks_wal_lsn() {
        let dir = std::env::temp_dir().join(format!("fdb_quiet_write_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));

        let pid = pool.write_overflow_chain(TableId(1), b"hello").unwrap();
        let orig_header_lsn = PageHeader::read_lsn(&pool.fetch_read(pid).unwrap());

        // While pinned by a reader, quiet write returns None immediately.
        let r = pool.fetch_read(pid).unwrap();
        assert!(pool.try_fetch_write_if_quiet(pid).is_none());
        drop(r);

        // While an Arrow snapshot shares the buffer, try_with_mut_inplace skips with 0 CoW clones.
        let snap = pool.fetch_arrow_snapshot(pid).unwrap();
        let stats_before = pool.stats();
        {
            let mut w = pool.try_fetch_write_if_quiet(pid).unwrap();
            assert!(w.try_with_mut_inplace(|b| b[40] = b'X').is_none());
        }
        let stats_after = pool.stats();
        assert_eq!(stats_after.cow_clones, stats_before.cow_clones);
        assert_eq!(stats_after.inplace_mutations, stats_before.inplace_mutations);
        drop(snap);

        // Once quiet and unshared, try_with_mut_inplace mutates in place and bump_wal_lsn
        // updates only the frame's WAL watermark without touching PageHeader::lsn.
        let commit_lsn = wal
            .append(
                crate::types::TxnId(7),
                WalRecord::TxnCommit {
                    txn_id: crate::types::TxnId(7),
                    commit_ts: 1,
                },
            )
            .unwrap();
        {
            let mut w = pool.try_fetch_write_if_quiet(pid).unwrap();
            assert!(w.try_with_mut_inplace(|b| b[40] = b'H').is_some());
            w.bump_wal_lsn(commit_lsn);
            assert_eq!(PageHeader::read_lsn(&w), orig_header_lsn);
        }
        // Flushing all dirty pages must sync WAL up to commit_lsn before disk write-back.
        pool.flush_all().unwrap();
        assert!(wal.flushed_lsn() >= commit_lsn);

        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
