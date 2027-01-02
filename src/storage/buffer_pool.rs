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

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{
    Arc, Condvar, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::thread::JoinHandle;

use arrow_buffer::Buffer;

use crate::error::{Error, Result};
use crate::exec::stop;
use crate::page::pax_leaf::{OverflowReader, OverflowWriter, PaxLeafMut};
use crate::page::varlen::{overflow_page_capacity, read_overflow_page, write_overflow_page};
use crate::page::{PageBuf, PageHeader, PageType, stamp_page_checksum};
use crate::storage::disk::DiskManager;
use crate::storage::usage::{Need, RECORD_BYTES, Room};
use crate::types::{Lsn, PageId, TableId, TxnId};
use crate::wal::manager::WalManager;
use crate::wal::old_bytes::{LoggedWords, OldBytes};
use crate::wal::record::WalRecord;

const INVALID_PAGE_RAW: u32 = u32::MAX;

/// Eviction-policy hint for buffer pool page fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchHint {
    /// Normal OLTP / point / internal-node / write access: marks frame hot (`ref_bit = true`).
    Oltp,
    /// Bulk OLAP / sequential leaf scan: uses a bounded reuse ring to preserve hot OLTP pages.
    BulkScan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameState {
    Free,
    Ready,
    Evicting { seq: u64 },
    Loading,
}

struct Frame {
    data: RwLock<PageBuf>,
    page_id: AtomicU32,
    pin_count: AtomicU32,
    dirty: AtomicBool,
    ref_bit: AtomicBool,
    lsn: AtomicU64,
    /// Only used with `data` locked for writing.
    logged: Mutex<LoggedWords>,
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
            logged: Mutex::default(),
        }
    }

    /// The log has an image of the page with this LSN. Call with `data` locked for writing.
    fn image_logged(&self, page_id: PageId, lsn: Lsn, wal: Option<&Arc<WalManager>>) {
        if let Some(wal) = wal
            && lsn >= wal.log_start()
        {
            let mut logged = self.logged.lock().unwrap();
            logged.image_logged(page_id, wal.log_start());
        }
    }
}

struct PoolState {
    page_table: HashMap<PageId, usize>,
    free_frames: Vec<usize>,
    frame_states: Vec<FrameState>,
    clock_hand: usize,
    bulk_ring: Vec<usize>,
    bulk_hand: usize,
    next_evict_seq: u64,
}

#[cfg(test)]
type TestIoHook = Box<dyn FnOnce() + Send>;

/// What [`BufferPool::sample_resident_leaf_pages`] found.
pub(crate) struct ResidentSample {
    pub(crate) pages: Vec<PageId>,
    /// Frames looked at.
    pub(crate) frames: usize,
    /// Somebody used a page, so it is not in `pages`.
    pub(crate) busy: bool,
}

/// How much of what evictions write may wait in the cache of the operating system before the disk
/// begins with it. A sync has at most this much and what the disk is working on to wait for.
const WRITEBACK_BYTES: usize = 1 << 20;

/// A thread that does something for evictions that would take them too long. It does not report
/// errors, because after a failed write or sync, whoever comes next gets one.
struct WritebackThread {
    /// Only `None` while it is dropped. One request can wait, and stands for all that follow.
    requests: Option<SyncSender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl WritebackThread {
    fn start(name: &str, run: impl Fn() + Send + 'static) -> std::io::Result<Self> {
        let (requests, received) = sync_channel(1);
        let work = move || {
            while received.recv().is_ok() {
                run();
            }
        };
        let thread = std::thread::Builder::new().name(name.into()).spawn(work)?;
        Ok(Self {
            requests: Some(requests),
            thread: Some(thread),
        })
    }

    fn request(&self) {
        if let Some(requests) = &self.requests {
            // If one waits already, it includes these pages.
            let _ = requests.try_send(());
        }
    }
}

impl Drop for WritebackThread {
    /// Waits for it, so that nothing uses `data.pax` any more when the database is closed.
    fn drop(&mut self) {
        self.requests = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BufferPoolStats {
    pub capacity_pages: usize,
    pub resident_pages: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Evictions of pages that had changes and were written first.
    pub written_evictions: u64,
    pub arrow_snapshots: u64,
    pub inplace_mutations: u64,
    pub cow_clones: u64,
}

/// At most what an image of a page needs in the log, or the [`OldBytes`] of a leaf.
pub(crate) fn image_log_bytes(page_size: usize) -> u64 {
    const { assert!(OldBytes::max_len(0) as u64 <= RECORD_BYTES) };
    page_size as u64 + RECORD_BYTES
}

pub struct BufferPool {
    disk: Arc<DiskManager>,
    wal: Option<Arc<WalManager>>,
    _reservation: Option<crate::exec::spill::MemoryReservation>,
    frames: Vec<Frame>,
    state: Mutex<PoolState>,
    io_cv: Condvar,
    #[cfg(test)]
    test_before_disk_read: Mutex<Option<TestIoHook>>,
    #[cfg(test)]
    test_before_io_wait: Mutex<Option<TestIoHook>>,
    bulk_ring_cap: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    written_evictions: AtomicU64,
    /// Pages written since [`BufferPool::start_writeback`] last asked for writeback.
    unstarted_pages: AtomicUsize,
    pub(crate) early_writeback: AtomicBool,
    /// Begins with the first request. `None` if the system could not start it.
    writeback: OnceLock<Option<WritebackThread>>,
    /// The same for the log.
    log_sync: OnceLock<Option<WritebackThread>>,
    arrow_snapshots: AtomicU64,
    inplace_mutations: AtomicU64,
    cow_clones: AtomicU64,
}

impl BufferPool {
    pub fn new(capacity_pages: usize, disk: Arc<DiskManager>, wal: Arc<WalManager>) -> Self {
        Self::with_storage(capacity_pages.max(16), disk, Some(wal), None)
    }

    /// Only for reading.
    pub(crate) fn without_log(capacity_pages: usize, disk: Arc<DiskManager>) -> Self {
        Self::with_storage(capacity_pages, disk, None, None)
    }

    pub(crate) fn new_ephemeral(
        capacity_pages: usize,
        disk: Arc<DiskManager>,
        reservation: crate::exec::spill::MemoryReservation,
    ) -> Self {
        debug_assert_eq!(reservation.reserved(), capacity_pages * disk.page_size());
        Self::with_storage(capacity_pages, disk, None, Some(reservation))
    }

    fn with_storage(
        cap: usize,
        disk: Arc<DiskManager>,
        wal: Option<Arc<WalManager>>,
        reservation: Option<crate::exec::spill::MemoryReservation>,
    ) -> Self {
        let page_size = disk.page_size();
        let frames = (0..cap).map(|_| Frame::new(page_size)).collect();
        let free_frames = (0..cap).rev().collect();
        let bulk_ring_cap = (cap / 8).max(2);
        Self {
            disk,
            wal,
            _reservation: reservation,
            frames,
            state: Mutex::new(PoolState {
                page_table: HashMap::with_capacity(cap),
                free_frames,
                frame_states: vec![FrameState::Free; cap],
                clock_hand: 0,
                bulk_ring: Vec::with_capacity(bulk_ring_cap),
                bulk_hand: 0,
                next_evict_seq: 1,
            }),
            io_cv: Condvar::new(),
            #[cfg(test)]
            test_before_disk_read: Mutex::new(None),
            #[cfg(test)]
            test_before_io_wait: Mutex::new(None),
            bulk_ring_cap,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            written_evictions: AtomicU64::new(0),
            unstarted_pages: AtomicUsize::new(0),
            early_writeback: AtomicBool::new(true),
            writeback: OnceLock::new(),
            log_sync: OnceLock::new(),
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
    pub fn wal(&self) -> Option<&Arc<WalManager>> {
        self.wal.as_ref()
    }

    /// Add a record to the log. An error means that it is not there and will not get there, so
    /// call this before the change that it describes. For a change that has to come first, call
    /// [`Self::make_log_room`] before it and [`Self::append_wal_buffered`] after it.
    #[inline]
    pub(crate) fn append_wal(
        &self,
        txn: crate::types::TxnId,
        make: impl FnOnce() -> WalRecord,
    ) -> Result<Lsn> {
        self.wal
            .as_ref()
            .map_or(Ok(Lsn::ZERO), |wal| wal.append(txn, make()))
    }

    /// Write what the log has buffered, if that is much. Fails if the disk is full, for example, or
    /// if a sync has failed.
    #[inline]
    pub(crate) fn make_log_room(&self) -> Result<()> {
        self.wal.as_ref().map_or(Ok(()), |wal| wal.make_room())
    }

    /// Add a record to the log without writing to the disk, see [`WalManager::append_buffered`].
    #[inline]
    pub(crate) fn append_wal_buffered(
        &self,
        txn: crate::types::TxnId,
        make: impl FnOnce() -> WalRecord,
    ) -> Result<Lsn> {
        self.wal
            .as_ref()
            .map_or(Ok(Lsn::ZERO), |wal| wal.append_buffered(txn, make()))
    }

    /// Set aside room before some work adds up to `pages` pages and writes `images` page images and
    /// `log` more bytes to the log. The [`OldBytes`] of a changed leaf take at most as much as an
    /// image. Fails if the database is full. `None` without a limit, and for temporary tables, whose
    /// pages count on their own.
    pub(crate) fn admit(&self, pages: usize, images: usize, log: u64) -> Result<Option<Room>> {
        if self.wal.is_none() || !self.disk.is_limited() {
            return Ok(None);
        }
        self.disk.admit(Need {
            log: images as u64 * image_log_bytes(self.page_size()) + log + RECORD_BYTES,
            pages: pages as u64,
            files: 0,
        })
    }

    #[inline]
    pub(crate) fn sync_wal_up_to(&self, lsn: Lsn) -> Result<()> {
        self.wal.as_ref().map_or(Ok(()), |wal| wal.sync_up_to(lsn))
    }

    /// Number of frames in the pool.
    pub fn capacity_pages(&self) -> usize {
        self.frames.len()
    }

    pub fn stats(&self) -> BufferPoolStats {
        let resident = self.state.lock().unwrap().page_table.len();
        BufferPoolStats {
            capacity_pages: self.frames.len(),
            resident_pages: resident,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            written_evictions: self.written_evictions.load(Ordering::Relaxed),
            arrow_snapshots: self.arrow_snapshots.load(Ordering::Relaxed),
            inplace_mutations: self.inplace_mutations.load(Ordering::Relaxed),
            cow_clones: self.cow_clones.load(Ordering::Relaxed),
        }
    }

    /// Pin a frame containing `page_id` (loading from disk on miss without holding `PoolState`
    /// across victim write-back or `disk.read_page`).
    fn pin_frame(&self, page_id: PageId, load_from_disk: bool, hint: FetchHint) -> Result<usize> {
        enum PinAction {
            Hit(usize),
            Evict { fid: usize, old_pid: PageId },
            Load { fid: usize },
        }

        loop {
            let action = {
                let mut st = self.state.lock().unwrap();
                if let Some(&fid) = st.page_table.get(&page_id) {
                    match st.frame_states[fid] {
                        FrameState::Ready => {
                            self.frames[fid].pin_count.fetch_add(1, Ordering::AcqRel);
                            if hint == FetchHint::Oltp {
                                self.frames[fid].ref_bit.store(true, Ordering::Release);
                            }
                            self.hits.fetch_add(1, Ordering::Relaxed);
                            PinAction::Hit(fid)
                        }
                        FrameState::Loading | FrameState::Evicting { .. } => {
                            #[cfg(test)]
                            {
                                let hook = self.test_before_io_wait.lock().unwrap().take();
                                if let Some(hook) = hook {
                                    hook();
                                }
                            }
                            let _st = self.io_cv.wait(st).unwrap();
                            continue;
                        }
                        FrameState::Free => {
                            unreachable!("resident page_table entry cannot have FrameState::Free")
                        }
                    }
                } else {
                    let fid = self.acquire_victim_frame_with_hint(&mut st, hint)?;
                    let old_pid_raw = self.frames[fid].page_id.load(Ordering::Acquire);
                    if old_pid_raw != INVALID_PAGE_RAW {
                        let old_pid = PageId(old_pid_raw);
                        if self.frames[fid].dirty.load(Ordering::Acquire) {
                            // Keep `old_pid` mapped under `Evicting` while flushing so concurrent
                            // readers never read stale disk bytes before write-back finishes.
                            let seq = st.next_evict_seq;
                            st.next_evict_seq = st.next_evict_seq.wrapping_add(1);
                            self.frames[fid].pin_count.store(1, Ordering::Release);
                            st.frame_states[fid] = FrameState::Evicting { seq };
                            PinAction::Evict { fid, old_pid }
                        } else {
                            // Clean victim: retire `old_pid` and reserve `fid` as `Loading(page_id)`.
                            st.page_table.remove(&old_pid);
                            self.evictions.fetch_add(1, Ordering::Relaxed);
                            self.misses.fetch_add(1, Ordering::Relaxed);
                            self.frames[fid]
                                .page_id
                                .store(INVALID_PAGE_RAW, Ordering::Release);
                            self.frames[fid].pin_count.store(1, Ordering::Release);
                            st.frame_states[fid] = FrameState::Loading;
                            st.page_table.insert(page_id, fid);
                            PinAction::Load { fid }
                        }
                    } else {
                        self.misses.fetch_add(1, Ordering::Relaxed);
                        self.frames[fid]
                            .page_id
                            .store(INVALID_PAGE_RAW, Ordering::Release);
                        self.frames[fid].pin_count.store(1, Ordering::Release);
                        st.frame_states[fid] = FrameState::Loading;
                        st.page_table.insert(page_id, fid);
                        PinAction::Load { fid }
                    }
                }
            };

            match action {
                PinAction::Hit(fid) => return Ok(fid),
                PinAction::Evict { fid, old_pid } => {
                    if let Err(err) = self.flush_victim(fid, old_pid) {
                        let mut st = self.state.lock().unwrap();
                        st.frame_states[fid] = FrameState::Ready;
                        self.frames[fid].pin_count.store(0, Ordering::Release);
                        self.io_cv.notify_all();
                        return Err(err);
                    }
                    let should_load = {
                        let mut st = self.state.lock().unwrap();
                        st.page_table.remove(&old_pid);
                        self.evictions.fetch_add(1, Ordering::Relaxed);
                        if st.page_table.contains_key(&page_id) {
                            // Another thread loaded `page_id` while we flushed `old_pid`.
                            let frame = &self.frames[fid];
                            frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                            frame.dirty.store(false, Ordering::Release);
                            frame.pin_count.store(0, Ordering::Release);
                            st.frame_states[fid] = FrameState::Free;
                            st.bulk_ring.retain(|&x| x != fid);
                            st.free_frames.push(fid);
                            self.io_cv.notify_all();
                            false
                        } else {
                            self.misses.fetch_add(1, Ordering::Relaxed);
                            self.frames[fid]
                                .page_id
                                .store(INVALID_PAGE_RAW, Ordering::Release);
                            st.frame_states[fid] = FrameState::Loading;
                            st.page_table.insert(page_id, fid);
                            self.io_cv.notify_all();
                            true
                        }
                    };
                    if !should_load {
                        continue;
                    }
                    return self.finish_loading_frame(fid, page_id, load_from_disk, hint);
                }
                PinAction::Load { fid } => {
                    return self.finish_loading_frame(fid, page_id, load_from_disk, hint);
                }
            }
        }
    }

    fn finish_loading_frame(
        &self,
        fid: usize,
        page_id: PageId,
        load_from_disk: bool,
        hint: FetchHint,
    ) -> Result<usize> {
        let loaded = if load_from_disk {
            #[cfg(test)]
            {
                let hook = self.test_before_disk_read.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            match self.disk.read_page(page_id) {
                Ok(buf) => buf,
                Err(err) => {
                    let mut st = self.state.lock().unwrap();
                    st.page_table.remove(&page_id);
                    let frame = &self.frames[fid];
                    frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                    frame.dirty.store(false, Ordering::Release);
                    frame.pin_count.store(0, Ordering::Release);
                    st.frame_states[fid] = FrameState::Free;
                    st.bulk_ring.retain(|&x| x != fid);
                    st.free_frames.push(fid);
                    self.io_cv.notify_all();
                    return Err(err);
                }
            }
        } else {
            PageBuf::new(self.disk.page_size())
        };
        let lsn = if load_from_disk {
            PageHeader::read_lsn(&loaded)
        } else {
            Lsn::ZERO
        };

        let frame = &self.frames[fid];
        {
            let mut data = frame.data.write().unwrap();
            *data = loaded;
            // Flush-all snapshots and unpinned hint stamps can outlive a clean eviction choice.
            // Publish the contents and frame identity under the same latch so any in-flight
            // quiet stamp finishes before metadata is overwritten.
            frame.dirty.store(!load_from_disk, Ordering::Release);
            frame.lsn.store(lsn.0, Ordering::Release);
            frame.page_id.store(page_id.0, Ordering::Release);
        }

        let mut st = self.state.lock().unwrap();
        frame
            .ref_bit
            .store(hint == FetchHint::Oltp, Ordering::Release);
        st.frame_states[fid] = FrameState::Ready;
        self.io_cv.notify_all();
        Ok(fid)
    }

    fn flush_victim(&self, fid: usize, page_id: PageId) -> Result<()> {
        let frame = &self.frames[fid];
        // The pool state transition to `Evicting` prevents new pins or hint latches
        // while flushing. Re-check `dirty` under the exclusive frame latch in case
        // `flush_all` flushed this page first.
        if frame.dirty.load(Ordering::Acquire) {
            let mut page = frame.data.write().unwrap();
            if frame.dirty.load(Ordering::Acquire) {
                self.sync_wal_up_to(Lsn(frame.lsn.load(Ordering::Acquire)))?;
                self.disk.write_page(page_id, &mut page)?;
                frame.dirty.store(false, Ordering::Release);
                self.written_evictions.fetch_add(1, Ordering::Relaxed);
                self.start_writeback();
            }
        }
        Ok(())
    }

    /// Count a page that was written to make room, and let the disk begin with all such pages once
    /// they are [`WRITEBACK_BYTES`]. Otherwise they collect in the cache of the operating system, and
    /// the next sync of any file, also that of a commit, waits for all of them. Temporary pages need
    /// not reach the disk at all.
    fn start_writeback(&self) {
        let batch = (WRITEBACK_BYTES / self.page_size()).max(1);
        if !self.early_writeback.load(Ordering::Relaxed)
            || self.wal.is_none()
            || self.unstarted_pages.fetch_add(1, Ordering::Relaxed) + 1 < batch
        {
            return;
        }
        self.unstarted_pages.store(0, Ordering::Relaxed);
        let start = || {
            let disk = Arc::clone(&self.disk);
            WritebackThread::start("fdb-writeback", move || {
                // One call for the whole file is cheaper than one for each page. It only finds the
                // pages that were written, and sends them in the order of the file.
                let _ = disk.initiate_writeback(PageId(0), u32::MAX);
            })
            .ok()
        };
        // Without the thread, the operating system writes them when it wants to.
        if let Some(thread) = self.writeback.get_or_init(start) {
            thread.request();
        }
        // A page can only be evicted once the log is on the disk up to its last change. This does it
        // before evictions have to.
        let sync = || {
            let wal = self.wal.clone()?;
            WritebackThread::start("fdb-log-sync", move || {
                let _ = wal.sync_up_to(wal.current_lsn());
            })
            .ok()
        };
        if let Some(thread) = self.log_sync.get_or_init(sync) {
            thread.request();
        }
    }

    /// Whether nothing prevents the page of this frame from being written, if it has to be. After a
    /// failed sync, the log cannot be synced up to its last change, and the page has to stay here.
    fn can_evict(&self, frame: &Frame) -> bool {
        let Some(wal) = self.wal.as_ref().filter(|wal| wal.syncs().have_failed()) else {
            return true;
        };
        !frame.dirty.load(Ordering::Acquire)
            || wal.is_durable(Lsn(frame.lsn.load(Ordering::Acquire)))
    }

    fn acquire_victim_frame_with_hint(&self, st: &mut PoolState, hint: FetchHint) -> Result<usize> {
        if hint == FetchHint::Oltp {
            return self.acquire_victim_frame(st);
        }

        // BulkScan: consume genuinely free frames first (zero OLTP eviction).
        if let Some(fid) = st.free_frames.pop() {
            if st.bulk_ring.len() < self.bulk_ring_cap && !st.bulk_ring.contains(&fid) {
                st.bulk_ring.push(fid);
            }
            return Ok(fid);
        }

        // Reuse an unpinned cold frame from the bounded bulk ring without advancing
        // `clock_hand` across hot OLTP pages.
        let mut checked = 0usize;
        while !st.bulk_ring.is_empty() && checked < st.bulk_ring.len() {
            let idx = st.bulk_hand % st.bulk_ring.len();
            let fid = st.bulk_ring[idx];
            if st.frame_states[fid] == FrameState::Free {
                st.bulk_ring.swap_remove(idx);
                continue;
            }
            // If OLTP promoted this ring frame, graduate it out of the bulk ring.
            if self.frames[fid].ref_bit.load(Ordering::Acquire) {
                st.bulk_ring.swap_remove(idx);
                continue;
            }
            st.bulk_hand = (idx + 1) % st.bulk_ring.len();
            checked += 1;
            if st.frame_states[fid] == FrameState::Ready
                && self.frames[fid].pin_count.load(Ordering::Acquire) == 0
                && self.can_evict(&self.frames[fid])
            {
                return Ok(fid);
            }
        }

        // Ring has room to grow up to `bulk_ring_cap`: claim one victim via Clock-Sweep.
        if st.bulk_ring.len() < self.bulk_ring_cap {
            let fid = self.acquire_victim_frame(st)?;
            if !st.bulk_ring.contains(&fid) {
                st.bulk_ring.push(fid);
            }
            return Ok(fid);
        }

        // Fallback when all ring frames are concurrently pinned by active scanners.
        self.acquire_victim_frame(st)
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
            if st.frame_states[fid] == FrameState::Ready
                && self.frames[fid].pin_count.load(Ordering::Acquire) == 0
            {
                if self.frames[fid].ref_bit.swap(false, Ordering::AcqRel)
                    || !self.can_evict(&self.frames[fid])
                {
                    continue;
                }
                return Ok(fid);
            }
        }
        if let Some(wal) = &self.wal {
            wal.syncs().check()?;
        }
        Err(Error::BufferPoolFull)
    }

    /// Pin and acquire a shared read latch on `page_id` using the default `FetchHint::Oltp`.
    pub fn fetch_read(&self, page_id: PageId) -> Result<PageReadGuard<'_>> {
        self.fetch_read_with_hint(page_id, FetchHint::Oltp)
    }

    /// Pin and acquire a shared read latch on `page_id` with an explicit eviction hint.
    pub fn fetch_read_with_hint(
        &self,
        page_id: PageId,
        hint: FetchHint,
    ) -> Result<PageReadGuard<'_>> {
        let fid = self.pin_frame(page_id, true, hint)?;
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
        self.fetch_arrow_snapshot_with_hint(page_id, FetchHint::Oltp)
    }

    /// Wait-free Arrow snapshot with an explicit eviction hint (e.g., `FetchHint::BulkScan`).
    pub fn fetch_arrow_snapshot_with_hint(
        &self,
        page_id: PageId,
        hint: FetchHint,
    ) -> Result<Buffer> {
        let guard = self.fetch_read_with_hint(page_id, hint)?;
        let buf = guard.arrow_buffer();
        self.arrow_snapshots.fetch_add(1, Ordering::Relaxed);
        Ok(buf)
    }

    /// Pin and acquire an exclusive write latch on `page_id`.
    pub fn fetch_write(&self, page_id: PageId) -> Result<PageWriteGuard<'_>> {
        let fid = self.pin_frame(page_id, true, FetchHint::Oltp)?;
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
        if st.frame_states[fid] != FrameState::Ready {
            return None;
        }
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
        Self::holds_leaf(frame, page_id) == Some(true)
    }

    /// Whether `frame` holds a leaf. `None` if a writer has it, so that nobody can tell.
    fn holds_leaf(frame: &Frame, page_id: PageId) -> Option<bool> {
        let data = match frame.data.try_read() {
            Ok(data) => data,
            Err(TryLockError::WouldBlock) => return None,
            Err(TryLockError::Poisoned(_)) => return Some(false),
        };
        let header = PageHeader::read_from(&data, Some(page_id));
        Some(header.is_ok_and(|hdr| hdr.page_type == PageType::PaxLeaf))
    }

    /// Sample up to `max_count` currently-resident `PageId`s starting from `*cursor`, advancing
    /// `*cursor` clock-style across buffer pool frames without holding `PoolState` across I/O.
    pub fn sample_resident_pages(&self, cursor: &mut usize, max_count: usize) -> Vec<PageId> {
        self.sample_resident(cursor, max_count, false).pages
    }

    /// The leaves among the next `max_count` frames after `*cursor` that nobody uses.
    pub(crate) fn sample_resident_leaf_pages(
        &self,
        cursor: &mut usize,
        max_count: usize,
    ) -> ResidentSample {
        self.sample_resident(cursor, max_count, true)
    }

    fn sample_resident(
        &self,
        cursor: &mut usize,
        max_count: usize,
        leaf_only: bool,
    ) -> ResidentSample {
        let n = self.frames.len();
        let scan_len = max_count.min(n);
        let mut out = Vec::with_capacity(scan_len);
        let mut busy = false;
        for _ in 0..scan_len {
            let idx = *cursor % n;
            *cursor = (idx + 1) % n;
            let frame = &self.frames[idx];
            let raw = frame.page_id.load(Ordering::Acquire);
            if raw == INVALID_PAGE_RAW || raw < 2 {
                continue;
            }
            let pinned = frame.pin_count.load(Ordering::Acquire) != 0;
            match leaf_only.then(|| Self::holds_leaf(frame, PageId(raw))) {
                Some(Some(false)) => {}
                None | Some(Some(true)) if !pinned => out.push(PageId(raw)),
                _ => busy = true,
            }
        }
        ResidentSample {
            pages: out,
            frames: scan_len,
            busy,
        }
    }

    /// Allocate a brand-new page in the buffer pool (without reading from disk).
    pub fn new_page(&self, page_id: PageId) -> Result<PageWriteGuard<'_>> {
        let fid = self.pin_frame(page_id, false, FetchHint::Oltp)?;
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
        enum ReplaceAction {
            Existing(usize),
            WriteThrough,
            Evict { fid: usize, old_pid: PageId },
            Install(usize),
        }

        loop {
            let action = {
                let mut st = self.state.lock().unwrap();
                if let Some(&existing) = st.page_table.get(&page_id) {
                    match st.frame_states[existing] {
                        FrameState::Ready => {
                            self.frames[existing]
                                .pin_count
                                .fetch_add(1, Ordering::AcqRel);
                            self.frames[existing].ref_bit.store(true, Ordering::Release);
                            ReplaceAction::Existing(existing)
                        }
                        FrameState::Loading | FrameState::Evicting { .. } => {
                            let _st = self.io_cv.wait(st).unwrap();
                            continue;
                        }
                        FrameState::Free => {
                            unreachable!("resident page_table entry cannot have FrameState::Free")
                        }
                    }
                } else {
                    match self.acquire_victim_frame(&mut st) {
                        Ok(fid) => {
                            let frame = &self.frames[fid];
                            let old_pid_raw = frame.page_id.load(Ordering::Acquire);
                            if old_pid_raw != INVALID_PAGE_RAW {
                                let old_pid = PageId(old_pid_raw);
                                if frame.dirty.load(Ordering::Acquire) {
                                    let seq = st.next_evict_seq;
                                    st.next_evict_seq = st.next_evict_seq.wrapping_add(1);
                                    frame.pin_count.store(1, Ordering::Release);
                                    st.frame_states[fid] = FrameState::Evicting { seq };
                                    ReplaceAction::Evict { fid, old_pid }
                                } else {
                                    st.page_table.remove(&old_pid);
                                    self.evictions.fetch_add(1, Ordering::Relaxed);
                                    frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                                    frame.pin_count.store(1, Ordering::Release);
                                    st.frame_states[fid] = FrameState::Loading;
                                    st.page_table.insert(page_id, fid);
                                    ReplaceAction::Install(fid)
                                }
                            } else {
                                frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                                frame.pin_count.store(1, Ordering::Release);
                                st.frame_states[fid] = FrameState::Loading;
                                st.page_table.insert(page_id, fid);
                                ReplaceAction::Install(fid)
                            }
                        }
                        Err(Error::BufferPoolFull) => ReplaceAction::WriteThrough,
                        Err(err) => return Err(err),
                    }
                }
            };

            match action {
                ReplaceAction::Existing(fid) => {
                    {
                        let frame = &self.frames[fid];
                        let mut guard = frame.data.write().unwrap();
                        *guard = new_buf;
                        frame.image_logged(page_id, lsn, self.wal());
                        frame.lsn.fetch_max(lsn.0, Ordering::AcqRel);
                        frame.dirty.store(true, Ordering::Release);
                    }
                    self.frames[fid].pin_count.fetch_sub(1, Ordering::AcqRel);
                    return Ok(());
                }
                ReplaceAction::WriteThrough => {
                    // This page is not resident. Write through without holding PoolState.
                    self.sync_wal_up_to(lsn)?;
                    self.disk.write_page_prechecksummed(page_id, &new_buf)?;
                    self.start_writeback();
                    return Ok(());
                }
                ReplaceAction::Evict { fid, old_pid } => {
                    if let Err(err) = self.flush_victim(fid, old_pid) {
                        let mut st = self.state.lock().unwrap();
                        st.frame_states[fid] = FrameState::Ready;
                        self.frames[fid].pin_count.store(0, Ordering::Release);
                        self.io_cv.notify_all();
                        return Err(err);
                    }
                    let can_install = {
                        let mut st = self.state.lock().unwrap();
                        st.page_table.remove(&old_pid);
                        self.evictions.fetch_add(1, Ordering::Relaxed);
                        if st.page_table.contains_key(&page_id) {
                            let frame = &self.frames[fid];
                            frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
                            frame.dirty.store(false, Ordering::Release);
                            frame.pin_count.store(0, Ordering::Release);
                            st.frame_states[fid] = FrameState::Free;
                            st.bulk_ring.retain(|&x| x != fid);
                            st.free_frames.push(fid);
                            self.io_cv.notify_all();
                            false
                        } else {
                            self.frames[fid]
                                .page_id
                                .store(INVALID_PAGE_RAW, Ordering::Release);
                            st.frame_states[fid] = FrameState::Loading;
                            st.page_table.insert(page_id, fid);
                            self.io_cv.notify_all();
                            true
                        }
                    };
                    if !can_install {
                        continue;
                    }
                    let frame = &self.frames[fid];
                    {
                        let mut data = frame.data.write().unwrap();
                        *data = new_buf;
                        frame.image_logged(page_id, lsn, self.wal());
                        frame.lsn.store(lsn.0, Ordering::Release);
                        frame.dirty.store(true, Ordering::Release);
                        frame.page_id.store(page_id.0, Ordering::Release);
                    }
                    let mut st = self.state.lock().unwrap();
                    frame.ref_bit.store(true, Ordering::Release);
                    st.frame_states[fid] = FrameState::Ready;
                    frame.pin_count.fetch_sub(1, Ordering::AcqRel);
                    self.io_cv.notify_all();
                    return Ok(());
                }
                ReplaceAction::Install(fid) => {
                    let frame = &self.frames[fid];
                    {
                        let mut data = frame.data.write().unwrap();
                        *data = new_buf;
                        frame.image_logged(page_id, lsn, self.wal());
                        frame.lsn.store(lsn.0, Ordering::Release);
                        frame.dirty.store(true, Ordering::Release);
                        frame.page_id.store(page_id.0, Ordering::Release);
                    }
                    let mut st = self.state.lock().unwrap();
                    frame.ref_bit.store(true, Ordering::Release);
                    st.frame_states[fid] = FrameState::Ready;
                    frame.pin_count.fetch_sub(1, Ordering::AcqRel);
                    self.io_cv.notify_all();
                    return Ok(());
                }
            }
        }
    }

    /// Pages that [`Self::flush_all`] would write now.
    pub(crate) fn dirty_pages(&self) -> usize {
        let dirty = |frame: &&Frame| frame.dirty.load(Ordering::Relaxed);
        self.frames.iter().filter(dirty).count()
    }

    /// Flush dirty pages in ascending `PageId` order in bounded `chunk_bytes` windows, pipelining
    /// kernel writeback across chunks so large flushes (checkpoints, index builds) do not create a
    /// single multi-second `fdatasync` burst.
    ///
    /// Intended for off-gate pre-checkpoint writeback and index-build pacing; callers that need a
    /// full durability barrier must still run [`Self::flush_all`] under `checkpoint_gate.write()`.
    pub(crate) fn flush_dirty_paced(&self, chunk_bytes: usize) -> Result<usize> {
        if let Some(wal) = &self.wal {
            wal.syncs().check()?;
        }
        let mut entries: Vec<(PageId, usize)> = {
            let st = self.state.lock().unwrap();
            st.page_table
                .iter()
                .filter(|&(_, &f)| {
                    st.frame_states[f] == FrameState::Ready
                        && self.frames[f].dirty.load(Ordering::Acquire)
                })
                .map(|(&p, &f)| (p, f))
                .collect()
        };
        if entries.is_empty() {
            return Ok(0);
        }
        entries.sort_unstable_by_key(|&(pid, _)| pid);

        let pages_per_chunk = (chunk_bytes / self.page_size()).max(1);
        const MAX_RUN_GAP_PAGES: u32 = 64;
        let mut prev_runs: Vec<(PageId, u32)> = Vec::new();
        let mut flushed = 0usize;

        for (chunk_idx, chunk) in entries.chunks(pages_per_chunk).enumerate() {
            stop::check()?;
            let mut max_dirty_lsn = Lsn::ZERO;
            for &(_, fid) in chunk {
                if self.frames[fid].dirty.load(Ordering::Acquire) {
                    let lsn = Lsn(self.frames[fid].lsn.load(Ordering::Acquire));
                    if lsn > max_dirty_lsn {
                        max_dirty_lsn = lsn;
                    }
                }
            }
            if max_dirty_lsn > Lsn::ZERO {
                self.sync_wal_up_to(max_dirty_lsn)?;
            }

            let mut cur_runs: Vec<(PageId, u32)> = Vec::new();
            for &(pid, fid) in chunk {
                stop::check()?;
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
                    self.sync_wal_up_to(Lsn(self.frames[fid].lsn.load(Ordering::Acquire)))?;
                    self.disk.write_page(pid, &mut guard)?;
                    self.frames[fid].dirty.store(false, Ordering::Release);
                    flushed += 1;
                    match cur_runs.last_mut() {
                        Some((start, len))
                            if pid.0
                                <= start
                                    .0
                                    .saturating_add(*len)
                                    .saturating_add(MAX_RUN_GAP_PAGES) =>
                        {
                            *len = pid.0.saturating_sub(start.0).saturating_add(1);
                        }
                        _ => cur_runs.push((pid, 1)),
                    }
                }
            }

            if self.wal.is_some() && !cur_runs.is_empty() {
                // Start async writeback on the newly written chunk before waiting on the previous
                // chunk so disk I/O stays pipelined without accumulating unbounded dirty cache.
                for &(start, len) in &cur_runs {
                    self.disk.initiate_writeback(start, len)?;
                }
                for &(start, len) in &prev_runs {
                    stop::check()?;
                    self.disk.wait_writeback(start, len)?;
                }
                prev_runs = cur_runs;
            }
            if chunk_idx + 1 < entries.len().div_ceil(pages_per_chunk) {
                crate::btree::let_others_in();
            }
        }

        if self.wal.is_some() {
            for &(start, len) in &prev_runs {
                stop::check()?;
                self.disk.wait_writeback(start, len)?;
            }
        }
        Ok(flushed)
    }

    /// Flush all dirty pages in the buffer pool to `data.pax` (enforcing WAL-before-data) and fsync.
    /// If the statement of this thread is cancelled, some pages stay dirty.
    pub fn flush_all(&self) -> Result<()> {
        if let Some(wal) = &self.wal {
            wal.syncs().check()?;
        }
        // Also pages that another thread is writing out to make room. If that fails, the page stays
        // dirty, and only the other thread gets the error. The latch below waits for its write.
        let (mut entries, target_evict_seq): (Vec<(PageId, usize)>, u64) = {
            let st = self.state.lock().unwrap();
            let resident = st
                .page_table
                .iter()
                .filter(|&(_, &f)| {
                    matches!(
                        st.frame_states[f],
                        FrameState::Ready | FrameState::Evicting { .. }
                    )
                })
                .map(|(&p, &f)| (p, f))
                .collect();
            (resident, st.next_evict_seq)
        };
        entries.sort_unstable_by_key(|&(pid, _)| pid);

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
            self.sync_wal_up_to(max_dirty_lsn)?;
        }

        for (pid, fid) in entries {
            stop::check()?;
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
                self.sync_wal_up_to(Lsn(self.frames[fid].lsn.load(Ordering::Acquire)))?;
                self.disk.write_page(pid, &mut guard)?;
                self.frames[fid].dirty.store(false, Ordering::Release);
            }
        }

        // Wait for any dirty victim evictions that were already in flight when `flush_all`
        // started so their `write_page` completes before `disk.sync()`.
        {
            let mut st = self.state.lock().unwrap();
            while st.frame_states.iter().any(|s| {
                matches!(s, FrameState::Evicting { seq } if seq.wrapping_sub(target_evict_seq) > (u64::MAX / 2))
            }) {
                st = self.io_cv.wait(st).unwrap();
            }
        }

        if self.wal.is_some() {
            self.disk.sync()?;
        }
        Ok(())
    }

    /// Write a multi-page overflow chain for `data`, logging each overflow page to WAL.
    pub fn write_overflow_chain(&self, table_id: TableId, data: &[u8]) -> Result<PageId> {
        let cap = overflow_page_capacity(self.page_size());
        let chunks: Vec<&[u8]> = data.chunks(cap).collect();
        let _room = self.admit(chunks.len(), chunks.len(), 0)?;
        // Given back after an error, except for those that the log has already.
        let mut allocations = self.disk.split_pages();
        let page_ids = (chunks.iter())
            .map(|_| allocations.allocate())
            .collect::<Result<Vec<_>>>()?;

        let mut logged = 0;
        let written = self.write_overflow_pages(table_id, &chunks, &page_ids, || {
            logged += 1;
            allocations.publish_first();
        });
        if let Err(err) = written {
            drop(allocations);
            self.abandon_pages(table_id, &page_ids[..logged]);
            return Err(err);
        }
        Ok(page_ids[0])
    }

    /// Calls `is_logged` once the log has the next page.
    fn write_overflow_pages(
        &self,
        table_id: TableId,
        chunks: &[&[u8]],
        page_ids: &[PageId],
        mut is_logged: impl FnMut(),
    ) -> Result<()> {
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
            let lsn = self.append_wal(crate::types::TxnId::NONE, || WalRecord::PageImage {
                page_id: pid,
                image: buf.as_slice().to_vec(),
            })?;
            is_logged();
            buf.with_mut(|b| {
                PageHeader::write_lsn(b, lsn);
                stamp_page_checksum(b);
            });
            self.replace_page(pid, buf, lsn)?;
        }
        Ok(())
    }

    /// Give back pages that have an image in the log, and that nothing refers to because the rest has
    /// failed. The disk may be full, so this works without writing to it.
    pub(crate) fn abandon_pages(&self, table_id: TableId, pages: &[PageId]) {
        if pages.is_empty() {
            return;
        }
        let _shield = stop::shield();
        // Otherwise, recovery would restore the images, and the pages would be in use for good. This
        // only fails once the database has to be opened again anyway.
        let mut pages = pages.to_vec();
        pages.sort_unstable();
        let logged = self.append_wal_buffered(crate::types::TxnId::NONE, || WalRecord::FreePages {
            table_id,
            pages: pages.clone(),
        });
        let Ok(lsn) = logged else { return };
        // The caller reports why the rest has failed.
        let _ = self.retire_pages(&pages, lsn);
    }

    /// Give back pages that nothing refers to anymore, as the log says with the record `lsn`. They are
    /// free even if this fails or cannot write, because nobody would give them back later.
    pub(crate) fn retire_pages(&self, pages: &[PageId], lsn: Lsn) -> Result<()> {
        let _shield = stop::shield();
        let synced = self.sync_wal_up_to(lsn);
        let mut state = self.state.lock().unwrap();
        while pages.iter().any(|&page| Self::in_transit(&state, page)) {
            state = self.io_cv.wait(state).unwrap();
        }
        for &page in pages {
            self.ensure_unpinned(&state, page)?;
        }
        for &page in pages {
            let free = || {
                // Until the log is on disk, what is there may still refer to the page. Whoever uses
                // it again logs that first.
                if synced.is_err() || self.disk.free_page(page, lsn).is_err() {
                    self.disk.keep_unwritten(page);
                }
                Ok(())
            };
            self.reclaim_page_locked(&mut state, page, free)?;
        }
        synced
    }

    /// Read an entire overflow page chain starting at `first_page`.
    pub fn read_overflow_chain(&self, first_page: PageId, total_len: usize) -> Result<Vec<u8>> {
        /// Memory for a value is reserved in steps of at least this size.
        const STEP: usize = 1 << 20;
        // `total_len` comes from a page and can be damaged, so it does not decide alone how much is
        // reserved.
        let mut out = Vec::with_capacity(total_len.min(STEP));
        let mut seen = HashSet::new();
        let mut cur = first_page;
        while !cur.is_none() {
            if !seen.insert(cur) {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: "cycle detected in overflow page chain".into(),
                });
            }
            let guard = self.fetch_read(cur)?;
            let (next, chunk) = read_overflow_page(&guard, cur)?;
            let missing = total_len - out.len();
            if chunk.len() > missing {
                return Err(Error::CorruptPage {
                    page_id: first_page,
                    reason: format!("overflow chain is longer than the {total_len} bytes expected"),
                });
            }
            if chunk.len() > out.capacity() - out.len() {
                out.reserve_exact(missing.min(out.len().max(STEP)));
            }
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
        let _shield = stop::shield();
        let mut state = self.state.lock().unwrap();
        while pages.iter().any(|&page| Self::in_transit(&state, page)) {
            state = self.io_cv.wait(state).unwrap();
        }
        for &page_id in pages {
            self.ensure_unpinned(&state, page_id)?;
        }
        let lsn = log_retirement()?;
        self.reclaim_pages_locked(&mut state, pages, lsn)?;
        Ok(lsn)
    }

    /// Whether a thread is writing `page_id` back to evict it, or reading it. Its frame counts as
    /// pinned meanwhile, although maybe nobody uses the page. That thread needs no latch except
    /// the one of this frame, so one can wait for it while holding others.
    fn in_transit(state: &PoolState, page_id: PageId) -> bool {
        state.page_table.get(&page_id).is_some_and(|&fid| {
            matches!(
                state.frame_states[fid],
                FrameState::Loading | FrameState::Evicting { .. }
            )
        })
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
        self.sync_wal_up_to(lsn)?;
        for &page_id in pages {
            self.reclaim_page_locked(state, page_id, || self.disk.free_page(page_id, lsn))?;
        }
        Ok(())
    }

    /// Give back a page with `free`, and forget what the pool has of it.
    fn reclaim_page_locked(
        &self,
        state: &mut PoolState,
        page_id: PageId,
        free: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let Some(&fid) = state.page_table.get(&page_id) else {
            return free();
        };
        let frame = &self.frames[fid];
        // Flush-all can latch a frame without a pin. Exclude its write-back
        // until the disk page is free and the cache entry is retired.
        let _data = frame.data.write().unwrap();
        free()?;
        frame.page_id.store(INVALID_PAGE_RAW, Ordering::Release);
        frame.dirty.store(false, Ordering::Release);
        state.page_table.remove(&page_id);
        state.frame_states[fid] = FrameState::Free;
        state.bulk_ring.retain(|&x| x != fid);
        state.free_frames.push(fid);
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
        let mut state = self.state.lock().unwrap();
        let mut seen = HashSet::new();
        let mut cur = first_page;
        while !cur.is_none() {
            if !seen.insert(cur) {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: "cycle detected in overflow page chain".into(),
                });
            }
            while Self::in_transit(&state, cur) {
                state = self.io_cv.wait(state).unwrap();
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

/// The last leaf of a tree that somebody has read who often needs the same one again. It keeps a leaf
/// from the second visit in a row on, because whoever changes a page that is kept has to copy it.
///
/// A kept leaf does not change anymore. So only use it with one snapshot that is older, and as long as
/// the transaction of that does not write. Then the leaf has every version that the snapshot sees: what
/// was written later is not visible, and what a split or a vacuum has removed since is still here.
#[derive(Default)]
pub(crate) struct LastLeaf {
    visited: Option<PageId>,
    page: Option<Buffer>,
}

impl LastLeaf {
    pub(crate) fn visit(&mut self, page_id: PageId, page: &PageReadGuard<'_>) {
        // If the page belongs to something else by now, this only keeps it one visit too early.
        let again = self.visited.replace(page_id) == Some(page_id);
        self.page = again.then(|| page.arrow_buffer());
    }

    pub(crate) fn kept(&self) -> Option<&[u8]> {
        self.page.as_deref()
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

    /// Change a leaf, and find out what the record of the change needs, see [`OldBytes`]. The caller
    /// has to log it with [`Self::log_change`] before the latch is given up. If `change` fails, the
    /// leaf stays as it was, because nobody would log what has changed until then.
    pub(crate) fn change<T>(
        &mut self,
        change: impl FnOnce(&mut [u8]) -> Result<T>,
    ) -> Result<(T, OldBytes)> {
        thread_local! {
            static BEFORE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
        }
        let pool = self.pool;
        let Some(wal) = pool.wal() else {
            return Ok((self.with_mut(change)?, OldBytes::default()));
        };
        let mut before = BEFORE.take();
        before.clear();
        before.extend_from_slice(&self.guard);
        let result = match self.with_mut(change) {
            Ok(done) => {
                let mut logged = pool.frames[self.frame_id].logged.lock().unwrap();
                let old = logged.old_bytes(&mut before, &self.guard, wal.log_start());
                old.map(|old| (done, old))
            }
            Err(err) => {
                self.with_mut(|bytes| bytes.copy_from_slice(&before));
                Err(err)
            }
        };
        BEFORE.set(before);
        result
    }

    /// Log what [`Self::change`] has done.
    pub(crate) fn log_change(&mut self, txn: TxnId, record: WalRecord) -> Result<()> {
        match self.pool.append_wal_buffered(txn, || record) {
            Ok(lsn) => {
                self.set_lsn(lsn);
                Ok(())
            }
            Err(err) => {
                let frame = &self.pool.frames[self.frame_id];
                frame.logged.lock().unwrap().forget();
                Err(err)
            }
        }
    }

    /// Set the page header's redo LSN and retain any newer frame WAL dependency.
    pub fn set_lsn(&mut self, lsn: Lsn) {
        self.with_mut(|b| PageHeader::write_lsn(b, lsn));
        self.bump_wal_lsn(lsn);
    }

    /// The log has an image of the page as it is now, with this LSN.
    pub(crate) fn image_logged(&mut self, lsn: Lsn) {
        let page_id = PageHeader::read_page_id(&self.guard);
        self.pool.frames[self.frame_id].image_logged(page_id, lsn, self.pool.wal());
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

    /// Replace the entire `PageBuf` while holding the exclusive latch. The log has it as an image
    /// with this LSN.
    pub fn replace_buf(&mut self, buf: PageBuf, lsn: Lsn) {
        *self.guard = buf;
        self.image_logged(lsn);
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

    fn discard_overflow(&mut self, first: PageId) -> Result<()> {
        if self.pool.wal.is_none() {
            let mut pages = Vec::new();
            self.pool.collect_overflow_chain(first, &mut pages)?;
            self.pool.free_pages(&pages, Lsn::ZERO)?;
        }
        Ok(())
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
    fn a_long_value_with_a_damaged_length_or_a_circle_is_refused() {
        let (dir, pool) = test_pool("damaged_long_value");
        let value: Vec<u8> = (0..3_000_000u32).map(|i| i as u8).collect();
        let head = pool.write_overflow_chain(TableId(1), &value).unwrap();
        let read = pool.read_overflow_chain(head, value.len()).unwrap();
        assert!(read == value);
        assert_eq!(read.capacity(), value.len());

        let refused = |len: usize, reason: &str| {
            let err = pool.read_overflow_chain(head, len).unwrap_err();
            assert!(matches!(err, Error::CorruptPage { .. }), "{err}");
            assert!(err.to_string().contains(reason), "{err}");
        };
        refused(value.len() - 1, "longer");
        refused(10, "longer");
        refused(value.len() + 1, "mismatch");
        refused(u32::MAX as usize, "mismatch");

        let second = read_overflow_page(&pool.fetch_read(head).unwrap(), head)
            .unwrap()
            .0;
        let mut page = pool.fetch_write(second).unwrap();
        page.change(|bytes| -> Result<()> {
            bytes[32..36].copy_from_slice(&head.0.to_le_bytes());
            Ok(())
        })
        .unwrap();
        drop(page);
        refused(u32::MAX as usize, "cycle");
        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// For example, if a long value needs more pages than there are. Nobody logs what has changed until
    /// then, so recovery could not repair it.
    #[test]
    fn a_failed_change_leaves_the_leaf_as_it_was() {
        let (dir, pool) = test_pool("failed_change");
        let root = init_empty_table_root(&pool, &test_leaf_schema(), 16).unwrap();
        let mut page = pool.fetch_write(root).unwrap();
        let before = page.to_vec();
        let failed = page.change(|bytes| -> Result<()> {
            bytes[4000..5000].fill(7);
            Err(Error::PageFull { page_id: root })
        });
        assert!(matches!(failed, Err(Error::PageFull { .. })));
        assert_eq!(page.to_vec(), before);
        drop(page);
        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The thread that evicts a page pins its frame. Nobody uses the page, so freeing it must
    /// neither fail nor lose what the other thread does.
    #[test]
    fn pages_that_are_being_evicted_can_be_freed() {
        let (dir, pool) = test_pool("free_evicted");
        for chain in [false, true] {
            let head = pool.write_overflow_chain(TableId(1), b"value").unwrap();
            let others: Vec<_> = (0..16)
                .map(|_| pool.write_overflow_chain(TableId(1), b"other").unwrap())
                .collect();
            // Only the frame of `head` can be evicted.
            pool.flush_all().unwrap();
            drop(pool.fetch_write(head).map(|mut page| page.with_mut(|_| ())));
            let pins: Vec<_> = (others.iter())
                .take(15)
                .map(|&page| pool.fetch_read(page).unwrap())
                .collect();
            let (evicting, wait) = std::sync::mpsc::channel();
            let (go_on, blocked) = std::sync::mpsc::channel::<()>();
            *pool.disk.test_write_hook.lock().unwrap() = Some(Box::new(move || {
                evicting.send(()).unwrap();
                blocked.recv().unwrap();
                Ok(())
            }));
            std::thread::scope(|scope| {
                scope.spawn(|| drop(pool.fetch_read(others[15]).unwrap()));
                wait.recv().unwrap();
                let free = scope.spawn(|| match chain {
                    true => pool.free_overflow_chain(head, Lsn::ZERO),
                    false => pool.free_page(head, Lsn::ZERO),
                });
                std::thread::sleep(std::time::Duration::from_millis(50));
                let waits = !free.is_finished();
                go_on.send(()).unwrap();
                free.join().unwrap().unwrap();
                assert!(waits);
            });
            assert_eq!(pool.disk.alloc_state().1, head);
            assert_eq!(pool.disk.allocate_page().unwrap(), head);
            drop(pins);
        }
        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A checkpoint replaces the log afterwards, which has the only other copy of the page.
    #[test]
    fn flushing_writes_a_page_whose_eviction_fails_meanwhile() {
        let (dir, pool) = test_pool("flush_failed_eviction");
        let head = pool.write_overflow_chain(TableId(1), b"value").unwrap();
        let others: Vec<_> = (0..16)
            .map(|_| pool.write_overflow_chain(TableId(1), b"other").unwrap())
            .collect();
        pool.flush_all().unwrap();
        // Only the frame of `head` can be evicted.
        let last = pool.page_size() - 1;
        (pool.fetch_write(head).unwrap()).with_mut(|page| page[last] = 7);
        let pins: Vec<_> = (others.iter())
            .take(15)
            .map(|&page| pool.fetch_read(page).unwrap())
            .collect();
        let (evicting, wait) = std::sync::mpsc::channel();
        let (go_on, blocked) = std::sync::mpsc::channel::<()>();
        *pool.disk.test_write_hook.lock().unwrap() = Some(Box::new(move || {
            evicting.send(()).unwrap();
            blocked.recv().unwrap();
            Err(std::io::Error::other("write failed"))
        }));
        std::thread::scope(|scope| {
            let evict = scope.spawn(|| pool.fetch_read(others[15]).map(|_| ()));
            wait.recv().unwrap();
            let flush = scope.spawn(|| pool.flush_all());
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!flush.is_finished());
            go_on.send(()).unwrap();
            assert!(matches!(evict.join().unwrap(), Err(Error::Io(_))));
            flush.join().unwrap().unwrap();
        });
        assert_eq!(pool.disk.read_page(head).unwrap()[last], 7);
        assert_eq!(pool.dirty_pages(), 0);
        drop(pins);
        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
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
        assert_eq!(
            pool.sample_resident_leaf_pages(&mut 0, 16).pages,
            vec![candidate]
        );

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
        assert_eq!(
            pool.sample_resident_leaf_pages(&mut 0, 16).pages,
            vec![leaf]
        );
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
        let redo_lsn = pool.wal().unwrap().current_lsn();
        pool.flush_all().unwrap();
        let txn = TxnId(7);
        let commit_lsn = pool
            .wal()
            .unwrap()
            .append(
                txn,
                WalRecord::TxnCommit {
                    txn_id: txn,
                    commit_ts: 1,
                },
            )
            .unwrap();
        assert!(pool.wal().unwrap().durable_lsn() < commit_lsn);
        {
            let mut guard = pool.fetch_write(leaf).unwrap();
            guard.bump_wal_lsn(commit_lsn);
            guard.set_lsn(redo_lsn);
            assert_eq!(PageHeader::read_lsn(&guard), redo_lsn);
        }

        pool.flush_all().unwrap();
        assert_eq!(pool.wal().unwrap().durable_lsn(), commit_lsn);
        assert_eq!(
            PageHeader::read_lsn(&pool.disk().read_page(leaf).unwrap()),
            redo_lsn
        );

        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_leaf_is_kept_from_the_second_visit_in_a_row_on() {
        let dir = std::env::temp_dir().join(format!("fdb_last_leaf_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(16, Arc::new(disk), wal);
        let [one, two] = [b"one", b"two"].map(|bytes| {
            let page = pool.write_overflow_chain(TableId(1), bytes);
            page.unwrap()
        });
        let mut last = LastLeaf::default();
        let mut visit = |page_id| {
            last.visit(page_id, &pool.fetch_read(page_id).unwrap());
            last.kept().map(<[u8]>::to_vec)
        };
        let of = |page_id| Some(pool.fetch_read(page_id).unwrap().to_vec());
        for (page_id, is_kept) in [
            (one, false),
            (two, false),
            (one, false),
            (one, true),
            (one, true),
            (two, false),
            (two, true),
        ] {
            let expected = of(page_id).filter(|_| is_kept);
            assert!(visit(page_id) == expected, "{page_id:?}");
        }

        // It stays as it was, and the writer pays for that with one copy.
        let before = last.kept().unwrap().to_vec();
        let copies = pool.stats().cow_clones;
        for byte in 1..=3 {
            let mut page = pool.fetch_write(two).unwrap();
            page.with_mut(|bytes| bytes[4000] = byte);
        }
        assert_eq!(pool.stats().cow_clones, copies + 1);
        assert!(last.kept().unwrap() == before && of(two) != Some(before));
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
        assert_eq!(
            stats_after.inplace_mutations,
            stats_before.inplace_mutations
        );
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

    #[test]
    fn bulk_scan_hint_preserves_hot_oltp_working_set() {
        let dir = std::env::temp_dir().join(format!("fdb_bulk_hint_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(32, Arc::clone(&disk), Arc::clone(&wal));
        let schema = test_leaf_schema();

        let hot_pages: Vec<PageId> = (0..24)
            .map(|_| init_empty_table_root(&pool, &schema, 32).unwrap())
            .collect();
        let cold_pages: Vec<PageId> = (0..80)
            .map(|_| init_empty_table_root(&pool, &schema, 32).unwrap())
            .collect();
        pool.flush_all().unwrap();

        // Warm the 24 hot OLTP pages (75% of the 32-frame pool).
        for &pid in &hot_pages {
            let _ = pool.fetch_read(pid).unwrap();
        }
        // A full pool can use the clock to establish the bulk ring on the first scan.
        for &pid in &cold_pages {
            pool.fetch_arrow_snapshot_with_hint(pid, FetchHint::BulkScan)
                .unwrap();
        }
        let (clock_hand, ring_frames) = {
            let st = pool.state.lock().unwrap();
            (st.clock_hand, st.bulk_ring.clone())
        };
        let ring_limit = (pool.frames.len() / 8).max(2);
        assert!((1..=ring_limit).contains(&ring_frames.len()));

        // With no pinned ring frames, later misses must reuse the ring without moving the clock.
        let evictions_before = pool.stats().evictions;
        for &pid in cold_pages.iter().cycle().take(2 * cold_pages.len()) {
            pool.fetch_arrow_snapshot_with_hint(pid, FetchHint::BulkScan)
                .unwrap();
            let st = pool.state.lock().unwrap();
            assert_eq!(st.clock_hand, clock_hand);
            assert_eq!(st.bulk_ring, ring_frames);
        }
        assert!(pool.stats().evictions > evictions_before);

        // The hot working set should retain a high hit rate across all three scans.
        let before = pool.stats();
        for &pid in &hot_pages {
            let guard = pool.fetch_read(pid).unwrap();
            assert_eq!(PageHeader::read_page_id(&guard), pid);
        }
        let after = pool.stats();
        let hot_reads = hot_pages.len() as u64;
        let hits = after.hits - before.hits;
        assert_eq!(hits + (after.misses - before.misses), hot_reads);
        assert!(
            hits * 10 >= hot_reads * 9,
            "expected at least 90% OLTP hits after bulk scans, got {hits}/{hot_reads}"
        );

        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn concurrent_cold_misses_deduplicate_and_load_in_parallel() {
        use std::sync::Barrier;
        use std::thread;

        let dir = std::env::temp_dir().join(format!("fdb_parallel_io_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let schema = test_leaf_schema();

        let pages: Vec<PageId> = {
            let seed_pool = BufferPool::new(32, Arc::clone(&disk), Arc::clone(&wal));
            let pages: Vec<PageId> = (0..48)
                .map(|_| init_empty_table_root(&seed_pool, &schema, 32).unwrap())
                .collect();
            seed_pool.flush_all().unwrap();
            pages
        };

        // Fresh empty buffer pool so every page starts cold on disk.
        let pool = Arc::new(BufferPool::new(24, Arc::clone(&disk), Arc::clone(&wal)));
        let barrier = Arc::new(Barrier::new(8));
        thread::scope(|scope| {
            for worker in 0..8usize {
                let pool = Arc::clone(&pool);
                let barrier = Arc::clone(&barrier);
                let pages = &pages;
                scope.spawn(move || {
                    barrier.wait();
                    // All 8 workers race on the exact same cold page first (deduplication),
                    // then read strided pages concurrently across evictions.
                    let first = pool.fetch_read(pages[0]).unwrap();
                    assert_eq!(PageHeader::read_page_id(&first), pages[0]);
                    drop(first);

                    for step in 0..96 {
                        let pid = pages[(step * 5 + worker * 7) % pages.len()];
                        let hint = if worker % 2 == 0 {
                            FetchHint::Oltp
                        } else {
                            FetchHint::BulkScan
                        };
                        let buf = pool.fetch_arrow_snapshot_with_hint(pid, hint).unwrap();
                        assert_eq!(PageHeader::read_page_id(&buf), pid);
                    }
                });
            }
        });

        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Except for those of temporary tables, which need not reach the disk.
    #[test]
    fn evicted_pages_start_their_way_to_the_disk() {
        use crate::storage::disk::IoEvent;

        let dir = std::env::temp_dir().join(format!("fdb_evict_writeback_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for logged in [true, false] {
            let path = dir.join(format!("data{logged}.pax"));
            let (disk, _) = DiskManager::open_or_create(path, 8192).unwrap();
            let disk = Arc::new(disk);
            let events = Arc::new(Mutex::new(Vec::new()));
            let observer = Arc::clone(&events);
            *disk.test_observer.lock().unwrap() =
                Some(Arc::new(move |event| observer.lock().unwrap().push(event)));
            let wal = WalManager::open_or_create(dir.join("wal.log"), false).unwrap();
            let wal = logged.then(|| Arc::new(wal));
            let pool = BufferPool::with_storage(16, Arc::clone(&disk), wal, None);
            for i in 0..400 {
                pool.new_page(PageId(i + 2)).unwrap();
            }
            let written = pool.stats().written_evictions as usize;
            assert!(written >= 384, "{written}");
            // Waits for its thread.
            drop(pool);
            let events = std::mem::take(&mut *events.lock().unwrap());
            let count = |event| events.iter().filter(|&&e| e == event).count();
            assert_eq!(count(IoEvent::DataWritten), written);
            // At most one for each MiB, and fewer if the disk is slower than the evictions.
            let started = if cfg!(target_os = "linux") && logged {
                1..=written / 128
            } else {
                0..=0
            };
            let writebacks = count(IoEvent::DataWriteback);
            assert!(started.contains(&writebacks), "{writebacks}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_log_is_synced_early_only_after_evictions_and_a_failure_is_not_lost() {
        let dir = std::env::temp_dir().join(format!("fdb_log_sync_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for fails in [false, true] {
            let path = dir.join(format!("{fails}"));
            std::fs::create_dir_all(&path).unwrap();
            let (disk, _) = DiskManager::open_or_create(path.join("data.pax"), 8192).unwrap();
            let wal = Arc::new(WalManager::open_or_create(path.join("wal.log"), false).unwrap());
            let pool = BufferPool::new(16, Arc::new(disk), Arc::clone(&wal));
            for i in 0..16 {
                drop(pool.new_page(PageId(i + 2)).unwrap());
            }
            assert!(pool.log_sync.get().is_none(), "nothing was evicted");
            let abort = WalRecord::TxnAbort { txn_id: TxnId(1) };
            let lsn = wal.append(TxnId(1), abort).unwrap();
            if fails {
                *wal.test_sync_hook.lock().unwrap() =
                    Some(Box::new(|| Err(std::io::Error::other("sync failed"))));
            }
            for _ in 0..WRITEBACK_BYTES / 8192 {
                pool.start_writeback();
            }
            // Waits for the threads.
            drop(pool);
            assert_eq!(wal.is_durable(lsn), !fails);
            let next = wal.syncs().check();
            assert_eq!(matches!(next, Err(Error::RecoveryRequired(_))), fails);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_checkpoint_replaces_the_log_during_an_early_sync() {
        let dir = std::env::temp_dir().join(format!("fdb_log_sync_reset_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(16, Arc::new(disk), Arc::clone(&wal));
        let txn_id = TxnId(1);
        let append = || wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        let evict = || (0..WRITEBACK_BYTES / 8192).for_each(|_| pool.start_writeback());
        let first = append();
        let (entered, syncing) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = std::sync::Mutex::new(released);
        *wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(())
        }));
        evict();
        syncing.recv().unwrap();
        let checkpoint = WalRecord::Checkpoint {
            checkpoint_lsn: Lsn(first.0 + 1),
            next_txn_id: TxnId(2),
            next_commit_ts: 1,
            committed_head: 0,
            cdc_flushed_commit_ts: 0,
            settled_before: TxnId(2),
            committed_txns: vec![],
            aborted_txns: vec![],
        };
        std::thread::scope(|scope| {
            let replaced = scope.spawn(|| {
                wal.flush_sync().unwrap();
                wal.reset_with_checkpoint(checkpoint, vec![0; 8192], None)
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(
                !replaced.is_finished(),
                "the old file is still being synced"
            );
            release.send(()).unwrap();
            replaced.join().unwrap().unwrap();
        });
        let last = append();
        evict();
        drop(pool);
        assert!(wal.is_durable(last));
        let (frames, _, damaged) = wal.read_all_frames().unwrap();
        assert!(!damaged);
        let lsns: Vec<_> = frames.iter().map(|frame| frame.lsn.0).collect();
        assert_eq!(lsns, [first.0 + 1, first.0 + 2, last.0]);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn concurrent_dirty_eviction_never_exposes_stale_disk_bytes() {
        use std::thread;

        let dir = std::env::temp_dir().join(format!("fdb_dirty_evict_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = Arc::new(BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal)));

        // Allocate 36 overflow pages (more than 2x pool capacity) so evictions are constant.
        let pages: Vec<PageId> = (0..36u64)
            .map(|i| {
                pool.write_overflow_chain(TableId(1), &i.to_le_bytes())
                    .unwrap()
            })
            .collect();
        pool.flush_all().unwrap();

        thread::scope(|scope| {
            // 4 writer threads each own a disjoint slice of pages and advance an 8-byte counter
            // while forcing constant dirty evictions across the 16-frame pool.
            for worker in 0..4usize {
                let pool = Arc::clone(&pool);
                let my_pages: Vec<PageId> = pages
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| idx % 4 == worker)
                    .map(|(_, &pid)| pid)
                    .collect();
                scope.spawn(move || {
                    let mut expected = vec![0u64; my_pages.len()];
                    for round in 1..=25u64 {
                        for (slot, &pid) in my_pages.iter().enumerate() {
                            let val = (worker as u64) * 10_000 + round * 100 + slot as u64;
                            {
                                let mut guard = pool.fetch_write(pid).unwrap();
                                guard.with_mut(|b| {
                                    write_overflow_page(
                                        b,
                                        pid,
                                        TableId(1),
                                        PageId::NONE,
                                        Lsn::ZERO,
                                        &val.to_le_bytes(),
                                    )
                                    .unwrap();
                                    stamp_page_checksum(b);
                                });
                            }
                            expected[slot] = val;
                        }
                        // Verify none of our written values reverted to stale disk bytes.
                        for (slot, &pid) in my_pages.iter().enumerate() {
                            let guard = pool.fetch_read(pid).unwrap();
                            let (_, bytes) = read_overflow_page(&guard, pid).unwrap();
                            let got = u64::from_le_bytes(bytes.try_into().unwrap());
                            assert_eq!(got, expected[slot]);
                        }
                    }
                });
            }

            // Concurrent flush_all thread while evictions are in flight.
            let pool_flusher = Arc::clone(&pool);
            scope.spawn(move || {
                for _ in 0..10 {
                    pool_flusher.flush_all().unwrap();
                }
            });
        });

        pool.flush_all().unwrap();
        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_disk_read_cleans_up_loading_frame_and_wakes_waiters() {
        use std::{sync::mpsc, thread, time::Duration};

        let (dir, pool) = test_pool("failed_load_cleanup");
        let pool = Arc::new(pool);
        let valid = init_empty_table_root(&pool, &test_leaf_schema(), 32).unwrap();
        // Reserve an ID without writing the page so both reads hit a real EOF.
        let missing = pool.disk.allocate_page().unwrap();
        let before = pool.stats();
        let before_free = pool.state.lock().unwrap().free_frames.len();
        let timeout = Duration::from_secs(5);
        let (loading, loading_started) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let (waiting, waiter_entered) = mpsc::channel();
        let (finished, results) = mpsc::channel();

        *pool.test_before_disk_read.lock().unwrap() = Some(Box::new(move || {
            loading.send(()).unwrap();
            released
                .recv_timeout(timeout)
                .expect("release the disk read");
        }));
        *pool.test_before_io_wait.lock().unwrap() = Some(Box::new(move || {
            waiting.send(()).unwrap();
        }));

        let start_fetch = || {
            let pool = Arc::clone(&pool);
            let finished = finished.clone();
            thread::spawn(move || {
                let result = pool.fetch_arrow_snapshot_with_hint(missing, FetchHint::BulkScan);
                finished.send(result).unwrap();
            })
        };
        let loader = start_fetch();
        loading_started
            .recv_timeout(timeout)
            .expect("start disk read");
        let waiter = start_fetch();
        drop(finished);
        waiter_entered
            .recv_timeout(timeout)
            .expect("wait on the loading frame");
        // The waiter holds PoolState until Condvar::wait enqueues it and releases the lock.
        // The loader must take the same lock before it can clean up and notify the waiter.
        release.send(()).unwrap();
        for _ in 0..2 {
            let result = results
                .recv_timeout(timeout)
                .expect("both fetches complete after EOF");
            assert!(
                matches!(result, Err(Error::CorruptPage { page_id, .. }) if page_id == missing)
            );
        }
        loader.join().unwrap();
        waiter.join().unwrap();

        assert_eq!(pool.stats().misses - before.misses, 2);
        {
            let st = pool.state.lock().unwrap();
            assert!(!st.page_table.contains_key(&missing));
            assert_eq!(st.free_frames.len(), before_free);
            assert!(st.bulk_ring.is_empty());
            assert!(
                pool.frames
                    .iter()
                    .all(|frame| frame.pin_count.load(Ordering::Acquire) == 0)
            );
            assert!(
                st.frame_states
                    .iter()
                    .all(|&s| matches!(s, FrameState::Free | FrameState::Ready))
            );
        }
        let payload = b"repaired";
        let mut repaired = PageBuf::new(pool.page_size());
        repaired.with_mut(|buf| {
            write_overflow_page(buf, missing, TableId(1), PageId::NONE, Lsn::ZERO, payload)
                .unwrap();
        });
        pool.disk.write_page(missing, &mut repaired).unwrap();
        assert_eq!(
            pool.read_overflow_chain(missing, payload.len()).unwrap(),
            payload
        );
        assert_eq!(
            PageHeader::read_page_id(&pool.fetch_read(valid).unwrap()),
            valid
        );

        drop(pool);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn flush_dirty_paced_flushes_in_chunks_and_respects_cancellation() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_bp_paced_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let pool = BufferPool::new(64, Arc::clone(&disk), Arc::clone(&wal));

        // Allocate 20 dirty pages across two separate PageId clusters (simulating sparse runs).
        let mut pids = Vec::new();
        for i in 0..20u32 {
            let pid = disk.allocate_page().unwrap();
            let mut buf = PageBuf::new(8192);
            buf.with_mut(|b| {
                write_overflow_page(b, pid, TableId(1), PageId::NONE, Lsn(i as u64 + 1), b"hi")
                    .unwrap();
            });
            let lsn = wal
                .append(
                    crate::types::TxnId::NONE,
                    WalRecord::PageImage {
                        page_id: pid,
                        image: buf.as_slice().to_vec(),
                    },
                )
                .unwrap();
            pool.replace_page(pid, buf, lsn).unwrap();
            pids.push(pid);
        }
        assert_eq!(pool.dirty_pages(), 20);

        // Pre-cancelled token stops immediately without clearing dirty pages.
        let token = crate::sql::CancelToken::new();
        token.cancel();
        let err = stop::cancellable(Some(token.cancellation()), || {
            pool.flush_dirty_paced(32 * 1024)
        })
        .unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err:?}");
        assert_eq!(pool.dirty_pages(), 20);

        // Uncancelled paced flush in small 32 KiB (4-page) chunks flushes every dirty page.
        let flushed = pool.flush_dirty_paced(32 * 1024).unwrap();
        assert_eq!(flushed, 20);
        assert_eq!(pool.dirty_pages(), 0);
        // Second call is a fast no-op.
        assert_eq!(pool.flush_dirty_paced(32 * 1024).unwrap(), 0);

        // All 20 pages are readable from disk with valid checksums.
        for pid in pids {
            let page = disk.read_page(pid).unwrap();
            assert_eq!(PageHeader::read_page_id(&page), pid);
        }

        drop(pool);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
