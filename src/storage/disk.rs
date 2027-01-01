//! Paged disk manager over `data.pax` using positional I/O (`pread`/`pwrite`)
//! into 64-byte aligned Arrow-backed `PageBuf`s.

use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::{Error, Result};
use crate::page::{
    PAGE_HEADER_SIZE, PageBuf, PageHeader, PageType, index_page::validate_tree_page,
    init_free_page, read_free_page_next, stamp_page_checksum, verify_page_checksum,
};
use crate::storage::syncs::Syncs;
use crate::storage::usage::{DiskUsage, Need, Room};
use crate::types::{Lsn, PageId, TableId};

#[derive(Debug, Clone)]
struct AllocState {
    next_page_id: u32,
    free_list_head: PageId,
    /// The length of the free list.
    free_pages: u32,
    /// Pages that are free, but could not be written as such, because the disk was full. Most were
    /// never written. They are used first.
    unwritten: Vec<PageId>,
}

pub struct DiskManager {
    path: PathBuf,
    file: File,
    spill: Option<std::sync::Arc<crate::exec::spill::SpillFile>>,
    page_size: usize,
    alloc: Mutex<AllocState>,
    syncs: Arc<Syncs>,
    /// Learns how many pages there are. Set for `data.pax` of an open database.
    usage: OnceLock<Arc<DiskUsage>>,
    bytes_written: AtomicU64,
    #[cfg(test)]
    pub(crate) test_write_hook: Mutex<Option<IoHook>>,
    #[cfg(test)]
    pub(crate) test_sync_hook: Mutex<Option<IoHook>>,
    #[cfg(test)]
    pub(crate) test_observer: Mutex<Option<IoObserver>>,
}

#[cfg(test)]
type IoHook = Box<dyn FnOnce() -> std::io::Result<()> + Send>;

/// Called after every write to `data.pax` or `wal.log` and after every sync, on the same thread.
#[cfg(test)]
pub(crate) type IoObserver = std::sync::Arc<dyn Fn(IoEvent) + Send + Sync>;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IoEvent {
    DataWritten,
    /// The operating system was asked to begin writing pages to the disk.
    DataWriteback,
    DataSynced,
    LogWritten,
    LogSynced,
    /// A checkpoint put a new log in place of the old one.
    LogReplaced,
}

#[cfg(test)]
pub(crate) fn observe(observer: &Mutex<Option<IoObserver>>, event: IoEvent) {
    let observer = observer.lock().unwrap().clone();
    if let Some(observer) = observer {
        observer(event);
    }
}

/// New pages that nothing refers to yet, such as those of a split until it is published. They are
/// given back if anything fails before that.
pub(crate) struct SplitPages<'a> {
    disk: &'a DiskManager,
    pending: Vec<PageId>,
}

impl SplitPages<'_> {
    pub fn allocate(&mut self) -> Result<PageId> {
        let id = self.disk.allocate_page()?;
        self.pending.push(id);
        Ok(id)
    }

    /// The log names the pages now, so they stay whatever happens.
    pub fn publish(mut self) {
        self.pending.clear();
    }

    /// Like [`Self::publish`], for the first of the pages that are left.
    pub fn publish_first(&mut self) {
        self.pending.remove(0);
    }
}

impl Drop for SplitPages<'_> {
    fn drop(&mut self) {
        // The newest first, because only that one can be taken off the end.
        for &id in self.pending.iter().rev() {
            self.disk.unallocate_page(id);
        }
    }
}

impl DiskManager {
    /// Share what is known about failed syncs with the other files of a database.
    pub(crate) fn with_syncs(mut self, syncs: Arc<Syncs>) -> Self {
        self.syncs = syncs;
        self
    }

    pub(crate) fn split_pages(&self) -> SplitPages<'_> {
        SplitPages {
            disk: self,
            pending: vec![],
        }
    }

    /// Open an existing `data.pax` file or create a new empty one.
    /// Returns `(DiskManager, created_new)`.
    pub fn open_or_create(path: impl AsRef<Path>, page_size: usize) -> Result<(Self, bool)> {
        let path = path.as_ref().to_path_buf();
        let exists = path.exists() && std::fs::metadata(&path)?.len() > 0;
        let file = crate::private_fs::open_or_create(&path)?;

        let file_len = file.metadata()?.len();
        let next_page_id = if exists {
            (file_len / page_size as u64) as u32
        } else {
            2 // Page 0 = Meta, Page 1 = Catalog
        };

        Ok((
            Self {
                path,
                file,
                spill: None,
                page_size,
                alloc: Mutex::new(AllocState {
                    next_page_id,
                    free_list_head: PageId::NONE,
                    free_pages: 0,
                    unwritten: Vec::new(),
                }),
                syncs: Arc::default(),
                usage: OnceLock::new(),
                bytes_written: AtomicU64::new(0),
                #[cfg(test)]
                test_write_hook: Mutex::new(None),
                #[cfg(test)]
                test_sync_hook: Mutex::new(None),
                #[cfg(test)]
                test_observer: Mutex::new(None),
            },
            !exists,
        ))
    }

    pub(crate) fn ephemeral(
        spill: std::sync::Arc<crate::exec::spill::SpillFile>,
        file: File,
        page_size: usize,
    ) -> Self {
        Self {
            path: spill.path().to_owned(),
            file,
            spill: Some(spill),
            page_size,
            alloc: Mutex::new(AllocState {
                next_page_id: 2,
                free_list_head: PageId::NONE,
                free_pages: 0,
                unwritten: Vec::new(),
            }),
            syncs: Arc::default(),
            usage: OnceLock::new(),
            bytes_written: AtomicU64::new(0),
            #[cfg(test)]
            test_write_hook: Mutex::new(None),
            #[cfg(test)]
            test_sync_hook: Mutex::new(None),
            #[cfg(test)]
            test_observer: Mutex::new(None),
        }
    }

    pub fn open_readonly(path: impl AsRef<Path>, page_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().read(true).open(&path)?;
        let file_len = file.metadata()?.len();
        let next_page_id = (file_len / page_size as u64) as u32;
        Ok(Self {
            path,
            file,
            spill: None,
            page_size,
            alloc: Mutex::new(AllocState {
                next_page_id,
                free_list_head: PageId::NONE,
                free_pages: 0,
                unwritten: Vec::new(),
            }),
            syncs: Arc::default(),
            usage: OnceLock::new(),
            bytes_written: AtomicU64::new(0),
            #[cfg(test)]
            test_write_hook: Mutex::new(None),
            #[cfg(test)]
            test_sync_hook: Mutex::new(None),
            #[cfg(test)]
            test_observer: Mutex::new(None),
        })
    }

    #[inline]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    // Ephemeral stores reserve the same logical IDs but have no meta/catalog pages.
    fn page_offset(&self, id: PageId) -> u64 {
        (u64::from(id.0) - if self.spill.is_some() { 2 } else { 0 }) * self.page_size as u64
    }

    /// The next new page, the first free page and the number of free pages.
    pub fn alloc_state(&self) -> (u32, PageId, u32) {
        let guard = self.alloc.lock().unwrap();
        (guard.next_page_id, guard.free_list_head, guard.free_pages)
    }

    pub fn set_alloc_state(&self, next_page_id: u32, free_list_head: PageId, free_pages: u32) {
        let mut guard = self.alloc.lock().unwrap();
        guard.next_page_id = next_page_id;
        guard.free_list_head = free_list_head;
        guard.free_pages = free_pages;
        self.count(&guard);
    }

    /// Count `data.pax` as a file of a database.
    pub(crate) fn count_in(&self, usage: &Arc<DiskUsage>) {
        let _ = self.usage.set(Arc::clone(usage));
        self.count(&self.alloc.lock().unwrap());
    }

    fn count(&self, alloc: &AllocState) {
        if let Some(usage) = self.usage.get() {
            usage.set_pages(alloc.next_page_id, alloc.free_pages);
        }
    }

    /// Set aside room before a write to the database that adds pages or log records. `None` if
    /// there is no limit. See [`DiskUsage::admit`].
    pub(crate) fn admit(&self, need: Need) -> Result<Option<Room>> {
        match self.usage.get() {
            Some(usage) => usage.admit(need),
            None => Ok(None),
        }
    }

    pub(crate) fn is_limited(&self) -> bool {
        self.usage.get().is_some_and(|usage| usage.is_limited())
    }

    pub fn ensure_next_page_id_at_least(&self, min_next: u32) {
        let mut guard = self.alloc.lock().unwrap();
        if guard.next_page_id < min_next {
            guard.next_page_id = min_next;
            self.count(&guard);
        }
    }

    /// Size of all pages written since the file was opened. A page counts each time it is written.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::Relaxed)
    }

    pub fn num_pages_on_disk(&self) -> Result<u32> {
        let len = self.file.metadata()?.len();
        Ok((len / self.page_size as u64) as u32)
    }

    /// Read a page from disk into a fresh 64-byte aligned Arrow-backed `PageBuf` and verify CRC32C.
    pub fn read_page(&self, page_id: PageId) -> Result<PageBuf> {
        let offset = self.page_offset(page_id);
        let mut buf = PageBuf::new(self.page_size);
        buf.with_mut(|b| self.file.read_exact_at(b, offset))
            .map_err(|e| Error::CorruptPage {
                page_id,
                reason: format!("disk read failed at offset {offset}: {e}"),
            })?;
        verify_page_checksum(&buf, Some(page_id))?;
        validate_tree_page(&buf)?;
        Ok(buf)
    }

    /// Discover on-disk free pages when redo invalidates the checkpoint's list head.
    pub(crate) fn find_free_pages(
        &self,
        retired: &std::collections::HashMap<PageId, (TableId, Lsn)>,
    ) -> Result<Vec<(PageId, Lsn)>> {
        let page_count = self.num_pages_on_disk()?;
        let mut free = Vec::new();
        let mut header = [0; PAGE_HEADER_SIZE];
        for id in (2..page_count)
            .map(PageId)
            .filter(|id| !retired.contains_key(id))
        {
            let offset = u64::from(id.0) * self.page_size as u64;
            self.file.read_exact_at(&mut header, offset)?;
            if header[1] == PageType::Free as u8 {
                let page = self.read_page(id)?;
                let header = PageHeader::read_from(&page, Some(id))?;
                if header.page_type == PageType::Free {
                    free.push((id, header.lsn));
                }
            }
        }
        Ok(free)
    }

    /// Read raw page bytes without verifying CRC (used by `pax-inspect` diagnostics).
    pub fn read_page_raw(&self, page_id: PageId) -> Result<PageBuf> {
        let offset = self.page_offset(page_id);
        let mut buf = PageBuf::new(self.page_size);
        buf.with_mut(|b| self.file.read_exact_at(b, offset))?;
        Ok(buf)
    }

    /// Stamp CRC32C checksum and write a page to disk at `page_id * page_size`.
    pub fn write_page(&self, page_id: PageId, buf: &mut PageBuf) -> Result<()> {
        buf.with_mut(stamp_page_checksum);
        self.write_page_prechecksummed(page_id, buf)
    }

    /// Write an already-checksummed page buffer directly to disk.
    pub fn write_page_prechecksummed(&self, page_id: PageId, buf: &[u8]) -> Result<()> {
        debug_assert_eq!(buf.len(), self.page_size);
        #[cfg(test)]
        {
            let hook = self.test_write_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        let offset = self.page_offset(page_id);
        self.file.write_all_at(buf, offset)?;
        self.bytes_written
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        #[cfg(test)]
        observe(&self.test_observer, IoEvent::DataWritten);
        Ok(())
    }

    /// Allocate a new page ID, reusing from the free list when available.
    pub fn allocate_page(&self) -> Result<PageId> {
        let mut guard = self.alloc.lock().unwrap();
        if let Some(unwritten) = guard.unwritten.pop() {
            return Ok(unwritten);
        }
        if !guard.free_list_head.is_none() {
            let recycled = guard.free_list_head;
            guard.free_list_head = PageId::NONE;
            if recycled.0 >= 2
                && recycled.0 < guard.next_page_id
                && let Ok(buf) = self.read_page(recycled)
                && PageHeader::read_from(&buf, Some(recycled))?.page_type == PageType::Free
            {
                let next = read_free_page_next(&buf);
                if next != recycled {
                    guard.free_list_head = next;
                }
                guard.free_pages = match guard.free_list_head {
                    PageId::NONE => 0,
                    _ => guard.free_pages.saturating_sub(1),
                };
                self.count(&guard);
                return Ok(recycled);
            }
            // The rest of the list cannot be reached.
            guard.free_pages = 0;
        }
        let pid = PageId(guard.next_page_id);
        if let Some(spill) = &self.spill {
            spill.try_reserve_spill_bytes(self.page_size as u64)?;
        }
        guard.next_page_id += 1;
        self.count(&guard);
        Ok(pid)
    }

    /// Give back a page that nothing refers to.
    fn unallocate_page(&self, page_id: PageId) {
        {
            let mut guard = self.alloc.lock().unwrap();
            // Needs no write, which may be what has just failed.
            if self.spill.is_none() && guard.next_page_id == page_id.0 + 1 {
                guard.next_page_id -= 1;
                self.count(&guard);
                return;
            }
        }
        if self.free_page(page_id, Lsn::ZERO).is_err() {
            self.keep_unwritten(page_id);
        }
    }

    /// The page is free, but cannot be written as such now.
    pub(crate) fn keep_unwritten(&self, page_id: PageId) {
        self.alloc.lock().unwrap().unwritten.push(page_id);
    }

    /// Put the pages on the free list that could not be written when they were given back. If the
    /// disk is still full, they stay in [`Self::unwritten_pages`].
    pub(crate) fn free_unwritten_pages(&self) -> Result<()> {
        let unwritten = std::mem::take(&mut self.alloc.lock().unwrap().unwritten);
        for (done, &page_id) in unwritten.iter().enumerate() {
            if let Err(err) = self.free_page(page_id, Lsn::ZERO) {
                let mut guard = self.alloc.lock().unwrap();
                guard.unwritten.extend_from_slice(&unwritten[done..]);
                let is_full =
                    matches!(&err, Error::Io(err) if err.kind() == ErrorKind::StorageFull);
                return if is_full { Ok(()) } else { Err(err) };
            }
        }
        Ok(())
    }

    /// Free pages that are not on the free list, because the disk was full. In ascending order.
    pub(crate) fn unwritten_pages(&self) -> Vec<PageId> {
        let mut pages = self.alloc.lock().unwrap().unwritten.clone();
        pages.sort_unstable();
        pages
    }

    /// Which pages from `first` on are free: those that were never written completely, for example
    /// because the disk was full, and those that a checkpoint wrote as free before it failed. For
    /// recovery, which has restored all pages that the log names: those that `is_known`.
    /// All from `first` on have to be newer than the last checkpoint, so nothing refers to others.
    pub(crate) fn find_new_free_pages(
        &self,
        first: u32,
        is_known: impl Fn(PageId) -> bool,
    ) -> Result<Vec<PageId>> {
        let mut free = Vec::new();
        for id in (first.max(2)..self.num_pages_on_disk()?).map(PageId) {
            if is_known(id) {
                continue;
            }
            match self.read_page(id) {
                Ok(page) => {
                    if PageHeader::read_from(&page, Some(id))?.page_type == PageType::Free {
                        free.push(id);
                    }
                }
                Err(Error::CorruptPage { .. }) => free.push(id),
                Err(err) => return Err(err),
            }
        }
        Ok(free)
    }

    /// Push a freed page onto the on-disk free list.
    pub fn free_page(&self, page_id: PageId, lsn: Lsn) -> Result<()> {
        if page_id.0 < 2 {
            return Ok(());
        }
        let mut guard = self.alloc.lock().unwrap();
        let next = guard.free_list_head;
        let mut buf = PageBuf::new(self.page_size);
        buf.with_mut(|b| init_free_page(b, page_id, next, lsn));
        self.write_page_prechecksummed(page_id, &buf)?;
        guard.free_list_head = page_id;
        guard.free_pages += 1;
        self.count(&guard);
        Ok(())
    }

    /// An error is final: until the database is opened again, nobody knows which pages are on disk.
    pub fn sync(&self) -> Result<()> {
        self.syncs.run("data.pax", || {
            #[cfg(test)]
            if let Some(hook) = self.test_sync_hook.lock().unwrap().take() {
                hook()?;
            }
            self.file.sync_data()
        })?;
        #[cfg(test)]
        observe(&self.test_observer, IoEvent::DataSynced);
        Ok(())
    }

    /// Initiate asynchronous kernel writeback for pages `[start_page, start_page + page_count)`
    /// without blocking. Pacing hint only — durability still requires [`Self::sync`].
    pub(crate) fn initiate_writeback(&self, start_page: PageId, page_count: u32) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            let _ =
                self.sync_file_range_checked(start_page, page_count, libc::SYNC_FILE_RANGE_WRITE)?;
            #[cfg(test)]
            observe(&self.test_observer, IoEvent::DataWriteback);
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (start_page, page_count);
        }
        Ok(())
    }

    /// Wait for previously initiated writeback on `[start_page, start_page + page_count)` to
    /// finish so dirty page-cache writeback stays paced across chunks. Falls back to
    /// [`Self::sync`] if `sync_file_range` is unsupported or on non-Linux platforms.
    pub(crate) fn wait_writeback(&self, start_page: PageId, page_count: u32) -> Result<()> {
        if page_count == 0 {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER;
            if self.sync_file_range_checked(start_page, page_count, flags)? {
                return Ok(());
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (start_page, page_count);
        }
        self.sync()
    }

    /// Let the disk write all pages that wait in the cache of the operating system, and wait for that.
    /// Like the other two, this makes nothing durable.
    pub(crate) fn write_back(&self) -> Result<()> {
        self.initiate_writeback(PageId(0), u32::MAX)?;
        self.wait_writeback(PageId(0), u32::MAX)
    }

    /// Invoke Linux `sync_file_range` on `[start_page, start_page + page_count)`. Returns
    /// `Ok(true)` when executed, `Ok(false)` if unsupported on this filesystem/kernel, or
    /// `Err(RecoveryRequired)` via `self.syncs` if a writeback I/O error occurred.
    #[cfg(target_os = "linux")]
    fn sync_file_range_checked(
        &self,
        start_page: PageId,
        page_count: u32,
        flags: libc::c_uint,
    ) -> Result<bool> {
        use std::os::fd::AsRawFd;

        if page_count == 0 {
            return Ok(true);
        }
        let offset = self.page_offset(start_page);
        let nbytes = u64::from(page_count).saturating_mul(self.page_size as u64);
        let (Ok(offset), Ok(nbytes)) = (
            libc::off64_t::try_from(offset),
            libc::off64_t::try_from(nbytes),
        ) else {
            return Ok(false);
        };
        let mut supported = true;
        self.syncs.run("data.pax", || {
            // SAFETY: `self.file` owns an open file descriptor for the duration of this call;
            // `offset` and `nbytes` are validated non-negative `off64_t` values; `sync_file_range`
            // takes no pointers and reports errors via `-1` and `errno`.
            let rc = unsafe { libc::sync_file_range(self.file.as_raw_fd(), offset, nbytes, flags) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)
            ) {
                supported = false;
                return Ok(());
            }
            Err(err)
        })?;
        Ok(supported)
    }
}
