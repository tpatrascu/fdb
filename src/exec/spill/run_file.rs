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

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Seek, Write};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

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
use crate::exec::spill::memory::{
    MemoryManager, MemoryReservation, ReservationKind, exec_batch_memory_bytes,
};
use crate::exec::spill::run_index::{
    self, AnchorSampler, BlockLocation, Fence, IndexSpool, IndexStream, Locations, PagedLoc,
    anchor_budget, compare_fence, paged_index_bytes, resident_index_budget,
};
use crate::exec::spill::{map_spill_read_error, spill_corrupt as corrupt};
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

const BLOOM_POLICY_TAG_FULL_KEY: u8 = 0;
const BLOOM_POLICY_TAG_SORT_PREFIX: u8 = 1;
const BLOOM_POLICY_TAG_JOIN_PREFIX: u8 = 2;

/// Fixed-size run-statistics trailer appended to the checksummed schema descriptor:
/// `meta_flags(1) + total_abs_weight(16) + max_key_abs_weight(16) + distinct_prefixes(8) = 41B`.
const RUN_STATS_TRAILER_LEN: usize = 41;
const META_FLAG_HAS_SPLIT_PIECES: u8 = 1 << 0;
const META_FLAG_HAS_DISTINCT_PREFIXES: u8 = 1 << 1;
const KNOWN_META_FLAGS: u8 = META_FLAG_HAS_SPLIT_PIECES | META_FLAG_HAS_DISTINCT_PREFIXES;

#[cfg(test)]
thread_local! {
    static RUN_WRITES_BEFORE_FAILURE: std::cell::Cell<Option<usize>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(test)]
thread_local! {
    static RUN_WRITE_PAUSE: std::cell::RefCell<Option<Box<dyn Fn()>>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Run `run` with `pause` called before each run-file block write on this thread, standing in
/// for slow physical I/O.
#[cfg(test)]
pub(crate) fn pause_run_writes<T>(pause: impl Fn() + 'static, run: impl FnOnce() -> T) -> T {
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
#[cfg(test)]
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

#[cfg(test)]
pub(crate) fn fail_run_write_after<T>(writes: usize, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<usize>);

    impl Drop for Restore {
        fn drop(&mut self) {
            RUN_WRITES_BEFORE_FAILURE.with(|counter| counter.set(self.0));
        }
    }

    let _restore = Restore(RUN_WRITES_BEFORE_FAILURE.with(|counter| counter.replace(Some(writes))));
    run()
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

/// Default maximum number of concurrently cached open run file descriptors per [`RunFdPool`].
pub const DEFAULT_MAX_OPEN_RUN_FDS: usize = 64;

static NEXT_RUN_UID: AtomicU64 = AtomicU64::new(1);

#[inline]
pub(super) fn next_run_uid() -> u64 {
    NEXT_RUN_UID.fetch_add(1, Ordering::Relaxed)
}

/// Snapshot of [`RunFdPool`] utilization and cache behavior.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunFdPoolStats {
    pub open_fds: usize,
    pub capacity: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub reopens: u64,
    pub blocks_decoded: u64,
}

/// A permit travels with the open file, including after LRU eviction. The
/// file field closes before the permit wakes an opener.
#[derive(Debug)]
pub(super) struct LeasedFile {
    file: File,
    _permit: FdPermit,
}

impl std::ops::Deref for LeasedFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.file
    }
}

#[derive(Default, Debug)]
struct FdBudget {
    live: Mutex<usize>,
    changed: Condvar,
}

#[derive(Debug)]
struct FdPermit(Arc<FdBudget>);

impl Drop for FdPermit {
    fn drop(&mut self) {
        *self.0.live.lock().unwrap() -= 1;
        self.0.changed.notify_one();
    }
}

/// A new file together with the permit taken before it was opened.
pub(super) struct PermittedFile {
    file: File,
    permit: FdPermit,
}

/// A distinct cache key for the write phase. Never shared with a reader.
#[derive(Debug)]
pub(super) struct WritableRun {
    uid: u64,
    pool: Arc<RunFdPool>,
    identity: FileIdentity,
}

impl WritableRun {
    pub(super) fn new(pool: &Arc<RunFdPool>, file: PermittedFile) -> std::io::Result<Self> {
        let identity = FileIdentity::of(&file.file)?;
        let uid = next_run_uid();
        pool.insert(uid, identity, file);
        Ok(Self {
            uid,
            pool: Arc::clone(pool),
            identity,
        })
    }

    pub(super) fn lease(&self, path: &Path) -> std::io::Result<Arc<LeasedFile>> {
        self.pool.open_mode(self.uid, path, self.identity, true)
    }

    /// Hand the cached handle, with its permit, to the sealed reader `uid`. When it was evicted
    /// the reader opens the file on first use.
    fn rename_to(&self, uid: u64) {
        let cached = self.pool.inner.lock().unwrap().remove_uid(self.uid);
        if let Some(file) = cached {
            self.pool.insert_leased(uid, self.identity, file);
        }
    }
}

impl Drop for WritableRun {
    fn drop(&mut self) {
        self.pool.evict(self.uid);
    }
}

#[derive(Debug)]
struct FdLruNode {
    run_uid: u64,
    identity: FileIdentity,
    file: Arc<LeasedFile>,
    prev: Option<usize>,
    next: Option<usize>,
}

#[derive(Debug)]
struct FdPoolInner {
    capacity: usize,
    map: HashMap<u64, usize>,
    entries: Vec<Option<FdLruNode>>,
    free_slots: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl FdPoolInner {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            map: HashMap::with_capacity(cap),
            entries: Vec::with_capacity(cap),
            free_slots: Vec::new(),
            head: None,
            tail: None,
        }
    }

    fn detach(&mut self, slot: usize) {
        let (prev, next) = {
            let node = self.entries[slot].as_ref().expect("valid LRU slot");
            (node.prev, node.next)
        };
        if let Some(p) = prev {
            self.entries[p].as_mut().expect("valid prev slot").next = next;
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            self.entries[n].as_mut().expect("valid next slot").prev = prev;
        } else {
            self.tail = prev;
        }
        let node = self.entries[slot].as_mut().expect("valid LRU slot");
        node.prev = None;
        node.next = None;
    }

    fn push_front(&mut self, slot: usize) {
        let old_head = self.head;
        {
            let node = self.entries[slot].as_mut().expect("valid LRU slot");
            node.prev = None;
            node.next = old_head;
        }
        if let Some(h) = old_head {
            self.entries[h].as_mut().expect("valid head slot").prev = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.head = Some(slot);
    }

    fn pop_lru(&mut self) -> Option<Arc<LeasedFile>> {
        let slot = self.tail?;
        self.detach(slot);
        let node = self.entries[slot].take().expect("valid tail slot");
        self.map.remove(&node.run_uid);
        self.free_slots.push(slot);
        Some(node.file)
    }

    fn remove_uid(&mut self, run_uid: u64) -> Option<Arc<LeasedFile>> {
        let slot = self.map.remove(&run_uid)?;
        self.detach(slot);
        let node = self.entries[slot].take().expect("valid mapped slot");
        self.free_slots.push(slot);
        Some(node.file)
    }

    fn insert(
        &mut self,
        run_uid: u64,
        identity: FileIdentity,
        file: Arc<LeasedFile>,
    ) -> Option<Arc<LeasedFile>> {
        if let Some(&slot) = self.map.get(&run_uid) {
            let old_file = {
                let node = self.entries[slot].as_mut().expect("valid mapped slot");
                node.identity = identity;
                std::mem::replace(&mut node.file, file)
            };
            self.detach(slot);
            self.push_front(slot);
            return Some(old_file);
        }
        let evicted = if self.map.len() >= self.capacity {
            self.pop_lru()
        } else {
            None
        };
        let node = FdLruNode {
            run_uid,
            identity,
            file,
            prev: None,
            next: None,
        };
        let slot = match self.free_slots.pop() {
            Some(s) => {
                self.entries[s] = Some(node);
                s
            }
            None => {
                let s = self.entries.len();
                self.entries.push(Some(node));
                s
            }
        };
        self.map.insert(run_uid, slot);
        self.push_front(slot);
        evicted
    }
}

/// Bounded O(1) LRU cache of open `.run` / `.spine` file descriptors.
///
/// Shared across all sealed and reopened [`RunFileReader`]s in a database or standalone pool so
/// concurrent readers perform lock-free positional `pread` on cached `Arc<LeasedFile>` handles without
/// exceeding the OS file-descriptor cap or suffering per-block `open(2)` churn.
#[derive(Debug)]
pub struct RunFdPool {
    budget: Arc<FdBudget>,
    inner: Mutex<FdPoolInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    reopens: AtomicU64,
    blocks_decoded: AtomicU64,
}

impl Default for RunFdPool {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_OPEN_RUN_FDS)
    }
}

impl RunFdPool {
    /// Construct a bounded LRU descriptor pool holding at most `capacity` (clamped `>= 1`) open FDs.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(FdPoolInner::new(capacity)),
            budget: Arc::new(FdBudget::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            reopens: AtomicU64::new(0),
            blocks_decoded: AtomicU64::new(0),
        }
    }

    /// Process-wide fallback pool used by standalone [`RunFileReader::open_path`] / `open_file`
    /// and [`RunFileWriter::create_file`] callers that do not pass an explicit pool.
    pub fn global() -> &'static Arc<Self> {
        static GLOBAL: OnceLock<Arc<RunFdPool>> = OnceLock::new();
        GLOBAL.get_or_init(|| Arc::new(RunFdPool::default()))
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.inner.lock().unwrap().capacity
    }

    #[inline]
    pub fn open_count(&self) -> usize {
        self.inner.lock().unwrap().map.len()
    }

    #[inline]
    pub fn contains(&self, run_uid: u64) -> bool {
        self.inner.lock().unwrap().map.contains_key(&run_uid)
    }

    #[inline]
    pub fn blocks_decoded(&self) -> u64 {
        self.blocks_decoded.load(Ordering::Relaxed)
    }

    #[inline]
    fn record_block_decoded(&self) {
        self.blocks_decoded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self) -> RunFdPoolStats {
        let g = self.inner.lock().unwrap();
        RunFdPoolStats {
            open_fds: g.map.len(),
            capacity: g.capacity,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            reopens: self.reopens.load(Ordering::Relaxed),
            blocks_decoded: self.blocks_decoded.load(Ordering::Relaxed),
        }
    }

    /// Open a new file under a permit taken first, so live handles never exceed `capacity`.
    ///
    /// The caller must not hold a lease: waiting for a second one could deadlock a full pool.
    pub(super) fn open_new<T>(
        &self,
        open: impl FnOnce() -> Result<(T, File)>,
    ) -> Result<(T, PermittedFile)> {
        let permit = self.permit();
        let (value, file) = open()?;
        Ok((value, PermittedFile { file, permit }))
    }

    /// Wait for a free handle. Same rule as [`Self::open_new`]: hold no lease while calling.
    fn permit(&self) -> FdPermit {
        let mut live = self.budget.live.lock().unwrap();
        loop {
            let mut inner = self.inner.lock().unwrap();
            if *live < inner.capacity {
                *live += 1;
                return FdPermit(Arc::clone(&self.budget));
            }
            let evicted = inner.pop_lru();
            drop(inner);
            if let Some(file) = evicted {
                self.evictions.fetch_add(1, Ordering::Relaxed);
                drop(live);
                drop(file);
                live = self.budget.live.lock().unwrap();
            } else {
                live = self.budget.changed.wait(live).unwrap();
            }
        }
    }

    fn notify_insert(&self) {
        // A waiter may now evict the new entry even if all permits are in use.
        let _live = self.budget.live.lock().unwrap();
        self.budget.changed.notify_one();
    }

    fn insert(&self, run_uid: u64, identity: FileIdentity, file: PermittedFile) {
        let file = Arc::new(LeasedFile {
            file: file.file,
            _permit: file.permit,
        });
        self.insert_leased(run_uid, identity, file);
    }

    fn insert_leased(&self, run_uid: u64, identity: FileIdentity, file: Arc<LeasedFile>) {
        let evicted = {
            let mut g = self.inner.lock().unwrap();
            let was_present = g.map.contains_key(&run_uid);
            let ev = g.insert(run_uid, identity, file);
            debug_assert!(!was_present);
            ev
        };
        self.notify_insert();
        if evicted.is_some() {
            self.evictions.fetch_add(1, Ordering::Relaxed);
            drop(evicted);
        }
    }

    fn evict(&self, run_uid: u64) {
        let removed = {
            let mut g = self.inner.lock().unwrap();
            g.remove_uid(run_uid)
        };
        drop(removed);
    }

    fn get_or_open(
        &self,
        run_uid: u64,
        path: &Path,
        identity: FileIdentity,
    ) -> std::io::Result<Arc<LeasedFile>> {
        self.open_mode(run_uid, path, identity, false)
    }

    fn open_mode(
        &self,
        run_uid: u64,
        path: &Path,
        identity: FileIdentity,
        write: bool,
    ) -> std::io::Result<Arc<LeasedFile>> {
        // Fast path: O(1) hit in LRU cache; clone Arc<LeasedFile> and perform pread lock-free.
        let evicted_before_open = {
            let mut g = self.inner.lock().unwrap();
            if let Some(&slot) = g.map.get(&run_uid) {
                let matches = g.entries[slot]
                    .as_ref()
                    .is_some_and(|n| n.identity == identity);
                if matches {
                    let file = Arc::clone(&g.entries[slot].as_ref().unwrap().file);
                    g.detach(slot);
                    g.push_front(slot);
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(file);
                }
                return Err(std::io::Error::other("run identity changed"));
            }
            if g.map.len() >= g.capacity {
                g.pop_lru()
            } else {
                None
            }
        };
        if evicted_before_open.is_some() {
            self.evictions.fetch_add(1, Ordering::Relaxed);
            drop(evicted_before_open);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);

        // Slow path: reopen outside the pool mutex with FileIdentity verification.
        let permit = self.permit();
        let reopened = Arc::new(LeasedFile {
            file: identity.reopen(path, write)?,
            _permit: permit,
        });
        self.reopens.fetch_add(1, Ordering::Relaxed);

        let (result, evicted_after_insert) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(&slot) = g.map.get(&run_uid)
                && g.entries[slot]
                    .as_ref()
                    .is_some_and(|n| n.identity == identity)
            {
                let existing = Arc::clone(&g.entries[slot].as_ref().unwrap().file);
                g.detach(slot);
                g.push_front(slot);
                (existing, Some(reopened))
            } else {
                let ev = g.insert(run_uid, identity, Arc::clone(&reopened));
                (reopened, ev)
            }
        };
        if evicted_after_insert.is_some()
            && !Arc::ptr_eq(&result, evicted_after_insert.as_ref().unwrap())
        {
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
        drop(evicted_after_insert);
        self.notify_insert();
        Ok(result)
    }
}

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

/// Persisted Bloom key extraction policy for a sorted `.run` / `.spine` file.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum BloomKeyExtractor {
    /// Index the entire encoded key (`FullRow` spines, OLAP sorted runs).
    #[default]
    FullKey,
    /// Index the leading `SortKeyDir`-encoded prefix columns before the full-row tiebreaker.
    SortPrefix(Vec<(DataType, SortKeyDir)>),
    /// Index the leading canonical join-key prefix columns (or `JOIN_NULL_SENTINEL`).
    JoinPrefix(Vec<DataType>),
}

impl BloomKeyExtractor {
    /// Validate that the extractor specification is well-formed.
    pub fn validate(&self) -> Result<()> {
        match self {
            BloomKeyExtractor::FullKey => Ok(()),
            BloomKeyExtractor::SortPrefix(cols) if cols.is_empty() => Err(Error::InvalidSchema(
                "BloomKeyExtractor::SortPrefix requires at least one column".into(),
            )),
            BloomKeyExtractor::JoinPrefix(types) if types.is_empty() => Err(Error::InvalidSchema(
                "BloomKeyExtractor::JoinPrefix requires at least one column".into(),
            )),
            _ => Ok(()),
        }
    }

    /// Extra descriptor bytes beyond the 1-byte policy tag.
    fn extra_encoded_bytes(&self) -> usize {
        match self {
            BloomKeyExtractor::FullKey => 0,
            BloomKeyExtractor::SortPrefix(cols) => {
                4usize.saturating_add(cols.len().saturating_mul(2))
            }
            BloomKeyExtractor::JoinPrefix(types) => 4usize.saturating_add(types.len()),
        }
    }

    /// Extract the indexed prefix slice from `full_key` in O(prefix_len) without allocating.
    ///
    /// Returns `Err` if `full_key` is malformed or truncated relative to this policy.
    pub fn extract_prefix<'a>(&self, full_key: &'a [u8]) -> Result<&'a [u8]> {
        match self {
            BloomKeyExtractor::FullKey => Ok(full_key),
            BloomKeyExtractor::SortPrefix(cols) => {
                if cols.is_empty() {
                    return Err(Error::InvalidSchema("empty SortPrefix Bloom policy".into()));
                }
                let mut pos = 0usize;
                for &(dt, dir) in cols {
                    let tag = *full_key.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated SortPrefix encoded key".into())
                    })?;
                    pos += 1;
                    let null_tag = if dir.nulls_first {
                        TAG_NULL_FIRST
                    } else {
                        TAG_NULL
                    };
                    if tag == null_tag {
                        continue;
                    }
                    if tag != TAG_NON_NULL {
                        return Err(Error::InvalidSchema(format!(
                            "invalid SortPrefix tag 0x{tag:02x}"
                        )));
                    }
                    pos = scan_ordered_payload(full_key, pos, dt, dir.asc)?;
                }
                Ok(&full_key[..pos])
            }
            BloomKeyExtractor::JoinPrefix(types) => {
                if types.is_empty() {
                    return Err(Error::InvalidSchema("empty JoinPrefix Bloom policy".into()));
                }
                if full_key.first() == Some(&JOIN_NULL_SENTINEL) {
                    return Ok(&full_key[..1]);
                }
                let mut pos = 0usize;
                for &dt in types {
                    let tag = *full_key.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated JoinPrefix encoded key".into())
                    })?;
                    pos += 1;
                    if tag == 0x00 {
                        // null_safe NULL component
                        continue;
                    }
                    match dt {
                        DataType::Int32
                        | DataType::Int64
                        | DataType::UInt64
                        | DataType::Float32
                        | DataType::Float64 => {
                            if !matches!(tag, 0x10..=0x12) {
                                return Err(Error::InvalidSchema(format!(
                                    "invalid numeric JoinPrefix tag 0x{tag:02x}"
                                )));
                            }
                            if pos.checked_add(8).is_none_or(|end| end > full_key.len()) {
                                return Err(Error::InvalidSchema(
                                    "truncated numeric JoinPrefix payload".into(),
                                ));
                            }
                            pos += 8;
                        }
                        DataType::Bool
                        | DataType::Timestamp
                        | DataType::VarChar
                        | DataType::VarBytes => {
                            if tag != 0x20 {
                                return Err(Error::InvalidSchema(format!(
                                    "invalid non-numeric JoinPrefix tag 0x{tag:02x}"
                                )));
                            }
                            let val_tag = *full_key.get(pos).ok_or_else(|| {
                                Error::InvalidSchema("truncated JoinPrefix value tag".into())
                            })?;
                            if val_tag != TAG_NON_NULL {
                                return Err(Error::InvalidSchema(format!(
                                    "invalid JoinPrefix value tag 0x{val_tag:02x}"
                                )));
                            }
                            pos += 1;
                            pos = scan_ordered_payload(full_key, pos, dt, true)?;
                        }
                    }
                }
                Ok(&full_key[..pos])
            }
        }
    }
}

pub(crate) fn scan_ordered_payload(
    buf: &[u8],
    mut pos: usize,
    dt: DataType,
    asc: bool,
) -> Result<usize> {
    match dt {
        DataType::Bool => {
            let b = *buf
                .get(pos)
                .ok_or_else(|| Error::InvalidSchema("truncated Bool encoded key".into()))?;
            let valid = if asc { b <= 1 } else { b >= 0xFE };
            if !valid {
                return Err(Error::InvalidSchema(format!(
                    "invalid Bool encoded key byte 0x{b:02x}"
                )));
            }
            Ok(pos + 1)
        }
        DataType::Int32 | DataType::Float32 => {
            let end = pos
                .checked_add(4)
                .filter(|&e| e <= buf.len())
                .ok_or_else(|| Error::InvalidSchema("truncated 4-byte encoded key".into()))?;
            Ok(end)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
            let end = pos
                .checked_add(8)
                .filter(|&e| e <= buf.len())
                .ok_or_else(|| Error::InvalidSchema("truncated 8-byte encoded key".into()))?;
            Ok(end)
        }
        DataType::VarChar | DataType::VarBytes => {
            let esc = if asc { 0x00u8 } else { 0xFFu8 };
            let escaped_zero_second = if asc { 0xFFu8 } else { 0x00u8 };
            loop {
                let b = *buf.get(pos).ok_or_else(|| {
                    Error::InvalidSchema("unterminated varlen encoded key".into())
                })?;
                pos += 1;
                if b == esc {
                    let next = *buf.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated varlen escape in encoded key".into())
                    })?;
                    pos += 1;
                    if next == esc {
                        return Ok(pos);
                    }
                    if next != escaped_zero_second {
                        return Err(Error::InvalidSchema(format!(
                            "invalid varlen escape sequence 0x{b:02x} 0x{next:02x}"
                        )));
                    }
                }
            }
        }
    }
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
        Self::with_blocks(Self::block_count(expected_keys), hash_seed)
    }

    fn with_blocks(num_blocks: usize, hash_seed: u64) -> Self {
        debug_assert!((1..=(1 << 22)).contains(&num_blocks));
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

    fn write_to(&self, out: &mut impl Write) -> std::io::Result<u64> {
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

    fn check_path(self, path: &Path) -> std::io::Result<()> {
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.dev() != self.device || metadata.ino() != self.inode {
            return Err(std::io::Error::other("managed spill path changed"));
        }
        Ok(())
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunStatsMetadata {
    total_abs_weight: u128,
    max_key_abs_weight: u128,
    has_split_pieces: bool,
    distinct_prefixes: Option<u64>,
}

fn validate_sort_and_bloom_policy(
    sorted: bool,
    sort_dirs: &[SortKeyDir],
    bloom_extractor: &BloomKeyExtractor,
) -> Result<()> {
    bloom_extractor.validate()?;
    if !sorted {
        if !sort_dirs.is_empty() {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot declare sort_dirs".into(),
            ));
        }
        if *bloom_extractor != BloomKeyExtractor::FullKey {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot use a prefix BloomKeyExtractor".into(),
            ));
        }
        return Ok(());
    }
    if let BloomKeyExtractor::SortPrefix(cols) = bloom_extractor
        && !sort_dirs.is_empty()
    {
        if sort_dirs.len() < cols.len() {
            return Err(Error::InvalidSchema(format!(
                "SortPrefix Bloom policy has {} columns, exceeding sort_dirs len {}",
                cols.len(),
                sort_dirs.len()
            )));
        }
        for (idx, (&(_, bdir), &sdir)) in cols.iter().zip(sort_dirs.iter()).enumerate() {
            if bdir != sdir {
                return Err(Error::InvalidSchema(format!(
                    "SortPrefix Bloom direction at column {idx} disagrees with sort_dirs"
                )));
            }
        }
    }
    Ok(())
}

fn encode_schema_descriptor_prefix(
    schema: &SchemaRef,
    sort_dirs: &[SortKeyDir],
    bloom_extractor: &BloomKeyExtractor,
    capacity: usize,
) -> Result<Vec<u8>> {
    bloom_extractor.validate()?;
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
    match bloom_extractor {
        BloomKeyExtractor::FullKey => {
            buf.push(BLOOM_POLICY_TAG_FULL_KEY);
        }
        BloomKeyExtractor::SortPrefix(cols) => {
            let count = u32::try_from(cols.len()).map_err(|_| {
                Error::Unsupported("run file bloom sort prefix count exceeds u32::MAX".into())
            })?;
            buf.push(BLOOM_POLICY_TAG_SORT_PREFIX);
            buf.extend_from_slice(&count.to_le_bytes());
            for &(dt, dir) in cols {
                buf.push(dt as u8);
                let mut flags = 0u8;
                if dir.asc {
                    flags |= 1 << 0;
                }
                if dir.nulls_first {
                    flags |= 1 << 1;
                }
                buf.push(flags);
            }
        }
        BloomKeyExtractor::JoinPrefix(types) => {
            let count = u32::try_from(types.len()).map_err(|_| {
                Error::Unsupported("run file bloom join prefix count exceeds u32::MAX".into())
            })?;
            buf.push(BLOOM_POLICY_TAG_JOIN_PREFIX);
            buf.extend_from_slice(&count.to_le_bytes());
            for &dt in types {
                buf.push(dt as u8);
            }
        }
    }
    Ok(buf)
}

fn encode_run_stats_trailer(meta: RunStatsMetadata) -> [u8; RUN_STATS_TRAILER_LEN] {
    let mut out = [0u8; RUN_STATS_TRAILER_LEN];
    let mut flags = 0u8;
    if meta.has_split_pieces {
        flags |= META_FLAG_HAS_SPLIT_PIECES;
    }
    if meta.distinct_prefixes.is_some() {
        flags |= META_FLAG_HAS_DISTINCT_PREFIXES;
    }
    out[0] = flags;
    out[1..17].copy_from_slice(&meta.total_abs_weight.to_le_bytes());
    out[17..33].copy_from_slice(&meta.max_key_abs_weight.to_le_bytes());
    out[33..41].copy_from_slice(&meta.distinct_prefixes.unwrap_or(0).to_le_bytes());
    out
}

fn decode_schema_descriptor(
    bytes: &[u8],
    path: &Path,
) -> Result<(
    SchemaRef,
    Vec<SortKeyDir>,
    BloomKeyExtractor,
    RunStatsMetadata,
)> {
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
    let bloom_tag = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
    let bloom_extractor = match bloom_tag {
        BLOOM_POLICY_TAG_FULL_KEY => BloomKeyExtractor::FullKey,
        BLOOM_POLICY_TAG_SORT_PREFIX => {
            let count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
            if count == 0 || count > cur.len() / 2 {
                return Err(corrupt(
                    path,
                    format!("bloom sort prefix count {count} out of descriptor bounds"),
                ));
            }
            let mut cols = Vec::with_capacity(count);
            for _ in 0..count {
                let dt_tag = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                let dt = DataType::from_u8(dt_tag).map_err(|e| corrupt(path, e.to_string()))?;
                let f = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                if (f & !0x03) != 0 {
                    return Err(corrupt(
                        path,
                        format!("unknown bloom sort prefix flags 0x{f:02x}"),
                    ));
                }
                cols.push((
                    dt,
                    SortKeyDir {
                        asc: (f & 1) != 0,
                        nulls_first: (f & 2) != 0,
                    },
                ));
            }
            BloomKeyExtractor::SortPrefix(cols)
        }
        BLOOM_POLICY_TAG_JOIN_PREFIX => {
            let count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
            if count == 0 || count > cur.len() {
                return Err(corrupt(
                    path,
                    format!("bloom join prefix count {count} out of descriptor bounds"),
                ));
            }
            let mut types = Vec::with_capacity(count);
            for _ in 0..count {
                let dt_tag = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                let dt = DataType::from_u8(dt_tag).map_err(|e| corrupt(path, e.to_string()))?;
                types.push(dt);
            }
            BloomKeyExtractor::JoinPrefix(types)
        }
        other => {
            return Err(corrupt(
                path,
                format!("unknown bloom key policy tag 0x{other:02x}"),
            ));
        }
    };
    let trailer = read_slice(&mut cur, RUN_STATS_TRAILER_LEN)
        .map_err(|e| corrupt(path, format!("run stats metadata truncated: {e}")))?;
    if !cur.is_empty() {
        return Err(corrupt(
            path,
            format!("schema descriptor has {} trailing bytes", cur.len()),
        ));
    }
    let meta_flags = trailer[0];
    if (meta_flags & !KNOWN_META_FLAGS) != 0 {
        return Err(corrupt(
            path,
            format!("unknown run stats meta flags 0x{meta_flags:02x}"),
        ));
    }
    let has_split_pieces = (meta_flags & META_FLAG_HAS_SPLIT_PIECES) != 0;
    let has_distinct_prefixes = (meta_flags & META_FLAG_HAS_DISTINCT_PREFIXES) != 0;
    let total_abs_weight = u128::from_le_bytes(trailer[1..17].try_into().unwrap());
    let max_key_abs_weight = u128::from_le_bytes(trailer[17..33].try_into().unwrap());
    let distinct_prefixes_raw = u64::from_le_bytes(trailer[33..41].try_into().unwrap());
    if max_key_abs_weight > total_abs_weight {
        return Err(corrupt(
            path,
            format!(
                "run stats max_key_abs_weight ({max_key_abs_weight}) exceeds total_abs_weight ({total_abs_weight})"
            ),
        ));
    }
    if !has_distinct_prefixes && distinct_prefixes_raw != 0 {
        return Err(corrupt(
            path,
            "run stats distinct_prefixes non-zero when unset",
        ));
    }
    let meta = RunStatsMetadata {
        total_abs_weight,
        max_key_abs_weight,
        has_split_pieces,
        distinct_prefixes: has_distinct_prefixes.then_some(distinct_prefixes_raw),
    };
    Ok((
        Arc::new(Schema::new(fields)),
        sort_dirs,
        bloom_extractor,
        meta,
    ))
}

// Callers have validated packed offsets through the block codec before inspecting rows.
fn keys_are_sorted(keys: &EncodedKeys) -> bool {
    (1..keys.len()).all(|i| keys.key_at(i - 1) <= keys.key_at(i))
}

#[cfg(test)]
fn validate_index_entry(
    entry: &BlockIndexEntry,
    next_offset: u64,
    index_offset: u64,
    previous_max: Option<&[u8]>,
    sorted: bool,
    path: &Path,
) -> Result<u64> {
    validate_index_fields(
        (entry.file_offset, entry.block_len, entry.row_count),
        &entry.min_key,
        &entry.max_key,
        next_offset,
        index_offset,
        previous_max,
        sorted,
        path,
    )
}

#[allow(clippy::too_many_arguments)]
fn validate_index_fields(
    (file_offset, block_len, row_count): (u64, u32, u32),
    min_key: &[u8],
    max_key: &[u8],
    next_offset: u64,
    index_offset: u64,
    previous_max: Option<&[u8]>,
    sorted: bool,
    path: &Path,
) -> Result<u64> {
    let end_offset = file_offset
        .checked_add(u64::from(block_len))
        .ok_or_else(|| corrupt(path, "block end offset overflow"))?;
    if file_offset != next_offset
        || end_offset > index_offset
        || (block_len as usize) < BLOCK_HEADER_LEN
        || row_count == 0
    {
        return Err(corrupt(
            path,
            format!(
                "invalid block range [{file_offset}..{end_offset}), expected a nonempty block at {next_offset} ending by {index_offset}"
            ),
        ));
    }
    if sorted {
        if min_key > max_key || previous_max.is_some_and(|max| max > min_key) {
            return Err(corrupt(
                path,
                "sparse block index key fences are out of order",
            ));
        }
    } else if !min_key.is_empty() || !max_key.is_empty() {
        return Err(corrupt(
            path,
            "unsorted run has sparse block index key fences",
        ));
    }
    Ok(end_offset)
}

/// Sequential writer producing a checksummed Format v1 `.run` or `.spine` file.
pub struct RunFileWriter {
    spill_file: Option<Arc<SpillFile>>,
    spill_mgr: Option<Arc<SpillManager>>,
    fd_pool: Arc<RunFdPool>,
    /// Final published path of this run (equals `write_path` for ephemeral/standalone runs).
    final_path: PathBuf,
    /// Path currently written to (`.tmp` staging path for durable directory spines).
    write_path: PathBuf,
    /// RAII cleanup guard for durable `.tmp` staging files (disarmed on atomic rename).
    pending_guard: Option<PendingFileGuard>,
    /// Managed writable leases can be evicted between positional appends.
    writable: Option<WritableRun>,
    file: Option<File>,
    identity: FileIdentity,
    standalone_handle: bool,
    poisoned: bool,
    schema: SchemaRef,
    options: RunWriteOptions,
    schema_len: u32,
    schema_prefix_crc: u32,
    write_offset: u64,
    row_count: u64,
    max_merge_row: usize,
    max_merge_key: usize,
    total_abs_weight: u128,
    max_key_abs_weight: u128,
    cur_key_abs_weight: u128,
    has_split_pieces: bool,
    /// Resident full entries while they fit `index_budget`.
    index: Vec<BlockIndexEntry>,
    /// Fence bytes held by `index`.
    resident_key_bytes: usize,
    /// Entries streamed to a temporary file once the resident budget is exceeded.
    paged: Option<PagedWriterIndex>,
    /// Exact maximum key of the previous block while paged (ordering and split-piece checks).
    prev_max_key: Vec<u8>,
    /// Bytes of `reservation` charged for the paged index.
    index_charge: usize,
    index_budget: usize,
    anchor_budget: usize,
    compact_index: Option<Vec<BlockLocation>>,
    compact_in_memory_fences: bool,
    bloom: Option<BlockedBloomFilter>,
    /// Distinct Bloom keys appended so far for sorted runs (`None` for unsorted runs).
    distinct_prefixes: Option<u64>,
    reservation: Option<MemoryReservation>,
    workspace: Option<MemoryReservation>,
}

/// Writer index state after paging: block locations, sampled anchors and the temporary file
/// holding every serialized entry.
struct PagedWriterIndex {
    spool: IndexSpool,
    locs: Locations,
    sampler: AnchorSampler,
}

/// Fraction of the currently available memory a new run's Bloom filter may claim. The rest stays
/// free for the merge cursor, write headroom and block encoding that follow writer creation.
const BLOOM_HEADROOM_DIVISOR: usize = 4;

/// Admit a Bloom filter for a new sorted run.
///
/// The filter is optional pruning metadata: readers treat a missing filter as "may contain", so
/// correctness never depends on it. Under memory pressure the filter is therefore degraded
/// rather than failing the write: it is capped at `available / BLOOM_HEADROOM_DIVISOR` bytes
/// (fewer blocks, so a higher false-positive rate than the ~1% target), and omitted entirely
/// (fence-only run) when not even one block can be admitted.
fn admit_bloom_filter(
    expected_keys: usize,
    reservation: Option<&mut MemoryReservation>,
) -> Result<Option<BlockedBloomFilter>> {
    const SEED: u64 = 0x517C_C1B7_2722_0A95;
    let full_blocks = BlockedBloomFilter::block_count(expected_keys);
    let Some(res) = reservation else {
        return Ok(Some(BlockedBloomFilter::with_blocks(full_blocks, SEED)));
    };
    let headroom_blocks =
        res.available_bytes() / BLOOM_HEADROOM_DIVISOR / BlockedBloomFilter::BLOCK_BYTES;
    let blocks = full_blocks.min(headroom_blocks);
    if blocks == 0 {
        return Ok(None);
    }
    match res.try_grow_optional(blocks * BlockedBloomFilter::BLOCK_BYTES) {
        Ok(_) => Ok(Some(BlockedBloomFilter::with_blocks(blocks, SEED))),
        // Lost a race for the headroom: fall back to a fence-only run.
        Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
        Err(e) => Err(e),
    }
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
            spill_mgr,
            query_id,
            schema,
            options,
            stats,
            Some(reservation),
            Some(workspace),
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
        let (spill_file, file) = spill_mgr
            .fd_pool()
            .open_new(|| spill_mgr.create_spill_file(query_id, stats))?;
        let path = spill_file.path().to_path_buf();
        Self::new_inner(
            Some(spill_file),
            Some(Arc::clone(spill_mgr)),
            Arc::clone(spill_mgr.fd_pool()),
            path.clone(),
            path,
            None,
            file.file,
            Some(file.permit),
            schema,
            options,
            Some(stats),
            reservation,
            workspace,
        )
    }

    /// Create a new ephemeral `.spine` writer managed by `spill_mgr` (`s_<spine_id>_<run_id>.spine`).
    pub fn create_spine(
        spill_mgr: &Arc<SpillManager>,
        spine_id: u64,
        run_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let (spill_file, file) = spill_mgr
            .fd_pool()
            .open_new(|| spill_mgr.create_spine_file(spine_id, run_id))?;
        let path = spill_file.path().to_path_buf();
        Self::new_inner(
            Some(spill_file),
            Some(Arc::clone(spill_mgr)),
            Arc::clone(spill_mgr.fd_pool()),
            path.clone(),
            path,
            None,
            file.file,
            Some(file.permit),
            schema,
            options,
            None,
            Some(reservation),
            None,
        )
    }

    /// Create a durable `.spine` writer inside a checkpoint directory (Phase 6 hook),
    /// staged via `<path>.tmp` with RAII cleanup and atomic `rename` on seal.
    pub fn create_directory_spine(
        path: PathBuf,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::create_directory_spine_in_pool(
            path,
            Arc::clone(RunFdPool::global()),
            schema,
            options,
            reservation,
        )
    }

    /// Create a durable `.spine` writer inside a checkpoint directory sharing an explicit
    /// bounded [`RunFdPool`].
    pub fn create_directory_spine_in_pool(
        path: PathBuf,
        fd_pool: Arc<RunFdPool>,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp_path = staging_tmp_path(&path);
        let mut open = OpenOptions::new();
        open.read(true).write(true).create_new(true);
        #[cfg(unix)]
        open.mode(0o600);
        let ((), file) = fd_pool.open_new(|| Ok(((), open.open(&tmp_path)?)))?;
        let pending_guard = PendingFileGuard::new(tmp_path.clone());
        Self::new_inner(
            None,
            None,
            fd_pool,
            path,
            tmp_path,
            Some(pending_guard),
            file.file,
            Some(file.permit),
            schema,
            options,
            None,
            Some(reservation),
            None,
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
        Self::new_inner(
            None,
            None,
            Arc::clone(RunFdPool::global()),
            path.clone(),
            path,
            None,
            file,
            None,
            schema,
            options,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        spill_file: Option<Arc<SpillFile>>,
        spill_mgr: Option<Arc<SpillManager>>,
        fd_pool: Arc<RunFdPool>,
        final_path: PathBuf,
        write_path: PathBuf,
        pending_guard: Option<PendingFileGuard>,
        mut file: File,
        permit: Option<FdPermit>,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: Option<&AtomicExecutionStats>,
        mut reservation: Option<MemoryReservation>,
        mut workspace: Option<&mut MemoryReservation>,
    ) -> Result<Self> {
        validate_sort_and_bloom_policy(
            options.sorted,
            &options.sort_dirs,
            &options.bloom_extractor,
        )?;
        let schema_bytes = spill_schema_bytes(&schema)
            .saturating_add(options.sort_dirs.len())
            .saturating_add(options.bloom_extractor.extra_encoded_bytes());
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
        let encoded = (|| -> Result<(u64, u32)> {
            let prefix_cap = schema_bytes.saturating_sub(RUN_STATS_TRAILER_LEN);
            let schema_prefix = encode_schema_descriptor_prefix(
                &schema,
                &options.sort_dirs,
                &options.bloom_extractor,
                prefix_cap,
            )?;
            debug_assert_eq!(schema_prefix.len() + RUN_STATS_TRAILER_LEN, schema_bytes);
            let schema_prefix_crc = crc32c(&schema_prefix);
            file.write_all(&[0u8; RUN_HEADER_LEN])?;
            file.write_all(&schema_prefix)?;
            file.write_all(&[0u8; RUN_STATS_TRAILER_LEN])?;
            Ok(((RUN_HEADER_LEN + schema_bytes) as u64, schema_prefix_crc))
        })();
        if let (Some(workspace), Some(schema_scratch)) = (workspace, schema_scratch.as_mut()) {
            workspace.absorb(schema_scratch);
        }
        let (write_offset, schema_prefix_crc) = encoded?;
        if let Some(mgr) = &spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(write_offset, st);
            } else {
                mgr.record_spine_bytes_spilled(write_offset);
            }
        }
        let bloom = if options.enable_bloom && options.sorted {
            admit_bloom_filter(options.expected_rows, reservation.as_mut())?
        } else {
            None
        };
        let identity = FileIdentity::of(&file)?;
        // A standalone writer keeps its caller's handle, which no pool opened.
        let standalone_handle = permit.is_none();
        let (file, writable) = match permit {
            None => (Some(file), None),
            Some(permit) => {
                let file = PermittedFile { file, permit };
                (None, Some(WritableRun::new(&fd_pool, file)?))
            }
        };
        let is_sorted = options.sorted;
        let limit = reservation.as_ref().map(MemoryReservation::limit_bytes);
        let index_budget = resident_index_budget(limit);
        Ok(Self {
            spill_file,
            spill_mgr,
            fd_pool,
            final_path,
            write_path,
            pending_guard,
            writable,
            file,
            identity,
            standalone_handle,
            poisoned: false,
            schema,
            options,
            schema_len,
            schema_prefix_crc,
            write_offset,
            row_count: 0,
            max_merge_row: 0,
            max_merge_key: 0,
            total_abs_weight: 0,
            max_key_abs_weight: 0,
            cur_key_abs_weight: 0,
            has_split_pieces: false,
            index: Vec::new(),
            resident_key_bytes: 0,
            paged: None,
            prev_max_key: Vec::new(),
            index_charge: 0,
            index_budget,
            anchor_budget: anchor_budget(limit),
            compact_index: None,
            compact_in_memory_fences: false,
            bloom,
            distinct_prefixes: is_sorted.then_some(0),
            reservation,
            workspace: None,
        })
    }

    pub(crate) fn use_compact_index(&mut self) {
        assert!(!self.options.sorted && self.row_count == 0);
        self.compact_index = Some(Vec::new());
    }

    /// Compact per-block fences into [`RunIndex::CompactSampled`] on seal (retaining bounded
    /// sampled fence anchors so prefix seek and upper-bound pruning stay fast without O(B) RAM).
    pub(crate) fn set_compact_in_memory_fences(&mut self) {
        self.compact_in_memory_fences = true;
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.final_path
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
        self.append_bounded_opt(batch, keys, Some(stats))
    }

    pub(crate) fn append_bounded_opt(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        self.append_bounded_range(batch, keys, 0, batch.num_rows(), stats)
    }

    /// [`Self::append_bounded_opt`] of rows `offset..offset + len`. Blocks are encoded from the
    /// borrowed range: the encoder copies only the payload its rows use, so a sparse slice
    /// needs no compaction first.
    pub(crate) fn append_bounded_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        let divisor = if self.options.sorted { 8 } else { 16 };
        let rows = offset..offset + len;
        self.append_sized_blocks(batch, keys, rows, stats, divisor, |batch, row| {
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

    pub(crate) fn with_workspace<T>(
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
        self.append_sized_blocks(
            batch,
            None,
            0..batch.num_rows(),
            Some(stats),
            32,
            spool_block_row_bytes,
        )
    }

    /// Append `batch` in blocks of at most `block_target` encoded bytes (a single wider row
    /// still forms its own block), so a caller-funded workspace covers every block.
    pub(crate) fn append_spool_blocks(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
        block_target: usize,
    ) -> Result<()> {
        let divisor = self
            .reservation
            .as_ref()
            .map_or(1, |r| (r.limit_bytes() / block_target.max(1)).max(1));
        self.append_sized_blocks(
            batch,
            None,
            0..batch.num_rows(),
            Some(stats),
            divisor,
            spool_block_row_bytes,
        )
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
            writer.append_range(batch, None, row, 1, Some(stats))
        })
    }

    fn append_sized_blocks(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        rows: std::ops::Range<usize>,
        stats: Option<&AtomicExecutionStats>,
        divisor: usize,
        row_size: impl Fn(&ExecBatch, usize) -> usize,
    ) -> Result<()> {
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
        let Some(reservation) = &self.reservation else {
            return self.append_range(batch, keys, rows.start, rows.len(), stats);
        };
        let block_target = reservation.limit_bytes() / divisor;
        if let Some(keys) = keys {
            keys.validate_for_rows(batch.num_rows())?;
        }
        let mut bytes = 0usize;
        let mut offset = rows.start;
        for row in rows.clone() {
            let row_bytes = row_size(batch, row)
                .saturating_add(keys.map_or(0, |keys| keys.key_at(row).len().saturating_add(4)));
            if row > offset && bytes.saturating_add(row_bytes) > block_target {
                self.append_range(batch, keys, offset, row - offset, stats)?;
                offset = row;
                bytes = 0;
            }
            bytes = bytes.saturating_add(row_bytes);
        }
        self.append_range(batch, keys, offset, rows.end - offset, stats)
    }

    fn append_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: Option<&AtomicExecutionStats>,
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
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        if offset == 0 && len == batch.num_rows() {
            return self.append_block(batch, keys, stats);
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
        let result = self.append_block(&batch.slice(offset, len), keys.as_ref(), stats);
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
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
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
        let weights = batch.weights_slice();
        let result = (|| {
            let mut scratch = Vec::with_capacity(encoded_len);
            encode_keyed_exec_batch(batch, keys, &mut scratch)?;
            debug_assert_eq!(encoded_len, scratch.len());
            self.write_encoded_block(scratch, keys, weights, n, stats)
        })();
        self.restore_write_scratch(&mut scratch_memory);
        if result.is_ok()
            && let Some(keys) = keys
        {
            self.max_merge_row = self
                .max_merge_row
                .max(spill_gather_max_row_bytes(&batch.batch));
            self.max_merge_key = self.max_merge_key.max(
                keys.offsets
                    .windows(2)
                    .map(|ends| (ends[1] - ends[0]) as usize)
                    .max()
                    .unwrap_or_default(),
            );
        }
        result
    }

    /// Exact previous block maximum key (sorted runs), independent of optional anchors.
    fn last_max_key(&self) -> Option<&[u8]> {
        match &self.paged {
            Some(_) => (self.row_count > 0).then_some(self.prev_max_key.as_slice()),
            None => self.index.last().map(|entry| entry.max_key.as_slice()),
        }
    }

    fn index_len(&self) -> usize {
        match (&self.paged, &self.compact_index) {
            (Some(paged), _) => paged.locs.len(),
            (None, Some(locs)) => locs.len(),
            (None, None) => self.index.len(),
        }
    }

    /// Bytes charged for the resident index while it holds full entries.
    fn resident_index_charge(&self) -> usize {
        self.index
            .capacity()
            .saturating_mul(size_of::<BlockIndexEntry>())
            .saturating_add(self.resident_key_bytes)
    }

    /// Admit index growth for one more block before any mutation. Returns the number of spare
    /// entries to reserve. Paged growth beyond the next mandatory entry is optional.
    fn admit_index_entry(&mut self, fence_bytes: usize, max_key_len: usize) -> Result<usize> {
        if self.paged.is_none()
            && self.compact_index.is_none()
            && self
                .resident_index_charge()
                .saturating_add(fence_bytes)
                .saturating_add(size_of::<BlockIndexEntry>())
                > self.index_budget
        {
            self.page_index()?;
        }
        if let Some(compact) = &self.compact_index
            && compact
                .len()
                .saturating_add(1)
                .saturating_mul(size_of::<BlockLocation>())
                > self.index_budget
        {
            // Compact unsorted blocks have no fences. Stream both directories
            // before relinquishing any of the original location charge.
            let mut grant =
                self.reserve_write_scratch("spill_location_page", Locations::PAGE_CHARGE)?;
            let compact = self.compact_index.as_ref().unwrap();
            let mut spool =
                IndexSpool::create(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            let mut locs = Locations::default();
            locs.page(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            for &loc in compact {
                let entry_offset =
                    spool.append(loc.file_offset, loc.block_len, loc.row_count, &[], &[])?;
                locs.push(PagedLoc { loc, entry_offset })?;
            }
            let old = compact.capacity() * size_of::<BlockLocation>();
            self.compact_index = None;
            if let (Some(res), Some(grant)) = (&mut self.reservation, &mut grant) {
                res.absorb(grant);
                res.shrink(old);
            }
            self.index_charge = Locations::PAGE_CHARGE;
            self.paged = Some(PagedWriterIndex {
                spool,
                locs,
                sampler: AnchorSampler::new(0),
            });
        }
        if self.paged.as_ref().is_some_and(|p| {
            !p.locs.on_disk()
                && (p.locs.len() + 1).saturating_mul(size_of::<PagedLoc>()) > self.index_budget
        }) {
            let mut grant =
                self.reserve_write_scratch("spill_location_page", Locations::PAGE_CHARGE)?;
            let locs = &mut self.paged.as_mut().unwrap().locs;
            let old = locs.capacity() * size_of::<PagedLoc>();
            locs.page(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            if let (Some(res), Some(grant)) = (&mut self.reservation, &mut grant) {
                res.absorb(grant);
                res.shrink(old);
            }
            self.index_charge = self.index_charge.saturating_sub(old) + Locations::PAGE_CHARGE;
        }
        if let Some(paged) = &self.paged {
            let len = paged.locs.len();
            let capacity = paged.locs.capacity();
            let key_growth = max_key_len.saturating_sub(self.prev_max_key.capacity());
            let mut extra = if len == capacity && !paged.locs.on_disk() {
                len.max(1)
                    .min(self.index_budget / size_of::<PagedLoc>() - len)
            } else {
                0
            };
            if self.reservation.is_some() {
                let mut admit = |entries: usize| {
                    let bytes =
                        key_growth.saturating_add(entries.saturating_mul(size_of::<PagedLoc>()));
                    let mut grant = if entries > 1 {
                        let mut optional = self
                            .reservation
                            .as_ref()
                            .unwrap()
                            .sibling("spill_index_entry");
                        optional.try_grow_optional(bytes)?;
                        optional
                    } else {
                        self.reserve_write_scratch("spill_index_entry", bytes)?
                            .unwrap()
                    };
                    self.reservation.as_mut().unwrap().absorb(&mut grant);
                    Ok::<_, Error>(())
                };
                match admit(extra) {
                    Err(Error::MemoryLimitExceeded { .. }) if extra > 1 => {
                        admit(1)?;
                        extra = 1;
                    }
                    result => result?,
                }
                self.index_charge = self
                    .index_charge
                    .saturating_add(key_growth)
                    .saturating_add(extra.saturating_mul(size_of::<PagedLoc>()));
            }
            return Ok(extra);
        }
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
                    extra.try_grow_optional(bytes)?;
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
        Ok(extra_entries)
    }

    /// Move the resident full entries to a temporary index file and keep only locations, the
    /// exact previous maximum and budgeted anchors. Funds the new locations before releasing
    /// the old entries, so old and new storage briefly coexist under admission.
    fn page_index(&mut self) -> Result<()> {
        let n = self.index.len();
        let locs_bytes = n.saturating_add(1).saturating_mul(size_of::<PagedLoc>());
        let last_max = self.index.last().map_or(0, |entry| entry.max_key.len());
        let new_bytes = locs_bytes.saturating_add(last_max);
        let mut grant = match &self.reservation {
            Some(reservation) => {
                let mut grant = reservation.sibling("spill_index_paging");
                grant.try_grow(new_bytes)?;
                Some(grant)
            }
            None => None,
        };
        let mut spool =
            IndexSpool::create(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
        let mut locs = Locations::default();
        locs.reserve_exact(n + 1);
        for entry in &self.index {
            let entry_offset = spool.append(
                entry.file_offset,
                entry.block_len,
                entry.row_count,
                &entry.min_key,
                &entry.max_key,
            )?;
            locs.push(PagedLoc {
                loc: BlockLocation {
                    file_offset: entry.file_offset,
                    block_len: entry.block_len,
                    row_count: entry.row_count,
                },
                entry_offset,
            })?;
        }
        let mut sampler = AnchorSampler::new(self.anchor_budget);
        let old_charge = self.resident_index_charge();
        let entries = std::mem::take(&mut self.index);
        let mut prev_max = Vec::new();
        let last = entries.len().saturating_sub(1);
        for (block, entry) in entries.into_iter().enumerate() {
            let BlockIndexEntry {
                min_key, max_key, ..
            } = entry;
            if block == last {
                prev_max = max_key.clone();
            }
            if self.options.sorted {
                sampler.offer(block, &min_key, &max_key, || {
                    (min_key.clone(), max_key.clone())
                });
            }
        }
        self.resident_key_bytes = 0;
        self.prev_max_key = prev_max;
        let paged = PagedWriterIndex {
            spool,
            locs,
            sampler,
        };
        let live = paged_index_bytes(paged.locs.capacity(), &paged.sampler.anchors)
            .saturating_add(self.prev_max_key.capacity());
        if let (Some(reservation), Some(grant)) = (self.reservation.as_mut(), grant.as_mut()) {
            reservation.absorb(grant);
            let charged = old_charge.saturating_add(new_bytes);
            if charged > live {
                reservation.shrink(charged - live);
            } else {
                reservation.try_grow(live - charged)?;
            }
        }
        self.index_charge = live;
        self.paged = Some(paged);
        Ok(())
    }

    fn write_encoded_block(
        &mut self,
        scratch: Vec<u8>,
        keys: Option<&EncodedKeys>,
        weights: Option<&[i64]>,
        n: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        let (min_key, max_key) = if let Some(k) = keys {
            let min = k.key_at(0);
            if !keys_are_sorted(k) || self.last_max_key().is_some_and(|prev| prev > min) {
                return Err(Error::InvalidSchema(
                    "RunFileWriter keys must be appended in non-decreasing order".into(),
                ));
            }
            // Enforce Bloom key-policy validation on every sorted block even when Bloom is disabled.
            if !matches!(self.options.bloom_extractor, BloomKeyExtractor::FullKey) {
                for row in 0..n {
                    self.options.bloom_extractor.extract_prefix(k.key_at(row))?;
                }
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
        let extra_entries = self.admit_index_entry(fence_bytes, max_key.len())?;
        let paged = self.paged.is_some();
        if let Some(index) = &mut self.paged {
            index.locs.reserve_exact(extra_entries);
            self.prev_max_key
                .reserve_exact(max_key.len().saturating_sub(self.prev_max_key.len()));
        } else if let Some(index) = &mut self.compact_index {
            index.reserve_exact(extra_entries);
        } else {
            self.index.reserve_exact(extra_entries);
        }
        let write = || match &self.file {
            Some(file) => file.write_all_at(&scratch, file_offset),
            None => (if self.pending_guard.is_some() {
                self.identity.check_path(&self.write_path)
            } else {
                Ok(())
            })
            .and_then(|_| self.writable.as_ref().unwrap().lease(&self.write_path))
            .and_then(|file| file.write_all_at(&scratch, file_offset)),
        };
        #[cfg(not(test))]
        let write = write();
        #[cfg(test)]
        RUN_WRITE_PAUSE.with(|pause| {
            if let Some(pause) = &*pause.borrow() {
                pause();
            }
        });
        #[cfg(test)]
        let write = injected_run_write().and_then(|()| write());
        if let Err(error) = write {
            self.poisoned = true;
            if !paged && let Some(reservation) = self.reservation.as_mut() {
                reservation.shrink(fence_bytes);
            }
            return Err(error.into());
        }
        drop(scratch);
        let entry_offset = match &mut self.paged {
            Some(index) => {
                match index
                    .spool
                    .append(file_offset, block_len, row_count_u32, min_key, max_key)
                {
                    Ok(offset) => Some(offset),
                    Err(error) => {
                        self.poisoned = true;
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        self.write_offset = next_offset;
        self.row_count = next_row_count;
        match keys {
            Some(keys) => {
                // Track exact per-key weight bounds, split pieces, Bloom insertions, and distinct
                // prefixes in one sequential pass over this block's sorted keys.
                let prev_max = if self.row_count == u64::from(row_count_u32) {
                    None
                } else if paged {
                    Some(self.prev_max_key.as_slice())
                } else {
                    self.index.last().map(|entry| entry.max_key.as_slice())
                };
                let mut prev_key: Option<&[u8]> = prev_max;
                let mut prev_prefix: Option<&[u8]> =
                    prev_key.and_then(|pk| self.options.bloom_extractor.extract_prefix(pk).ok());
                let mut distinct = 0u64;
                for row in 0..n {
                    let rk = keys.key_at(row);
                    let abs_w = weights.map_or(1u128, |ws| u128::from(ws[row].unsigned_abs()));
                    self.total_abs_weight = self.total_abs_weight.saturating_add(abs_w);
                    if prev_key == Some(rk) {
                        self.has_split_pieces = true;
                        self.cur_key_abs_weight = self.cur_key_abs_weight.saturating_add(abs_w);
                    } else {
                        self.cur_key_abs_weight = abs_w;
                        prev_key = Some(rk);
                    }
                    self.max_key_abs_weight = self.max_key_abs_weight.max(self.cur_key_abs_weight);

                    let prefix = self.options.bloom_extractor.extract_prefix(rk)?;
                    if prev_prefix != Some(prefix) {
                        if let Some(bloom) = &mut self.bloom {
                            bloom.insert(prefix);
                        }
                        distinct += 1;
                        prev_prefix = Some(prefix);
                    }
                }
                self.distinct_prefixes = self.distinct_prefixes.map(|d| d.saturating_add(distinct));
            }
            None => {
                let batch_abs = weights.map_or(n as u128, |ws| {
                    ws.iter().fold(0u128, |acc, &w| {
                        acc.saturating_add(u128::from(w.unsigned_abs()))
                    })
                });
                self.total_abs_weight = self.total_abs_weight.saturating_add(batch_abs);
                self.max_key_abs_weight = self.total_abs_weight;
                self.distinct_prefixes = None;
            }
        }
        if let Some(index) = &mut self.paged {
            let block = index.locs.len();
            index
                .locs
                .push(PagedLoc {
                    loc: BlockLocation {
                        file_offset,
                        block_len,
                        row_count: row_count_u32,
                    },
                    entry_offset: entry_offset.unwrap(),
                })
                .inspect_err(|_| self.poisoned = true)?;
            self.prev_max_key.clear();
            self.prev_max_key.extend_from_slice(max_key);
            // Anchors are optional: keep one only when its bytes are independently affordable.
            let before = index.sampler.bytes();
            let cost = run_index::anchor_cost(min_key, max_key);
            let funded = self.options.sorted
                && match self.reservation.as_mut() {
                    Some(reservation) => {
                        let mut optional = reservation.sibling("spill_index_anchor");
                        match optional.try_grow_optional(cost) {
                            Ok(_) => {
                                reservation.absorb(&mut optional);
                                true
                            }
                            Err(Error::MemoryLimitExceeded { .. }) => false,
                            Err(error) => return Err(error),
                        }
                    }
                    None => true,
                };
            if funded {
                index.sampler.offer(block, min_key, max_key, || {
                    (min_key.to_vec(), max_key.to_vec())
                });
                let after = index.sampler.bytes();
                // Return the funded cost when the anchor was skipped, and any bytes freed by
                // a density reduction.
                let released = before.saturating_add(cost).saturating_sub(after);
                if let Some(reservation) = self.reservation.as_mut() {
                    reservation.shrink(released);
                }
                self.index_charge = self
                    .index_charge
                    .saturating_add(after)
                    .saturating_sub(before);
            }
        } else if let Some(index) = &mut self.compact_index {
            index.push(BlockLocation {
                file_offset,
                block_len,
                row_count: row_count_u32,
            });
        } else {
            self.resident_key_bytes = self.resident_key_bytes.saturating_add(fence_bytes);
            self.index.push(BlockIndexEntry {
                file_offset,
                block_len,
                row_count: row_count_u32,
                min_key: min_key.to_vec(),
                max_key: max_key.to_vec(),
            });
        }

        if let Some(mgr) = &self.spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(u64::from(block_len), st);
            } else {
                mgr.record_spine_bytes_spilled(u64::from(block_len));
            }
        }
        Ok(())
    }

    /// Finalize the run file (Sparse Block Index, optional Bloom Filter, Footer, patched Header)
    /// and return an immutable, `pread`-based [`RunFileReader`].
    pub fn finish(self, stats: Option<&AtomicExecutionStats>) -> Result<Arc<RunFileReader>> {
        self.finish_with_sync(stats, false)
    }

    /// Finalize the run file and optionally `fdatasync` it (used by Phase 6 durable checkpoints).
    pub fn finish_with_sync(
        self,
        stats: Option<&AtomicExecutionStats>,
        sync_data: bool,
    ) -> Result<Arc<RunFileReader>> {
        self.seal(stats, sync_data)
    }

    fn seal(
        mut self,
        stats: Option<&AtomicExecutionStats>,
        sync_data: bool,
    ) -> Result<Arc<RunFileReader>> {
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
        let entries = self.index_len();
        let block_count = u32::try_from(entries)
            .map_err(|_| Error::Unsupported("run file block count exceeds u32::MAX".into()))?;

        if self.writable.is_some() {
            self.identity.check_path(&self.write_path)?;
        }
        let index_offset = self.write_offset;
        let writable = self.writable.take();
        let write_path = self.write_path.clone();
        let mut file = SealFile {
            standalone: self.file.take(),
            run: writable.as_ref(),
            path: &write_path,
            pos: index_offset,
        };
        let count = block_count.to_le_bytes();
        let mut idx_crc = crc32c(&count);
        file.write_all(&count)?;
        self.write_offset += count.len() as u64;
        if let Some(paged) = &self.paged {
            // Copy the paged entries in their serialized order instead of rebuilding them.
            idx_crc = paged.spool.copy_into(&mut file, idx_crc)?;
            self.write_offset += paged.spool.len();
        }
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

        let mut flags = RUN_FLAG_HAS_DESCRIPTOR_CRC;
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
        if let Some(mgr) = &self.spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(tail_bytes, st);
            } else {
                mgr.record_spine_bytes_spilled(tail_bytes);
            }
        }

        // Patch the fixed-size run-stats trailer inside the schema descriptor and compute final CRC.
        let run_stats = RunStatsMetadata {
            total_abs_weight: self.total_abs_weight,
            max_key_abs_weight: self.max_key_abs_weight,
            has_split_pieces: self.has_split_pieces,
            distinct_prefixes: self.distinct_prefixes,
        };
        let stats_trailer = encode_run_stats_trailer(run_stats);
        let schema_crc32c = crc32c_update(self.schema_prefix_crc, &stats_trailer);
        let trailer_offset =
            RUN_HEADER_LEN as u64 + u64::from(self.schema_len) - RUN_STATS_TRAILER_LEN as u64;
        file.pos = trailer_offset;
        file.write_all(&stats_trailer)?;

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
        header[52..56].copy_from_slice(&schema_crc32c.to_le_bytes());
        // [56..60] reserved zeros
        let header_crc = crc32c(&header[4..60]);
        header[60..64].copy_from_slice(&header_crc.to_le_bytes());

        file.pos = 0;
        file.write_all(&header)?;
        if sync_data {
            file.with(File::sync_data)?;
        }
        if self.standalone_handle && file.with(|file| file.metadata())?.len() != self.write_offset {
            return Err(Error::InvalidSchema(
                "RunFileWriter file length changed while sealing; use an exclusive non-append handle"
                    .into(),
            ));
        }

        // Durable directory spines publish atomically via rename(.tmp -> final) + optional dir sync.
        if let Some(mut guard) = self.pending_guard.take() {
            std::fs::rename(&self.write_path, &self.final_path)?;
            guard.disarm();
            if sync_data {
                sync_parent_dir(&self.final_path, &self.fd_pool)?;
            }
        }

        let mut reservation = self.reservation;
        let run_index = if let Some(paged) = self.paged {
            let body = index_offset + 4;
            let PagedWriterIndex {
                spool,
                mut locs,
                sampler,
            } = paged;
            drop(spool);
            locs.base = body;
            let anchors = sampler.finish();
            let live = paged_index_bytes(locs.capacity(), &anchors);
            if let Some(res) = reservation.as_mut() {
                // `prev_max_key` and spare anchor capacity drop with the writer.
                let charged = self.index_charge;
                if charged > live {
                    res.shrink(charged - live);
                } else {
                    res.try_grow(live - charged)?;
                }
            }
            RunIndex::Paged { locs, anchors }
        } else if let Some(locs) = self.compact_index {
            RunIndex::CompactSampled {
                locs,
                anchors: Vec::new(),
            }
        } else if self.compact_in_memory_fences && self.options.sorted && !self.index.is_empty() {
            compact_sorted_index(self.index, reservation.as_mut())
        } else {
            RunIndex::FullFences(self.index)
        };

        let run_uid = next_run_uid();
        let standalone = file.standalone.take();
        match (standalone, &writable) {
            (Some(file), _) => {
                let permit = self.fd_pool.permit();
                let file = PermittedFile { file, permit };
                self.fd_pool.insert(run_uid, self.identity, file);
            }
            (None, Some(writable)) => writable.rename_to(run_uid),
            (None, None) => unreachable!("a writer has one of the two"),
        }

        Ok(Arc::new(RunFileReader {
            _spill_file: self.spill_file,
            run_uid,
            fd_pool: self.fd_pool,
            path: self.final_path,
            identity: self.identity,
            schema: self.schema,
            sort_dirs: self.options.sort_dirs,
            bloom_extractor: self.options.bloom_extractor,
            flags,
            row_count: self.row_count,
            merge_row_bounds: self
                .options
                .sorted
                .then_some((self.max_merge_row, self.max_merge_key)),
            file_bytes: self.write_offset,
            total_abs_weight: self.total_abs_weight,
            max_key_abs_weight: self.max_key_abs_weight,
            has_split_pieces: self.has_split_pieces,
            index: run_index,
            bloom: self.bloom,
            distinct_prefixes: self.distinct_prefixes,
            blocks_decoded: AtomicU64::new(0),
            _reservation: reservation,
        }))
    }
}

/// Unified in-memory block index for [`RunFileReader`].
#[derive(Debug)]
enum RunIndex {
    /// Full per-block min/max fences: O(log B) seek + exact block pruning.
    FullFences(Vec<BlockIndexEntry>),
    /// Compact runs (unsorted HashAgg / spilled DeltaConsolidator): 16B `BlockLocation`s plus
    /// sampled fence anchors (every `stride` blocks, always including first and last for sorted
    /// runs) so prefix seek, upper-bound pruning, and inter-block validation stay accurate without
    /// retaining O(B) unbounded fence memory.
    CompactSampled {
        locs: Vec<BlockLocation>,
        anchors: Vec<(usize, Vec<u8>, Vec<u8>)>,
    },
    /// Large indexes: 24-byte locations carrying each entry's absolute offset in the sealed
    /// index, plus budgeted anchors. Exact fences are read from the run file on demand.
    Paged {
        locs: Locations,
        anchors: Vec<(usize, Vec<u8>, Vec<u8>)>,
    },
}

fn compact_sorted_index(
    index: Vec<BlockIndexEntry>,
    reservation: Option<&mut MemoryReservation>,
) -> RunIndex {
    let n = index.len();
    let old_bytes = index
        .capacity()
        .saturating_mul(size_of::<BlockIndexEntry>())
        + index.iter().fold(0usize, |acc, e| {
            acc.saturating_add(e.min_key.len())
                .saturating_add(e.max_key.len())
        });
    let anchor_budget = reservation.as_deref().map_or(16 * 1024, |res| {
        (res.limit_bytes() / 256).clamp(2 * 1024, 16 * 1024)
    });
    let total_anchor_bytes = index.iter().fold(0usize, |acc, e| {
        acc.saturating_add(size_of::<(usize, Vec<u8>, Vec<u8>)>())
            .saturating_add(e.min_key.len())
            .saturating_add(e.max_key.len())
    });
    let stride = total_anchor_bytes.div_ceil(anchor_budget).max(1);
    let mut locs = Vec::with_capacity(n);
    let mut anchors = Vec::new();
    let mut kept_anchor_bytes = 0usize;
    let mut kept_total_bytes = 0usize;
    for (idx, entry) in index.into_iter().enumerate() {
        locs.push(BlockLocation {
            file_offset: entry.file_offset,
            block_len: entry.block_len,
            row_count: entry.row_count,
        });
        if idx == 0 || idx + 1 == n || idx % stride == 0 {
            let entry_key_bytes = entry.min_key.len().saturating_add(entry.max_key.len());
            let entry_total =
                entry_key_bytes.saturating_add(size_of::<(usize, Vec<u8>, Vec<u8>)>());
            if kept_total_bytes.saturating_add(entry_total) <= anchor_budget {
                kept_anchor_bytes = kept_anchor_bytes.saturating_add(entry_key_bytes);
                kept_total_bytes = kept_total_bytes.saturating_add(entry_total);
                anchors.push((idx, entry.min_key, entry.max_key));
            }
        }
    }
    let new_bytes = locs
        .capacity()
        .saturating_mul(size_of::<BlockLocation>())
        .saturating_add(
            anchors
                .capacity()
                .saturating_mul(size_of::<(usize, Vec<u8>, Vec<u8>)>()),
        )
        .saturating_add(kept_anchor_bytes);
    if let Some(res) = reservation
        && old_bytes > new_bytes
    {
        res.shrink(old_bytes - new_bytes);
    }
    RunIndex::CompactSampled { locs, anchors }
}

impl RunIndex {
    #[inline]
    fn len(&self) -> usize {
        match self {
            RunIndex::FullFences(v) => v.len(),
            RunIndex::CompactSampled { locs, .. } => locs.len(),
            RunIndex::Paged { locs, .. } => locs.len(),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn loc(&self, block_idx: usize) -> Result<Option<BlockLocation>> {
        Ok(match self {
            RunIndex::FullFences(v) => v.get(block_idx).map(|e| BlockLocation {
                file_offset: e.file_offset,
                block_len: e.block_len,
                row_count: e.row_count,
            }),
            RunIndex::CompactSampled { locs, .. } => locs.get(block_idx).copied(),
            RunIndex::Paged { locs, .. } => locs.get(block_idx)?.map(|paged| paged.loc),
        })
    }

    #[inline]
    fn anchors(&self) -> &[(usize, Vec<u8>, Vec<u8>)] {
        match self {
            RunIndex::FullFences(_) => &[],
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => anchors,
        }
    }

    #[inline]
    fn min_key(&self) -> Option<&[u8]> {
        match self {
            RunIndex::FullFences(v) => v.first().map(|e| e.min_key.as_slice()),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => anchors
                .first()
                .filter(|(b, _, _)| *b == 0)
                .map(|(_, min_k, _)| min_k.as_slice()),
        }
    }

    #[inline]
    fn max_key(&self) -> Option<&[u8]> {
        match self {
            RunIndex::FullFences(v) => v.last().map(|e| e.max_key.as_slice()),
            RunIndex::CompactSampled { locs, anchors } => anchors
                .last()
                .filter(|(b, _, _)| *b + 1 == locs.len())
                .map(|(_, _, max_k)| max_k.as_slice()),
            RunIndex::Paged { locs, anchors } => anchors
                .last()
                .filter(|(b, _, _)| *b + 1 == locs.len())
                .map(|(_, _, max_k)| max_k.as_slice()),
        }
    }

    /// Anchor-narrowed candidate range `[lo, hi)` for the first block whose maximum is at least
    /// `encoded_key`; `hi` itself is the answer when no block in the range qualifies.
    fn anchor_seek_range(&self, encoded_key: &[u8]) -> (usize, usize) {
        let anchors = self.anchors();
        let a_pos = anchors.partition_point(|(_, _, max_k)| max_k.as_slice() < encoded_key);
        let hi = anchors.get(a_pos).map_or(self.len(), |(blk, _, _)| *blk);
        let lo = if a_pos == 0 {
            0
        } else {
            anchors[a_pos - 1].0 + 1
        };
        (lo.min(hi), hi)
    }

    fn seek_block(&self, encoded_key: &[u8]) -> Option<usize> {
        match self {
            RunIndex::Paged { .. } => {
                // Conservative without file access: the earliest candidate block.
                let (lo, hi) = self.anchor_seek_range(encoded_key);
                (lo.min(hi) < self.len()).then_some(lo.min(hi))
            }
            RunIndex::FullFences(v) => {
                let idx = v.partition_point(|e| e.max_key.as_slice() < encoded_key);
                (idx < v.len()).then_some(idx)
            }
            RunIndex::CompactSampled { locs, anchors } => {
                if locs.is_empty() {
                    return None;
                }
                if anchors.is_empty() {
                    return Some(0);
                }
                let a_pos = anchors.partition_point(|(_, _, max_k)| max_k.as_slice() < encoded_key);
                if a_pos >= anchors.len() {
                    let last_blk = anchors[anchors.len() - 1].0;
                    return (last_blk + 1 < locs.len()).then_some(last_blk + 1);
                }
                let (anchor_blk, ref min_k, _) = anchors[a_pos];
                if encoded_key > min_k.as_slice() {
                    Some(anchor_blk)
                } else if a_pos == 0 {
                    Some(0)
                } else {
                    Some(anchors[a_pos - 1].0 + 1)
                }
            }
        }
    }

    /// True when block `block_idx` is provably wholly `>= hi` from retained fence anchors.
    fn block_min_key_ge(&self, block_idx: usize, hi: &[u8]) -> bool {
        match self {
            RunIndex::FullFences(v) => v.get(block_idx).is_some_and(|e| e.min_key.as_slice() >= hi),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                let pos = anchors.partition_point(|(b, _, _)| *b <= block_idx);
                if pos == 0 {
                    return false;
                }
                let (a_blk, ref a_min, ref a_max) = anchors[pos - 1];
                if a_blk == block_idx {
                    a_min.as_slice() >= hi
                } else {
                    a_max.as_slice() >= hi
                }
            }
        }
    }

    /// True when block `block_idx` is provably wholly `> key` from retained fence anchors.
    fn block_min_key_gt(&self, block_idx: usize, key: &[u8]) -> bool {
        match self {
            RunIndex::FullFences(v) => v.get(block_idx).is_some_and(|e| e.min_key.as_slice() > key),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                let pos = anchors.partition_point(|(b, _, _)| *b <= block_idx);
                if pos == 0 {
                    return false;
                }
                let (a_blk, ref a_min, ref a_max) = anchors[pos - 1];
                if a_blk == block_idx {
                    a_min.as_slice() > key
                } else {
                    a_max.as_slice() > key
                }
            }
        }
    }

    fn validate_block_keys(
        &self,
        block_idx: usize,
        keys: Option<&EncodedKeys>,
        sorted: bool,
        path: &Path,
    ) -> Result<()> {
        if sorted != keys.is_some() {
            return Err(corrupt(
                path,
                format!("block {block_idx} FLAG_HAS_KEYS disagrees with run header"),
            ));
        }
        let Some(keys) = keys else {
            return Ok(());
        };
        if keys.is_empty() || !keys_are_sorted(keys) {
            return Err(corrupt(
                path,
                format!("block {block_idx} keys are empty or out of order"),
            ));
        }
        let first = keys.key_at(0);
        let last = keys.key_at(keys.len() - 1);
        match self {
            RunIndex::FullFences(v) => {
                let entry = &v[block_idx];
                if first != entry.min_key.as_slice() || last != entry.max_key.as_slice() {
                    return Err(corrupt(
                        path,
                        format!("block {block_idx} keys disagree with sparse block index fences"),
                    ));
                }
            }
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                match anchors.binary_search_by_key(&block_idx, |(b, _, _)| *b) {
                    Ok(pos) => {
                        let (_, ref min_k, ref max_k) = anchors[pos];
                        if first != min_k.as_slice() || last != max_k.as_slice() {
                            return Err(corrupt(
                                path,
                                format!(
                                    "block {block_idx} keys disagree with sampled fence anchor"
                                ),
                            ));
                        }
                    }
                    Err(ins) => {
                        if ins > 0 && first < anchors[ins - 1].2.as_slice() {
                            return Err(corrupt(
                                path,
                                format!("block {block_idx} min_key precedes previous fence anchor"),
                            ));
                        }
                        if ins < anchors.len() && last > anchors[ins].1.as_slice() {
                            return Err(corrupt(
                                path,
                                format!("block {block_idx} max_key exceeds next fence anchor"),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn max_loc_metric<F: Fn(BlockLocation) -> usize>(&self, f: F) -> usize {
        match self {
            RunIndex::FullFences(v) => v
                .iter()
                .map(|e| {
                    f(BlockLocation {
                        file_offset: e.file_offset,
                        block_len: e.block_len,
                        row_count: e.row_count,
                    })
                })
                .max()
                .unwrap_or(0),
            RunIndex::CompactSampled { locs, .. } => locs.iter().copied().map(f).max().unwrap_or(0),
            RunIndex::Paged { locs, .. } => locs.max_metric(f),
        }
    }
}

/// Immutable, lock-free (`pread`) reader for a finalized `.run` or `.spine` file.
#[derive(Debug)]
pub struct RunFileReader {
    _spill_file: Option<Arc<SpillFile>>,
    run_uid: u64,
    fd_pool: Arc<RunFdPool>,
    path: PathBuf,
    identity: FileIdentity,
    schema: SchemaRef,
    sort_dirs: Vec<SortKeyDir>,
    bloom_extractor: BloomKeyExtractor,
    flags: u32,
    row_count: u64,
    merge_row_bounds: Option<(usize, usize)>,
    file_bytes: u64,
    total_abs_weight: u128,
    max_key_abs_weight: u128,
    has_split_pieces: bool,
    index: RunIndex,
    bloom: Option<BlockedBloomFilter>,
    /// Persisted distinct Bloom keys under [`Self::bloom_extractor`] (`None` for unsorted runs).
    distinct_prefixes: Option<u64>,
    blocks_decoded: AtomicU64,
    _reservation: Option<MemoryReservation>,
}

impl Drop for RunFileReader {
    fn drop(&mut self) {
        // Evict cached descriptor before `_spill_file` drops and unlinks ephemeral runs.
        self.fd_pool.evict(self.run_uid);
    }
}

pub(crate) struct DecodedRunBlock {
    pub batch: ExecBatch,
    pub keys: Option<EncodedKeys>,
    pub reservation: MemoryReservation,
}

/// Attach an exclusive [`MemoryReservation`] directly to `batch` (zero `unsafe`, zero buffer
/// wrapping overhead, works for 0-column and bufferless batches).
#[cfg(test)]
pub(crate) fn retain_batch_reservation(
    batch: ExecBatch,
    reservation: MemoryReservation,
) -> Result<ExecBatch> {
    Ok(batch.attach_reservation(reservation))
}

pub(crate) fn batch_reservation_overhead(columns: usize, has_weights: bool) -> usize {
    columns
        .saturating_add(usize::from(has_weights))
        .saturating_mul(512)
}

/// Pin `reservation` inside every Arrow buffer of `batch` AND tag `batch` as
/// [`crate::exec::batch::BatchOwnership::PinnedExternal`].
///
/// Reserved exclusively for immutable `MemSpineRun` snapshot aliases whose buffers may outlive
/// `ExecBatch`. Anchoring `reservation` on `ExecBatch` as well ensures 0-column / bufferless
/// batches never drop their charge silently.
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
    let wrapped = match weights {
        Some(weights) => ExecBatch::with_weights(record, weights)?,
        None => ExecBatch::new(record),
    };
    Ok(wrapped.into_pinned_external(reservation))
}

impl RunFileReader {
    /// Open and validate an existing `.run` or `.spine` file from disk using the global
    /// bounded [`RunFdPool`].
    pub fn open_path(path: PathBuf) -> Result<Arc<Self>> {
        Self::open_path_in_pool(path, RunFdPool::global())
    }

    /// Open and validate an existing `.run` or `.spine` file sharing an explicit bounded
    /// [`RunFdPool`].
    pub fn open_path_in_pool(path: PathBuf, fd_pool: &Arc<RunFdPool>) -> Result<Arc<Self>> {
        let ((), file) = fd_pool.open_new(|| Ok(((), File::open(&path)?)))?;
        Self::open_inner(None, path, file, None, Arc::clone(fd_pool))
    }

    /// Open and validate an existing `.run` or `.spine` file from disk, reserving its in-memory
    /// sparse index and optional Bloom filter in `memory` before allocating and sharing `fd_pool`.
    pub fn open_managed(
        path: PathBuf,
        memory: &Arc<MemoryManager>,
        fd_pool: &Arc<RunFdPool>,
    ) -> Result<Arc<Self>> {
        let ((), file) = fd_pool.open_new(|| Ok(((), File::open(&path)?)))?;
        Self::open_inner(None, path, file, Some(memory), Arc::clone(fd_pool))
    }

    /// Open and validate a `.run` or `.spine` file from an open `File` handle using the global
    /// bounded [`RunFdPool`].
    pub fn open_file(
        spill_file: Option<Arc<SpillFile>>,
        path: PathBuf,
        file: File,
    ) -> Result<Arc<Self>> {
        let pool = RunFdPool::global();
        let permit = pool.permit();
        let file = PermittedFile { file, permit };
        Self::open_inner(spill_file, path, file, None, Arc::clone(pool))
    }

    fn open_inner(
        spill_file: Option<Arc<SpillFile>>,
        path: PathBuf,
        file: PermittedFile,
        memory: Option<&Arc<MemoryManager>>,
        fd_pool: Arc<RunFdPool>,
    ) -> Result<Arc<Self>> {
        let identity = FileIdentity::of(&file.file)?;
        let file_bytes = file.file.metadata()?.len();
        // Cached from here on, and leased per read: a large index also writes a location file,
        // and holding two handles at once could exhaust the pool.
        let run_uid = next_run_uid();
        fd_pool.insert(run_uid, identity, file);
        let mut guard = OpenGuard {
            pool: &fd_pool,
            uid: run_uid,
            armed: true,
        };
        let lease = || fd_pool.get_or_open(run_uid, &path, identity);
        let min_len = (RUN_HEADER_LEN + RUN_FOOTER_LEN) as u64;
        if file_bytes < min_len {
            return Err(corrupt(
                &path,
                format!("run file too short ({file_bytes} bytes, minimum {min_len})"),
            ));
        }

        // 1. Validate 16B Footer first.
        let footer = read_exact_at(
            &*lease()?,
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
        let header = read_exact_at(&*lease()?, &path, 0, RUN_HEADER_LEN)?;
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
        if (flags & RUN_FLAG_HAS_DESCRIPTOR_CRC) == 0 {
            return Err(corrupt(
                &path,
                "run file missing mandatory RUN_FLAG_HAS_DESCRIPTOR_CRC flag (incompatible pre-Phase 5 layout)",
            ));
        }
        if header[56..60] != [0u8; 4] {
            return Err(corrupt(&path, "non-zero reserved bytes in run header"));
        }
        let expected_schema_crc = u32::from_le_bytes(header[52..56].try_into().unwrap());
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

        let mut meta_res = memory
            .map(|mem| mem.reserve_with_kind("run_reopen_meta", ReservationKind::Spine, None));
        let mut scratch_res = memory
            .map(|mem| mem.reserve_with_kind("run_reopen_scratch", ReservationKind::Spine, None));

        // 3. Verify checksum & decode Schema, Sort, Bloom Policy & Run-Stats Descriptor.
        let schema_len_usize =
            usize::try_from(schema_len).map_err(|_| corrupt(&path, "schema_len overflow"))?;
        if let Some(ref mut sc) = scratch_res {
            sc.resize(schema_len_usize)?;
        }
        let schema_bytes = read_exact_at(&*lease()?, &path, schema_offset, schema_len_usize)?;
        let actual_schema_crc = crc32c(&schema_bytes);
        if actual_schema_crc != expected_schema_crc {
            return Err(corrupt(
                &path,
                format!(
                    "schema descriptor CRC32C mismatch (expected 0x{expected_schema_crc:08x}, got 0x{actual_schema_crc:08x})"
                ),
            ));
        }
        let (schema, sort_dirs, bloom_extractor, run_stats) =
            decode_schema_descriptor(&schema_bytes, &path)?;
        drop(schema_bytes);
        if let Some(ref mut sc) = scratch_res {
            sc.release_all();
        }
        let sorted = (flags & RUN_FLAG_SORTED) != 0;
        validate_sort_and_bloom_policy(sorted, &sort_dirs, &bloom_extractor)
            .map_err(|e| corrupt(&path, e.to_string()))?;
        if !sorted && run_stats.has_split_pieces {
            return Err(corrupt(
                &path,
                "unsorted run file cannot set has_split_pieces",
            ));
        }
        if row_count == 0
            && (run_stats.total_abs_weight != 0
                || run_stats.max_key_abs_weight != 0
                || run_stats.has_split_pieces)
        {
            return Err(corrupt(
                &path,
                "empty run file has non-zero persisted weight stats",
            ));
        }

        // 4. Stream and validate the Sparse Block Index through bounded scratch, building
        // either full resident fences or a paged representation (locations plus anchors).
        let index_len = usize::try_from(index_end - index_offset)
            .map_err(|_| corrupt(&path, "index section length overflow"))?;
        if index_len < 8 {
            return Err(corrupt(&path, "sparse block index truncated"));
        }
        let body_end = index_end - 4;
        let limit = memory.map(|mem| mem.limit_bytes());
        let chunk = index_len.min(64 * 1024);
        if let Some(ref mut sc) = scratch_res {
            sc.resize(chunk)?;
        }
        // Verify the checksum first in a bounded pass, so damage is reported as a CRC failure
        // before any entry is interpreted.
        let crc_raw = read_exact_at(&*lease()?, &path, body_end, 4)?;
        let expected_idx_crc = u32::from_le_bytes(crc_raw[..4].try_into().unwrap());
        let mut stream = IndexStream::new(&lease, &path, index_offset, body_end, chunk);
        let actual_idx_crc = stream.checksum_rest()?;
        if actual_idx_crc != expected_idx_crc {
            return Err(corrupt(
                &path,
                format!(
                    "sparse block index CRC32C mismatch (expected 0x{expected_idx_crc:08x}, got 0x{actual_idx_crc:08x})"
                ),
            ));
        }
        let mut stream = stream.restart(index_offset);
        let idx_count = stream.read_u32()? as usize;
        if idx_count != block_count {
            return Err(corrupt(
                &path,
                format!("index entry_count ({idx_count}) != header block_count ({block_count})"),
            ));
        }
        if idx_count as u64 > stream.remaining() / run_index::MIN_ENTRY_LEN as u64 {
            return Err(corrupt(
                &path,
                format!("index entry_count {idx_count} exceeds section bounds"),
            ));
        }
        // Same rule as the writer: page once full resident entries would exceed the budget.
        let resident_estimate = idx_count
            .saturating_mul(size_of::<BlockIndexEntry>())
            .saturating_add(
                (stream.remaining() as usize)
                    .saturating_sub(idx_count.saturating_mul(run_index::MIN_ENTRY_LEN)),
            );
        let paged = resident_estimate > resident_index_budget(limit);
        let location_bytes = idx_count.saturating_mul(size_of::<PagedLoc>());
        let disk_locations = location_bytes > resident_index_budget(limit);
        if let Some(ref mut mr) = meta_res {
            let est_index_bytes = if paged {
                (if disk_locations {
                    Locations::PAGE_CHARGE
                } else {
                    location_bytes
                })
                .saturating_add(anchor_budget(limit))
            } else {
                idx_count
                    .saturating_mul(size_of::<BlockIndexEntry>())
                    .saturating_add(
                        (stream.remaining() as usize)
                            .saturating_sub(idx_count.saturating_mul(run_index::MIN_ENTRY_LEN)),
                    )
            }
            .saturating_add(size_of::<RunFileReader>());
            mr.try_grow(est_index_bytes)?;
        }
        let mut index: Vec<BlockIndexEntry> = Vec::new();
        let mut locs = Locations::default();
        if disk_locations {
            locs.page(None, &path, &fd_pool)?;
        } else if paged {
            locs.reserve_exact(idx_count);
        } else {
            index.reserve_exact(idx_count);
        }
        let mut sampler = AnchorSampler::new(anchor_budget(limit));
        let mut min_buf = Vec::new();
        let mut max_buf = Vec::new();
        let mut prev_max = Vec::new();
        let mut total_rows_check = 0u64;
        let mut next_offset = data_start;
        for block in 0..idx_count {
            let entry_offset = stream.position();
            let file_offset = stream.read_u64()?;
            let block_len = stream.read_u32()?;
            let b_rows = stream.read_u32()?;
            let min_len = stream.read_u32()? as usize;
            stream.read_key(min_len, &mut min_buf, scratch_res.as_mut())?;
            let max_len = stream.read_u32()? as usize;
            stream.read_key(max_len, &mut max_buf, scratch_res.as_mut())?;
            next_offset = validate_index_fields(
                (file_offset, block_len, b_rows),
                &min_buf,
                &max_buf,
                next_offset,
                index_offset,
                (block > 0).then_some(prev_max.as_slice()),
                sorted,
                &path,
            )?;
            total_rows_check = total_rows_check
                .checked_add(u64::from(b_rows))
                .ok_or_else(|| corrupt(&path, "row count sum overflow"))?;
            if paged {
                locs.push(PagedLoc {
                    loc: BlockLocation {
                        file_offset,
                        block_len,
                        row_count: b_rows,
                    },
                    entry_offset,
                })?;
                if sorted {
                    sampler.offer(block, &min_buf, &max_buf, || {
                        (min_buf.clone(), max_buf.clone())
                    });
                }
            } else {
                index.push(BlockIndexEntry {
                    file_offset,
                    block_len,
                    row_count: b_rows,
                    min_key: min_buf.clone(),
                    max_key: max_buf.clone(),
                });
            }
            std::mem::swap(&mut prev_max, &mut max_buf);
        }
        if stream.remaining() != 0 {
            return Err(corrupt(
                &path,
                format!(
                    "sparse block index has {} trailing bytes",
                    stream.remaining()
                ),
            ));
        }
        debug_assert_eq!(stream.crc(), expected_idx_crc);
        drop(stream);
        drop((min_buf, max_buf, prev_max));
        if let Some(ref mut sc) = scratch_res {
            sc.release_all();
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
        let run_index = if paged {
            RunIndex::Paged {
                locs,
                anchors: sampler.finish(),
            }
        } else {
            RunIndex::FullFences(index)
        };

        // 5. Optional Blocked Bloom Filter (admitting before reading/allocating).
        let bloom = if has_bloom {
            let bloom_len = usize::try_from(footer_start - bloom_offset)
                .map_err(|_| corrupt(&path, "bloom section length overflow"))?;
            if let Some(ref mut sc) = scratch_res {
                sc.resize(bloom_len)?;
            }
            if let Some(ref mut mr) = meta_res {
                mr.try_grow(bloom_len)?;
            }
            let bloom_raw = read_exact_at(&*lease()?, &path, bloom_offset, bloom_len)?;
            let decoded = BlockedBloomFilter::decode(&bloom_raw, &path)?;
            drop(bloom_raw);
            if let Some(ref mut sc) = scratch_res {
                sc.release_all();
            }
            Some(decoded)
        } else {
            None
        };
        drop(scratch_res);

        // Shrink `meta_res` to exact live retained metadata footprint.
        if let Some(ref mut mr) = meta_res {
            let index_live = match &run_index {
                RunIndex::FullFences(index) => index
                    .capacity()
                    .saturating_mul(size_of::<BlockIndexEntry>())
                    .saturating_add(index.iter().fold(0usize, |acc, e| {
                        acc.saturating_add(e.min_key.capacity())
                            .saturating_add(e.max_key.capacity())
                    })),
                RunIndex::Paged { locs, anchors } => paged_index_bytes(locs.capacity(), anchors),
                RunIndex::CompactSampled { .. } => 0,
            };
            let bloom_live = bloom.as_ref().map_or(0, |b| b.data.capacity());
            let live = index_live
                .saturating_add(bloom_live)
                .saturating_add(size_of::<RunFileReader>());
            mr.resize(live)?;
        }

        guard.armed = false;
        drop(guard);
        Ok(Arc::new(Self {
            _spill_file: spill_file,
            run_uid,
            fd_pool,
            path,
            identity,
            schema,
            sort_dirs,
            bloom_extractor,
            flags,
            row_count,
            file_bytes,
            total_abs_weight: run_stats.total_abs_weight,
            max_key_abs_weight: run_stats.max_key_abs_weight,
            has_split_pieces: run_stats.has_split_pieces,
            index: run_index,
            bloom,
            distinct_prefixes: run_stats.distinct_prefixes,
            merge_row_bounds: None,
            blocks_decoded: AtomicU64::new(0),
            _reservation: meta_res,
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
    pub fn bloom_extractor(&self) -> &BloomKeyExtractor {
        &self.bloom_extractor
    }

    /// Number of 64-byte blocks in this run's Bloom filter, or `None` when the run has no filter
    /// (Bloom disabled, or not admitted under memory pressure; readers then rely on fences only).
    pub fn bloom_block_count(&self) -> Option<u32> {
        self.bloom.as_ref().map(|b| b.num_blocks)
    }

    /// Persisted count of distinct Bloom keys (prefixes under [`Self::bloom_extractor`]) in this
    /// sorted run, or `None` for unsorted runs.
    pub fn distinct_prefix_count(&self) -> Option<u64> {
        self.distinct_prefixes
    }

    /// True if this reader currently holds a live descriptor entry in its [`RunFdPool`].
    #[inline]
    pub fn has_retained_fd(&self) -> bool {
        self.fd_pool.contains(self.run_uid)
    }

    /// Number of blocks decoded through this reader instance.
    #[inline]
    pub fn blocks_decoded(&self) -> u64 {
        self.blocks_decoded.load(Ordering::Relaxed)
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
    pub fn block_row_count(&self, block_idx: usize) -> Result<Option<u32>> {
        Ok(self.index.loc(block_idx)?.map(|loc| loc.row_count))
    }

    #[inline]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Persisted sum of `|weight|` across all rows in this run (saturating `u128`).
    #[inline]
    pub fn total_abs_weight(&self) -> u128 {
        self.total_abs_weight
    }

    /// Persisted upper bound on the absolute combined weight of any single key in this run.
    #[inline]
    pub fn key_weight_bound(&self) -> u128 {
        self.max_key_abs_weight
    }

    /// True if any key in this sorted run was written across multiple adjacent rows (split pieces).
    #[inline]
    pub fn has_split_pieces(&self) -> bool {
        self.has_split_pieces
    }

    #[inline]
    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    /// Bytes reserved in `MemoryManager` for this reader's in-memory index and Bloom metadata.
    #[inline]
    pub(crate) fn reserved_metadata_bytes(&self) -> usize {
        self._reservation
            .as_ref()
            .map_or(0, MemoryReservation::reserved)
    }

    /// Location of block `block_idx`: `(file_offset, block_len, row_count)`.
    #[inline]
    pub fn block_location(&self, block_idx: usize) -> Result<Option<(u64, u32, u32)>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| (loc.file_offset, loc.block_len, loc.row_count)))
    }

    /// Whether the block index is paged (exact fences read from the sealed index on demand).
    #[inline]
    pub fn has_paged_index(&self) -> bool {
        matches!(self.index, RunIndex::Paged { .. })
    }

    /// Number of fence anchors kept resident for a compact or paged index.
    #[inline]
    pub fn resident_anchor_count(&self) -> usize {
        self.index.anchors().len()
    }

    /// Read block `block_idx`'s exact index entry. Resident indexes answer from memory; paged
    /// ones read the sealed index; compact indexes without retained fences return `None`.
    pub fn block_index_entry(&self, block_idx: usize) -> Result<Option<BlockIndexEntry>> {
        match &self.index {
            RunIndex::FullFences(v) => Ok(v.get(block_idx).cloned()),
            RunIndex::CompactSampled { .. } => Ok(None),
            RunIndex::Paged { locs, .. } => {
                let Some(paged) = locs.get(block_idx)? else {
                    return Ok(None);
                };
                let file = self
                    .fd_pool
                    .get_or_open(self.run_uid, &self.path, self.identity)?;
                let (min_at, min_len) =
                    run_index::fence_span(&file, &self.path, paged.entry_offset, Fence::Min)?;
                let (max_at, max_len) =
                    run_index::fence_span(&file, &self.path, paged.entry_offset, Fence::Max)?;
                Ok(Some(BlockIndexEntry {
                    file_offset: paged.loc.file_offset,
                    block_len: paged.loc.block_len,
                    row_count: paged.loc.row_count,
                    min_key: read_exact_at(&file, &self.path, min_at, min_len)?,
                    max_key: read_exact_at(&file, &self.path, max_at, max_len)?,
                }))
            }
        }
    }

    /// Compare block `block_idx`'s exact fence with `key` from the sealed index.
    fn paged_fence_cmp(
        &self,
        locs: &Locations,
        block_idx: usize,
        fence: Fence,
        key: &[u8],
    ) -> Result<std::cmp::Ordering> {
        // Release the location lease before acquiring the run, even for
        // a single-descriptor pool.
        let entry = locs
            .get(block_idx)?
            .ok_or_else(|| corrupt(&self.path, "missing location"))?;
        let file = self
            .fd_pool
            .get_or_open(self.run_uid, &self.path, self.identity)?;
        compare_fence(&file, &self.path, entry.entry_offset, fence, key)
    }

    /// True when block `block_idx` is provably wholly `>= hi`. Paged indexes consult the exact
    /// fence on disk; a read failure only loses the proof.
    #[inline]
    pub(crate) fn block_min_key_ge(&self, block_idx: usize, hi: &[u8]) -> bool {
        if self.index.block_min_key_ge(block_idx, hi) {
            return true;
        }
        match &self.index {
            RunIndex::Paged { locs, .. } if block_idx < locs.len() => self
                .paged_fence_cmp(locs, block_idx, Fence::Min, hi)
                .is_ok_and(|ord| ord != std::cmp::Ordering::Less),
            _ => false,
        }
    }

    /// True when block `block_idx` is provably wholly `> key`.
    #[inline]
    pub(crate) fn block_min_key_gt(&self, block_idx: usize, key: &[u8]) -> bool {
        if self.index.block_min_key_gt(block_idx, key) {
            return true;
        }
        match &self.index {
            RunIndex::Paged { locs, .. } if block_idx < locs.len() => self
                .paged_fence_cmp(locs, block_idx, Fence::Min, key)
                .is_ok_and(|ord| ord == std::cmp::Ordering::Greater),
            _ => false,
        }
    }

    #[inline]
    pub fn min_key(&self) -> Option<&[u8]> {
        self.index.min_key()
    }

    #[inline]
    pub fn max_key(&self) -> Option<&[u8]> {
        self.index.max_key()
    }

    /// Largest encoded block length in bytes.
    pub fn max_block_bytes(&self) -> usize {
        self.index.max_loc_metric(|loc| loc.block_len as usize)
    }

    pub(crate) fn max_decoded_block_bytes(&self) -> usize {
        self.index
            .max_loc_metric(|loc| self.decoded_block_bound(loc))
    }

    /// Writers supply exact in-process row bounds. Reopened runs use the physical block bound.
    pub(crate) fn merge_row_bounds(&self) -> (usize, usize) {
        self.merge_row_bounds.unwrap_or_else(|| {
            let block_bytes = self.max_block_bytes();
            (
                spill_gather_row_base_bytes(self.schema.fields().len()).saturating_add(block_bytes),
                block_bytes,
            )
        })
    }

    fn decoded_block_bound(&self, loc: BlockLocation) -> usize {
        // Fixed-width values, encoded keys, and exact-size view data total at most the encoded
        // length. Each view also builds 16 bytes per row and a validity bitmap. Arrow rounds
        // bitmap allocations, and each column has array and shared-buffer metadata.
        let rows = loc.row_count as usize;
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
        (loc.block_len as usize)
            .saturating_add(views)
            .saturating_add(metadata)
            .saturating_add(zero_col_estimate)
    }

    pub(crate) fn max_block_read_bytes(&self) -> usize {
        self.index.max_loc_metric(|loc| self.block_read_bound(loc))
    }

    pub(crate) fn max_retained_block_read_bytes(&self) -> usize {
        self.index
            .max_loc_metric(|loc| self.retained_block_headroom_loc(loc, 0))
    }

    pub(crate) fn retained_block_read_bytes(&self, block_idx: usize) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.retained_block_headroom_loc(loc, 0)))
    }

    pub(crate) fn retained_block_headroom_at(
        &self,
        block_idx: usize,
        after_read: usize,
    ) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.retained_block_headroom_loc(loc, after_read)))
    }

    fn retained_block_headroom_loc(&self, loc: BlockLocation, after_read: usize) -> usize {
        // OLAP retained reads attach `MemoryReservation` directly onto `ExecBatch` with zero
        // Arrow buffer-wrapper overhead (F-018). The serialized buffer is released before
        // downstream gather/write scratch runs, so peak is `decoded + max(serialized, after_read)`.
        self.decoded_block_bound(loc)
            .saturating_add((loc.block_len as usize).max(after_read))
    }

    pub(crate) fn block_gather_row_bound_at(&self, block_idx: usize) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.block_gather_row_bound_loc(loc)))
    }

    fn block_gather_row_bound_loc(&self, loc: BlockLocation) -> usize {
        let payload = if self.schema.fields().iter().any(|field| {
            matches!(
                field.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        }) {
            // A row's byte-view payload is at most the encoded size of the whole block.
            loc.block_len as usize
        } else {
            0
        };
        spill_gather_row_base_bytes(self.schema.fields().len()).saturating_add(payload)
    }

    fn block_read_bound(&self, loc: BlockLocation) -> usize {
        self.decoded_block_bound(loc)
            .saturating_add(loc.block_len as usize)
    }

    pub(crate) fn read_block_reserved(
        &self,
        block_idx: usize,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let loc = self.block_loc(block_idx)?;
        reservation.try_grow(self.block_read_bound(loc))?;
        self.read_admitted_block(block_idx, loc, reservation)
    }

    pub(crate) fn read_merge_head(
        &self,
        block_idx: usize,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let loc = self.block_loc(block_idx)?;
        reservation.try_grow_protected(self.block_read_bound(loc))?;
        self.read_admitted_block(block_idx, loc, reservation)
    }

    fn read_admitted_block(
        &self,
        block_idx: usize,
        loc: BlockLocation,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let (batch, keys) = self.read_block_loc(block_idx, loc)?;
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
        Ok(batch.attach_reservation(reservation))
    }

    /// Read and CRC-verify block `block_idx` via lock-free positional `pread`.
    pub fn read_block(&self, block_idx: usize) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let loc = self.block_loc(block_idx)?;
        self.read_block_loc(block_idx, loc)
    }

    fn read_block_loc(
        &self,
        block_idx: usize,
        loc: BlockLocation,
    ) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let file = self
            .fd_pool
            .get_or_open(self.run_uid, &self.path, self.identity)?;
        let raw = read_exact_at(&file, &self.path, loc.file_offset, loc.block_len as usize)?;
        self.blocks_decoded.fetch_add(1, Ordering::Relaxed);
        self.fd_pool.record_block_decoded();
        // The index was validated on open. Reject a disagreeing row count before the decoder
        // allocates buffers sized using the block header.
        if raw[4..8] != loc.row_count.to_le_bytes() {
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
        if batch.num_rows() != loc.row_count as usize {
            return Err(corrupt(
                &self.path,
                format!(
                    "block {block_idx} row_count {} != index {}",
                    batch.num_rows(),
                    loc.row_count
                ),
            ));
        }
        self.index
            .validate_block_keys(block_idx, keys.as_ref(), self.is_sorted(), &self.path)?;
        if self.has_weights() != batch.weights.is_some() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} weights presence disagrees with run header"),
            ));
        }
        Ok((batch, keys))
    }

    fn block_loc(&self, block_idx: usize) -> Result<BlockLocation> {
        self.index.loc(block_idx)?.ok_or_else(|| {
            corrupt(
                &self.path,
                format!(
                    "block_idx {block_idx} out of range (block_count={})",
                    self.index.len()
                ),
            )
        })
    }

    /// Fast O(1) exact full-key absence check using global fence keys and optional
    /// `BlockedBloomFilter` (deriving the indexed prefix when the run uses a prefix filter).
    pub fn may_contain_key(&self, encoded_key: &[u8]) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        // Compact and paged indexes may not retain the global fences; skip that test then.
        if self.min_key().is_some_and(|min_k| encoded_key < min_k)
            || self.max_key().is_some_and(|max_k| encoded_key > max_k)
        {
            return false;
        }
        match &self.bloom {
            Some(b) => match self.bloom_extractor.extract_prefix(encoded_key) {
                Ok(prefix) => b.may_contain(prefix),
                Err(_) => true,
            },
            None => true,
        }
    }

    /// Fast O(1) prefix-absence check using global fence keys and optional prefix
    /// `BlockedBloomFilter` (consulting Bloom only when `prefix` matches the indexed prefix layout).
    pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        if self.max_key().is_some_and(|max_k| max_k < prefix) {
            return false;
        }
        if let Some(succ) = prefix_successor(prefix)
            && self.min_key().is_some_and(|min_k| min_k >= succ.as_slice())
        {
            return false;
        }
        let Some(bloom) = &self.bloom else {
            return true;
        };
        match &self.bloom_extractor {
            BloomKeyExtractor::FullKey => true,
            BloomKeyExtractor::SortPrefix(_) | BloomKeyExtractor::JoinPrefix(_) => {
                match self.bloom_extractor.extract_prefix(prefix) {
                    Ok(extracted) if extracted.len() == prefix.len() => {
                        bloom.may_contain(extracted)
                    }
                    _ => true,
                }
            }
        }
    }

    /// Find the first block whose `max_key >= encoded_key`, including duplicates that span
    /// blocks. Paged indexes narrow the search with anchors, then binary search the exact fences
    /// in the sealed index; I/O and corruption errors are returned, distinct from `Ok(None)`.
    pub fn seek_block(&self, encoded_key: &[u8]) -> Result<Option<usize>> {
        if !self.is_sorted() || self.index.is_empty() {
            return Ok(None);
        }
        let RunIndex::Paged { locs, .. } = &self.index else {
            return Ok(self.index.seek_block(encoded_key));
        };
        let (mut lo, mut hi) = self.index.anchor_seek_range(encoded_key);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.paged_fence_cmp(locs, mid, Fence::Max, encoded_key)? == std::cmp::Ordering::Less
            {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok((lo < locs.len()).then_some(lo))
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
    // 4B col_count + 4B sort_count + 1B FullKey bloom policy tag + 41B run-stats trailer = 50B base.
    schema
        .fields()
        .iter()
        .fold(9usize + RUN_STATS_TRAILER_LEN, |len, field| {
            len.saturating_add(6).saturating_add(field.name().len())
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
    fn one_pass_row_sizing_matches_the_per_row_scans() {
        let mut strings = StringViewBuilder::new();
        let mut bytes = BinaryViewBuilder::new();
        for row in 0..37usize {
            if row % 5 == 3 {
                strings.append_null();
            } else {
                strings.append_value("s".repeat(row * 7 % 50));
            }
            bytes.append_value(vec![0u8; (row * 13) % 41]);
        }
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("i", ArrowDataType::Int64, false),
            arrow_schema::Field::new("s", ArrowDataType::Utf8View, true),
            arrow_schema::Field::new("b", ArrowDataType::BinaryView, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int64Array::from_iter_values(0..37)),
                Arc::new(strings.finish()),
                Arc::new(bytes.finish()),
            ],
        )
        .unwrap();
        let rows = 0..batch.num_rows();
        assert_eq!(
            spill_gather_max_row_bytes(&batch),
            rows.clone()
                .map(|row| spill_gather_row_bytes(&batch, row))
                .max()
                .unwrap()
        );
        for weights in [false, true] {
            let exec = if weights {
                ExecBatch::with_weights(batch.clone(), Int64Array::from(vec![1i64; 37])).unwrap()
            } else {
                ExecBatch::new(batch.clone())
            };
            assert_eq!(
                spool_max_row_bytes(&exec),
                rows.clone()
                    .map(|row| spool_block_row_bytes(&exec, row))
                    .max()
                    .unwrap()
            );
        }
        let expected = rows
            .map(|row| {
                [1usize, 2, 1]
                    .iter()
                    .map(|&i| view_row_payload_bytes(batch.column(i), row))
                    .sum::<usize>()
            })
            .max()
            .unwrap();
        assert_eq!(
            max_view_row_payload_bytes(&batch, Some(&[1, 2, 1])),
            expected
        );
        assert_eq!(max_view_row_payload_bytes(&batch, Some(&[0])), 0);
        assert_eq!(spill_gather_max_row_bytes(&batch.slice(0, 0)), 0);
    }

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
        assert_eq!(spill.fd_pool().open_count(), 1);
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
        let run = writer.finish(Some(&stats)).unwrap();
        assert_eq!(run.block_count(), 8);
        assert_eq!(run.row_count(), 8 * batch.num_rows() as u64);
        let reopened = RunFileReader::open_path(run.path().to_path_buf()).unwrap();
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
        RunIndex::FullFences(vec![entry.clone()])
            .validate_block_keys(0, Some(&keys), true, path)
            .unwrap();
        for (block_keys, index_entry, sorted) in [
            (None, &entry, true),
            (Some(&keys), &entry, false),
            (Some(&reversed), &entry, true),
            (Some(&keys), &wrong_fence, true),
        ] {
            assert!(matches!(
                RunIndex::FullFences(vec![index_entry.clone()])
                    .validate_block_keys(0, block_keys, sorted, path),
                Err(Error::SpillCorrupt { .. })
            ));
        }
        // CompactSampled also validates exact anchors and inter-block order between anchors.
        let compact = RunIndex::CompactSampled {
            locs: vec![
                BlockLocation {
                    file_offset: 100,
                    block_len: 32,
                    row_count: 2,
                };
                3
            ],
            anchors: vec![
                (0, b"a".to_vec(), b"b".to_vec()),
                (2, b"d".to_vec(), b"e".to_vec()),
            ],
        };
        let mid_ok = EncodedKeys::from_row_keys(&[b"b".to_vec(), b"d".to_vec()]).unwrap();
        compact
            .validate_block_keys(1, Some(&mid_ok), true, path)
            .unwrap();
        let mid_below_prev = EncodedKeys::from_row_keys(&[b"a".to_vec(), b"c".to_vec()]).unwrap();
        assert!(matches!(
            compact.validate_block_keys(1, Some(&mid_below_prev), true, path),
            Err(Error::SpillCorrupt { .. })
        ));
        let mid_above_next = EncodedKeys::from_row_keys(&[b"c".to_vec(), b"e".to_vec()]).unwrap();
        assert!(matches!(
            compact.validate_block_keys(1, Some(&mid_above_next), true, path),
            Err(Error::SpillCorrupt { .. })
        ));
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
        assert_eq!(reader.seek_block(keys.key_at(0)).unwrap(), Some(0));
        assert_eq!(reader.seek_block(keys.key_at(1)).unwrap(), Some(0));
        assert_eq!(reader.seek_block(keys.key_at(2)).unwrap(), Some(1));
        assert!(!reader.may_contain_key(&[0xFF; 16]));
        assert_eq!(reader.seek_block(&[0xFF; 16]).unwrap(), None);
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
        assert_eq!(reader.seek_block(b"key").unwrap(), None);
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
        file.seek(std::io::SeekFrom::Start(1)).unwrap();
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
        let entry = reader.block_index_entry(0).unwrap().unwrap();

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
            bloom_extractor: BloomKeyExtractor::FullKey,
        };
        let mut w =
            RunFileWriter::create_spill(&mgr, 1, Arc::clone(&schema), opts, &stats).unwrap();
        w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
        let sealed = w.finish(Some(&stats)).unwrap();
        let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
        reader.read_block(0).unwrap();
        let orig_bytes = std::fs::read(reader.path()).unwrap();
        let entry = reader.block_index_entry(0).unwrap().unwrap();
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

    #[test]
    fn format_v1_rejects_legacy_layout_missing_flag_reserved_bytes_and_descriptor_corruption() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let (schema, eb, keys) = sample_all_types_batch();
        let mut opts = RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            true,
        );
        opts.enable_bloom = true;
        opts.expected_rows = 3;
        let mut w =
            RunFileWriter::create_spill(&mgr, 1, Arc::clone(&schema), opts, &stats).unwrap();
        w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
        let sealed = w.finish(Some(&stats)).unwrap();
        let orig = std::fs::read(sealed.path()).unwrap();

        let write_and_open = |bytes: &[u8]| {
            let (h, f) = mgr.create_spill_file(1, &stats).unwrap();
            drop(f);
            std::fs::write(h.path(), bytes).unwrap();
            RunFileReader::open_path(h.path().to_path_buf())
        };

        // 1. Pre-Phase 5 layout: flags without RUN_FLAG_HAS_DESCRIPTOR_CRC, [52..60] zeroed,
        //    recomputed valid header CRC. Must fail deterministically.
        let mut legacy = orig.clone();
        let old_flags =
            u32::from_le_bytes(legacy[8..12].try_into().unwrap()) & !RUN_FLAG_HAS_DESCRIPTOR_CRC;
        legacy[8..12].copy_from_slice(&old_flags.to_le_bytes());
        legacy[52..60].fill(0);
        let legacy_crc = crc32c(&legacy[4..60]);
        legacy[60..64].copy_from_slice(&legacy_crc.to_le_bytes());
        assert!(matches!(
            write_and_open(&legacy),
            Err(Error::SpillCorrupt { reason, .. }) if reason.contains("RUN_FLAG_HAS_DESCRIPTOR_CRC")
        ));

        // 2. Non-zero reserved byte at [56..60] with recomputed header CRC.
        let mut bad_reserved = orig.clone();
        bad_reserved[56] = 1;
        let bad_res_crc = crc32c(&bad_reserved[4..60]);
        bad_reserved[60..64].copy_from_slice(&bad_res_crc.to_le_bytes());
        assert!(matches!(
            write_and_open(&bad_reserved),
            Err(Error::SpillCorrupt { reason, .. }) if reason.contains("non-zero reserved bytes")
        ));

        // 3. Structure-preserving descriptor corruption: flip nullable flag of column 0 (still a
        //    valid 0/1 byte!) without updating header schema_crc32c.
        let mut desc_corrupt = orig.clone();
        // Descriptor starts at byte 64: [0..4] col_count, [4] dt_tag, [5] nullable_byte.
        desc_corrupt[64 + 5] ^= 1;
        assert!(matches!(
            write_and_open(&desc_corrupt),
            Err(Error::SpillCorrupt { reason, .. }) if reason.contains("schema descriptor CRC32C mismatch")
        ));
    }

    #[test]
    fn prefix_bloom_policies_roundtrip_across_reopen_and_handle_shorter_probes_and_null_sentinel() {
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(
            4 * 1024 * 1024,
            0.75,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("g1", ArrowDataType::Int64, true),
            Field::new("g2", ArrowDataType::Utf8View, true),
            Field::new("v", ArrowDataType::Int64, false),
        ]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(3), None])),
                Arc::new(StringViewArray::from(vec![
                    Some("alpha\0x"),
                    Some("alpha\0x"),
                    Some("beta"),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, 2, 1, 1])).unwrap();

        // 1. SortPrefix (2 cols: Int64 ASC NULLS LAST, VarChar DESC NULLS FIRST) + row tiebreaker.
        let dir0 = SortKeyDir {
            asc: true,
            nulls_first: false,
        };
        let dir1 = SortKeyDir {
            asc: false,
            nulls_first: true,
        };
        let mut prefix_keys = vec![Vec::new(); 4];
        encode_sort_key_column(
            eb.batch.column(0).as_ref(),
            dir0.asc,
            dir0.nulls_first,
            &mut prefix_keys,
        )
        .unwrap();
        encode_sort_key_column(
            eb.batch.column(1).as_ref(),
            dir1.asc,
            dir1.nulls_first,
            &mut prefix_keys,
        )
        .unwrap();
        let mut full_keys = prefix_keys.clone();
        encode_sort_key_column(eb.batch.column(2).as_ref(), true, false, &mut full_keys).unwrap();
        let packed = EncodedKeys::from_row_keys(&full_keys).unwrap();

        let policy =
            BloomKeyExtractor::SortPrefix(vec![(DataType::Int64, dir0), (DataType::VarChar, dir1)]);
        let mut opts = RunWriteOptions::sorted(vec![dir0, dir1], true);
        opts.enable_bloom = true;
        opts.expected_rows = 4;
        opts.bloom_extractor = policy.clone();

        let sid = mgr.alloc_spine_id();
        let mut writer = RunFileWriter::create_spine(
            &mgr,
            sid,
            1,
            Arc::clone(&schema),
            opts,
            mem.reserve("spine_test", None),
        )
        .unwrap();
        writer.append_block(&eb, Some(&packed), None).unwrap();
        let reader = writer.finish_with_sync(None, true).unwrap();
        let reopened = RunFileReader::open_path(reader.path().to_path_buf()).unwrap();
        assert_eq!(reopened.bloom_extractor(), &policy);

        // Exact 2-column prefixes and full keys present must return true.
        for row in 0..4 {
            assert!(reopened.may_contain_prefix(&prefix_keys[row]));
            assert!(reopened.may_contain_key(&full_keys[row]));
        }
        // Shorter 1-column prefix probe falls back to fences (returns true when inside fences).
        let mut shorter = vec![Vec::new(); 1];
        encode_sort_key_column(
            &Int64Array::from(vec![1i64]),
            dir0.asc,
            dir0.nulls_first,
            &mut shorter,
        )
        .unwrap();
        assert!(reopened.may_contain_prefix(&shorter[0]));

        // Non-existent 2-column prefix inside fences is rejected by Bloom with high probability
        // (test many keys to be deterministic).
        let mut rejected = 0usize;
        for probe in 100..200i64 {
            let mut pk = vec![Vec::new(); 1];
            encode_sort_key_column(
                &Int64Array::from(vec![probe]),
                dir0.asc,
                dir0.nulls_first,
                &mut pk,
            )
            .unwrap();
            encode_sort_key_column(
                &StringViewArray::from(vec!["missing"]),
                dir1.asc,
                dir1.nulls_first,
                &mut pk,
            )
            .unwrap();
            if !reopened.may_contain_prefix(&pk[0]) {
                rejected += 1;
            }
        }
        assert!(
            rejected > 90,
            "expected prefix Bloom to reject absent prefixes, rejected {rejected}/100"
        );

        // 2. JoinPrefix including reserved NULL sentinel 0xFF and malformed key rejection.
        let join_policy = BloomKeyExtractor::JoinPrefix(vec![DataType::Int64, DataType::VarChar]);
        let mut j_keys = vec![Vec::new(); 3];
        // Row 0: null_safe NULL + VarChar "a"
        j_keys[0].push(0x00);
        j_keys[0].push(0x20);
        crate::index::key::encode_value(&crate::types::Value::VarChar("a".into()), &mut j_keys[0]);
        let j0_prefix = j_keys[0].clone();
        j_keys[0].extend_from_slice(&[0x01, 0x02]); // tiebreaker
        // Row 1: numeric Int64(7) + VarChar "b"
        j_keys[1].push(0x10);
        j_keys[1].extend_from_slice(&7i64.to_be_bytes());
        j_keys[1].push(0x20);
        crate::index::key::encode_value(&crate::types::Value::VarChar("b".into()), &mut j_keys[1]);
        let j1_prefix = j_keys[1].clone();
        j_keys[1].extend_from_slice(&[0x03, 0x04]); // tiebreaker
        // Row 2: reserved NULL join sentinel 0xFF + tiebreaker
        j_keys[2].push(JOIN_NULL_SENTINEL);
        let j2_prefix = vec![JOIN_NULL_SENTINEL];
        j_keys[2].extend_from_slice(&[0x05, 0x06]); // tiebreaker

        let j_packed = EncodedKeys::from_row_keys(&j_keys).unwrap();
        let mut j_opts = RunWriteOptions::sorted(vec![], true);
        j_opts.enable_bloom = true;
        j_opts.expected_rows = 3;
        j_opts.bloom_extractor = join_policy.clone();

        let mut jw = RunFileWriter::create_spine(
            &mgr,
            mgr.alloc_spine_id(),
            1,
            Arc::clone(&schema),
            j_opts.clone(),
            mem.reserve("spine_join", None),
        )
        .unwrap();
        // Malformed key rejected before writing block.
        let bad_keys = EncodedKeys::from_row_keys(&[vec![0x99], vec![0x9A], vec![0x9B]]).unwrap();
        assert!(matches!(
            jw.append_block(&eb.slice(0, 3), Some(&bad_keys), None),
            Err(Error::InvalidSchema(_))
        ));
        jw.append_block(&eb.slice(0, 3), Some(&j_packed), None)
            .unwrap();
        let jr = jw.finish(None).unwrap();
        let jr_reopen = RunFileReader::open_path(jr.path().to_path_buf()).unwrap();
        assert_eq!(jr_reopen.bloom_extractor(), &join_policy);
        assert!(jr_reopen.may_contain_prefix(&j0_prefix));
        assert!(jr_reopen.may_contain_prefix(&j1_prefix));
        assert!(jr_reopen.may_contain_prefix(&j2_prefix));
        assert!(jr_reopen.may_contain_key(&j_keys[2]));

        // FullKey policy must NOT consult Bloom on shorter prefix probes.
        let mut fk_opts = RunWriteOptions::sorted(vec![dir0], true);
        fk_opts.enable_bloom = true;
        fk_opts.expected_rows = 4;
        fk_opts.bloom_extractor = BloomKeyExtractor::FullKey;
        let mut fkw = RunFileWriter::create_spine(
            &mgr,
            mgr.alloc_spine_id(),
            1,
            Arc::clone(&schema),
            fk_opts,
            mem.reserve("spine_fk", None),
        )
        .unwrap();
        fkw.append_block(&eb, Some(&packed), None).unwrap();
        let fkr = fkw.finish(None).unwrap();
        assert!(fkr.may_contain_prefix(&prefix_keys[0]));
        assert!(fkr.may_contain_key(&full_keys[0]));

        drop((reader, reopened, jr, jr_reopen, fkr));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mgr.active_file_count(), 0);
    }

    #[test]
    fn spine_fd_retention_respects_bounded_budget_and_falls_back_to_reopen() {
        let fd_pool = Arc::new(RunFdPool::new(2));
        let mgr = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&fd_pool)));
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(
            4 * 1024 * 1024,
            0.75,
        ));
        let (schema, eb, keys) = sample_all_types_batch();
        let mut readers = Vec::new();
        for run_id in 1..=4u64 {
            let mut w = RunFileWriter::create_spine(
                &mgr,
                1,
                run_id,
                Arc::clone(&schema),
                RunWriteOptions::sorted(vec![], true),
                mem.reserve("fd_test", None),
            )
            .unwrap();
            w.append_block(&eb, Some(&keys), None).unwrap();
            readers.push(w.finish(None).unwrap());
        }

        let retained = readers.iter().filter(|r| r.has_retained_fd()).count();
        assert_eq!(retained, 2, "LRU pool must retain exactly capacity=2 FDs");
        assert_eq!(fd_pool.open_count(), 2);
        // Every reader (cached or evicted + reopened via LRU pool) reads identically.
        for r in &readers {
            let (decoded, decoded_keys) = r.read_block(0).unwrap();
            assert_eq!(decoded_keys.as_ref(), Some(&keys));
            assert_decoded_batch(&decoded, &eb);
        }
        assert!(fd_pool.open_count() <= 2);
        drop(readers);
        assert_eq!(fd_pool.open_count(), 0);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(mgr.active_file_count(), 0);
    }

    #[test]
    fn bloom_admission_degrades_then_omits_filter_under_memory_pressure() {
        const CAP: usize = 64 * 1024;
        let mgr = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(CAP, 0.75));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let dir = SortKeyDir {
            asc: true,
            nulls_first: false,
        };
        let values: Vec<i64> = (0..1000).map(|i| i * 2).collect();
        let mut key_rows = vec![Vec::new(); values.len()];
        encode_sort_key_column(
            &Int64Array::from(values.clone()),
            dir.asc,
            dir.nulls_first,
            &mut key_rows,
        )
        .unwrap();
        let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
        let eb = ExecBatch::with_weights(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values.clone()))],
            )
            .unwrap(),
            Int64Array::from(vec![1i64; values.len()]),
        )
        .unwrap();

        // `leave` = bytes left available when the writer is created.
        let write = |leave: usize| {
            let mut held = mem.reserve("test_hold", None);
            held.try_grow(mem.available_bytes() - leave).unwrap();
            let mut opts = RunWriteOptions::sorted(vec![dir], true);
            opts.enable_bloom = true;
            // A full-size filter (~1.2 MiB) would never fit under the 64 KiB cap.
            opts.expected_rows = 1_000_000;
            let sid = mgr.alloc_spine_id();
            let mut writer = RunFileWriter::create_spine(
                &mgr,
                sid,
                1,
                Arc::clone(&schema),
                opts,
                mem.reserve("spine_test", None),
            )
            .unwrap();
            // Admission happens at creation; the held bytes are free again for block encoding.
            drop(held);
            writer.append_block(&eb, Some(&keys), None).unwrap();
            writer.finish_with_sync(None, false).unwrap()
        };

        // Capped by headroom: a smaller filter with a higher false-positive rate.
        let degraded = write(CAP);
        let blocks = degraded.bloom_block_count().unwrap();
        assert!(blocks >= 1 && (blocks as usize) * 64 <= CAP / 4);
        // No headroom for even one block: a fence-only run.
        let fence_only = write(128);
        assert_eq!(fence_only.bloom_block_count(), None);
        let reopened = RunFileReader::open_path(fence_only.path().to_path_buf()).unwrap();
        assert_eq!(reopened.bloom_block_count(), None);

        for reader in [&degraded, &fence_only, &reopened] {
            assert_eq!(reader.row_count(), values.len() as u64);
            // Pruning metadata never hides a present key.
            for key in &key_rows {
                assert!(reader.may_contain_key(key));
                assert!(reader.may_contain_prefix(key));
            }
        }
        assert_eq!(degraded.distinct_prefix_count(), Some(values.len() as u64));
        assert_eq!(
            fence_only.distinct_prefix_count(),
            Some(values.len() as u64)
        );
        drop((degraded, fence_only));
        assert_eq!(mem.used_bytes(), 0);
    }

    #[test]
    fn f017_run_fd_pool_bounds_128_sealed_and_reopened_runs() {
        use std::sync::atomic::AtomicBool;

        use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};

        let dir = std::env::temp_dir().join(format!(
            "fdb_f017_fd_pool_{}_{}",
            std::process::id(),
            next_run_uid()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let durable_dir = dir.join("durable");
        std::fs::create_dir_all(&durable_dir).unwrap();

        let pool = Arc::new(RunFdPool::new(16));
        let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(
            64 * 1024 * 1024,
            0.75,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let sort_dir = SortKeyDir::asc();

        let make_block = |base: i64| {
            let vals: Vec<i64> = (base..base + 4).collect();
            let arr = Int64Array::from(vals);
            let mut key_rows = vec![Vec::new(); 4];
            encode_sort_key_column(&arr, true, false, &mut key_rows).unwrap();
            let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
            let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).unwrap();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 4])).unwrap();
            (eb, keys)
        };

        let mut sealed_readers = Vec::with_capacity(64);
        let mut reopened_readers = Vec::with_capacity(64);

        // 64 sealed ephemeral runs + 64 durable reopened runs = 128 live readers under 16-FD cap.
        for i in 0..64usize {
            let mut opts = RunWriteOptions::sorted(vec![sort_dir], true);
            opts.enable_bloom = false;
            let sid = spill.alloc_spine_id();
            let mut w = RunFileWriter::create_spine(
                &spill,
                sid,
                1,
                Arc::clone(&schema),
                opts,
                mem.reserve("f017_sealed", None),
            )
            .unwrap();
            for b in 0..4i64 {
                let (eb, keys) = make_block((i as i64) * 100 + b * 4);
                w.append_block(&eb, Some(&keys), None).unwrap();
            }
            sealed_readers.push(w.finish_with_sync(None, false).unwrap());
            assert!(pool.stats().open_fds <= 16);
        }

        for i in 0..64usize {
            let mut opts = RunWriteOptions::sorted(vec![sort_dir], true);
            opts.enable_bloom = false;
            let path = durable_dir.join(format!("run_{i}.spine"));
            let mut w = RunFileWriter::create_directory_spine_in_pool(
                path.clone(),
                Arc::clone(&pool),
                Arc::clone(&schema),
                opts,
                mem.reserve("f017_dir", None),
            )
            .unwrap();
            for b in 0..4i64 {
                let (eb, keys) = make_block(10_000 + (i as i64) * 100 + b * 4);
                w.append_block(&eb, Some(&keys), None).unwrap();
            }
            let r = w.finish_with_sync(None, false).unwrap();
            drop(r);
            let reopened = RunFileReader::open_managed(path, &mem, &pool).unwrap();
            reopened_readers.push(reopened);
            assert!(pool.stats().open_fds <= 16);
        }

        // Touch all 128 readers: live OS FDs in pool must stay strictly `<= 16`.
        for r in sealed_readers.iter().chain(reopened_readers.iter()) {
            let (eb, _) = r.read_block(0).unwrap();
            assert_eq!(eb.num_rows(), 4);
            assert!(pool.stats().open_fds <= 16);
        }
        assert!(pool.stats().evictions >= 112);

        // Merge 8 active 4-block runs (32 total block reads, well within the 16-FD pool):
        // after at most 8 initial warmups, every subsequent block read must be an LRU cache hit
        // with zero per-block reopen churn!
        let active_runs: Vec<Arc<RunFileReader>> = sealed_readers
            .iter()
            .take(4)
            .chain(reopened_readers.iter().take(4))
            .cloned()
            .collect();
        let before = pool.stats();
        let sources: Vec<MergeRunSource> = active_runs
            .iter()
            .cloned()
            .map(MergeRunSource::OnDisk)
            .collect();
        let cancelled = AtomicBool::new(false);
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            mem.reserve("f017_merge", None),
        )
        .unwrap();
        let mut total_rows = 0usize;
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
            total_rows += eb.num_rows();
            assert!(pool.stats().open_fds <= 16);
        }
        drop(cursor);
        let after = pool.stats();
        assert_eq!(total_rows, 8 * 16);
        let hits = after.hits - before.hits;
        let reopens = after.reopens - before.reopens;
        assert!(
            hits >= 24,
            "expected >= 24 LRU FD cache hits across 32 block reads, got {hits} (reopens={reopens})"
        );
        assert!(
            reopens <= 8,
            "expected at most 8 initial warmups (zero per-block reopen churn), got {reopens}"
        );
        assert!(after.open_fds <= 16);

        drop(active_runs);
        drop(sealed_readers);
        drop(reopened_readers);
        assert_eq!(pool.stats().open_fds, 0);
        assert_eq!(mem.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn f019_compact_reader_decodes_identical_bounded_blocks_for_narrow_prefix() {
        use std::sync::atomic::AtomicBool;

        use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};

        let dir = std::env::temp_dir().join(format!(
            "fdb_f019_compact_{}_{}",
            std::process::id(),
            next_run_uid()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let pool = Arc::new(RunFdPool::new(16));
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(
            16 * 1024 * 1024,
            0.75,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Int64, false),
        ]));
        let dirs = vec![SortKeyDir::asc(), SortKeyDir::asc()];

        let write_run = |path: PathBuf, compact: bool| {
            let mut opts = RunWriteOptions::sorted(dirs.clone(), true);
            opts.enable_bloom = false;
            opts.bloom_extractor =
                BloomKeyExtractor::SortPrefix(vec![(DataType::Int64, SortKeyDir::asc())]);
            let mut w = RunFileWriter::create_directory_spine_in_pool(
                path,
                Arc::clone(&pool),
                Arc::clone(&schema),
                opts,
                mem.reserve("f019_write", None),
            )
            .unwrap();
            if compact {
                w.set_compact_in_memory_fences();
            }
            // 16 groups × 2 blocks per group = 32 blocks total.
            for g in 0..16i64 {
                for half in 0..2i64 {
                    let gs = Int64Array::from(vec![g; 8]);
                    let vs = Int64Array::from((0..8i64).map(|j| half * 8 + j).collect::<Vec<_>>());
                    let mut key_rows = vec![Vec::new(); 8];
                    encode_sort_key_column(&gs, true, false, &mut key_rows).unwrap();
                    encode_sort_key_column(&vs, true, false, &mut key_rows).unwrap();
                    let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
                    let rb =
                        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(gs), Arc::new(vs)])
                            .unwrap();
                    let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 8])).unwrap();
                    w.append_block(&eb, Some(&keys), None).unwrap();
                }
            }
            w.finish_with_sync(None, false).unwrap()
        };

        let regular = write_run(dir.join("regular.spine"), false);
        let compact = write_run(dir.join("compact.spine"), true);
        let reopened = RunFileReader::open_managed(dir.join("compact.spine"), &mem, &pool).unwrap();
        assert_eq!(regular.block_count(), 32);
        assert_eq!(compact.block_count(), 32);
        assert_eq!(reopened.block_count(), 32);

        let mut target_prefix = vec![Vec::new()];
        encode_sort_key_column(
            &Int64Array::from(vec![7i64]),
            true,
            false,
            &mut target_prefix,
        )
        .unwrap();
        let prefix = &target_prefix[0];

        let probe_reader = |reader: &Arc<RunFileReader>| -> (Vec<i64>, u64) {
            let before = reader.blocks_decoded();
            let cancelled = AtomicBool::new(false);
            let mut cursor = MergeCursor::new(
                Arc::clone(&schema),
                vec![MergeRunSource::OnDisk(Arc::clone(reader))],
                MergeMode::SpineConsolidate {
                    split_overflow_pieces: false,
                },
                64,
                mem.reserve("f019_probe", None),
            )
            .unwrap();
            cursor.seek_prefix(prefix).unwrap();
            let mut vals = Vec::new();
            while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
                let col = eb
                    .batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for r in 0..eb.num_rows() {
                    vals.push(col.value(r));
                }
            }
            (vals, reader.blocks_decoded() - before)
        };

        let (reg_vals, reg_blocks) = probe_reader(&regular);
        let (cmp_vals, cmp_blocks) = probe_reader(&compact);
        let (reo_vals, reo_blocks) = probe_reader(&reopened);

        let expected: Vec<i64> = (0..16).collect();
        assert_eq!(reg_vals, expected);
        assert_eq!(cmp_vals, expected);
        assert_eq!(reo_vals, expected);
        assert_eq!(reg_blocks, cmp_blocks);
        assert_eq!(reg_blocks, reo_blocks);
        assert!(
            cmp_blocks <= 3,
            "narrow prefix probe decoded {cmp_blocks} blocks out of 32 (expected <= 3)"
        );

        drop((regular, compact, reopened));
        assert_eq!(mem.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn f025_directory_spine_atomic_staging_cleanup_and_writer_poisoning() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_f025_staging_{}_{}",
            std::process::id(),
            next_run_uid()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let pool = Arc::new(RunFdPool::new(16));
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(128 * 1024, 0.75));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, false),
            Field::new("pad", ArrowDataType::Utf8View, false),
        ]));
        let make_block = |base: i64, pad_len: usize| {
            let pad = "X".repeat(pad_len);
            let ks = Int64Array::from((base..base + 4).collect::<Vec<_>>());
            let mut vb = StringViewBuilder::new();
            for _ in 0..4 {
                vb.append_value(&pad);
            }
            let mut key_rows = vec![Vec::new(); 4];
            encode_sort_key_column(&ks, true, false, &mut key_rows).unwrap();
            let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(ks), Arc::new(vb.finish())],
            )
            .unwrap();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 4])).unwrap();
            (eb, keys)
        };

        // 1. Mid-write admission error must remove `<path>.tmp` on Drop and leave zero `.spine` files.
        let path1 = dir.join("run_1.spine");
        let tmp1 = staging_tmp_path(&path1);
        {
            let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
            opts.enable_bloom = false;
            let mut w = RunFileWriter::create_directory_spine_in_pool(
                path1.clone(),
                Arc::clone(&pool),
                Arc::clone(&schema),
                opts,
                mem.reserve("f025_adm", None),
            )
            .unwrap();
            let (eb1, k1) = make_block(0, 64);
            w.append_block(&eb1, Some(&k1), None).unwrap();
            assert!(tmp1.exists());
            assert!(!path1.exists());

            // Exhaust nearly all memory so the next append hits `MemoryLimitExceeded`.
            let mut hold = mem.reserve("f025_hold", None);
            hold.try_grow(mem.available_bytes().saturating_sub(64))
                .unwrap();
            let (eb2, k2) = make_block(10, 4096);
            assert!(matches!(
                w.append_block(&eb2, Some(&k2), None),
                Err(Error::MemoryLimitExceeded { .. })
            ));
            drop(hold);
        }
        let entries_after_adm: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(
            entries_after_adm.is_empty(),
            "expected zero leftover .tmp/.spine files after admission error, found {entries_after_adm:?}"
        );

        // 2. Mid-write I/O error poisons writer so further appends and `finish` fail closed and
        //    no partial `.spine` or `.tmp` remains.
        let path2 = dir.join("run_2.spine");
        let tmp2 = staging_tmp_path(&path2);
        {
            let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
            opts.enable_bloom = false;
            let mut w = RunFileWriter::create_directory_spine_in_pool(
                path2.clone(),
                Arc::clone(&pool),
                Arc::clone(&schema),
                opts,
                mem.reserve("f025_io", None),
            )
            .unwrap();
            let (eb1, k1) = make_block(0, 64);
            w.append_block(&eb1, Some(&k1), None).unwrap();
            assert!(tmp2.exists());

            // Inject I/O error by removing the staging file before the next managed reopen/write.
            std::fs::remove_file(&tmp2).unwrap();
            let (eb2, k2) = make_block(10, 64);
            assert!(matches!(
                w.append_block(&eb2, Some(&k2), None),
                Err(Error::Io(_))
            ));
            // Recreate a decoy file at `tmp2` — writer MUST remain poisoned and fail closed!
            std::fs::write(&tmp2, b"decoy").unwrap();
            let (eb3, k3) = make_block(20, 64);
            assert!(w.append_block(&eb3, Some(&k3), None).is_err());
            assert!(w.finish_with_sync(None, false).is_err());
        }
        let entries_after_io: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(
            entries_after_io.is_empty(),
            "expected zero leftover .tmp/.spine files after poisoned I/O error, found {entries_after_io:?}"
        );

        // 3. Successful seal atomically renames `.tmp` -> `.spine` and disarms cleanup.
        let path3 = dir.join("run_3.spine");
        let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
        opts.enable_bloom = false;
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path3.clone(),
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("f025_ok", None),
        )
        .unwrap();
        let (eb, k) = make_block(0, 64);
        w.append_block(&eb, Some(&k), None).unwrap();
        let reader = w.finish_with_sync(None, true).unwrap();
        assert!(path3.exists());
        assert!(!staging_tmp_path(&path3).exists());
        assert_eq!(reader.row_count(), 4);
        drop(reader);
        assert_eq!(mem.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopened_spine_restores_key_weight_bound_and_open_managed_charges_memory() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_reopen_meta_{}_{}",
            std::process::id(),
            next_run_uid()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let pool = Arc::new(RunFdPool::new(16));
        let mem = Arc::new(crate::exec::spill::MemoryManager::new(
            4 * 1024 * 1024,
            0.75,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let path = dir.join("run_1.spine");
        let ks = Int64Array::from(vec![10i64, 20, 30]);
        let mut key_rows = vec![Vec::new(); 3];
        encode_sort_key_column(&ks, true, false, &mut key_rows).unwrap();
        let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ks)]).unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![10i64, 42, -7])).unwrap();

        let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
        opts.enable_bloom = true;
        opts.expected_rows = 3;
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path.clone(),
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("reopen_write", None),
        )
        .unwrap();
        w.append_block(&eb, Some(&keys), None).unwrap();
        let sealed = w.finish_with_sync(None, false).unwrap();
        assert_eq!(sealed.key_weight_bound(), 42);
        assert_eq!(sealed.total_abs_weight(), 59);
        assert!(!sealed.has_split_pieces());
        drop(sealed);
        assert_eq!(mem.used_bytes(), 0);

        let reopened = RunFileReader::open_managed(path, &mem, &pool).unwrap();
        assert_eq!(reopened.key_weight_bound(), 42);
        assert!(reopened.key_weight_bound() < u128::MAX);
        assert_eq!(reopened.total_abs_weight(), 59);
        assert!(!reopened.has_split_pieces());
        assert_eq!(reopened.distinct_prefix_count(), Some(3));
        assert!(
            mem.used_bytes() > 0,
            "open_managed must admit retained index/bloom metadata into MemoryManager"
        );
        drop(reopened);
        assert_eq!(mem.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod paged_index_tests {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::MemoryManager;

    const MIB: usize = 1024 * 1024;

    /// Key `i` with `width` bytes: eight ASCII digits, then zero bytes (embedded zeros), then a
    /// trailing marker so equal-prefix keys still compare by their digits.
    fn key(i: usize, width: usize) -> Vec<u8> {
        let mut k = format!("{i:08}").into_bytes();
        if width > 9 {
            k.resize(width - 1, 0);
            k.push(b'x');
        }
        k
    }

    fn keyed_block(schema: &SchemaRef, keys: &[Vec<u8>]) -> (ExecBatch, EncodedKeys) {
        let n = keys.len();
        let rb = RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(Int64Array::from_iter_values(0..n as i64))],
        )
        .unwrap();
        let batch = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; n])).unwrap();
        let mut encoded = EncodedKeys::with_capacity(n, keys.iter().map(Vec::len).sum());
        for k in keys {
            encoded.push_key(k).unwrap();
        }
        (batch, encoded)
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            false,
        )]))
    }

    fn index_spool_files(mgr: &SpillManager) -> usize {
        std::fs::read_dir(mgr.dir()).map_or(0, |dir| {
            dir.filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().starts_with("x_"))
                .count()
        })
    }

    /// Blocks `b` hold keys `[K(b), K(b + 1)]`, so every interior fence is duplicated across
    /// adjacent blocks. The first `narrow` blocks use 8-byte keys and the rest `width`-byte keys,
    /// forcing the in-memory to paged transition on a later block.
    fn fences(blocks: usize, narrow: usize, width: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..blocks)
            .map(|b| {
                let w = if b < narrow { 8 } else { width };
                let w_next = if b + 1 < narrow { 8 } else { width };
                (key(b, w), key(b + 1, w_next))
            })
            .collect()
    }

    fn expected_seek(fences: &[(Vec<u8>, Vec<u8>)], target: &[u8]) -> Option<usize> {
        fences.iter().position(|(_, max)| max.as_slice() >= target)
    }

    #[test]
    fn one_fd_pages_sorted_locations_without_anchors_and_reuses_writer() {
        let pool = Arc::new(RunFdPool::new(1));
        let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        writer.anchor_budget = 0;
        let reference = fences(1024, 110, 128);
        for (i, (min, max)) in reference.iter().enumerate() {
            let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
            if i == 99 {
                assert_eq!(pool.stats().reopens, 0);
                assert!(pool.stats().hits >= 100);
            }
        }
        assert!(writer.paged.as_ref().unwrap().locs.on_disk());
        let reader = writer.finish(Some(&stats)).unwrap();
        assert_eq!(index_spool_files(&spill), 1);
        let reopened =
            RunFileReader::open_managed(reader.path().to_path_buf(), &memory, &pool).unwrap();
        for (min, max) in reference.iter().rev() {
            for target in [min, max] {
                let expected = expected_seek(&reference, target);
                assert_eq!(reader.seek_block(target).unwrap(), expected);
                assert_eq!(reopened.seek_block(target).unwrap(), expected);
            }
        }
        assert!(pool.stats().evictions > 1024);
        drop(reopened);
        // Evict the location lease with a data read and remove its file.
        // An out-of-range block stays absent, a missing page must fail.
        reader.read_block(0).unwrap();
        let loc = std::fs::read_dir(spill.dir())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "idx"))
            .unwrap();
        std::fs::remove_file(loc).unwrap();
        assert!(reader.block_location(1024).unwrap().is_none());
        assert!(reader.block_location(1023).is_err());
        drop(reader);
        assert_eq!(pool.open_count(), 0);
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn wide_sorted_run_pages_its_index_bounds_metadata_and_seeks_exactly() {
        for enable_bloom in [false, true] {
            let spill = Arc::new(SpillManager::ephemeral());
            let memory = Arc::new(MemoryManager::new(MIB, 0.75));
            let stats = AtomicExecutionStats::default();
            let schema = schema();
            let mut options = RunWriteOptions::sorted(vec![], true);
            options.enable_bloom = enable_bloom;
            options.expected_rows = 400;
            let width = 2 * 1024;
            let blocks = 200;
            let fences = fences(blocks, 10, width);
            let mut writer = RunFileWriter::create_budgeted_spill(
                &spill,
                1,
                Arc::clone(&schema),
                options,
                &stats,
                memory.reserve("test_index", None),
            )
            .unwrap();
            let base = writer.reservation.as_ref().unwrap().reserved();
            let mut peak_index = 0usize;
            for (b, (min, max)) in fences.iter().enumerate() {
                let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
                writer
                    .append_block(&batch, Some(&keys), Some(&stats))
                    .unwrap();
                peak_index = peak_index.max(writer.reservation.as_ref().unwrap().reserved() - base);
                if b == 9 {
                    assert!(writer.paged.is_none(), "narrow fences should stay resident");
                }
            }
            assert!(writer.paged.is_some(), "wide fences must page the index");
            assert_eq!(index_spool_files(&spill), 1);
            // Full fences would hold ~800 KiB; the paged writer keeps locations, the previous
            // maximum and at most the anchor budget.
            let total_fences: usize = fences.iter().map(|(a, b)| a.len() + b.len()).sum();
            assert!(total_fences > 700 * 1024);
            let bound = resident_index_budget(Some(MIB))
                + anchor_budget(Some(MIB))
                + 2 * blocks * size_of::<PagedLoc>()
                + 2 * width;
            assert!(peak_index <= bound, "peak {peak_index} > bound {bound}");
            let reader = writer.finish(Some(&stats)).unwrap();
            assert_eq!(
                index_spool_files(&spill),
                0,
                "seal must discard the index spool"
            );
            assert!(reader.has_paged_index());
            assert!(reader.reserved_metadata_bytes() <= bound);
            assert_eq!(reader.block_count(), blocks);

            let reopened =
                RunFileReader::open_managed(reader.path().to_path_buf(), &memory, spill.fd_pool())
                    .unwrap();
            assert!(reopened.has_paged_index());
            assert!(reopened.reserved_metadata_bytes() <= bound);
            for r in [&reader, &reopened] {
                for (b, (min, max)) in fences.iter().enumerate() {
                    let entry = r.block_index_entry(b).unwrap().unwrap();
                    assert_eq!((&entry.min_key, &entry.max_key), (min, max));
                    let (batch, keys) = r.read_block(b).unwrap();
                    assert_eq!(batch.num_rows(), 2);
                    assert_eq!(keys.unwrap().key_at(1), max.as_slice());
                }
                // Exact seeks: every fence, keys between fences, before all and after all.
                let mut targets: Vec<Vec<u8>> = fences
                    .iter()
                    .flat_map(|(min, max)| [min.clone(), max.clone()])
                    .collect();
                targets.extend((0..=blocks + 1).map(|i| {
                    let mut k = key(i, width);
                    k.push(1);
                    k
                }));
                targets.push(Vec::new());
                targets.push(vec![0xFF; 16]);
                for t in &targets {
                    assert_eq!(r.seek_block(t).unwrap(), expected_seek(&fences, t), "{t:?}");
                    if let Some(b) = expected_seek(&fences, t) {
                        assert_eq!(
                            r.block_min_key_gt(b, t),
                            fences[b].0.as_slice() > t.as_slice()
                        );
                        assert_eq!(
                            r.block_min_key_ge(b, t),
                            fences[b].0.as_slice() >= t.as_slice()
                        );
                    }
                }
                for (min, max) in &fences {
                    assert!(r.may_contain_key(min) && r.may_contain_key(max));
                }
            }
            drop((reader, reopened));
            assert_eq!(memory.used_bytes(), 0);
            assert_eq!(spill.active_file_count(), 0);
        }
    }

    #[test]
    fn dropping_a_paged_writer_removes_its_index_spool_and_releases_memory() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        for (min, max) in fences(40, 0, 4 * 1024) {
            let (batch, keys) = keyed_block(&schema, &[min, max]);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        assert!(writer.paged.is_some());
        assert_eq!(index_spool_files(&spill), 1);
        drop(writer);
        assert_eq!(index_spool_files(&spill), 0);
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn unmanaged_writer_pages_beside_its_file_and_reopens_standalone() {
        let dir = std::env::temp_dir().join(format!("fdb_paged_unmanaged_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("standalone.run");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let schema = schema();
        let mut writer = RunFileWriter::create_file(
            path.clone(),
            file,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
        )
        .unwrap();
        // The unmanaged budget is 1 MiB of full entries: 300 blocks of 4 KiB fences exceed it.
        let fences = fences(300, 0, 2 * 1024);
        for (min, max) in &fences {
            let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
            writer.append_block(&batch, Some(&keys), None).unwrap();
        }
        assert!(writer.paged.is_some());
        let reader = writer.finish(None).unwrap();
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            ["standalone.run"],
            "no side files may outlive the seal"
        );
        drop(reader);
        let reopened = RunFileReader::open_path(path.clone()).unwrap();
        assert!(reopened.has_paged_index());
        for b in [0, 1, 150, 299] {
            assert_eq!(reopened.seek_block(&fences[b].1).unwrap(), Some(b));
        }
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn paged_index_reopen_rejects_damaged_lengths_order_and_truncation() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let fences = fences(30, 0, 4 * 1024);
        for (min, max) in &fences {
            let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        let reader = writer.finish(Some(&stats)).unwrap();
        assert!(reader.has_paged_index());
        let orig = std::fs::read(reader.path()).unwrap();
        let index_offset = u64::from_le_bytes(orig[24..32].try_into().unwrap()) as usize;
        let footer_start = orig.len() - RUN_FOOTER_LEN;
        let crc_at = footer_start - 4;
        let reseal = |bytes: &mut Vec<u8>| {
            let crc = crc32c(&bytes[index_offset..crc_at]);
            bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
        };
        let reopen = |bytes: &[u8]| {
            let (handle, file) = spill.create_spill_file(1, &stats).unwrap();
            drop(file);
            std::fs::write(handle.path(), bytes).unwrap();
            let result =
                RunFileReader::open_managed(handle.path().to_path_buf(), &memory, spill.fd_pool());
            (handle, result.map(|_| ()))
        };
        let first_entry = index_offset + 4;
        let second_entry = first_entry + run_index::serialized_entry_len(4 * 1024, 4 * 1024);
        let mut cases: Vec<(Vec<u8>, &str)> = Vec::new();
        let mut flipped = orig.clone();
        flipped[second_entry + 40] ^= 1;
        cases.push((flipped, "sparse block index CRC32C mismatch"));
        let mut long_len = orig.clone();
        long_len[first_entry + 16..first_entry + 20].copy_from_slice(&u32::MAX.to_le_bytes());
        reseal(&mut long_len);
        cases.push((long_len, "exceeds section bounds"));
        let mut disordered = orig.clone();
        // Lower the second block's minimum below the first block's maximum.
        disordered[second_entry + run_index::ENTRY_PREFIX_LEN] = b'/';
        reseal(&mut disordered);
        cases.push((disordered, "out of order"));
        let mut truncated = orig.clone();
        truncated.truncate(index_offset + 100);
        cases.push((truncated, ""));
        for (bytes, message) in cases {
            let (_handle, result) = reopen(&bytes);
            match result {
                Err(Error::SpillCorrupt { reason, .. }) => {
                    assert!(reason.contains(message), "{message}: {reason}")
                }
                other => panic!("expected corruption ({message}), got {other:?}"),
            }
            assert_eq!(memory.used_bytes(), reader.reserved_metadata_bytes());
        }
        drop(reader);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn unsorted_location_index_pages_past_its_budget() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::unsorted(true),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let blocks = 3 * resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 10;
        for _ in 0..blocks {
            let (batch, _) = keyed_block(&schema, &[Vec::new()]);
            writer.append_block(&batch, None, Some(&stats)).unwrap();
        }
        assert!(writer.paged.as_ref().unwrap().locs.on_disk());
        assert!(writer.index_charge <= Locations::PAGE_CHARGE);
        assert!(writer.paged.is_some());
        let reader = writer.finish(Some(&stats)).unwrap();
        assert!(reader.has_paged_index());
        assert_eq!(reader.resident_anchor_count(), 0);
        assert_eq!(reader.row_count(), blocks as u64);
        for b in [0, blocks / 2, blocks - 1] {
            assert_eq!(reader.read_block(b).unwrap().0.num_rows(), 1);
        }
        let reopened =
            RunFileReader::open_managed(reader.path().to_path_buf(), &memory, spill.fd_pool())
                .unwrap();
        assert!(reopened.has_paged_index());
        assert_eq!(reopened.block_count(), blocks);
        for b in (0..blocks).rev() {
            assert_eq!(
                reader.block_location(b).unwrap(),
                reopened.block_location(b).unwrap()
            );
        }
        assert_eq!(reader.block_location(blocks).unwrap(), None);
        drop((reader, reopened));
        assert_eq!(memory.used_bytes(), 0);
    }

    /// Budget-sized run with `blocks` one-row blocks, enough to page its location directory.
    fn location_run(
        spill: &Arc<SpillManager>,
        memory: &Arc<MemoryManager>,
        blocks: usize,
    ) -> Result<Arc<RunFileReader>> {
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut writer = RunFileWriter::create_budgeted_spill(
            spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
            &stats,
            memory.reserve("test_index", None),
        )?;
        for (min, max) in fences(blocks, blocks, 8) {
            let (batch, keys) = keyed_block(&schema, &[min, max]);
            writer.append_block(&batch, Some(&keys), Some(&stats))?;
        }
        writer.finish(Some(&stats))
    }

    /// Handles this process really has open on files below `dir`, from two scans that agree. A
    /// single scan is not a snapshot and could count a handle closed before the next one opened.
    #[cfg(target_os = "linux")]
    fn open_run_handles(dir: &Path) -> Option<usize> {
        let scan = || -> Vec<(std::ffi::OsString, PathBuf)> {
            let mut open: Vec<_> = std::fs::read_dir("/proc/self/fd")
                .unwrap()
                .flatten()
                .filter_map(|fd| Some((fd.file_name(), std::fs::read_link(fd.path()).ok()?)))
                .filter(|(_, path)| {
                    path.starts_with(dir) && !path.to_string_lossy().contains(".lock")
                })
                .collect();
            open.sort();
            open
        };
        let first = scan();
        (first == scan()).then_some(first.len())
    }

    /// Threads create, page, seal, reopen and read runs through a pool far smaller than the
    /// files they touch. Every handle needs a permit, so the kernel never sees more than the
    /// pool allows, and no thread can wait for a second handle while it holds one.
    #[cfg(target_os = "linux")]
    #[test]
    fn creating_sealing_and_reopening_stay_within_the_handle_pool() {
        const THREADS: usize = 4;
        for capacity in [1, 2] {
            let pool = Arc::new(RunFdPool::new(capacity));
            let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
            let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
            let (done, finished) = std::sync::mpsc::channel();
            for _ in 0..THREADS {
                let spill = Arc::clone(&spill);
                let done = done.clone();
                std::thread::spawn(move || {
                    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
                    let reader = location_run(&spill, &memory, blocks).unwrap();
                    let path = reader.path().to_path_buf();
                    let again =
                        RunFileReader::open_managed(path, &memory, spill.fd_pool()).unwrap();
                    for block in [0, blocks / 2, blocks - 1] {
                        let (a, _) = reader.read_block(block).unwrap();
                        let (b, _) = again.read_block(block).unwrap();
                        assert_eq!(a.batch, b.batch);
                    }
                    drop((reader, again));
                    assert_eq!(memory.used_bytes(), 0);
                    done.send(()).unwrap();
                });
            }
            drop(done);
            let started = std::time::Instant::now();
            let (mut peak, mut samples, mut completed) = (0, 0, 0);
            while completed < THREADS {
                if let Some(open) = open_run_handles(spill.dir()) {
                    peak = peak.max(open);
                    samples += 1;
                }
                match finished.try_recv() {
                    Ok(()) => completed += 1,
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                    Err(error) => panic!("a worker failed: {error}"),
                }
                assert!(
                    started.elapsed() < std::time::Duration::from_secs(90),
                    "stuck with {completed} of {THREADS} threads done"
                );
            }
            eprintln!("capacity={capacity} peak={peak} samples={samples}");
            assert!(peak <= capacity, "{peak} handles for a pool of {capacity}");
            assert!(samples > 0);
            assert_eq!(open_run_handles(spill.dir()), Some(0));
            assert_eq!(*pool.budget.live.lock().unwrap(), 0);
            assert_eq!(spill.active_file_count(), 0);
        }
    }

    /// Damage one field of one entry at a time and recompute the index CRC, so only the
    /// structural checks can catch it. Reopening streams locations to a temporary file.
    #[test]
    fn disk_location_reopen_rejects_resealed_entries_and_removes_its_file() {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
        let reader = location_run(&spill, &memory, blocks).unwrap();
        let retained = memory.used_bytes();
        let reopen =
            |path: &Path| RunFileReader::open_managed(path.to_path_buf(), &memory, spill.fd_pool());
        let reopened = reopen(reader.path()).unwrap();
        let RunIndex::Paged { locs, .. } = &reopened.index else {
            panic!("the reopened index must page")
        };
        let side_file = locs.path().unwrap().to_path_buf();
        assert!(side_file.exists());
        drop(reopened);
        assert!(!side_file.exists());

        let orig = std::fs::read(reader.path()).unwrap();
        let index_offset = u64::from_le_bytes(orig[24..32].try_into().unwrap()) as usize;
        let crc_at = orig.len() - RUN_FOOTER_LEN - 4;
        let entry = |block: usize| index_offset + 4 + block * run_index::serialized_entry_len(8, 8);
        let stats = AtomicExecutionStats::default();
        for block in [0, blocks / 2, blocks - 1] {
            // file_offset, block_len, row_count, then the key lengths' low bytes.
            for (field, at) in [("offset", 0), ("length", 8), ("rows", 12), ("min key", 16)] {
                let mut bytes = orig.clone();
                let at = entry(block) + at;
                bytes[at] = bytes[at].wrapping_add(1);
                let crc = crc32c(&bytes[index_offset..crc_at]);
                bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
                let (handle, file) = spill.create_spill_file(1, &stats).unwrap();
                drop(file);
                std::fs::write(handle.path(), bytes).unwrap();
                match reopen(handle.path()) {
                    Err(Error::SpillCorrupt { .. }) => {}
                    other => panic!("{field} of block {block}: {:?}", other.map(|_| ())),
                }
                assert_eq!(memory.used_bytes(), retained, "{field} of block {block}");
            }
        }
        drop(reader);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    /// Fail sampled writes across the run, its temporary index and its location file. No
    /// charge, managed file or descriptor survives, and the pool still serves a later run.
    #[test]
    fn failed_index_and_location_writes_leave_nothing_behind() {
        let pool = Arc::new(RunFdPool::new(2));
        let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
        let (reader, writes) = count_run_writes(|| location_run(&spill, &memory, blocks).unwrap());
        drop(reader);
        // A block, its index entry and its location are separate writes once paged.
        assert!(writes > 2 * blocks, "{writes} writes for {blocks} blocks");
        for step in 0..24 {
            let nth = step * (writes - 1) / 23;
            let result = fail_run_write_after(nth, || location_run(&spill, &memory, blocks));
            let error = result.map(|_| ()).unwrap_err().to_string();
            assert!(
                error.contains("injected run write failure"),
                "{nth}: {error}"
            );
            assert_eq!(memory.used_bytes(), 0, "write {nth}");
            assert_eq!(spill.active_file_count(), 0, "write {nth}");
            assert_eq!(index_spool_files(&spill), 0, "write {nth}");
            assert_eq!(pool.open_count(), 0, "write {nth}");
        }
        assert!(location_run(&spill, &memory, blocks).is_ok());
    }
}
