use super::*;

/// Default maximum number of concurrently cached open run file descriptors per [`RunFdPool`].
pub const DEFAULT_MAX_OPEN_RUN_FDS: usize = 64;

static NEXT_RUN_UID: AtomicU64 = AtomicU64::new(1);

#[inline]
pub(in crate::exec::spill) fn next_run_uid() -> u64 {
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
pub(in crate::exec::spill) struct LeasedFile {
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
pub(super) struct FdBudget {
    pub(super) live: Mutex<usize>,
    changed: Condvar,
}

#[derive(Debug)]
pub(super) struct FdPermit(Arc<FdBudget>);

impl Drop for FdPermit {
    fn drop(&mut self) {
        *self.0.live.lock().unwrap() -= 1;
        self.0.changed.notify_one();
    }
}

/// A new file together with the permit taken before it was opened.
pub(in crate::exec::spill) struct PermittedFile {
    pub(super) file: File,
    pub(super) permit: FdPermit,
}

/// A distinct cache key for the write phase. Never shared with a reader.
#[derive(Debug)]
pub(in crate::exec::spill) struct WritableRun {
    uid: u64,
    pool: Arc<RunFdPool>,
    identity: FileIdentity,
}

impl WritableRun {
    pub(in crate::exec::spill) fn new(
        pool: &Arc<RunFdPool>,
        file: PermittedFile,
    ) -> std::io::Result<Self> {
        let identity = FileIdentity::of(&file.file)?;
        let uid = next_run_uid();
        pool.insert(uid, identity, file);
        Ok(Self {
            uid,
            pool: Arc::clone(pool),
            identity,
        })
    }

    pub(in crate::exec::spill) fn lease(&self, path: &Path) -> std::io::Result<Arc<LeasedFile>> {
        self.pool.open_mode(self.uid, path, self.identity, true)
    }

    /// Hand the cached handle, with its permit, to the sealed reader `uid`. When it was evicted
    /// the reader opens the file on first use.
    pub(super) fn rename_to(&self, uid: u64) {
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
    pub(super) budget: Arc<FdBudget>,
    inner: Mutex<FdPoolInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    reopens: AtomicU64,
    blocks_decoded: AtomicU64,
    /// Set for the pool of a database, whose durable files count for its size.
    usage: OnceLock<Arc<dyn SpillAccounting>>,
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
            usage: OnceLock::new(),
        }
    }

    /// Count the durable files that are written with this pool as those of a database.
    pub(crate) fn count_in(&self, usage: Arc<dyn SpillAccounting>) {
        let _ = self.usage.set(usage);
    }

    /// Whether the size of the database is limited.
    #[doc(hidden)]
    pub fn is_limited(&self) -> bool {
        self.usage.get().is_some_and(|usage| usage.is_limited())
    }

    /// Before a durable file of a view grows by `bytes`. The result is held until they are written.
    #[doc(hidden)]
    pub fn grow_view_file(&self, bytes: u64) -> Result<Option<Box<dyn Any + Send>>> {
        self.usage
            .get()
            .map(|usage| Arc::clone(usage).grow_kept(bytes))
            .transpose()
    }

    /// Before a run grows by `bytes`, which is a temporary file if it has a handle. The result is
    /// held until they are written.
    pub(in crate::exec::spill) fn grow_run(
        &self,
        spill_file: Option<&Arc<SpillFile>>,
        bytes: u64,
    ) -> Result<Option<Box<dyn Any + Send>>> {
        match spill_file {
            Some(handle) => handle.try_reserve_spill_bytes(bytes).map(|()| None),
            None => self.grow_view_file(bytes),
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
    pub(super) fn record_block_decoded(&self) {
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
    pub(in crate::exec::spill) fn open_new<T>(
        &self,
        open: impl FnOnce() -> Result<(T, File)>,
    ) -> Result<(T, PermittedFile)> {
        #[cfg(any(test, feature = "test-hooks"))]
        MANAGED_RUN_ACCESSES.set(MANAGED_RUN_ACCESSES.get() + 1);
        let permit = self.permit();
        let (value, file) = open()?;
        Ok((value, PermittedFile { file, permit }))
    }

    /// Acquire a descriptor permit, waiting if necessary. As with [`Self::open_new`],
    /// release all leases from this pool first to avoid deadlock when the pool is full.
    pub(super) fn permit(&self) -> FdPermit {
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

    /// Hold a descriptor permit for the duration of `work`. The caller must hold no
    /// lease from this pool, and `work` must not wait for another permit from it.
    #[doc(hidden)]
    pub fn with_permit<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let _permit = self.permit();
        work()
    }

    fn notify_insert(&self) {
        // A waiter may now evict the new entry even if all permits are in use.
        let _live = self.budget.live.lock().unwrap();
        self.budget.changed.notify_one();
    }

    pub(super) fn insert(&self, run_uid: u64, identity: FileIdentity, file: PermittedFile) {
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

    pub(super) fn evict(&self, run_uid: u64) {
        let removed = {
            let mut g = self.inner.lock().unwrap();
            g.remove_uid(run_uid)
        };
        drop(removed);
    }

    pub(super) fn get_or_open(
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
        #[cfg(any(test, feature = "test-hooks"))]
        MANAGED_RUN_ACCESSES.set(MANAGED_RUN_ACCESSES.get() + 1);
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
