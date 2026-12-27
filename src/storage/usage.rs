//! How large the files of a database are, and whether they may grow (FI-7).
//!
//! `data.pax`, `wal.log` and temporary files report every change of their size. The files below
//! `cdc/` and `views/` are deleted in many places, also late, once the last reader is gone. So
//! only their growth is reported, and [`DiskUsage::rescan`] looks at the directories to learn what
//! is gone. Until then the count is too high, never too low.
//!
//! With `DbConfig::max_database_bytes`, whatever makes a file grow first asks [`DiskUsage::admit`]
//! for the most that it can need, and holds the [`Room`] until the files have grown. Nothing that
//! must not stop halfway asks while it runs: a commit uses the room that its transaction got when
//! it wrote the rows, and a checkpoint uses what everything else has to leave.
//!
//! | Used at most | What may go on |
//! |---|---|
//! | the limit less the reserve | everything |
//! | half of the reserve more | what needs no more than the log and free pages |
//! | all but the last pages | what makes room, see [`Reserve`] |
//! | the limit | checkpoints |

use std::any::Any;
use std::cell::Cell;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::exec::pipeline::EnterHelper;
use crate::exec::spill::SpillAccounting;

/// What is kept free for a checkpoint, which writes the catalog, two records and a new log.
const CHECKPOINT_PAGES: u64 = 16;
/// The least reserve. Half of it has to hold what a vacuum logs at a time.
const MIN_RESERVE_PAGES: u64 = 128;
/// The least limit, in reserves.
const MIN_RESERVES: u64 = 4;
/// What a checkpoint record needs for a transaction.
const TRANSACTION_BYTES: u64 = 16;
/// If the size is limited, a CDC segment of at least this size is given back as soon as nobody needs
/// it, also if it is the one that is written to.
pub(crate) const UNNEEDED_SEGMENT_BYTES: u64 = 64 * 1024;
/// More than the header of any log record and its fields of fixed size.
pub(crate) const RECORD_BYTES: u64 = 128;

/// How large the files of a database are, in bytes. See [`DatabaseStats`](crate::DatabaseStats).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DatabaseSize {
    /// `data.pax`, with pages that are allocated but not yet written. It never shrinks.
    pub data_bytes: u64,
    /// How much of `data_bytes` new rows can use again.
    pub free_data_bytes: u64,
    /// `wal.log`, with records that are not yet written.
    pub wal_bytes: u64,
    /// The files in `cdc/`.
    pub cdc_bytes: u64,
    /// The files in `views/`: saved state of materialized views, and their output for slots.
    pub view_bytes: u64,
    /// Temporary files, also those in `exec.spill_dir`.
    pub temporary_bytes: u64,
    /// `DbConfig::max_database_bytes`.
    pub limit_bytes: Option<u64>,
    /// Admission ceiling for ordinary writes that grow files (`limit_bytes` minus the internal
    /// reserve), or `None` when `limit_bytes` is `None`.
    pub writable_bytes: Option<u64>,
}

impl DatabaseSize {
    pub fn total_bytes(&self) -> u64 {
        self.data_bytes + self.wal_bytes + self.cdc_bytes + self.view_bytes + self.temporary_bytes
    }
}

#[derive(Debug, Clone, Copy)]
struct Limits {
    /// Up to here files may grow.
    files: u64,
    /// Up to here the log may grow for writes that find room in free pages.
    log: u64,
    /// Up to here files other than the log may grow for a `DELETE`.
    deletes: u64,
    /// Up to here files may grow for views and their output.
    views: u64,
    /// Up to here they may grow for all else that makes room.
    release: u64,
    limit: u64,
}

impl Limits {
    fn new(limit: u64, page_size: u64) -> Result<Self> {
        let min_reserve = MIN_RESERVE_PAGES * page_size;
        if limit < MIN_RESERVES * min_reserve {
            return Err(Error::InvalidConfig(format!(
                "max_database_bytes must be at least {} with pages of {page_size} bytes, got \
                 {limit}",
                MIN_RESERVES * min_reserve
            )));
        }
        let reserve = (limit / 10).max(min_reserve);
        Ok(Self {
            files: limit - reserve,
            log: limit - reserve / 2,
            deletes: limit - reserve / 2,
            views: limit - reserve / 4,
            release: limit - CHECKPOINT_PAGES * page_size,
            limit,
        })
    }
}

/// The files that are counted by looking at their directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Cdc,
    Views,
}

/// The files below one directory.
#[derive(Debug, Default)]
struct Directory {
    path: PathBuf,
    /// What the last look found.
    found: u64,
    /// What has been added since that look began.
    added: u64,
    /// The part of `added`, or of what was added before, that may not be in the files yet.
    in_flight: u64,
}

impl Directory {
    fn bytes(&self) -> u64 {
        self.found + self.added
    }
}

/// What was asked for and is not given back yet, and the directories.
#[derive(Debug, Default)]
struct State {
    log: u64,
    files: u64,
    pages: u64,
    cdc: Directory,
    views: Directory,
}

impl State {
    fn directory(&mut self, kind: Kind) -> &mut Directory {
        match kind {
            Kind::Cdc => &mut self.cdc,
            Kind::Views => &mut self.views,
        }
    }
}

/// When the directories were last looked at.
#[derive(Debug, Default)]
struct LastScan {
    ended: Option<Instant>,
    took: Duration,
}

#[derive(Debug)]
pub(crate) struct DiskUsage {
    page_size: u64,
    limits: Option<Limits>,
    /// Off while the database opens. Recovery must not fail because of the limit.
    enforced: AtomicBool,
    pages: AtomicU64,
    free_pages: AtomicU64,
    log: AtomicU64,
    temporary: AtomicU64,
    /// Transactions that wrote something, ever. Each checkpoint record lists them all.
    transactions: AtomicU64,
    /// A leaf: nothing else is locked while it is held.
    state: Mutex<State>,
    /// Taken before `state`.
    last_scan: Mutex<LastScan>,
    /// How large the log may become with what is set aside, and by how much it was larger.
    #[cfg(test)]
    log_bound: (AtomicU64, AtomicU64),
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What a thread does, and so how much of the reserve it may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reserve {
    /// Ordinary work, which may only use a part of it for the log.
    Ordinary,
    /// A `DELETE`. Only the log gives back its room at the next checkpoint. The CDC log keeps the
    /// deleted rows as long as a slot or a view has not read them. So they must leave room for the
    /// views, or it would never end.
    Delete,
    /// Work of views that is behind the commits: applying what the CDC log has, passing on their
    /// output, and saving them. After it the CDC log can go. It must leave room for the rest.
    Views,
    /// `DROP`, `VACUUM`, and what must not fail because the database is full: a commit, undoing a
    /// transaction, and system tables.
    Release,
}

thread_local! {
    static RESERVE: Cell<Reserve> = const { Cell::new(Reserve::Ordinary) };
}

impl Reserve {
    /// What this thread may use.
    fn current() -> Self {
        RESERVE.get()
    }

    /// Lets the threads that help this one use as much, see
    /// [`ExecThreadPool::passing_on`](crate::exec::pipeline::ExecThreadPool::passing_on).
    pub(crate) fn pass_on() -> EnterHelper {
        let reserve = Self::current();
        Arc::new(move || Box::new(reserve.enter()))
    }

    /// Until the result is dropped, this thread may use so much of the reserve.
    pub(crate) fn enter(self) -> ReserveScope {
        ReserveScope {
            before: RESERVE.replace(self),
            _thread: PhantomData,
        }
    }
}

/// Restores what the thread was allowed before, also on a panic.
#[must_use]
pub(crate) struct ReserveScope {
    before: Reserve,
    /// It belongs to this thread.
    _thread: PhantomData<*const ()>,
}

impl Drop for ReserveScope {
    fn drop(&mut self) {
        RESERVE.set(self.before);
    }
}

/// Until the result is dropped, this thread may use the reserve, see [`Reserve::Release`].
pub(crate) fn may_use_reserve() -> ReserveScope {
    Reserve::Release.enter()
}

/// The most that some work can add to the files.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Need {
    /// Bytes in the log.
    pub(crate) log: u64,
    /// Pages of `data.pax`, which come from its free pages as long as there are some.
    pub(crate) pages: u64,
    /// Bytes in other files.
    pub(crate) files: u64,
}

impl DiskUsage {
    /// `dir` is the directory of the database.
    pub(crate) fn new(dir: &Path, page_size: usize, limit: Option<u64>) -> Result<Arc<Self>> {
        let page_size = page_size as u64;
        let directory = |name| Directory {
            path: dir.join(name),
            ..Directory::default()
        };
        Ok(Arc::new(Self {
            page_size,
            limits: limit
                .map(|limit| Limits::new(limit, page_size))
                .transpose()?,
            enforced: AtomicBool::new(false),
            pages: AtomicU64::new(0),
            free_pages: AtomicU64::new(0),
            log: AtomicU64::new(0),
            temporary: AtomicU64::new(0),
            transactions: AtomicU64::new(0),
            state: Mutex::new(State {
                cdc: directory("cdc"),
                views: directory("views"),
                ..State::default()
            }),
            last_scan: Mutex::default(),
            #[cfg(test)]
            log_bound: Default::default(),
        }))
    }

    /// From now on the limit applies.
    pub(crate) fn enforce(&self) -> Result<()> {
        self.rescan()?;
        self.enforced.store(true, Ordering::Release);
        Ok(())
    }

    /// The limits, once they apply.
    fn limits(&self) -> Option<Limits> {
        self.limits
            .filter(|_| self.enforced.load(Ordering::Acquire))
    }

    pub(crate) fn is_limited(&self) -> bool {
        self.limits().is_some()
    }

    pub(crate) fn set_pages(&self, pages: u32, free: u32) {
        // Free pages first: a reader in between must not see more room than there is.
        self.free_pages.store(u64::from(free), Ordering::Release);
        self.pages.store(u64::from(pages), Ordering::Release);
    }

    pub(crate) fn log_grew(&self, bytes: u64) {
        self.log.fetch_add(bytes, Ordering::AcqRel);
        #[cfg(test)]
        {
            let log = self.log.load(Ordering::Acquire);
            let excess = log.saturating_sub(self.log_bound.0.load(Ordering::Acquire));
            self.log_bound.1.fetch_max(excess, Ordering::AcqRel);
        }
    }

    pub(crate) fn set_log(&self, bytes: u64) {
        self.log.store(bytes, Ordering::Release);
    }

    /// Count `bytes` of a file of `kind` that is about to grow, or refuse. The result is held
    /// until they are written.
    pub(crate) fn grow(self: &Arc<Self>, kind: Kind, bytes: u64) -> Result<Growth> {
        let need = Need {
            files: bytes,
            ..Need::default()
        };
        self.admitted(need, |state| self.added(state, kind, bytes))
    }

    /// Like [`Self::grow`] for what must not fail. The room was either asked for before, or it is
    /// little and part of what a checkpoint may use.
    pub(crate) fn count(self: &Arc<Self>, kind: Kind, bytes: u64) -> Growth {
        self.added(&mut lock(&self.state), kind, bytes)
    }

    fn added(self: &Arc<Self>, state: &mut State, kind: Kind, bytes: u64) -> Growth {
        let directory = state.directory(kind);
        directory.added += bytes;
        directory.in_flight += bytes;
        Growth {
            usage: Arc::clone(self),
            kind,
            bytes,
        }
    }

    /// Set aside what some work may need, or fail with [`Error::DatabaseFull`]. `None` without a
    /// limit.
    pub(crate) fn admit(self: &Arc<Self>, need: Need) -> Result<Option<Room>> {
        if self.limits().is_none() {
            return Ok(None);
        }
        let mut room = Room {
            usage: Arc::clone(self),
            held: Need::default(),
        };
        room.grow(need)?;
        Ok(Some(room))
    }

    /// Run `take` with the state locked if there is room for `need`.
    fn admitted<T>(&self, need: Need, take: impl FnOnce(&mut State) -> T) -> Result<T> {
        let Some(limits) = self.limits() else {
            return Ok(take(&mut lock(&self.state)));
        };
        {
            let mut state = lock(&self.state);
            if self.excess(&state, limits, need).is_none() {
                return Ok(take(&mut state));
            }
        }
        // Files may have been deleted since the last look. Work that is refused again and again
        // must not do nothing but look.
        let recent = {
            let last = lock(&self.last_scan);
            last.ended
                .is_some_and(|ended| ended.elapsed() < last.took * 4)
        };
        if !recent {
            self.rescan()?;
        }
        let mut state = lock(&self.state);
        match self.excess(&state, limits, need) {
            None => Ok(take(&mut state)),
            Some(used) => Err(Error::DatabaseFull {
                used,
                limit: limits.limit,
            }),
        }
    }

    /// If there is no room for `need`, how much is used and set aside.
    fn excess(&self, state: &State, limits: Limits, need: Need) -> Option<u64> {
        // Work gives its room back only after the files have grown. So a file that has not grown
        // yet here is still in `state`.
        let free = self.free_pages.load(Ordering::Acquire);
        // Pages that all admitted work can add to `data.pax`, once it has used up the free ones.
        let new_pages = |pages: u64| pages.saturating_sub(free) * self.page_size;
        let used = self.used(state) + state.log + state.files + self.checkpoint_record();
        let after = used + need.log + need.files + new_pages(state.pages + need.pages);
        let grows = need.files > 0 || need.pages > 0 && state.pages + need.pages > free;
        let most = match Reserve::current() {
            Reserve::Ordinary if grows => limits.files,
            Reserve::Ordinary => limits.log,
            Reserve::Views => limits.views,
            Reserve::Delete | Reserve::Release => limits.release,
        };
        let logs = self.log.load(Ordering::Acquire) + state.log + need.log;
        let deletes_too_much =
            Reserve::current() == Reserve::Delete && grows && after - logs > limits.deletes;
        (after > most || deletes_too_much).then(|| used + new_pages(state.pages))
    }

    /// A checkpoint writes a new log next to the old one. Without its list of transactions it is
    /// small enough for [`CHECKPOINT_PAGES`].
    pub(crate) fn checkpoint_record(&self) -> u64 {
        self.transactions.load(Ordering::Acquire) * TRANSACTION_BYTES
    }

    /// The next checkpoint lists the outcome of `count` transactions, and of those added later.
    pub(crate) fn set_transactions(&self, count: u64) {
        self.transactions.store(count, Ordering::Release);
    }

    /// `count` more transactions have an outcome that the next checkpoint lists.
    pub(crate) fn transactions_added(&self, count: u64) {
        self.transactions.fetch_add(count, Ordering::AcqRel);
    }

    fn used(&self, state: &State) -> u64 {
        self.pages.load(Ordering::Acquire) * self.page_size
            + self.log.load(Ordering::Acquire)
            + self.temporary.load(Ordering::Acquire)
            + state.cdc.bytes()
            + state.views.bytes()
    }

    /// Look at the files below `cdc/` and `views/`.
    pub(crate) fn rescan(&self) -> Result<()> {
        let mut last = lock(&self.last_scan);
        let started = Instant::now();
        for kind in [Kind::Cdc, Kind::Views] {
            let (path, in_flight, before) = {
                let mut state = lock(&self.state);
                let directory = state.directory(kind);
                (directory.path.clone(), directory.in_flight, directory.added)
            };
            let found = bytes_below(&path)?;
            let mut state = lock(&self.state);
            let directory = state.directory(kind);
            directory.found = found + in_flight;
            directory.added -= before;
        }
        *last = LastScan {
            took: started.elapsed(),
            ended: Some(Instant::now()),
        };
        Ok(())
    }

    /// When the files were last looked at, for tests.
    #[cfg(test)]
    pub(crate) fn last_scan(&self) -> Option<Instant> {
        lock(&self.last_scan).ended
    }

    /// Looks at the files, so it takes much longer than most statements.
    pub(crate) fn size(&self) -> DatabaseSize {
        // What was found before is good enough if a directory cannot be read.
        let _ = self.rescan();
        let state = lock(&self.state);
        DatabaseSize {
            data_bytes: self.pages.load(Ordering::Acquire) * self.page_size,
            free_data_bytes: self.free_pages.load(Ordering::Acquire) * self.page_size,
            wal_bytes: self.log.load(Ordering::Acquire),
            cdc_bytes: state.cdc.bytes(),
            view_bytes: state.views.bytes(),
            temporary_bytes: self.temporary.load(Ordering::Acquire),
            limit_bytes: self.limits.map(|limits| limits.limit),
            writable_bytes: self.limits.map(|limits| limits.files),
        }
    }

    #[cfg(test)]
    fn set_log_bound(&self, state: &State) {
        let bound = self.log.load(Ordering::Acquire) + state.log;
        self.log_bound.0.store(bound, Ordering::Release);
    }

    /// The most that `work` logs without having set it aside, for tests. Nothing else may run.
    #[cfg(test)]
    pub(crate) fn log_excess(&self, work: impl FnOnce()) -> u64 {
        self.set_log_bound(&lock(&self.state));
        self.log_bound.1.store(0, Ordering::Release);
        work();
        self.log_bound.1.load(Ordering::Acquire)
    }

    /// Bytes that are set aside, for tests.
    #[cfg(test)]
    pub(crate) fn set_aside(&self) -> (u64, u64, u64) {
        let state = lock(&self.state);
        (state.log, state.files, state.pages)
    }
}

impl SpillAccounting for DiskUsage {
    fn is_limited(&self) -> bool {
        self.limits().is_some()
    }

    fn grow_temporary(&self, bytes: u64) -> Result<()> {
        let need = Need {
            files: bytes,
            ..Need::default()
        };
        self.admitted(need, |_| {
            self.temporary.fetch_add(bytes, Ordering::AcqRel);
        })
    }

    fn shrink_temporary(&self, bytes: u64) {
        self.temporary.fetch_sub(bytes, Ordering::AcqRel);
    }

    fn grow_kept(self: Arc<Self>, bytes: u64) -> Result<Box<dyn Any + Send>> {
        Ok(Box::new(self.grow(Kind::Views, bytes)?))
    }
}

/// The length of all files below `dir`. A file that is deleted meanwhile may or may not count.
pub(crate) fn bytes_below(dir: &Path) -> std::io::Result<u64> {
    let gone = |err: &std::io::Error| err.kind() == std::io::ErrorKind::NotFound;
    let entries = match std::fs::read_dir(dir) {
        Err(err) if gone(&err) => return Ok(0),
        entries => entries?,
    };
    let mut bytes = 0;
    for entry in entries {
        let entry = entry?;
        // Does not follow a symlink.
        match entry.metadata() {
            Ok(meta) if meta.is_dir() => bytes += bytes_below(&entry.path())?,
            Ok(meta) => bytes += meta.len(),
            Err(err) if gone(&err) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(bytes)
}

/// Room that is set aside until this is dropped. Also what was already written of it still counts
/// until then.
#[derive(Debug)]
pub(crate) struct Room {
    usage: Arc<DiskUsage>,
    held: Need,
}

impl Room {
    /// Set aside more, or fail and keep what there is.
    pub(crate) fn grow(&mut self, need: Need) -> Result<()> {
        self.usage.admitted(need, |state| {
            state.log += need.log;
            state.pages += need.pages;
            state.files += need.files;
            #[cfg(test)]
            self.usage.set_log_bound(state);
        })?;
        self.held.log += need.log;
        self.held.pages += need.pages;
        self.held.files += need.files;
        Ok(())
    }

    /// Set aside at least `need` in total.
    pub(crate) fn grow_to(&mut self, need: Need) -> Result<()> {
        let more = Need {
            log: need.log.saturating_sub(self.held.log),
            pages: need.pages.saturating_sub(self.held.pages),
            files: need.files.saturating_sub(self.held.files),
        };
        if more.log + more.pages + more.files == 0 {
            return Ok(());
        }
        self.grow(more)
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        let mut state = lock(&self.usage.state);
        state.log -= self.held.log;
        state.pages -= self.held.pages;
        state.files -= self.held.files;
        #[cfg(test)]
        self.usage.set_log_bound(&state);
    }
}

/// Bytes that are being written to a file below `cdc/` or `views/`.
#[derive(Debug)]
#[must_use]
pub(crate) struct Growth {
    usage: Arc<DiskUsage>,
    kind: Kind,
    bytes: u64,
}

impl Drop for Growth {
    fn drop(&mut self) {
        lock(&self.usage.state).directory(self.kind).in_flight -= self.bytes;
    }
}
