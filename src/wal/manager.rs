//! Thread-safe Write-Ahead Log manager with LSN assignment, double-buffered appends,
//! leader-follower epoch group commit `fdatasync`, and crash-safe checkpoint replacement.
//!
//! Lock hierarchy (strictly acyclic):
//! 1. `sync_coord` (coordinates epoch leaders/followers; NEVER held across disk I/O)
//! 2. `io_file` (serializes `write_all`, `sync_data`, truncation, and WAL replacement)
//! 3. `append_buf` (leaf lock held only for nanoseconds to encode frames or swap buffers)

use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::error::{Error, RecoveryCause, Result};
use crate::private_fs;
#[cfg(test)]
use crate::storage::disk::IoEvent;
use crate::storage::syncs::{Syncs, copy_bytes};
use crate::storage::usage::DiskUsage;
use crate::types::{Lsn, PageId, TxnId};
use crate::wal::record::{
    WAL_FRAME_HEADER_SIZE, WalFrame, WalRecord, decode_wal_frame_body, decode_wal_frame_header,
    encode_wal_frame, truncated_wal_payload,
};

const MAX_RETAINED_SPARE_CAP: usize = 256 * 1024;

/// Configuration for epoch-based WAL group commit batching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommitConfig {
    /// Enable batching concurrent durable `fdatasync` calls into a single disk sync per epoch.
    /// When `false`, commits serialize their WAL syncs (useful for A/B benchmarking).
    /// A failed epoch reports the error to callers already waiting on WAL durability,
    /// including callers whose frames arrived after its drain. Later callers can retry after a
    /// failed write. A failed `fdatasync` is final until the database is opened again.
    pub enabled: bool,
    /// Optional leader coalescing window in microseconds before calling `write_all` + `fdatasync`.
    /// - `0` (default): Zero added latency for single-threaded commits; concurrent committers
    ///   still batch naturally while an active `fdatasync` is in flight.
    /// - `> 0`: When another waiter or a newer append is already present, the leader
    ///   waits up to `max_delay_us` for arrivals, stopping at `max_batch_size` waiters.
    pub max_delay_us: u64,
    /// Early-exit waiter count threshold when `max_delay_us > 0`.
    pub max_batch_size: usize,
    /// Pending WAL buffer byte threshold. Whoever adds a record after it has been reached first
    /// writes the buffer to the OS page cache.
    pub auto_flush_bytes: usize,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_delay_us: 0,
            max_batch_size: 64,
            auto_flush_bytes: 1024 * 1024,
        }
    }
}

/// Cumulative WAL and Group Commit metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalStats {
    /// Total WAL records appended, including installed checkpoint replacement frames.
    pub records_appended: u64,
    /// Total WAL frame bytes written to `wal.log`, including installed replacements.
    pub bytes_written: u64,
    /// Total non-sync write-only flushes executed.
    pub write_flushes: u64,
    /// Total durable `fdatasync` epochs executed (1 `fdatasync` syscall per epoch).
    pub sync_epochs: u64,
    /// WAL sync attempts that returned an error, including abandoned group epochs.
    pub sync_epoch_errors: u64,
    /// Total `WalRecord::TxnCommit` frames made durable across all sync epochs.
    pub synced_commits: u64,
    /// Largest number of `TxnCommit` frames persisted in a single `fdatasync` epoch.
    pub max_commits_per_sync: u64,
    /// Total durable sync callers satisfied (leaders + followers + fast-path hits).
    pub synced_waiters: u64,
    /// Callers that waited on an in-flight epoch and avoided running their own `fdatasync`.
    pub piggybacked_waiters: u64,
    /// Callers whose target LSN was already durable on entry (swept up by an earlier epoch).
    pub fast_path_syncs: u64,
    /// Largest waiter batch queued when an epoch leader initiated `fdatasync`.
    pub max_waiters_per_sync: u64,
}

type RecordSizes = std::collections::BTreeMap<&'static str, (u64, u64)>;
struct AppendState {
    sizes: Option<RecordSizes>,
    next_lsn: u64,
    pending: Vec<u8>,
    pending_commits: u64,
    spare: Vec<u8>,
}

struct WalFileState {
    file: File,
    repair_offset: Option<u64>,
    pending_dir_sync: Option<File>,
    written_lsn: u64,
    synced_lsn: u64,
    written_unsynced_commits: u64,
}

struct SyncCoord {
    completed_epoch: u64,
    leader_active: bool,
    lingering: bool,
    waiting_syncers: usize,
    // Each waiter keeps its subscription even if later epochs run before it wakes.
    next_error: Arc<OnceLock<SyncEpochError>>,
}

struct SyncEpochError {
    epoch: u64,
    kind: std::io::ErrorKind,
    message: String,
    durable_through: Lsn,
    sync_failed: bool,
}

#[cfg(test)]
type SyncHook = Box<dyn Fn() -> std::io::Result<()> + Send + Sync>;

pub struct WalManager {
    path: PathBuf,
    sync_on_flush: bool,
    group_commit: GroupCommitConfig,
    sync_coord: Mutex<SyncCoord>,
    sync_cv: Condvar,
    io_file: Mutex<WalFileState>,
    append_buf: Mutex<AppendState>,
    /// Whether `pending` has reached [`GroupCommitConfig::auto_flush_bytes`]. Only changes while
    /// `append_buf` is locked.
    buffer_full: AtomicBool,
    /// See [`Self::log_start`].
    log_start: AtomicU64,
    flushed_lsn: AtomicU64,
    durable_lsn: AtomicU64,
    /// The last commit that was published without waiting for a sync although `sync_on_flush` is
    /// set, see [`Self::flush_commit_unsynced`]. `0` if there was none.
    unsynced_commit: AtomicU64,
    dir_sync_pending: AtomicBool,
    syncs: Arc<Syncs>,
    /// Learns the length of the log, with what is still pending. Set by a database.
    usage: OnceLock<Arc<DiskUsage>>,
    records_appended: AtomicU64,
    bytes_written: AtomicU64,
    /// `bytes_written` when the last sync began.
    bytes_synced: AtomicU64,
    write_flushes: AtomicU64,
    sync_epochs: AtomicU64,
    sync_epoch_errors: AtomicU64,
    synced_commits: AtomicU64,
    max_commits_per_sync: AtomicU64,
    synced_waiters: AtomicU64,
    piggybacked_waiters: AtomicU64,
    fast_path_syncs: AtomicU64,
    max_waiters_per_sync: AtomicU64,
    #[cfg(test)]
    pub(crate) test_write_hook: Mutex<Option<SyncHook>>,
    #[cfg(test)]
    pub(crate) test_sync_hook: Mutex<Option<SyncHook>>,
    #[cfg(test)]
    pub(crate) test_observer: Mutex<Option<crate::storage::disk::IoObserver>>,
    #[cfg(test)]
    test_directory_sync_hook: Mutex<Option<SyncHook>>,
}

struct LeaderGuard<'a> {
    wal: &'a WalManager,
    finished: bool,
}

impl LeaderGuard<'_> {
    fn finish(&mut self, res: &Result<Lsn>) {
        let error = res.as_ref().err().map(|err| match err {
            Error::Io(err) => (err.kind(), err.to_string(), false),
            Error::RecoveryRequired(cause) if cause.is_sync_failure() => {
                (std::io::ErrorKind::Other, err.to_string(), true)
            }
            other => (
                std::io::ErrorKind::Other,
                other.to_string(),
                self.wal.syncs.have_failed(),
            ),
        });
        self.complete(error);
    }

    fn complete(&mut self, error: Option<(std::io::ErrorKind, String, bool)>) {
        self.finished = true;
        let mut coord = self
            .wal
            .sync_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        coord.completed_epoch += 1;
        coord.leader_active = false;
        coord.lingering = false;
        coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
        if let Some((kind, message, sync_failed)) = error {
            let durable_through = if self.wal.dir_sync_pending.load(Ordering::Acquire) {
                Lsn::ZERO
            } else {
                self.wal.durable_lsn()
            };
            let epoch = coord.completed_epoch;
            let subscription = std::mem::take(&mut coord.next_error);
            subscription.get_or_init(|| SyncEpochError {
                epoch,
                kind,
                message,
                durable_through,
                sync_failed,
            });
            self.wal.sync_epoch_errors.fetch_add(1, Ordering::Relaxed);
        }
        self.wal.sync_cv.notify_all();
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.complete(Some((
                std::io::ErrorKind::Other,
                "WAL group commit leader panicked".into(),
                self.wal.syncs.have_failed(),
            )));
        }
    }
}

impl WalManager {
    pub(crate) fn measure_records(&self, enable: bool) -> RecordSizes {
        std::mem::replace(
            &mut self.append_buf.lock().unwrap().sizes,
            enable.then(RecordSizes::new),
        )
        .unwrap_or_default()
    }

    pub fn open_or_create(path: impl AsRef<Path>, sync_on_flush: bool) -> Result<Self> {
        Self::open_or_create_with_config(path, sync_on_flush, GroupCommitConfig::default())
    }

    pub fn open_or_create_with_config(
        path: impl AsRef<Path>,
        sync_on_flush: bool,
        group_commit: GroupCommitConfig,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = private_fs::open_or_create(&path)?;
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            path,
            sync_on_flush,
            group_commit,
            sync_coord: Mutex::new(SyncCoord {
                completed_epoch: 0,
                leader_active: false,
                lingering: false,
                waiting_syncers: 0,
                next_error: Arc::default(),
            }),
            sync_cv: Condvar::new(),
            io_file: Mutex::new(WalFileState {
                file,
                repair_offset: None,
                pending_dir_sync: None,
                written_lsn: 0,
                synced_lsn: 0,
                written_unsynced_commits: 0,
            }),
            append_buf: Mutex::new(AppendState {
                next_lsn: 1,
                pending: Vec::with_capacity(64 * 1024),
                pending_commits: 0,
                sizes: None,
                spare: Vec::with_capacity(64 * 1024),
            }),
            buffer_full: AtomicBool::new(false),
            log_start: AtomicU64::new(u64::MAX),
            flushed_lsn: AtomicU64::new(0),
            durable_lsn: AtomicU64::new(0),
            unsynced_commit: AtomicU64::new(0),
            dir_sync_pending: AtomicBool::new(false),
            syncs: Arc::default(),
            usage: OnceLock::new(),
            records_appended: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            bytes_synced: AtomicU64::new(0),
            write_flushes: AtomicU64::new(0),
            sync_epochs: AtomicU64::new(0),
            sync_epoch_errors: AtomicU64::new(0),
            synced_commits: AtomicU64::new(0),
            max_commits_per_sync: AtomicU64::new(0),
            synced_waiters: AtomicU64::new(0),
            piggybacked_waiters: AtomicU64::new(0),
            fast_path_syncs: AtomicU64::new(0),
            max_waiters_per_sync: AtomicU64::new(0),
            #[cfg(test)]
            test_write_hook: Mutex::new(None),
            #[cfg(test)]
            test_sync_hook: Mutex::new(None),
            #[cfg(test)]
            test_observer: Mutex::new(None),
            #[cfg(test)]
            test_directory_sync_hook: Mutex::new(None),
        })
    }

    /// Share what is known about failed syncs with the other files of a database.
    pub(crate) fn with_syncs(mut self, syncs: Arc<Syncs>) -> Self {
        self.syncs = syncs;
        self
    }

    pub(crate) fn syncs(&self) -> &Syncs {
        &self.syncs
    }

    /// Count the log as a file of a database. Called before anything is appended.
    pub(crate) fn count_in(&self, usage: &Arc<DiskUsage>) -> Result<()> {
        usage.set_log(self.io_file.lock().unwrap().file.metadata()?.len());
        let _ = self.usage.set(Arc::clone(usage));
        Ok(())
    }

    /// `append_buf` is locked, so that no checkpoint replaces the log meanwhile.
    fn count(&self, bytes: usize) {
        if let Some(usage) = self.usage.get() {
            usage.log_grew(bytes as u64);
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn group_commit_config(&self) -> GroupCommitConfig {
        self.group_commit
    }

    pub fn stats(&self) -> WalStats {
        WalStats {
            records_appended: self.records_appended.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            write_flushes: self.write_flushes.load(Ordering::Relaxed),
            sync_epochs: self.sync_epochs.load(Ordering::Relaxed),
            sync_epoch_errors: self.sync_epoch_errors.load(Ordering::Relaxed),
            synced_commits: self.synced_commits.load(Ordering::Relaxed),
            max_commits_per_sync: self.max_commits_per_sync.load(Ordering::Relaxed),
            synced_waiters: self.synced_waiters.load(Ordering::Relaxed),
            piggybacked_waiters: self.piggybacked_waiters.load(Ordering::Relaxed),
            fast_path_syncs: self.fast_path_syncs.load(Ordering::Relaxed),
            max_waiters_per_sync: self.max_waiters_per_sync.load(Ordering::Relaxed),
        }
    }

    /// Initialize LSN watermarks after crash recovery.
    pub fn set_next_lsn(&self, next_lsn: Lsn) {
        let mut file_state = self.io_file.lock().unwrap();
        let mut app = self.append_buf.lock().unwrap();
        app.next_lsn = next_lsn.0.max(1);
        let last = next_lsn.0.saturating_sub(1);
        file_state.written_lsn = last;
        file_state.synced_lsn = last;
        file_state.written_unsynced_commits = 0;
        self.flushed_lsn.store(last, Ordering::Release);
        self.durable_lsn.store(last, Ordering::Release);
    }

    /// The first LSN of the log. What has an older one is not in it. Until opening the database has
    /// called [`Self::set_log_start`], that is everything.
    #[inline]
    pub(crate) fn log_start(&self) -> Lsn {
        Lsn(self.log_start.load(Ordering::Acquire))
    }

    pub(crate) fn set_log_start(&self, lsn: Lsn) {
        self.log_start.store(lsn.0, Ordering::Release);
    }

    pub fn current_lsn(&self) -> Lsn {
        let app = self.append_buf.lock().unwrap();
        Lsn(app.next_lsn.saturating_sub(1))
    }

    pub fn flushed_lsn(&self) -> Lsn {
        Lsn(self.flushed_lsn.load(Ordering::Acquire))
    }

    pub fn durable_lsn(&self) -> Lsn {
        Lsn(self.durable_lsn.load(Ordering::Acquire))
    }

    /// Append a record to the WAL buffer and return its assigned monotonic `Lsn`.
    /// Buffering can proceed during `fdatasync`. If the buffer has reached its limit, it is
    /// written first, which waits for the file lock if a sync is in progress.
    ///
    /// An error means that the record is not in the log and will not get there. So the caller must
    /// not have changed anything yet that the record describes, or call [`Self::make_room`] before
    /// the change and [`Self::append_buffered`] after it.
    pub fn append(&self, txn_id: TxnId, record: WalRecord) -> Result<Lsn> {
        self.make_room()?;
        self.append_buffered(txn_id, record)
    }

    /// Write the buffer to the OS page cache if it has reached its limit, without forcing a
    /// premature mid-transaction `fdatasync`. Fails if the log cannot be used anymore because a sync
    /// has failed.
    pub(crate) fn make_room(&self) -> Result<()> {
        self.syncs.check()?;
        if self.buffer_full.load(Ordering::Acquire) {
            self.flush_write_only(self.current_lsn())?;
        }
        Ok(())
    }

    /// Append without I/O, for a caller that has already changed what the record describes, or
    /// that needs an unambiguous point at which a change counts as made. Unless
    /// [`Self::make_room`] was called or a flush follows, the buffer can grow beyond its limit. If
    /// that flush fails, the record stays queued, so the caller must keep its change.
    ///
    /// An unencodable record is rejected without mutating any append-buffer state (no LSN is
    /// consumed and `pending` is unchanged), so the call is atomic and leaves no LSN gap.
    pub(crate) fn append_buffered(&self, txn_id: TxnId, record: WalRecord) -> Result<Lsn> {
        self.buffer_records(txn_id, std::iter::once(&record))
            .map(|(lsn, _)| lsn)
    }

    /// Atomically buffer a sequence of records under one `append_buf` acquisition and return
    /// the last assigned `Lsn`. An empty `records` slice is an error (R43).
    ///
    /// There is no LSN that honestly describes "nothing was appended": returning `Lsn::ZERO` is
    /// indistinguishable from a real LSN, so a caller that fed the result to
    /// [`Self::flush_up_to`] would believe it had made durable records that were never written.
    pub(crate) fn append_batch_buffered(
        &self,
        txn_id: TxnId,
        records: &[WalRecord],
    ) -> Result<Lsn> {
        if records.is_empty() {
            return Err(Error::Unsupported(
                "WAL batch append requires at least one record; an empty batch has no LSN to \
                 report and cannot be made durable"
                    .into(),
            ));
        }
        self.buffer_records(txn_id, records.iter())
            .map(|(lsn, _)| lsn)
    }

    /// [`Self::append`] for a sequence of records under one `append_buf` acquisition, returning
    /// the last assigned `Lsn`. An empty `records` slice is an error (R43): see
    /// [`Self::append_batch_buffered`].
    pub fn append_batch(&self, txn_id: TxnId, records: &[WalRecord]) -> Result<Lsn> {
        self.make_room()?;
        self.append_batch_buffered(txn_id, records)
    }

    /// Buffer a record sequence under one `append_buf` acquisition, without any I/O. An encode
    /// failure restores `next_lsn`, `pending` and `pending_commits` to their entry values, so the
    /// whole sequence is either buffered or not at all, and a rejected one consumes no LSN and
    /// leaves no gap for recovery to trip over.
    ///
    /// Returns the last LSN, and once more if the buffer has reached its limit.
    fn buffer_records<'a>(
        &self,
        txn_id: TxnId,
        records: impl Iterator<Item = &'a WalRecord>,
    ) -> Result<(Lsn, Option<Lsn>)> {
        let mut app = self.append_buf.lock().unwrap();
        let entry_next_lsn = app.next_lsn;
        let entry_pending_len = app.pending.len();
        let entry_pending_commits = app.pending_commits;
        for record in records {
            let lsn = Lsn(app.next_lsn);
            app.next_lsn += 1;
            let start = app.pending.len();
            if let Err(err) = encode_wal_frame(lsn, txn_id, record, &mut app.pending) {
                app.next_lsn = entry_next_lsn;
                app.pending.truncate(entry_pending_len);
                app.pending_commits = entry_pending_commits;
                return Err(err);
            }
            let bytes = app.pending.len() - start;
            if let Some(sizes) = &mut app.sizes {
                let (count, total) = sizes.entry(record.type_name()).or_default();
                *count += 1;
                *total += bytes as u64;
            }
            if matches!(record, WalRecord::TxnCommit { .. }) {
                app.pending_commits += 1;
            }
        }
        self.count(app.pending.len() - entry_pending_len);
        self.records_appended
            .fetch_add(app.next_lsn - entry_next_lsn, Ordering::Relaxed);
        let last_lsn = Lsn(app.next_lsn - 1);
        let target = self.note_pending(&app).then_some(last_lsn);
        Ok((last_lsn, target))
    }

    /// Update [`Self::buffer_full`] after a change of `pending`.
    fn note_pending(&self, app: &AppendState) -> bool {
        let full = app.pending.len() >= self.group_commit.auto_flush_bytes.max(4096);
        self.buffer_full.store(full, Ordering::Release);
        full
    }

    /// Buffer `records` followed by `tail` under **one** `append_buf` acquisition, encoding
    /// `records` *by reference* so a commit does not deep-clone every pre-encoded
    /// `LogicalDeltaChunk` payload just to push a `TxnCommit` behind them (F-018).
    ///
    /// Buffering only: this performs no I/O at all. The returned `Option<Lsn>` is the auto-spill
    /// target, which the caller must hand to [`Self::flush_write_only`] *after* releasing
    /// whatever lock it buffered under, so Stage 1's `commit_assign_lock` hold time stays
    /// independent of transaction size.
    pub(crate) fn buffer_batch_with_tail(
        &self,
        txn_id: TxnId,
        records: &[WalRecord],
        tail: WalRecord,
    ) -> Result<(Lsn, Option<Lsn>)> {
        self.buffer_records(txn_id, records.iter().chain(std::iter::once(&tail)))
    }

    /// Ensure all records up to and including `target` are written (and fsynced if enabled).
    pub fn flush_up_to(&self, target: Lsn) -> Result<()> {
        self.flush_to(target, self.sync_on_flush)
    }

    /// Enforce WAL durability before a data page can reach disk.
    pub(crate) fn sync_up_to(&self, target: Lsn) -> Result<()> {
        self.flush_to(target, true)
    }

    fn flush_to(&self, target: Lsn, sync: bool) -> Result<()> {
        if target == Lsn::ZERO {
            return Ok(());
        }
        if !sync {
            return self.flush_write_only(target);
        }
        self.sync_up_to_impl(target)
    }

    /// Write a commit without waiting until it is durable. Call this before the commit is
    /// published, so that whoever sees the commit also finds it in [`Self::sync_commits`].
    pub(crate) fn flush_commit_unsynced(&self, commit: Lsn) -> Result<()> {
        self.unsynced_commit.fetch_max(commit.0, Ordering::AcqRel);
        self.flush_write_only(commit)
    }

    /// Whether a published commit may not be durable yet.
    pub(crate) fn has_unsynced_commits(&self) -> bool {
        let commit = Lsn(self.unsynced_commit.load(Ordering::Acquire));
        !self.sync_on_flush || (commit > Lsn::ZERO && !self.is_durable(commit))
    }

    /// Make every commit that the caller can see durable. Needed before anything that outlives a
    /// power loss refers to it. Costs nothing if every commit waited for its own sync.
    pub(crate) fn sync_commits(&self) -> Result<()> {
        if !self.has_unsynced_commits() {
            Ok(())
        } else if self.sync_on_flush {
            self.sync_up_to(Lsn(self.unsynced_commit.load(Ordering::Acquire)))
        } else {
            self.flush_sync().map(|_| ())
        }
    }

    pub(crate) fn flush_write_only(&self, target: Lsn) -> Result<()> {
        if self.flushed_lsn.load(Ordering::Acquire) >= target.0 {
            return Ok(());
        }
        self.with_file_lock(|file_state| {
            if file_state.written_lsn >= target.0 {
                return Ok(());
            }
            self.drain_and_write_locked(file_state)?;
            self.write_flushes.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn sync_up_to_impl(&self, target: Lsn) -> Result<()> {
        // Lock-free fast path: an earlier epoch already persisted `target`.
        if self.is_durable(target) {
            self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
            self.synced_waiters.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.syncs.check()?;

        if !self.group_commit.enabled {
            return self.with_file_lock(|file_state| {
                if self.is_durable(target) {
                    self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
                } else if let Err(err) = self.sync_epoch_io_locked(file_state, 1) {
                    self.sync_epoch_errors.fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                self.synced_waiters.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
        }

        let mut coord = self.sync_coord.lock().unwrap();
        if self.is_durable(target) {
            self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
            self.synced_waiters.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let mut next_error = Arc::clone(&coord.next_error);
        coord.waiting_syncers += 1;
        let max_batch = self.group_commit.max_batch_size.max(1);
        if coord.lingering && coord.waiting_syncers >= max_batch {
            self.sync_cv.notify_all();
        }

        loop {
            if let Some(err) = next_error.get() {
                if target > err.durable_through {
                    coord.waiting_syncers -= 1;
                    if err.sync_failed {
                        return Err(Error::RecoveryRequired(RecoveryCause::SyncFailed {
                            file: "wal.log".into(),
                            message: format!("WAL sync epoch {}: {}", err.epoch, err.message),
                        }));
                    }
                    return Err(std::io::Error::new(
                        err.kind,
                        format!("WAL sync epoch {}: {}", err.epoch, err.message),
                    )
                    .into());
                }
                next_error = Arc::clone(&coord.next_error);
            }
            if self.is_durable(target) {
                coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
                self.piggybacked_waiters.fetch_add(1, Ordering::Relaxed);
                self.synced_waiters.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            if !coord.leader_active {
                // Elect this thread as the epoch leader.
                coord.leader_active = true;
                if self.group_commit.max_delay_us > 0
                    && coord.waiting_syncers < max_batch
                    && (coord.waiting_syncers > 1 || self.current_lsn() > target)
                {
                    coord.lingering = true;
                    let deadline =
                        Instant::now() + Duration::from_micros(self.group_commit.max_delay_us);
                    while coord.waiting_syncers < max_batch {
                        let Some(remaining) = deadline.checked_duration_since(Instant::now())
                        else {
                            break;
                        };
                        let (next_coord, wait_res) =
                            self.sync_cv.wait_timeout(coord, remaining).unwrap();
                        coord = next_coord;
                        if wait_res.timed_out() {
                            break;
                        }
                    }
                    coord.lingering = false;
                }
                let waiters_in_epoch = coord.waiting_syncers as u64;
                let mut leader_guard = LeaderGuard {
                    wal: self,
                    finished: false,
                };
                drop(coord);

                let io_res = self.sync_epoch_io(waiters_in_epoch);
                leader_guard.finish(&io_res);
                if io_res.is_ok() {
                    self.synced_waiters.fetch_add(1, Ordering::Relaxed);
                }
                return io_res.map(|_| ());
            }

            // Another thread is leading the current sync epoch; wait for it to complete.
            coord = self.sync_cv.wait(coord).unwrap();
        }
    }

    fn sync_epoch_io(&self, waiters_in_epoch: u64) -> Result<Lsn> {
        self.with_file_lock(|file_state| self.sync_epoch_io_locked(file_state, waiters_in_epoch))
    }

    fn with_file_lock<T>(&self, io: impl FnOnce(&mut WalFileState) -> T) -> T {
        let mut file_state = self.io_file.lock().unwrap();
        // The write helper restores an interrupted drain. Only tests let a sync unwind, before it
        // begins, so the written prefix stays available for retry. Release the file lock before
        // the leader unwinds and notifies followers.
        let result = catch_unwind(AssertUnwindSafe(|| io(&mut file_state)));
        drop(file_state);
        result.unwrap_or_else(|payload| resume_unwind(payload))
    }

    pub(crate) fn is_durable(&self, target: Lsn) -> bool {
        self.durable_lsn.load(Ordering::Acquire) >= target.0
            && !self.dir_sync_pending.load(Ordering::Acquire)
    }

    fn sync_epoch_io_locked(
        &self,
        file_state: &mut WalFileState,
        waiters_in_epoch: u64,
    ) -> Result<Lsn> {
        self.drain_and_write_locked(file_state)?;
        if file_state.synced_lsn < file_state.written_lsn {
            self.syncs.run("wal.log", || {
                #[cfg(test)]
                {
                    let hook = self.test_sync_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook()?;
                    }
                }
                file_state.file.sync_data()
            })?;
            #[cfg(test)]
            self.observe(IoEvent::LogSynced);
            // Nobody else writes while this holds the file.
            let written = self.bytes_written.load(Ordering::Relaxed);
            self.bytes_synced.fetch_max(written, Ordering::Relaxed);
            let synced = file_state.written_lsn;
            let commits = file_state.written_unsynced_commits;
            file_state.synced_lsn = synced;
            file_state.written_unsynced_commits = 0;
            self.sync_epochs.fetch_add(1, Ordering::Relaxed);
            self.synced_commits.fetch_add(commits, Ordering::Relaxed);
            self.max_commits_per_sync
                .fetch_max(commits, Ordering::Relaxed);
            self.max_waiters_per_sync
                .fetch_max(waiters_in_epoch, Ordering::Relaxed);
        }
        self.publish_durable_lsn(file_state)?;
        Ok(Lsn(file_state.synced_lsn))
    }

    fn publish_durable_lsn(&self, file_state: &mut WalFileState) -> Result<()> {
        let directory_was_pending = if let Some(directory) = &file_state.pending_dir_sync {
            self.syncs.run("the directory of wal.log", || {
                #[cfg(test)]
                {
                    let hook = self.test_directory_sync_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook()?;
                    }
                }
                directory.sync_all()
            })?;
            file_state.pending_dir_sync = None;
            true
        } else {
            false
        };
        self.durable_lsn
            .fetch_max(file_state.synced_lsn, Ordering::Release);
        if directory_was_pending {
            self.dir_sync_pending.store(false, Ordering::Release);
        }
        Ok(())
    }

    /// Drain currently buffered WAL frames under a brief `append_buf` lock and write them
    /// sequentially to `wal.log` while `append_buf` remains unlocked for concurrent appenders.
    fn drain_and_write_locked(&self, file_state: &mut WalFileState) -> Result<Lsn> {
        self.syncs.check()?;
        Self::repair_write_cursor(file_state)?;
        let start = file_state.file.stream_position()?;
        let (mut write_buf, drained_lsn, drained_commits) = {
            let mut app = self.append_buf.lock().unwrap();
            let drained_lsn = Lsn(app.next_lsn.saturating_sub(1));
            if app.pending.is_empty() {
                return Ok(Lsn(file_state.written_lsn));
            }
            let mut buf = std::mem::take(&mut app.spare);
            buf.clear();
            std::mem::swap(&mut app.pending, &mut buf);
            let commits = app.pending_commits;
            app.pending_commits = 0;
            self.note_pending(&app);
            (buf, drained_lsn, commits)
        };

        let write_res = catch_unwind(AssertUnwindSafe(|| {
            self.write_buf_to_file(&mut file_state.file, &write_buf)
        }));
        if !matches!(write_res, Ok(Ok(()))) {
            file_state.repair_offset = Some(start);
            let repair = Self::repair_write_cursor(file_state);
            // Restore the failed batch ahead of any frames appended while `write_all` ran.
            let mut app = self.append_buf.lock().unwrap();
            if !app.pending.is_empty() {
                write_buf.extend_from_slice(&app.pending);
            }
            std::mem::swap(&mut app.pending, &mut write_buf);
            app.pending_commits += drained_commits;
            self.note_pending(&app);
            drop(app);
            let write_err = write_res
                .unwrap_or_else(|payload| resume_unwind(payload))
                .unwrap_err();
            repair?;
            return Err(write_err.into());
        }

        let written_bytes = write_buf.len() as u64;
        file_state.written_lsn = file_state.written_lsn.max(drained_lsn.0);
        file_state.written_unsynced_commits += drained_commits;
        self.flushed_lsn.fetch_max(drained_lsn.0, Ordering::Release);
        self.bytes_written
            .fetch_add(written_bytes, Ordering::Relaxed);

        write_buf.clear();
        if write_buf.capacity() > MAX_RETAINED_SPARE_CAP {
            write_buf.shrink_to(MAX_RETAINED_SPARE_CAP);
        }
        // The I/O lock serializes drains, so this is the only spare in flight.
        let mut app = self.append_buf.lock().unwrap();
        if app.spare.capacity() < write_buf.capacity() {
            app.spare = write_buf;
        }

        Ok(Lsn(file_state.written_lsn))
    }

    fn repair_write_cursor(file_state: &mut WalFileState) -> std::io::Result<()> {
        if let Some(start) = file_state.repair_offset {
            file_state.file.set_len(start)?;
            file_state.file.seek(SeekFrom::Start(start))?;
            file_state.repair_offset = None;
        }
        Ok(())
    }

    fn write_buf_to_file(&self, file: &mut File, buf: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let hook = self.test_write_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        file.write_all(buf)?;
        #[cfg(test)]
        self.observe(IoEvent::LogWritten);
        Ok(())
    }

    #[cfg(test)]
    fn observe(&self, event: IoEvent) {
        crate::storage::disk::observe(&self.test_observer, event);
    }

    /// Force flush and fsync of all currently buffered WAL records.
    pub fn flush_sync(&self) -> Result<Lsn> {
        let target = self.current_lsn();
        if target > Lsn::ZERO {
            self.sync_up_to_impl(target)?;
            return Ok(target);
        }
        Ok(Lsn::ZERO)
    }

    /// Make the log durable up to now without keeping others from writing to it meanwhile. Records
    /// written since the last sync can take long, and a sync in [`Self::flush_sync`] blocks even
    /// commits that do not wait for theirs.
    ///
    /// `durable_lsn` stays as it is, so whoever needs it syncs again, which is then short. That
    /// also makes it harmless if a checkpoint replaces the file meanwhile.
    pub(crate) fn sync_without_blocking(&self) -> Result<()> {
        self.flush_write_only(self.current_lsn())?;
        let written = self.bytes_written.load(Ordering::Relaxed);
        let file = File::open(&self.path)?;
        self.syncs.run("wal.log", || file.sync_data())?;
        #[cfg(test)]
        self.observe(IoEvent::LogSynced);
        self.bytes_synced.fetch_max(written, Ordering::Relaxed);
        Ok(())
    }

    /// About how much a sync would have to write to disk now.
    pub(crate) fn unsynced_bytes(&self) -> u64 {
        let written = self.bytes_written.load(Ordering::Relaxed);
        written.saturating_sub(self.bytes_synced.load(Ordering::Relaxed))
    }

    /// Stream the valid frames of `wal.log` one at a time. See [`WalFrameIter`].
    pub fn frame_iter(&self) -> Result<WalFrameIter> {
        WalFrameIter::open(&self.path)
    }

    /// Collect all valid WAL frames, stopping gracefully at any torn/corrupted tail.
    /// Returns `(frames, valid_byte_len, had_corrupt_tail)`.
    ///
    /// Holds every decoded frame in memory; recovery uses [`Self::frame_iter`] instead.
    pub fn read_all_frames(&self) -> Result<(Vec<WalFrame>, u64, bool)> {
        let mut iter = self.frame_iter()?;
        let mut frames = Vec::new();
        while let Some(frame) = iter.next_frame()? {
            frames.push(frame);
        }
        Ok((frames, iter.valid_len(), iter.had_corrupt_tail()))
    }

    /// Replace the log by a copy of its first `valid_len` bytes that is certain to be on disk.
    /// Recovery calls this before it uses what it has read: after a failed sync, only the page cache
    /// may have it, and another sync would not write it. See [`Syncs`].
    pub(crate) fn renew(&self, valid_len: u64) -> Result<()> {
        let mut file_state = self.io_file.lock().unwrap();
        self.remove_abandoned_replacements()?;
        let source = File::open(&self.path)?;
        let copy = |to: &File| copy_bytes(&source, to, 0..valid_len);
        match self.replace_file(&mut file_state, |new| copy(new)) {
            // Give the page cache the same bytes again, which makes it write them. That needs no
            // space, so a database on a full disk can still be opened.
            Err(Error::Io(err))
                if matches!(
                    err.kind(),
                    ErrorKind::StorageFull | ErrorKind::QuotaExceeded
                ) =>
            {
                let file = &file_state.file;
                file.set_len(valid_len)?;
                copy(file)?;
                self.syncs.run("wal.log", || file.sync_data())?;
            }
            replaced => drop(replaced?),
        }
        file_state.file.seek(SeekFrom::End(0))?;
        self.publish_durable_lsn(&mut file_state)?;
        if let Some(usage) = self.usage.get() {
            let pending = self.append_buf.lock().unwrap().pending.len();
            usage.set_log(valid_len + pending as u64);
        }
        Ok(())
    }

    fn directory(&self) -> &Path {
        let parent = self.path.parent();
        parent
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    }

    /// Delete what a crash during [`Self::replace_file`] has left.
    fn remove_abandoned_replacements(&self) -> Result<()> {
        let prefix = self.path.with_extension("checkpoint.");
        let prefix = prefix.file_name().unwrap_or_default().as_encoded_bytes();
        for entry in std::fs::read_dir(self.directory())? {
            let entry = entry?;
            if entry.file_name().as_encoded_bytes().starts_with(prefix) {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    /// Put a new file in place of the log, with what `write` writes to it, and return the old one.
    /// It is synced, but its name is not yet: [`Self::publish_durable_lsn`] has to follow. An error
    /// changes nothing, not even if it is one of the sync, because nobody relies on the new file.
    fn replace_file(
        &self,
        file_state: &mut WalFileState,
        write: impl FnOnce(&mut File) -> std::io::Result<()>,
    ) -> Result<File> {
        self.syncs.check()?;
        let directory = File::open(self.directory())?;
        static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);
        let (temp_path, mut replacement) = loop {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path =
                self.path
                    .with_extension(format!("checkpoint.{}.{}", std::process::id(), id));
            match private_fs::create_new(&path) {
                Ok(file) => break (path, file),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err.into()),
            }
        };

        let install = (|| -> std::io::Result<()> {
            private_fs::keep_mode(&replacement, &self.path)?;
            write(&mut replacement)?;
            replacement.sync_all()
        })();
        if let Err(err) = install {
            let _ = std::fs::remove_file(&temp_path);
            return Err(err.into());
        }

        // Publish the flag before rename so a sync of an older LSN cannot bypass
        // a replacement whose directory entry still needs to reach disk.
        self.dir_sync_pending.store(true, Ordering::Release);
        if let Err(err) = std::fs::rename(&temp_path, &self.path) {
            self.dir_sync_pending.store(false, Ordering::Release);
            let _ = std::fs::remove_file(&temp_path);
            return Err(err.into());
        }
        #[cfg(test)]
        self.observe(IoEvent::LogReplaced);
        file_state.pending_dir_sync = Some(directory);
        Ok(std::mem::replace(&mut file_state.file, replacement))
    }

    /// Atomically replace the fully flushed WAL with the checkpoint and its meta page backup.
    ///
    /// Also returns the old file. Closing it gives its space back to the file system, which takes
    /// long for a large one, so the caller should let commits go on first.
    pub(crate) fn reset_with_checkpoint(
        &self,
        checkpoint_record: WalRecord,
        meta_image: Vec<u8>,
        free: Option<WalRecord>,
    ) -> Result<(Lsn, File)> {
        let mut file_state = self.io_file.lock().unwrap();
        let mut app = self.append_buf.lock().unwrap();
        if !app.pending.is_empty() || !self.is_durable(Lsn(file_state.written_lsn)) {
            return Err(Error::InvalidConfig(
                "checkpoint replacement requires a flushed WAL".into(),
            ));
        }
        let lsn = Lsn(app.next_lsn);
        let mut frame_bytes = Vec::new();
        encode_wal_frame(lsn, TxnId::NONE, &checkpoint_record, &mut frame_bytes)?;
        let meta_lsn = Lsn(lsn.0 + 1);
        encode_wal_frame(
            meta_lsn,
            TxnId::NONE,
            &WalRecord::PageImage {
                page_id: PageId::META,
                image: meta_image,
            },
            &mut frame_bytes,
        )?;

        let mut last_lsn = meta_lsn;
        if let Some(free) = &free {
            last_lsn.0 += 1;
            encode_wal_frame(last_lsn, TxnId::NONE, free, &mut frame_bytes)?;
        }

        let old = self.replace_file(&mut file_state, |new| new.write_all(&frame_bytes))?;
        self.records_appended
            .fetch_add(last_lsn.0 + 1 - lsn.0, Ordering::Relaxed);
        self.bytes_written
            .fetch_add(frame_bytes.len() as u64, Ordering::Relaxed);
        self.set_log_start(lsn);
        // The replacement file was synced before rename; only its directory is pending.
        file_state.written_lsn = last_lsn.0;
        file_state.synced_lsn = last_lsn.0;
        file_state.written_unsynced_commits = 0;
        app.next_lsn = last_lsn.0 + 1;
        if let Some(usage) = self.usage.get() {
            // Nothing is pending.
            usage.set_log(frame_bytes.len() as u64);
        }
        self.flushed_lsn.fetch_max(last_lsn.0, Ordering::Release);
        drop(app);
        self.publish_durable_lsn(&mut file_state)?;
        Ok((lsn, old))
    }

    /// Read WAL file frames from a path without modifying it (used by `pax-inspect`).
    pub fn inspect_file(path: impl AsRef<Path>) -> Result<WalInspection> {
        let mut iter = WalFrameIter::open(path)?;
        let mut frames = Vec::new();
        while let Some(frame) = iter.next_frame()? {
            frames.push(frame);
        }
        Ok((frames, iter.tail_error().cloned()))
    }
}

/// Valid frames and the optional offset and reason for a damaged tail.
pub type WalInspection = (Vec<WalFrame>, Option<(u64, String)>);

/// Read-buffer size for [`WalFrameIter`].
const WAL_READ_BUFFER_BYTES: usize = 64 * 1024;

/// Streaming reader over the valid prefix of a `wal.log` file.
///
/// Holds a fixed read buffer plus the bytes of one frame, so recovery memory does not grow with
/// the size of the log (`e82b170/F-043`). A torn or corrupt frame ends the stream like the end
/// of the file does: [`Self::next_frame`] returns `Ok(None)`, [`Self::valid_len`] is the offset
/// of the first invalid byte and [`Self::tail_error`] describes it. I/O errors are returned.
pub struct WalFrameIter {
    reader: std::io::BufReader<File>,
    file_len: u64,
    offset: u64,
    payload: Vec<u8>,
    tail_error: Option<(u64, String)>,
    finished: bool,
}

impl WalFrameIter {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new().read(true).open(path)?;
        let file_len = file.metadata()?.len();
        Ok(Self {
            reader: std::io::BufReader::with_capacity(WAL_READ_BUFFER_BYTES, file),
            file_len,
            offset: 0,
            payload: Vec::new(),
            tail_error: None,
            finished: false,
        })
    }

    /// Byte length of the valid prefix read so far (the whole valid prefix once the stream ended).
    #[inline]
    pub fn valid_len(&self) -> u64 {
        self.offset
    }

    /// Offset and description of the torn or corrupt frame that ended the stream, if any.
    #[inline]
    pub fn tail_error(&self) -> Option<&(u64, String)> {
        self.tail_error.as_ref()
    }

    #[inline]
    pub fn had_corrupt_tail(&self) -> bool {
        self.tail_error.is_some()
    }

    /// Decode the next frame, or return `Ok(None)` at the end of the valid prefix.
    pub fn next_frame(&mut self) -> Result<Option<WalFrame>> {
        if self.finished || self.offset >= self.file_len {
            self.finished = true;
            return Ok(None);
        }
        let at = self.offset;
        let remaining = self.file_len - at;
        let mut header = [0u8; WAL_FRAME_HEADER_SIZE];
        let header_len = remaining.min(WAL_FRAME_HEADER_SIZE as u64) as usize;
        self.reader.read_exact(&mut header[..header_len])?;
        let parsed = match decode_wal_frame_header(&header[..header_len], at) {
            Ok(parsed) => parsed,
            Err(err) => return Ok(self.end_with(at, err)),
        };
        let payload_len = parsed.payload_len();
        let have = remaining - WAL_FRAME_HEADER_SIZE as u64;
        if payload_len as u64 > have {
            // Checked against the file length before allocating: a corrupt length field must
            // not turn into a multi-gigabyte buffer.
            return Ok(self.end_with(at, truncated_wal_payload(at, payload_len, have as usize)));
        }
        self.payload.clear();
        self.payload.resize(payload_len, 0);
        self.reader.read_exact(&mut self.payload)?;
        let frame = match decode_wal_frame_body(&header, &parsed, &self.payload, at) {
            Ok(frame) => frame,
            Err(err) => return Ok(self.end_with(at, err)),
        };
        // Keep the reusable buffer from pinning one unusually large frame for the whole pass.
        if self.payload.capacity() > 4 * WAL_READ_BUFFER_BYTES {
            self.payload = Vec::new();
        }
        self.offset = at + (WAL_FRAME_HEADER_SIZE + payload_len) as u64;
        Ok(Some(frame))
    }

    /// Decode the frame starting at `offset`, a position an earlier pass returned as
    /// [`WalFrame::byte_offset`]. Later calls to [`Self::next_frame`] continue after it.
    pub fn frame_at(&mut self, offset: u64) -> Result<WalFrame> {
        self.reader.seek(SeekFrom::Start(offset))?;
        self.offset = offset;
        self.finished = false;
        self.tail_error = None;
        self.next_frame()?.ok_or_else(|| Error::CorruptWal {
            offset,
            reason: "WAL frame vanished between recovery passes".into(),
        })
    }

    fn end_with(&mut self, at: u64, err: Error) -> Option<WalFrame> {
        self.finished = true;
        self.offset = at;
        self.tail_error = Some((at, err.to_string()));
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::sync::{Arc, Barrier};
    use std::thread;

    fn temp_wal_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fdb_wal_gc_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A4 (`e82b170/F-043`): `WalFrameIter` reads one frame at a time through a bounded buffer.
    /// A corrupt tail header announcing a 4 GiB payload is rejected against the file length
    /// before anything is allocated, and the valid prefix is returned in order.
    #[test]
    fn frame_iter_streams_frames_and_rejects_an_oversized_tail_without_allocating_it() {
        let dir = temp_wal_dir("frame_iter_stream");
        let path = dir.join("wal.log");
        {
            let wal = WalManager::open_or_create(path.clone(), true).unwrap();
            for t in 1..=200u64 {
                wal.append(
                    TxnId(t),
                    WalRecord::PageImage {
                        page_id: PageId(t as u32),
                        image: vec![t as u8; 16 * 1024],
                    },
                )
                .unwrap();
            }
            wal.flush_sync().unwrap();
        }
        let valid_len = std::fs::metadata(&path).unwrap().len();
        assert!(valid_len > 3 * 1024 * 1024);
        {
            use std::io::Write;
            let bytes = std::fs::read(&path).unwrap();
            let mut header = bytes[..WAL_FRAME_HEADER_SIZE].to_vec();
            header[28..32].copy_from_slice(&u32::MAX.to_le_bytes());
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&header).unwrap();
        }

        let mut iter = WalFrameIter::open(&path).unwrap();
        let mut count = 0u64;
        let mut max_capacity = 0usize;
        while let Some(frame) = iter.next_frame().unwrap() {
            count += 1;
            assert_eq!(frame.txn_id, TxnId(count));
            max_capacity = max_capacity.max(iter.payload.capacity());
        }
        assert_eq!(count, 200);
        assert_eq!(iter.valid_len(), valid_len);
        assert!(iter.had_corrupt_tail());
        assert!(
            max_capacity <= 4 * WAL_READ_BUFFER_BYTES,
            "the iterator buffered {max_capacity} bytes for 16 KiB frames"
        );
        let frame = iter.frame_at(0).unwrap();
        assert_eq!(frame.txn_id, TxnId(1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn wait_for_syncers(wal: &WalManager, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while wal.sync_coord.lock().unwrap().waiting_syncers < count {
            assert!(Instant::now() < deadline, "WAL waiters did not queue");
            thread::yield_now();
        }
    }

    /// R43 atomicity: a record the frame encoder rejects must roll back *every* piece of
    /// `append_buf` state it touched, so the rejected batch consumes no LSN (no gap for recovery
    /// to trip over), leaves no partial frame in `pending`, and does not inflate
    /// `pending_commits`.
    #[test]
    fn buffer_records_rolls_back_lsn_pending_and_commits_on_an_encode_failure() {
        let dir = temp_wal_dir("encode_rollback");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let txn_id = TxnId(9);
        wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();

        let (entry_next_lsn, entry_pending, entry_commits) = {
            let app = wal.append_buf.lock().unwrap();
            (app.next_lsn, app.pending.clone(), app.pending_commits)
        };
        let entry_records_appended = wal.records_appended.load(Ordering::Relaxed);

        // The second record of the batch cannot be encoded; the third would have bumped
        // `pending_commits`.
        crate::wal::record::set_test_max_frame_payload_len(256);
        let batch = [
            WalRecord::TxnAbort { txn_id },
            WalRecord::LogicalDeltaChunk {
                seq: 0,
                is_last: true,
                payload: vec![0x5A; 4096],
            },
            WalRecord::TxnCommit {
                txn_id,
                commit_ts: 42,
            },
        ];
        let err = wal.append_batch(txn_id, &batch).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)), "{err:?}");

        {
            let app = wal.append_buf.lock().unwrap();
            assert_eq!(
                app.next_lsn, entry_next_lsn,
                "rejected batch consumed an LSN"
            );
            assert_eq!(app.pending, entry_pending, "pending buffer was mutated");
            assert_eq!(app.pending_commits, entry_commits);
        }
        assert_eq!(
            wal.records_appended.load(Ordering::Relaxed),
            entry_records_appended
        );

        // No LSN gap: the next successful append takes exactly the LSN the failed batch would
        // have consumed, and the whole log still flushes and decodes cleanly.
        crate::wal::record::set_test_max_frame_payload_len(u32::MAX as usize);
        let next = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        assert_eq!(next, Lsn(entry_next_lsn));
        wal.flush_sync().unwrap();
        drop(wal);

        let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
        assert!(tail.is_none());
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1].lsn, Lsn(entry_next_lsn));
        assert!(!frames.iter().any(|f| matches!(
            f.record,
            WalRecord::TxnCommit { .. } | WalRecord::LogicalDeltaChunk { .. }
        )));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-018: the borrow-based Stage 1 entry point must keep `buffer_records`' all-or-nothing
    /// contract exactly. A record the frame encoder rejects -- whether it is one of the borrowed
    /// `records` or the `tail` itself -- must roll back every piece of `append_buf` state the
    /// call touched, so the rejected append consumes no LSN (no gap for recovery to trip over),
    /// leaves no partial frame in `pending`, does not inflate `pending_commits`, and does not
    /// inflate `records_appended`.
    #[test]
    fn buffer_batch_with_tail_rolls_back_lsn_pending_and_commits_on_an_encode_failure() {
        let dir = temp_wal_dir("tail_encode_rollback");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let txn_id = TxnId(11);
        wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();

        let snapshot = |wal: &WalManager| {
            let app = wal.append_buf.lock().unwrap();
            (
                app.next_lsn,
                app.pending.clone(),
                app.pending_commits,
                wal.records_appended.load(Ordering::Relaxed),
            )
        };
        let (entry_next_lsn, entry_pending, entry_commits, entry_records) = snapshot(&wal);

        crate::wal::record::set_test_max_frame_payload_len(256);
        let commit_tail = WalRecord::TxnCommit {
            txn_id,
            commit_ts: 77,
        };

        // Case 1: a borrowed chunk cannot be encoded. The `TxnCommit` tail behind it would have
        // bumped `pending_commits`.
        let chunks = [
            WalRecord::LogicalDeltaChunk {
                seq: 0,
                is_last: false,
                payload: vec![0x11; 8],
            },
            WalRecord::LogicalDeltaChunk {
                seq: 1,
                is_last: true,
                payload: vec![0x5A; 4096],
            },
        ];
        let err = wal
            .buffer_batch_with_tail(txn_id, &chunks, commit_tail.clone())
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)), "{err:?}");
        assert_eq!(
            snapshot(&wal),
            (
                entry_next_lsn,
                entry_pending.clone(),
                entry_commits,
                entry_records
            ),
            "a rejected chunk left append-buffer state mutated"
        );

        // Case 2: every borrowed chunk encodes but the tail does not. The already-encoded
        // prefix must be truncated away just the same.
        let big_tail = WalRecord::LogicalDeltaChunk {
            seq: 2,
            is_last: true,
            payload: vec![0x33; 4096],
        };
        let small = [WalRecord::LogicalDeltaChunk {
            seq: 0,
            is_last: true,
            payload: vec![0x22; 8],
        }];
        let err = wal
            .buffer_batch_with_tail(txn_id, &small, big_tail)
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)), "{err:?}");
        assert_eq!(
            snapshot(&wal),
            (entry_next_lsn, entry_pending, entry_commits, entry_records),
            "a rejected tail left the encoded prefix behind"
        );

        // No LSN gap, and a successful call accounts for `records.len() + 1`.
        crate::wal::record::set_test_max_frame_payload_len(u32::MAX as usize);
        let (last, _spill) = wal
            .buffer_batch_with_tail(txn_id, &small, commit_tail)
            .unwrap();
        assert_eq!(last, Lsn(entry_next_lsn + 1));
        {
            let app = wal.append_buf.lock().unwrap();
            assert_eq!(app.next_lsn, entry_next_lsn + 2);
            assert_eq!(app.pending_commits, entry_commits + 1);
        }
        assert_eq!(
            wal.records_appended.load(Ordering::Relaxed),
            entry_records + 2
        );

        wal.flush_sync().unwrap();
        drop(wal);
        let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
        assert!(tail.is_none());
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[1].lsn, Lsn(entry_next_lsn));
        assert!(matches!(
            frames[1].record,
            WalRecord::LogicalDeltaChunk { seq: 0, .. }
        ));
        assert!(matches!(frames[2].record, WalRecord::TxnCommit { .. }));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// F-041 (R43): an empty batch must be rejected rather than reported as `Ok(Lsn::ZERO)`.
    /// `Lsn::ZERO` is a real, reachable LSN, so a caller handing it to `flush_up_to` would
    /// believe it had achieved durability for records that were never appended. The rejection
    /// must also consume no LSN and leave the append buffer untouched.
    #[test]
    fn empty_batch_append_is_rejected_and_consumes_no_lsn() {
        let dir = temp_wal_dir("empty_batch");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let txn_id = TxnId(13);
        wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();

        let (entry_next_lsn, entry_pending, entry_commits) = {
            let app = wal.append_buf.lock().unwrap();
            (app.next_lsn, app.pending.clone(), app.pending_commits)
        };
        let entry_records = wal.records_appended.load(Ordering::Relaxed);

        for err in [
            wal.append_batch(txn_id, &[]).unwrap_err(),
            wal.append_batch_buffered(txn_id, &[]).unwrap_err(),
        ] {
            assert!(matches!(err, Error::Unsupported(_)), "{err:?}");
        }

        {
            let app = wal.append_buf.lock().unwrap();
            assert_eq!(
                app.next_lsn, entry_next_lsn,
                "an empty batch consumed an LSN"
            );
            assert_eq!(app.pending, entry_pending, "pending buffer was mutated");
            assert_eq!(app.pending_commits, entry_commits);
        }
        assert_eq!(wal.records_appended.load(Ordering::Relaxed), entry_records);

        // The next real append still takes the LSN the rejected batches did not consume.
        let next = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        assert_eq!(next, Lsn(entry_next_lsn));
        wal.flush_sync().unwrap();
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn oversized_drain_leaves_a_bounded_spare_for_the_next_swap() {
        let dir = temp_wal_dir("spare");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let lsn = wal
            .append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: PageId::META,
                    image: vec![0; MAX_RETAINED_SPARE_CAP * 2],
                },
            )
            .unwrap();
        wal.flush_up_to(lsn).unwrap();
        let spare = wal.append_buf.lock().unwrap().spare.capacity();
        assert_eq!(spare, MAX_RETAINED_SPARE_CAP);

        let txn_id = TxnId(1);
        let lsn = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        wal.flush_up_to(lsn).unwrap();
        assert_eq!(wal.append_buf.lock().unwrap().pending.capacity(), spare);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_full_buffer_is_written_in_order_and_not_synced_before_the_next_record() {
        let dir = temp_wal_dir("auto_spill");
        let wal = WalManager::open_or_create_with_config(
            dir.join("wal.log"),
            true,
            GroupCommitConfig {
                auto_flush_bytes: 4096,
                ..Default::default()
            },
        )
        .unwrap();
        let txn_id = TxnId(1);
        let first = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        let (entered, syncing) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let released = Mutex::new(released);
        *wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Ok(())
        }));
        let second = thread::scope(|scope| {
            let leader = scope.spawn(|| wal.flush_up_to(first).unwrap());
            syncing.recv_timeout(Duration::from_secs(5)).unwrap();
            // Fills the buffer, but does not wait for the sync.
            let large = wal
                .append(
                    TxnId::NONE,
                    WalRecord::PageImage {
                        page_id: PageId::META,
                        image: vec![0; 8192],
                    },
                )
                .unwrap();
            let next = scope.spawn(|| wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap());
            thread::sleep(Duration::from_millis(50));
            assert!(!next.is_finished());
            assert_eq!(
                wal.current_lsn(),
                large,
                "nothing is added before the write"
            );
            release.send(()).unwrap();
            leader.join().unwrap();
            assert_eq!(next.join().unwrap(), Lsn(large.0 + 1));
            large
        });
        let third = wal.current_lsn();
        assert_eq!(wal.durable_lsn(), first);
        assert_eq!(wal.flushed_lsn(), second);
        assert_eq!(wal.stats().write_flushes, 1);
        let (frames, _, corrupt) = wal.read_all_frames().unwrap();
        assert!(!corrupt);
        assert_eq!(
            frames.iter().map(|frame| frame.lsn).collect::<Vec<_>>(),
            [first, second]
        );
        wal.flush_up_to(third).unwrap();
        assert_eq!(wal.durable_lsn(), third);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn leader_unwind_notifies_followers_and_preserves_wal_for_retry() {
        for during_write in [true, false] {
            let dir = temp_wal_dir(if during_write {
                "panic_write"
            } else {
                "panic_sync"
            });
            let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
            let (entered, draining) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel();
            let released = Mutex::new(released);
            let hook = if during_write {
                &wal.test_write_hook
            } else {
                &wal.test_sync_hook
            };
            *hook.lock().unwrap() = Some(Box::new(move || {
                entered.send(()).unwrap();
                released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                panic!("injected epoch I/O panic");
            }));
            let txn_id = TxnId(1);
            let lsn = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
            thread::scope(|scope| {
                let leader = scope.spawn(|| wal.flush_up_to(lsn));
                draining.recv_timeout(Duration::from_secs(5)).unwrap();
                let follower = scope.spawn(|| wal.flush_up_to(lsn));
                wait_for_syncers(&wal, 2);
                release.send(()).unwrap();
                assert!(leader.join().is_err());
                assert!(matches!(
                    follower.join().unwrap(),
                    Err(Error::Io(err)) if err.to_string().contains("leader panicked")
                ));
            });
            assert_eq!(wal.durable_lsn(), Lsn::ZERO);
            assert_eq!(wal.stats().sync_epoch_errors, 1);
            wal.flush_up_to(lsn).unwrap();
            let (frames, _, corrupt) = wal.read_all_frames().unwrap();
            assert!(!corrupt);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].lsn, lsn);
            drop(wal);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn failed_epoch_reaches_post_drain_waiters_and_survives_retry() {
        let dir = temp_wal_dir("late_epoch_err");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let (entered, draining) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::sync_channel(0);
        let released = Mutex::new(released);
        *wal.test_write_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Err(std::io::Error::from(std::io::ErrorKind::WriteZero))
        }));
        let append = |id| {
            let txn_id = TxnId(id);
            wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap()
        };
        let first = append(1);
        thread::scope(|scope| {
            let leader = scope.spawn(|| wal.flush_up_to(first));
            draining.recv_timeout(Duration::from_secs(5)).unwrap();
            let later = append(2);
            let wal_ref = &wal;
            let follower = scope.spawn(move || wal_ref.flush_up_to(later));
            wait_for_syncers(&wal, 2);
            let subscription = Arc::clone(&wal.sync_coord.lock().unwrap().next_error);
            release.send(()).unwrap();
            for result in [leader.join().unwrap(), follower.join().unwrap()] {
                assert!(matches!(
                    result,
                    Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::WriteZero
                ));
            }
            assert_eq!(wal.durable_lsn(), Lsn::ZERO);
            wal.flush_up_to(later).unwrap();
            assert_eq!(wal.durable_lsn(), later);
            assert_eq!(subscription.get().unwrap().epoch, 1);
            assert_eq!(wal.stats().sync_epoch_errors, 1);
        });
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sync_of_old_lsn_fails_after_a_failed_checkpoint_directory_barrier() {
        for enabled in [true, false] {
            let dir = temp_wal_dir(if enabled { "dir_grouped" } else { "dir_serial" });
            let wal = WalManager::open_or_create_with_config(
                dir.join("wal.log"),
                true,
                GroupCommitConfig {
                    enabled,
                    ..Default::default()
                },
            )
            .unwrap();
            let old = wal
                .append(TxnId(1), WalRecord::TxnAbort { txn_id: TxnId(1) })
                .unwrap();
            wal.flush_up_to(old).unwrap();
            let checkpoint = WalRecord::Checkpoint {
                checkpoint_lsn: Lsn(old.0 + 1),
                next_txn_id: TxnId(2),
                next_commit_ts: 1,
                committed_head: 0,
                cdc_flushed_commit_ts: 0,
                settled_before: TxnId(1),
                committed_txns: vec![],
                aborted_txns: vec![TxnId(1)],
            };

            let before = wal.stats();
            let fail = || Err(std::io::Error::other("injected directory barrier failure"));
            *wal.test_directory_sync_hook.lock().unwrap() = Some(Box::new(fail));
            assert!(
                wal.reset_with_checkpoint(checkpoint, vec![0; 8192], None)
                    .is_err()
            );
            assert_eq!(wal.durable_lsn(), old);
            assert_eq!(wal.flushed_lsn(), Lsn(old.0 + 2));
            // Another sync could not tell whether the directory has the new log.
            for lsn in [old, Lsn(old.0 + 2)] {
                assert!(matches!(
                    wal.flush_up_to(lsn),
                    Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
                ));
            }
            assert_eq!(wal.durable_lsn(), old);
            let (frames, file_bytes, corrupt) = wal.read_all_frames().unwrap();
            assert_eq!(wal.stats().records_appended - before.records_appended, 2);
            assert_eq!(wal.stats().bytes_written - before.bytes_written, file_bytes);
            assert!(!corrupt);
            assert_eq!(frames.len(), 2);
            assert_eq!(frames[0].lsn, Lsn(old.0 + 1));
            assert_eq!(frames[1].lsn, Lsn(old.0 + 2));
            drop(wal);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn group_commit_batches_concurrent_syncs_and_keeps_lsns_intact() {
        let dir = temp_wal_dir("batch");
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let (entered, syncing) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let released = Mutex::new(released);
        *wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Ok(())
        }));
        let append = |id| {
            let txn_id = TxnId(id);
            wal.append(
                txn_id,
                WalRecord::TxnCommit {
                    txn_id,
                    commit_ts: id,
                },
            )
            .unwrap()
        };
        let first = append(1);
        let workers = 8;
        thread::scope(|scope| {
            scope.spawn(|| wal.flush_up_to(first).unwrap());
            syncing.recv_timeout(Duration::from_secs(5)).unwrap();
            for id in 2..=workers + 1 {
                let lsn = append(id);
                let wal = &wal;
                scope.spawn(move || {
                    wal.flush_up_to(lsn).unwrap();
                    assert!(wal.durable_lsn() >= lsn);
                });
            }
            wait_for_syncers(&wal, workers as usize + 1);
            release.send(()).unwrap();
        });
        wal.flush_up_to(Lsn(workers + 1)).unwrap();

        let stats = wal.stats();
        assert_eq!(stats.synced_commits, workers + 1);
        assert_eq!(stats.sync_epochs, 2);
        assert_eq!(stats.max_commits_per_sync, workers);
        assert_eq!(stats.max_waiters_per_sync, workers);
        assert_eq!(stats.piggybacked_waiters, workers - 1);
        assert_eq!(stats.fast_path_syncs, 1);
        assert_eq!(stats.synced_waiters, workers + 2);

        let (frames, _, corrupt) = wal.read_all_frames().unwrap();
        assert!(!corrupt);
        assert_eq!(frames.len(), workers as usize + 1);
        for (idx, frame) in frames.iter().enumerate() {
            assert_eq!(frame.lsn, Lsn(idx as u64 + 1));
        }

        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn lone_sync_skips_a_configured_linger_window() {
        let dir = temp_wal_dir("lone_sync");
        let wal = WalManager::open_or_create_with_config(
            dir.join("wal.log"),
            true,
            GroupCommitConfig {
                max_delay_us: 3_000_000,
                ..Default::default()
            },
        )
        .unwrap();
        let txn_id = TxnId(1);
        let lsn = wal.append(txn_id, WalRecord::TxnAbort { txn_id }).unwrap();
        let start = Instant::now();
        wal.flush_up_to(lsn).unwrap();
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(wal.durable_lsn(), lsn);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn group_commit_linger_window_coalesces_staggered_arrivals_with_early_exit() {
        let dir = temp_wal_dir("linger");
        let wal = WalManager::open_or_create_with_config(
            dir.join("wal.log"),
            true,
            GroupCommitConfig {
                max_delay_us: 10_000_000,
                max_batch_size: 4,
                ..Default::default()
            },
        )
        .unwrap();
        let lsns: Vec<_> = (1..=4)
            .map(|id| {
                let txn_id = TxnId(id);
                wal.append(
                    txn_id,
                    WalRecord::TxnCommit {
                        txn_id,
                        commit_ts: id,
                    },
                )
                .unwrap()
            })
            .collect();

        let start = Instant::now();
        thread::scope(|scope| {
            let leader = scope.spawn(|| wal.flush_up_to(lsns[0]).unwrap());
            let deadline = Instant::now() + Duration::from_secs(5);
            while !wal.sync_coord.lock().unwrap().lingering {
                assert!(Instant::now() < deadline, "leader did not start lingering");
                thread::yield_now();
            }
            for &lsn in &lsns[1..] {
                let wal = &wal;
                scope.spawn(move || wal.flush_up_to(lsn).unwrap());
            }
            leader.join().unwrap();
        });
        assert!(start.elapsed() < Duration::from_secs(8));
        let stats = wal.stats();
        assert_eq!(stats.synced_commits, 4);
        assert_eq!(stats.sync_epochs, 1);
        assert_eq!(stats.max_waiters_per_sync, 4);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn write_error_restores_pending_buffer_and_propagates_to_followers() {
        let dir = temp_wal_dir("write_err");
        let wal = Arc::new(
            WalManager::open_or_create_with_config(
                dir.join("wal.log"),
                true,
                GroupCommitConfig {
                    enabled: true,
                    max_delay_us: 50_000,
                    max_batch_size: 2,
                    auto_flush_bytes: 1024 * 1024,
                },
            )
            .unwrap(),
        );

        let wait_wal = Arc::downgrade(&wal);
        *wal.test_write_hook.lock().unwrap() = Some(Box::new(move || {
            wait_for_syncers(&wait_wal.upgrade().unwrap(), 2);
            Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "injected write failure",
            ))
        }));

        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for id in 1..=2u64 {
            let wal = Arc::clone(&wal);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let lsn = wal
                    .append(
                        TxnId(id),
                        WalRecord::TxnCommit {
                            txn_id: TxnId(id),
                            commit_ts: id,
                        },
                    )
                    .unwrap();
                barrier.wait();
                wal.flush_up_to(lsn)
            }));
        }
        for h in handles {
            let res = h.join().unwrap();
            assert!(
                matches!(res, Err(Error::Io(ref e)) if e.kind() == std::io::ErrorKind::WriteZero),
                "expected injected WriteZero error, got {res:?}"
            );
        }

        // Subsequent commit must flush BOTH the restored failed frames AND the new frame intact!
        let lsn3 = wal
            .append(
                TxnId(3),
                WalRecord::TxnCommit {
                    txn_id: TxnId(3),
                    commit_ts: 3,
                },
            )
            .unwrap();
        wal.flush_up_to(lsn3).unwrap();
        assert_eq!(wal.durable_lsn(), lsn3);

        let (frames, _, corrupt) = wal.read_all_frames().unwrap();
        assert!(!corrupt);
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0].lsn, Lsn(1));
        assert_eq!(frames[1].lsn, Lsn(2));
        assert_eq!(frames[2].lsn, Lsn(3));

        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_error_propagates_to_followers_and_is_final() {
        let dir = temp_wal_dir("sync_err");
        let wal = Arc::new(
            WalManager::open_or_create_with_config(
                dir.join("wal.log"),
                true,
                GroupCommitConfig {
                    enabled: true,
                    max_delay_us: 50_000,
                    max_batch_size: 2,
                    auto_flush_bytes: 1024 * 1024,
                },
            )
            .unwrap(),
        );

        let wait_wal = Arc::downgrade(&wal);
        *wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
            wait_for_syncers(&wait_wal.upgrade().unwrap(), 2);
            Err(std::io::Error::other("injected fdatasync failure"))
        }));

        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for id in 1..=2u64 {
            let wal = Arc::clone(&wal);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let lsn = wal
                    .append(
                        TxnId(id),
                        WalRecord::TxnCommit {
                            txn_id: TxnId(id),
                            commit_ts: id,
                        },
                    )
                    .unwrap();
                barrier.wait();
                wal.flush_up_to(lsn)
            }));
        }
        for h in handles {
            let res = h.join().unwrap();
            assert!(
                matches!(res, Err(Error::RecoveryRequired(ref c)) if c.is_sync_failure()),
                "{res:?}"
            );
        }
        assert_eq!(wal.durable_lsn(), Lsn::ZERO);

        // The next sync would succeed without writing what this one has not written.
        for result in [wal.flush_sync().map(drop), wal.make_room()] {
            assert!(matches!(
                result,
                Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
            ));
        }
        assert_eq!(wal.durable_lsn(), Lsn::ZERO);
        assert_eq!(wal.stats().synced_commits, 0);
        drop(wal);

        // Recovery writes it once more, to a new file.
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let (frames, len, corrupt) = wal.read_all_frames().unwrap();
        assert!(!corrupt);
        assert_eq!(frames.len(), 2);
        let ino = || std::fs::metadata(&wal.path).unwrap().ino();
        let before = ino();
        wal.renew(len).unwrap();
        assert_ne!(ino(), before);
        assert_eq!(wal.read_all_frames().unwrap().0.len(), 2);

        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
