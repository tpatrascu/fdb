//! Thread-safe Write-Ahead Log manager with LSN assignment, double-buffered appends,
//! leader-follower epoch group commit `fdatasync`, and crash-safe checkpoint replacement.
//!
//! Lock hierarchy (strictly acyclic):
//! 1. `sync_coord` (coordinates epoch leaders/followers; NEVER held across disk I/O)
//! 2. `io_file` (serializes `write_all`, `sync_data`, truncation, and WAL replacement)
//! 3. `append_buf` (leaf lock held only for nanoseconds to encode frames or swap buffers)

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::types::{Lsn, PageId, TxnId};
use crate::wal::record::{WalFrame, WalRecord, decode_wal_frame, encode_wal_frame};

const MAX_RETAINED_SPARE_CAP: usize = 256 * 1024;

/// Configuration for epoch-based WAL group commit batching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommitConfig {
    /// Enable batching concurrent durable `fdatasync` calls into a single disk sync per epoch.
    /// When `false`, commits serialize their WAL syncs (useful for A/B benchmarking).
    pub enabled: bool,
    /// Optional leader coalescing window in microseconds before calling `write_all` + `fdatasync`.
    /// - `0` (default): Zero added latency for single-threaded commits; concurrent committers
    ///   still batch naturally while an active `fdatasync` is in flight.
    /// - `> 0`: The epoch leader waits up to `max_delay_us` for additional waiters (stopping early
    ///   as soon as `max_batch_size` waiters are queued).
    pub max_delay_us: u64,
    /// Early-exit waiter count threshold when `max_delay_us > 0`.
    pub max_batch_size: usize,
    /// Pending WAL buffer byte threshold that triggers a write-only spill to the OS page cache.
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
    /// Total WAL records appended.
    pub records_appended: u64,
    /// Total WAL frame bytes written to `wal.log`.
    pub bytes_written: u64,
    /// Total non-sync write-only flushes executed.
    pub write_flushes: u64,
    /// Total durable `fdatasync` epochs executed (1 `fdatasync` syscall per epoch).
    pub sync_epochs: u64,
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

struct AppendState {
    next_lsn: u64,
    pending: Vec<u8>,
    pending_commits: u64,
    spare: Vec<u8>,
}

struct WalFileState {
    file: File,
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
    last_error: Option<(u64, std::io::ErrorKind, String)>,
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
    flushed_lsn: AtomicU64,
    durable_lsn: AtomicU64,
    records_appended: AtomicU64,
    bytes_written: AtomicU64,
    write_flushes: AtomicU64,
    sync_epochs: AtomicU64,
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
}

struct LeaderGuard<'a> {
    wal: &'a WalManager,
    finished: bool,
}

impl LeaderGuard<'_> {
    fn finish(&mut self, res: &Result<Lsn>) {
        self.finished = true;
        let mut coord = self.wal.sync_coord.lock().unwrap();
        coord.completed_epoch += 1;
        coord.leader_active = false;
        coord.lingering = false;
        coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
        coord.last_error = match res {
            Ok(_) => None,
            Err(Error::Io(e)) => Some((coord.completed_epoch, e.kind(), e.to_string())),
            Err(other) => Some((
                coord.completed_epoch,
                std::io::ErrorKind::Other,
                other.to_string(),
            )),
        };
        self.wal.sync_cv.notify_all();
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.finished
            && let Ok(mut coord) = self.wal.sync_coord.lock()
        {
            coord.completed_epoch += 1;
            coord.leader_active = false;
            coord.lingering = false;
            coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
            coord.last_error = Some((
                coord.completed_epoch,
                std::io::ErrorKind::Other,
                "WAL group commit leader panicked".into(),
            ));
            self.wal.sync_cv.notify_all();
        }
    }
}

impl WalManager {
    pub fn open_or_create(path: impl AsRef<Path>, sync_on_flush: bool) -> Result<Self> {
        Self::open_or_create_with_config(path, sync_on_flush, GroupCommitConfig::default())
    }

    pub fn open_or_create_with_config(
        path: impl AsRef<Path>,
        sync_on_flush: bool,
        group_commit: GroupCommitConfig,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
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
                last_error: None,
            }),
            sync_cv: Condvar::new(),
            io_file: Mutex::new(WalFileState {
                file,
                pending_dir_sync: None,
                written_lsn: 0,
                synced_lsn: 0,
                written_unsynced_commits: 0,
            }),
            append_buf: Mutex::new(AppendState {
                next_lsn: 1,
                pending: Vec::with_capacity(64 * 1024),
                pending_commits: 0,
                spare: Vec::with_capacity(64 * 1024),
            }),
            flushed_lsn: AtomicU64::new(0),
            durable_lsn: AtomicU64::new(0),
            records_appended: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            write_flushes: AtomicU64::new(0),
            sync_epochs: AtomicU64::new(0),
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
        })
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
    /// Never blocks on an in-flight `fdatasync`.
    pub fn append(&self, txn_id: TxnId, record: WalRecord) -> Result<Lsn> {
        let (lsn, auto_flush_target) = self.buffer_record(txn_id, record);
        // Auto-spill pending bytes to the OS page cache when the buffer grows large,
        // without forcing premature mid-transaction `fdatasync` calls.
        if let Some(target) = auto_flush_target {
            self.flush_write_only(target)?;
        }
        Ok(lsn)
    }

    /// Append without I/O so catalog publication has an unambiguous in-memory commit point.
    /// Unlike `append`, this cannot report a spill failure while leaving its record queued for
    /// a later flush. The caller must install/publish the change before explicitly flushing it,
    /// and retain that publication if the flush fails.
    pub(crate) fn append_buffered(&self, txn_id: TxnId, record: WalRecord) -> Lsn {
        self.buffer_record(txn_id, record).0
    }

    fn buffer_record(&self, txn_id: TxnId, record: WalRecord) -> (Lsn, Option<Lsn>) {
        let mut app = self.append_buf.lock().unwrap();
        let lsn = Lsn(app.next_lsn);
        app.next_lsn += 1;
        encode_wal_frame(lsn, txn_id, &record, &mut app.pending);
        if matches!(record, WalRecord::TxnCommit { .. }) {
            app.pending_commits += 1;
        }
        self.records_appended.fetch_add(1, Ordering::Relaxed);
        let threshold = self.group_commit.auto_flush_bytes.max(4096);
        let target = (app.pending.len() >= threshold).then_some(lsn);
        (lsn, target)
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

    fn flush_write_only(&self, target: Lsn) -> Result<()> {
        if self.flushed_lsn.load(Ordering::Acquire) >= target.0 {
            return Ok(());
        }
        let mut file_state = self.io_file.lock().unwrap();
        if file_state.written_lsn >= target.0 {
            return Ok(());
        }
        self.drain_and_write_locked(&mut file_state)?;
        self.write_flushes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn sync_up_to_impl(&self, target: Lsn) -> Result<()> {
        // Lock-free fast path: an earlier epoch already persisted `target`.
        if self.durable_lsn.load(Ordering::Acquire) >= target.0 {
            self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
            self.synced_waiters.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        if !self.group_commit.enabled {
            let mut file_state = self.io_file.lock().unwrap();
            if file_state.synced_lsn >= target.0 {
                self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
                self.synced_waiters.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            self.sync_epoch_io_locked(&mut file_state, 1)?;
            self.synced_waiters.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let mut coord = self.sync_coord.lock().unwrap();
        if self.durable_lsn.load(Ordering::Acquire) >= target.0 {
            self.fast_path_syncs.fetch_add(1, Ordering::Relaxed);
            self.synced_waiters.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let entry_epoch = coord.completed_epoch;
        coord.waiting_syncers += 1;
        let max_batch = self.group_commit.max_batch_size.max(1);
        if coord.lingering && coord.waiting_syncers >= max_batch {
            self.sync_cv.notify_all();
        }

        loop {
            if self.durable_lsn.load(Ordering::Acquire) >= target.0 {
                coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
                self.piggybacked_waiters.fetch_add(1, Ordering::Relaxed);
                self.synced_waiters.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            if let Some((err_epoch, kind, ref msg)) = coord.last_error
                && err_epoch > entry_epoch
            {
                let io_err = std::io::Error::new(kind, msg.clone());
                coord.waiting_syncers = coord.waiting_syncers.saturating_sub(1);
                return Err(io_err.into());
            }
            if !coord.leader_active {
                // Elect this thread as the epoch leader.
                coord.leader_active = true;
                if self.group_commit.max_delay_us > 0 && coord.waiting_syncers < max_batch {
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
        let mut file_state = self.io_file.lock().unwrap();
        self.sync_epoch_io_locked(&mut file_state, waiters_in_epoch)
    }

    fn sync_epoch_io_locked(
        &self,
        file_state: &mut WalFileState,
        waiters_in_epoch: u64,
    ) -> Result<Lsn> {
        self.drain_and_write_locked(file_state)?;
        if file_state.synced_lsn < file_state.written_lsn || file_state.pending_dir_sync.is_some() {
            #[cfg(test)]
            if let Some(hook) = self.test_sync_hook.lock().unwrap().take() {
                hook()?;
            }
            file_state.file.sync_data()?;
            if let Some(directory) = &file_state.pending_dir_sync {
                directory.sync_all()?;
                file_state.pending_dir_sync = None;
            }
            let synced = file_state.written_lsn;
            let commits = file_state.written_unsynced_commits;
            file_state.synced_lsn = synced;
            file_state.written_unsynced_commits = 0;
            self.durable_lsn.fetch_max(synced, Ordering::Release);
            self.sync_epochs.fetch_add(1, Ordering::Relaxed);
            self.synced_commits.fetch_add(commits, Ordering::Relaxed);
            self.max_commits_per_sync
                .fetch_max(commits, Ordering::Relaxed);
            self.max_waiters_per_sync
                .fetch_max(waiters_in_epoch, Ordering::Relaxed);
        }
        Ok(Lsn(file_state.synced_lsn))
    }

    /// Drain currently buffered WAL frames under a brief `append_buf` lock and write them
    /// sequentially to `wal.log` while `append_buf` remains unlocked for concurrent appenders.
    fn drain_and_write_locked(&self, file_state: &mut WalFileState) -> Result<Lsn> {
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
            (buf, drained_lsn, commits)
        };

        let start = file_state.file.stream_position()?;
        let write_res = self.write_buf_to_file(&mut file_state.file, &write_buf);

        if let Err(err) = write_res {
            let _ = file_state.file.set_len(start);
            let _ = file_state.file.seek(SeekFrom::Start(start));
            // Restore the failed batch ahead of any frames appended while `write_all` ran.
            let mut app = self.append_buf.lock().unwrap();
            if !app.pending.is_empty() {
                write_buf.extend_from_slice(&app.pending);
            }
            std::mem::swap(&mut app.pending, &mut write_buf);
            app.pending_commits += drained_commits;
            return Err(err.into());
        }

        let written_bytes = write_buf.len() as u64;
        file_state.written_lsn = file_state.written_lsn.max(drained_lsn.0);
        file_state.written_unsynced_commits += drained_commits;
        self.flushed_lsn.fetch_max(drained_lsn.0, Ordering::Release);
        self.bytes_written
            .fetch_add(written_bytes, Ordering::Relaxed);

        write_buf.clear();
        if write_buf.capacity() <= MAX_RETAINED_SPARE_CAP {
            let mut app = self.append_buf.lock().unwrap();
            if app.spare.capacity() < write_buf.capacity() {
                app.spare = write_buf;
            }
        }

        Ok(Lsn(file_state.written_lsn))
    }

    fn write_buf_to_file(&self, file: &mut File, buf: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.test_write_hook.lock().unwrap().take() {
            hook()?;
        }
        file.write_all(buf)
    }

    /// Force flush and fsync of all currently buffered WAL records.
    pub fn flush_sync(&self) -> Result<Lsn> {
        let target = self.current_lsn();
        if target > Lsn::ZERO {
            self.sync_up_to_impl(target)?;
            return Ok(target);
        }
        let mut file_state = self.io_file.lock().unwrap();
        if let Some(directory) = &file_state.pending_dir_sync {
            directory.sync_all()?;
            file_state.pending_dir_sync = None;
        }
        Ok(Lsn::ZERO)
    }

    /// Read all valid WAL frames from disk, stopping gracefully at any torn/corrupted tail.
    /// Returns `(frames, valid_byte_len, had_corrupt_tail)`.
    pub fn read_all_frames(&self) -> Result<(Vec<WalFrame>, u64, bool)> {
        let bytes = std::fs::read(&self.path)?;
        let mut frames = Vec::new();
        let mut offset = 0usize;
        let mut had_corrupt_tail = false;

        while offset < bytes.len() {
            match decode_wal_frame(&bytes, offset) {
                Ok(Some((frame, next))) => {
                    frames.push(frame);
                    offset = next;
                }
                Ok(None) => break,
                Err(_) => {
                    // Torn or corrupted tail from crash; truncate everything from `offset` onward.
                    had_corrupt_tail = true;
                    break;
                }
            }
        }

        Ok((frames, offset as u64, had_corrupt_tail))
    }

    /// Truncate `wal.log` to `valid_len` bytes (used to remove torn tail after crash recovery).
    pub fn truncate_to(&self, valid_len: u64) -> Result<()> {
        let mut file_state = self.io_file.lock().unwrap();
        file_state.file.set_len(valid_len)?;
        file_state.file.seek(SeekFrom::End(0))?;
        file_state.file.sync_data()?;
        Ok(())
    }

    /// Atomically replace the fully flushed WAL with the checkpoint and its meta page backup.
    pub(crate) fn reset_with_checkpoint(
        &self,
        checkpoint_record: WalRecord,
        meta_image: Vec<u8>,
    ) -> Result<Lsn> {
        let mut file_state = self.io_file.lock().unwrap();
        let mut app = self.append_buf.lock().unwrap();
        if !app.pending.is_empty() {
            return Err(Error::InvalidConfig(
                "checkpoint replacement requires a flushed WAL".into(),
            ));
        }
        let lsn = Lsn(app.next_lsn);
        let mut frame_bytes = Vec::new();
        encode_wal_frame(lsn, TxnId::NONE, &checkpoint_record, &mut frame_bytes);
        let meta_lsn = Lsn(lsn.0 + 1);
        encode_wal_frame(
            meta_lsn,
            TxnId::NONE,
            &WalRecord::PageImage {
                page_id: PageId::META,
                image: meta_image,
            },
            &mut frame_bytes,
        );

        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let directory = File::open(parent)?;
        static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);
        let (temp_path, mut replacement) = loop {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path =
                self.path
                    .with_extension(format!("checkpoint.{}.{}", std::process::id(), id));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => break (path, file),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err.into()),
            }
        };

        let install = (|| -> std::io::Result<()> {
            replacement.write_all(&frame_bytes)?;
            replacement.sync_all()?;
            std::fs::rename(&temp_path, &self.path)
        })();
        if let Err(err) = install {
            let _ = std::fs::remove_file(&temp_path);
            return Err(err.into());
        }

        file_state.file = replacement;
        file_state.pending_dir_sync = Some(directory);
        app.next_lsn = meta_lsn.0 + 1;
        drop(app);

        file_state.file.sync_data()?;
        if let Some(dir) = &file_state.pending_dir_sync {
            dir.sync_all()?;
            file_state.pending_dir_sync = None;
        }
        file_state.written_lsn = meta_lsn.0;
        file_state.synced_lsn = meta_lsn.0;
        file_state.written_unsynced_commits = 0;
        self.flushed_lsn.fetch_max(meta_lsn.0, Ordering::Release);
        self.durable_lsn.fetch_max(meta_lsn.0, Ordering::Release);
        Ok(lsn)
    }

    /// Read WAL file frames from a path without modifying it (used by `pax-inspect`).
    pub fn inspect_file(path: impl AsRef<Path>) -> Result<(Vec<WalFrame>, Option<(u64, String)>)> {
        let mut f = OpenOptions::new().read(true).open(path)?;
        let mut bytes = Vec::new();
        f.read_to_end(&mut bytes)?;
        let mut frames = Vec::new();
        let mut offset = 0usize;
        let mut tail_err = None;
        while offset < bytes.len() {
            match decode_wal_frame(&bytes, offset) {
                Ok(Some((frame, next))) => {
                    frames.push(frame);
                    offset = next;
                }
                Ok(None) => break,
                Err(e) => {
                    tail_err = Some((offset as u64, e.to_string()));
                    break;
                }
            }
        }
        Ok((frames, tail_err))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use std::thread;

    fn temp_wal_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fdb_wal_gc_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn group_commit_batches_concurrent_syncs_and_keeps_lsns_intact() {
        let dir = temp_wal_dir("batch");
        let wal = Arc::new(
            WalManager::open_or_create_with_config(
                dir.join("wal.log"),
                true,
                GroupCommitConfig {
                    enabled: true,
                    max_delay_us: 0,
                    max_batch_size: 64,
                    auto_flush_bytes: 1024 * 1024,
                },
            )
            .unwrap(),
        );

        let workers = 8usize;
        let commits_per_worker = 20usize;
        let total_commits = workers * commits_per_worker;
        let barrier = Arc::new(Barrier::new(workers));

        let mut handles = Vec::new();
        for w in 0..workers {
            let wal = Arc::clone(&wal);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for i in 0..commits_per_worker {
                    let txn_id = TxnId((w * 1000 + i + 1) as u64);
                    let lsn = wal
                        .append(
                            txn_id,
                            WalRecord::TxnCommit {
                                txn_id,
                                commit_ts: txn_id.0,
                            },
                        )
                        .unwrap();
                    wal.flush_up_to(lsn).unwrap();
                    assert!(wal.durable_lsn() >= lsn);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let stats = wal.stats();
        assert_eq!(stats.synced_commits, total_commits as u64);
        assert_eq!(stats.synced_waiters, total_commits as u64);
        assert!(
            stats.sync_epochs < total_commits as u64,
            "expected fewer sync epochs than commits, got stats={stats:?}"
        );
        assert!(
            stats.max_commits_per_sync > 1,
            "expected multi-commit sync epoch, got stats={stats:?}"
        );

        let (frames, _, corrupt) = wal.read_all_frames().unwrap();
        assert!(!corrupt);
        assert_eq!(frames.len(), total_commits);
        for (idx, frame) in frames.iter().enumerate() {
            assert_eq!(frame.lsn, Lsn((idx + 1) as u64));
        }

        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn group_commit_linger_window_coalesces_staggered_arrivals_with_early_exit() {
        let dir = temp_wal_dir("linger");
        let wal = Arc::new(
            WalManager::open_or_create_with_config(
                dir.join("wal.log"),
                true,
                GroupCommitConfig {
                    enabled: true,
                    max_delay_us: 250_000, // 250 ms ceiling — must early-exit once batch reaches 4!
                    max_batch_size: 4,
                    auto_flush_bytes: 1024 * 1024,
                },
            )
            .unwrap(),
        );

        let start = Instant::now();
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for w in 0..4u64 {
            let wal = Arc::clone(&wal);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                if w > 0 {
                    thread::sleep(Duration::from_millis(w * 2));
                }
                let lsn = wal
                    .append(
                        TxnId(w + 1),
                        WalRecord::TxnCommit {
                            txn_id: TxnId(w + 1),
                            commit_ts: w + 1,
                        },
                    )
                    .unwrap();
                wal.flush_up_to(lsn).unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(200),
            "leader should early-exit once max_batch_size=4 is reached (elapsed={elapsed:?})"
        );
        let stats = wal.stats();
        assert_eq!(stats.synced_commits, 4);
        assert_eq!(
            stats.sync_epochs, 1,
            "all 4 staggered commits should coalesce into 1 epoch (stats={stats:?})"
        );

        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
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

        *wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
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
    fn sync_error_propagates_to_followers_and_subsequent_epoch_recovers() {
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

        *wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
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
            assert!(h.join().unwrap().is_err());
        }
        assert_eq!(wal.durable_lsn(), Lsn::ZERO);

        // Next sync retries `sync_data` and persists everything already written!
        wal.flush_sync().unwrap();
        assert_eq!(wal.durable_lsn(), Lsn(2));
        assert_eq!(wal.stats().synced_commits, 2);

        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
