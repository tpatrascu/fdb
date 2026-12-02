//! Thread-safe Write-Ahead Log manager with LSN assignment, buffered appends, fsync, and truncation.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::Result;
use crate::types::{Lsn, PageId, TxnId};
use crate::wal::record::{WalFrame, WalRecord, decode_wal_frame, encode_wal_frame};

struct WalInner {
    file: File,
    pending: Vec<u8>,
    next_lsn: u64,
    pending_dir_sync: Option<File>,
}

pub struct WalManager {
    path: PathBuf,
    sync_on_flush: bool,
    inner: Mutex<WalInner>,
    flushed_lsn: AtomicU64,
    durable_lsn: AtomicU64,
}

impl WalManager {
    pub fn open_or_create(path: impl AsRef<Path>, sync_on_flush: bool) -> Result<Self> {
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
            inner: Mutex::new(WalInner {
                file,
                pending: Vec::with_capacity(64 * 1024),
                next_lsn: 1,
                pending_dir_sync: None,
            }),
            flushed_lsn: AtomicU64::new(0),
            durable_lsn: AtomicU64::new(0),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Initialize LSN watermarks after crash recovery.
    pub fn set_next_lsn(&self, next_lsn: Lsn) {
        let mut guard = self.inner.lock().unwrap();
        guard.next_lsn = next_lsn.0.max(1);
        let last = next_lsn.0.saturating_sub(1);
        self.flushed_lsn.store(last, Ordering::Release);
        self.durable_lsn.store(last, Ordering::Release);
    }

    pub fn current_lsn(&self) -> Lsn {
        let guard = self.inner.lock().unwrap();
        Lsn(guard.next_lsn.saturating_sub(1))
    }

    pub fn flushed_lsn(&self) -> Lsn {
        Lsn(self.flushed_lsn.load(Ordering::Acquire))
    }

    /// Append a record to the WAL buffer and return its assigned monotonic `Lsn`.
    pub fn append(&self, txn_id: TxnId, record: WalRecord) -> Result<Lsn> {
        let mut guard = self.inner.lock().unwrap();
        let lsn = Lsn(guard.next_lsn);
        guard.next_lsn += 1;
        encode_wal_frame(lsn, txn_id, &record, &mut guard.pending);
        // Auto-flush if buffer exceeds 1 MB to bound memory usage.
        if guard.pending.len() >= 1024 * 1024 {
            let last = Lsn(guard.next_lsn - 1);
            self.flush_locked(&mut guard, self.sync_on_flush, last)?;
        }
        Ok(lsn)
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
        let watermark = if sync {
            &self.durable_lsn
        } else {
            &self.flushed_lsn
        };
        if watermark.load(Ordering::Acquire) >= target.0 {
            return Ok(());
        }
        let mut guard = self.inner.lock().unwrap();
        if watermark.load(Ordering::Acquire) >= target.0 {
            return Ok(());
        }
        let last = Lsn(guard.next_lsn.saturating_sub(1));
        self.flush_locked(&mut guard, sync, last)
    }

    /// Force flush and fsync of all currently buffered WAL records.
    pub fn flush_sync(&self) -> Result<Lsn> {
        let mut guard = self.inner.lock().unwrap();
        let last = Lsn(guard.next_lsn.saturating_sub(1));
        self.flush_locked(&mut guard, true, last)?;
        Ok(last)
    }

    fn flush_locked(&self, guard: &mut WalInner, do_sync: bool, last: Lsn) -> Result<()> {
        if !guard.pending.is_empty() {
            let start = guard.file.stream_position()?;
            if let Err(err) = guard.file.write_all(&guard.pending) {
                guard.file.set_len(start)?;
                guard.file.seek(SeekFrom::Start(start))?;
                return Err(err.into());
            }
            guard.pending.clear();
        }
        self.flushed_lsn.fetch_max(last.0, Ordering::Release);
        if do_sync {
            guard.file.sync_data()?;
            if let Some(directory) = &guard.pending_dir_sync {
                directory.sync_all()?;
                guard.pending_dir_sync = None;
            }
            self.durable_lsn.fetch_max(last.0, Ordering::Release);
        }
        Ok(())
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
        let mut guard = self.inner.lock().unwrap();
        guard.file.set_len(valid_len)?;
        guard.file.seek(SeekFrom::End(0))?;
        guard.file.sync_data()?;
        Ok(())
    }

    /// Atomically replace the fully flushed WAL with the checkpoint and its meta page backup.
    pub(crate) fn reset_with_checkpoint(
        &self,
        checkpoint_record: WalRecord,
        meta_image: Vec<u8>,
    ) -> Result<Lsn> {
        let mut guard = self.inner.lock().unwrap();
        if !guard.pending.is_empty() {
            return Err(crate::error::Error::InvalidConfig(
                "checkpoint replacement requires a flushed WAL".into(),
            ));
        }
        let lsn = Lsn(guard.next_lsn);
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

        guard.file = replacement;
        guard.next_lsn = meta_lsn.0 + 1;
        guard.pending_dir_sync = Some(directory);
        self.flush_locked(&mut guard, true, meta_lsn)?;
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
