//! Remembers that a sync has failed.
//!
//! If Linux cannot write a page of a file, the next sync reports it, but only once. Afterwards the
//! page counts as clean although the disk still has the old contents. So another sync succeeds
//! without writing it, and reading the file returns the new contents as long as they are cached.
//! Nothing that this process does later can show what is on the disk.
//!
//! A failed sync is therefore final for an open database: nothing may rely on a later one. Opening
//! it again writes everything anew that the log has, see [`recover`](crate::wal::recovery::recover).
//!
//! This is about files that stay in use. If the sync of a new file fails, before anything refers to
//! it, one can delete it and go on.

use std::fs::File;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{Error, RecoveryCause, Result};

/// Shared by all files of a database that are written more than once.
#[derive(Debug, Default)]
pub(crate) struct Syncs {
    failed: AtomicBool,
}

impl Syncs {
    pub(crate) fn have_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Fails if a sync has failed. Call it before a change that needs one later.
    pub(crate) fn check(&self) -> Result<()> {
        match self.have_failed() {
            true => Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure)),
            false => Ok(()),
        }
    }

    /// Run `sync` for the file `name`, unless one has failed before.
    pub(crate) fn run(&self, name: &str, sync: impl FnOnce() -> std::io::Result<()>) -> Result<()> {
        self.check()?;
        if let Err(err) = sync() {
            self.failed.store(true, Ordering::Release);
            return Err(Error::RecoveryRequired(RecoveryCause::SyncFailed {
                file: name.to_string(),
                message: err.to_string(),
            }));
        }
        // Another one that failed meanwhile may have been told about the pages of this one.
        self.check()
    }
}

/// Write what `from` has in `range` to the same place in `to`, which can be the same file. Then the
/// next sync writes it to the disk, even if the page cache counted it as clean.
///
/// Not with `std::io::copy`: it lets the kernel copy, and a file system may then share the blocks on
/// the disk between both files instead of writing what is in the page cache.
pub(crate) fn copy_bytes(from: &File, to: &File, range: Range<u64>) -> std::io::Result<()> {
    const PART: u64 = 1 << 20;
    let mut buf = vec![0; (range.end - range.start).min(PART) as usize];
    let mut at = range.start;
    while at < range.end {
        let part = &mut buf[..(range.end - at).min(PART) as usize];
        from.read_exact_at(part, at)?;
        to.write_all_at(part, at)?;
        at += part.len() as u64;
    }
    Ok(())
}
