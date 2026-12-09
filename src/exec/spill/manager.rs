//! Ephemeral OLAP spill file manager (`SpillManager`) and RAII unlink-on-drop `SpillFile`.
//!
//! Temporary spill files live at `<db_dir>/tmp_spill/q_<query_id>_<seq>.run` (or in
//! `ExecutionConfig::spill_dir` when configured). Because OLAP spill files are ephemeral,
//! they are never `fsync`ed, unlink automatically when their last `Arc<SpillFile>` drops,
//! and any orphans left by a hard crash are swept on `Database::open()`.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use crate::error::Result;
use crate::exec::AtomicExecutionStats;

/// RAII handle for one ephemeral spill file on disk.
///
/// Shared via `Arc<SpillFile>` across all concurrent `RunFileReader`s referencing the run.
/// When the last `Arc<SpillFile>` drops (including on early `LIMIT`, cancellation, error, or
/// panic), the file is unlinked immediately.
#[derive(Debug)]
pub struct SpillFile {
    path: PathBuf,
    active_files: Arc<AtomicUsize>,
}

impl SpillFile {
    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        self.active_files.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Manages ephemeral spill file creation, unique naming, telemetry, and crash-orphan cleanup.
#[derive(Debug)]
pub struct SpillManager {
    dir: PathBuf,
    dir_ready: OnceLock<()>,
    next_query_id: AtomicU64,
    next_file_seq: AtomicU64,
    active_files: Arc<AtomicUsize>,
    total_files_created: AtomicU64,
    total_bytes_spilled: AtomicU64,
    /// When `true`, removes `self.dir` on drop (used only by test-only ephemeral managers).
    ephemeral_dir: bool,
}

impl SpillManager {
    /// Open a spill manager rooted at `dir`.
    ///
    /// When `sweep_orphans` is `true` and `dir` already exists, removes any stale `q_*.run`
    /// files left behind by a prior crash while leaving unrelated files untouched.
    pub fn open(dir: PathBuf, sweep_orphans: bool) -> Result<Self> {
        if sweep_orphans && dir.exists() {
            sweep_orphan_spill_files(&dir)?;
        }
        Ok(Self {
            dir,
            dir_ready: OnceLock::new(),
            next_query_id: AtomicU64::new(1),
            next_file_seq: AtomicU64::new(1),
            active_files: Arc::new(AtomicUsize::new(0)),
            total_files_created: AtomicU64::new(0),
            total_bytes_spilled: AtomicU64::new(0),
            ephemeral_dir: false,
        })
    }

    /// Create a lazy ephemeral spill manager rooted in a unique temp directory (for unit tests
    /// running without a `Database` handle). The directory is only created if a spill occurs,
    /// and removed on drop.
    #[cfg(test)]
    pub(crate) fn ephemeral() -> Self {
        static TEST_SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fdb_test_spill_{}_{}", std::process::id(), seq));
        Self {
            dir,
            dir_ready: OnceLock::new(),
            next_query_id: AtomicU64::new(1),
            next_file_seq: AtomicU64::new(1),
            active_files: Arc::new(AtomicUsize::new(0)),
            total_files_created: AtomicU64::new(0),
            total_bytes_spilled: AtomicU64::new(0),
            ephemeral_dir: true,
        }
    }

    #[inline]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    #[inline]
    pub fn alloc_query_id(&self) -> u64 {
        self.next_query_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Number of currently live (un-dropped) spill files created by this manager.
    #[inline]
    pub fn active_file_count(&self) -> usize {
        self.active_files.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn total_files_created(&self) -> u64 {
        self.total_files_created.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn total_bytes_spilled(&self) -> u64 {
        self.total_bytes_spilled.load(Ordering::Relaxed)
    }

    fn ensure_dir(&self) -> Result<()> {
        if self.dir_ready.get().is_none() {
            std::fs::create_dir_all(&self.dir)?;
            let _ = self.dir_ready.set(());
        }
        Ok(())
    }

    /// Create a new unique spill file `<dir>/q_<query_id>_<seq>.run` opened read+write.
    pub fn create_spill_file(
        &self,
        query_id: u64,
        stats: &AtomicExecutionStats,
    ) -> Result<(Arc<SpillFile>, File)> {
        self.ensure_dir()?;
        let seq = self.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("q_{query_id}_{seq}.run"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.active_files.fetch_add(1, Ordering::Relaxed);
        self.total_files_created.fetch_add(1, Ordering::Relaxed);
        stats.inc_spill_files_created();
        let handle = Arc::new(SpillFile {
            path,
            active_files: Arc::clone(&self.active_files),
        });
        Ok((handle, file))
    }

    /// Record `bytes` written to spill storage in both manager and query telemetry.
    #[inline]
    pub fn record_bytes_spilled(&self, bytes: u64, stats: &AtomicExecutionStats) {
        if bytes > 0 {
            self.total_bytes_spilled.fetch_add(bytes, Ordering::Relaxed);
            stats.add_bytes_spilled(bytes);
        }
    }
}

impl Drop for SpillManager {
    fn drop(&mut self) {
        if self.ephemeral_dir && self.dir.exists() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// Remove orphaned `q_*.run` files left behind in `dir` by a previous process crash.
pub fn sweep_orphan_spill_files(dir: &Path) -> Result<usize> {
    let mut removed = 0usize;
    let entries = match std::fs::read_dir(dir) {
        Ok(it) => it,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with("q_") && name.ends_with(".run") {
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_file_unlinks_on_drop_and_sweep_ignores_unrelated_files() {
        let tmp = std::env::temp_dir().join(format!(
            "fdb_spill_mgr_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let orphan = tmp.join("q_999_1.run");
        let keep = tmp.join("keep.txt");
        std::fs::write(&orphan, b"stale").unwrap();
        std::fs::write(&keep, b"important").unwrap();

        let mgr = SpillManager::open(tmp.clone(), true).unwrap();
        assert!(!orphan.exists(), "orphan q_*.run should be swept on open");
        assert!(keep.exists(), "unrelated file must not be touched");

        let stats = AtomicExecutionStats::default();
        let qid = mgr.alloc_query_id();
        let created_path;
        {
            let (sf, _file) = mgr.create_spill_file(qid, &stats).unwrap();
            created_path = sf.path().to_path_buf();
            assert!(created_path.exists());
            assert_eq!(mgr.active_file_count(), 1);
            assert_eq!(stats.snapshot().spill_files_created, 1);
        }
        assert!(!created_path.exists(), "SpillFile must unlink on drop");
        assert_eq!(mgr.active_file_count(), 0);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
