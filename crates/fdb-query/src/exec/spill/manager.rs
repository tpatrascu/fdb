//! Ephemeral OLAP spill file manager (`SpillManager`) and RAII unlink-on-drop `SpillFile`.
//!
//! Temporary spill files live in `<db_dir>/tmp_spill` or a database-specific child of
//! `ExecutionConfig::spill_dir`. Their namespace is locked until the last manager or file
//! handle drops. Spill files are never `fsync`ed, unlink on drop, and are swept on reopen.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, ErrorKind};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
#[cfg(windows)]
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::Result;
use crate::exec::AtomicExecutionStats;
use crate::exec::spill::SpillAccounting;
use crate::exec::spill::memory::MemoryManager;
use crate::exec::spill::run_file::RunFdPool;
use crate::private_fs;

const LOCK_NAME: &str = ".fdb-spill.lock";

/// RAII handle for one ephemeral spill file on disk.
///
/// Shared via `Arc<SpillFile>` across all concurrent `RunFileReader`s referencing the run.
/// When the last `Arc<SpillFile>` drops (including on early `LIMIT`, cancellation, error, or
/// panic), the file is unlinked immediately.
#[derive(Debug)]
pub struct SpillFile {
    path: PathBuf,
    tracked_bytes: AtomicU64,
    directory: Arc<SpillDirectory>,
}

impl SpillFile {
    /// Reserve growth before issuing I/O. The namespace lives as long as its last file.
    #[doc(hidden)]
    pub fn try_reserve_spill_bytes(&self, requested: u64) -> Result<()> {
        let limit = self.directory.limit.unwrap_or(u64::MAX);
        let directory = &self.directory;
        directory
            .active_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                active.checked_add(requested).filter(|n| *n <= limit)
            })
            .map_err(|active| crate::error::Error::SpillLimitExceeded {
                requested,
                active,
                limit,
            })?;
        if let Some(usage) = directory.usage.get()
            && let Err(full) = usage.grow_temporary(requested)
        {
            directory
                .active_bytes
                .fetch_sub(requested, Ordering::Relaxed);
            return Err(full);
        }
        self.tracked_bytes.fetch_add(requested, Ordering::Relaxed);
        Ok(())
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        super::closer::remove_file(&self.path);
        let bytes = *self.tracked_bytes.get_mut();
        self.directory
            .active_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
        if let Some(usage) = self.directory.usage.get() {
            usage.shrink_temporary(bytes);
        }
        self.directory.active_files.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct SpillDirectory {
    path: PathBuf,
    configured_root: Option<PathBuf>,
    sweep_orphans: bool,
    repair_legacy_permissions: bool,
    lock: Mutex<Option<File>>,
    active_files: AtomicUsize,
    active_bytes: AtomicU64,
    limit: Option<u64>,
    /// Set once, before the first file, if the files count for the size of a database.
    usage: OnceLock<Arc<dyn SpillAccounting>>,
    #[cfg(any(test, feature = "test-hooks"))]
    ephemeral: bool,
}

impl SpillDirectory {
    fn new(path: PathBuf, sweep_orphans: bool) -> Self {
        Self {
            path,
            configured_root: None,
            sweep_orphans,
            repair_legacy_permissions: false,
            lock: Mutex::new(None),
            active_files: AtomicUsize::new(0),
            active_bytes: AtomicU64::new(0),
            limit: None,
            usage: OnceLock::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            ephemeral: false,
        }
    }

    fn acquire(&self, create: bool) -> io::Result<()> {
        let mut lock = self.lock.lock().expect("spill directory mutex poisoned");
        if lock.is_some() {
            return Ok(());
        }
        if let Some(root) = &self.configured_root {
            directory_metadata(root)?;
        }
        let metadata = match directory_metadata(&self.path)? {
            Some(metadata) => metadata,
            None if create => {
                private_fs::create_dir_all(&self.path)?;
                directory_metadata(&self.path)?.ok_or(ErrorKind::NotFound)?
            }
            None => return Ok(()),
        };
        if self.repair_legacy_permissions {
            restrict_directory_permissions(&self.path, &metadata)?;
        }
        let file = lock_directory(&self.path)?;
        if self.sweep_orphans {
            sweep_locked_directory(&self.path)?;
        }
        *lock = Some(file);
        Ok(())
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl Drop for SpillDirectory {
    fn drop(&mut self) {
        if self.ephemeral && self.lock.get_mut().is_ok_and(|lock| lock.take().is_some()) {
            let _ = fs::remove_file(self.path.join(LOCK_NAME));
            let _ = fs::remove_dir(&self.path);
        }
    }
}

/// Manages ephemeral spill file creation, unique naming, telemetry, and crash-orphan cleanup.
#[derive(Debug)]
pub struct SpillManager {
    directory: Arc<SpillDirectory>,
    fd_pool: Arc<RunFdPool>,
    next_query_id: AtomicU64,
    next_spine_id: AtomicU64,
    next_file_seq: AtomicU64,
    total_files_created: AtomicU64,
    total_bytes_spilled: AtomicU64,
    /// Set for in-memory views, which must not write files. Creating one then fails as if this
    /// pool were full, which it is unless a caller spills for another reason.
    refuses_for: Option<Arc<MemoryManager>>,
    files_refused: AtomicU64,
}

impl SpillManager {
    /// A manager that creates no files. Whoever tries gets [`Error::MemoryLimitExceeded`]
    /// about `pool`.
    pub(crate) fn refusing(fd_pool: Arc<RunFdPool>, pool: Arc<MemoryManager>) -> Self {
        let mut this = Self::new(SpillDirectory::new(PathBuf::new(), false), fd_pool);
        this.refuses_for = Some(pool);
        this
    }

    #[inline]
    pub(crate) fn is_refusing(&self) -> bool {
        self.refuses_for.is_some()
    }

    /// Files somebody tried to create. A test with ample memory must not see any.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn files_refused(&self) -> u64 {
        self.files_refused.load(Ordering::Relaxed)
    }

    fn admit_file(&self) -> Result<()> {
        if let Some(pool) = &self.refuses_for {
            self.files_refused.fetch_add(1, Ordering::Relaxed);
            return Err(pool.refusal(1));
        }
        self.directory.acquire(true)?;
        Ok(())
    }

    /// Open a spill manager rooted at `dir`.
    ///
    /// With `sweep_orphans`, lock an existing directory and remove regular files named
    /// `q_<query_id>_<seq>.run` or `s_<spine_id>_<run_id>.spine`. A missing directory is created
    /// and locked on first use.
    /// Use a directory whose ancestors can be trusted to keep its path in place.
    /// Lock contention returns an I/O error with kind `WouldBlock`.
    pub fn open(dir: PathBuf, sweep_orphans: bool) -> Result<Self> {
        Self::open_with_fd_pool(dir, sweep_orphans, Arc::new(RunFdPool::default()))
    }

    /// Open a spill manager rooted at `dir` sharing an explicit bounded [`RunFdPool`].
    pub fn open_with_fd_pool(
        dir: PathBuf,
        sweep_orphans: bool,
        fd_pool: Arc<RunFdPool>,
    ) -> Result<Self> {
        Self::open_namespace(
            SpillDirectory::new(absolute_path(&dir)?, sweep_orphans),
            fd_pool,
        )
    }

    #[doc(hidden)]
    pub fn open_for_database(
        db_dir: &Path,
        configured_root: Option<&Path>,
        limit: Option<u64>,
    ) -> Result<Self> {
        let db_dir = db_dir.canonicalize()?;
        let (dir, root) = if let Some(root) = configured_root {
            let root = resolve_spill_root(root)?;
            (root.join(namespace_name(&db_dir)), Some(root))
        } else {
            (db_dir.join("tmp_spill"), None)
        };
        let mut directory = SpillDirectory::new(dir, true);
        directory.configured_root = root;
        directory.limit = limit;
        directory.repair_legacy_permissions = true;
        Self::open_namespace(directory, Arc::new(RunFdPool::default()))
    }

    /// Count all files that are written from now on as those of a database.
    #[doc(hidden)]
    pub fn count_in(&self, usage: Arc<dyn SpillAccounting>) {
        let _ = self.directory.usage.set(Arc::clone(&usage));
        self.fd_pool.count_in(usage);
    }

    fn open_namespace(directory: SpillDirectory, fd_pool: Arc<RunFdPool>) -> Result<Self> {
        if directory.sweep_orphans {
            directory.acquire(false)?;
        }
        Ok(Self::new(directory, fd_pool))
    }

    fn new(directory: SpillDirectory, fd_pool: Arc<RunFdPool>) -> Self {
        Self {
            directory: Arc::new(directory),
            fd_pool,
            next_query_id: AtomicU64::new(1),
            next_spine_id: AtomicU64::new(1),
            next_file_seq: AtomicU64::new(1),
            total_files_created: AtomicU64::new(0),
            total_bytes_spilled: AtomicU64::new(0),
            refuses_for: None,
            files_refused: AtomicU64::new(0),
        }
    }

    /// Create a lazy ephemeral spill manager rooted in a unique temp directory (for unit tests
    /// running without a `Database` handle). The directory is only created if a spill occurs,
    /// and removed when the last manager or spill file handle drops.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn ephemeral() -> Self {
        Self::ephemeral_with_fd_pool(Arc::new(RunFdPool::default()))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn ephemeral_with_fd_pool(fd_pool: Arc<RunFdPool>) -> Self {
        static TEST_SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fdb_test_spill_{}_{}", std::process::id(), seq));
        let mut directory = SpillDirectory::new(dir, false);
        directory.ephemeral = true;
        Self::new(directory, fd_pool)
    }

    /// Shared bounded LRU file-descriptor cache for all runs managed by this spill namespace.
    #[inline]
    pub fn fd_pool(&self) -> &Arc<RunFdPool> {
        &self.fd_pool
    }

    /// Cumulative number of disk run blocks decoded via this manager's FD pool.
    #[inline]
    pub fn blocks_decoded(&self) -> u64 {
        self.fd_pool.blocks_decoded()
    }

    #[inline]
    pub fn dir(&self) -> &Path {
        &self.directory.path
    }

    #[inline]
    pub fn alloc_query_id(&self) -> u64 {
        self.next_query_id.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    pub fn alloc_spine_id(&self) -> u64 {
        self.next_spine_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn active_spill_bytes(&self) -> u64 {
        self.directory.active_bytes.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn create_temp_pax_file(&self, session_id: u64) -> Result<(Arc<SpillFile>, File)> {
        self.admit_file()?;
        let seq = self.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let path = self.dir().join(format!("t_{session_id}_{seq}.pax"));
        let file = private_fs::create_new(&path)?;
        self.directory.active_files.fetch_add(1, Ordering::Relaxed);
        self.total_files_created.fetch_add(1, Ordering::Relaxed);
        Ok((
            Arc::new(SpillFile {
                path,
                tracked_bytes: AtomicU64::new(0),
                directory: self.directory.clone(),
            }),
            file,
        ))
    }

    /// Number of currently live (un-dropped) spill files created by this manager.
    #[inline]
    pub fn active_file_count(&self) -> usize {
        self.directory.active_files.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn total_files_created(&self) -> u64 {
        self.total_files_created.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn total_bytes_spilled(&self) -> u64 {
        self.total_bytes_spilled.load(Ordering::Relaxed)
    }

    /// Create a new unique spill file `<dir>/q_<query_id>_<seq>.run` opened read+write.
    pub fn create_spill_file(
        &self,
        query_id: u64,
        stats: &AtomicExecutionStats,
    ) -> Result<(Arc<SpillFile>, File)> {
        self.admit_file()?;
        let seq = self.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let path = self.dir().join(format!("q_{query_id}_{seq}.run"));
        let file = private_fs::create_new(&path)?;
        self.directory.active_files.fetch_add(1, Ordering::Relaxed);
        self.total_files_created.fetch_add(1, Ordering::Relaxed);
        stats.inc_spill_files_created();
        let handle = Arc::new(SpillFile {
            path,
            tracked_bytes: AtomicU64::new(0),
            directory: Arc::clone(&self.directory),
        });
        Ok((handle, file))
    }

    /// Create a new unique ephemeral spine file `<dir>/s_<spine_id>_<run_id>.spine` opened read+write.
    pub fn create_spine_file(&self, spine_id: u64, run_id: u64) -> Result<(Arc<SpillFile>, File)> {
        self.admit_file()?;
        let path = self.dir().join(format!("s_{spine_id}_{run_id}.spine"));
        let file = private_fs::create_new(&path)?;
        self.directory.active_files.fetch_add(1, Ordering::Relaxed);
        self.total_files_created.fetch_add(1, Ordering::Relaxed);
        let handle = Arc::new(SpillFile {
            path,
            tracked_bytes: AtomicU64::new(0),
            directory: Arc::clone(&self.directory),
        });
        Ok((handle, file))
    }

    /// Create a temporary run-index file `<dir>/x_<seq>.idx` opened read+write. A writer pages
    /// wide block-index entries into it before sealing; it unlinks when the handle drops and is
    /// swept as an orphan after a crash.
    pub(crate) fn create_index_file(&self) -> Result<(Arc<SpillFile>, File)> {
        self.admit_file()?;
        let seq = self.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let path = self.dir().join(format!("x_{seq}.idx"));
        let file = private_fs::create_new(&path)?;
        self.directory.active_files.fetch_add(1, Ordering::Relaxed);
        self.total_files_created.fetch_add(1, Ordering::Relaxed);
        let handle = Arc::new(SpillFile {
            path,
            tracked_bytes: AtomicU64::new(0),
            directory: Arc::clone(&self.directory),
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

    /// Record `bytes` written to an ephemeral `.spine` run in manager telemetry.
    #[inline]
    pub(crate) fn record_spine_bytes_spilled(&self, bytes: u64) {
        if bytes > 0 {
            self.total_bytes_spilled.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

fn absolute_path(path: &Path) -> io::Result<PathBuf> {
    // Drop trailing separators so symlink_metadata can inspect the final leaf itself.
    Ok(std::path::absolute(path)?.components().collect())
}

fn resolve_spill_root(root: &Path) -> io::Result<PathBuf> {
    let root = absolute_path(root)?;
    // Resolve existing ancestors too, so lazily creating the root does not change its
    // spelling on the next open, including when a configured ancestor is a symlink.
    for ancestor in root.ancestors() {
        match ancestor.canonicalize() {
            Ok(path) if ancestor == root => return Ok(path),
            Ok(path) => return Ok(path.join(root.strip_prefix(ancestor).unwrap())),
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Err(ErrorKind::NotFound.into())
}

fn namespace_name(db_dir: &Path) -> String {
    let path = db_dir.as_os_str();
    #[cfg(unix)]
    let bytes = path.as_bytes().iter().copied();
    #[cfg(windows)]
    let bytes = path.encode_wide().flat_map(u16::to_le_bytes);
    #[cfg(not(any(unix, windows)))]
    let bytes = path.as_encoded_bytes().iter().copied();
    // FNV-1a gives the canonical path a fixed-size name across restarts. The namespace
    // lock also serializes use if two paths hash to the same name.
    let key = bytes.fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    format!("fdb-spill-{key:016x}")
}

fn directory_metadata(dir: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(dir) {
        Ok(metadata) if metadata.is_dir() => Ok(Some(metadata)),
        Ok(_) => Err(io::Error::new(
            ErrorKind::NotADirectory,
            format!("spill directory '{}' must be a directory", dir.display()),
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn restrict_directory_permissions(dir: &Path, metadata: &Metadata) -> io::Result<()> {
    #[cfg(unix)]
    {
        let mode = metadata.mode() & 0o7777;
        let owner_mode = mode & 0o700;
        if mode != owner_mode {
            let directory = File::open(dir)?;
            verify_file_identity(dir, metadata, &directory)?;
            directory.set_permissions(fs::Permissions::from_mode(owner_mode))?;
        }
    }
    #[cfg(not(unix))]
    let _ = (dir, metadata);
    Ok(())
}

fn lock_directory(dir: &Path) -> io::Result<File> {
    let path = dir.join(LOCK_NAME);
    let file = match private_fs::create_new(&path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            // Check the existing leaf before opening it without truncation.
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file() {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("spill lock '{}' must be a regular file", path.display()),
                ));
            }
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            #[cfg(unix)]
            verify_file_identity(&path, &metadata, &file)?;
            file
        }
        Err(err) => return Err(err),
    };
    private_fs::lock_exclusive(&file)?;
    Ok(file)
}

#[cfg(unix)]
fn verify_file_identity(path: &Path, expected: &Metadata, file: &File) -> io::Result<()> {
    let actual = file.metadata()?;
    if (expected.dev(), expected.ino()) != (actual.dev(), actual.ino()) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("spill path '{}' changed during open", path.display()),
        ));
    }
    Ok(())
}

/// Remove orphaned regular `q_<query_id>_<seq>.run`, `s_<spine_id>_<run_id>.spine` and
/// temporary run-index `x_<seq>.idx` files from `dir`.
///
/// An existing directory is locked during cleanup. If a spill manager or file handle
/// owns the lock, returns an I/O error with kind `WouldBlock`.
pub fn sweep_orphan_spill_files(dir: &Path) -> Result<usize> {
    let dir = absolute_path(dir)?;
    if directory_metadata(&dir)?.is_none() {
        return Ok(0);
    }
    let _lock = lock_directory(&dir)?;
    Ok(sweep_locked_directory(&dir)?)
}

fn sweep_locked_directory(dir: &Path) -> io::Result<usize> {
    let mut removed = 0usize;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if !name.to_str().is_some_and(is_spill_file_name) || !entry.file_type()?.is_file() {
            continue;
        }
        match fs::remove_file(entry.path()) {
            Ok(()) => removed += 1,
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        };
    }
    Ok(removed)
}

fn is_spill_file_name(name: &str) -> bool {
    let query_run = name
        .strip_prefix("q_")
        .and_then(|name| name.strip_suffix(".run"))
        .and_then(|name| name.split_once('_'))
        .is_some_and(|(query, seq)| [query, seq].into_iter().all(is_spill_number));
    let spine_run = name
        .strip_prefix("s_")
        .and_then(|name| name.strip_suffix(".spine"))
        .and_then(|name| name.split_once('_'))
        .is_some_and(|(spine, run)| [spine, run].into_iter().all(is_spill_number));
    let index_spool = name
        .strip_prefix("x_")
        .and_then(|name| name.strip_suffix(".idx"))
        .is_some_and(is_spill_number);
    let unmanaged = super::run_index::parse_unmanaged_file_name(name)
        .is_some_and(|(pid, uid)| [pid, uid].into_iter().all(is_spill_number));
    let session_pax = name
        .strip_prefix("t_")
        .and_then(|s| s.strip_suffix(".pax"))
        .and_then(|s| s.split_once('_'))
        .is_some_and(|(id, seq)| [id, seq].into_iter().all(is_spill_number));
    session_pax || query_run || spine_run || index_spool || unmanaged
}

fn is_spill_number(number: &str) -> bool {
    (number == "0" || !number.starts_with('0'))
        && number.bytes().all(|byte| byte.is_ascii_digit())
        && number.parse::<u64>().is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_file_names_are_unique_within_and_across_queries() {
        let mgr = SpillManager::ephemeral();
        let stats = AtomicExecutionStats::default();
        let first = mgr.alloc_query_id();
        let second = mgr.alloc_query_id();
        assert_ne!(first, second);

        let handles = [first, first, second].map(|query_id| {
            let (handle, _) = mgr.create_spill_file(query_id, &stats).unwrap();
            let name = handle.path().file_name().unwrap().to_str().unwrap();
            let sequence = name
                .strip_prefix(&format!("q_{query_id}_"))
                .and_then(|suffix| suffix.strip_suffix(".run"))
                .unwrap();
            assert!(sequence.parse::<u64>().is_ok());
            handle
        });
        let paths = handles.each_ref().map(|handle| handle.path().to_path_buf());
        for (index, path) in paths.iter().enumerate() {
            assert!(path.is_file());
            assert!(!paths[..index].contains(path));
        }
        assert_eq!(mgr.active_file_count(), 3);
        assert_eq!(stats.snapshot().spill_files_created, 3);

        drop(handles);
        assert!(paths.iter().all(|path| !path.exists()));
        assert_eq!(mgr.active_file_count(), 0);
    }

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
        let orphan_spine = tmp.join("s_7_3.spine");
        let orphan_index = tmp.join("x_12.idx");
        let keep = tmp.join("keep.txt");
        let keep_dir = tmp.join("v_1");
        std::fs::write(&orphan, b"stale").unwrap();
        std::fs::write(&orphan_spine, b"stale spine").unwrap();
        std::fs::write(&orphan_index, b"stale index").unwrap();
        let orphan_locations = tmp.join("l_4242_7.loc");
        std::fs::write(&orphan_locations, b"stale locations").unwrap();
        std::fs::write(&keep, b"important").unwrap();
        std::fs::create_dir_all(&keep_dir).unwrap();
        let checkpoint_spine = keep_dir.join("run_1.spine");
        std::fs::write(&checkpoint_spine, b"durable").unwrap();

        let mgr = SpillManager::open(tmp.clone(), true).unwrap();
        assert!(!orphan.exists(), "orphan q_*.run should be swept on open");
        assert!(
            !orphan_spine.exists(),
            "orphan s_*.spine should be swept on open"
        );
        assert!(
            !orphan_index.exists(),
            "orphan x_*.idx should be swept on open"
        );
        assert!(!orphan_locations.exists(), "orphan l_*.loc should be swept");
        assert!(keep.exists(), "unrelated file must not be touched");
        assert!(
            checkpoint_spine.exists(),
            "checkpoint subdirectories must not be touched"
        );

        let stats = AtomicExecutionStats::default();
        let qid = mgr.alloc_query_id();
        let sid = mgr.alloc_spine_id();
        let created_path;
        let spine_path;
        {
            let (sf, _file) = mgr.create_spill_file(qid, &stats).unwrap();
            let (spf, _sfile) = mgr.create_spine_file(sid, 1).unwrap();
            created_path = sf.path().to_path_buf();
            spine_path = spf.path().to_path_buf();
            assert!(created_path.exists());
            assert!(spine_path.exists());
            assert_eq!(mgr.active_file_count(), 2);
            assert_eq!(stats.snapshot().spill_files_created, 1);
        }
        assert!(!created_path.exists(), "SpillFile must unlink on drop");
        assert!(!spine_path.exists(), "Spine SpillFile must unlink on drop");
        assert_eq!(mgr.active_file_count(), 0);

        drop(mgr);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
