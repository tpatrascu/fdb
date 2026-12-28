//! What is left after a power failure if a sync has failed before.
//!
//! `fsync`, `fdatasync` and the functions that write are replaced for this program. They keep what
//! has reached the disk as an image of its own. A sync that fails behaves as on Linux with ext4 or
//! XFS: the pages that it did not write count as clean afterwards, so the next sync succeeds
//! without them, unless somebody writes them again.
//!
//! `FDB_FAILED_SYNC_RUNS` and `FDB_FAILED_SYNC_SEED` make longer runs, for example
//! `FDB_FAILED_SYNC_RUNS=1000 cargo test --release --test failed_sync_tests`.
#![cfg(all(target_os = "linux", target_pointer_width = "64"))]

mod support;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{c_int, c_uint, c_void};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, RwLock};

use fdb::{CdcSubscription, Database, DbConfig, Error, SqlResult, SqlSession, Value};
use support::Rng;

/// Of the page cache. A page of `data.pax` consists of several, so only some of them may be written.
const PAGE: u64 = 4096;

struct File4k {
    /// Keeps the inode from being used for another file.
    file: File,
    /// What has reached the disk.
    disk: Vec<u8>,
    /// What the next sync has to write.
    dirty: BTreeSet<u64>,
    /// What a failed sync has not written. Only the page cache has it.
    lost: BTreeSet<u64>,
}

/// The files of one database.
struct Disk {
    dir: PathBuf,
    /// The start of the name of the file whose sync fails, or `.` for the directory, and how many
    /// syncs of it succeed before.
    fail: Option<(&'static str, usize)>,
    /// Whether the next call that lets the disk begin with a range of `data.pax` fails.
    fail_writeback: bool,
    /// Whether pages that need not have been written are, now and then.
    rng: Option<Rng>,
    files: HashMap<u64, File4k>,
    /// The inode of `wal.log` in the page cache at the last sync of the directory, and on disk.
    log: (u64, u64),
}

/// With their directories, so that nothing has to lock the disk of another test, or its own when a
/// failed assertion is printed.
static DISKS: RwLock<Vec<(PathBuf, Arc<Mutex<Disk>>)>> = RwLock::new(Vec::new());
/// Whether anything is watched. Threads write also when a test does not run.
static ACTIVE: AtomicBool = AtomicBool::new(false);

/// The disk of a file, its path and its inode.
fn watched(fd: c_int) -> Option<(Arc<Mutex<Disk>>, PathBuf, u64)> {
    if !ACTIVE.load(SeqCst) {
        return None;
    }
    let path = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?;
    let disks = DISKS.read().unwrap();
    let (_, disk) = disks.iter().find(|(dir, _)| path.starts_with(dir))?;
    let ino = path.metadata().ok()?.ino();
    Some((Arc::clone(disk), path, ino))
}

impl Disk {
    fn file(&mut self, path: &Path, ino: u64) -> &mut File4k {
        self.files.entry(ino).or_insert_with(|| File4k {
            file: File::open(path).unwrap(),
            disk: Vec::new(),
            dirty: BTreeSet::new(),
            lost: BTreeSet::new(),
        })
    }

    /// Write some of the pages in `dirty`, all without `rng`. Returns the others.
    fn write(&mut self, path: &Path, ino: u64, all: bool) -> BTreeSet<u64> {
        let mut rng = self.rng.take();
        let file = self.file(path, ino);
        let len = file.file.metadata().unwrap().len();
        // The size is not part of a page.
        file.disk.resize(len as usize, 0);
        let mut left = BTreeSet::new();
        for at in std::mem::take(&mut file.dirty) {
            let end = len.min(at + PAGE);
            if at >= end {
                continue;
            }
            if all || rng.as_mut().is_some_and(|rng| rng.below(2) == 0) {
                let page = &mut file.disk[at as usize..end as usize];
                file.file.read_exact_at(page, at).unwrap();
                file.lost.remove(&at);
            } else {
                left.insert(at);
            }
        }
        self.rng = rng;
        left
    }

    /// Returns whether it succeeds.
    fn sync(&mut self, path: &Path, ino: u64) -> bool {
        let is_dir = path == self.dir;
        let name = match is_dir {
            true => ".",
            false => path.file_name().unwrap().to_str().unwrap(),
        };
        let fails = match &mut self.fail {
            Some((start, 0)) if name.starts_with(*start) => true,
            Some((start, skip)) if name.starts_with(*start) => {
                *skip -= 1;
                false
            }
            _ => false,
        };
        if fails {
            self.fail = None;
        }
        if is_dir {
            let now = path.join("wal.log").metadata().map_or(0, |log| log.ino());
            if now != self.log.0 {
                self.log.0 = now;
                if !fails {
                    self.log.1 = now;
                }
            }
            let log = self.log;
            self.files
                .retain(|ino, _| *ino == log.0 || *ino == log.1 || is_there(&self.dir, *ino));
        } else if path.is_file() {
            let left = self.write(path, ino, !fails);
            self.file(path, ino).lost.extend(left);
        }
        !fails
    }

    fn has_failed(&self) -> bool {
        self.fail.is_none()
    }

    /// The page cache forgets some pages that count as clean, as if others needed the memory.
    fn forget(&mut self, rng: &mut Rng) {
        for file in self.files.values_mut() {
            let len = file.file.metadata().unwrap().len();
            for at in std::mem::take(&mut file.lost) {
                let end = len.min(at + PAGE).min(file.disk.len() as u64);
                if at >= end || rng.below(2) == 0 {
                    continue;
                }
                let path = format!("/proc/self/fd/{}", file.file.as_raw_fd());
                let to = File::options().write(true).open(path).unwrap();
                let page = &file.disk[at as usize..end as usize];
                // SAFETY: `page` is valid for its length. The replaced function would call this file
                // dirty.
                let written = unsafe {
                    let page_ptr = page.as_ptr().cast::<c_void>();
                    libc::syscall(libc::SYS_pwrite64, to.as_raw_fd(), page_ptr, page.len(), at)
                };
                assert_eq!(written as usize, page.len());
            }
        }
    }
}

fn is_there(dir: &Path, ino: u64) -> bool {
    std::fs::read_dir(dir).is_ok_and(|mut entries| {
        entries.any(|entry| {
            let entry = entry.unwrap();
            entry.ino() == ino
                || (entry.file_type().is_ok_and(|kind| kind.is_dir())
                    && is_there(&entry.path(), ino))
        })
    })
}

use std::os::unix::fs::DirEntryExt;

fn sync(fd: c_int, call: i64) -> c_int {
    if let Some((disk, path, ino)) = watched(fd)
        && !disk.lock().unwrap().sync(&path, ino)
    {
        // SAFETY: always points to the `errno` of this thread.
        unsafe { *libc::__errno_location() = libc::EIO };
        return -1;
    }
    // Nothing here depends on the real disk.
    let _ = call;
    0
}

/// # Safety
/// As for `fdatasync` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fdatasync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fdatasync)
}

/// # Safety
/// As for `fsync` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fsync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fsync)
}

/// Only begins to write, so nothing may rely on what it has done. If it fails, the pages count as
/// clean afterwards, as after a failed sync.
///
/// # Safety
/// As for `sync_file_range` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sync_file_range(fd: c_int, at: i64, len: i64, flags: c_uint) -> c_int {
    let Some((disk, path, ino)) = watched(fd) else {
        // SAFETY: takes no pointers.
        return unsafe { libc::syscall(libc::SYS_sync_file_range, fd, at, len, flags) as c_int };
    };
    let mut disk = disk.lock().unwrap();
    if !std::mem::take(&mut disk.fail_writeback) {
        return 0;
    }
    let file = disk.file(&path, ino);
    let range = at as u64..(at + len) as u64;
    let lost: Vec<_> = file.dirty.range(range).copied().collect();
    for at in lost {
        file.dirty.remove(&at);
        file.lost.insert(at);
    }
    // SAFETY: always points to the `errno` of this thread.
    unsafe { *libc::__errno_location() = libc::EIO };
    -1
}

/// Do `write`, which writes `len` bytes at `at`, and remember which pages have to be synced.
fn track(fd: c_int, at: i64, len: usize, write: impl FnOnce() -> isize) -> isize {
    let Some((disk, path, ino)) = watched(fd).filter(|(_, path, _)| path.is_file()) else {
        return write();
    };
    // Not between the write and a sync.
    let mut disk = disk.lock().unwrap();
    let written = write();
    if written > 0 {
        assert!(written as usize <= len);
        let unit = PAGE;
        let (first, last) = (at as u64 / unit, (at as u64 + written as u64 - 1) / unit);
        let pages = (first..=last).map(|page| page * unit);
        disk.file(&path, ino).dirty.extend(pages);
    }
    written
}

/// # Safety
/// As for `write` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn write(fd: c_int, buf: *const c_void, len: usize) -> isize {
    // SAFETY: has no requirements. It fails for a pipe, which is not watched anyway.
    let at = match ACTIVE.load(SeqCst) {
        true => unsafe { libc::lseek(fd, 0, libc::SEEK_CUR) },
        false => 0,
    };
    // SAFETY: the caller promises that `buf` is valid for `len` bytes.
    track(fd, at, len, || unsafe {
        libc::syscall(libc::SYS_write, fd, buf, len) as isize
    })
}

/// # Safety
/// As for `pwrite64` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pwrite64(fd: c_int, buf: *const c_void, len: usize, at: i64) -> isize {
    // SAFETY: as in `write`.
    track(fd, at, len, || unsafe {
        libc::syscall(libc::SYS_pwrite64, fd, buf, len, at) as isize
    })
}

type Rows = BTreeMap<i64, i64>;

struct Test {
    base: PathBuf,
    dir: PathBuf,
    disk: Arc<Mutex<Disk>>,
    config: DbConfig,
}

impl Drop for Test {
    fn drop(&mut self) {
        let mut disks = DISKS.write().unwrap();
        disks.retain(|(_, disk)| !Arc::ptr_eq(disk, &self.disk));
        ACTIVE.store(!disks.is_empty(), SeqCst);
        drop(disks);
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

impl Test {
    fn new(name: &str, config: DbConfig, rng: Option<Rng>) -> Self {
        let base =
            std::env::temp_dir().join(format!("fdb_failed_sync_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(base.join("db")).unwrap();
        let dir = base.join("db").canonicalize().unwrap();
        let disk = Arc::new(Mutex::new(Disk {
            dir: dir.clone(),
            fail: None,
            fail_writeback: false,
            rng,
            files: HashMap::new(),
            log: (0, 0),
        }));
        let watched = (dir.clone(), Arc::clone(&disk));
        DISKS.write().unwrap().push(watched);
        ACTIVE.store(true, SeqCst);
        Self {
            base,
            dir,
            disk,
            config,
        }
    }

    /// A database with an empty table.
    fn start(name: &str) -> (Self, SqlSession) {
        let test = Self::new(name, DbConfig::default(), None);
        let mut session = test.open().unwrap();
        session
            .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR)")
            .unwrap();
        (test, session)
    }

    fn open(&self) -> fdb::Result<SqlSession> {
        let db = Database::open(&self.dir, self.config.clone())?;
        Ok(SqlSession::new(Arc::new(db)))
    }

    fn fail(&self, name: &'static str, skip: usize) {
        self.disk.lock().unwrap().fail = Some((name, skip));
    }

    fn has_failed(&self) -> bool {
        self.disk.lock().unwrap().has_failed()
    }

    /// The files after a power failure now, or after the process was only killed.
    fn copy(&self, power: bool) -> PathBuf {
        let to = self.base.join(if power { "power" } else { "killed" });
        let _ = std::fs::remove_dir_all(&to);
        self.copy_dir(&self.dir, &to, &mut self.disk.lock().unwrap(), power);
        to
    }

    fn copy_dir(&self, from: &Path, to: &Path, disk: &mut Disk, power: bool) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            let to = to.join(path.file_name().unwrap());
            if path.is_dir() {
                self.copy_dir(&path, &to, disk, power);
                continue;
            }
            let mut ino = path.metadata().unwrap().ino();
            if power && path == self.dir.join("wal.log") {
                ino = disk.log.1;
            }
            let bytes = match disk.files.get(&ino) {
                Some(_) if power => {
                    // Without a sync, the kernel may have written any of the others.
                    let len = disk.files[&ino].disk.len();
                    let before = disk.files[&ino].dirty.clone();
                    if disk.rng.is_some() && len > 0 {
                        disk.write(&path, ino, false);
                    }
                    disk.files.get_mut(&ino).unwrap().dirty = before;
                    disk.files[&ino].disk.clone()
                }
                _ => std::fs::read(&path).unwrap(),
            };
            std::fs::write(to, bytes).unwrap();
        }
    }

    /// `saved` is there, whether only the process ends or the power fails.
    fn check(&self, saved: &Rows) {
        for power in [false, true] {
            let found = self.read_copy(power);
            let right = (saved.iter()).filter(|(id, n)| found.get(id) == Some(n));
            let right = right.count();
            assert_eq!((right, found.len()), (saved.len(), saved.len()), "{power}");
        }
    }

    fn read_copy(&self, power: bool) -> Rows {
        let db = Database::open(self.copy(power), self.config.clone())
            .unwrap_or_else(|err| panic!("power {power}: {err}"));
        let mut session = SqlSession::new(Arc::new(db));
        read(&mut session, "SELECT id, n FROM t").unwrap()
    }
}

fn read(session: &mut SqlSession, sql: &str) -> Result<Rows, Error> {
    let SqlResult::Query { rows, .. } = session.execute(sql)? else {
        panic!("{sql}");
    };
    Ok(rows
        .into_iter()
        .map(|row| match row[..] {
            [Value::Int64(id), Value::Int64(n)] => (id, n),
            _ => panic!("{row:?}"),
        })
        .collect())
}

fn insert(session: &mut SqlSession, id: i64, len: usize) -> fdb::Result<()> {
    let pad = "p".repeat(len);
    let result = session.execute(&format!("INSERT INTO t VALUES ({id}, 1, '{pad}')"));
    result.map(drop)
}

/// The database cannot be written until it is opened again, but still be read.
fn is_read_only(session: &mut SqlSession, saved: &Rows) {
    for sql in [
        "INSERT INTO t VALUES (-7, 1, '')",
        "UPDATE t SET n = 7",
        "DELETE FROM t",
        "TRUNCATE t",
        "DROP TABLE t",
        "CREATE TABLE other (id BIGINT)",
        "CREATE INDEX other ON t (n)",
        "ALTER TABLE t ADD COLUMN other BIGINT",
        "CREATE VIEW other AS SELECT id FROM t",
        "CREATE MATERIALIZED VIEW other AS SELECT id FROM t",
        "CREATE USER other",
        "VACUUM t",
        "CHECKPOINT",
    ] {
        let result = session.execute(sql);
        assert!(
            matches!(
                result,
                Err(Error::RecoveryRequired(
                    fdb::RecoveryCause::PriorSyncFailure
                ))
            ),
            "{sql}: {result:?}"
        );
        assert!(!session.in_transaction(), "{sql}");
    }
    assert_eq!(&read(session, "SELECT id, n FROM t").unwrap(), saved);
    // Also inside of a transaction, which can be ended.
    session.execute("BEGIN").unwrap();
    assert_eq!(&read(session, "SELECT id, n FROM t").unwrap(), saved);
    assert!(insert(session, -7, 1).is_err());
    let _ = session.execute("ROLLBACK");
    assert!(!session.in_transaction());
    assert_eq!(&read(session, "SELECT id, n FROM t").unwrap(), saved);
}

/// A commit fails with its sync.
fn commits_after_a_failed_one(name: &str, len: usize, group: bool) {
    let mut config = DbConfig::default();
    config.group_commit.enabled = group;
    let (mut test, session) = Test::start(name);
    drop(session);
    test.config = config;
    let mut session = test.open().unwrap();
    let mut saved = Rows::new();
    for id in 0..3 {
        insert(&mut session, id, 10).unwrap();
        saved.insert(id, 1);
    }
    assert!(!session.db().needs_recovery());
    test.fail("wal.log", 0);
    let failed = insert(&mut session, 100, len);
    let Err(Error::CommitOutcomeUnknown { commit_error, .. }) = failed else {
        panic!("{failed:?}");
    };
    assert!(
        matches!(
            &*commit_error,
            Error::RecoveryRequired(fdb::RecoveryCause::SyncFailed { file, .. }) if file == "wal.log"
        ),
        "{commit_error:?}"
    );
    assert!(session.db().needs_recovery());
    is_read_only(&mut session, &saved);
    // Only the database could know that it was not committed.
    for power in [false, true] {
        let mut found = test.read_copy(power);
        found.remove(&100);
        assert_eq!(found, saved, "power {power}");
    }

    drop(session);
    let mut session = test.open().unwrap();
    assert!(!session.db().needs_recovery());
    let mut saved = read(&mut session, "SELECT id, n FROM t").unwrap();
    test.check(&saved);
    for id in 3..11 {
        insert(&mut session, id, 10).unwrap();
        saved.insert(id, 1);
    }
    test.check(&saved);
}

#[test]
fn a_failed_commit_of_one_page_is_the_last_one() {
    commits_after_a_failed_one("one_page", 10, true);
}

#[test]
fn a_failed_commit_of_many_pages_is_the_last_one() {
    commits_after_a_failed_one("many_pages", 6000, true);
    commits_after_a_failed_one("many_pages_serial", 6000, false);
}

#[test]
fn threads_lose_no_commit_after_a_failed_sync() {
    let (test, session) = Test::start("threads");
    let saved = Mutex::new(Rows::new());
    let failures = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for thread in 0..16 {
            let (db, saved, failures, test) = (Arc::clone(session.db()), &saved, &failures, &test);
            scope.spawn(move || {
                let mut session = SqlSession::new(db);
                for n in 0..20 {
                    if (thread, n) == (0, 5) {
                        test.fail("wal.log", 0);
                    }
                    let id = thread * 100 + n;
                    match insert(&mut session, id, 300) {
                        Ok(()) => drop(saved.lock().unwrap().insert(id, 1)),
                        Err(Error::CommitOutcomeUnknown { .. } | Error::RecoveryRequired(_)) => {
                            failures.fetch_add(1, SeqCst);
                        }
                        Err(err) => panic!("{err:?}"),
                    }
                }
            });
        }
    });
    assert!(failures.into_inner() > 0);
    let saved = saved.into_inner().unwrap();
    for power in [false, true] {
        let found = test.read_copy(power);
        assert!(saved.iter().all(|(id, n)| found.get(id) == Some(n)));
    }
}

fn update_all(session: &mut SqlSession) -> Rows {
    for id in 0..200 {
        insert(session, id, 1000).unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    session.execute("UPDATE t SET n = 2").unwrap();
    (0..200).map(|id| (id, 2)).collect()
}

/// After a failed sync of `name` in a checkpoint, nothing is lost by going on, neither before nor
/// after opening again.
fn checkpoint_that_fails(
    test: &Test,
    mut session: SqlSession,
    (name, skip): (&'static str, usize),
    saved: &Rows,
) {
    test.fail(name, skip);
    let failed = session.execute("CHECKPOINT").map(drop);
    assert!(test.has_failed(), "{name} was not synced");
    assert!(session.db().needs_recovery());
    assert!(
        matches!(
            &failed,
            Err(Error::RecoveryRequired(
                fdb::RecoveryCause::SyncFailed { .. }
            ))
        ) && failed.as_ref().unwrap_err().to_string().contains("reopen"),
        "{failed:?}"
    );
    is_read_only(&mut session, saved);
    test.check(saved);
    drop(session);
    let mut session = test.open().unwrap();
    test.check(saved);
    session.execute("CHECKPOINT").unwrap();
    test.check(saved);
    let mut saved = saved.clone();
    insert(&mut session, 1000, 10).unwrap();
    saved.insert(1000, 1);
    test.check(&saved);
}

#[test]
fn a_failed_checkpoint_loses_no_new_rows() {
    let (test, mut session) = Test::start("new_rows");
    let mut saved = Rows::new();
    for id in 0..200 {
        insert(&mut session, id, 1000).unwrap();
        saved.insert(id, 1);
    }
    checkpoint_that_fails(&test, session, ("data.pax", 0), &saved);
}

#[test]
fn a_failed_checkpoint_loses_no_updated_rows() {
    // `data.pax` is synced twice, first while others may write.
    for (name, skip) in [("data.pax", 0), ("data.pax", 1), (".", 0)] {
        let (test, mut session) = Test::start(&format!("updated_{}_{skip}", name.len()));
        let saved = update_all(&mut session);
        checkpoint_that_fails(&test, session, (name, skip), &saved);
    }
}

/// Nothing refers to the new log yet, so this one can be tried again.
#[test]
fn a_new_log_that_cannot_be_synced_is_dropped() {
    let (test, mut session) = Test::start("new_log");
    let saved = update_all(&mut session);
    test.fail("wal.checkpoint", 0);
    let failed = session.execute("CHECKPOINT").map(drop);
    assert!(matches!(failed, Err(Error::Io(_))), "{failed:?}");
    test.check(&saved);
    session.execute("CHECKPOINT").unwrap();
    test.check(&saved);
    // The same while opening.
    test.fail("wal.checkpoint", 0);
    drop(session);
    assert!(test.open().is_err());
    test.check(&saved);
    drop(test.open().unwrap());
    let names = std::fs::read_dir(&test.dir).unwrap();
    let mut names = names.map(|entry| entry.unwrap().file_name());
    assert!(!names.any(|name| name.to_str().unwrap().starts_with("wal.checkpoint")));
}

/// Every sync of an opening after a crash fails once.
#[test]
fn a_failed_opening_loses_nothing() {
    for name in ["data.pax", "wal.checkpoint", ".", "seg_", "wal.log"] {
        for skip in 0..5 {
            let (test, mut session) = Test::start(&format!("opening_{}_{skip}", name.len()));
            let db = Arc::clone(session.db());
            db.create_cdc_slot(
                "slot",
                db.latest_commit_ts() + 1,
                CdcSubscription::AllTables,
            )
            .unwrap();
            drop(db);
            let saved = update_all(&mut session);
            drop(session);
            test.fail(name, skip);
            let failed = test.open().err();
            assert_eq!(
                failed.is_some(),
                test.has_failed(),
                "{name} {skip}: {failed:?}"
            );
            if failed.is_none() {
                assert!(
                    skip > 0 || name.starts_with("seg_") || name == "wal.log",
                    "{name}"
                );
                break;
            }
            test.check(&saved);
            let mut session = test.open().unwrap();
            test.check(&saved);
            session.execute("CHECKPOINT").unwrap();
            test.check(&saved);
        }
    }
}

/// The first checkpoint comes after a commit, so until then only `data.pax` has some pages.
#[test]
fn a_database_whose_creation_failed_can_be_used() {
    for name in ["data.pax", "."] {
        let test = Test::new(&format!("create_{}", name.len()), DbConfig::default(), None);
        test.fail(name, 0);
        assert!(test.open().is_err());
        let mut session = test.open().unwrap();
        session
            .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR)")
            .unwrap();
        insert(&mut session, 1, 10).unwrap();
        test.check(&Rows::from([(1, 1)]));
    }
}

/// The commits that a slot of the change log still has to give out.
fn changes(dir: &Path) -> Vec<u64> {
    let db = Database::open(dir, DbConfig::default()).unwrap();
    assert!(db.cdc_degradation().is_none(), "{:?}", db.cdc_degradation());
    let mut reader = db.open_cdc_reader(1, None).unwrap();
    std::iter::from_fn(|| reader.next_batch().unwrap().map(|batch| batch.commit_ts)).collect()
}

#[test]
fn the_change_log_loses_nothing() {
    // `CHECKPOINT` syncs a segment twice, first while others may write.
    for skip in 0..2 {
        let (test, mut session) = Test::start(&format!("changes_{skip}"));
        let db = Arc::clone(session.db());
        db.create_cdc_slot("slot", 1, CdcSubscription::AllTables)
            .unwrap();
        let mut saved = Rows::new();
        for id in 0..50 {
            insert(&mut session, id, 1000).unwrap();
            saved.insert(id, 1);
        }
        test.fail("seg_", skip);
        let failed = session.execute("CHECKPOINT").map(drop);
        assert!(
            matches!(
                &failed,
                Err(Error::RecoveryRequired(fdb::RecoveryCause::SyncFailed { file, .. }))
                    if file == "a CDC segment"
            ),
            "{failed:?}"
        );
        assert!(db.needs_recovery());
        is_read_only(&mut session, &saved);
        drop(db);
        drop(session);
        let expected = changes(&test.copy(false));
        assert!(expected.len() >= 50);
        assert_eq!(changes(&test.copy(true)), expected);
        let mut session = test.open().unwrap();
        session.execute("CHECKPOINT").unwrap();
        drop(session);
        assert_eq!(changes(&test.copy(true)), expected);
    }
}

/// Changed pages that make room for others go to the disk early. An error of that is as final as one
/// of a sync.
#[test]
fn a_failed_writeback_of_an_evicted_page_is_the_last_write() {
    let (mut test, session) = Test::start("writeback");
    drop(session);
    test.config.buffer_pool_pages = 24;
    let mut session = test.open().unwrap();
    // Short enough to be in the leaves, of which there are more than the pool can hold.
    let pad = "p".repeat(700);
    let mut saved = Rows::new();
    for start in (0..3000).step_by(100) {
        let rows = start..start + 100;
        let values = rows.clone().map(|id| format!("({id}, 1, '{pad}')"));
        let values = values.collect::<Vec<_>>().join(", ");
        session
            .execute(&format!("INSERT INTO t VALUES {values}"))
            .unwrap();
        saved.extend(rows.map(|id| (id, 1)));
    }
    assert!(session.db().stats().buffer_pool.written_evictions > 0);
    test.disk.lock().unwrap().fail_writeback = true;
    // Changes many pages, but no row gets another value.
    let failed = (0..3000).step_by(10).find_map(|id| {
        let sql = format!("UPDATE t SET n = 1 WHERE id = {id}");
        session.execute(&sql).err()
    });
    // The writeback runs in the background, so any later step can be the first one to notice, also
    // that of a commit whose record is already written.
    let cause = match &failed {
        Some(Error::RecoveryRequired(cause)) => cause,
        Some(Error::CommitOutcomeUnknown { commit_error, .. }) => match &**commit_error {
            Error::RecoveryRequired(cause) => cause,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert!(cause.is_sync_failure(), "{cause:?}");
    assert!(session.db().needs_recovery());
    is_read_only(&mut session, &saved);
    test.check(&saved);
    drop(session);
    let mut session = test.open().unwrap();
    session.execute("CHECKPOINT").unwrap();
    test.check(&saved);
}

/// Rows that are not in memory can be read although changed pages cannot be written anymore.
#[test]
fn a_small_pool_can_be_read_after_a_failed_sync() {
    let (mut test, mut session) = Test::start("small_pool");
    // Short enough to be in the leaves, of which there are more than the pool can hold.
    let pad = "p".repeat(700);
    for start in (0..1600).step_by(100) {
        let values: Vec<_> = (start..start + 100)
            .map(|id| format!("({id}, 1, '{pad}')"))
            .collect();
        session
            .execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
            .unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    drop(session);
    test.config.buffer_pool_pages = 24;
    let mut session = test.open().unwrap();
    session.execute("BEGIN").unwrap();
    session
        .execute("UPDATE t SET n = 5 WHERE id < 100")
        .unwrap();
    test.fail("wal.log", 0);
    assert!(session.execute("COMMIT").is_err());
    let expected: Rows = (0..1600).map(|id| (id, 1)).collect();
    assert_eq!(read(&mut session, "SELECT id, n FROM t").unwrap(), expected);
    // One by one, because a scan of the whole table only uses a few frames.
    for id in (0..1600).step_by(10).chain((0..1600).step_by(10)) {
        let sql = format!("SELECT id, n FROM t WHERE id = {id}");
        assert_eq!(read(&mut session, &sql).unwrap(), Rows::from([(id, 1)]));
    }
}

/// Recovery finds the pages of a dropped table already on the list of free pages. Only the page cache
/// may have them so.
#[test]
fn free_pages_can_be_used_after_a_failed_sync() {
    let (test, mut session) = Test::start("free_pages");
    session
        .execute("CREATE TABLE dropped (id BIGINT PRIMARY KEY, pad VARCHAR)")
        .unwrap();
    let pad = "p".repeat(6000);
    for id in 0..100 {
        session
            .execute(&format!("INSERT INTO dropped VALUES ({id}, '{pad}')"))
            .unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    session.execute("DROP TABLE dropped").unwrap();
    test.fail("data.pax", 0);
    assert!(session.execute("CHECKPOINT").is_err());
    drop(session);
    let mut session = test.open().unwrap();
    session.execute("CHECKPOINT").unwrap();
    drop(session);

    let copy = test.copy(true);
    let db = Database::open(copy, test.config.clone()).unwrap();
    let pages = db.stats().total_pages_allocated;
    let mut session = SqlSession::new(Arc::new(db));
    for id in 0..90 {
        insert(&mut session, id, 6000).unwrap();
    }
    let rows: Rows = (0..90).map(|id| (id, 1)).collect();
    assert_eq!(read(&mut session, "SELECT id, n FROM t").unwrap(), rows);
    assert_eq!(session.db().stats().total_pages_allocated, pages);
}

/// Change `rows` like the statement that is returned.
fn change(rng: &mut Rng, step: i64, rows: &mut Rows) -> String {
    match rng.below(8) {
        0..=4 => {
            let ids = step * 100..step * 100 + 1 + rng.below(40) as i64;
            rows.extend(ids.clone().map(|id| (id, id)));
            let pad = "p".repeat(rng.below(3000));
            let values: Vec<_> = ids.map(|id| format!("({id}, {id}, '{pad}')")).collect();
            format!("INSERT INTO t VALUES {}", values.join(", "))
        }
        5 | 6 => {
            let m = 2 + rng.below(9) as i64;
            (rows.iter_mut().filter(|(id, _)| *id % m == 0)).for_each(|(_, n)| *n += 1);
            format!("UPDATE t SET n = n + 1 WHERE id % {m} = 0")
        }
        _ => {
            let m = 3 + rng.below(9) as i64;
            rows.retain(|id, _| id % m != 0);
            format!("DELETE FROM t WHERE id % {m} = 0")
        }
    }
}

/// One database with random statements, failed syncs and power failures. Returns how many syncs
/// failed.
fn run(seed: u64) -> usize {
    let mut rng = Rng(seed);
    rng.below(1);
    let mut config = DbConfig {
        buffer_pool_pages: 48,
        ..DbConfig::default()
    };
    config.group_commit.enabled = seed.is_multiple_of(2);
    config.group_commit.auto_flush_bytes = [4096, 64 << 10, 1 << 20][rng.below(3)];
    let mut test = Test::new(&format!("random_{seed}"), config, Some(Rng(seed + 1)));
    let mut session = test.open().unwrap();
    session
        .execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR);
             CREATE INDEX tn ON t (n);
             CREATE MATERIALIZED VIEW dur AS SELECT id, n FROM t;",
        )
        .unwrap();
    // Every state that is possible after what the database has said.
    let mut states = vec![Rows::new()];
    // Whether the index `other` exists, if that is certain.
    let mut index = Some(false);
    let mut failures = 0;
    let mut log = Vec::new();
    const FILES: [&str; 6] = [
        "wal.log",
        "wal.log",
        "data.pax",
        ".",
        "seg_",
        "wal.checkpoint",
    ];
    // A row that only shows whether anything can be written.
    const PROBE: i64 = -1;
    for step in 0..90 {
        if test.has_failed() && rng.below(8) == 0 {
            let fail = (rng.pick(&FILES), rng.below(3));
            log.push(format!("{step}: fail {fail:?}"));
            test.fail(fail.0, fail.1);
        }
        let mut next = states[0].clone();
        let mut next_index = index;
        let (writes, sql) = match rng.below(12) {
            0 | 1 => (false, "CHECKPOINT".into()),
            2 => (false, "VACUUM t".into()),
            3 => {
                next_index = index.map(|exists| !exists);
                let sql = match index {
                    Some(false) => "CREATE INDEX other ON t (n, id)",
                    _ => "DROP INDEX other",
                };
                (false, sql.into())
            }
            4 => {
                let commits = rng.below(3) > 0;
                let end = if commits { "COMMIT" } else { "ROLLBACK" };
                let sql = (0..2 + rng.below(3) as i64)
                    .map(|i| change(&mut rng, step * 10 + 2000 + i, &mut next))
                    .collect::<Vec<_>>()
                    .join("; ");
                (commits, format!("BEGIN; {sql}; {end}"))
            }
            _ => (true, change(&mut rng, step, &mut next)),
        };
        let result = session.execute_batch(&sql).map(|_| ());
        if session.in_transaction() {
            let _ = session.execute("ROLLBACK");
        }
        let start = &sql[..sql.len().min(60)];
        log.push(format!("{step}: {start}: {result:?}"));
        match &result {
            Ok(()) if writes => states = vec![next],
            Ok(()) => index = next_index,
            Err(Error::CommitOutcomeUnknown { .. }) => states.push(next),
            Err(Error::RecoveryRequired(cause)) if cause.is_sync_failure() => {
                if next_index != index {
                    index = None;
                }
            }
            // Of a statement, which is then rolled back, or of a checkpoint or DDL.
            Err(Error::Io(_)) => {
                if next_index != index {
                    index = None;
                }
            }
            Err(err) => panic!("seed {seed}: {err}: {log:#?}"),
        }
        if let Ok(rows) = read(&mut session, "SELECT id, n FROM t") {
            assert!(rows == states[0], "seed {seed}, while open: {log:#?}");
        }
        let failed = insert(&mut session, PROBE, 0);
        let is_final = match failed {
            Err(Error::RecoveryRequired(_) | Error::CommitOutcomeUnknown { .. }) => true,
            // Not final, or this is what has failed now. The row stays out of `states`.
            _ => {
                let _ = session.execute("DELETE FROM t WHERE id = -1");
                let after = insert(&mut session, PROBE, 0);
                let _ = session.execute("DELETE FROM t WHERE id = -1");
                after.is_err()
            }
        };
        if !is_final && rng.below(12) != 0 {
            continue;
        }

        // The process ends, and maybe the power fails before the database is opened again.
        failures += usize::from(is_final);
        let power = rng.below(2) == 0;
        log.push(format!("{step}: power {power}, final {is_final}"));
        if power {
            let mut copy = Test::new(&format!("random_{seed}_{step}"), test.config.clone(), None);
            let files = test.copy(true);
            drop(session);
            // Through the replaced functions, and everything is on disk.
            std::fs::remove_dir(&copy.dir).unwrap();
            copy_synced(&files, &copy.dir);
            File::open(&copy.dir).unwrap().sync_all().unwrap();
            copy.disk.lock().unwrap().rng = Some(Rng(seed * 1000 + step as u64 + 1));
            std::mem::swap(&mut test, &mut copy);
        } else {
            drop(session);
            let mut disk = test.disk.lock().unwrap();
            disk.fail = None;
            disk.forget(&mut rng);
        }
        if rng.below(3) == 0 {
            let fail = (rng.pick(&FILES), rng.below(3));
            test.fail(fail.0, fail.1);
            if let Err(err) = test.open() {
                log.push(format!("{step}: opening: {fail:?}: {err}"));
                assert!(test.has_failed(), "seed {seed}: {log:#?}");
                failures += 1;
                test.disk.lock().unwrap().forget(&mut rng);
            }
            test.disk.lock().unwrap().fail = None;
        }
        session = (test.open()).unwrap_or_else(|err| panic!("seed {seed}: {err}: {log:#?}"));
        for sql in [
            "SELECT id, n FROM t",
            "SELECT id, n FROM t WHERE n >= -5 ORDER BY n",
            "SELECT id, n FROM dur",
        ] {
            let mut rows = read(&mut session, sql).unwrap();
            rows.remove(&PROBE);
            assert!(states.contains(&rows), "seed {seed}: {sql}: {log:#?}");
            // The others have to agree, and it stays like this.
            states = vec![rows];
        }
        let exists = session.db().index_exists("other");
        assert!(
            index.is_none_or(|index| index == exists),
            "{seed}: {log:#?}"
        );
        index = Some(exists);
        let _ = session.execute("DELETE FROM t WHERE id = -1");
    }
    let mut rows = test.read_copy(true);
    rows.remove(&PROBE);
    assert!(states.contains(&rows), "seed {seed}: at the end: {log:#?}");
    failures
}

fn copy_synced(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let to = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_synced(&path, &to);
        } else {
            std::fs::write(&to, std::fs::read(&path).unwrap()).unwrap();
            File::open(&to).unwrap().sync_all().unwrap();
        }
    }
}

#[test]
fn random_failed_syncs_and_power_failures_lose_no_commit() {
    let env = |name, default| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let first = env("FDB_FAILED_SYNC_SEED", 1);
    let end = first + env("FDB_FAILED_SYNC_RUNS", 24);
    let next = AtomicU64::new(first);
    let failures = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, SeqCst);
                    if seed >= end {
                        break;
                    }
                    failures.fetch_add(run(seed), SeqCst);
                }
            });
        }
    });
    let failures = failures.into_inner();
    println!("{failures} syncs failed");
    assert!(failures > 0);
}
