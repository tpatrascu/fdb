//! Reproduction for BUG_REPORT.md. Copy it to `tests/` to run it.
//!
//! One sync fails. As on Linux, the pages it should have written count as clean afterwards: the
//! next sync succeeds without them, unless they are changed again. Then the power fails.
//!
//! `fsync` and `fdatasync` of the C library are replaced for this program. They compare each file
//! with its state at the last sync to learn which pages are dirty, and keep what has reached the
//! disk as an image of its own.
#![cfg(target_os = "linux")]
use std::collections::HashMap;
use std::ffi::c_int;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

const PAGE: usize = 4096;

#[derive(Default)]
struct Image {
    /// The file at the last sync, failed or not. What differs from it is dirty.
    seen: Vec<u8>,
    /// What has reached the disk.
    disk: Vec<u8>,
}

#[derive(Default)]
struct Disk {
    dir: PathBuf,
    fail: Option<&'static str>,
    /// How many pages the failed sync should have written.
    failed: usize,
    files: HashMap<u64, Image>,
}

static DISK: Mutex<Option<Disk>> = Mutex::new(None);
/// The tests take turns, because there is one `DISK`.
static TURN: Mutex<()> = Mutex::new(());

fn sync(fd: c_int, call: i64) -> c_int {
    let mut disk = DISK.lock().unwrap();
    if let (Some(disk), Ok(path)) = (
        &mut *disk,
        std::fs::read_link(format!("/proc/self/fd/{fd}")),
    ) && path.starts_with(&disk.dir)
        && path.is_file()
    {
        let now = std::fs::read(&path).unwrap();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        let fails = disk.fail.is_some_and(|f| f == name);
        let image = disk
            .files
            .entry(path.metadata().unwrap().ino())
            .or_default();
        let page = |v: &[u8], at: usize| v.get(at..v.len().min(at + PAGE)).map(<[u8]>::to_vec);
        let dirty: Vec<usize> = (0..now.len())
            .step_by(PAGE)
            .filter(|&at| page(&now, at) != page(&image.seen, at))
            .collect();
        image.disk.resize(now.len(), 0);
        if !fails {
            for &at in &dirty {
                let end = now.len().min(at + PAGE);
                image.disk[at..end].copy_from_slice(&now[at..end]);
            }
        }
        image.seen = now;
        if fails {
            disk.fail = None;
            disk.failed = dirty.len();
            // SAFETY: always points to the `errno` of this thread.
            unsafe { *libc::__errno_location() = libc::EIO };
            return -1;
        }
    }
    // SAFETY: has no requirements for the memory.
    unsafe { libc::syscall(call, fd) as c_int }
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

/// The files after a power failure now, or after the process was only killed.
fn copy(from: &Path, to: &Path, power: bool) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let to = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy(&path, &to, power);
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        if power
            && let Some(image) = DISK
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .files
                .get(&path.metadata().unwrap().ino())
        {
            bytes = image.disk.clone();
        }
        std::fs::write(to, bytes).unwrap();
    }
}

struct Test {
    base: PathBuf,
    dir: PathBuf,
    _turn: MutexGuard<'static, ()>,
}

fn start(name: &str) -> (Test, SqlSession) {
    let turn = TURN.lock().unwrap_or_else(|err| err.into_inner());
    let base = std::env::temp_dir().join(format!("fdb_failed_sync_{name}"));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(base.join("db")).unwrap();
    let dir = base.join("db").canonicalize().unwrap();
    *DISK.lock().unwrap_or_else(|err| err.into_inner()) = Some(Disk {
        dir: dir.clone(),
        ..Disk::default()
    });
    let mut session = open(&dir).unwrap();
    let sql = "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT, pad VARCHAR)";
    session.execute(sql).unwrap();
    let test = Test {
        base,
        dir,
        _turn: turn,
    };
    (test, session)
}

impl Drop for Test {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn open(dir: &Path) -> fdb::Result<SqlSession> {
    let db = Database::open(dir, DbConfig::default())?;
    Ok(SqlSession::new(Arc::new(db)))
}

fn fail_next(name: &'static str) {
    DISK.lock().unwrap().as_mut().unwrap().fail = Some(name);
}

fn failed_pages() -> usize {
    DISK.lock().unwrap().as_ref().unwrap().failed
}

fn insert(session: &mut SqlSession, id: i64, len: usize) -> fdb::Result<()> {
    let pad = "p".repeat(len);
    let result = session.execute(&format!("INSERT INTO t VALUES ({id}, 1, '{pad}')"));
    result.map(drop)
}

type Rows = Vec<(i64, i64)>;

fn read(dir: &Path) -> Result<Rows, String> {
    let mut session = open(dir).map_err(|err| format!("cannot be opened: {err}"))?;
    match session.execute("SELECT id, n FROM t ORDER BY id") {
        Ok(SqlResult::Query { rows, .. }) => Ok(rows
            .iter()
            .map(|row| match row[..] {
                [Value::Int64(id), Value::Int64(n)] => (id, n),
                _ => panic!("{row:?}"),
            })
            .collect()),
        other => Err(format!("cannot be read: {other:?}")),
    }
}

/// Everything that was reported as saved has to be there, whether only the process ends or the
/// power fails.
fn check(test: &Test, saved: &Rows) {
    for (name, power) in [("killed", false), ("power", true)] {
        let to = test.base.join(name);
        copy(&test.dir, &to, power);
        let found = read(&to).unwrap_or_else(|err| panic!("{name}: the database {err}"));
        let right = saved.iter().filter(|row| found.contains(row)).count();
        println!("{name}: {right} of {} saved rows are right", saved.len());
        assert_eq!((right, found.len()), (saved.len(), saved.len()), "{name}");
    }
}

/// A commit fails with its sync, and others follow.
fn commits_after_a_failed_one(name: &str, len: usize, reopen: bool) {
    let (test, mut session) = start(name);
    let mut saved = Rows::new();
    for id in 0..3 {
        insert(&mut session, id, 10).unwrap();
        saved.push((id, 1));
    }
    fail_next("wal.log");
    println!("{}", insert(&mut session, 100, len).unwrap_err());
    println!("{} pages were not written", failed_pages());
    if reopen {
        drop(session);
        session = open(&test.dir).unwrap();
    }
    for id in 3..11 {
        if insert(&mut session, id, 10).is_ok() {
            saved.push((id, 1));
        }
    }
    println!("{} commits succeeded", saved.len());
    check(&test, &saved);
}

/// Passes also without a fix: the next commit changes the only page again.
#[test]
fn log_one_page() {
    commits_after_a_failed_one("one_page", 10, false);
}

#[test]
fn log_many_pages() {
    commits_after_a_failed_one("many_pages", 6000, false);
}

#[test]
fn log_opened_again() {
    commits_after_a_failed_one("opened_again", 6000, true);
}

#[test]
fn log_many_threads() {
    let (test, session) = start("threads");
    let saved = Mutex::new(Rows::new());
    std::thread::scope(|scope| {
        for thread in 0..16 {
            let (db, saved) = (Arc::clone(session.db()), &saved);
            scope.spawn(move || {
                let mut session = SqlSession::new(db);
                for n in 0..20 {
                    if (thread, n) == (0, 5) {
                        fail_next("wal.log");
                    }
                    let id = thread * 100 + n;
                    if insert(&mut session, id, 300).is_ok() {
                        saved.lock().unwrap().push((id, 1));
                    }
                }
            });
        }
    });
    let mut saved = saved.into_inner().unwrap();
    saved.sort();
    check(&test, &saved);
}

fn update_all(session: &mut SqlSession) -> Rows {
    for id in 0..200 {
        insert(session, id, 1000).unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    session.execute("UPDATE t SET n = 2").unwrap();
    (0..200).map(|id| (id, 2)).collect()
}

#[test]
fn data_new_rows() {
    let (test, mut session) = start("new_rows");
    let mut saved = Rows::new();
    for id in 0..200 {
        insert(&mut session, id, 1000).unwrap();
        saved.push((id, 1));
    }
    fail_next("data.pax");
    println!("{}", session.execute("CHECKPOINT").unwrap_err());
    println!("again: {:?}", session.execute("CHECKPOINT").map(drop));
    check(&test, &saved);
}

#[test]
fn data_updated_rows() {
    let (test, mut session) = start("updated_rows");
    let saved = update_all(&mut session);
    fail_next("data.pax");
    println!("{}", session.execute("CHECKPOINT").unwrap_err());
    println!("again: {:?}", session.execute("CHECKPOINT").map(drop));
    check(&test, &saved);
}

/// The process is killed after an update, and the sync at the end of the recovery fails.
#[test]
fn data_while_opening() {
    let (mut test, mut session) = start("opening");
    let saved = update_all(&mut session);
    let killed = test.base.join("before");
    copy(&test.dir, &killed, false);
    drop(session);
    test.dir = killed.canonicalize().unwrap();
    {
        let mut disk = DISK.lock().unwrap();
        let disk = disk.as_mut().unwrap();
        disk.dir = test.dir.clone();
        for name in ["wal.log", "data.pax"] {
            let path = test.dir.join(name);
            let seen = std::fs::read(&path).unwrap();
            let image = Image {
                disk: seen.clone(),
                seen,
            };
            disk.files.insert(path.metadata().unwrap().ino(), image);
        }
    }
    fail_next("data.pax");
    println!("{}", open(&test.dir).err().unwrap());
    let mut session = open(&test.dir).unwrap();
    println!("CHECKPOINT: {:?}", session.execute("CHECKPOINT").map(drop));
    check(&test, &saved);
}
