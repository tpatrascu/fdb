//! Statements while the disk is full now and then, compared with what the database said about each.
//!
//! The functions of the C library that make a file longer are replaced for this program. While the
//! disk of a database is "full", they fail for its files, sometimes after writing a part. As on a
//! real disk, a write to a place that a file already has still works.
//!
//! `FDB_FULL_DISK_RUNS` and `FDB_FULL_DISK_SEED` make longer runs, for example
//! `FDB_FULL_DISK_RUNS=1000 cargo test --release --test full_disk_tests`.
#![cfg(all(target_os = "linux", target_pointer_width = "64"))]

mod support;

use std::collections::BTreeMap;
use std::ffi::{c_int, c_void};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, RwLock};

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, Value};
use support::Rng;
use support::crash_copy::crash_copy;

/// The directories whose disk is full.
static FULL: RwLock<Vec<PathBuf>> = RwLock::new(Vec::new());
static FULL_COUNT: AtomicUsize = AtomicUsize::new(0);
static REFUSED: AtomicUsize = AtomicUsize::new(0);

fn set_full(dir: &Path, full: bool) {
    let mut dirs = FULL.write().unwrap();
    dirs.retain(|other| other != dir);
    if full {
        dirs.push(dir.to_owned());
    }
    FULL_COUNT.store(dirs.len(), SeqCst);
}

/// How much of a write of `len` bytes up to `end` fits, if not all of it.
fn refused(fd: c_int, end: i64, len: usize) -> Option<usize> {
    if FULL_COUNT.load(SeqCst) == 0 {
        return None;
    }
    let path = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?;
    if !FULL.read().unwrap().iter().any(|dir| path.starts_with(dir)) {
        return None;
    }
    // SAFETY: `stat` is valid for writes, and only read if `fstat` has filled it.
    let size = unsafe {
        let mut stat = std::mem::zeroed::<libc::stat>();
        if libc::fstat(fd, &mut stat) != 0 {
            return None;
        }
        stat.st_size
    };
    if end <= size {
        return None;
    }
    let count = REFUSED.fetch_add(1, SeqCst);
    Some(if count.is_multiple_of(3) { len / 2 } else { 0 })
}

fn no_space() -> isize {
    // SAFETY: always points to the `errno` of this thread.
    unsafe { *libc::__errno_location() = libc::ENOSPC };
    -1
}

/// # Safety
/// As for `write` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn write(fd: c_int, buf: *const c_void, len: usize) -> isize {
    let mut len = len;
    if FULL_COUNT.load(SeqCst) > 0 {
        // SAFETY: has no requirements. It fails for a pipe, which is not in the directory anyway.
        let at = unsafe { libc::lseek(fd, 0, libc::SEEK_CUR) };
        match refused(fd, at + len as i64, len) {
            Some(0) => return no_space(),
            Some(part) => len = part,
            None => {}
        }
    }
    // SAFETY: the caller promises that `buf` is valid for `len` bytes, and `len` only got smaller.
    unsafe { libc::syscall(libc::SYS_write, fd, buf, len) as isize }
}

/// # Safety
/// As for `pwrite64` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pwrite64(fd: c_int, buf: *const c_void, len: usize, at: i64) -> isize {
    let len = match refused(fd, at + len as i64, len) {
        Some(0) => return no_space(),
        Some(part) => part,
        None => len,
    };
    // SAFETY: as in `write`.
    unsafe { libc::syscall(libc::SYS_pwrite64, fd, buf, len, at) as isize }
}

/// # Safety
/// As for `ftruncate64` of the C library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ftruncate64(fd: c_int, len: i64) -> c_int {
    if refused(fd, len, 0).is_some() {
        return no_space() as c_int;
    }
    // SAFETY: has no requirements for the memory.
    unsafe { libc::syscall(libc::SYS_ftruncate, fd, len) as c_int }
}

type Rows = BTreeMap<i64, i64>;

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

/// Change `rows` like the statement that is returned.
fn change(rng: &mut Rng, step: i64, rows: &mut Rows) -> String {
    match rng.below(8) {
        0..=4 => {
            let ids = step * 100..step * 100 + 1 + rng.below(60) as i64;
            rows.extend(ids.clone().map(|id| (id, id)));
            let pad = "p".repeat(rng.below(6000));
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

/// One database with random statements. Returns how many of them failed.
fn run(seed: u64) -> usize {
    let dir = std::env::temp_dir().join(format!("fdb_full_disk_{seed}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let dir = dir.canonicalize().unwrap();
    let mut rng = Rng(seed);
    let mut config = DbConfig {
        buffer_pool_pages: 64,
        ..DbConfig::default()
    };
    config.group_commit.enabled = seed.is_multiple_of(2);
    // Now and then every page image is more than the log buffers.
    config.group_commit.auto_flush_bytes = [4096, 64 << 10, 1 << 20][rng.below(3)];
    let durable_view = seed.is_multiple_of(3);

    let db = Arc::new(Database::open(&dir, config.clone()).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    let mut setup = "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR);
         CREATE INDEX tn ON t (n);
         CREATE MATERIALIZED VIEW mem IN MEMORY AS SELECT id, n FROM t;"
        .to_string();
    if durable_view {
        setup += "CREATE MATERIALIZED VIEW dur AS SELECT id, n FROM t;";
    }
    session.execute_batch(&setup).unwrap();

    // Every state that is possible after what the database has said.
    let mut states = vec![Rows::new()];
    let mut log = Vec::new();
    let mut full = false;
    let mut failed = 0;
    for step in 0..150 {
        if rng.below(20) == 0 {
            full = !full;
            set_full(&dir, full);
            log.push(format!("{step}: full = {full}"));
        }
        let mut next = states[0].clone();
        let (writes, sql) = match rng.below(12) {
            0 => (false, "CHECKPOINT".into()),
            1 => (false, "VACUUM t".into()),
            // Several statements in one transaction, and maybe it is rolled back.
            2 | 3 => {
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
            // It has not begun to commit.
            let _ = session.execute("ROLLBACK");
        }
        let start = &sql[..sql.len().min(70)];
        log.push(match &result {
            Ok(()) => format!("{step}: {start}"),
            Err(err) => format!("{step}: {start}: {err}"),
        });
        failed += usize::from(result.is_err());
        match result {
            Ok(()) | Err(Error::CommittedWithDegradedCdc { .. }) if writes => states = vec![next],
            Err(Error::CommitOutcomeUnknown { .. }) => {
                states.push(next);
                break;
            }
            _ => {}
        }
        if let Ok(rows) = read(&mut session, "SELECT id, n FROM t") {
            assert!(rows == states[0], "seed {seed}, while open: {log:#?}");
        }
    }

    let end = rng.below(3);
    log.push(format!("end {end}"));
    let copy = dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    match end {
        0 => crash_copy(&dir, &copy),
        1 => set_full(&dir, false),
        _ => {}
    }
    drop((session, db));
    set_full(&dir, false);

    let opened = if end == 0 { &copy } else { &dir };
    let db =
        Database::open(opened, config).unwrap_or_else(|e| panic!("seed {seed}: {e}: {log:#?}"));
    let mut session = SqlSession::new(Arc::new(db));
    let mut check = |sql: &str| {
        let rows = read(&mut session, sql).unwrap_or_else(|e| panic!("{seed}: {e}: {log:#?}"));
        if !states.contains(&rows) {
            let different = |from: &Rows, to: &Rows| -> Vec<_> {
                let missing = from.iter().filter(|(id, n)| to.get(id) != Some(n));
                missing.map(|(id, n)| (*id, *n)).take(8).collect()
            };
            panic!(
                "seed {seed}: {sql}: missing {:?}, not expected {:?}: {log:#?}",
                different(&states[0], &rows),
                different(&rows, &states[0])
            );
        }
        // The next ones have to agree with it.
        states = vec![rows];
    };
    check("SELECT id, n FROM t");
    check("SELECT id, n FROM t WHERE n >= -5 ORDER BY n");
    if durable_view {
        check("SELECT id, n FROM dur");
    }
    session
        .execute_batch("INSERT INTO t VALUES (-1, -1, ''); VACUUM t; CHECKPOINT")
        .unwrap();
    states[0].insert(-1, -1);
    assert!(read(&mut session, "SELECT id, n FROM t").unwrap() == states[0]);
    drop(session);
    let _ = std::fs::remove_dir_all(&copy);
    let _ = std::fs::remove_dir_all(&dir);
    failed
}

/// Usually this copies the log. Without room for that, it has to be written in place.
#[test]
fn a_database_can_be_opened_while_the_disk_is_full() {
    let dir = std::env::temp_dir().join(format!("fdb_full_disk_open_{}", std::process::id()));
    let copy = dir.with_extension("copy");
    for dir in [&dir, &copy] {
        let _ = std::fs::remove_dir_all(dir);
    }
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)")
        .unwrap();
    for id in 0..50 {
        session
            .execute(&format!("INSERT INTO t VALUES ({id}, 1)"))
            .unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    session.execute("UPDATE t SET n = 2").unwrap();
    crash_copy(&dir, &copy);
    drop((session, db));

    // Written only in part when the power failed.
    let log = copy.join("wal.log");
    let mut bytes = std::fs::read(&log).unwrap();
    let len = bytes.len();
    bytes.extend([7; 5000]);
    std::fs::write(&log, bytes).unwrap();
    set_full(&copy, true);
    let refused = REFUSED.load(SeqCst);
    let db = Database::open(&copy, DbConfig::default());
    set_full(&copy, false);
    assert!(REFUSED.load(SeqCst) > refused);
    let mut session = SqlSession::new(Arc::new(db.unwrap()));
    let rows: Rows = (0..50).map(|id| (id, 2)).collect();
    assert_eq!(read(&mut session, "SELECT id, n FROM t").unwrap(), rows);
    assert_eq!(std::fs::metadata(&log).unwrap().len(), len as u64);
    let names = std::fs::read_dir(&copy).unwrap();
    let mut names = names.map(|entry| entry.unwrap().file_name());
    assert!(!names.any(|name| name.to_str().unwrap().starts_with("wal.checkpoint")));
    drop(session);
    for dir in [&dir, &copy] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_full_disk_loses_no_commit_and_keeps_no_failed_one() {
    let env = |name, default| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let first = env("FDB_FULL_DISK_SEED", 1);
    let next = AtomicU64::new(first);
    let end = first + env("FDB_FULL_DISK_RUNS", 24);
    let failed = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, SeqCst);
                    if seed >= end {
                        break;
                    }
                    failed.fetch_add(run(seed), SeqCst);
                }
            });
        }
    });
    let failed = failed.into_inner();
    println!("{failed} statements failed");
    assert!(failed > 0, "the disk was never full");
}
