//! Databases on real ext4 file systems whose disk loses power, is full, or fails.
//!
//! The tests in `tests/` simulate these with functions that replace those of the C library, and so
//! only know the rules that somebody has given them. Here, Linux decides what is left. This needs
//! root and is no part of `cargo test`. See `docs/CONTRIBUTING.md`.

mod device;
mod errors;
mod full;
mod power;
#[path = "../../tests/support/statements.rs"]
mod statements;

use std::io::Result;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::process::exit;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

use fdb::{Database, DbConfig, SqlSession};
use statements::{Rng, Rows, read};

const USAGE: &str = "usage: run.sh power|full|errors [runs] [first seed]
       run.sh replay <directory that a failed run of `power` has left>
       run.sh clean";
/// Each needs up to 1 GiB of disk space, and little memory.
const THREADS: usize = 3;
const NEEDED_SPACE: u64 = 2 * THREADS as u64 * (1 << 30);

type Run = fn(&Path, u64) -> Result<()>;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let number = |at: usize, default| match args.get(at) {
        Some(text) => text.parse().unwrap_or_else(|_| usage()),
        None => default,
    };
    let result = match args[..] {
        ["clean"] => device::clean(),
        ["replay", dir] => power::replay(Path::new(dir)),
        ["power", ..] => runs("power", power::run, number(1, 100), number(2, 1)),
        ["full", ..] => runs("full", full::run, number(1, 100), number(2, 1)),
        ["errors", ..] => runs("errors", errors::run, number(1, 100), number(2, 1)),
        _ => usage(),
    };
    if let Err(err) = result {
        eprintln!("{err}");
        exit(1);
    }
}

fn usage() -> ! {
    eprintln!("{USAGE}");
    exit(2)
}

fn runs(kind: &str, run: Run, count: u64, first: u64) -> Result<()> {
    // A disk of a virtual machine or a laptop, not the memory or a server.
    let files = device::Files::new()?;
    let (space, magic) = file_system(&files.dir)?;
    if [libc::TMPFS_MAGIC, libc::NFS_SUPER_MAGIC].contains(&magic) || space < NEEDED_SPACE {
        let reason = "TMPDIR is in memory, on NFS or has less than 6 GiB of free space";
        return Err(std::io::Error::other(reason));
    }
    device::load_module("dm-log-writes")?;
    device::load_module("dm-flakey")?;
    let (next, failed) = (AtomicU64::new(first), AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= first + count {
                        break;
                    }
                    let dir = files.dir.join(format!("{kind}-{seed}"));
                    let result = std::fs::create_dir(&dir).and_then(|()| {
                        // Everything of a run is dropped when it panics.
                        catch_unwind(AssertUnwindSafe(|| run(&dir, seed)))
                            .unwrap_or_else(|_| Err(std::io::Error::other("see above")))
                    });
                    match result {
                        Ok(()) => std::fs::remove_dir_all(&dir).unwrap(),
                        Err(err) => {
                            failed.fetch_add(1, Relaxed);
                            println!("{kind} {seed} failed: {err}. Its files are in {dir:?}");
                        }
                    }
                }
            });
        }
    });
    match failed.into_inner() {
        0 => println!("{count} runs of `{kind}` passed"),
        failed => {
            return Err(std::io::Error::other(format!(
                "{failed} of {count} runs failed"
            )));
        }
    }
    Ok(())
}

/// The free bytes and the type of the file system.
fn file_system(dir: &Path) -> Result<(u64, i64)> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
    // SAFETY: `path` ends with a zero, and `stat` is only used if it was filled.
    unsafe {
        let mut stat = std::mem::zeroed::<libc::statfs>();
        match libc::statfs(path.as_ptr(), &mut stat) {
            0 => Ok((stat.f_bavail * stat.f_bsize as u64, stat.f_type)),
            _ => Err(std::io::Error::last_os_error()),
        }
    }
}

const SETUP: &str = "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR);
    CREATE INDEX tn ON t (n);
    CREATE MATERIALIZED VIEW dur AS SELECT id, n FROM t;
    CREATE MATERIALIZED VIEW top AS SELECT id, n FROM t ORDER BY n DESC, id LIMIT 5;";

/// Small enough that pages are evicted.
fn config(rng: &mut Rng) -> DbConfig {
    let mut config = DbConfig {
        page_size: rng.pick(&[8192, 32 << 10]),
        buffer_pool_pages: 48,
        ..DbConfig::default()
    };
    config.group_commit.enabled = rng.below(2) == 0;
    config.group_commit.auto_flush_bytes = rng.pick(&[4096, 64 << 10, 1 << 20]);
    config
}

/// Open the database and return its rows, which everything in it has to agree on, and whether it
/// has the index `other`. Then check that it can be used, and that its files are in order.
fn check(dir: &Path, config: &DbConfig) -> (Rows, bool) {
    let db = Arc::new(Database::open(dir, config.clone()).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    let rows = read(&mut session, "SELECT id, n FROM t").unwrap();
    for sql in [
        "SELECT id, n FROM t WHERE n >= -5 ORDER BY n",
        "SELECT id, n FROM dur",
    ] {
        assert!(read(&mut session, sql).unwrap() == rows, "{sql}");
    }
    let mut top: Vec<_> = rows.iter().map(|(&id, &n)| (-n, id)).collect();
    top.sort_unstable();
    let top: Rows = top.iter().take(5).map(|&(n, id)| (id, -n)).collect();
    assert_eq!(read(&mut session, "SELECT id, n FROM top").unwrap(), top);
    let other = db.index_exists("other");
    session
        .execute_batch("INSERT INTO t VALUES (-1, -1, ''); DELETE FROM t WHERE id = -1; CHECKPOINT")
        .unwrap();
    assert!(read(&mut session, "SELECT id, n FROM t").unwrap() == rows);
    drop((session, db));

    let inspect = std::env::var_os("FDB_PAX_INSPECT").expect("start this with run.sh");
    let verified = (std::process::Command::new(inspect).arg(dir).arg("verify"))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&verified.stderr);
    assert!(verified.status.success(), "pax-inspect verify: {text}");
    (rows, other)
}
