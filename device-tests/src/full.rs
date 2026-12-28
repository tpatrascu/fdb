//! A small file system that is full now and then. ext4 often notices that only when it writes, so
//! the error can come from a sync.

use std::fs::File;
use std::io::{ErrorKind, Result};
use std::os::fd::AsRawFd;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, SqlSession};

use crate::device::{self, Loop, Mount};
use crate::statements::{Rng, Rows, change, read};
use crate::{SETUP, check, config, file_system};

const ROUNDS: usize = 3;
const STEPS: i64 = 60;

/// Take all room but about `left` bytes with a file next to the database.
fn fill(dir: &Path, left: u64) -> Result<()> {
    let file = File::create(dir.join("filler"))?;
    let mut len = file_system(dir)?.0.saturating_sub(left);
    while len > 0 {
        // SAFETY: the file is open, and no memory is involved.
        if unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, len as i64) } == 0 {
            break;
        }
        // The file system also needs some for its own data.
        len = len.saturating_sub(64 << 10);
    }
    Ok(())
}

pub fn run(dir: &Path, seed: u64) -> Result<()> {
    let mut rng = Rng(seed);
    rng.below(1);
    let config = config(&mut rng);
    let disk = dir.join("disk");
    device::format(&disk, (64 + rng.below(193) as u64) << 20, true)?;
    let mut states = vec![Rows::new()];
    let mut log = Vec::new();
    // Mounted anew each time, so that only what is on the disk counts.
    let at = dir.join("mount");
    for round in 0..=ROUNDS {
        if round > 0 && is_almost_full(&disk, &at, &config)? {
            log.push("larger file system".into());
            device::grow(&disk, 64 << 20)?;
        }
        let disk = Loop::new(&disk)?;
        let mount = Mount::new(&disk.device, &at)?;
        let files = mount.dir.join("db");
        if round > 0 {
            check_states(&files, &config, &mut states, seed, &log);
        }
        if round == ROUNDS {
            break;
        }
        let db = Arc::new(Database::open(&files, config.clone()).unwrap());
        let mut session = SqlSession::new(db);
        if round == 0 {
            session.execute_batch(SETUP).unwrap();
        }
        let mut full = false;
        for step in 0..STEPS {
            if rng.below(12) == 0 {
                full = !full;
                let left = rng.below(1 << 20) as u64;
                log.push(format!("{step}: full {full}, {left} left"));
                match full {
                    true => fill(&mount.dir, left)?,
                    false => std::fs::remove_file(mount.dir.join("filler"))?,
                }
            }
            let ended = step_fails_for_good(
                &mut session,
                &mut rng,
                round as i64 * 10_000 + step,
                &mut states,
                &mut log,
            );
            if ended {
                break;
            }
        }
        drop(session);
        let _ = std::fs::remove_file(mount.dir.join("filler"));
    }
    Ok(())
}

/// Whether there is too little room to go on. Opening the database may only fail because of that: it
/// writes the pages that only the log has.
fn is_almost_full(disk: &Path, at: &Path, config: &DbConfig) -> Result<bool> {
    let disk = Loop::new(disk)?;
    let mount = Mount::new(&disk.device, at)?;
    match Database::open(mount.dir.join("db"), config.clone()) {
        Ok(_) => {}
        Err(Error::Io(err)) if err.kind() == ErrorKind::StorageFull => return Ok(true),
        Err(err) => panic!("{err}"),
    }
    Ok(file_system(&mount.dir)?.0 < 16 << 20)
}

/// Run a random statement, and keep in `states` what is possible after it. Returns whether the
/// database has to be opened again.
pub fn step_fails_for_good(
    session: &mut SqlSession,
    rng: &mut Rng,
    step: i64,
    states: &mut Vec<Rows>,
    log: &mut Vec<String>,
) -> bool {
    let mut next = states[0].clone();
    let (writes, sql) = match rng.below(12) {
        0 => (false, "CHECKPOINT".into()),
        1 => (false, "VACUUM t".into()),
        2 => {
            let commits = rng.below(3) > 0;
            let end = if commits { "COMMIT" } else { "ROLLBACK" };
            let sql = (0..2 + rng.below(3) as i64)
                .map(|i| change(rng, step * 10 + 1_000_000 + i, &mut next, 60, 6000))
                .collect::<Vec<_>>();
            (commits, format!("BEGIN; {}; {end}", sql.join("; ")))
        }
        _ => (true, change(rng, step, &mut next, 60, 6000)),
    };
    let result = session.execute_batch(&sql).map(drop);
    if session.in_transaction() {
        let _ = session.execute("ROLLBACK");
    }
    log.push(format!("{step}: {sql:.60}: {result:?}"));
    let ended = match result {
        Ok(()) | Err(Error::CommittedWithDegradedCdc { .. }) => {
            if writes {
                *states = vec![next];
            }
            false
        }
        Err(Error::CommitOutcomeUnknown { .. }) => {
            states.push(next);
            true
        }
        Err(_) => session.db().needs_recovery(),
    };
    if let Ok(rows) = read(session, "SELECT id, n FROM t") {
        assert!(rows == states[0], "while open: {log:#?}");
    }
    ended
}

pub fn check_states(
    files: &Path,
    config: &DbConfig,
    states: &mut Vec<Rows>,
    seed: u64,
    log: &[String],
) {
    let rows = catch_unwind(AssertUnwindSafe(|| check(files, config).0));
    let rows = rows.unwrap_or_else(|_| panic!("seed {seed}: {log:#?}"));
    assert!(
        states.contains(&rows),
        "seed {seed}: {} rows instead of {:?}: {log:#?}",
        rows.len(),
        states.iter().map(Rows::len).collect::<Vec<_>>()
    );
    *states = vec![rows];
}
