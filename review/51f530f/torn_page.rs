//! Reproduction for BUG_REPORT.md. Copy it to `tests/` to run it.
//!
//! The power fails while a checkpoint writes `data.pax`. Everything has reached the disk except for
//! one page of 32 KB, of which only the first blocks of 4 KB are new.
//!
//! Nothing has to be simulated for that. The log and the old pages come from a copy before
//! `CHECKPOINT`, and the new page from the files after it.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fdb::wal::manager::WalManager;
use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

const PAGE: usize = 32 << 10;
const BLOCK: usize = 4 << 10;

type Rows = BTreeMap<i64, i64>;

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &Path) -> fdb::Result<SqlSession> {
    let mut config = DbConfig::default();
    // Hints are only written where a test wants them.
    config.hint_sweeper.enabled = false;
    config.hint_sweeper.quiet_read_stamping = false;
    Ok(SqlSession::new(Arc::new(Database::open(dir, config)?)))
}

fn copy(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let to = to.join(path.file_name().unwrap());
        match path.is_dir() {
            true => copy(&path, &to),
            false => drop(std::fs::copy(&path, to).unwrap()),
        }
    }
}

fn read(session: &mut SqlSession, sql: &str) -> fdb::Result<Rows> {
    let SqlResult::Query { rows, .. } = session.execute(sql)? else {
        panic!("{sql}");
    };
    let row = |row: Vec<Value>| match row[..] {
        [Value::Int64(id), Value::Int64(n)] => (id, n),
        _ => panic!("{row:?}"),
    };
    Ok(rows.into_iter().map(row).collect())
}

fn number(page: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(page[at..at + 8].try_into().unwrap())
}

/// The disk before a checkpoint, and `data.pax` after it.
struct Crash {
    base: Dir,
    old: Vec<u8>,
    new: Vec<u8>,
    /// Of the log that has reached the disk.
    last_lsn: u64,
    rows: Rows,
}

/// 1,000 rows and an index are safe in `data.pax`. Then `change` runs, and a checkpoint begins.
fn crash(name: &str, change: impl FnOnce(&mut SqlSession)) -> Crash {
    let base = Dir(std::env::temp_dir().join(format!("fdb_torn_{name}_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&base.0);
    let db = base.0.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let mut session = open(&db).unwrap();
    session
        .execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, pad VARCHAR);
             CREATE INDEX tn ON t (n);",
        )
        .unwrap();
    let values: Vec<_> = (0..1000).map(|id| format!("({id}, {id}, 'old')")).collect();
    session
        .execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
        .unwrap();
    session.execute("CHECKPOINT").unwrap();
    change(&mut session);
    // Syncs the log, as a checkpoint does before it writes pages.
    session.execute("CREATE TABLE other (id BIGINT)").unwrap();
    let rows = read(&mut session, "SELECT id, n FROM t").unwrap();
    copy(&db, &base.0.join("before"));
    session.execute("CHECKPOINT").unwrap();
    drop(session);
    let old = std::fs::read(base.0.join("before/data.pax")).unwrap();
    let new = std::fs::read(db.join("data.pax")).unwrap();
    let (frames, damaged) = WalManager::inspect_file(base.0.join("before/wal.log")).unwrap();
    assert!(damaged.is_none());
    let last_lsn = frames.last().unwrap().lsn.0;
    Crash {
        base,
        old,
        new,
        last_lsn,
        rows,
    }
}

impl Crash {
    /// The leaves of the table (2) or of the index (7) that the checkpoint has changed.
    fn changed(&self, kind: u8) -> Vec<usize> {
        let old = self.old.chunks(PAGE);
        let pages = old.zip(self.new.chunks(PAGE)).enumerate();
        pages
            .filter(|(_, (old, new))| old != new && old[1] == kind && new[1] == kind)
            .map(|(no, _)| no)
            .collect()
    }

    /// What happens if the first `blocks` of a page are new. The files stay in `after`.
    fn open(&self, no: usize, blocks: usize) -> Result<(), String> {
        let dir = self.base.0.join("after");
        copy(&self.base.0.join("before"), &dir);
        let mut data = self.old.clone();
        let at = no * PAGE;
        data[at..at + blocks * BLOCK].copy_from_slice(&self.new[at..at + blocks * BLOCK]);
        std::fs::write(dir.join("data.pax"), &data).unwrap();
        let mut session = open(&dir).map_err(|err| format!("opening: {err}"))?;
        for sql in [
            "SELECT id, n FROM t",
            "SELECT id, n FROM t WHERE n >= 0 ORDER BY n",
        ] {
            let rows = read(&mut session, sql).map_err(|err| format!("reading: {err}"))?;
            assert_eq!(rows, self.rows);
        }
        Ok(())
    }

    /// Every number of new blocks, for each page of this kind.
    fn check(&self, name: &str, kind: u8) {
        let pages = self.changed(kind);
        assert!(!pages.is_empty(), "nothing to write");
        let mut failed = Vec::new();
        for &no in &pages {
            let at = |block| no * PAGE + block * BLOCK..no * PAGE + (block + 1) * BLOCK;
            let differ: Vec<_> = (0..PAGE / BLOCK)
                .filter(|&block| self.old[at(block)] != self.new[at(block)])
                .collect();
            println!(
                "{name}: page {no}, LSN {} -> {}, blocks that differ: {differ:?}",
                number(&self.old[no * PAGE..], 16),
                number(&self.new[no * PAGE..], 16)
            );
            // Otherwise the page could not have been written yet.
            assert!(number(&self.new[no * PAGE..], 16) <= self.last_lsn);
            // As a whole, old or new, it is no problem.
            for blocks in [0, PAGE / BLOCK] {
                assert_eq!(self.open(no, blocks), Ok(()));
            }
            for blocks in 1..PAGE / BLOCK {
                if let Err(err) = self.open(no, blocks) {
                    println!("  {blocks} of 8 blocks are new: {err}");
                    failed.push((no, blocks));
                }
            }
        }
        assert!(failed.is_empty(), "{name}: (page, new blocks) {failed:?}");
    }
}

#[test]
fn updated_row() {
    let crash = crash("update", |session| {
        session
            .execute("UPDATE t SET pad = 'new' WHERE id = 7")
            .unwrap();
    });
    crash.check("updated_row", 2);
}

#[test]
fn new_row() {
    let crash = crash("insert", |session| {
        session
            .execute("INSERT INTO t VALUES (2000, 2000, 'new')")
            .unwrap();
    });
    crash.check("new_row", 2);
}

#[test]
fn index() {
    let crash = crash("index", |session| {
        session
            .execute("UPDATE t SET n = 5000 WHERE id = 7")
            .unwrap();
    });
    crash.check("index", 7);
}

/// Hints are written without a record in the log.
#[test]
fn only_hints() {
    let crash = crash("hints", |session| {
        session.db().sweep_all_hints().unwrap();
    });
    crash.check("only_hints", 2);
}

/// `VACUUM` logs the whole page.
#[test]
fn page_with_an_image() {
    let crash = crash("image", |session| {
        session.execute("DELETE FROM t WHERE id % 2 = 0").unwrap();
        session.execute("VACUUM t").unwrap();
    });
    crash.check("page_with_an_image", 2);
}

/// With a whole old page instead of the damaged one, the same log leads to the right rows.
#[test]
fn failed_opening_destroys_nothing() {
    let crash = crash("again", |session| {
        session
            .execute("UPDATE t SET pad = 'new' WHERE id = 7")
            .unwrap();
    });
    let no = crash.changed(2)[0];
    // Leaves the files as the failed opening does.
    if crash.open(no, 1).is_ok() {
        return;
    }
    let dir = crash.base.0.join("after");
    assert!(open(&dir).is_err());
    let mut data = std::fs::read(dir.join("data.pax")).unwrap();
    let page = no * PAGE..(no + 1) * PAGE;
    data[page.clone()].copy_from_slice(&crash.old[page]);
    std::fs::write(dir.join("data.pax"), &data).unwrap();
    let rows = read(&mut open(&dir).unwrap(), "SELECT id, n FROM t").unwrap();
    assert_eq!(rows, crash.rows);
}

/// A byte that the log does not explain is still an error.
#[test]
fn other_damage_is_found() {
    let crash = crash("damage", |session| {
        session
            .execute("UPDATE t SET pad = 'new' WHERE id = 7")
            .unwrap();
    });
    let no = crash.changed(2)[0];
    let _ = crash.open(no, 1);
    let dir = crash.base.0.join("damaged");
    let (old, new) = (
        &crash.old[no * PAGE..(no + 1) * PAGE],
        &crash.new[no * PAGE..(no + 1) * PAGE],
    );
    let mut wrong = 0;
    for at in (4096..PAGE).step_by(1500).filter(|&at| old[at] == new[at]) {
        copy(&crash.base.0.join("before"), &dir);
        let mut data = crash.old.clone();
        data[no * PAGE..no * PAGE + BLOCK].copy_from_slice(&new[..BLOCK]);
        data[no * PAGE + at] ^= 1;
        std::fs::write(dir.join("data.pax"), &data).unwrap();
        assert!(open(&dir).is_err(), "{at}");
        wrong += 1;
    }
    println!("{wrong} damaged bytes found");
    assert!(wrong > 5);
}
