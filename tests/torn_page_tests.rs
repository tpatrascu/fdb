//! The power fails while pages are written to `data.pax`. A disk writes blocks that are much smaller
//! than a page, so a page can have old and new ones.
//!
//! Nothing has to be simulated for that. The log and the old pages come from a copy before
//! `CHECKPOINT`, and the new pages from the files after it.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fdb::page::pax_leaf::PaxLeafRef;
use fdb::wal::manager::WalManager;
use fdb::wal::record::WalRecord;
use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

mod support;
use support::Rng;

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
    open_with(dir, PAGE)
}

fn open_with(dir: &Path, page_size: usize) -> fdb::Result<SqlSession> {
    let mut config = DbConfig {
        page_size,
        ..DbConfig::default()
    };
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
    crash_with(name, 1000, change)
}

fn directory(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("fdb_torn_{name}_{}", std::process::id()))
}

fn crash_with(name: &str, rows: i64, change: impl FnOnce(&mut SqlSession)) -> Crash {
    let base = Dir(directory(name));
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
    let values: Vec<_> = (0..rows).map(|id| format!("({id}, {id}, 'old')")).collect();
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
        self.open_mixed(&[no], blocks, &self.old, &self.new)
    }

    fn open_mixed(
        &self,
        pages: &[usize],
        blocks: usize,
        old: &[u8],
        new: &[u8],
    ) -> Result<(), String> {
        let dir = self.base.0.join("after");
        copy(&self.base.0.join("before"), &dir);
        let mut data = self.old.clone();
        for at in pages.iter().map(|no| no * PAGE) {
            data[at..at + PAGE].copy_from_slice(&old[at..at + PAGE]);
            data[at..at + blocks * BLOCK].copy_from_slice(&new[at..at + blocks * BLOCK]);
        }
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

/// The rows were saved by a checkpoint, and then only hints change. No record names such a leaf, so
/// recovery cannot repair it. A disk with blocks of 512 bytes must not be able to tear it.
#[test]
fn only_hints_in_blocks_of_512_bytes() {
    const BLOCK: usize = 512;
    // In all but the last, the hints were in the second block when they came after the directory.
    for (page, columns) in [
        (8, 50),
        (16, 50),
        (32, 48),
        (32, 60),
        (64, 1),
        (64, 44),
        (32, 3),
    ] {
        let name = format!("{columns} columns in {page} KB");
        let page = page << 10;
        let base = Dir(directory(&format!("hints_{page}_{columns}")));
        let _ = std::fs::remove_dir_all(&base.0);
        let db = base.0.join("db");
        std::fs::create_dir_all(&db).unwrap();
        let mut session = open_with(&db, page).unwrap();
        let more: String = (1..columns).map(|no| format!(", c{no} INT")).collect();
        session
            .execute_batch(&format!(
                "CREATE TABLE t (id BIGINT PRIMARY KEY{more});
                 INSERT INTO t (id) SELECT g FROM generate_series(1, 5000) AS s(g);
                 CHECKPOINT;"
            ))
            .unwrap();
        copy(&db, &base.0.join("before"));
        session.db().sweep_all_hints().unwrap();
        session.execute("CHECKPOINT").unwrap();
        drop(session);

        let old = std::fs::read(base.0.join("before/data.pax")).unwrap();
        let new = std::fs::read(db.join("data.pax")).unwrap();
        let mut leaves = 0;
        // Of each leaf, the first block is new and the others are old, and the other way round.
        let (mut first, mut others) = (old.clone(), old.clone());
        for at in (0..old.len()).step_by(page) {
            let (old, new) = (&old[at..at + page], &new[at..at + page]);
            if old == new || old[1] != 2 {
                continue;
            }
            assert_eq!(
                number(old, 16),
                number(new, 16),
                "{name}: a change was logged"
            );
            first[at..at + BLOCK].copy_from_slice(&new[..BLOCK]);
            others[at + BLOCK..at + page].copy_from_slice(&new[BLOCK..]);
            leaves += 1;
        }
        assert!(leaves > 2, "{name}: only {leaves} leaves have new hints");
        let dir = base.0.join("after");
        for data in [first, others] {
            copy(&base.0.join("before"), &dir);
            std::fs::write(dir.join("data.pax"), data).unwrap();
            let mut session = open_with(&dir, page).unwrap();
            let rows = read(&mut session, "SELECT id, id + 1 FROM t")
                .unwrap_or_else(|err| panic!("{name}: {err}"));
            assert!(
                rows.into_iter().eq((1..=5000).map(|id| (id, id + 1))),
                "{name}"
            );
        }
    }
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
    assert!(wrong > 5);
}

/// Without its checksum and, for a leaf of a table, its hints.
fn without_hints(page: &[u8]) -> Vec<u8> {
    let mut page = page.to_vec();
    page[4..8].fill(0);
    if page[1] == 2 {
        // `PaxLeafRef` wants an aligned page.
        let aligned = fdb::page::PageBuf::from_bytes(&page);
        let leaf = PaxLeafRef::new(&aligned).unwrap();
        for hints in [leaf.xmin_hint_bitmap(), leaf.xmax_hint_bitmap()] {
            let at = hints.as_ptr() as usize - aligned.as_ptr() as usize;
            page[at..at + size_of_val(hints)].fill(0);
        }
        page[80..88].fill(0);
    }
    page
}

/// Changes of every kind that a leaf can have, some of which are rolled back.
fn random_changes(session: &mut SqlSession, rng: &mut Rng) {
    session
        .execute_batch(
            "CREATE TABLE w (id BIGINT PRIMARY KEY, a INT, b BOOLEAN, c DOUBLE, s VARCHAR, x VARCHAR, l BIGINT[]);
             CREATE INDEX ws ON w (s); CREATE INDEX wa ON w (a, c);",
        )
        .unwrap();
    // So many columns that the directory alone fills most of the first 512 bytes.
    let more: String = (1..60).map(|no| format!(", c{no} INT")).collect();
    session
        .execute_batch(&format!(
            "CREATE TABLE wide (id BIGINT PRIMARY KEY{more});
             INSERT INTO wide (id, c59) SELECT g, g FROM generate_series(1, 2000) AS s(g);"
        ))
        .unwrap();
    let value = |rng: &mut Rng| match rng.below(5) {
        0 => "NULL".into(),
        // In the slot, on the page and outside of it.
        n => format!(
            "'{}'",
            "abc".repeat([0, 2, 20, 90, 4000][n] * (1 + rng.below(2)))
        ),
    };
    let mut new = 0;
    for step in 0..60 + rng.below(100) {
        // Leaves with an image are repaired in another way.
        if step == 40 {
            session.execute("CHECKPOINT").unwrap();
            // Of most leaves of `wide`, nothing else changes afterwards.
            session.db().sweep_all_hints().unwrap();
        }
        session.execute("BEGIN").unwrap();
        for _ in 0..1 + rng.below(4) {
            let id = rng.below(new + 1);
            let sql = match rng.below(13) {
                0..5 => {
                    new += 1;
                    let (a, s) = (rng.below(50), value(rng));
                    format!(
                        "INSERT INTO w VALUES ({new}, {a}, {a} > 20, {a}.5, 'k{a}', {s}, [{a}, NULL, {new}])"
                    )
                }
                5 => format!("DELETE FROM w WHERE id = {id}"),
                6 => format!(
                    "UPDATE w SET s = 'u{id}', x = {} WHERE id = {id}",
                    value(rng)
                ),
                7 => format!("UPDATE w SET l = NULL, b = NOT b WHERE id >= {id}"),
                8 => format!(
                    "UPDATE t SET n = n + 7, pad = {} WHERE id % 97 = {id}",
                    value(rng)
                ),
                9 => format!("DELETE FROM t WHERE id % 211 = {id}"),
                10 => format!("UPDATE wide SET c7 = {id} WHERE id = {id}"),
                _ => format!("UPDATE w SET a = a + 1, c = NULL WHERE id = {id}"),
            };
            session.execute(&sql).unwrap();
        }
        let end = if rng.below(5) == 0 {
            "ROLLBACK"
        } else {
            "COMMIT"
        };
        session.execute(end).unwrap();
        if rng.below(30) == 0 {
            session
                .execute(["VACUUM w", "VACUUM t"][rng.below(2)])
                .unwrap();
        }
        if rng.below(30) == 0 {
            session.db().sweep_all_hints().unwrap();
        }
    }
}

/// Every table as text, by its key and by an index.
fn everything(session: &mut SqlSession) -> Vec<String> {
    [
        "SELECT * FROM t ORDER BY id",
        "SELECT id, n FROM t WHERE n >= 0 ORDER BY n, id",
        "SELECT * FROM w ORDER BY id",
        "SELECT id, c7, c59 FROM wide ORDER BY id",
        "SELECT id, s FROM w WHERE s >= '' ORDER BY s, id",
        "SELECT id, a FROM w WHERE a >= 0 ORDER BY a, id",
    ]
    .map(|sql| {
        format!(
            "{:?}",
            session.execute(sql).map_err(|err| (sql, err)).unwrap()
        )
    })
    .into()
}

/// The disk has blocks from before a checkpoint, from the checkpoint, and from a recovery that was
/// interrupted too.
#[test]
fn random_blocks() {
    let seeds = |name: &str, or| std::env::var(name).map_or(or, |value| value.parse().unwrap());
    let first: u64 = seeds("FDB_TORN_PAGE_SEED", 1);
    let mut torn = 0;
    for seed in first..first + seeds("FDB_TORN_PAGE_RUNS", 3) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut expected = Vec::new();
        let crash = crash(&format!("random_{seed}"), |session| {
            random_changes(session, &mut rng);
            expected = everything(session);
        });
        let dir = crash.base.0.join("after");
        copy(&crash.base.0.join("before"), &dir);
        assert_eq!(
            everything(&mut open(&dir).unwrap()),
            expected,
            "seed {seed}"
        );
        let recovered = std::fs::read(dir.join("data.pax")).unwrap();

        // Recovery changes the same bytes as the changes themselves. Otherwise the log would not
        // have all that a recovery can leave half written.
        let pages = crash.new.chunks(PAGE).zip(recovered.chunks(PAGE));
        for (no, (new, recovered)) in pages.enumerate() {
            if [2, 7].contains(&new[1]) && new[1] == recovered[1] {
                assert!(
                    without_hints(new) == without_hints(recovered),
                    "seed {seed}: page {no} differs"
                );
            }
        }

        for block in [512, BLOCK, BLOCK] {
            let mut data = crash.old.clone();
            data.resize(crash.new.len().max(recovered.len()), 0);
            // Page 0 has a copy in the log.
            for (no, page) in data.chunks_mut(PAGE).enumerate().skip(1) {
                // The others could not have been written before the log had more.
                let versions: Vec<_> = [&crash.old, &crash.new, &recovered]
                    .into_iter()
                    .filter_map(|file| file.get(no * PAGE..(no + 1) * PAGE))
                    .filter(|page| number(page, 16) <= crash.last_lsn)
                    .collect();
                if versions.is_empty() {
                    continue;
                }
                for at in (0..PAGE).step_by(block) {
                    let version = versions[rng.below(versions.len())];
                    page[at..at + block].copy_from_slice(&version[at..at + block]);
                }
                torn += usize::from(!versions.contains(&&*page));
            }
            copy(&crash.base.0.join("before"), &dir);
            std::fs::write(dir.join("data.pax"), &data).unwrap();
            let mut session =
                open(&dir).unwrap_or_else(|err| panic!("seed {seed}, blocks of {block}: {err}"));
            assert_eq!(everything(&mut session), expected, "seed {seed}");
            // The next log begins with these pages.
            session.execute("CHECKPOINT").unwrap();
            drop(session);
            assert_eq!(
                everything(&mut open(&dir).unwrap()),
                expected,
                "seed {seed}"
            );
        }
    }
    assert!(torn > 30, "only {torn} pages were torn");
}

/// Nothing needs a leaf that is free by now, so it may be damaged in any way.
#[test]
fn freed_leaves() {
    let mut start = Vec::new();
    let crash = crash_with("freed", 5000, |session| {
        // Leaves few entries, so that `VACUUM` does not log an image of the leaves before it frees
        // them.
        session
            .execute_batch("DELETE FROM t WHERE id % 100 <> 0 AND id < 4990; VACUUM t; CHECKPOINT;")
            .unwrap();
        start = std::fs::read(directory("freed").join("db/data.pax")).unwrap();
        session
            .execute_batch("DELETE FROM t WHERE id < 4990; VACUUM t;")
            .unwrap();
    });
    // `VACUUM` writes free pages itself, so they are not left for the checkpoint.
    let freed: Vec<usize> = (0..start.len() / PAGE)
        .map(|no| no * PAGE + 1)
        .filter(|&kind| [2, 7].contains(&start[kind]) && crash.old[kind] == 5)
        .map(|kind| kind / PAGE)
        .collect();
    for kind in [2, 7] {
        let is_kind = |no: &usize| start[no * PAGE + 1] == kind;
        assert!(
            freed.iter().any(is_kind),
            "no leaf of kind {kind} was freed"
        );
    }
    // An image would hide that the other records of a freed leaf must be skipped.
    let (frames, _) = WalManager::inspect_file(crash.base.0.join("before/wal.log")).unwrap();
    let mut deleted = BTreeSet::new();
    let mut images = BTreeSet::new();
    for frame in &frames {
        match &frame.record {
            WalRecord::IndexDelete { page_id, .. } => deleted.insert(page_id.0 as usize),
            WalRecord::PageImage { page_id, .. } => images.insert(page_id.0 as usize),
            _ => false,
        };
    }
    let only_deleted = |no: &usize| deleted.contains(no) && !images.contains(no);
    assert!(freed.iter().any(only_deleted), "every leaf has an image");
    for blocks in 1..PAGE / BLOCK {
        let opened = crash.open_mixed(&freed, blocks, &start, &crash.old);
        assert_eq!(opened, Ok(()), "{blocks} blocks");
    }
}
