//! Reproduction for BUG_REPORT.md. Copy it to `tests/` to run it.
//!
//! The power fails while a leaf is written of which only the hints have changed. As in
//! `torn_page_tests.rs`, the log and the old pages come from a copy before `CHECKPOINT`, and the new
//! pages from the files after it.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fdb::page::pax_leaf::PaxLeafRef;
use fdb::wal::manager::WalManager;
use fdb::{Database, DbConfig, SqlResult, SqlSession};

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &Path, page: usize, background: bool) -> fdb::Result<SqlSession> {
    let mut config = DbConfig {
        page_size: page,
        ..DbConfig::default()
    };
    config.hint_sweeper.enabled = background;
    config.hint_sweeper.quiet_read_stamping = background;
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

fn count(session: &mut SqlSession, table: &str) -> fdb::Result<String> {
    let sql = format!("SELECT count(*), sum(id) FROM {table}");
    let SqlResult::Query { rows, .. } = session.execute(&sql)? else {
        panic!("{sql}");
    };
    Ok(format!("{rows:?}"))
}

/// Returns how many mixtures of old and new blocks there are, and how many cannot be read.
///
/// `background` leaves the hints to the sweeper, as in an ordinary database. Otherwise
/// `sweep_all_hints` sets them.
fn torn(name: &str, page: usize, block: usize, columns: usize, background: bool) -> (usize, usize) {
    let base = Dir(std::env::temp_dir().join(format!("fdb_hints_{name}_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&base.0);
    let db = base.0.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let mut session = open(&db, page, background).unwrap();
    let more: String = (1..columns).map(|no| format!(", c{no} INT")).collect();
    session
        .execute_batch(&format!(
            "CREATE TABLE t (id BIGINT PRIMARY KEY{more});
             CREATE TABLE other (id BIGINT PRIMARY KEY);
             INSERT INTO other VALUES (1);
             INSERT INTO t (id) SELECT g FROM generate_series(1, 5000) AS s(g);
             CHECKPOINT;"
        ))
        .unwrap();
    // The checkpoint has saved the rows. From here on, nothing is changed.
    let rows = count(&mut session, "t").unwrap();
    copy(&db, &base.0.join("before"));
    match background {
        true => std::thread::sleep(Duration::from_secs(3)),
        false => drop(session.db().sweep_all_hints().unwrap()),
    }
    session.execute("CHECKPOINT").unwrap();
    drop(session);

    let old = std::fs::read(base.0.join("before/data.pax")).unwrap();
    let new = std::fs::read(db.join("data.pax")).unwrap();
    let (frames, damaged) = WalManager::inspect_file(base.0.join("before/wal.log")).unwrap();
    assert!(damaged.is_none());
    let pages = old.chunks(page).zip(new.chunks(page)).enumerate();
    let changed: Vec<_> = pages
        .filter(|(_, (old, new))| old != new && old[1] == 2 && new[1] == 2)
        .map(|(no, _)| no)
        .collect();
    // Leaves are alike, so one in the middle is enough.
    let no = *changed
        .get(changed.len() / 2)
        .expect("no leaf has new hints");
    let at = no * page;
    // No change of the leaf is logged: the LSN is the same.
    assert_eq!(old[at + 16..at + 24], new[at + 16..at + 24]);
    let differ: Vec<_> = (0..page / block)
        .map(|no| at + no * block)
        .filter(|&at| old[at..at + block] != new[at..at + block])
        .collect();
    let bytes: Vec<_> = (at..at + page).filter(|&at| old[at] != new[at]).collect();
    let mut aligned = fdb::page::PageBuf::new(page);
    aligned.with_mut(|buf| buf.copy_from_slice(&new[at..at + page]));
    let slots = PaxLeafRef::new(&aligned).unwrap().slot_capacity();
    println!(
        "{name}: pages of {page}, blocks of {block}, {columns} columns, {slots} slots, \
         {} records in the log, {} leaves only have new hints; page {no} differs in bytes {}..={}, \
         blocks {:?}",
        frames.len(),
        changed.len(),
        bytes[0] - at,
        bytes[bytes.len() - 1] - at,
        differ.iter().map(|b| (b - at) / block).collect::<Vec<_>>()
    );

    let dir = base.0.join("after");
    let (mut mixtures, mut unreadable) = (0, 0);
    // Every choice of new blocks except for none and all.
    for choice in 1..(1usize << differ.len()) - 1 {
        copy(&base.0.join("before"), &dir);
        let mut data = old.clone();
        for (_, &at) in differ
            .iter()
            .enumerate()
            .filter(|(n, _)| choice >> n & 1 == 1)
        {
            data[at..at + block].copy_from_slice(&new[at..at + block]);
        }
        std::fs::write(dir.join("data.pax"), &data).unwrap();
        mixtures += 1;
        let mut session = match open(&dir, page, false) {
            Ok(session) => session,
            Err(err) => {
                println!("  mixture {choice:b}: opening: {err}");
                unreadable += 1;
                continue;
            }
        };
        match count(&mut session, "t") {
            Ok(found) => assert_eq!(found, rows),
            Err(err) => {
                unreadable += 1;
                println!("  mixture {choice:b}: opening works, reading: {err}");
                println!("    other table: {:?}", count(&mut session, "other"));
                for sql in ["CHECKPOINT", "VACUUM t", "DELETE FROM t"] {
                    let result = session.execute(sql).map(|_| ());
                    println!("    {sql}: {result:?}");
                }
                drop(session);
                let again = open(&dir, page, false).and_then(|mut s| count(&mut s, "t"));
                println!("    opened again: {again:?}");
            }
        }
    }
    println!("  {unreadable} of {mixtures} mixtures cannot be read");
    (mixtures, unreadable)
}

fn check(name: &str, page: usize, block: usize, columns: usize, background: bool) {
    let (_, unreadable) = torn(name, page, block, columns, background);
    assert_eq!(unreadable, 0, "{name}");
}

const KB: usize = 1 << 10;

#[test]
fn few_columns() {
    check("few_columns", 32 * KB, 512, 3, false);
}

#[test]
fn many_columns() {
    check("many_columns", 32 * KB, 512, 60, false);
}

/// The sweeper of an ordinary database sets the hints.
#[test]
fn many_columns_in_the_background() {
    check("background", 32 * KB, 512, 60, true);
}

#[test]
fn small_pages_with_many_columns() {
    check("small_pages", 16 * KB, 512, 60, false);
}

#[test]
fn large_pages() {
    check("large_pages", 64 * KB, 512, 3, false);
}

#[test]
fn large_pages_with_one_column() {
    check("large_pages_one", 64 * KB, 512, 1, false);
}

#[test]
fn many_columns_and_blocks_of_4_kb() {
    check("blocks_of_4_kb", 32 * KB, 4 * KB, 60, false);
}

#[test]
fn very_many_columns_and_blocks_of_4_kb() {
    check("very_many", 32 * KB, 4 * KB, 510, false);
}

/// Only the hints are damaged: without them, and with a new checksum, all rows are right.
#[test]
fn the_rows_are_intact() {
    let (page, block) = (32 * KB, 512);
    let base = Dir(std::env::temp_dir().join(format!("fdb_hints_intact_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&base.0);
    let db = base.0.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let mut session = open(&db, page, false).unwrap();
    let more: String = (1..60).map(|no| format!(", c{no} INT")).collect();
    session
        .execute_batch(&format!(
            "CREATE TABLE t (id BIGINT PRIMARY KEY{more});
             INSERT INTO t (id) SELECT g FROM generate_series(1, 5000) AS s(g);
             CHECKPOINT;"
        ))
        .unwrap();
    let rows = count(&mut session, "t").unwrap();
    let old = std::fs::read(db.join("data.pax")).unwrap();
    session.db().sweep_all_hints().unwrap();
    session.execute("CHECKPOINT").unwrap();
    drop(session);
    let mut data = std::fs::read(db.join("data.pax")).unwrap();
    let mut torn = 0;
    for at in (0..data.len()).step_by(page) {
        if at + page > old.len() || old[at..at + page] == data[at..at + page] || old[at + 1] != 2 {
            continue;
        }
        // The first block is old, the others are new.
        data[at..at + block].copy_from_slice(&old[at..at + block]);
        torn += 1;
    }
    assert!(torn > 0);
    std::fs::write(db.join("data.pax"), &data).unwrap();
    assert!(count(&mut open(&db, page, false).unwrap(), "t").is_err());

    for at in (0..data.len()).step_by(page).filter(|&at| at > 0) {
        if data[at + 1] != 2 {
            continue;
        }
        let mut buf = fdb::page::PageBuf::new(page);
        buf.with_mut(|buf| buf.copy_from_slice(&data[at..at + page]));
        let leaf = PaxLeafRef::new(&buf).unwrap();
        let hints = leaf.xmin_hint_bitmap();
        let from = hints.as_ptr() as usize - buf.as_ptr() as usize;
        let to = from + std::mem::size_of_val(hints);
        buf.with_mut(|buf| {
            buf[80..88].fill(0); // max_commit_ts
            buf[from..to].fill(0);
            fdb::page::stamp_page_checksum(buf);
        });
        data[at..at + page].copy_from_slice(&buf);
    }
    std::fs::write(db.join("data.pax"), &data).unwrap();
    assert_eq!(
        count(&mut open(&db, page, false).unwrap(), "t").unwrap(),
        rows
    );
    println!("{torn} torn leaves, all rows are right without their hints");
}

/// From how many columns on the hints reach the next block.
fn limit(page: usize, block: usize, columns: &[usize]) {
    for &columns in columns {
        torn(
            &format!("limit_{page}_{block}"),
            page,
            block,
            columns,
            false,
        );
    }
}

#[test]
#[ignore = "prints a table"]
fn limits_of_8_kb() {
    limit(8 * KB, 512, &[1, 40, 44, 46, 48, 50, 52, 54]);
}

#[test]
#[ignore = "prints a table"]
fn limits_of_16_kb() {
    limit(16 * KB, 512, &[1, 8, 16, 32, 44, 46, 48, 49, 50, 51, 52]);
}

#[test]
#[ignore = "prints a table"]
fn limits_of_32_kb() {
    limit(
        32 * KB,
        512,
        &[1, 2, 4, 8, 16, 24, 32, 40, 44, 46, 47, 48, 49, 50],
    );
}

#[test]
#[ignore = "prints a table"]
fn limits_of_64_kb() {
    limit(
        64 * KB,
        512,
        &[1, 2, 3, 4, 6, 8, 16, 24, 32, 40, 42, 43, 44, 46, 48],
    );
}

#[test]
#[ignore = "prints a table"]
fn limits_of_32_kb_and_blocks_of_4_kb() {
    limit(32 * KB, 4 * KB, &[490, 496, 497, 498, 499, 500]);
}
