//! A failed write of the log at every moment of an operation, for each kind of record.
//!
//! The operation either happens or does not. What is committed after it is there when the database
//! is opened again, together with everything that was committed before.

use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use super::crash_copy::crash_copy;
use super::maintenance::{Fixture, Recorder, Rows, check_index, check_pages, config, read};
use super::*;
use crate::SqlSession;

/// Let the write of the log after the next `skip` ones fail, unless [`FailWrite::came`] was called
/// before it.
pub(super) fn fail_write(wal: &Arc<WalManager>, skip: usize) -> FailWrite<'_> {
    let failed = Arc::new(AtomicBool::new(false));
    set_hook(Arc::downgrade(wal), skip, Arc::clone(&failed));
    FailWrite { wal, failed }
}

fn set_hook(wal: Weak<WalManager>, skip: usize, failed: Arc<AtomicBool>) {
    let Some(this) = wal.upgrade() else { return };
    // Each write takes the hook out, so it sets the next one.
    *this.test_write_hook.lock().unwrap() = Some(Box::new(move || {
        if skip > 0 {
            set_hook(wal.clone(), skip - 1, Arc::clone(&failed));
            return Ok(());
        }
        failed.store(true, SeqCst);
        Err(std::io::Error::other("injected"))
    }));
}

pub(super) struct FailWrite<'a> {
    wal: &'a WalManager,
    failed: Arc<AtomicBool>,
}

impl FailWrite<'_> {
    /// Whether the write came. It does not come later either.
    pub(super) fn came(&self) -> bool {
        *self.wal.test_write_hook.lock().unwrap() = None;
        self.failed.load(SeqCst)
    }
}

fn row(k: i64, width: usize) -> Vec<Value> {
    vec![Value::Int64(k), Value::VarChar("v".repeat(width))]
}

/// Inserts rows, changes some and deletes some, in one transaction.
fn write(db: &Database, table: TableId, rows: &mut Rows, from: i64, count: i64, width: usize) {
    let mut txn = db.begin_txn();
    for k in from..from + count {
        let id = txn.insert(table, row(k, width)).unwrap();
        rows.insert(id.0, (k, "v".repeat(width)));
    }
    let ids: Vec<u64> = rows.keys().copied().collect();
    for &id in ids.iter().step_by(7) {
        let k = rows[&id].0 + 1000;
        assert!(
            txn.update(table, RowId(id), &[(0, Value::Int64(k))])
                .unwrap()
        );
        rows.get_mut(&id).unwrap().0 = k;
    }
    for id in ids.iter().skip(3).step_by(11) {
        assert!(txn.delete(table, RowId(*id)).unwrap());
        rows.remove(id);
    }
    txn.commit().unwrap();
}

/// An operation that changes `rows` if it succeeds.
type Operation = fn(&Arc<Database>, TableId, &mut Rows) -> Result<()>;

/// Run `operation` once for each write of the log that it makes, and let that one fail. Then
/// commit more, open a copy of the files as after a crash, and compare.
fn at_every_write(name: &str, width: usize, operation: Operation) {
    let writes = at_every_write_of(name, width, |context, fx, table, rows, failed| {
        let before = rows.clone();
        let result = operation(&fx.db, table, rows);
        let failed = failed();
        match result {
            Ok(()) => {}
            Err(Error::Io(_)) if failed => *rows = before,
            Err(err) => panic!("{context}: {err}"),
        }
        assert!(read(&fx.db, table) == *rows, "{context}: before the crash");
        // Small ones still fit into a leaf that was too full for the row that failed.
        write(&fx.db, table, rows, 5000, 4, 1);

        let db = crash(fx);
        check_pages(&db);
        assert!(read(&db, table) == *rows, "{context}: after the crash");
        check_index(&db, table, rows);
        while !db.vacuum_step(table, 100).unwrap().done {}
        assert!(read(&db, table) == *rows, "{context}: after a vacuum");
        check_index(&db, table, rows);
    });
    assert!(writes > 0, "{name} did not write the log");
}

/// Like [`at_every_write`] for a statement that ends the rows of the table. Once its record is in
/// the log, only opening the database again shows whether it has happened, and until then nobody
/// can use the table.
fn ends_rows_at_every_write(name: &str, statement: fn(&Database) -> Result<()>) {
    let mut unchanged = 0;
    let mut open = 0;
    at_every_write_of(name, 200, |context, fx, table, rows, failed| {
        let gone = |db: &Database| match db.table_id("t") {
            Ok(_) => read(db, table).is_empty(),
            Err(_) => true,
        };
        let result = statement(&fx.db);
        let failed = failed();
        if result.is_ok() {
            assert!(gone(&fx.db), "{context}");
        } else {
            assert!(matches!(result, Err(Error::Io(_))) && failed, "{context}");
            if fx.db.catalog.read().unwrap().incomplete_drop.is_none() {
                assert!(read(&fx.db, table) == *rows, "{context}: before the crash");
                write(&fx.db, table, rows, 5000, 4, 1);
                unchanged += 1;
            } else {
                open += 1;
            }
        }
        let certain = fx.db.catalog.read().unwrap().incomplete_drop.is_none();
        let db = crash(fx);
        check_pages(&db);
        if result.is_ok() || (!certain && gone(&db)) {
            assert!(gone(&db), "{context}: after the crash");
        } else {
            assert!(read(&db, table) == *rows, "{context}: after the crash");
            check_index(&db, table, rows);
        }
    });
    assert!(unchanged > 0 && open > 0, "{unchanged} {open}");
}

/// Call `check` with a new database, and let one write of the log fail that comes after the start.
/// Its last argument ends that and says whether the write came. Goes on until it does not come, and
/// returns how many came.
fn at_every_write_of(
    name: &str,
    width: usize,
    mut check: impl FnMut(&str, &Fixture, TableId, &mut Rows, &dyn Fn() -> bool),
) -> usize {
    let mut config = config(true);
    // Every record comes after a write of those before it, because this is the smallest limit.
    config.group_commit.auto_flush_bytes = 4096;
    for skip in 0.. {
        let fx = Fixture::with(&format!("failed_log_{name}_{skip}"), config.clone());
        let table = fx.table("t");
        let mut rows = Rows::new();
        for i in 0..3 {
            write(&fx.db, table, &mut rows, i * 100, 30, width);
        }
        // So that the first record of the operation has to write as well.
        fill_log(&fx.db);
        let fail = fail_write(&fx.db.wal, skip);
        let context = format!("{name}, write {skip}");
        check(&context, &fx, table, &mut rows, &|| fail.came());
        let came = fail.failed.load(SeqCst);
        fx.close();
        if !came {
            println!("{name}: {skip} writes");
            return skip;
        }
    }
    unreachable!()
}

/// Open a copy of the files as a crash would leave them now.
fn crash(fx: &Fixture) -> Database {
    let copy = fx.dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    Database::open(&copy, fx.db.config.clone()).unwrap()
}

/// Add so much to the log that the next record has to write it first.
pub(super) fn fill_log(db: &Database) {
    db.wal.append_buffered(TxnId::NONE, page(db)).unwrap();
}

/// A record that changes nothing: the catalog as it is.
fn page(db: &Database) -> WalRecord {
    WalRecord::PageImage {
        page_id: PageId::CATALOG,
        image: db.bp.fetch_read(PageId::CATALOG).unwrap().to_vec(),
    }
}

/// `InsertSlot`, `IndexInsert`, `TreeSplit` and `IndexTreeSplit`.
#[test]
fn an_insert() {
    at_every_write("insert", 200, |db, table, rows| {
        let mut txn = db.begin_txn();
        let mut added = Vec::new();
        for k in 0..150 {
            added.push((txn.insert(table, row(k, 200))?.0, (k, "v".repeat(200))));
        }
        txn.commit()?;
        rows.extend(added);
        Ok(())
    });
}

/// Also `PageImage` for the values outside of the leaf.
#[test]
fn an_insert_of_large_values() {
    at_every_write("large", 3000, |db, table, rows| {
        let mut txn = db.begin_txn();
        let mut added = Vec::new();
        for k in 0..8 {
            added.push((
                txn.insert(table, row(k, 20_000))?.0,
                (k, "v".repeat(20_000)),
            ));
        }
        txn.commit()?;
        rows.extend(added);
        Ok(())
    });
}

/// `MarkDeleted` and `UpdateColumns`, and `LeafCompaction` to make room for the new versions.
#[test]
fn an_update() {
    for (name, width) in [("update", 200), ("update_large", 3000)] {
        at_every_write(name, width, |db, table, rows| {
            let mut txn = db.begin_txn();
            let mut new = rows.clone();
            for round in 0..2 {
                for (&id, value) in new.iter_mut().take(25) {
                    let k = value.0 + 10 + round;
                    txn.update(table, RowId(id), &[(0, Value::Int64(k))])?;
                    value.0 = k;
                }
            }
            txn.commit()?;
            *rows = new;
            Ok(())
        });
    }
}

/// `PageImage` for each long default that a leaf gets, and then `LeafCompaction`. If anything fails
/// before that, the pages of the defaults are given back.
#[test]
fn a_write_after_a_long_default_was_added() {
    let (mut added, mut failed_later) = (0, 0);
    at_every_write_of("default", 200, |context, fx, table, rows, failed| {
        let default = "d".repeat(6000);
        let column = ColumnDef::new("pad", crate::DataType::VarChar, false)
            .with_default(Value::VarChar(default.clone()));
        let change = |db: &Database, rows: &mut Rows, by: i64| {
            let mut txn = db.begin_txn();
            let mut new = rows.clone();
            for (&id, value) in new.iter_mut().step_by(40) {
                value.0 += by;
                txn.update(table, RowId(id), &[(0, Value::Int64(value.0))])?;
            }
            txn.commit()?;
            *rows = new;
            Ok(())
        };
        let altered = fx.db.alter_table_add_column(table, column);
        let changed = match &altered {
            Ok(_) => change(&fx.db, rows, 10),
            Err(_) => Ok(()),
        };
        let failed = failed();
        for result in [altered.as_ref().map(|_| ()), changed.as_ref().map(|_| ())] {
            assert!(
                result.is_ok() || matches!(result, Err(Error::Io(_))) && failed,
                "{context}: {result:?}"
            );
        }
        added += usize::from(altered.is_ok());
        failed_later += usize::from(changed.is_err());
        assert!(read(&fx.db, table) == *rows, "{context}: before the crash");
        check_pages(&fx.db);
        change(&fx.db, rows, 100).unwrap();

        let db = crash(fx);
        assert_eq!(check_pages(&db).1, 0, "{context}: lost pages");
        assert!(read(&db, table) == *rows, "{context}: after the crash");
        check_index(&db, table, rows);
        if altered.is_ok() {
            let txn = db.begin_txn();
            for &id in rows.keys() {
                let row = txn.get(table, RowId(id)).unwrap().unwrap();
                assert!(
                    row.values[2] == Value::VarChar(default.clone()),
                    "{context}"
                );
            }
            txn.abort().unwrap();
        }
        while !db.vacuum_step(table, 100).unwrap().done {}
        assert!(read(&db, table) == *rows, "{context}: after a vacuum");
        check_pages(&db);
    });
    assert!(added > 20 && failed_later > 20, "{added} {failed_later}");
}

/// `MarkDeleted`, then `LeafCompaction`, `TreeUnlink`, `IndexDelete` and `IndexTreeUnlink`.
#[test]
fn a_delete_and_a_vacuum() {
    for (name, width) in [("vacuum", 200), ("vacuum_large", 3000)] {
        at_every_write(name, width, |db, table, rows| {
            let mut txn = db.begin_txn();
            for &id in rows.keys() {
                if id > 20 {
                    txn.delete(table, RowId(id))?;
                }
            }
            txn.commit()?;
            // Only the vacuum can fail from here on, and that changes no rows.
            rows.retain(|&id, _| id <= 20);
            for _ in 0..2 {
                while !matches!(db.vacuum_step(table, 100), Ok(step) if step.done) {}
            }
            Ok(())
        });
    }
}

/// `TxnAbort`, and `LeafCompaction` and `IndexDelete` for the rows that go.
#[test]
fn a_rollback() {
    for (name, width) in [("rollback", 200), ("rollback_large", 3000)] {
        at_every_write(name, width, |db, table, rows| {
            let mut txn = db.begin_txn();
            let ids: Vec<_> = rows.keys().copied().collect();
            let written = (|| {
                for k in 0..10 {
                    txn.insert(table, row(k, 3000))?;
                }
                for &id in ids.iter().take(15) {
                    txn.update(table, RowId(id), &[(0, Value::Int64(-1))])?;
                }
                Ok(())
            })();
            written.and(txn.abort())
        });
    }
}

/// `IndexBuildBegin`, `PageImage`, `IndexTreeSplit` and `DropIndex`.
#[test]
fn an_index_that_is_built_and_dropped() {
    at_every_write("index", 200, |db, table, _| {
        db.create_index("other", table, vec![1], false)?;
        db.drop_index("other")
    });
}

/// `TruncateTable`, and the empty tree that replaces the old one.
#[test]
fn a_truncate() {
    ends_rows_at_every_write("truncate", |db| db.truncate_table("t"));
}

/// `DropTable`.
#[test]
fn a_drop() {
    ends_rows_at_every_write("drop", |db| db.drop_table("t"));
}

/// The pages that a failed split has allocated are used by the next one.
#[test]
fn a_split_that_was_not_logged_loses_no_page() {
    let mut config = config(true);
    config.group_commit.auto_flush_bytes = 4096;
    let fx = Fixture::with("failed_split", config);
    let table = fx.table("t");
    let mut rows = Rows::new();
    write(&fx.db, table, &mut rows, 0, 300, 200);
    let mut failures = 0;
    for k in 0..300 {
        fill_log(&fx.db);
        let fail = fail_write(&fx.db.wal, (k % 3) as usize);
        let mut txn = fx.db.begin_txn();
        let result = txn.insert(table, row(k, 200));
        fail.came();
        match result {
            Ok(id) => {
                txn.commit().unwrap();
                rows.insert(id.0, (k, "v".repeat(200)));
            }
            Err(_) => {
                failures += 1;
                drop(txn);
            }
        }
        assert_eq!(check_pages(&fx.db).1, 0, "row {k}");
    }
    assert!(failures > 100, "{failures}");
    assert!(read(&fx.db, table) == rows);
    fx.close();
}

/// At each moment, the list of free pages, the pages themselves or the log say that they are free.
#[test]
fn checkpoints_lose_no_page_that_was_given_back() {
    for stays_full in [false, true] {
        let fx = Fixture::new(&format!("given_back_{stays_full}"));
        let db = &fx.db;
        let table = fx.table("t");
        db.checkpoint().unwrap();
        let full = || {
            *db.disk.test_write_hook.lock().unwrap() =
                Some(Box::new(|| Err(std::io::ErrorKind::StorageFull.into())));
        };
        let mut pages = db.disk.split_pages();
        pages.allocate().unwrap();
        // Takes the next ones, so that this one is not the last.
        fx.table("other");
        full();
        drop(pages);
        assert_eq!(db.disk.unwritten_pages().len(), 1);
        db.wal.flush_sync().unwrap();
        db.disk.sync().unwrap();

        let recorder = Recorder::start(&fx, ());
        if stays_full {
            // While somebody writes, a checkpoint goes on with the same log.
            let mut txn = db.begin_txn();
            txn.insert(table, row(1, 10)).unwrap();
            full();
            db.checkpoint().unwrap();
            assert!(db.wal.read_all_frames().unwrap().0.len() > 3);
            txn.commit().unwrap();
            full();
            db.checkpoint().unwrap();
            // The checkpoint, the meta page and the free page.
            assert_eq!(db.wal.read_all_frames().unwrap().0.len(), 3);
            assert_eq!(db.disk.unwritten_pages().len(), 1);
        }
        db.checkpoint().unwrap();
        assert_eq!(db.disk.unwritten_pages().len(), 0);
        assert_eq!(check_pages(db).1, 0);
        // A write of the log that is not part of a checkpoint.
        let mut txn = db.begin_txn();
        txn.insert(table, row(2, 10)).unwrap();
        txn.commit().unwrap();
        db.wal.flush_sync().unwrap();
        recorder.crash_everywhere(&fx, |_, _, _| ());
        fx.close();
    }
}

/// Let writes of `data.pax` fail after the next `skip` ones: one, or all until the hook is removed.
fn fail_data_writes(disk: Weak<DiskManager>, skip: usize, once: bool, failed: Arc<AtomicBool>) {
    let Some(this) = disk.upgrade() else { return };
    *this.test_write_hook.lock().unwrap() = Some(Box::new(move || {
        if skip > 0 {
            fail_data_writes(disk.clone(), skip - 1, once, failed);
            return Ok(());
        }
        failed.store(true, SeqCst);
        if !once {
            fail_data_writes(disk.clone(), 0, once, failed);
        }
        Err(std::io::ErrorKind::StorageFull.into())
    }));
}

/// A vacuum unlinks pages before it gives them back. It can fail in between.
#[test]
fn a_vacuum_that_fails_loses_no_page() {
    let mut config = config(true);
    config.group_commit.auto_flush_bytes = 4096;
    let run = |name: &str, in_log: bool, once: bool| {
        let mut failures = 0;
        for skip in 0..100 {
            let fx = Fixture::with(name, config.clone());
            let db = &fx.db;
            let table = fx.table("t");
            db.create_index("t_v", table, vec![0], false).unwrap();
            let mut rows = Rows::new();
            write(db, table, &mut rows, 0, 400, 300);
            write(db, table, &mut rows, 400, 10, 30_000);
            let mut txn = db.begin_txn();
            for (i, id) in read(db, table).into_keys().enumerate() {
                if i % 50 != 0 {
                    txn.delete(table, RowId(id)).unwrap();
                    rows.remove(&id);
                }
            }
            txn.commit().unwrap();
            db.checkpoint().unwrap();

            let failed = Arc::new(AtomicBool::new(false));
            if in_log {
                set_hook(Arc::downgrade(&db.wal), skip, Arc::clone(&failed));
            } else {
                fail_data_writes(Arc::downgrade(&db.disk), skip, once, Arc::clone(&failed));
            }
            let result = db.vacuum(table);
            *db.wal.test_write_hook.lock().unwrap() = None;
            *db.disk.test_write_hook.lock().unwrap() = None;
            let has_failed = failed.load(SeqCst);
            failures += usize::from(has_failed);
            let context = format!("{name} {skip}: {:?}", result.err());
            let unwritten = db.disk.unwritten_pages().len();
            assert_eq!(check_pages(db).1, unwritten, "{context}");

            let copy = fx.dir.with_extension("copy");
            let _ = std::fs::remove_dir_all(&copy);
            crash_copy(&fx.dir, &copy);
            let opened = Database::open(&copy, config.clone()).unwrap();
            assert_eq!(check_pages(&opened).1, 0, "{context}: after a crash");
            assert!(read(&opened, table) == rows, "{context}");
            drop(opened);
            std::fs::remove_dir_all(&copy).unwrap();
            db.checkpoint().unwrap();
            assert_eq!(check_pages(db).1, 0, "{context}: after a checkpoint");
            assert!(read(db, table) == rows, "{context}");
            fx.close();
            if !has_failed {
                break;
            }
        }
        assert!(failures > 3, "{name}: {failures}");
    };
    std::thread::scope(|scope| {
        scope.spawn(|| run("vacuum_log", true, true));
        scope.spawn(|| run("vacuum_data", false, true));
        scope.spawn(|| run("vacuum_full", false, false));
    });
}

/// The pages that were written before the error are given back, also by recovery.
#[test]
fn a_long_value_that_fails_loses_no_page() {
    let mut config = config(true);
    config.group_commit.auto_flush_bytes = 4096;
    config.buffer_pool_pages = 24;
    for (name, in_log, once) in [
        ("value_log", true, true),
        ("value_evict", false, true),
        ("value_full", false, false),
    ] {
        let fx = Fixture::with(name, config.clone());
        let db = &fx.db;
        let table = fx.table("t");
        let mut rows = Rows::new();
        write(db, table, &mut rows, 0, 50, 200);
        let mut failures = 0;
        for skip in 0..100 {
            let copy = fx.dir.with_extension("copy");
            db.checkpoint().unwrap();
            let failed = Arc::new(AtomicBool::new(false));
            if in_log {
                set_hook(Arc::downgrade(&db.wal), skip, Arc::clone(&failed));
            } else {
                fail_data_writes(Arc::downgrade(&db.disk), skip, once, Arc::clone(&failed));
            }
            let mut txn = db.begin_txn();
            let result = txn.insert(table, row(1, 300_000));
            *db.wal.test_write_hook.lock().unwrap() = None;
            let context = format!("{name} {skip}");
            match result {
                Ok(id) => {
                    txn.commit().unwrap();
                    rows.insert(id.0, (1, "v".repeat(300_000)));
                }
                Err(err) => {
                    assert!(failed.load(SeqCst), "{context}: {err}");
                    drop(txn);
                    failures += 1;
                }
            }
            *db.disk.test_write_hook.lock().unwrap() = None;
            let unwritten = db.disk.unwritten_pages().len();
            assert_eq!(check_pages(db).1, unwritten, "{context}");
            db.wal.flush_sync().unwrap();
            crash_copy(&fx.dir, &copy);
            let opened = Database::open(&copy, config.clone()).unwrap();
            assert_eq!(check_pages(&opened).1, 0, "{context}: after a crash");
            assert!(read(&opened, table) == rows, "{context}");
            drop(opened);
            std::fs::remove_dir_all(&copy).unwrap();
            db.checkpoint().unwrap();
            assert_eq!(check_pages(db).1, 0, "{context}: after a checkpoint");
            if !failed.load(SeqCst) {
                break;
            }
        }
        assert!(failures > 10, "{name}: {failures}");
        assert!(read(db, table) == rows);
        fx.close();
    }
}

/// An error of a statement is the last that one hears of it, and a later flush adds nothing.
#[test]
fn a_record_that_failed_is_not_written_later() {
    let mut config = config(true);
    config.group_commit.auto_flush_bytes = 4096;
    let fx = Fixture::with("failed_record", config);
    let wal = &fx.db.wal;
    fill_log(&fx.db);
    let last = wal.current_lsn();
    let abort = |id| WalRecord::TxnAbort { txn_id: TxnId(id) };
    for batch in [false, true] {
        let fail = fail_write(wal, 0);
        let result = match batch {
            false => wal.append(TxnId(900), abort(900)),
            true => wal.append_batch(TxnId(900), &[abort(900), abort(901)]),
        };
        assert!(matches!(result, Err(Error::Io(_))), "{result:?}");
        assert!(fail.came());
        assert_eq!(wal.current_lsn(), last);
    }
    wal.append(TxnId(902), abort(902)).unwrap();
    wal.flush_sync().unwrap();
    let (frames, _, _) = wal.read_all_frames().unwrap();
    let aborted: Vec<_> = frames
        .iter()
        .filter(|frame| frame.txn_id.0 >= 900)
        .map(|frame| frame.txn_id.0)
        .collect();
    assert_eq!(aborted, [902]);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session.execute("CHECKPOINT").unwrap();
    drop(session);
    fx.close();
}

/// Such a page is a hole in `data.pax`, which takes no space until something is written there.
#[test]
fn new_pages_that_a_full_disk_keeps_off_the_free_list_are_not_lost() {
    let fx = Fixture::new("unwritten_pages");
    let db = &fx.db;
    fx.table("before");
    let full = || {
        *db.disk.test_write_hook.lock().unwrap() =
            Some(Box::new(|| Err(std::io::ErrorKind::StorageFull.into())));
    };
    // The page of a split that fails after others have used the next ones.
    let lose_page = |name| {
        let mut pages = db.disk.split_pages();
        let page = pages.allocate().unwrap();
        fx.table(name);
        (page, pages)
    };
    let check = |db: &Database, page, others| {
        assert_eq!(check_pages(db).1, others);
        let page = db.disk.read_page(page).unwrap();
        let header = PageHeader::read_from(&page, None).unwrap();
        assert_eq!(header.page_type, PageType::Free);
    };
    let check_after_crash = |page, others| {
        let copy = fx.dir.with_extension("copy");
        crash_copy(&fx.dir, &copy);
        let db = Database::open(&copy, fx.db.config().clone()).unwrap();
        check(&db, page, others);
        drop(db);
        std::fs::remove_dir_all(copy).unwrap();
    };

    let (page, pages) = lose_page("first");
    full();
    drop(pages);
    db.wal.flush_sync().unwrap();
    check_after_crash(page, 0);
    // A write can also succeed in part.
    let data = std::fs::OpenOptions::new()
        .write(true)
        .open(fx.dir.join("data.pax"));
    let at = u64::from(page.0) * db.config().page_size as u64;
    std::os::unix::fs::FileExt::write_all_at(&data.unwrap(), &[7; 4096], at).unwrap();
    check_after_crash(page, 0);
    db.checkpoint().unwrap();
    check(db, page, 0);
    // Nobody uses it from now on.
    assert_eq!(db.disk.allocate_page().unwrap(), page);

    // The disk is still full during the next checkpoint.
    let (other, pages) = lose_page("second");
    let (page, more) = lose_page("third");
    db.checkpoint().unwrap();
    for pages in [more, pages] {
        full();
        drop(pages);
    }
    full();
    db.checkpoint().unwrap();
    check_after_crash(page, 1);
    check_after_crash(other, 1);

    // The log still says that both are free, but newer records use them for a table and its index.
    fx.table("fourth");
    db.wal.flush_sync().unwrap();
    let check_used = |db: &Database| {
        let (leaves, others) = check_pages(db);
        assert!(leaves.concat().contains(&other));
        assert_eq!(others, 1);
    };
    check_used(db);
    let copy = fx.dir.with_extension("copy");
    crash_copy(&fx.dir, &copy);
    // The second time, recovery has less to do.
    for _ in 0..2 {
        check_used(&Database::open(&copy, db.config().clone()).unwrap());
    }
    std::fs::remove_dir_all(copy).unwrap();
}
