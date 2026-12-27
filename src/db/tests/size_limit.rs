//! `DbConfig::max_database_bytes`. The limits are a few megabytes, so nothing here fills a disk.

use super::crash_copy::crash_copy;
use super::maintenance::{Fixture, Rng, check_pages, config};
use super::*;
use std::cell::Cell;

use crate::exec::spill::SpillAccounting;
use crate::storage::disk::IoEvent;
use crate::storage::usage::bytes_below;
use crate::{CdcSubscription, DatabaseSize, SqlResult, SqlSession};

const LIMIT: u64 = 6 << 20;

fn limited(limit: u64) -> DbConfig {
    DbConfig {
        max_database_bytes: Some(limit),
        ..config(false)
    }
}

fn is_full<T: std::fmt::Debug>(result: Result<T>) -> bool {
    match result {
        Ok(_) => false,
        Err(Error::DatabaseFull { used, limit }) => {
            assert!(used <= limit, "{used} of {limit}");
            true
        }
        Err(err) => panic!("{err}"),
    }
}

/// Measures the files whenever something is written.
struct Watch {
    most: Arc<AtomicU64>,
}

impl Watch {
    fn new(db: &Database, dir: &Path) -> Self {
        let most = Arc::new(AtomicU64::new(0));
        let (seen, dir) = (Arc::clone(&most), dir.to_path_buf());
        let observer: crate::storage::disk::IoObserver = Arc::new(move |_: IoEvent| {
            seen.fetch_max(bytes_below(&dir).unwrap(), AtomicOrdering::Relaxed);
        });
        *db.disk.test_observer.lock().unwrap() = Some(Arc::clone(&observer));
        *db.wal.test_observer.lock().unwrap() = Some(observer);
        Self { most }
    }

    fn check(&self, limit: u64) {
        let most = self.most.load(AtomicOrdering::Relaxed);
        assert!(most <= limit, "{most} of {limit}");
    }
}

/// What the files take is what the database believes, once nothing is pending.
fn check_size(db: &Database, dir: &Path) -> DatabaseSize {
    db.wal.flush_sync().unwrap();
    db.bp.flush_all().unwrap();
    let size = db.stats().size;
    let real = |name: &str| bytes_below(&dir.join(name)).unwrap();
    assert_eq!(
        size.wal_bytes,
        std::fs::metadata(dir.join("wal.log")).unwrap().len()
    );
    assert_eq!(size.cdc_bytes, real("cdc"));
    assert_eq!(size.view_bytes, real("views"));
    let data = std::fs::metadata(dir.join("data.pax")).unwrap().len();
    assert!(data <= size.data_bytes, "{data} of {}", size.data_bytes);
    let (_, mut free, count) = db.disk.alloc_state();
    let mut found = 0;
    while !free.is_none() {
        found += 1;
        free = crate::page::read_free_page_next(&db.disk.read_page(free).unwrap());
    }
    assert_eq!(found, count);
    assert_eq!(size.free_data_bytes, u64::from(count) * 8192);
    assert!(size.total_bytes() <= size.limit_bytes.unwrap(), "{size:?}");
    size
}

/// All room that was set aside was given back.
fn check_idle(db: &Database) {
    assert_eq!(db.usage.set_aside(), (0, 0, 0));
}

fn count(session: &mut SqlSession, table: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    match session.execute(&sql).unwrap() {
        SqlResult::Query { rows, .. } => match rows[0][0] {
            Value::Int64(n) => n,
            ref other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// Write with `write` until even a checkpoint does not help. Returns how often it worked.
fn fill(
    session: &mut SqlSession,
    mut write: impl FnMut(&mut SqlSession, u64) -> Result<()>,
) -> u64 {
    let (mut done, mut checkpointed) = (0, false);
    loop {
        if !is_full(write(session, done)) {
            done += 1;
            checkpointed = false;
        } else if checkpointed {
            return done;
        } else {
            // Fails if a transaction keeps the log.
            is_full(session.execute("CHECKPOINT"));
            checkpointed = true;
        }
        assert!(done < 100_000, "never full");
    }
}

thread_local! {
    /// A transaction that is open while a database is filled.
    static READER: Cell<Option<crate::OwnedTransaction>> = const { Cell::new(None) };
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    GoOn,
    Reopen,
    Crash,
}

/// Fill a database, `make_room`, and write as much as before. Each time also after opening the full
/// database again.
fn becomes_usable_again(
    name: &str,
    setup: impl Fn(&mut SqlSession),
    write: impl Fn(&mut SqlSession, u64) -> Result<()>,
    make_room: impl Fn(&mut SqlSession),
) {
    for then in [Then::GoOn, Then::Reopen, Then::Crash] {
        let fx = Fixture::with(&format!("full_{name}_{then:?}"), limited(LIMIT));
        let (mut dir, mut db) = (fx.dir.clone(), fx.db);
        let mut watch = Watch::new(&db, &dir);
        let mut session = SqlSession::new(Arc::clone(&db));
        setup(&mut session);
        let first = fill(&mut session, &write);
        assert!(first >= 4, "{first}");
        check_size(&db, &dir);
        for round in 0..2 {
            watch.check(LIMIT);
            if then != Then::GoOn {
                drop(session);
                if then == Then::Crash {
                    let copy = fx.dir.with_extension(format!("crash{round}"));
                    crash_copy(&dir, &copy);
                    READER.set(None);
                    drop(db);
                    std::fs::remove_dir_all(&dir).unwrap();
                    dir = copy;
                } else {
                    READER.set(None);
                    drop(db);
                }
                db = Arc::new(Database::open(&dir, limited(LIMIT)).unwrap());
                watch = Watch::new(&db, &dir);
                session = SqlSession::new(Arc::clone(&db));
                check_size(&db, &dir);
            }
            READER.set(None);
            make_room(&mut session);
            check_idle(&db);
            let size = check_size(&db, &dir);
            let again = fill(&mut session, &write);
            println!("{name} {then:?}: {first} then {again}, {size:?}");
            assert!(again >= first * 3 / 4, "{first} then {again}, {size:?}");
            check_size(&db, &dir);
            assert_eq!(check_pages(&db).1, 0, "lost pages");
        }
        watch.check(LIMIT);
        READER.set(None);
        drop((session, db));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

fn sql(sql: &'static str) -> impl Fn(&mut SqlSession) {
    move |session| {
        session.execute_batch(sql).unwrap();
    }
}

/// Delete all rows of `t`, whose keys are not negative, and take their room. If that is too much for
/// one transaction, in parts. A view may first have to catch up.
fn way_out(session: &mut SqlSession) {
    let (mut done, mut part) = (0, 1 << 20);
    for _ in 0..200 {
        let sql = format!("DELETE FROM t WHERE k < {}", done + part);
        if is_full(session.execute(&sql)) {
            part = (part / 2).max(50);
            std::thread::sleep(std::time::Duration::from_millis(50));
        } else {
            done += part;
        }
        for sql in ["VACUUM", "CHECKPOINT"] {
            session
                .execute(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err}, {:?}", session.db().stats().size));
        }
        if count(session, "t") == 0 {
            return;
        }
    }
    panic!("{:?}", session.db().stats().size);
}

fn insert(session: &mut SqlSession, n: u64, rows: u64, width: usize) -> Result<()> {
    let rows: Vec<_> = (0..rows)
        .map(|i| {
            format!(
                "({}, '{}')",
                n * rows + i,
                format!("{:07}", n + i).repeat(width / 7)
            )
        })
        .collect();
    let sql = format!("INSERT INTO t VALUES {}", rows.join(", "));
    session.execute(&sql).map(drop)
}

#[test]
fn a_database_full_of_rows_becomes_usable_again() {
    becomes_usable_again(
        "rows",
        sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)"),
        |session, n| insert(session, n, 100, 200),
        way_out,
    );
}

#[test]
fn a_database_full_of_index_entries_becomes_usable_again() {
    becomes_usable_again(
        "indexes",
        sql("CREATE TABLE t (k BIGINT NOT NULL PRIMARY KEY, v VARCHAR);
         CREATE INDEX t_v ON t (v);
         CREATE INDEX t_vk ON t (v, k)"),
        |session, n| insert(session, n, 50, 200),
        way_out,
    );
}

#[test]
fn a_database_full_of_long_texts_becomes_usable_again() {
    becomes_usable_again(
        "texts",
        sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)"),
        |session, n| insert(session, n, 1, 100_000),
        way_out,
    );
}

#[test]
fn a_database_full_of_versions_of_one_row_becomes_usable_again() {
    becomes_usable_again(
        "versions",
        sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR); INSERT INTO t VALUES (1, 'old')"),
        |session, n| {
            if n == 0 {
                // It keeps all versions, and also the log.
                READER.set(Some(session.db().begin_owned_txn()));
            }
            // One page has to hold the row, so it cannot have many short versions.
            let sql = format!("UPDATE t SET v = '{}'", format!("{n:07}").repeat(8000));
            session.execute(&sql).map(drop)
        },
        |session| {
            session.execute("VACUUM").unwrap();
            session.execute("CHECKPOINT").unwrap();
            assert_eq!(count(session, "t"), 1);
        },
    );
}

/// Read everything that a slot has and acknowledge it. The output of a view may have to wait until
/// that makes room for it.
fn consume(session: &mut SqlSession, slot: &str) {
    let now = session.db().latest_commit_ts();
    for _ in 0..1000 {
        let mut reader = session.db().open_cdc_slot(slot).unwrap();
        let full = loop {
            match reader.next_event() {
                Ok(Some(_)) => {}
                Ok(None) => break false,
                event => break is_full(event),
            }
        };
        let position = reader.position();
        reader.ack(position).unwrap();
        if position >= now {
            return;
        }
        if full {
            is_full(session.execute("CHECKPOINT"));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    panic!("{:?}", session.db().stats().size);
}

#[test]
fn a_database_full_of_changes_for_a_slot_becomes_usable_again() {
    becomes_usable_again(
        "slot",
        |session| {
            session
                .execute("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)")
                .unwrap();
            let db = session.db();
            let table = db.table_id("t").unwrap();
            db.create_cdc_slot("s", db.latest_commit_ts(), CdcSubscription::tables([table]))
                .unwrap();
        },
        |session, n| {
            // The table stays small. Only what the slot has not read adds up.
            insert(session, n, 100, 200)?;
            session.execute("TRUNCATE TABLE t").map(drop)
        },
        |session| {
            consume(session, "s");
            session.execute("CHECKPOINT").unwrap();
            way_out(session);
            consume(session, "s");
            session.execute("CHECKPOINT").unwrap();
        },
    );
}

#[test]
fn a_database_full_of_changes_of_a_view_becomes_usable_again() {
    becomes_usable_again(
        "view_slot",
        |session| {
            sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR);
                 CREATE MATERIALIZED VIEW m AS SELECT k, v FROM t WHERE k >= 0")(
                session
            );
            insert(session, 0, 1, 10).unwrap();
            let db = session.db();
            let (slot, _) = db.create_view_cdc_slot_with_snapshot("s", "m").unwrap();
            db.complete_cdc_bootstrap("s", slot.generation).unwrap();
        },
        |session, n| {
            // The view stays small. Only its output adds up.
            insert(session, n, 100, 200)?;
            session.execute("DELETE FROM t WHERE k > 0").map(drop)
        },
        |session| {
            consume(session, "s");
            session.execute("CHECKPOINT").unwrap();
            way_out(session);
            consume(session, "s");
            session.execute("CHECKPOINT").unwrap();
        },
    );
}

/// Without another transaction, only the log grows.
#[test]
fn a_checkpoint_makes_room_after_many_updates_of_one_row() {
    let fx = Fixture::with("full_log", limited(LIMIT));
    let watch = Watch::new(&fx.db, &fx.dir);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session
        .execute_batch(
            "CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR); INSERT INTO t VALUES (1, '')",
        )
        .unwrap();
    let update = format!("UPDATE t SET v = '{:01000}'", 7);
    for _ in 0..3 {
        let mut updates = 0;
        while !is_full(session.execute(&update)) {
            updates += 1;
        }
        assert!(updates > 500, "{updates}");
        let size = check_size(&fx.db, &fx.dir);
        assert!(size.wal_bytes > LIMIT / 2, "{size:?}");
        session.execute("CHECKPOINT").unwrap();
    }
    watch.check(LIMIT);
    drop(session);
    fx.close();
}

/// Nobody reports files that are deleted. A write has to look for itself before it gives up.
#[test]
fn a_write_finds_the_room_that_deleted_files_have_left() {
    let fx = Fixture::with("full_rescan", limited(LIMIT));
    let table = fx.table("t");
    let from = fx.db.latest_commit_ts();
    fx.db
        .create_cdc_slot("s", from, CdcSubscription::tables([table]))
        .unwrap();
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    let mut n = 0;
    for _ in 0..3 {
        while !is_full(insert(&mut session, n, 10, 200)) {
            n += 1;
        }
        // Files that are gone would leave less.
        let size = fx.db.stats().size;
        assert!(size.total_bytes() > LIMIT * 3 / 4, "{size:?}");
        consume(&mut session, "s");
        fx.db.checkpoint().unwrap();
    }
    drop(session);
    fx.close();
}

#[test]
fn a_transaction_that_hits_the_limit_can_be_rolled_back() {
    let fx = Fixture::with("full_rollback", limited(LIMIT));
    let watch = Watch::new(&fx.db, &fx.dir);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL PRIMARY KEY, v VARCHAR)")
        .unwrap();
    insert(&mut session, 0, 10, 100).unwrap();
    for _ in 0..3 {
        session.execute("BEGIN").unwrap();
        let mut n = 1;
        while !is_full(insert(&mut session, n, 100, 200)) {
            n += 1;
        }
        assert!(n > 20, "{n}");
        // Nothing of it is committed, not even with COMMIT.
        assert!(session.execute("COMMIT").is_err());
        let _ = session.execute("ROLLBACK");
        check_idle(&fx.db);
        assert_eq!(count(&mut session, "t"), 10);
        // What it wrote can be used again.
        session.execute("VACUUM").unwrap();
        session.execute("CHECKPOINT").unwrap();
        check_size(&fx.db, &fx.dir);
        assert_eq!(check_pages(&fx.db).1, 0);
    }
    watch.check(LIMIT);
    drop(session);
    fx.close();
}

/// Deleted rows take room in the CDC log too. If they took all, a view could not read them there.
#[test]
fn deletes_leave_room_for_those_who_follow_them() {
    let fx = Fixture::with("full_deletes", limited(LIMIT));
    let watch = Watch::new(&fx.db, &fx.dir);
    let table = fx.table("t");
    let from = fx.db.latest_commit_ts();
    fx.db
        .create_cdc_slot("s", from, CdcSubscription::tables([table]))
        .unwrap();
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    let mut n = 0;
    loop {
        if is_full(insert(&mut session, n, 10, 700)) {
            session.execute("CHECKPOINT").unwrap();
            if is_full(insert(&mut session, n, 10, 700)) {
                break;
            }
        }
        n += 1;
    }
    let rows = count(&mut session, "t");
    let mut deleted = 0;
    loop {
        let delete = format!("DELETE FROM t WHERE k = {deleted}");
        if is_full(session.execute(&delete)) {
            session.execute("CHECKPOINT").unwrap();
            if is_full(session.execute(&delete)) {
                break;
            }
        }
        deleted += 1;
        assert!(deleted < rows, "nothing was refused");
    }
    let size = fx.db.stats().size;
    let reserve = 128 * fx.db.config().page_size as u64;
    let files = size.total_bytes() - size.wal_bytes;
    assert!(files > LIMIT - reserve, "{size:?}");
    assert!(files <= LIMIT - reserve / 2, "{size:?}");

    consume(&mut session, "s");
    session.execute("CHECKPOINT").unwrap();
    assert!(!is_full(session.execute("DELETE FROM t WHERE k % 2 = 0")));
    watch.check(LIMIT);
    drop(session);
    fx.close();
}

/// Marking a row of each page as deleted takes little of the log, but undoing that takes an image of
/// each page. What does not fit stays, and nobody sees it.
#[test]
fn a_transaction_ends_even_if_there_is_no_room_to_undo_it() {
    let fx = Fixture::with("full_undo", limited(LIMIT));
    let watch = Watch::new(&fx.db, &fx.dir);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)")
        .unwrap();
    let mut n = 0;
    while fx.db.stats().size.data_bytes < LIMIT * 2 / 3 {
        insert(&mut session, n, 100, 200).unwrap();
        n += 1;
        if n % 8 == 0 {
            session.execute("CHECKPOINT").unwrap();
        }
    }
    session.execute("CHECKPOINT").unwrap();
    let rows = count(&mut session, "t");
    let delete = "DELETE FROM t WHERE k % 20 = 0";
    session.execute("BEGIN").unwrap();
    session.execute(delete).unwrap();
    session.execute("ROLLBACK").unwrap();
    let size = fx.db.stats().size;
    assert!(
        size.wal_bytes < size.data_bytes / 2,
        "all of it was undone: {size:?}"
    );
    check_idle(&fx.db);
    assert_eq!(count(&mut session, "t"), rows);

    session.execute("CHECKPOINT").unwrap();
    session.execute(delete).unwrap();
    let left = count(&mut session, "t");
    assert!(left < rows && left > rows / 2, "{left} of {rows}");
    session.execute("VACUUM").unwrap();
    assert_eq!(count(&mut session, "t"), left);
    assert_eq!(check_pages(&fx.db).1, 0);
    watch.check(LIMIT);
    drop(session);
    fx.close();
}

#[test]
fn a_database_can_be_opened_with_a_limit_that_it_exceeds() {
    let fx = Fixture::with("full_lower", config(false));
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)")
        .unwrap();
    for n in 0..400 {
        insert(&mut session, n, 100, 200).unwrap();
    }
    session.execute("CHECKPOINT").unwrap();
    drop(session);
    let Fixture { dir, db } = fx;
    assert!(db.stats().size.data_bytes > LIMIT);
    assert_eq!(db.stats().size.limit_bytes, None);
    drop(db);

    let db = Arc::new(Database::open(&dir, limited(LIMIT)).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    assert_eq!(count(&mut session, "t"), 40_000);
    let used = db.stats().size.total_bytes();
    for sql in ["INSERT INTO t VALUES (1, 'a')", "DELETE FROM t"] {
        match session.execute(sql) {
            Err(Error::DatabaseFull { used: u, limit }) => {
                assert!(u >= used && limit == LIMIT, "{u} of {limit}")
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    drop(session);
    drop(db);

    // There is a way out with a higher limit.
    let db = Arc::new(Database::open(&dir, limited(used + (2 << 20))).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    // One transaction would need more log than there is room for.
    assert!(is_full(session.execute("DELETE FROM t")));
    way_out(&mut session);
    insert(&mut session, 0, 100, 200).unwrap();
    drop(session);
    Fixture { dir, db }.close();
}

#[test]
fn a_limit_below_the_smallest_useful_one_is_an_error() {
    let dir = stage3_test_dir("size_limit_config");
    let least = 512 * 8192;
    let result = Database::open(&dir, limited(least - 1));
    assert!(matches!(result, Err(Error::InvalidConfig(_))));
    drop(Database::open(&dir, limited(least)).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A view with `REFRESH ASYNC` waits until there is room, and then goes on.
#[test]
fn an_async_view_catches_up_after_there_is_room_again() {
    let fx = Fixture::with("full_async", limited(LIMIT));
    let watch = Watch::new(&fx.db, &fx.dir);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR);
         CREATE TABLE u (k BIGINT NOT NULL, v VARCHAR);
         CREATE MATERIALIZED VIEW m REFRESH ASYNC AS SELECT v, COUNT(*) AS n FROM u GROUP BY v")(
        &mut session,
    );
    let caught_up = || {
        let now = fx.db.latest_commit_ts();
        let wait = Some(std::time::Duration::from_secs(60));
        assert!(fx.db.wait_for_view_commit_ts("m", now, wait).unwrap());
    };
    let mut expected = 0;
    for round in 0..3 {
        fill(&mut session, |session, n| insert(session, n, 100, 200));
        // The view may have to use the reserve for these.
        let mut added = 0;
        while !is_full(session.execute(&format!("INSERT INTO u VALUES (0, '{round}_{added}')"))) {
            added += 1;
            assert!(added < 10_000);
        }
        way_out(&mut session);
        for i in 0..20 {
            let sql = format!("INSERT INTO u VALUES (1, '{round}_{i}_new')");
            // `data.pax` stays as large as it is, so there is little room for other files. The view
            // needs some of it while it works, but not after that.
            if is_full(session.execute(&sql)) {
                caught_up();
                session.execute("CHECKPOINT").unwrap();
                session.execute(&sql).unwrap();
            }
        }
        expected += added + 20;
        caught_up();
        assert_eq!(count(&mut session, "m"), expected);
    }
    watch.check(LIMIT);
    drop(session);
    fx.close();
}

/// Views need room to follow what others delete, and to be saved. If they are what fills the
/// database, there may not be enough, but they can always be dropped.
#[test]
fn dropping_a_view_makes_room() {
    let define = |session: &mut SqlSession, refresh: &str| {
        let sql = format!(
            "CREATE MATERIALIZED VIEW m REFRESH {refresh} AS SELECT v, COUNT(*) AS n FROM t \
             GROUP BY v"
        );
        session.execute(&sql).unwrap();
    };
    for refresh in ["SYNC", "ASYNC"] {
        let fx = Fixture::with(&format!("full_view_{refresh}"), limited(LIMIT));
        let watch = Watch::new(&fx.db, &fx.dir);
        let mut session = SqlSession::new(Arc::clone(&fx.db));
        sql("CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR)")(&mut session);
        let mut first = 0;
        for round in 0..3 {
            define(&mut session, refresh);
            let done = fill(&mut session, |session, n| insert(session, n, 100, 200));
            if round == 0 {
                first = done;
            }
            println!("{refresh}: {done}, {:?}", fx.db.stats().size);
            assert!(done >= first / 4, "{first} then {done}");
            session.execute("DROP MATERIALIZED VIEW m").unwrap();
            way_out(&mut session);
            let size = check_size(&fx.db, &fx.dir);
            assert!(size.cdc_bytes + size.view_bytes + size.temporary_bytes < 100_000);
            check_idle(&fx.db);
        }
        watch.check(LIMIT);
        drop(session);
        fx.close();
    }
}

/// What a transaction sets aside for its commit is enough, whatever the rows are like. Otherwise
/// the commit may find that there is no room.
#[test]
fn a_commit_never_writes_more_than_was_set_aside_for_it() {
    for seed in 1..=24 {
        println!("seed {seed}");
        let mut rng = Rng(seed);
        let fx = Fixture::with(&format!("full_bound_{seed}"), limited(64 << 20));
        fx.db
            .update_cdc_config(|cdc| {
                cdc.wal_chunk_rows = 1 + rng.below(40) as usize;
                cdc.wal_chunk_bytes = (64 << 10) << rng.below(3);
            })
            .unwrap();
        let columns: Vec<_> = (0..1 + rng.below(12))
            .map(|i| {
                let types = [
                    DataType::Int64,
                    DataType::Int32,
                    DataType::Float64,
                    DataType::Bool,
                    DataType::VarChar,
                    DataType::VarBytes,
                    DataType::Timestamp,
                ];
                let ty = types[rng.below(types.len() as u64) as usize];
                (format!("c{i}"), ty)
            })
            .collect();
        let schema = columns
            .iter()
            .map(|(name, ty)| ColumnDef::new(name, *ty, true))
            .collect();
        let table = fx.db.create_table("t", schema).unwrap();
        fx.db
            .create_cdc_slot(
                "s",
                fx.db.latest_commit_ts(),
                CdcSubscription::tables([table]),
            )
            .unwrap();
        for _ in 0..4 {
            let mut txn = fx.db.begin_txn();
            let mut ids = Vec::new();
            for _ in 0..1 + rng.below(80) {
                let long = rng.below(20) == 0;
                let mut row = |ty: &DataType| {
                    if rng.below(5) == 0 {
                        return Value::Null;
                    }
                    let len = rng.below(if long { 20_000 } else { 30 }) as usize;
                    let n = rng.below(1 << 40) as i64;
                    match ty {
                        DataType::Int64 => Value::Int64(n),
                        DataType::Int32 => Value::Int32(n as i32),
                        DataType::Float64 => Value::Float64(n as f64),
                        DataType::Bool => Value::Bool(n % 2 == 0),
                        DataType::VarChar => Value::VarChar("x".repeat(len)),
                        DataType::VarBytes => Value::VarBytes(vec![7; len]),
                        _ => Value::Timestamp(n),
                    }
                };
                let values: Vec<_> = columns.iter().map(|(_, ty)| row(ty)).collect();
                if ids.is_empty() || rng.below(3) > 0 {
                    ids.push(txn.insert(table, values).unwrap());
                } else {
                    let id = ids[rng.below(ids.len() as u64) as usize];
                    assert!(
                        txn.update(
                            table,
                            id,
                            &values.into_iter().enumerate().collect::<Vec<_>>()
                        )
                        .unwrap()
                    );
                }
            }
            fx.db.wal.flush_sync().unwrap();
            let before = fx.db.stats().size;
            let (log, files, _) = fx.db.usage.set_aside();
            txn.commit().unwrap();
            fx.db.wal.flush_sync().unwrap();
            let after = fx.db.stats().size;
            let (log_grew, cdc_grew) = (
                after.wal_bytes - before.wal_bytes,
                after.cdc_bytes - before.cdc_bytes,
            );
            assert!(cdc_grew > 0);
            assert!(
                log_grew <= log && cdc_grew <= files,
                "{log_grew} of {log}, {cdc_grew} of {files}"
            );
            check_idle(&fx.db);
        }
        fx.close();
    }
}

/// The first change of a leaf since a checkpoint also logs what was there before. An index entry
/// moves the offsets of all entries after it, so with many indexes that is much.
#[test]
fn a_change_never_logs_more_than_was_set_aside_for_it() {
    let fx = Fixture::with("full_old_bytes", limited(64 << 20));
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    let indexes: Vec<_> = (0..80)
        .map(|i| format!("CREATE INDEX t{i} ON t (n, k);"))
        .collect();
    session
        .execute_batch(&format!(
            "CREATE TABLE t (k BIGINT NOT NULL PRIMARY KEY, n BIGINT, v VARCHAR); {}",
            indexes.concat()
        ))
        .unwrap();
    for from in (10..1000).step_by(90) {
        let rows: Vec<_> = (from..from + 90)
            .map(|k| format!("({k}, {k}, 'text')"))
            .collect();
        session
            .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
            .unwrap();
    }
    for sql in [
        "INSERT INTO t VALUES (1, 1, 'first')",
        "UPDATE t SET n = 0 WHERE k = 500",
        "UPDATE t SET v = 'other' WHERE k = 600",
        "DELETE FROM t WHERE k < 300",
        "VACUUM t",
        "CREATE INDEX late ON t (v, n)",
    ] {
        session.execute("CHECKPOINT").unwrap();
        let before = fx.db.stats().size.wal_bytes;
        let excess = fx
            .db
            .usage
            .log_excess(|| drop(session.execute(sql).unwrap()));
        let logged = fx.db.stats().size.wal_bytes - before;
        println!("{sql}: {logged} bytes");
        assert_eq!(excess, 0, "{sql}");
        check_idle(&fx.db);
    }
    drop(session);
    fx.close();
}

/// Statements of all kinds at the limit, with crashes. Whatever is refused has changed nothing,
/// and the files never exceed the limit.
#[test]
fn random_statements_at_the_limit_change_all_or_nothing() {
    std::thread::scope(|scope| {
        for worker in 0..4 {
            scope.spawn(move || {
                for seed in (1 + worker..=8).step_by(4) {
                    random_statements(seed);
                }
            });
        }
    });
}

fn random_statements(seed: u64) {
    let mut rng = Rng(seed);
    let limit = (512 + rng.below(300)) * 8192;
    println!("seed {seed}, limit {limit}");
    let fx = Fixture::with(&format!("full_random_{seed}"), limited(limit));
    let (mut dir, mut db) = (fx.dir, fx.db);
    let mut watch = Watch::new(&db, &dir);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute_batch(
            "CREATE TABLE t (k BIGINT NOT NULL, v VARCHAR); CREATE INDEX t_v ON t (v);
             CREATE TABLE u (k BIGINT NOT NULL, v VARCHAR)",
        )
        .unwrap();
    let views = seed % 3;
    if views > 0 {
        let refresh = ["SYNC", "ASYNC"][views as usize - 1];
        let sql = format!(
            "CREATE MATERIALIZED VIEW m REFRESH {refresh} AS SELECT k, COUNT(*) AS n FROM t \
             GROUP BY k"
        );
        session.execute(&sql).unwrap();
    }
    let mut rows = BTreeMap::<i64, String>::new();
    let (mut next_key, mut refused, mut crashes) = (0, 0, 0);
    let text = |rng: &mut Rng| {
        let long = rng.below(12) == 0;
        format!("{:06}", rng.below(1_000_000))
            .repeat(1 + rng.below(if long { 4000 } else { 60 }) as usize)
    };
    for step in 0..300 {
        let mut changed = rows.clone();
        let mut statements = Vec::new();
        let in_transaction = rng.below(4) == 0;
        for _ in 0..if in_transaction { 1 + rng.below(5) } else { 1 } {
            let from = rng.below(next_key as u64 + 1) as i64;
            match rng.below(20) {
                0..11 => {
                    let v = text(&mut rng);
                    // Long texts are in overflow pages, and too long for the index.
                    let v = if v.len() > 1000 {
                        v[..1000].to_string()
                    } else {
                        v
                    };
                    let keys = next_key..next_key + 1 + rng.below(60) as i64;
                    next_key = keys.end;
                    let values: Vec<_> = keys.clone().map(|k| format!("({k}, '{v}')")).collect();
                    statements.push(format!("INSERT INTO t VALUES {}", values.join(", ")));
                    changed.extend(keys.map(|k| (k, v.clone())));
                }
                11..14 => {
                    let (v, to) = (rng.below(1000).to_string(), from + rng.below(50) as i64);
                    statements.push(format!(
                        "UPDATE t SET v = '{v}' WHERE k >= {from} AND k < {to}"
                    ));
                    for (_, old) in changed.range_mut(from..to) {
                        old.clone_from(&v);
                    }
                }
                14 => {
                    let to = from + rng.below(400) as i64;
                    statements.push(format!("DELETE FROM t WHERE k >= {from} AND k < {to}"));
                    changed.retain(|k, _| !(from..to).contains(k));
                }
                15 => {
                    let v = text(&mut rng);
                    statements.push(format!("INSERT INTO u VALUES (1, '{v}')"));
                }
                16 if !in_transaction => statements.push("VACUUM".into()),
                17 if !in_transaction => statements.push("CHECKPOINT".into()),
                18 if !in_transaction => statements.push(
                    [
                        "TRUNCATE TABLE u",
                        "CREATE INDEX IF NOT EXISTS t_kv ON t (k, v)",
                        "DROP INDEX IF EXISTS t_kv",
                    ][rng.below(3) as usize]
                        .into(),
                ),
                _ => {}
            }
        }
        if in_transaction {
            statements.insert(0, "BEGIN".into());
            statements.push(if rng.below(4) == 0 {
                changed.clone_from(&rows);
                "ROLLBACK".into()
            } else {
                "COMMIT".into()
            });
        }
        let full = statements.iter().any(|sql| {
            let full = is_full(session.execute(sql));
            assert!(
                !full || !(sql.starts_with("ROLL") || sql == "COMMIT"),
                "{sql} failed"
            );
            full
        });
        if full {
            refused += 1;
            if in_transaction {
                let _ = session.execute("ROLLBACK");
            }
            if rng.below(3) == 0 {
                // Usually there is room again after this.
                let (from, to) = (rng.below(next_key as u64 + 1) as i64, next_key);
                let sql = format!("DELETE FROM t WHERE k >= {} AND k < {to}", from / 2);
                if !is_full(session.execute(&sql)) {
                    rows.retain(|k, _| !(from / 2..to).contains(k));
                }
                is_full(session.execute("TRUNCATE TABLE u"));
                session.execute("VACUUM").unwrap();
                session.execute("CHECKPOINT").unwrap();
            }
        } else {
            rows = changed;
        }
        if step % 20 == 0 {
            assert_eq!(count(&mut session, "t"), rows.len() as i64, "step {step}");
            check_rows(&mut session, &rows);
        }
        if rng.below(40) == 0 {
            watch.check(limit);
            let copy = dir.with_extension(format!("crash{crashes}"));
            crashes += 1;
            db.wal.flush_sync().unwrap();
            crash_copy(&dir, &copy);
            drop((session, db));
            std::fs::remove_dir_all(&dir).unwrap();
            dir = copy;
            db = Arc::new(Database::open(&dir, limited(limit)).unwrap());
            watch = Watch::new(&db, &dir);
            session = SqlSession::new(Arc::clone(&db));
            check_rows(&mut session, &rows);
            assert_eq!(check_pages(&db).1, 0, "lost pages");
        }
    }
    println!("seed {seed}: {refused} refused, {crashes} crashes");
    assert!(refused > 5);
    if views == 1 {
        assert_eq!(count(&mut session, "m"), rows.len() as i64);
    }
    if views > 0 {
        session.execute("DROP MATERIALIZED VIEW m").unwrap();
    }
    session.execute("DROP TABLE u").unwrap();
    way_out(&mut session);
    check_idle(&db);
    check_size(&db, &dir);
    assert_eq!(check_pages(&db).1, 0, "lost pages");
    let size = db.stats().size;
    assert!(
        !is_full(insert(&mut session, 0, 100, 200)),
        "{seed}: {size:?}"
    );
    watch.check(limit);
    drop((session, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

fn check_rows(session: &mut SqlSession, rows: &BTreeMap<i64, String>) {
    let SqlResult::Query { rows: found, .. } =
        session.execute("SELECT k, v FROM t ORDER BY k").unwrap()
    else {
        panic!()
    };
    let expected: Vec<_> = (rows.iter())
        .map(|(k, v)| vec![Value::Int64(*k), Value::VarChar(v.clone())])
        .collect();
    assert!(found == expected, "{} and {}", found.len(), expected.len());
}

/// A query that must not fail because the database is full also has helpers that write temporary
/// files.
#[test]
fn helpers_may_use_as_much_of_the_reserve_as_the_thread_that_they_help() {
    let mut config = limited(LIMIT);
    config.exec.worker_threads = 4;
    let fx = Fixture::with("helpers", config);
    let usage = &fx.db.usage;
    let (mut taken, part) = (0, 16 << 10);
    while !is_full(usage.grow_temporary(part)) {
        taken += part;
    }
    let mut stage = |expected: bool| {
        // Opens only if all four run at once.
        let barrier = std::sync::Barrier::new(4);
        let work = || {
            barrier.wait();
            !is_full(usage.grow_temporary(part))
        };
        let (inline, helpers) = fx.db.exec_pool().scope([work; 3].into_iter(), work);
        let grown: Vec<_> = (helpers.into_iter().chain([inline]))
            .map(|grown| grown.unwrap())
            .collect();
        assert_eq!(grown, [expected; 4]);
        taken += part * grown.iter().filter(|grown| **grown).count() as u64;
    };
    {
        let _reserve = may_use_reserve();
        stage(true);
    }
    // The same threads, which must not keep it.
    stage(false);
    assert_eq!(fx.db.exec_pool().thread_count(), 3);
    usage.shrink_temporary(taken);
    assert_eq!(fx.db.stats().size.temporary_bytes, 0);
    std::fs::remove_dir_all(&fx.dir).unwrap();
}

/// Statistics of the database include the size of its files, which takes longer than a small
/// statement.
#[test]
fn a_statement_does_not_look_at_the_files() {
    let dir = std::env::temp_dir().join(format!("fdb_no_scan_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, config(false)).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    db.stats();
    let before = db.usage.last_scan();
    assert!(before.is_some());
    for sql in [
        "INSERT INTO t VALUES (1, 2)",
        "SELECT v FROM t WHERE k = 1",
        "SELECT a.v FROM t AS a JOIN t AS b ON a.k = b.v",
        "UPDATE t SET v = 3 WHERE k = 1",
        "DELETE FROM t WHERE k = 1",
    ] {
        session.execute(sql).unwrap();
        assert_eq!(db.usage.last_scan(), before, "{sql}");
    }
    drop((session, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// FI-40: `DatabaseSize::writable_bytes` matches the exact threshold where `DiskUsage::admit`
/// rejects ordinary file-growing writes across page sizes and both small (MIN_RESERVE_PAGES)
/// and large (limit / 10) reserves; `checkpoint_with_outcome().wal_truncated` reports exact WAL
/// truncation status.
#[test]
fn writable_bytes_matches_admission_threshold_and_checkpoint_reports_truncation() {
    // Unlimited database reports `limit_bytes = None` and `writable_bytes = None`.
    {
        let dir = std::env::temp_dir().join(format!("fdb_fi40_unlim_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, config(false)).unwrap());
        let size = db.stats().size;
        assert_eq!(size.limit_bytes, None);
        assert_eq!(size.writable_bytes, None);

        let tid = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("v", DataType::Int64, false),
                ],
            )
            .unwrap();
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(1), Value::Int64(10)])
            .unwrap();
        tx.commit().unwrap();

        // With a read-only snapshot open, WAL STILL truncates cleanly (FI-27).
        let held_ro = db.begin_owned_txn();
        let ro_outcome = db.checkpoint_with_outcome().unwrap();
        assert!(ro_outcome.wal_truncated);
        assert!(ro_outcome.lsn > Lsn::ZERO);
        held_ro.finish_readonly().unwrap();

        // With an active write transaction open, WAL cannot truncate.
        let mut held_rw = db.begin_owned_txn();
        held_rw
            .insert(tid, vec![Value::Int64(2), Value::Int64(20)])
            .unwrap();
        let kept = db.checkpoint_with_outcome().unwrap();
        assert!(!kept.wal_truncated);
        assert!(kept.lsn > ro_outcome.lsn);
        held_rw.abort().unwrap();

        // Once the active writer finishes, WAL truncates cleanly.
        let truncated = db.checkpoint_with_outcome().unwrap();
        assert!(truncated.wal_truncated);
        assert!(truncated.lsn > kept.lsn);

        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // Check `writable_bytes` against `DiskUsage::admit` for both small-limit (MIN_RESERVE_PAGES
    // floor) and large-limit (limit / 10) across 8 KiB, 16 KiB, and 32 KiB page sizes.
    for (page_size, limit) in [
        (8192usize, 512 * 8192u64), // 4 MiB: reserve = max(409.6 KiB, 128*8 KiB = 1 MiB) = 1 MiB
        (8192usize, 32 << 20),      // 32 MiB: reserve = 3.2 MiB (> 1 MiB floor)
        (16384usize, 512 * 16384u64), // 8 MiB: reserve = 128 * 16 KiB = 2 MiB floor
        (16384usize, 64 << 20),     // 64 MiB: reserve = 6.4 MiB (> 2 MiB floor)
        (32768usize, 512 * 32768u64), // 16 MiB: reserve = 128 * 32 KiB = 4 MiB floor
        (32768usize, 128 << 20),    // 128 MiB: reserve = 12.8 MiB (> 4 MiB floor)
    ] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_fi40_lim_{page_size}_{limit}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size,
            max_database_bytes: Some(limit),
            ..config(false)
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let size = db.stats().size;
        assert_eq!(size.limit_bytes, Some(limit));
        let writable = size.writable_bytes.unwrap();
        let expected_reserve = (limit / 10).max(128 * page_size as u64);
        assert_eq!(writable, limit - expected_reserve);

        // Verify exact admission boundary via `DiskUsage::admit` for an ordinary file-growing need.
        let base_used = size.total_bytes() + db.usage.checkpoint_record();
        assert!(writable > base_used);
        let exact_room = writable - base_used;
        let ok = db.usage.admit(Need {
            files: exact_room,
            ..Need::default()
        });
        assert!(ok.is_ok(), "page_size={page_size}, limit={limit}: {ok:?}");
        drop(ok);
        let over = db.usage.admit(Need {
            files: exact_room + 1,
            ..Need::default()
        });
        assert!(
            matches!(over, Err(Error::DatabaseFull { limit: l, .. }) if l == limit),
            "page_size={page_size}, limit={limit}: {over:?}"
        );

        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
