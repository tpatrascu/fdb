//! Following a materialized view with the rights of a user, see
//! [`SqlSession::open_view_cdc_reader_with_snapshot`].

mod support;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use fdb::sql::types::format_value;
use fdb::{Error, EvictionReason, Result, SqlSession, ViewReader, ViewRows};
use support::*;

/// Two apps with the same rights. `other` reads all of `items`.
const STORE: &str = "
    CREATE TABLE items (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, title VARCHAR NOT NULL,
        price BIGINT NOT NULL, secret VARCHAR);
    INSERT INTO items VALUES (1, 1, 'Paint', 50, 'x'), (2, 1, 'Sweep', 10, 'y'),
        (3, 2, 'Gift', 777, 'z');
    CREATE USER first;
    CREATE USER second;
    CREATE USER other;
    GRANT CREATE VIEW ON DATABASE TO first;
    GRANT SELECT (id, space, title, price) ON items TO first WHERE space = 1;
    GRANT SELECT (id, space, title, price) ON items TO second WHERE space = 1;
    GRANT SELECT ON items TO other;";

const MODES: [&str; 3] = ["", " REFRESH ASYNC", " IN MEMORY"];

fn session(db: &TestDb, user: &str) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some(user)).unwrap();
    session
}

fn run(db: &TestDb, user: &str, sql: &str) {
    let result = session(db, user).execute(sql);
    result.unwrap_or_else(|e| panic!("{user}: {sql}: {e}"));
}

fn open(db: &TestDb, user: &str, view: &str) -> Result<(ViewReader, ViewRows)> {
    session(db, user).open_view_cdc_reader_with_snapshot(view)
}

fn store(name: &str, mode: &str) -> TestDb {
    let db = TestDb::new(name);
    db.sql(STORE);
    let sql = format!("CREATE MATERIALIZED VIEW m{mode} AS SELECT id, title, price FROM items");
    run(&db, "first", &sql);
    db
}

/// Add the rows to `sum`, by their text.
fn add(sum: &mut BTreeMap<String, i64>, mut rows: ViewRows) -> Result<()> {
    while let Some(batch) = rows.next_batch()? {
        let mut values = Vec::new();
        batch.append_rows(&mut values)?;
        for (i, row) in values.iter().enumerate() {
            let row: Vec<_> = row.iter().map(format_value).collect();
            *sum.entry(row.join("|")).or_default() +=
                batch.weights.as_ref().map_or(1, |weights| weights.value(i));
        }
    }
    sum.retain(|_, weight| *weight != 0);
    Ok(())
}

fn lines(sum: &BTreeMap<String, i64>) -> Vec<&str> {
    assert!(sum.values().all(|weight| *weight == 1), "{sum:?}");
    sum.keys().map(String::as_str).collect()
}

const SECOND: Option<Duration> = Some(Duration::from_secs(20));

#[track_caller]
fn assert_changed<T>(result: Result<T>) {
    match result {
        Err(Error::RightsChanged(what)) => assert_eq!(what, "view 'm'"),
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("no error"),
    }
}

#[test]
fn two_apps_follow_one_view_until_one_loses_its_right() {
    for (i, mode) in MODES.into_iter().enumerate() {
        let db = store(&format!("reader_store_{i}"), mode);
        // The second app does not need a right to the view, and cannot name it in SQL.
        let named = session(&db, "second").execute("SELECT * FROM m");
        assert!(matches!(named, Err(Error::TableNotFound(_))), "{named:?}");
        let mut readers = ["first", "second"].map(|user| {
            let (reader, rows) = open(&db, user, "m").unwrap();
            let mut sum = Default::default();
            add(&mut sum, rows).unwrap();
            assert_eq!(lines(&sum), ["1|Paint|50", "2|Sweep|10"], "{user}");
            (reader, sum)
        });
        db.sql(
            "BEGIN; INSERT INTO items VALUES (4, 1, 'New', 5, 's'), (5, 2, 'Hidden', 6, 's');
             UPDATE items SET price = 51 WHERE id = 1; DELETE FROM items WHERE id = 2; COMMIT",
        );
        for (reader, sum) in &mut readers {
            let before = reader.position();
            let change = reader.next_batch_blocking(SECOND).unwrap().unwrap();
            assert!(change.commit_ts > before && change.commit_ts == reader.position());
            add(sum, change.rows).unwrap();
            assert_eq!(lines(sum), ["1|Paint|51", "4|New|5"]);
            assert!(reader.next_batch().unwrap().is_none());
        }

        // One change is read but not its rows, one is queued, and rows of a snapshot are left.
        let [(first, sum), (second, _)] = &mut readers;
        let (_, unread) = open(&db, "second", "m").unwrap();
        db.sql("INSERT INTO items VALUES (6, 1, 'Six', 6, 's')");
        let received = second.next_batch_blocking(SECOND).unwrap().unwrap();
        db.sql("INSERT INTO items VALUES (7, 1, 'Seven', 7, 's')");
        db.sql("REVOKE SELECT ON items FROM second");
        for mut rows in [unread, received.rows] {
            assert_changed(rows.next_batch());
            assert!(rows.next_batch().is_err());
        }
        for _ in 0..2 {
            assert_changed(second.next_batch());
            assert_changed(second.next_batch_blocking(SECOND));
        }
        assert!(matches!(
            open(&db, "second", "m"),
            Err(Error::TableNotFound(_))
        ));

        for _ in 0..2 {
            let change = first.next_batch_blocking(SECOND).unwrap().unwrap();
            add(sum, change.rows).unwrap();
        }
        assert_eq!(
            lines(sum),
            ["1|Paint|51", "4|New|5", "6|Six|6", "7|Seven|7"]
        );

        // With the right it can start again, but the old reader stays at its end.
        db.sql("GRANT SELECT (price, title, space, id) ON items TO second WHERE space = 1");
        assert_changed(second.next_batch());
        let (mut again, _) = open(&db, "second", "m").unwrap();
        // The right of the creator changes, which drops the view for everybody, also for the host.
        let host = SqlSession::new(Arc::clone(&db));
        let (mut of_host, mut unread) = host.open_view_cdc_reader_with_snapshot("m").unwrap();
        db.sql("REVOKE SELECT ON items FROM first");
        assert_changed(first.next_batch());
        assert_changed(again.next_batch());
        assert_changed(of_host.next_batch());
        assert_changed(unread.next_batch());
        assert!(db.get_view("m").is_none());
    }
}

#[test]
fn a_view_opens_only_for_a_user_who_reads_the_same() {
    let db = store("reader_same", "");
    let refused = |user: &str, view: &str, what: &str| match open(&db, user, view) {
        Err(Error::TableNotFound(name)) => assert_eq!(name, view, "{what}"),
        Err(other) => panic!("{what}: {other}"),
        Ok(_) => panic!("{what}: opened"),
    };
    for change in [
        "GRANT SELECT ON items TO second",
        "GRANT SELECT (id, space, title, price) ON items TO second",
        "GRANT SELECT (id, space, title, price) ON items TO second WHERE space = 2",
        "GRANT SELECT (id, space, title, price, secret) ON items TO second WHERE space = 1",
        "GRANT SELECT (id, space, title) ON items TO second WHERE space = 1",
        "REVOKE SELECT ON items FROM second",
    ] {
        db.sql(change);
        refused("second", "m", change);
        db.sql("GRANT SELECT (id, space, title, price) ON items TO second WHERE space = 1");
        open(&db, "second", "m").unwrap();
    }
    refused("other", "m", "reads more");
    refused("second", "missing", "missing");
    refused("second", "items", "a table");

    // Nobody but the host follows its views, whatever the rights are.
    db.sql("CREATE MATERIALIZED VIEW of_host AS SELECT id FROM items");
    refused("other", "of_host", "view of the host");
    db.sql("GRANT SELECT ON of_host TO other; GRANT SELECT ON m TO other");
    for view in ["of_host", "m"] {
        let error = open(&db, "other", view).err().unwrap();
        assert!(matches!(error, Error::AccessDenied { .. }), "{error}");
        assert_eq!(
            error.to_string(),
            format!("access denied: no view reader right to '{view}'")
        );
    }
    // The right to read a view with SQL does not stop a reader either.
    db.sql("GRANT SELECT (id) ON m TO second");
    open(&db, "second", "m").unwrap();
    let mut host = SqlSession::new(Arc::clone(&db));
    for view in ["of_host", "m"] {
        host.open_view_cdc_reader_with_snapshot(view).unwrap();
    }
    assert!(host.open_view_cdc_reader_with_snapshot("missing").is_err());
    host.set_user(Some("second")).unwrap();
    db.sql("DROP USER second");
    let dropped = host.open_view_cdc_reader_with_snapshot("m").err();
    assert!(
        matches!(dropped, Some(Error::UserNotFound(_))),
        "{dropped:?}"
    );
}

/// A relation that the user created counts like one that it reads without limits.
#[test]
fn an_owner_and_a_user_without_limits_read_the_same() {
    let mut db = store("reader_owner", "");
    db.sql("GRANT CREATE TABLE ON DATABASE TO first; GRANT CREATE VIEW ON DATABASE TO second");
    run(
        &db,
        "first",
        "CREATE TABLE own (id BIGINT PRIMARY KEY, n BIGINT)",
    );
    run(&db, "first", "INSERT INTO own VALUES (1, 10)");
    run(
        &db,
        "first",
        "CREATE MATERIALIZED VIEW of_own AS SELECT id, n FROM own",
    );
    run(
        &db,
        "first",
        "CREATE MATERIALIZED VIEW above AS SELECT id FROM m",
    );
    let opens = |db: &TestDb, view: &str| open(db, "second", view).is_ok();
    assert!(!opens(&db, "of_own") && !opens(&db, "above"));
    db.sql("GRANT SELECT ON own TO second; GRANT SELECT ON m TO second");
    assert!(opens(&db, "of_own") && opens(&db, "above"));
    // The other way around.
    run(
        &db,
        "second",
        "CREATE MATERIALIZED VIEW back AS SELECT id FROM own",
    );
    open(&db, "first", "back").unwrap();
    db.reopen();
    for view in ["of_own", "above", "m"] {
        assert!(opens(&db, view), "{view} after a restart");
    }
    open(&db, "first", "back").unwrap();
    db.sql("GRANT SELECT ON own TO second WHERE id > 0");
    assert!(!opens(&db, "of_own") && opens(&db, "above"));
    assert!(db.get_view("back").is_none() && db.get_view("of_own").is_some());
}

#[test]
fn a_waiting_reader_ends_with_its_right_and_no_other() {
    let db = store("reader_waiting", "");
    let (mut first, _) = open(&db, "first", "m").unwrap();
    let (mut second, _) = open(&db, "second", "m").unwrap();
    // Changes that do not matter to the reader.
    db.sql(
        "CREATE USER third; GRANT SELECT ON items TO third; DROP USER third;
         GRANT INSERT ON items TO second; GRANT SELECT ON items TO other WHERE id = 1;
         GRANT SELECT (id, space, title, price) ON items TO second WHERE space = 1",
    );
    assert!(second.next_batch().unwrap().is_none());
    for change in ["REVOKE SELECT ON items FROM second", "DROP USER second"] {
        std::thread::scope(|scope| {
            let (tx, rx) = channel();
            let second = &mut second;
            let waiting = scope.spawn(move || {
                tx.send(()).unwrap();
                second.next_batch_blocking(Some(Duration::from_secs(60)))
            });
            rx.recv().unwrap();
            std::thread::sleep(Duration::from_millis(50));
            let start = std::time::Instant::now();
            db.sql(change);
            assert_changed(waiting.join().unwrap());
            assert!(start.elapsed() < Duration::from_secs(30));
        });
        if change.starts_with("REVOKE") {
            db.sql("GRANT SELECT (id, space, title, price) ON items TO second WHERE space = 1");
            second = open(&db, "second", "m").unwrap().0;
        }
    }
    assert!(first.next_batch().unwrap().is_none());
    // The end of a view is not an error, as for the host.
    run(&db, "first", "DROP MATERIALIZED VIEW m");
    assert!(first.next_batch_blocking(SECOND).unwrap().is_none());
}

/// Take the right away between every two calls of a client.
#[test]
fn nothing_arrives_after_a_right_was_revoked_between_two_calls() {
    for (i, mode) in MODES.into_iter().enumerate() {
        for change in ["REVOKE SELECT ON items FROM second", "DROP USER second"] {
            let mut ended = 0;
            for at in 0.. {
                let db = store(&format!("reader_point_{i}_{at}"), mode);
                let (calls, changed) = (Cell::new(0), Cell::new(false));
                // Whether the right was gone before the call.
                let point = || {
                    if calls.replace(calls.get() + 1) == at {
                        db.sql(change);
                        changed.set(true);
                    }
                    changed.get()
                };
                let result = (|| -> Result<()> {
                    let gone = point();
                    let mut session = SqlSession::new(Arc::clone(&db));
                    let user = session.set_user(Some("second"));
                    assert!(user.is_ok() || gone);
                    user?;
                    let gone = point();
                    let opened = session.open_view_cdc_reader_with_snapshot("m");
                    assert!(opened.is_err() == gone);
                    let (mut reader, rows) = opened?;
                    let read = |mut rows: ViewRows| loop {
                        let gone = point();
                        let batch = rows.next_batch();
                        assert!(!gone || !matches!(batch, Ok(Some(_))), "{at}");
                        if batch?.is_none() {
                            return Ok::<_, Error>(());
                        }
                    };
                    read(rows)?;
                    for id in 10..13 {
                        db.sql(&format!(
                            "INSERT INTO items VALUES ({id}, 1, 'n', 1, 's'), ({id}0, 2, 'n', 1, 's')"
                        ));
                    }
                    for blocking in [true, false, true] {
                        db.wait_for_view_commit_ts("m", db.latest_commit_ts(), SECOND)?;
                        let gone = point();
                        let change = match blocking {
                            true => reader.next_batch_blocking(SECOND),
                            false => reader.next_batch(),
                        };
                        assert_eq!(change.is_err(), gone, "{at}");
                        read(change?.expect("a change").rows)?;
                    }
                    Ok(())
                })();
                if !changed.get() {
                    result.unwrap();
                    break;
                }
                // The last read of rows has none left to protect.
                if let Err(error) = result {
                    ended += 1;
                    assert!(
                        matches!(
                            error,
                            Error::RightsChanged(_)
                                | Error::TableNotFound(_)
                                | Error::UserNotFound(_)
                        ),
                        "{at}: {error}"
                    );
                }
            }
            assert!(ended >= 9, "{ended}");
        }
    }
}

/// The buffers of a batch may leave the process as they are.
#[test]
fn rows_have_no_bytes_of_other_rows() {
    const HIDDEN: &str = "the text of a hidden row";
    let db = TestDb::new("reader_buffers");
    db.sql(&format!(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, name VARCHAR);
         CREATE USER first; CREATE USER second; GRANT CREATE VIEW ON DATABASE TO first;
         GRANT SELECT ON t TO first WHERE space = 0; GRANT SELECT ON t TO second WHERE space = 0;
         INSERT INTO t SELECT i, CASE WHEN i % 4 = 0 THEN 1 ELSE 0 END,
            CASE WHEN i % 4 = 0 THEN '{HIDDEN}' ELSE 'the text of row number ' || CAST(i AS VARCHAR)
            END FROM generate_series(1, 4000) AS x(i)"
    ));
    for (name, mode) in ["a", "b", "c"].into_iter().zip(MODES) {
        let sql = format!("CREATE MATERIALIZED VIEW {name}{mode} AS SELECT id, name FROM t");
        run(&db, "first", &sql);
        let (mut reader, rows) = open(&db, "second", name).unwrap();
        db.sql("UPDATE t SET id = id + 100000");
        let change = reader.next_batch_blocking(SECOND).unwrap().unwrap();
        db.sql("UPDATE t SET id = id - 100000");
        let mut count = 0;
        for mut rows in [rows, change.rows] {
            while let Some(batch) = rows.next_batch().unwrap() {
                assert!(!buffers_contain(&batch, HIDDEN.as_bytes()), "{name}");
                count += batch.num_rows();
            }
        }
        assert_eq!(count, 3000 + 6000, "{name}");
    }
}

#[test]
fn a_reader_learns_that_its_view_was_evicted_but_not_why_one_below_was() {
    let db = store("reader_evicted", " IN MEMORY");
    let view = |name: &str, from: &str| {
        let sql = format!(
            "CREATE MATERIALIZED VIEW {name} IN MEMORY AS SELECT id, 100 / (price - 1) AS p FROM {from}"
        );
        run(&db, "first", &sql);
    };
    view("quotient", "items");
    run(
        &db,
        "first",
        "CREATE MATERIALIZED VIEW above IN MEMORY AS SELECT id FROM quotient",
    );
    db.sql("GRANT SELECT ON quotient TO second");
    let mut own = open(&db, "second", "quotient").unwrap().0;
    let mut above = open(&db, "second", "above").unwrap().0;
    let mut kept = open(&db, "second", "m").unwrap().0;
    db.sql("INSERT INTO items VALUES (8, 1, 'One', 1, 's')");
    for (reader, name) in [(&mut own, "quotient"), (&mut above, "above")] {
        let Err(Error::ViewEvicted {
            view,
            at_commit_ts,
            cause,
            reason: EvictionReason::Failed(reason),
        }) = reader.next_batch()
        else {
            panic!("{name}")
        };
        assert_eq!(
            (view.as_str(), cause.as_str(), at_commit_ts),
            (name, name, 0)
        );
        assert_eq!(
            reason.contains("division by zero"),
            name == "quotient",
            "{reason}"
        );
        let again = open(&db, "second", name).err();
        assert!(
            matches!(again, Some(Error::ViewEvicted { .. })),
            "{again:?}"
        );
    }
    assert!(kept.next_batch().unwrap().is_some());
}

/// A reader that falls behind has to start again. It is told so without numbers about others.
#[test]
fn a_reader_that_is_too_slow_learns_it() {
    let db = store("reader_slow", "");
    let (mut reader, _) = open(&db, "second", "m").unwrap();
    let mut txn_rows = 100;
    let error = loop {
        for _ in 0..500 {
            txn_rows += 1;
            db.sql(&format!(
                "INSERT INTO items VALUES ({txn_rows}, 1, 'n', 1, 's')"
            ));
        }
        match reader.next_batch() {
            Ok(_) if txn_rows < 20_000 => {}
            Ok(_) => panic!("never too slow"),
            Err(error) => break error,
        }
    };
    assert!(
        matches!(
            error,
            Error::CdcSlotExpired {
                requested_ts: 0,
                min_available_ts: 0,
                ..
            }
        ),
        "{error:?}"
    );
    open(&db, "second", "m").unwrap();
}

/// The host uses the same reader, for example to serve all of its clients in one way.
#[test]
fn a_session_without_a_user_reads_every_view() {
    let db = store("reader_host", "");
    db.sql("CREATE MATERIALIZED VIEW totals AS SELECT space, SUM(price) AS p FROM items GROUP BY space");
    let session = SqlSession::new(Arc::clone(&db));
    let (mut reader, rows) = session
        .open_view_cdc_reader_with_snapshot("totals")
        .unwrap();
    // It does not need the session anymore.
    drop(session);
    let schema = Arc::clone(rows.schema());
    let mut sum = Default::default();
    add(&mut sum, rows).unwrap();
    db.sql("DELETE FROM items WHERE id = 3; REVOKE SELECT ON items FROM second");
    let change = reader.next_batch_blocking(SECOND).unwrap().unwrap();
    assert_eq!(change.rows.schema(), &schema);
    add(&mut sum, change.rows).unwrap();
    assert_eq!(lines(&sum), ["1|60"]);
}
