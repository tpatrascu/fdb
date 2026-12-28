//! Finding out that a stream has ended without reading one batch too many.

mod support;

use std::sync::Arc;

use fdb::sql::types::append_record_batch_rows;
use fdb::{CancelToken, DbConfig, Error, SqlBatchStream, SqlResult, SqlSession, Value};
use support::{Rng, TestDb, config};

const BATCH: usize = 16;

/// `t` has the ids 1 to `rows`, with `n` equal to `id`. Only `id` has an index.
fn table(name: &str, rows: usize) -> TestDb {
    let mut config = DbConfig {
        page_size: 8192,
        ..config()
    };
    config.exec.worker_threads = 1;
    config.exec.target_batch_size = BATCH;
    let db = TestDb::with_config(name, config);
    db.sql("CREATE TABLE t (id INT PRIMARY KEY, n INT, s VARCHAR)");
    if rows > 0 {
        db.sql(&format!(
            "INSERT INTO t SELECT n, n, 'row ' || n FROM generate_series(1, {rows}) AS g(n)"
        ));
    }
    db
}

fn session(db: &TestDb) -> SqlSession {
    SqlSession::new(Arc::clone(db))
}

fn query(session: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
    match session.execute(sql).unwrap() {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

/// The ids of the batches, and whether the stream said with each of them that it was the last one.
fn batches(stream: &mut SqlBatchStream<'_>) -> Vec<(Vec<i32>, bool)> {
    let mut out = Vec::new();
    while let Some(next) = stream.next_batch_with_eof() {
        let (batch, last) = next.unwrap();
        let mut rows = Vec::new();
        append_record_batch_rows(&batch.batch, &mut rows).unwrap();
        out.push((rows.iter().map(|row| id(row)).collect(), last));
    }
    out
}

fn id(row: &[Value]) -> i32 {
    match row[0] {
        Value::Int32(id) => id,
        ref other => panic!("{other:?}"),
    }
}

fn uses_index(db: &TestDb, sql: &str) {
    let plan = format!("{:?}", query(&mut session(db), &format!("EXPLAIN {sql}")));
    assert!(plan.contains("IndexScan"), "{sql}: {plan}");
}

/// Whether nobody reads an older state of the database than the current one.
fn is_unpinned(db: &TestDb) -> bool {
    db.sql("INSERT INTO t VALUES (-1, -1, NULL)");
    db.sql("DELETE FROM t WHERE id = -1");
    let t = db.table_id("t").unwrap();
    db.vacuum(t).unwrap().slots_reclaimed > 0
}

#[test]
fn an_index_scan_says_which_batch_is_the_last() {
    let db = table("last_batch", 5000);
    for (filter, rows) in [
        ("id <= 16", 16),
        ("id <= 32", 32),
        ("id <= 40", 40),
        ("id > 40 AND id <= 72", 32),
        // The end of the index.
        ("id > 4984", 16),
        ("id > 4968", 32),
        // Of 32 entries, 16 are left.
        ("id <= 32 AND n % 2 = 0", 16),
        ("id <= 40 LIMIT 32", 32),
    ] {
        let sql = format!("SELECT id FROM t WHERE {filter}");
        uses_index(&db, &sql);
        let session = session(&db);
        let mut stream = session.execute_stream(&sql).unwrap();
        let seen = batches(&mut stream);
        assert_eq!(seen.iter().map(|(ids, _)| ids.len()).sum::<usize>(), rows);
        let last: Vec<_> = seen.iter().map(|(_, last)| *last).collect();
        let mut expected = vec![false; seen.len()];
        *expected.last_mut().unwrap() = true;
        assert_eq!(last, expected, "{sql}");
        assert!(is_unpinned(&db), "{sql}");
    }
}

#[test]
fn an_index_scan_gets_past_deleted_rows() {
    let db = table("last_deleted", 5000);
    let sql = "SELECT id FROM t WHERE id <= 4000";
    uses_index(&db, "SELECT id FROM t WHERE id <= 40");
    let read = |sql: &str| {
        let session = session(&db);
        let mut stream = session.execute_stream(sql).unwrap();
        batches(&mut stream)
    };
    // The entries of deleted rows are still there. That there is an end can come later then.
    db.sql("DELETE FROM t WHERE id > 16");
    let ids = |seen: Vec<(Vec<i32>, bool)>| -> Vec<i32> {
        seen.into_iter().flat_map(|(ids, _)| ids).collect()
    };
    let expected: Vec<_> = (1..=16).collect();
    assert_eq!(ids(read(sql)), expected);
    assert_eq!(ids(read("SELECT id FROM t WHERE id <= 40")), expected);
    // Now they are gone.
    let t = db.table_id("t").unwrap();
    db.vacuum(t).unwrap();
    assert_eq!(
        read("SELECT id FROM t WHERE id <= 40"),
        [(expected.clone(), true)]
    );
    // Over many leaves, which can be empty.
    assert_eq!(ids(read(sql)), expected);
}

#[test]
fn an_index_scan_that_is_split_meanwhile_returns_its_snapshot() {
    let db = table("last_split", 0);
    db.sql("INSERT INTO t SELECT n * 100, n, 'x' FROM generate_series(1, 5000) AS g(n)");
    let sql = "SELECT id FROM t WHERE id <= 6400";
    uses_index(&db, sql);
    let reader = session(&db);
    let mut stream = reader.execute_stream(sql).unwrap();
    let mut seen = Vec::new();
    let mut next = 1;
    while let Some(batch) = stream.next_batch_with_eof() {
        let mut rows = Vec::new();
        append_record_batch_rows(&batch.unwrap().0.batch, &mut rows).unwrap();
        seen.extend(rows.iter().map(|row| id(row)));
        // New entries everywhere, also behind the last row of the reader.
        let values: Vec<_> = (0..200)
            .map(|i| format!("({}, 0, 'new')", i * 100 + next))
            .collect();
        db.sql(&format!("INSERT INTO t VALUES {}", values.join(", ")));
        next += 1;
    }
    let expected: Vec<_> = (1..=64).map(|n| n * 100).collect();
    assert_eq!(seen, expected);
}

#[test]
fn looking_ahead_finds_the_end() {
    let db = table("ahead", 1000);
    db.sql("CREATE TABLE lists (id INT PRIMARY KEY, name VARCHAR)");
    db.sql("INSERT INTO lists VALUES (1, 'a'), (2, 'b')");
    db.sql("CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t WHERE n <= 32");
    for sql in [
        "SELECT id FROM t WHERE n <= 16",
        "SELECT id FROM t WHERE n <= 32 AND s <> ''",
        "SELECT id FROM t WHERE id <= 16",
        "SELECT id FROM t WHERE id = 5",
        "SELECT id FROM t WHERE n < 0",
        "SELECT id FROM t",
        "SELECT id FROM t LIMIT 16",
        "SELECT id FROM t ORDER BY n DESC",
        "SELECT t.id FROM t JOIN lists l ON l.id = t.n",
        "SELECT t.id FROM t LEFT JOIN lists l ON l.id = t.n WHERE t.n <= 48",
        "SELECT id FROM t WHERE n <= 16 UNION ALL SELECT id FROM lists",
        "SELECT CAST(COUNT(*) AS INT) FROM t",
        "SELECT id FROM v",
        "VALUES (1), (2)",
    ] {
        let expected = query(&mut session(&db), sql);
        let session = session(&db);
        let mut stream = session.execute_stream(sql).unwrap();
        let mut rows = Vec::new();
        while stream.look_ahead().unwrap() {
            // Again without another effect.
            assert!(stream.look_ahead().unwrap());
            assert!(!stream.is_exhausted());
            let batch = stream.next_batch().unwrap().unwrap();
            assert!(batch.num_rows() > 0);
            append_record_batch_rows(&batch.batch, &mut rows).unwrap();
        }
        assert!(stream.is_exhausted());
        // The stream still exists, but it no longer holds back a vacuum.
        assert!(is_unpinned(&db), "{sql}");
        assert!(!stream.look_ahead().unwrap());
        assert!(stream.next_batch().is_none());
        assert_eq!(rows.len(), expected.len(), "{sql}");
        for row in &expected {
            assert!(rows.contains(row), "{sql}: {row:?}");
        }
    }
}

#[test]
fn a_last_batch_that_is_kept_needs_no_snapshot() {
    let db = table("kept_unpinned", 1000);
    let session = session(&db);
    let mut stream = (session.execute_stream("SELECT id FROM t WHERE id <= 16")).unwrap();
    assert!(stream.look_ahead().unwrap());
    assert!(is_unpinned(&db));
    let (batch, last) = stream.next_batch_with_eof().unwrap().unwrap();
    assert_eq!((batch.num_rows(), last), (BATCH, true));
    assert!(stream.next_batch_with_eof().is_none());
}

#[test]
fn every_way_to_read_a_stream_returns_the_same_rows() {
    let db = table("ahead_random", 300);
    db.sql("DELETE FROM t WHERE id % 7 = 0");
    let mut rng = Rng(7);
    for round in 0..300 {
        let to = rng.below(330);
        let column = rng.pick(&["id", "n"]);
        let sql = format!("SELECT id FROM t WHERE {column} <= {to}");
        let mut expected: Vec<_> = (1..=to.min(300) as i32).filter(|id| id % 7 != 0).collect();
        let session = session(&db);
        let mut stream = session.execute_stream(&sql).unwrap();
        let mut rows = Vec::new();
        let mut ahead = None;
        loop {
            let batch = match rng.below(3) {
                0 => {
                    let more = stream.look_ahead().unwrap();
                    assert!(ahead.is_none_or(|ahead| ahead == more));
                    ahead = Some(more);
                    continue;
                }
                1 => stream.next_batch().map(Result::unwrap),
                _ => stream.next_batch_with_eof().map(|next| {
                    let (batch, last) = next.unwrap();
                    assert_eq!(last, stream.is_exhausted());
                    batch
                }),
            };
            assert!(ahead.is_none_or(|ahead| ahead == batch.is_some()));
            ahead = None;
            let Some(batch) = batch else { break };
            append_record_batch_rows(&batch.batch, &mut rows).unwrap();
        }
        let mut rows: Vec<_> = rows.iter().map(|row| id(row)).collect();
        rows.sort_unstable();
        expected.sort_unstable();
        assert_eq!(rows, expected, "round {round}: {sql}");
    }
}

#[test]
fn a_kept_batch_is_not_returned_after_its_user_lost_the_right() {
    let db = table("ahead_rights", 100);
    // One batch that the stream knows to be the last, and one of several.
    for sql in ["SELECT id FROM t WHERE id <= 16", "SELECT id FROM t"] {
        db.sql("CREATE USER alice");
        db.sql("GRANT SELECT ON t TO alice");
        let mut alice = session(&db);
        alice.set_user(Some("alice")).unwrap();
        let mut stream = alice.execute_stream(sql).unwrap();
        assert!(stream.look_ahead().unwrap());
        db.sql("REVOKE SELECT ON t FROM alice");
        assert!(matches!(
            stream.next_batch(),
            Some(Err(Error::RightsChanged(_)))
        ));
        assert!(stream.is_exhausted());
        assert!(stream.next_batch().is_none());
        assert!(!stream.look_ahead().unwrap());
        drop(stream);
        drop(alice);
        db.sql("DROP USER alice");
        assert!(is_unpinned(&db));
    }
}

#[test]
fn cancelling_drops_a_kept_batch() {
    let db = table("ahead_cancel", 100);
    for sql in ["SELECT id FROM t WHERE id <= 16", "SELECT id FROM t"] {
        // The token of the stream ends it quietly.
        let mut one = session(&db);
        let mut stream = one.execute_stream(sql).unwrap();
        assert!(stream.look_ahead().unwrap());
        stream.cancel();
        assert!(stream.next_batch().is_none());
        assert!(!stream.look_ahead().unwrap());
        drop(stream);
        let mut stream = one.execute_stream(sql).unwrap();
        stream.cancel();
        assert!(!stream.look_ahead().unwrap());
        assert!(is_unpinned(&db));
        drop(stream);

        // That of the session is an error, which comes once.
        let token = CancelToken::new();
        one.set_cancel_token(Some(token.clone()));
        let mut stream = one.execute_stream(sql).unwrap();
        assert!(stream.look_ahead().unwrap());
        token.cancel();
        assert!(matches!(stream.next_batch(), Some(Err(Error::Cancelled))));
        assert!(stream.next_batch().is_none());
        drop(stream);
        let token = CancelToken::new();
        one.set_cancel_token(Some(token.clone()));
        let mut stream = one.execute_stream(sql).unwrap();
        token.cancel();
        assert!(matches!(stream.look_ahead(), Err(Error::Cancelled)));
        assert!(!stream.look_ahead().unwrap());
        assert!(is_unpinned(&db));
    }
}

#[test]
fn an_error_ends_a_stream_that_looks_ahead() {
    let db = table("ahead_error", 100);
    let session = session(&db);
    let mut stream = (session.execute_stream("SELECT 10 / (n - 40) FROM t")).unwrap();
    let mut batches = 0;
    let error = loop {
        match stream.look_ahead() {
            Ok(more) => assert!(more),
            Err(error) => break error,
        }
        stream.next_batch().unwrap().unwrap();
        batches += 1;
    };
    assert!(batches > 0);
    assert!(error.to_string().contains("division"), "{error}");
    assert!(!stream.look_ahead().unwrap());
    assert!(stream.next_batch().is_none());
    assert!(is_unpinned(&db));
}

#[test]
fn a_kept_batch_outlives_its_table_but_the_rest_does_not() {
    let db = table("ahead_changed", 100);
    let session = session(&db);
    let mut stream = session.execute_stream("SELECT id FROM t").unwrap();
    assert!(stream.look_ahead().unwrap());
    db.sql("ALTER TABLE t ADD COLUMN more INT");
    // It was computed before the change.
    assert_eq!(stream.next_batch().unwrap().unwrap().num_rows(), BATCH);
    assert!(stream.look_ahead().is_err());
    assert!(stream.next_batch().is_none());
}
