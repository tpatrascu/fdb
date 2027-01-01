//! `ORDER BY ... LIMIT` views under random changes. A model sorts all rows after every commit.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use fdb::sql::types::append_record_batch_rows;
use fdb::{
    CdcEntry, CdcReader, Database, DbConfig, RowId, SpineSnapshot, SqlResult, SqlSession, Value,
};

/// `(n, s)`, a row of table `t`. Few different values, so rows and sort values repeat.
type Row = (i64, String);
type Bag = BTreeMap<Row, i64>;

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

struct Limit {
    /// What follows `SELECT n, s FROM t`.
    sql: &'static str,
    keep: fn(&Row) -> bool,
    order: fn(&Row, &Row) -> std::cmp::Ordering,
    offset: usize,
    limit: usize,
}

/// Rows with equal sort values are ordered by all their columns.
const VIEWS: [Limit; 6] = [
    Limit {
        sql: "ORDER BY n, s LIMIT 5",
        keep: |_| true,
        order: |a, b| a.cmp(b),
        offset: 0,
        limit: 5,
    },
    Limit {
        sql: "ORDER BY n DESC LIMIT 7 OFFSET 3",
        keep: |_| true,
        order: |a, b| b.0.cmp(&a.0).then_with(|| a.cmp(b)),
        offset: 3,
        limit: 7,
    },
    Limit {
        sql: "ORDER BY s DESC, n LIMIT 1",
        keep: |_| true,
        order: |a, b| b.1.cmp(&a.1).then_with(|| a.cmp(b)),
        offset: 0,
        limit: 1,
    },
    Limit {
        sql: "ORDER BY n LIMIT 40 OFFSET 20",
        keep: |_| true,
        order: |a, b| a.cmp(b),
        offset: 20,
        limit: 40,
    },
    // Often has fewer rows than the limit.
    Limit {
        sql: "WHERE n < 3 ORDER BY s, n LIMIT 20",
        keep: |row| row.0 < 3,
        order: |a, b| a.1.cmp(&b.1).then_with(|| a.cmp(b)),
        offset: 0,
        limit: 20,
    },
    Limit {
        sql: "LIMIT 10 OFFSET 1",
        keep: |_| true,
        order: |a, b| a.cmp(b),
        offset: 1,
        limit: 10,
    },
];

fn expected(view: &Limit, rows: &[(RowId, Row)]) -> Bag {
    let mut rows: Vec<&Row> = rows
        .iter()
        .map(|r| &r.1)
        .filter(|r| (view.keep)(r))
        .collect();
    rows.sort_unstable_by(|a, b| (view.order)(a, b));
    let mut bag = Bag::new();
    for row in rows.into_iter().skip(view.offset).take(view.limit) {
        *bag.entry(row.clone()).or_default() += 1;
    }
    bag
}

fn add(bag: &mut Bag, row: &[Value], weight: i64) {
    let [Value::Int64(n), Value::VarChar(s)] = row else {
        panic!("{row:?}")
    };
    let key = (*n, s.to_string());
    let count = bag.entry(key.clone()).or_default();
    *count += weight;
    if *count == 0 {
        bag.remove(&key);
    }
}

fn apply(snapshot: &SpineSnapshot, bag: &mut Bag) {
    let cancel = AtomicBool::new(false);
    let mut scan = snapshot.scan_all(&cancel).unwrap();
    while let Some(batch) = scan.next_payload_batch().unwrap() {
        let mut rows = Vec::new();
        append_record_batch_rows(&batch.batch, &mut rows).unwrap();
        for (i, row) in rows.iter().enumerate() {
            add(bag, row, batch.weights_slice().map_or(1, |w| w[i]));
        }
    }
}

struct Tail {
    name: String,
    view: usize,
    reader: CdcReader,
    /// The first contents and all changes since.
    state: Bag,
}

fn open(dir: &TestDir) -> Arc<Database> {
    let mut config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.exec.in_memory_view_default_limit_bytes = 8 << 20;
    // A checkpoint of the views at every occasion, so that most reopen from one.
    config.exec.view_checkpoint_delta_bytes = 0;
    Arc::new(Database::open(&dir.0, config).unwrap())
}

/// Create the in-memory views, and the durable ones as well for a new database.
fn tails(db: &Arc<Database>, new: bool) -> Vec<Tail> {
    let mut session = SqlSession::new(Arc::clone(db));
    let mut tails = Vec::new();
    for (view, limit) in VIEWS.iter().enumerate() {
        for (name, storage) in [(format!("m{view}"), "IN MEMORY"), (format!("d{view}"), "")] {
            if new || !storage.is_empty() {
                session
                    .execute(&format!(
                        "CREATE MATERIALIZED VIEW {name} REFRESH SYNC {storage} AS
                         SELECT n, s FROM t {}",
                        limit.sql
                    ))
                    .unwrap();
            }
            let (reader, snapshot) = db.open_view_cdc_reader_with_snapshot(&name).unwrap();
            let mut state = Bag::new();
            apply(&snapshot, &mut state);
            tails.push(Tail {
                name,
                view,
                reader,
                state,
            });
        }
    }
    tails
}

fn check(db: &Arc<Database>, tails: &mut [Tail], rows: &[(RowId, Row)], context: &str) {
    for (view, limit) in VIEWS.iter().enumerate() {
        let expected = expected(limit, rows);
        for tail in tails.iter_mut().filter(|tail| tail.view == view) {
            let mut contents = Bag::new();
            let output = db.get_view(&tail.name).unwrap().snapshot_output().unwrap();
            apply(&output, &mut contents);
            assert_eq!(contents, expected, "{} {context}", tail.name);
            while let Some(batch) = tail.reader.next_batch().unwrap() {
                for entry in batch.entries {
                    let CdcEntry::ViewZSetDelta { delta, .. } = entry else {
                        panic!("not a change of a view")
                    };
                    apply(&delta, &mut tail.state);
                }
            }
            assert_eq!(tail.state, expected, "changes of {} {context}", tail.name);
        }
    }
}

/// `FDB_LIMIT_CHANGES` and `FDB_LIMIT_SEED` select the number of changes and the seed.
#[test]
fn limit_views_equal_their_queries_after_every_commit() {
    let number = |name: &str, default: u64| -> u64 {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let changes = number("FDB_LIMIT_CHANGES", 1_500);
    let seed = number("FDB_LIMIT_SEED", 0xF3);
    println!("seed {seed}, {changes} changes");
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);

    let dir =
        TestDir(std::env::temp_dir().join(format!("fdb_limit_{}_{seed}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    Database::set_test_topk_spare_for_opens(seed as usize % 4);
    let mut db = open(&dir);
    SqlSession::new(Arc::clone(&db))
        .execute("CREATE TABLE t (n BIGINT NOT NULL, s VARCHAR NOT NULL)")
        .unwrap();
    let table = db.table_id("t").unwrap();
    let mut views = tails(&db, true);
    let mut rows: Vec<(RowId, Row)> = Vec::new();
    let mut size = 50;
    let mut done = 0;
    let mut reopened = 0;
    while done < changes {
        let context = format!("after {done} changes, seed {seed}");
        if done * 5 / changes > reopened {
            reopened += 1;
            if reopened % 2 == 0 {
                db.checkpoint().unwrap();
            }
            drop(views);
            assert!(Arc::into_inner(db).is_some(), "still shared");
            Database::set_test_topk_spare_for_opens((seed as usize + reopened as usize) % 4);
            db = open(&dir);
            views = tails(&db, false);
            check(&db, &mut views, &rows, &format!("reopened {context}"));
        }
        // Sizes at which windows are empty, partly filled and full.
        if rng.below(100) == 0 {
            size = [0, 8, 50, 300][rng.below(4) as usize];
        }
        let mut txn = db.begin_txn();
        for _ in 0..1 + rng.below(3) {
            let row = (rng.below(12) as i64, ["a", "b", "c"][rng.below(3) as usize]);
            let values = [Value::Int64(row.0), Value::VarChar(row.1.into())];
            let row = (row.0, row.1.to_string());
            let old = (!rows.is_empty()).then(|| rng.below(rows.len() as u64) as usize);
            match (old, rng.below(10)) {
                (Some(i), 0..=3) => {
                    let [n, s] = values;
                    txn.update(table, rows[i].0, &[(0, n), (1, s)]).unwrap();
                    rows[i].1 = row;
                }
                (Some(i), kind) if (kind < 9) == (rows.len() > size) => {
                    txn.delete(table, rows[i].0).unwrap();
                    rows.swap_remove(i);
                }
                _ => rows.push((txn.insert(table, values.to_vec()).unwrap(), row)),
            }
            done += 1;
        }
        txn.commit().unwrap();
        check(&db, &mut views, &rows, &context);
        if rng.below(200) == 0 {
            compare_with_queries(&db, &context);
        }
    }
    compare_with_queries(&db, "at the end");
    assert_eq!(reopened, 4);
}

/// The model could be wrong in the same way as the views.
fn compare_with_queries(db: &Arc<Database>, context: &str) {
    let mut session = SqlSession::new(Arc::clone(db));
    let mut read = |sql: &str| {
        let SqlResult::Query { rows, .. } = session.execute(sql).unwrap() else {
            panic!("no rows")
        };
        let mut bag = Bag::new();
        rows.iter().for_each(|row| add(&mut bag, row, 1));
        bag
    };
    // Only these name all columns, so their queries have a single answer.
    for view in [0, 2, 4] {
        let query = read(&format!("SELECT n, s FROM t {}", VIEWS[view].sql));
        assert_eq!(read(&format!("SELECT * FROM m{view}")), query, "{context}");
        assert_eq!(read(&format!("SELECT * FROM d{view}")), query, "{context}");
    }
}

#[test]
fn nullable_float_keys_and_mixed_directions_survive_refills() {
    let dir = TestDir(std::env::temp_dir().join(format!("fdb_top_float_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    Database::set_test_topk_spare_for_opens(1);
    let mut db = open(&dir);
    let mut session = SqlSession::new(db.clone());
    session
        .execute("CREATE TABLE t(id BIGINT NOT NULL,n DOUBLE)")
        .unwrap();
    let t = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    let ids = (0..60)
        .map(|id| {
            let n = match id % 5 {
                0 => Value::Null,
                1 => Value::Float64(f64::NAN),
                2 => Value::Float64(-0.0),
                3 => Value::Float64(0.0),
                _ => Value::Float64(-2.0),
            };
            txn.insert(t, vec![Value::Int64(id), n]).unwrap()
        })
        .collect::<Vec<_>>();
    txn.commit().unwrap();
    let q = "SELECT id,n FROM t ORDER BY n DESC NULLS FIRST,id ASC LIMIT 5 OFFSET 2";
    let in_memory = format!("CREATE MATERIALIZED VIEW m REFRESH SYNC IN MEMORY AS {q}");
    session.execute(&in_memory).unwrap();
    session
        .execute(&format!("CREATE MATERIALIZED VIEW d REFRESH SYNC AS {q}"))
        .unwrap();
    for (deleted, id) in ids.into_iter().enumerate() {
        // Once from a checkpoint, and once from older ones and the log.
        if deleted % 20 == 10 {
            if deleted == 10 {
                db.checkpoint().unwrap();
            }
            drop(session);
            assert!(Arc::into_inner(db).is_some(), "still shared");
            db = open(&dir);
            session = SqlSession::new(db.clone());
            session.execute(&in_memory).unwrap();
        }
        let mut read = |sql: &str| {
            let SqlResult::Query { rows, .. } = session.execute(sql).unwrap() else {
                panic!()
            };
            let mut ids = rows
                .iter()
                .map(|r| match r[0] {
                    Value::Int64(id) => id,
                    _ => panic!(),
                })
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        };
        let expected = read(q);
        assert_eq!(read("SELECT * FROM m"), expected);
        assert_eq!(read("SELECT * FROM d"), expected);
        let mut txn = db.begin_txn();
        txn.delete(t, id).unwrap();
        txn.commit().unwrap();
    }
}

/// A stored view that keeps few rows, next to the query it has to equal.
struct Stored {
    db: Arc<Database>,
    session: SqlSession,
    query: &'static str,
    _dir: TestDir,
}

impl Stored {
    fn new(name: &str, memory: usize, rows: &str, query: &'static str) -> Self {
        let dir =
            TestDir(std::env::temp_dir().join(format!("fdb_limit_{name}_{}", std::process::id())));
        let _ = std::fs::remove_dir_all(&dir.0);
        let mut config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        config.exec.memory_limit_bytes = memory;
        let db = Arc::new(Database::open(&dir.0, config).unwrap());
        let mut session = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE tasks (id BIGINT NOT NULL, votes BIGINT NOT NULL, title VARCHAR NOT NULL)",
            &format!("INSERT INTO tasks {rows}"),
            &format!("CREATE MATERIALIZED VIEW top REFRESH SYNC AS {query}"),
        ] {
            session.execute(sql).unwrap();
        }
        Self {
            db,
            session,
            query,
            _dir: dir,
        }
    }

    fn rows(&mut self, sql: &str) -> Vec<String> {
        let SqlResult::Query { rows, .. } = self.session.execute(sql).unwrap() else {
            panic!("no rows")
        };
        let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort_unstable();
        rows
    }

    fn check(&mut self, context: &str) {
        let expected = self.rows(self.query);
        assert!(!expected.is_empty(), "{context}");
        assert_eq!(self.rows("SELECT * FROM top"), expected, "{context}");
    }
}

/// The view needs 20 rows, however many the commit takes away.
#[test]
fn large_changes_need_no_memory_for_each_row_in_a_limit_view() {
    for (name, change) in [
        ("delete", "DELETE FROM tasks WHERE id < 39000"),
        ("update", "UPDATE tasks SET votes = votes + 1000000"),
    ] {
        let mut view = Stored::new(
            name,
            8 << 20,
            "SELECT i, i, 'task ' || i FROM generate_series(0, 39999) AS g(i)",
            "SELECT id, votes, title FROM tasks ORDER BY votes, id LIMIT 20",
        );
        view.check(name);
        view.session.execute(change).unwrap();
        assert_eq!(view.db.stats().view_seeds.commit_refills, 1, "{name}");
        view.check(change);
    }
}

/// Rows that the commit adds, changes twice or takes away share sort values with those that stay.
#[test]
fn a_refill_counts_each_change_of_its_commit_once() {
    let mut view = Stored::new(
        "mixed",
        64 << 20,
        "SELECT i, i / 10, 'same' FROM generate_series(0, 2999) AS g(i)",
        "SELECT votes, title FROM tasks ORDER BY votes, title LIMIT 7 OFFSET 2",
    );
    // All columns decide between equal sort values, so this has the same rows.
    view.db.set_test_topk_spare(0);
    view.session
        .execute("CREATE MATERIALIZED VIEW small REFRESH SYNC AS SELECT votes, title FROM tasks ORDER BY votes LIMIT 7 OFFSET 2")
        .unwrap();
    for round in 0..40 {
        for sql in [
            "BEGIN".to_string(),
            format!("DELETE FROM tasks WHERE votes <= {round} AND id % 7 <> 0"),
            format!(
                "INSERT INTO tasks VALUES (-1, {round}, 'same'), (-2, {}, 'new')",
                round + 1
            ),
            format!("UPDATE tasks SET votes = votes + 2 WHERE votes = {round}"),
            format!(
                "UPDATE tasks SET votes = votes - 1 WHERE votes = {}",
                round + 2
            ),
            "COMMIT".to_string(),
        ] {
            view.session.execute(&sql).unwrap();
        }
        let context = format!("round {round}");
        view.check(&context);
        assert_eq!(
            view.rows("SELECT * FROM small"),
            view.rows(view.query),
            "{context}"
        );
    }
    assert!(view.db.stats().view_seeds.commit_refills > 10);
}

/// Refills read the table while others change it and `VACUUM` removes the deleted rows.
#[test]
fn refills_are_right_next_to_writers_and_vacuum() {
    let mut view = Stored::new(
        "vacuum",
        64 << 20,
        "SELECT i, i / 3, 'task ' || i FROM generate_series(0, 5999) AS g(i)",
        "SELECT id, votes, title FROM tasks ORDER BY votes, id LIMIT 20",
    );
    view.db.set_test_topk_spare(0);
    view.session
        .execute("DROP MATERIALIZED VIEW top")
        .and_then(|_| {
            (view.session).execute(&format!(
                "CREATE MATERIALIZED VIEW top REFRESH SYNC AS {}",
                view.query
            ))
        })
        .unwrap();
    let table = view.db.table_id("tasks").unwrap();
    let is_done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let db = Arc::clone(&view.db);
                scope.spawn(move || {
                    let mut session = SqlSession::new(db);
                    for round in 0..40 {
                        let below = round * 15;
                        for sql in [
                            format!(
                                "DELETE FROM tasks WHERE id % 4 = {writer} AND votes < {below}"
                            ),
                            format!(
                                "INSERT INTO tasks VALUES ({}, {}, 'new')",
                                100_000 + round * 4 + writer,
                                below + 20
                            ),
                        ] {
                            session.execute(&sql).unwrap();
                        }
                    }
                })
            })
            .collect();
        let vacuum = scope.spawn(|| {
            while !is_done.load(std::sync::atomic::Ordering::Relaxed) {
                view.db.vacuum(table).unwrap();
            }
        });
        let results: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        is_done.store(true, std::sync::atomic::Ordering::Relaxed);
        vacuum.join().unwrap();
        assert!(results.iter().all(Result::is_ok));
    });
    assert!(view.db.stats().view_seeds.commit_refills > 10);
    view.check("at the end");
}

/// Only a view that can read its next rows from one table keeps the first ones alone.
#[test]
fn views_that_cannot_read_more_rows_keep_all_of_them() {
    let mut view = Stored::new(
        "unbounded",
        64 << 20,
        "SELECT i, i % 7, 'task ' || i FROM generate_series(0, 99) AS g(i)",
        "SELECT id, votes, title FROM tasks ORDER BY votes, id LIMIT 20",
    );
    for (mode, query, is_bounded) in [
        ("SYNC", view.query, true),
        ("ASYNC", view.query, false),
        (
            "SYNC",
            "SELECT votes, COUNT(*) AS n FROM tasks GROUP BY votes ORDER BY votes LIMIT 3",
            false,
        ),
        (
            "SYNC",
            "SELECT a.id FROM tasks a JOIN tasks b ON b.id = a.votes ORDER BY a.id LIMIT 3",
            false,
        ),
    ] {
        let sql = format!("CREATE MATERIALIZED VIEW x REFRESH {mode} AS {query}");
        let circuit = view.rows(&format!("EXPLAIN DBSP {sql}")).join(" ");
        assert!(circuit.contains("TopK("), "{sql}: {circuit}");
        assert_eq!(
            circuit.contains("keeps the first rows"),
            is_bounded,
            "{sql}: {circuit}"
        );
    }
}

/// Many rows share each sort value, so the first rows always end within such a group.
#[test]
fn equal_sort_values_at_the_end_do_not_read_the_table_twice() {
    let mut view = Stored::new(
        "ties",
        64 << 20,
        "SELECT i, i / 300, 'task ' || i FROM generate_series(0, 29999) AS g(i)",
        "SELECT id, votes, title FROM tasks ORDER BY votes, id LIMIT 20",
    );
    let scans = |view: &Stored| view.db.stats().view_seeds.full_seeded_scans;
    let before = scans(&view);
    view.session
        .execute("CREATE MATERIALIZED VIEW ties REFRESH SYNC AS SELECT votes, title FROM tasks ORDER BY votes LIMIT 20")
        .unwrap();
    assert_eq!(scans(&view) - before, 1);
    assert_eq!(
        view.rows("SELECT votes FROM ties"),
        view.rows("SELECT votes FROM tasks ORDER BY votes LIMIT 20")
    );
    view.check("created");
}
