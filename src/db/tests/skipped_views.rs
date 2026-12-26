//! Commits do not ask the views that read only rows with another value in some column.

use std::collections::BTreeMap;

use super::maintenance::{Fixture, Rng};
use super::*;
use crate::{SqlResult, SqlSession, ViewReader};

fn session(db: &Arc<Database>, user: Option<&str>) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(user).unwrap();
    session
}

#[track_caller]
fn sql(db: &Arc<Database>, sql: &str) {
    if let Err(error) = session(db, None).execute_batch(sql) {
        panic!("{sql}: {error}");
    }
}

const TABLES: &str =
    "CREATE TABLE t (id BIGINT PRIMARY KEY, list BIGINT, kind INTEGER, title VARCHAR,
        done BOOLEAN, x DOUBLE PRECISION, at TIMESTAMP, raw BYTEA);
    CREATE TABLE names (list BIGINT PRIMARY KEY, name VARCHAR);";

/// Which views read which changes.
#[test]
fn only_views_that_a_change_can_concern_read_it() {
    let row = |id: i64, rest: &str| format!("INSERT INTO t VALUES ({id}, {rest})");
    let other = row(1, "9, 9, 'z', FALSE, 9.5, TIMESTAMP '2020-01-01', '\\x09'");
    // The condition, a row that passes it, and whether a row with other values is left out.
    let cases = [
        ("list = 3", "3, 0, '', NULL, 0, NULL, NULL", true),
        ("3 = list", "3, 0, '', NULL, 0, NULL, NULL", true),
        ("list = -3", "-3, 0, '', NULL, 0, NULL, NULL", true),
        ("list = 3 AND done", "3, 0, '', TRUE, 0, NULL, NULL", true),
        ("done AND list = 3", "3, 0, '', TRUE, 0, NULL, NULL", true),
        (
            "(x > 1 AND list = 3) AND id > 0",
            "3, 0, '', TRUE, 2, NULL, NULL",
            true,
        ),
        // A constant of another integer type.
        (
            "kind = CAST(5 AS BIGINT)",
            "0, 5, '', NULL, 0, NULL, NULL",
            true,
        ),
        ("kind = 5", "0, 5, '', NULL, 0, NULL, NULL", true),
        ("title = 'a'", "0, 0, 'a', NULL, 0, NULL, NULL", true),
        ("title = ''", "0, 0, '', NULL, 0, NULL, NULL", true),
        (
            "at = TIMESTAMP '2024-05-06 07:08:09'",
            "0, 0, '', NULL, 0, TIMESTAMP '2024-05-06 07:08:09', NULL",
            true,
        ),
        // `AND` between a condition that decides and one that can fail for the same row.
        (
            "list = 3 AND 1 / kind > 0",
            "3, 1, '', NULL, 0, NULL, NULL",
            true,
        ),
        // Nothing decides here.
        ("list = 3 OR done", "3, 0, '', NULL, 0, NULL, NULL", false),
        ("list > 3", "4, 0, '', NULL, 0, NULL, NULL", false),
        ("list + 0 = 3", "3, 0, '', NULL, 0, NULL, NULL", false),
        ("x = 2.0", "0, 0, '', NULL, 2, NULL, NULL", false),
        ("list = 3.0", "3, 0, '', NULL, 0, NULL, NULL", false),
        (
            "list IS NOT DISTINCT FROM 3",
            "3, 0, '', NULL, 0, NULL, NULL",
            false,
        ),
        ("list = kind", "3, 3, '', NULL, 0, NULL, NULL", false),
        ("title LIKE 'a'", "0, 0, 'a', NULL, 0, NULL, NULL", false),
    ];
    for group in [true, false] {
        let mut config = super::maintenance::config(false);
        config.group_commit.enabled = group;
        let fx = Fixture::with(&format!("skipped_cases_{group}"), config);
        let db = &fx.db;
        sql(db, TABLES);
        for (condition, matching, skipped) in &cases {
            sql(
                db,
                &format!(
                    "CREATE MATERIALIZED VIEW v IN MEMORY AS SELECT * FROM t WHERE {condition}"
                ),
            );
            let read = |change: &str| {
                db.views.take_test_reading();
                sql(db, change);
                !db.views.take_test_reading().is_empty()
            };
            let what = format!("{condition}, group commit {group}");
            assert_eq!(read(&other), !skipped, "{what}");
            // `NULL` equals nothing.
            assert_eq!(read("INSERT INTO t (id) VALUES (2)"), !skipped, "{what}");
            assert!(read(&row(3, matching)), "{what}");
            let count = |db| {
                let Ok(SqlResult::Query { rows, .. }) =
                    session(db, None).execute("SELECT id FROM v ORDER BY id")
                else {
                    panic!("{what}")
                };
                rows
            };
            assert!(count(db).contains(&vec![Value::Int64(3)]), "{what}");
            // It moves out, back in, and out again.
            let list = matching.split(',').next().unwrap();
            let values: Vec<&str> = matching.split(", ").collect();
            let out =
                "UPDATE t SET list = 0, kind = 8, title = 'z', done = FALSE, x = 0 , at = NULL
                       WHERE id = 3";
            assert!(read(out), "{what}: out");
            assert!(!count(db).contains(&vec![Value::Int64(3)]), "{what}");
            let back = format!(
                "UPDATE t SET list = {list}, kind = {}, title = {}, done = {}, x = {}, at = {}
                 WHERE id = 3",
                values[1], values[2], values[3], values[4], values[5]
            );
            assert!(read(&back), "{what}: back");
            assert!(count(db).contains(&vec![Value::Int64(3)]), "{what}");
            assert!(read("DELETE FROM t"), "{what}: deleted");
            assert!(count(db).is_empty(), "{what}");
            sql(db, "DROP MATERIALIZED VIEW v");
        }
        assert!(!db.views.has_table_readers());
    }
}

/// A condition behind one that fails does not hide the failure.
#[test]
fn a_filter_that_fails_still_sees_the_rows_that_it_fails_for() {
    let fx = Fixture::new("skipped_failure");
    let db = &fx.db;
    sql(db, TABLES);
    sql(
        db,
        "CREATE MATERIALIZED VIEW strict AS SELECT id FROM t WHERE 1 / kind > 0 AND list = 3",
    );
    let insert = |list: i64| {
        let row = format!("INSERT INTO t (id, list, kind) VALUES ({list}, {list}, 0)");
        session(db, None).execute(&row)
    };
    db.views.take_test_reading();
    let read = |db: &Database| db.views.take_test_reading() == ["strict"];
    // The division comes first, so it fails for every list, as it would without the map.
    for list in [4, 3] {
        let error = insert(list).unwrap_err().to_string();
        assert!(error.contains("division by zero"), "{error}");
        assert!(read(db));
    }
    // The other way around, it only counts for list 3.
    sql(
        db,
        "DROP MATERIALIZED VIEW strict;
         CREATE MATERIALIZED VIEW strict AS SELECT id FROM t WHERE list = 3 AND 1 / kind > 0",
    );
    insert(4).unwrap();
    assert!(!read(db));
    insert(3).unwrap_err();
    assert!(read(db));
}

#[test]
fn every_use_of_the_table_counts() {
    let fx = Fixture::new("skipped_uses");
    let db = &fx.db;
    sql(db, TABLES);
    sql(
        db,
        "CREATE USER app; GRANT SELECT ON t TO app WHERE list = 1;
         GRANT CREATE VIEW ON DATABASE TO app;
         CREATE MATERIALIZED VIEW joined AS
            SELECT a.id AS a, b.id AS b FROM t a JOIN t b ON a.kind = b.kind
            WHERE a.list = 1 AND b.list = 2;
         CREATE MATERIALIZED VIEW half AS
            SELECT a.id AS a, b.id AS b FROM t a JOIN t b ON a.kind = b.kind WHERE a.list = 1;
         CREATE MATERIALIZED VIEW missing AS
            SELECT a.id FROM t a WHERE a.list = 1
            AND NOT EXISTS (SELECT 1 FROM t b WHERE b.kind = a.kind AND b.list = 2);
         CREATE MATERIALIZED VIEW both AS
            SELECT id FROM t WHERE list = 1 UNION ALL SELECT id FROM t WHERE title = 'a';
         CREATE MATERIALIZED VIEW named AS
            SELECT t.id, n.name FROM t JOIN names n ON n.list = t.kind WHERE t.list = 2;
         CREATE MATERIALIZED VIEW total AS
            SELECT COUNT(*) AS c, SUM(kind) AS s FROM t WHERE list = 1;
         CREATE MATERIALIZED VIEW first AS
            SELECT id FROM t WHERE list = 1 ORDER BY id LIMIT 2;
         CREATE MATERIALIZED VIEW above IN MEMORY AS SELECT c FROM total;
         CREATE MATERIALIZED VIEW later REFRESH ASYNC AS SELECT id FROM t WHERE list = 1",
    );
    session(db, Some("app"))
        .execute("CREATE MATERIALIZED VIEW own IN MEMORY AS SELECT id FROM t WHERE title = 'a'")
        .unwrap();
    let read = |change: &str| {
        db.views.take_test_reading();
        sql(db, change);
        db.views.take_test_reading()
    };
    let row = |id: i64, list: i64, title: &str| {
        format!("INSERT INTO t (id, list, kind, title) VALUES ({id}, {list}, 1, '{title}')")
    };
    let of_list_1 = ["both", "first", "half", "joined", "missing", "total"];
    assert_eq!(read(&row(1, 1, "z")), of_list_1);
    assert_eq!(
        read(&row(2, 2, "z")),
        ["half", "joined", "missing", "named"]
    );
    assert_eq!(read(&row(3, 3, "z")), ["half"]);
    // The right of the creator counts like a condition. One of both is enough.
    let read_a = read(&row(4, 3, "a"));
    assert_eq!(read(&row(5, 1, "z")), of_list_1);
    assert_eq!(read_a, ["both", "half", "own"]);
    assert_eq!(read("INSERT INTO names VALUES (1, 'one')"), ["named"]);
    // Several rows, and one that moves.
    let moved = read("UPDATE t SET list = list + 1 WHERE id = 1");
    assert_eq!(
        moved,
        [
            "both", "first", "half", "joined", "missing", "named", "total"
        ]
    );
    assert_eq!(
        read("UPDATE t SET title = 'y' WHERE list = 3"),
        ["both", "half", "own"]
    );

    // A view above gets what the one below has computed.
    let one = |query: &str| {
        let Ok(SqlResult::Query { rows, .. }) = session(db, None).execute(query) else {
            panic!("{query}")
        };
        rows[0][0].clone()
    };
    assert_eq!(one("SELECT c FROM above"), Value::Int64(1));
    assert_eq!(one("SELECT COUNT(*) FROM joined"), Value::Int64(2));

    // Views that skip a commit are not behind it.
    for view in ["total", "above", "named"] {
        let now = db.latest_commit_ts();
        assert!(db.view_applied_commit_ts(view).unwrap() >= now, "{view}");
        db.wait_for_view_commit_ts(view, now, Some(Duration::ZERO))
            .unwrap();
    }

    // A view that is gone leaves nothing behind.
    sql(
        db,
        "DROP MATERIALIZED VIEW half; DROP MATERIALIZED VIEW first",
    );
    assert!(read(&row(6, 7, "z")).is_empty());
    assert_eq!(
        read(&row(7, 1, "z")),
        ["both", "joined", "missing", "total"]
    );
}

/// A batch without the column says nothing about its values, and old rows have the default.
#[test]
fn a_column_that_was_added_later_is_compared_with_its_default() {
    let fx = Fixture::new("skipped_added");
    let db = &fx.db;
    sql(db, TABLES);
    sql(
        db,
        "INSERT INTO t (id) VALUES (1), (2);
         ALTER TABLE t ADD COLUMN extra BIGINT DEFAULT 7;
         CREATE MATERIALIZED VIEW sevens AS SELECT id FROM t WHERE extra = 7;
         CREATE MATERIALIZED VIEW eights AS SELECT id FROM t WHERE extra = 8;",
    );
    let read = |change: &str| {
        db.views.take_test_reading();
        sql(db, change);
        db.views.take_test_reading()
    };
    assert_eq!(read("UPDATE t SET title = 'x' WHERE id = 1"), ["sevens"]);
    assert_eq!(read("INSERT INTO t (id) VALUES (3)"), ["sevens"]);
    assert_eq!(
        read("UPDATE t SET extra = 8 WHERE id = 2"),
        ["eights", "sevens"]
    );
    assert_eq!(read("DELETE FROM t WHERE id = 2"), ["eights"]);
    let Ok(SqlResult::Query { rows, .. }) =
        session(db, None).execute("SELECT id FROM sevens ORDER BY id")
    else {
        panic!()
    };
    assert_eq!(rows, [[Value::Int64(1)], [Value::Int64(3)]]);
}

/// The rows of a change, or of a view, with their weights.
type Sum = BTreeMap<String, i64>;

fn changes(reader: &mut ViewReader) -> Vec<(u64, Sum)> {
    let mut all = Vec::new();
    while let Some(mut change) = reader.next_batch().unwrap() {
        let mut sum = Sum::new();
        while let Some(batch) = change.rows.next_batch().unwrap() {
            let mut rows = Vec::new();
            batch.append_rows(&mut rows).unwrap();
            for (i, row) in rows.iter().enumerate() {
                *sum.entry(format!("{row:?}")).or_default() +=
                    batch.weights.as_ref().map_or(1, |w| w.value(i));
            }
        }
        sum.retain(|_, weight| *weight != 0);
        if !sum.is_empty() {
            all.push((change.commit_ts, sum));
        }
    }
    all
}

fn rows(db: &Arc<Database>, query: &str) -> Vec<String> {
    match session(db, None).execute(query) {
        Ok(SqlResult::Query { rows, .. }) => {
            let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("{query}: {other:?}"),
    }
}

/// Queries with `{l}` for the column `list`. Their twins have `list + 0` instead, which no map
/// is used for.
const QUERIES: [&str; 9] = [
    "SELECT id, title FROM t WHERE {l} = 1",
    "SELECT id, title FROM t WHERE {l} = 2 AND NOT done",
    "SELECT a.id AS a, b.id AS b FROM t a JOIN t b ON a.kind = b.kind
        WHERE a.{l} = 1 AND b.{l} = 2",
    "SELECT a.id AS a, b.id AS b FROM t a LEFT JOIN t b ON a.id = b.kind AND b.{l} = 0
        WHERE a.{l} = 3",
    "SELECT kind, COUNT(*) AS c, MAX(title) AS m FROM t WHERE {l} = 0 GROUP BY kind",
    "SELECT id FROM t WHERE {l} = 4 ORDER BY kind, id LIMIT 5",
    "SELECT DISTINCT title FROM t WHERE {l} = 2",
    "SELECT id FROM t WHERE {l} = 1 UNION ALL SELECT id FROM t WHERE {l} = 3",
    "SELECT n.name, t.id FROM names n JOIN t ON n.list = t.kind WHERE t.{l} = 5",
];

fn twins(query: &str) -> [String; 2] {
    let slow = query
        .replace("a.{l}", "a.list + 0")
        .replace("b.{l}", "b.list + 0")
        .replace("t.{l}", "t.list + 0")
        .replace("{l}", "list + 0");
    [query.replace("{l}", "list"), slow]
}

fn transaction(rng: &mut Rng, writer: u64) -> String {
    let mut sql = String::from("BEGIN;");
    for _ in 0..1 + rng.below(3) {
        let id = writer * 1000 + rng.below(40);
        let list = ["0", "1", "2", "3", "4", "5", "6", "7", "NULL"][rng.below(9) as usize];
        let kind = rng.below(6);
        let title = ["'a'", "'b'", "NULL"][rng.below(3) as usize];
        let last = id + rng.below(6);
        let next = match rng.below(12) {
            0..=3 => format!(
                "DELETE FROM t WHERE id = {id};
                 INSERT INTO t (id, list, kind, title, done)
                 VALUES ({id}, {list}, {kind}, {title}, {});",
                rng.below(2) == 0
            ),
            4..=6 => format!("UPDATE t SET list = {list} WHERE id BETWEEN {id} AND {last};"),
            7 => format!("UPDATE t SET list = list + 1 WHERE id BETWEEN {id} AND {last};"),
            8 => format!("UPDATE t SET title = {title} WHERE id = {id};"),
            9 => format!("UPDATE t SET done = NOT done WHERE id BETWEEN {id} AND {last};"),
            10 => format!("DELETE FROM t WHERE id BETWEEN {id} AND {last};"),
            _ => format!(
                "DELETE FROM names WHERE list = {writer};
                 INSERT INTO names VALUES ({writer}, {title});"
            ),
        };
        sql += &next;
    }
    sql + ["COMMIT", "COMMIT", "COMMIT", "COMMIT", "ROLLBACK"][rng.below(5) as usize]
}

/// `FDB_SKIPPED_SEED` and `FDB_SKIPPED_ROUNDS` select another run.
fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

/// Three threads write while views come and go. Every view has a twin that reads all changes.
/// Both deliver the same, and have the rows of their query in the end.
fn random_changes_equal_those_of_views_that_read_all(group: bool) {
    const WRITERS: u64 = 3;
    let seed = number("FDB_SKIPPED_SEED", 1);
    let rounds = number("FDB_SKIPPED_ROUNDS", 12);
    let mut config = super::maintenance::config(false);
    config.group_commit.enabled = group;
    let fx = Fixture::with(&format!("skipped_random_{group}"), config);
    let db = &fx.db;
    sql(db, TABLES);
    let mut choose = Rng(seed);
    let (mut compared, mut skipped) = (0, 0);
    let mut views: Vec<(usize, String, [ViewReader; 2])> = Vec::new();
    for round in 0..rounds {
        // Some of the views go, and new ones come while the others get changes.
        views.retain(|(_, name, _)| {
            let keep = choose.below(3) > 0;
            if !keep {
                sql(
                    db,
                    &format!("DROP MATERIALIZED VIEW {name}_0; DROP MATERIALIZED VIEW {name}_1"),
                );
            }
            keep
        });
        let wanted: Vec<(usize, u64)> = (0..QUERIES.len())
            .filter(|i| views.iter().all(|(j, ..)| i != j))
            .map(|i| (i, choose.below(3)))
            .collect();
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                scope.spawn(move || {
                    let mut rng = Rng(seed ^ (round << 32) ^ (writer << 16));
                    for _ in 0..40 {
                        let sql = transaction(&mut rng, writer);
                        if let Err(error) = session(db, None).execute_batch(&sql) {
                            let conflict = matches!(
                                error,
                                Error::WriteConflict { .. } | Error::CdcConsumerRaced { .. }
                            );
                            assert!(conflict, "{sql}: {error}");
                        }
                    }
                });
            }
            for (i, storage) in wanted {
                let name = format!("v{i}_{round}");
                let storage = [
                    "",
                    "IN MEMORY (limit_bytes = 8388608)",
                    "IN MEMORY (contents = none, limit_bytes = 8388608)",
                ][storage as usize];
                let mut all_created = true;
                for (k, query) in twins(QUERIES[i]).iter().enumerate() {
                    let create =
                        format!("CREATE MATERIALIZED VIEW {name}_{k} {storage} AS {query}");
                    match session(db, None).execute(&create) {
                        Ok(_) => {}
                        Err(Error::ViewNotIncremental(_)) if storage.contains("none") => {
                            all_created = false;
                        }
                        Err(error) => panic!("{create}: {error}"),
                    }
                }
                if all_created {
                    let open = |k| {
                        session(db, None)
                            .open_view_cdc_reader(&format!("{name}_{k}"))
                            .unwrap()
                    };
                    let readers = [open(0), open(1)];
                    views.push((i, name, readers));
                }
            }
        });
        for (i, name, readers) in &mut views {
            let from = readers.iter().map(|r| r.position()).max().unwrap();
            let [fast, slow] = readers.each_mut().map(|reader| {
                let mut changes = changes(reader);
                // The one that was opened first may have a few more.
                changes.retain(|(ts, _)| *ts > from);
                changes
            });
            assert_eq!(fast, slow, "{name}: {}", QUERIES[*i]);
            compared += fast.len();
            if db.get_view(&format!("{name}_0")).unwrap().has_contents() {
                let expected = rows(db, &twins(QUERIES[*i])[0]);
                for k in 0..2 {
                    assert_eq!(
                        rows(db, &format!("SELECT * FROM {name}_{k}")),
                        expected,
                        "{name}_{k}"
                    );
                }
            }
        }
        // It does leave out views: nobody reads list 6, except for the twins.
        db.views.take_test_reading();
        sql(
            db,
            "INSERT INTO t (id, list) VALUES (99999, 6); DELETE FROM t WHERE id = 99999",
        );
        let read = db.views.take_test_reading();
        assert!(read.iter().all(|name| name.ends_with("_1")), "{read:?}");
        assert_eq!(read.len(), views.len());
        skipped += views.len();
    }
    for (_, name, _) in views {
        let drop = format!("DROP MATERIALIZED VIEW {name}_0; DROP MATERIALIZED VIEW {name}_1");
        sql(db, &drop);
    }
    assert!(!db.views.has_table_readers());
    println!("seed {seed}, group commit {group}: {compared} changes, {skipped} views left out");
    assert!(compared > 0 && skipped > 0);
}

#[test]
fn random_changes_equal_those_of_views_that_read_all_with_group_commit() {
    random_changes_equal_those_of_views_that_read_all(true);
}

#[test]
fn random_changes_equal_those_of_views_that_read_all_without_group_commit() {
    random_changes_equal_those_of_views_that_read_all(false);
}
