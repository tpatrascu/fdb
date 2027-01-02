//! Filters that follow from the keys of a join, see `opt/derive.rs` of `fdb-query`.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use fdb::{Error, InMemoryViewOptions, OrdValue, SqlResult, SqlSession, Value, ViewRefreshMode};
use support::{Rng, TestDb, query};

fn session(db: &TestDb) -> SqlSession {
    SqlSession::new(Arc::clone(db))
}

fn text(session: &mut SqlSession, sql: &str) -> String {
    let SqlResult::Query { rows, .. } = session.execute(sql).unwrap() else {
        panic!("{sql}")
    };
    let lines = rows.iter().map(|row| match &row[0] {
        Value::VarChar(line) => format!("{line}\n"),
        other => panic!("{other:?}"),
    });
    lines.collect()
}

fn logical(db: &TestDb, sql: &str) -> String {
    text(&mut session(db), &format!("EXPLAIN LOGICAL {sql}"))
}

/// The derived filters of the scans in `plan`, by table.
fn derived(plan: &str) -> BTreeMap<String, String> {
    let scans = plan.lines().filter_map(|line| {
        let table = line.split_once("Scan [table=")?.1.split_once(',')?.0;
        let filters = line.split_once("derived=[")?.1.split_once(']')?.0;
        Some((table.to_string(), filters.to_string()))
    });
    scans.collect()
}

fn tables_with_derived(db: &TestDb, sql: &str) -> Vec<String> {
    derived(&logical(db, sql)).into_keys().collect()
}

/// Rows with their number. Unlike with `==`, NaN is equal to NaN.
fn bag(rows: Vec<Vec<Value>>) -> BTreeMap<Vec<OrdValue>, usize> {
    let mut bag = BTreeMap::new();
    for row in rows {
        *bag.entry(row.into_iter().map(OrdValue).collect())
            .or_default() += 1;
    }
    bag
}

fn run(session: &mut SqlSession, sql: &str, optimized: bool) -> Vec<Vec<Value>> {
    let plan = match optimized {
        true => session.prepare(sql).unwrap(),
        false => session.prepare_unoptimized(sql).unwrap(),
    };
    match session.execute_prepared(&plan, &[]).unwrap() {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

/// 400 lists in 40 spaces with 10 tasks each.
fn tasks(name: &str) -> TestDb {
    let db = TestDb::new(name);
    db.sql(
        "CREATE TABLE lists (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, name VARCHAR NOT NULL);
         CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT NOT NULL, title VARCHAR NOT NULL,
                             owner BIGINT);
         CREATE TABLE notes (id BIGINT PRIMARY KEY, list INT NOT NULL, body VARCHAR);
         CREATE INDEX tasks_list ON tasks (list);
         INSERT INTO lists SELECT n, n % 40, 'list ' || n FROM generate_series(1, 400) AS g(n);
         INSERT INTO tasks SELECT n, 1 + n % 400, 'task ' || n, n % 7
             FROM generate_series(1, 4000) AS g(n);
         INSERT INTO notes SELECT n, 1 + n % 400, 'note' FROM generate_series(1, 400) AS g(n);",
    );
    db
}

#[test]
fn a_view_reads_both_sides_of_a_join_by_index() {
    let db = tasks("derived_view");
    let mut host = session(&db);
    let columns = "SELECT t.id, t.title, l.name FROM tasks t JOIN lists l ON l.id = t.list";
    for filter in ["t.list = 7", "l.id = 7", "t.list = 7 AND l.id = 7"] {
        let sql = format!("{columns} WHERE {filter}");
        let circuit = text(&mut host, &format!("EXPLAIN DBSP {sql}"));
        for table in ["tasks", "lists"] {
            let scan = format!("Scan [table={table}, filtered]");
            assert!(circuit.contains(&scan), "{filter}: {circuit}");
        }
        let before = db.stats().view_seeds;
        let view = (db.create_in_memory_view("v", &sql, ViewRefreshMode::Sync, None)).unwrap();
        let after = db.stats().view_seeds;
        assert_eq!(after.full_seeded_scans, before.full_seeded_scans);
        assert_eq!(after.index_seeded_scans, before.index_seeded_scans + 2);
        assert_eq!(view.materialize_rows().unwrap().len(), 10);

        // Rows come and go on both sides, also through another key.
        for change in [
            "UPDATE lists SET name = 'new' WHERE id = 7",
            "INSERT INTO tasks VALUES (5000, 7, 'more', 1)",
            "UPDATE tasks SET list = 8 WHERE id = 6",
            "UPDATE tasks SET list = 7 WHERE id = 7",
            "DELETE FROM lists WHERE id = 7",
            "UPDATE lists SET id = 7 WHERE id = 9",
        ] {
            db.sql(change);
            let expected = run(&mut host, &sql, false);
            assert_eq!(
                bag(view.materialize_rows().unwrap()),
                bag(expected),
                "{change}"
            );
        }
        drop(view);
        db.sql(
            "DROP MATERIALIZED VIEW v;
             UPDATE lists SET id = 9 WHERE id = 7; INSERT INTO lists VALUES (7, 7, 'list 7');
             DELETE FROM tasks WHERE id = 5000; UPDATE tasks SET list = 8 WHERE id = 7;
             UPDATE tasks SET list = 7 WHERE id = 6;",
        );
    }
}

#[test]
fn a_view_needs_as_little_memory_as_with_the_filter_on_both_sides() {
    let db = tasks("derived_memory");
    let bytes = |filter: &str| {
        let sql = format!(
            "SELECT t.id, t.title, l.name FROM tasks t JOIN lists l ON l.id = t.list WHERE {filter}"
        );
        let view = (db.create_in_memory_view("v", &sql, ViewRefreshMode::Sync, None)).unwrap();
        let bytes = db.view_memory_stats("v").unwrap().used_bytes;
        drop(view);
        db.sql("DROP MATERIALIZED VIEW v");
        bytes
    };
    let both = bytes("t.list = 7 AND l.id = 7");
    for one in ["t.list = 7", "l.id = 7"] {
        let one = bytes(one);
        assert!(one <= both + both / 10, "{one} and {both} bytes");
    }
}

#[test]
fn a_view_with_parameters_and_rights_has_the_filter_on_both_sides() {
    let db = tasks("derived_rights");
    db.sql(
        "CREATE USER app; GRANT CREATE VIEW ON DATABASE TO app; GRANT SELECT ON lists TO app;
         GRANT SELECT ON tasks TO app WHERE (list IN (7, 8));",
    );
    let mut app = session(&db);
    app.set_user(Some("app")).unwrap();
    let full = || db.stats().view_seeds.full_seeded_scans;
    let before = full();
    // From the condition of the right alone, and from a parameter as well.
    let sql = "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.id = t.list";
    app.execute(&format!("CREATE MATERIALIZED VIEW a IN MEMORY AS {sql}"))
        .unwrap();
    app.create_in_memory_view_params(
        "b",
        &format!("{sql} WHERE t.list = $1"),
        &[Value::Int64(7)],
        InMemoryViewOptions::default(),
    )
    .unwrap();
    assert_eq!(full(), before);
    for (view, rows) in [("a", 20), ("b", 10)] {
        let sql = format!("SELECT * FROM {view}");
        let SqlResult::Query { rows: seen, .. } = app.execute(&sql).unwrap() else {
            panic!("{sql}")
        };
        assert_eq!(seen.len(), rows);
    }
}

#[test]
fn each_kind_of_join_allows_its_own_directions() {
    let db = tasks("derived_kinds");
    let none: [&str; 0] = [];
    for (sql, expected) in [
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list = 7",
            &["lists"][..],
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE l.id = 7",
            &["tasks"],
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list IN (7, 8)",
            &["lists"],
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list BETWEEN 7 AND 8",
            &["lists"],
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list = 7 OR t.list > 395",
            &["lists"],
        ),
        (
            "tasks t LEFT JOIN lists l ON l.id = t.list WHERE t.list = 7",
            &["lists"],
        ),
        // The condition on `lists` decides which tasks have a partner, not which there are.
        (
            "tasks t LEFT JOIN lists l ON l.id = t.list AND l.id = 7",
            &none,
        ),
        (
            "tasks t RIGHT JOIN lists l ON l.id = t.list WHERE l.id = 7",
            &["tasks"],
        ),
        (
            "tasks t FULL JOIN lists l ON l.id = t.list AND l.id = 7",
            &none,
        ),
        (
            "tasks t WHERE t.list = 7 AND EXISTS (SELECT 1 FROM lists l WHERE l.id = t.list)",
            &["lists"],
        ),
        (
            "tasks t WHERE t.list = 7 AND NOT EXISTS (SELECT 1 FROM lists l WHERE l.id = t.list)",
            &["lists"],
        ),
        (
            "tasks t WHERE NOT EXISTS (SELECT 1 FROM lists l WHERE l.id = t.list AND l.id = 7)",
            &none,
        ),
        // Not on a key, of another type, or more than a comparison with constants.
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.owner = 3",
            &none,
        ),
        (
            "notes t JOIN lists l ON l.id = t.list WHERE t.list = 7",
            &none,
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list % 5 = 1",
            &none,
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list = 7 OR t.owner = 1",
            &none,
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list <> 7",
            &none,
        ),
        (
            "tasks t JOIN lists l ON l.id = t.list WHERE t.list IS NOT NULL",
            &none,
        ),
    ] {
        // Without a column of `lists`, a left join would go away.
        let columns = match sql.contains("LEFT JOIN lists") {
            true => "t.id, l.id",
            false => "t.id",
        };
        let sql = format!("SELECT {columns} FROM {sql}");
        assert_eq!(
            tables_with_derived(&db, &sql),
            expected,
            "{sql}\n{}",
            logical(&db, &sql)
        );
        let mut session = session(&db);
        let (with, without) = (
            run(&mut session, &sql, true),
            run(&mut session, &sql, false),
        );
        assert!(!without.is_empty() || sql.contains("NOT EXISTS"), "{sql}");
        assert_eq!(bag(with), bag(without), "{sql}");
    }
}

#[test]
fn a_filter_gets_through_a_chain_of_joins_and_subqueries() {
    let db = TestDb::new("derived_chain");
    let joins = 12;
    for i in 0..=joins {
        db.sql(&format!(
            "CREATE TABLE c{i} (id BIGINT PRIMARY KEY, v BIGINT);
             INSERT INTO c{i} SELECT n, n FROM generate_series(1, 50) AS g(n);"
        ));
    }
    let mut from = "c0".to_string();
    for i in 1..=joins {
        from += &format!(" JOIN c{i} ON c{i}.id = c{}.id", i - 1);
    }
    // From one end to the other, in both directions.
    for at in [0, joins] {
        let sql = format!("SELECT c0.v FROM {from} WHERE c{at}.id = 7");
        assert_eq!(
            tables_with_derived(&db, &sql).len(),
            joins,
            "{}",
            logical(&db, &sql)
        );
        assert_eq!(query(&db, &sql), [[Value::Int64(7)]]);
    }
    for sql in [
        "SELECT a.id FROM c0 a JOIN (SELECT id AS k, COUNT(*) AS n FROM c1 GROUP BY id) b
         ON b.k = a.id WHERE a.id = 7",
        "SELECT a.id FROM c0 a JOIN (SELECT DISTINCT id FROM c1) b ON b.id = a.id WHERE a.id = 7",
        "SELECT a.id FROM c0 a JOIN (SELECT id FROM c1 UNION ALL SELECT id FROM c1) b
         ON b.id = a.id WHERE a.id = 7",
        // From the inside to the outside.
        "SELECT a.id FROM c1 a JOIN (SELECT id AS k, SUM(v) AS n FROM c0 WHERE id = 7 GROUP BY id) b
         ON b.k = a.id",
        "SELECT a.id FROM c1 a JOIN (SELECT id FROM c0 WHERE id = 7 UNION ALL
                                     SELECT id FROM c2 WHERE id = 7) b ON b.id = a.id",
    ] {
        assert_eq!(tables_with_derived(&db, sql), ["c1"], "{sql}\n{}", logical(&db, sql));
        let mut session = session(&db);
        let (with, without) = (run(&mut session, sql, true), run(&mut session, sql, false));
        assert_eq!(bag(with), bag(without), "{sql}");
    }
    // The first ten rows are others with a filter below them.
    let limited = "SELECT a.id FROM c0 a JOIN (SELECT id FROM c1 ORDER BY id LIMIT 10) b
                   ON b.id = a.id WHERE a.id = 20";
    assert!(tables_with_derived(&db, limited).is_empty());
    assert!(query(&db, limited).is_empty());
}

#[test]
fn deriving_filters_comes_to_an_end() {
    let db = TestDb::new("derived_ends");
    db.sql(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, f DOUBLE);
         CREATE TABLE b (id BIGINT PRIMARY KEY, f DOUBLE);
         CREATE TABLE c (id BIGINT PRIMARY KEY, f DOUBLE);
         INSERT INTO a VALUES (1, CAST('NaN' AS DOUBLE)), (2, 0.0), (3, -0.0), (4, NULL), (5, 5.0);
         INSERT INTO b SELECT * FROM a; INSERT INTO c SELECT * FROM a;",
    );
    let circle = "a JOIN b ON a.f = b.f JOIN c ON b.f = c.f AND c.f = a.f";
    for filter in [
        "a.f = CAST('NaN' AS DOUBLE)",
        "a.f >= CAST('NaN' AS DOUBLE) AND b.f IN (CAST('NaN' AS DOUBLE), 0.0)",
        "a.f = 0.0",
        "b.f = -0.0",
        "a.f < 1.0 AND b.f < 1.0 AND c.f > -1.0",
        // Nothing is both.
        "a.f = 5.0 AND b.f = 0.0",
        "a.f = 5.0 AND c.f < 0.0 AND b.f > 7.0",
    ] {
        let sql = format!("SELECT a.id, b.id, c.id FROM {circle} WHERE {filter}");
        let mut session = session(&db);
        let (with, without) = (
            run(&mut session, &sql, true),
            run(&mut session, &sql, false),
        );
        assert_eq!(bag(with), bag(without), "{sql}");
        assert!(!derived(&logical(&db, &sql)).is_empty(), "{sql}");
    }
    // The same with parameters.
    for (filter, rows) in [
        ("a.f = $1", 1),
        ("b.f >= $1 AND a.f IN ($1, 0.0)", 1),
        ("c.f <= $1", 4),
    ] {
        let sql = format!("SELECT a.id FROM {circle} WHERE {filter}");
        session(&db)
            .create_in_memory_view_params(
                "v",
                &sql,
                &[Value::Float64(f64::NAN)],
                InMemoryViewOptions::default(),
            )
            .unwrap();
        assert_eq!(query(&db, "SELECT * FROM v").len(), rows, "{filter}");
        db.sql("DROP MATERIALIZED VIEW v");
    }
}

#[test]
fn a_join_still_looks_up_rows_by_their_key() {
    let db = tasks("derived_lookup");
    for from in [
        "tasks t JOIN lists l ON l.id = t.list",
        "lists l JOIN tasks t ON l.id = t.list",
    ] {
        // With all tasks of 50 lists, a hash join would be cheaper.
        for filter in [
            "t.list < 50 AND t.id = 7",
            "l.id < 50 AND t.id = 7",
            "t.list = 7",
            "l.id = 7",
        ] {
            let sql = format!("SELECT t.title, l.name FROM {from} WHERE {filter}");
            let plan = session(&db).prepare(&sql).unwrap().plan().explain();
            assert!(plan.contains("IndexNestedLoopJoin"), "{sql}\n{plan}");
        }
    }
}

#[test]
fn a_derived_filter_changes_the_estimate_of_a_scan_and_not_of_a_join() {
    let db = tasks("derived_estimate");
    let sql = "SELECT t.id FROM tasks t JOIN lists l ON l.id = t.list WHERE";
    let plan = logical(&db, &format!("{sql} t.list = 7"));
    let of = |node: &str| -> f64 {
        let line = plan.lines().find(|line| line.contains(node)).unwrap();
        let number = line.split_once("est_rows=").unwrap().1;
        number.trim_end_matches(']').parse().unwrap()
    };
    // One list has this key, but each task of it is in the result.
    assert_eq!(of("table=lists"), 1.0, "{plan}");
    assert_eq!(of("Join"), of("table=tasks"), "{plan}");
}

/// `NaN` and `-NaN` are different values, so what holds for one branch of a union does not hold for
/// the other.
#[test]
fn a_union_of_both_signs_of_nan_keeps_the_rows_of_both() {
    let db = TestDb::new("derived_nan");
    for (table, data_type) in [("d", "DOUBLE"), ("r", "REAL")] {
        let [plus, minus] = ["NaN", "-NaN"].map(|value| format!("CAST('{value}' AS {data_type})"));
        for side in ["a", "b"] {
            db.sql(&format!(
                "CREATE TABLE {table}{side} (id BIGINT PRIMARY KEY, f {data_type});
                 INSERT INTO {table}{side} VALUES (1, {plus}), (2, {minus});"
            ));
        }
        let mut session = session(&db);
        for (first, second, rows) in [
            (&plus, &minus, 2),
            (&minus, &plus, 2),
            (&plus, &plus, 2),
            (&minus, &minus, 2),
        ] {
            let sql = format!(
                "SELECT u.id, b.id FROM (SELECT * FROM {table}a WHERE f = {first} UNION ALL
                                         SELECT * FROM {table}a WHERE f = {second}) u
                 JOIN {table}b b ON b.f = u.f"
            );
            let with = run(&mut session, &sql, true);
            assert_eq!(with.len(), rows, "{sql}\n{}", logical(&db, &sql));
            assert_eq!(bag(with), bag(run(&mut session, &sql, false)), "{sql}");
            // The same filter in both branches still holds for the other table.
            let tables = tables_with_derived(&db, &sql);
            assert_eq!(!tables.is_empty(), first == second, "{sql}: {tables:?}");
            let view = (db.create_in_memory_view("v", &sql, ViewRefreshMode::Sync, None)).unwrap();
            assert_eq!(view.materialize_rows().unwrap().len(), rows, "{sql}");
            drop(view);
            db.sql("DROP MATERIALIZED VIEW v");
        }
    }
}

/// Queries of up to four tables with filters on their keys, and the values where equality is not
/// obvious. `FDB_JOIN_STEPS` is the number of queries of each thread, and `FDB_JOIN_SEED` the first seed.
#[test]
fn random_joins_with_filters_on_keys_give_the_same_rows_with_every_plan_and_as_views() {
    let number = |name: &str, default: u64| -> u64 {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let (seed, steps) = (number("FDB_JOIN_SEED", 0), number("FDB_JOIN_STEPS", 60));
    std::thread::scope(|scope| {
        for seed in seed..seed + 4 {
            scope.spawn(move || random_joins(seed, steps as usize));
        }
    });
}

fn random_joins(seed: u64, steps: usize) {
    let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let db = TestDb::new(&format!("derived_random_{seed}"));
    let columns = ["b", "i", "f", "s"];
    let value = |rng: &mut Rng, column: &str| -> String {
        if rng.below(8) == 0 {
            return "NULL".into();
        }
        match column {
            "f" => rng
                .pick(&[
                    "0.0",
                    "-0.0",
                    "1.0",
                    "2.0",
                    "CAST('NaN' AS DOUBLE)",
                    "CAST('-NaN' AS DOUBLE)",
                ])
                .into(),
            "s" => rng.pick(&["''", "'a'", "'b'"]).into(),
            _ => rng.below(4).to_string(),
        }
    };
    let row = |rng: &mut Rng, id: usize| {
        let values: Vec<_> = columns.iter().map(|c| value(rng, c)).collect();
        format!("({id}, {})", values.join(", "))
    };
    let mut next = 0;
    let mut present: [Vec<usize>; 4] = Default::default();
    for (table, ids) in present.iter_mut().enumerate() {
        db.sql(&format!(
            "CREATE TABLE r{table} (id BIGINT PRIMARY KEY, b BIGINT, i INT, f DOUBLE, s VARCHAR)"
        ));
        for _ in 0..10 {
            next += 1;
            ids.push(next);
            db.sql(&format!(
                "INSERT INTO r{table} VALUES {}",
                row(&mut rng, next)
            ));
        }
    }
    db.sql("CREATE INDEX r0b ON r0 (b); CREATE INDEX r1f ON r1 (f); CREATE INDEX r2s ON r2 (s, b)");
    let mut session = session(&db);
    let (mut with_derived, mut with_params, mut views) = (0, 0, 0);
    for _ in 0..steps {
        let tables = 2 + rng.below(3);
        let mut from = "r0 t0".to_string();
        for t in 1..tables {
            let kind = rng.pick(&[
                "JOIN",
                "JOIN",
                "JOIN",
                "LEFT JOIN",
                "RIGHT JOIN",
                "FULL JOIN",
            ]);
            let (other, column) = (rng.below(t), rng.pick(&columns));
            // Sometimes with keys of different types.
            let partner = match column {
                "b" | "i" | "f" if rng.below(4) == 0 => rng.pick(&["b", "i", "f"]),
                same => same,
            };
            let op = match kind {
                "JOIN" => rng.pick(&["=", "=", "=", "IS NOT DISTINCT FROM"]),
                _ => "=",
            };
            let source = match rng.below(6) {
                0 => format!("(SELECT DISTINCT id, b, i, f, s FROM r{t}) t{t}"),
                1 => {
                    format!("(SELECT MIN(id) AS id, b, i, f, s FROM r{t} GROUP BY b, i, f, s) t{t}")
                }
                2 => format!("(SELECT * FROM r{t} UNION ALL SELECT * FROM r3) t{t}"),
                _ => format!("r{t} t{t}"),
            };
            from += &format!(" {kind} {source} ON t{other}.{column} {op} t{t}.{partner}");
            if rng.below(4) == 0 {
                from += &format!(" AND t{t}.{column} = {}", value(&mut rng, column));
            }
        }
        // The same filters with parameters instead of their values.
        let (mut filters, mut param_filters, mut params) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..1 + rng.below(3) {
            let (t, column) = (rng.below(tables), rng.pick(&columns));
            let (a, b) = (value(&mut rng, column), value(&mut rng, column));
            let column = format!("t{t}.{column}");
            let kind = rng.below(7);
            let filter = |a: &str, b: &str| match kind {
                0 | 1 => format!("{column} = {a}"),
                2 => format!("{column} >= {a}"),
                3 => format!("{column} IN ({a}, {b})"),
                4 => format!("{column} BETWEEN {a} AND {b}"),
                5 => format!("({column} < {a} OR {column} = {b})"),
                _ => format!("{column} IS NOT DISTINCT FROM {a}"),
            };
            filters.push(filter(&a, &b));
            let [a, b] = [a, b].map(|value| {
                let value = query(&db, &format!("SELECT {value}")).remove(0).remove(0);
                params.push(value);
                format!("${}", params.len())
            });
            param_filters.push(filter(&a, &b));
        }
        if rng.below(3) == 0 {
            let (t, column) = (rng.below(tables), rng.pick(&columns));
            let not = rng.pick(&["", "NOT "]);
            let filter = match rng.below(2) {
                0 => format!("t{t}.{column} {not}IN (SELECT {column} FROM r3)"),
                _ => format!("{not}EXISTS (SELECT 1 FROM r3 z WHERE z.{column} = t{t}.{column})"),
            };
            param_filters.push(filter.clone());
            filters.push(filter);
        }
        let ids: Vec<_> = (0..tables).map(|t| format!("t{t}.id AS c{t}")).collect();
        let [sql, param_sql] = [filters, param_filters].map(|filters| {
            let (ids, filters) = (ids.join(", "), filters.join(" AND "));
            format!("SELECT {ids} FROM {from} WHERE {filters}")
        });
        let expected = bag(run(&mut session, &sql, false));
        assert_eq!(bag(run(&mut session, &sql, true)), expected, "{sql}");
        with_derived += usize::from(!derived(&logical(&db, &sql)).is_empty());
        let statement = session.prepare(&param_sql).unwrap();
        for result in [
            session.execute_prepared(&statement, &params),
            session.execute_params(&param_sql, &params),
        ] {
            let SqlResult::Query { rows, .. } = result.unwrap() else {
                panic!("{param_sql}")
            };
            assert_eq!(bag(rows), expected, "{param_sql}: {params:?}");
        }
        with_params += usize::from(!derived(&logical(&db, &param_sql)).is_empty());

        let view = match db.create_in_memory_view("v", &sql, ViewRefreshMode::Sync, None) {
            Ok(view) => view,
            Err(Error::ViewNotIncremental(_)) => continue,
            Err(error) => panic!("{sql}: {error}"),
        };
        views += 1;
        for _ in 0..4 {
            assert_eq!(
                bag(view.materialize_rows().unwrap()),
                bag(run(&mut session, &sql, false)),
                "{sql}"
            );
            let table = rng.below(4);
            let column = rng.pick(&columns);
            // The tables stay small. Many rows have the same key, so joins grow quickly.
            let rows = &mut present[table];
            let full = rows.len() > 12;
            db.sql(&match rng.below(3) {
                0 if full => {
                    let id = rows.swap_remove(rng.below(rows.len()));
                    format!("DELETE FROM r{table} WHERE id = {id}")
                }
                0 | 1 if !full => {
                    next += 1;
                    rows.push(next);
                    format!("INSERT INTO r{table} VALUES {}", row(&mut rng, next))
                }
                _ => format!(
                    "UPDATE r{table} SET {column} = {} WHERE id % 5 = {}",
                    value(&mut rng, column),
                    rng.below(5)
                ),
            });
        }
        drop(view);
        db.sql("DROP MATERIALIZED VIEW v");
    }
    // Otherwise this test says little.
    assert!(with_derived * 4 > steps, "{with_derived} of {steps}");
    assert!(with_params * 5 > steps, "{with_params} of {steps}");
    assert!(views * 2 > steps, "{views} of {steps}");
}
