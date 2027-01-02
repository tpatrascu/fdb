//! Prepared statements while indexes and other objects come and go, and while tables change.

use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, PreparedStatement, SqlResult, SqlSession, Value};

struct TestDb {
    dir: PathBuf,
    db: Arc<Database>,
}

impl TestDb {
    fn new(name: &str) -> Self {
        let name = format!("fdb_prepared_{name}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        Self { dir, db }
    }

    fn session(&self) -> SqlSession {
        SqlSession::new(Arc::clone(&self.db))
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The rows, or the number of changed rows, without an order.
fn run(s: &mut SqlSession, stmt: &PreparedStatement, params: &[i64]) -> Vec<Vec<i64>> {
    let params: Vec<_> = params.iter().map(|&n| Value::Int64(n)).collect();
    let mut rows = match s.execute_prepared(stmt, &params).unwrap() {
        SqlResult::Query { rows, .. } => rows,
        SqlResult::Mutation { rows_affected } => vec![vec![Value::Int64(rows_affected as i64)]],
        other => panic!("{other:?}"),
    }
    .into_iter()
    .map(|row| {
        let numbers = row.into_iter().map(|value| match value {
            Value::Int64(n) => n,
            other => panic!("{other:?}"),
        });
        numbers.collect()
    })
    .collect::<Vec<Vec<_>>>();
    rows.sort();
    rows
}

#[test]
fn distinct_is_correct_after_its_unique_index_is_dropped() {
    for temp in ["", "TEMP "] {
        for (n, before) in ["", "TRUNCATE d; INSERT INTO d VALUES (1, 7), (2, 7);"]
            .into_iter()
            .enumerate()
        {
            let db = TestDb::new(&format!("distinct_{n}{}", temp.len()));
            let mut s = db.session();
            s.execute_batch(&format!(
                "CREATE {temp}TABLE d (k BIGINT NOT NULL, v BIGINT);
                 CREATE UNIQUE INDEX d_k ON d (k);
                 INSERT INTO d VALUES (1, 7), (2, 7);"
            ))
            .unwrap();
            let distinct = s.prepare("SELECT DISTINCT k FROM d WHERE v = $1").unwrap();
            let clone = distinct.clone();
            // The plan relies on the index, and does not read it.
            let plan = distinct.plan().explain();
            assert!(
                !plan.contains("Distinct") && !plan.contains("d_k"),
                "{plan}"
            );
            assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
            let change = format!("{before} DROP INDEX d_k; INSERT INTO d VALUES (1, 7);");
            if temp.is_empty() {
                db.session().execute_batch(&change).unwrap();
            } else {
                s.execute_batch(&change).unwrap();
            }
            let stream = s.execute_prepared_stream(&distinct, &[Value::Int64(7)]);
            let rows: usize = stream.unwrap().map(|batch| batch.unwrap().num_rows()).sum();
            assert_eq!(rows, 2);
            assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
            assert!(Arc::ptr_eq(&distinct.plan(), &clone.plan()));
            drop(s);
            db.close();
        }
    }
}

#[test]
fn a_statement_uses_a_new_index_and_goes_on_without_a_dropped_one() {
    for temp in ["", "TEMP "] {
        let db = TestDb::new(&format!("new_index{}", temp.len()));
        let mut s = db.session();
        s.execute_batch(&format!(
            "CREATE {temp}TABLE t (id BIGINT, other BIGINT, votes BIGINT);
             CREATE {temp}TABLE u (id BIGINT);
             INSERT INTO t SELECT g, g % 500, 0 FROM generate_series(1, 5000) AS g;
             INSERT INTO u VALUES (3), (4);"
        ))
        .unwrap();
        let statements = [
            (
                "SELECT id FROM t WHERE other = $1 AND id < 600",
                vec![vec![3], vec![503]],
            ),
            (
                "UPDATE t SET votes = votes + 1 WHERE other = $1",
                vec![vec![10]],
            ),
            (
                "DELETE FROM t WHERE other = $1 AND votes < 0",
                vec![vec![0]],
            ),
            (
                "SELECT COUNT(*) FROM u JOIN t ON t.other = u.id WHERE u.id = $1",
                vec![vec![10]],
            ),
        ];
        let prepared = statements.map(|(sql, rows)| (s.prepare(sql).unwrap(), rows));
        let check = |s: &mut SqlSession, with_index: bool| {
            for (statement, rows) in &prepared {
                assert_eq!(&run(s, statement, &[3]), rows);
                let plan = statement.plan().explain();
                assert_eq!(plan.contains("t_other"), with_index, "{plan}");
            }
        };
        check(&mut s, false);
        s.execute("CREATE INDEX t_other ON t (other)").unwrap();
        check(&mut s, true);
        s.execute("DROP INDEX t_other").unwrap();
        check(&mut s, false);
        s.execute("CREATE UNIQUE INDEX t_other ON t (other, id)")
            .unwrap();
        check(&mut s, true);
        if !temp.is_empty() {
            // A rollback brings an index back, or takes it away.
            s.execute("BEGIN").unwrap();
            s.execute("DROP INDEX t_other").unwrap();
            check(&mut s, false);
            s.execute("ROLLBACK").unwrap();
            check(&mut s, true);
        }
        drop(s);
        db.close();
    }
}

/// Neither the table of a view nor that of a trigger is named in the statement.
#[test]
fn writes_through_views_and_triggers_use_the_first_index_of_a_table() {
    let db = TestDb::new("first_index");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT, v BIGINT);
         INSERT INTO t SELECT g, 0 FROM generate_series(1, 5000) AS g;
         CREATE VIEW plain AS SELECT id, v FROM t;
         CREATE TABLE log (id BIGINT);
         CREATE VIEW entries AS SELECT id FROM log;
         CREATE TRIGGER count INSTEAD OF INSERT ON entries FOR EACH ROW BEGIN
             UPDATE t SET v = v + 1 WHERE id = NEW.id; END",
    )
    .unwrap();
    let statements = [
        "UPDATE plain SET v = v + 1 WHERE id = $1",
        "DELETE FROM plain WHERE id = $1 AND v < 0",
        "INSERT INTO entries VALUES ($1)",
    ]
    .map(|sql| s.prepare(sql).unwrap());
    let check = |s: &mut SqlSession, with_index: bool| {
        for statement in &statements {
            run(s, statement, &[3]);
            let plan = statement.plan().explain();
            assert_eq!(plan.contains("t_id"), with_index, "{plan}");
        }
    };
    check(&mut s, false);
    s.execute("CREATE INDEX t_id ON t (id)").unwrap();
    check(&mut s, true);
    s.execute("DROP INDEX t_id").unwrap();
    check(&mut s, false);
    let read = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
    assert_eq!(run(&mut s, &read, &[3]), [[6]]);
    drop(s);
    db.close();
}

#[test]
fn a_transaction_goes_on_without_an_index_that_others_dropped() {
    let db = TestDb::new("open_transaction");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE d (k BIGINT NOT NULL, v BIGINT); CREATE UNIQUE INDEX d_k ON d (k);
         INSERT INTO d VALUES (1, 7), (2, 7);",
    )
    .unwrap();
    let distinct = s.prepare("SELECT DISTINCT k FROM d WHERE v = $1").unwrap();
    let by_key = s.prepare("SELECT v FROM d WHERE k = $1").unwrap();
    s.execute("BEGIN").unwrap();
    assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
    assert_eq!(run(&mut s, &by_key, &[1]), [[7]]);
    db.session()
        .execute_batch("DROP INDEX d_k; INSERT INTO d VALUES (2, 7)")
        .unwrap();
    // Its own duplicate, which the index would have refused.
    s.execute("INSERT INTO d VALUES (1, 7)").unwrap();
    assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
    assert_eq!(run(&mut s, &by_key, &[1]), [[7], [7]]);
    assert_eq!(run(&mut s, &by_key, &[2]), [[7]]);
    s.execute("COMMIT").unwrap();
    assert_eq!(run(&mut s, &by_key, &[2]), [[7], [7]]);
    drop(s);
    db.close();
}

/// Every change comes together with one of an index, so that the statement would be planned again.
#[test]
fn errors_for_other_changes_stay() {
    // The user, the statement, and what changes. `#` stands for a new number.
    let cases = [
        (
            None,
            "SELECT * FROM t WHERE v = 10",
            "ALTER TABLE t ADD COLUMN c# BIGINT",
        ),
        (
            None,
            "SELECT id FROM plain WHERE v = 10",
            "DROP VIEW plain; CREATE VIEW plain AS SELECT id, v FROM t",
        ),
        (
            None,
            "SELECT t.id FROM t JOIN sums ON sums.id = t.id WHERE t.v = 10",
            "DROP MATERIALIZED VIEW sums;
             CREATE MATERIALIZED VIEW sums AS SELECT id, COUNT(*) AS n FROM t GROUP BY id",
        ),
        (
            None,
            "UPDATE plain SET v = v WHERE v = 10",
            "CREATE TRIGGER plain_# INSTEAD OF UPDATE ON plain FOR EACH ROW BEGIN
                 UPDATE t SET v = NEW.v WHERE id = OLD.id; END",
        ),
        (
            Some("app"),
            "SELECT id FROM t WHERE v = 10",
            "REVOKE SELECT ON t FROM app; GRANT SELECT ON t TO app",
        ),
    ];
    let db = TestDb::new("other_changes");
    let mut host = db.session();
    host.execute_batch(
        "CREATE TABLE t (id BIGINT, v BIGINT);
         INSERT INTO t VALUES (1, 10), (2, 20);
         CREATE VIEW plain AS SELECT id, v FROM t;
         CREATE MATERIALIZED VIEW sums AS SELECT id, COUNT(*) AS n FROM t GROUP BY id;
         CREATE USER app;
         GRANT SELECT ON t TO app;",
    )
    .unwrap();
    for (n, (user, sql, change)) in cases.into_iter().enumerate() {
        for (m, index) in ["CREATE INDEX t_v ON t (v)", "DROP INDEX t_v"]
            .into_iter()
            .enumerate()
        {
            if m == 1 && change.contains("TRIGGER") {
                host.execute(index).unwrap();
                continue;
            }
            let mut s = db.session();
            s.set_user(user).unwrap();
            let stmt = s.prepare(sql).unwrap();
            s.execute_prepared(&stmt, &[]).unwrap();
            host.execute(index).unwrap();
            host.execute_batch(&change.replace('#', &format!("{n}{m}")))
                .unwrap();
            let table = db.db.table_id("t").unwrap();
            db.db.refresh_statistics(table).unwrap();
            let error = s.execute_prepared(&stmt, &[]).unwrap_err();
            let expected = match user {
                Some(_) => matches!(error, Error::RightsChanged(_)),
                None => matches!(error, Error::StatementInvalidated(_)),
            };
            assert!(expected, "{sql}, {change}: {error:?}");
        }
    }
    drop(host);
    db.close();
}

#[test]
fn clones_and_sessions_share_the_new_plan() {
    let db = TestDb::new("shared");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT, v BIGINT);
         INSERT INTO t SELECT g, g FROM generate_series(1, 1000) AS g;",
    )
    .unwrap();
    let stmt = s.prepare("SELECT id FROM t WHERE v = $1").unwrap();
    let clone = stmt.clone();
    s.execute("CREATE INDEX t_v ON t (v)").unwrap();
    assert_eq!(run(&mut db.session(), &clone, &[5]), [[5]]);
    let plan = stmt.plan();
    assert!(plan.explain().contains("t_v"));
    assert_eq!(run(&mut s, &stmt, &[6]), [[6]]);
    assert!(Arc::ptr_eq(&plan, &stmt.plan()));
    // An index of another table changes nothing.
    s.execute_batch("CREATE TABLE u (id BIGINT); CREATE INDEX u_id ON u (id)")
        .unwrap();
    assert_eq!(run(&mut s, &stmt, &[7]), [[7]]);
    assert!(Arc::ptr_eq(&plan, &stmt.plan()));
    drop(s);
    db.close();
}

/// `tasks` with the given rows added. Nine of ten have the state 1, and a list has 20.
fn add_tasks(s: &mut SqlSession, from: i64, to: i64) {
    s.execute(&format!(
        "INSERT INTO tasks SELECT g % 10, g, CASE WHEN g % 10 = 3 THEN 2 ELSE 1 END, g / 20, g % 1000
         FROM generate_series({from}, {to}) AS g"
    ))
    .unwrap();
}

/// FI-52: the plan is always that of a statement prepared at that moment. Without a new plan, these
/// would go on reading most of the table.
#[test]
fn statements_follow_a_table_that_grows() {
    for temp in ["", "TEMP "] {
        let db = TestDb::new(&format!("grows{}", temp.len()));
        let mut s = db.session();
        s.execute_batch(&format!(
            "CREATE {temp}TABLE tasks (space BIGINT, id BIGINT, state BIGINT, list BIGINT, votes BIGINT,
                                       PRIMARY KEY (space, id));
             CREATE INDEX tasks_state ON tasks (state);
             CREATE INDEX tasks_list ON tasks (list);"
        ))
        .unwrap();
        let cases = [
            ("SELECT id FROM tasks WHERE state = $1 AND list = $2", 1, 3),
            (
                "SELECT id FROM tasks WHERE state = $1 AND votes > $2",
                2,
                990,
            ),
            (
                "SELECT SUM(votes) FROM tasks WHERE state = $1 AND votes >= $2",
                2,
                0,
            ),
            (
                "UPDATE tasks SET votes = votes WHERE state = $1 AND list = $2",
                1,
                3,
            ),
            (
                "DELETE FROM tasks WHERE state = $1 AND list = $2 AND votes < 0",
                1,
                3,
            ),
        ];
        let early = cases.map(|(sql, a, b)| (sql, s.prepare(sql).unwrap(), [a, b]));
        let mut rows = 0;
        // Nobody refreshes a temporary table, and up to 128 rows count as few.
        let sizes = [100, 400, 1600, 6400, 25_600, 100_000];
        for &size in &sizes[usize::from(!temp.is_empty())..] {
            add_tasks(&mut s, rows + 1, size);
            rows = size;
            if temp.is_empty() {
                let table = db.db.table_id("tasks").unwrap();
                db.db.refresh_statistics(table).unwrap();
            }
            for (sql, early, params) in &early {
                let expected = {
                    let new = s.prepare(sql).unwrap();
                    let rows = run(&mut s, &new, params);
                    (new.plan().explain(), rows, s.last_exec_stats().rows_scanned)
                };
                let found = run(&mut s, early, params);
                let scanned = s.last_exec_stats().rows_scanned;
                let found = (early.plan().explain(), found, scanned);
                assert_eq!(found, expected, "{size} rows: {sql}");
            }
        }
        let plan = early[0].1.plan().explain();
        assert!(plan.contains("tasks_list"), "{plan}");
        let renewed = db.db.stats().statistics;
        assert_eq!(renewed.plans_renewed_for_indexes, 0);
        assert!(
            (5..=60).contains(&renewed.plans_renewed_for_data),
            "{renewed:?}"
        );
        drop(s);
        db.close();
    }
}

/// An index is useless while all rows have the same value.
#[test]
fn a_statement_follows_an_update_of_all_rows() {
    let db = TestDb::new("other_values");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, w BIGINT);
         INSERT INTO t SELECT g, 5, g FROM generate_series(1, 20000) AS g;
         CREATE INDEX t_v ON t (v);",
    )
    .unwrap();
    let by_v = s.prepare("SELECT w FROM t WHERE v = $1").unwrap();
    let plan = by_v.plan().explain();
    assert!(!plan.contains("IndexScan"), "{plan}");
    s.execute("UPDATE t SET v = id").unwrap();
    s.execute("VACUUM t").unwrap();
    db.db
        .refresh_statistics(db.db.table_id("t").unwrap())
        .unwrap();
    assert_eq!(run(&mut s, &by_v, &[77]), [[77]]);
    let plan = by_v.plan().explain();
    assert!(plan.contains("IndexScan"), "{plan}");
    assert!(s.last_exec_stats().rows_scanned <= 2);
    drop(s);
    db.close();
}

#[test]
fn a_growing_table_gives_one_plan_for_each_doubling_at_most() {
    let db = TestDb::new("doublings");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
         CREATE TABLE u (v BIGINT); INSERT INTO u VALUES (1), (2);",
    )
    .unwrap();
    let insert = s.prepare("INSERT INTO t VALUES ($1, $2)").unwrap();
    let read = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
    let recursive = s.prepare(
        "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT) UNION SELECT t.v FROM t JOIN r ON t.id = r.n) SELECT n FROM r",
    )
    .unwrap();
    let first = insert.plan();
    let (mut plans, mut recursive_plans) = (0, 0);
    let (mut last, mut last_recursive) = (read.plan(), recursive.plan());
    s.execute("BEGIN").unwrap();
    for id in 0..5000 {
        run(&mut s, &insert, &[id, id % 7]);
        assert_eq!(run(&mut s, &read, &[id]), [[id % 7]]);
        if !Arc::ptr_eq(&last, &read.plan()) {
            last = read.plan();
            plans += 1;
        }
        if id % 100 == 0 {
            run(&mut s, &recursive, &[id]);
            if !Arc::ptr_eq(&last_recursive, &recursive.plan()) {
                last_recursive = recursive.plan();
                recursive_plans += 1;
            }
        }
    }
    s.execute("COMMIT").unwrap();
    // The thread can be late, but does not give two editions for one doubling.
    assert!((1..=8).contains(&plans), "{plans}");
    assert!((1..=8).contains(&recursive_plans), "{recursive_plans}");
    // Other data cannot change this one.
    assert!(Arc::ptr_eq(&insert.plan(), &first));
    let renewed = db.db.stats().statistics.plans_renewed_for_data;
    assert_eq!(renewed, plans + recursive_plans);
    drop(s);
    db.close();
}

/// FI-52 for joins: from empty tables to 100,000 tasks, 5,000 lists and 33,000 notes, the plan is
/// always that of a statement prepared at that moment.
#[test]
fn joins_follow_tables_that_grow() {
    let db = TestDb::new("joins");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE lists (id BIGINT PRIMARY KEY, owner BIGINT);
         CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT, state BIGINT);
         CREATE TABLE notes (id BIGINT PRIMARY KEY, task BIGINT);
         CREATE INDEX lists_owner ON lists (owner);
         CREATE INDEX tasks_list ON tasks (list);
         CREATE INDEX tasks_state ON tasks (state);
         CREATE INDEX notes_task ON notes (task);
         CREATE MATERIALIZED VIEW open AS SELECT id AS task FROM tasks WHERE state = 2;",
    )
    .unwrap();
    let cases = [
        (
            "SELECT t.id FROM lists l JOIN tasks t ON t.list = l.id WHERE l.owner = $1 AND t.state = $2",
            vec![7, 1],
        ),
        (
            "SELECT t.id, n.id FROM tasks t JOIN notes n ON n.task = t.id WHERE t.list = $1",
            vec![3],
        ),
        (
            "SELECT t.id, n.id FROM lists l JOIN tasks t ON t.list = l.id JOIN notes n ON n.task = t.id WHERE l.owner = $1",
            vec![7],
        ),
        (
            "SELECT t.id FROM tasks t WHERE t.state = $1 AND EXISTS (SELECT 1 FROM notes n WHERE n.task = t.id)",
            vec![2],
        ),
        (
            "SELECT l.owner, COUNT(*) FROM lists l JOIN tasks t ON t.list = l.id GROUP BY l.owner",
            vec![],
        ),
        (
            "SELECT t.id FROM open JOIN tasks t ON t.id = open.task WHERE t.list = $1",
            vec![3],
        ),
        // Recursions too, also if two tables are joined in each step.
        (
            "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT) UNION SELECT t.list FROM r JOIN tasks t ON t.id = r.n)
             SELECT r.n, l.owner FROM r JOIN lists l ON l.id = r.n",
            vec![399],
        ),
        (
            "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT)
                 UNION SELECT l.id FROM r JOIN tasks t ON t.id = r.n JOIN lists l ON l.id = t.list)
             SELECT n FROM r",
            vec![399],
        ),
    ];
    let early = cases.map(|(sql, params)| (sql, s.prepare(sql).unwrap(), params));
    let first = early.each_ref().map(|(_, statement, _)| statement.plan());
    let mut tasks = 0;
    for size in [400, 1600, 6400, 25_600, 100_000] {
        s.execute_batch(&format!(
            "INSERT INTO lists SELECT i, i % 500 FROM generate_series({} + 1, {}) AS g(i);
             INSERT INTO tasks SELECT i, i / 20, CASE WHEN i % 50 = 3 THEN 2 ELSE 1 END
                 FROM generate_series({tasks} + 1, {size}) AS g(i);
             INSERT INTO notes SELECT i, i * 3 FROM generate_series({tasks} / 3 + 1, {size} / 3) AS g(i);",
            tasks / 20,
            size / 20,
        ))
        .unwrap();
        tasks = size;
        for table in ["lists", "tasks", "notes"] {
            let id = db.db.table_id(table).unwrap();
            db.db.refresh_statistics(id).unwrap();
        }
        for (sql, early, params) in &early {
            let expected = {
                let new = s.prepare(sql).unwrap();
                let rows = run(&mut s, &new, params);
                (new.plan().explain(), rows, s.last_exec_stats().rows_scanned)
            };
            let found = run(&mut s, early, params);
            let scanned = s.last_exec_stats().rows_scanned;
            let found = (early.plan().explain(), found, scanned);
            assert_eq!(found, expected, "{size} tasks: {sql}");
        }
    }
    for ((sql, statement, _), first) in early.iter().zip(&first) {
        assert!(!Arc::ptr_eq(&statement.plan(), first), "{sql}");
    }
    // Tasks of one list: no table is read as a whole.
    run(&mut s, &early[0].1, &[7, 1]);
    assert!(s.last_exec_stats().rows_scanned < 1000);
    drop((early, first, s));
    db.close();
}

/// Views have no edition, so a plan remembers how many rows they had.
#[test]
fn a_join_follows_the_rows_of_a_view() {
    let db = TestDb::new("view_rows");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
         CREATE TABLE source (id BIGINT PRIMARY KEY);
         INSERT INTO t SELECT i, i FROM generate_series(1, 20000) AS g(i);
         INSERT INTO source SELECT i FROM generate_series(1, 100) AS g(i);
         CREATE MATERIALIZED VIEW picked AS SELECT id FROM source;",
    )
    .unwrap();
    db.db
        .refresh_statistics(db.db.table_id("t").unwrap())
        .unwrap();
    let join = s
        .prepare("SELECT t.v FROM picked p JOIN t ON t.id = p.id")
        .unwrap();
    let small = join.plan();
    assert_eq!(run(&mut s, &join, &[]).len(), 100);
    assert!(Arc::ptr_eq(&small, &join.plan()));
    assert!(
        small.explain().contains("IndexNestedLoopJoin"),
        "{}",
        small.explain()
    );
    // Only the view has another size: `t` stays as it is.
    s.execute("INSERT INTO source SELECT i FROM generate_series(101, 20000) AS g(i)")
        .unwrap();
    assert_eq!(run(&mut s, &join, &[]).len(), 20_000);
    let large = join.plan();
    assert!(
        !large.explain().contains("IndexNestedLoopJoin"),
        "{}",
        large.explain()
    );
    // It is not planned again without a reason.
    assert_eq!(run(&mut s, &join, &[]).len(), 20_000);
    assert!(Arc::ptr_eq(&large, &join.plan()));
    // A smaller view has to wait.
    s.execute("DELETE FROM source WHERE id > 100").unwrap();
    assert_eq!(run(&mut s, &join, &[]).len(), 100);
    assert!(Arc::ptr_eq(&large, &join.plan()));
    drop((small, large, join, s));
    db.close();
}

/// ST-13: customer 1 has 20,000 orders, all others about 5.
fn orders_of_customers(name: &str) -> TestDb {
    let db = TestDb::new(name);
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR);
         CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, day BIGINT);
         CREATE TABLE items (id BIGINT PRIMARY KEY, order_id BIGINT, quantity BIGINT);
         INSERT INTO customers SELECT i, 'c' || i FROM generate_series(1, 4000) AS g(i);
         INSERT INTO orders SELECT i, CASE WHEN i <= 20000 THEN 1 ELSE 2 + i % 3999 END, i % 1000
             FROM generate_series(1, 40000) AS g(i);
         INSERT INTO items SELECT i, 1 + i % 40000, i % 9 FROM generate_series(1, 80000) AS g(i);
         CREATE INDEX orders_customer ON orders (customer);
         CREATE INDEX orders_day ON orders (day);
         CREATE INDEX items_order ON items (order_id);",
    )
    .unwrap();
    for table in ["customers", "orders", "items"] {
        db.db
            .refresh_statistics(db.db.table_id(table).unwrap())
            .unwrap();
    }
    db
}

fn sorted(mut rows: Vec<Vec<i64>>) -> Vec<Vec<i64>> {
    rows.sort();
    rows
}

const ITEMS_OF_CUSTOMER: &str =
    "SELECT o.id, i.quantity FROM orders o JOIN items i ON i.order_id = o.id WHERE o.customer = $1";

#[test]
fn a_frequent_value_gets_a_plan_of_its_own() {
    let db = orders_of_customers("frequent");
    let mut s = db.session();
    let items = s.prepare(ITEMS_OF_CUSTOMER).unwrap();
    let usual = items.plan();
    assert!(
        usual.explain().contains("table=items, index=items_order"),
        "{}",
        usual.explain()
    );
    for customer in [2, 3, 4000, 5000] {
        run(&mut s, &items, &[customer]);
    }
    assert!(items.plans_for_other_values().is_empty());

    assert_eq!(run(&mut s, &items, &[1]).len(), 40_000);
    let [other] = &items.plans_for_other_values()[..] else {
        panic!("one more plan");
    };
    assert!(
        !other.explain().contains("index=items_order"),
        "{}",
        other.explain()
    );
    // The key of a join is not the first parameter: a usual customer has few orders.
    let one = "SELECT o.id FROM customers c JOIN orders o ON o.customer = c.id WHERE c.id >= $1 AND c.name = $2";
    let params = [Value::Int64(1), Value::VarChar("c5".into())];
    let plan = s.prepare_for_values(one, &params).unwrap().plan().explain();
    assert!(
        plan.contains("table=orders, index=orders_customer"),
        "{plan}"
    );
    // It is used again, and the usual one stays as it is.
    run(&mut s, &items, &[1]);
    run(&mut s, &items, &[2]);
    assert!(Arc::ptr_eq(other, &items.plans_for_other_values()[0]));
    assert!(Arc::ptr_eq(&usual, &items.plan()));

    // Statements that know their values use them at once. A stream reads all orders of the customer
    // without a look at the index of the items.
    s.execute_params(ITEMS_OF_CUSTOMER, &[Value::Int64(1)])
        .unwrap();
    let as_text = s.last_exec_stats().rows_scanned;
    run(&mut s, &items, &[1]);
    assert_eq!(s.last_exec_stats().rows_scanned, as_text);
    let stream = s
        .execute_prepared_stream(&items, &[Value::Int64(1)])
        .unwrap();
    assert_eq!(
        stream.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
        40_000
    );
    drop((items, usual, s));
    db.close();
}

/// `status` has no index, but the sample knows how frequent each one is. Each gets the plan that is good
/// for it, whichever happens to come first.
#[test]
fn plans_for_frequent_values_do_not_depend_on_which_one_comes_first() {
    let db = TestDb::new("other_parameter");
    let mut s = db.session();
    // Customer 1 has 20,000 orders, of which 20 have the status 0 and the others 1.
    s.execute_batch(
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, status BIGINT);
         CREATE TABLE items (id BIGINT PRIMARY KEY, order_id BIGINT, quantity BIGINT);
         INSERT INTO orders SELECT i, CASE WHEN i <= 20000 THEN 1 ELSE 2 + i % 3999 END,
             CASE WHEN i % 1000 = 0 THEN 0 ELSE 1 END FROM generate_series(1, 40000) AS g(i);
         INSERT INTO items SELECT i, 1 + i % 40000, i % 9 FROM generate_series(1, 80000) AS g(i);
         CREATE INDEX orders_customer ON orders (customer);
         CREATE INDEX items_order ON items (order_id);",
    )
    .unwrap();
    for table in ["orders", "items"] {
        db.db
            .refresh_statistics(db.db.table_id(table).unwrap())
            .unwrap();
    }
    let sql = "SELECT o.id, i.quantity FROM orders o JOIN items i ON i.order_id = o.id
               WHERE o.customer = $1 AND o.status = $2";
    let plans = [[0, 1], [1, 0]].map(|order| {
        let statement = s.prepare(sql).unwrap();
        for status in order {
            let rows = run(&mut s, &statement, &[1, status]);
            assert_eq!(rows.len(), [40, 39_960][status as usize]);
        }
        let plans = statement.plans_for_other_values();
        assert_eq!(plans.len(), 2);
        // That of the rare status first.
        order.map(|status| plans[status as usize].explain())
    });
    assert_eq!(plans[0], plans[1]);
    let [rare, frequent] = &plans[0];
    assert!(rare.contains("index=items_order"), "{rare}");
    assert!(!frequent.contains("index=items_order"), "{frequent}");
    drop(s);
    db.close();
}

/// Every plan returns the right rows for every value, whatever it was made for.
#[test]
fn a_plan_for_one_value_is_right_for_all_others() {
    let db = orders_of_customers("every_value");
    let mut s = db.session();
    let queries = [
        ITEMS_OF_CUSTOMER,
        "SELECT c.name, o.id FROM customers c JOIN orders o ON o.customer = c.id WHERE o.customer = $1",
        "SELECT c.id, COUNT(o.id) FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id >= $1 AND c.id < $1 + 2 GROUP BY c.id",
        "SELECT o.id FROM orders o WHERE o.customer = $1 AND EXISTS (SELECT 1 FROM items i WHERE i.order_id = o.id AND i.quantity = 3)",
    ];
    let values = [
        Value::Int64(1),
        Value::Int64(2),
        Value::Int64(9999),
        Value::Null,
    ];
    for sql in queries {
        let rows = |result: SqlResult| match result {
            SqlResult::Query { mut rows, .. } => {
                rows.sort_by_key(|row| format!("{row:?}"));
                rows
            }
            other => panic!("{other:?}"),
        };
        let expected = values.each_ref().map(|value| {
            let plain = s.prepare_unoptimized(sql).unwrap();
            rows(
                s.execute_prepared(&plain, std::slice::from_ref(value))
                    .unwrap(),
            )
        });
        for planned_for in &values {
            // A statement keeps the plan that it was made with, so this runs it with other values.
            let statement = s
                .prepare_for_values(sql, std::slice::from_ref(planned_for))
                .unwrap();
            for (value, expected) in values.iter().zip(&expected) {
                let found = s.execute_prepared(&statement, std::slice::from_ref(value));
                assert_eq!(
                    &rows(found.unwrap()),
                    expected,
                    "{sql} for {planned_for:?}: {value:?}"
                );
            }
            assert!(statement.plans_for_other_values().is_empty());
        }
    }
    drop(s);
    db.close();
}

#[test]
fn a_statement_has_few_plans_and_loses_them_with_its_tables() {
    let db = TestDb::new("few_plans");
    let mut s = db.session();
    // Value k has 8^k rows or a few more, up to 32,768.
    s.execute_batch(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, x BIGINT, y BIGINT);
         CREATE TABLE b (id BIGINT PRIMARY KEY, a BIGINT);
         CREATE INDEX a_x ON a (x); CREATE INDEX a_y ON a (y);",
    )
    .unwrap();
    let mut first = 1;
    for (x, rows) in [(1, 10), (2, 700), (3, 6000), (4, 48_000)] {
        s.execute(&format!(
            "INSERT INTO a SELECT i, {x}, CASE WHEN i % 100 = 0 THEN i ELSE {x} END FROM generate_series({first}, {}) AS g(i)",
            first + rows - 1
        ))
        .unwrap();
        first += rows;
    }
    // Many values with one row, so that a usual one has few.
    s.execute("INSERT INTO a SELECT i, i, i FROM generate_series(100000, 130000) AS g(i)")
        .unwrap();
    s.execute("INSERT INTO b SELECT i, i * 7 FROM generate_series(1, 5000) AS g(i)")
        .unwrap();
    for table in ["a", "b"] {
        db.db
            .refresh_statistics(db.db.table_id(table).unwrap())
            .unwrap();
    }
    let sql = "SELECT a.id FROM a JOIN b ON b.a = a.id WHERE a.x = $1 AND a.y <= $2";
    let join = s.prepare(sql).unwrap();
    let plain = s.prepare_unoptimized(sql).unwrap();
    let mut without_plan = 0;
    for x in [100_000, 1, 2, 3, 4, 3, 2, 1] {
        for y in [0, 3, 1000, 100_100, 200_000] {
            let plans = join.plans_for_other_values();
            let rows = run(&mut s, &join, &[x, y]);
            assert_eq!(rows, run(&mut s, &plain, &[x, y]), "{x}, {y}");
            let now = join.plans_for_other_values();
            assert!(now.len() <= 4);
            // Nothing makes room for a fifth plan.
            let mut kept = plans.iter().zip(&now);
            assert!(kept.all(|(old, new)| Arc::ptr_eq(old, new)));
            let statement = s.prepare(sql).unwrap();
            run(&mut s, &statement, &[x, y]);
            if let [own] = &statement.plans_for_other_values()[..] {
                without_plan += usize::from(now.iter().all(|plan| plan.explain() != own.explain()));
            }
        }
    }
    assert_eq!(join.plans_for_other_values().len(), 4);
    assert!(without_plan > 0);

    // A new edition replaces the usual plan, and removes the others.
    s.execute("INSERT INTO a SELECT i, i, i FROM generate_series(200000, 400000) AS g(i)")
        .unwrap();
    db.db
        .refresh_statistics(db.db.table_id("a").unwrap())
        .unwrap();
    run(&mut s, &join, &[300_000, 300_000]);
    assert!(join.plans_for_other_values().len() <= 1);
    // So does an index that comes or goes, also one that only such a plan reads.
    run(&mut s, &join, &[4, 200_000]);
    assert!(!join.plans_for_other_values().is_empty());
    let rows = run(&mut s, &join, &[4, 200_000]);
    for index in ["a_x", "a_y"] {
        s.execute(&format!("DROP INDEX {index}")).unwrap();
        assert_eq!(
            sorted(run(&mut s, &join, &[4, 200_000])),
            sorted(rows.clone()),
            "{index}"
        );
        // The sample still knows that the values are frequent, so there can be a plan for them.
        for plan in join.plans_for_other_values() {
            assert!(!plan.explain().contains(&format!("index={index}")));
        }
    }
    drop((join, s));
    db.close();
}

/// Sessions share the plans, but not the rows that they may see.
#[test]
fn plans_for_values_are_right_for_users_and_many_sessions() {
    let db = orders_of_customers("values_of_users");
    let mut host = db.session();
    host.execute_batch(
        "CREATE USER app;
         GRANT SELECT ON orders TO app WHERE day < 500;
         GRANT SELECT ON items TO app;",
    )
    .unwrap();
    let app = || {
        let mut app = db.session();
        app.set_user(Some("app")).unwrap();
        app
    };
    let for_host = host.prepare(ITEMS_OF_CUSTOMER).unwrap();
    let for_app = app().prepare(ITEMS_OF_CUSTOMER).unwrap();
    let plain = host.prepare_unoptimized(ITEMS_OF_CUSTOMER).unwrap();
    let visible = format!("{ITEMS_OF_CUSTOMER} AND o.day < 500");
    let visible = host.prepare_unoptimized(&visible).unwrap();
    let customers = [2, 1, 9999];
    let expected = customers
        .map(|customer| [&plain, &visible].map(|statement| run(&mut host, statement, &[customer])));
    assert!(expected[1][1].len() < expected[1][0].len());
    std::thread::scope(|scope| {
        for thread in 0..8 {
            let (expected, for_host, for_app) = (&expected, &for_host, &for_app);
            let (db, app) = (&db, &app);
            scope.spawn(move || {
                let is_app = thread % 2;
                let mut s = if is_app == 1 { app() } else { db.session() };
                let statement = [for_host, for_app][is_app];
                for i in 0..12 {
                    let customer = (i + thread) % 3;
                    let rows = run(&mut s, statement, &[customers[customer]]);
                    assert_eq!(rows, expected[customer][is_app]);
                }
            });
        }
    });
    for statement in [&for_host, &for_app] {
        assert_eq!(statement.plans_for_other_values().len(), 1);
    }
    drop((host, for_host, for_app, plain, visible));
    db.close();
}

#[test]
fn updates_and_temporary_tables_have_plans_for_values() {
    let db = orders_of_customers("values_of_writes");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TEMP TABLE mine (id BIGINT PRIMARY KEY, customer BIGINT);
         CREATE INDEX mine_customer ON mine (customer);
         INSERT INTO mine SELECT id, customer FROM orders;",
    )
    .unwrap();
    let marks = [
        "UPDATE items SET quantity = quantity + 100 FROM orders o
         WHERE o.id = items.order_id AND o.customer = $1",
        "UPDATE items SET quantity = quantity + 100 FROM mine o
         WHERE o.id = items.order_id AND o.customer = $1",
    ];
    for sql in marks {
        let update = s.prepare(sql).unwrap();
        for (customer, rows) in [(2, 10), (1, 40_000), (1, 40_000), (2, 10)] {
            s.execute("BEGIN").unwrap();
            let changed = run(&mut s, &update, &[customer])[0][0];
            let marked = s.prepare("SELECT COUNT(*) FROM items WHERE quantity >= 100");
            assert_eq!(run(&mut s, &marked.unwrap(), &[]), [[changed]]);
            s.execute("ROLLBACK").unwrap();
            assert_eq!(changed, rows, "{sql}");
            // So many changes can also give a new plan, which begins without others.
            if customer == 1 {
                assert_eq!(update.plans_for_other_values().len(), 1, "{sql}");
            }
        }
    }
    let sql = "SELECT i.id FROM mine o JOIN items i ON i.order_id = o.id WHERE o.customer = $1";
    let select = s.prepare(sql).unwrap();
    for (customer, rows) in [(2, 10), (1, 40_000), (2, 10)] {
        assert_eq!(run(&mut s, &select, &[customer]).len(), rows);
        if customer == 1 {
            assert_eq!(select.plans_for_other_values().len(), 1);
        }
    }
    drop((s, select));
    db.close();
}

/// Without a join, a second plan would bring nothing. A recursive query decides in each round.
#[test]
fn only_joins_have_plans_for_other_values() {
    let db = orders_of_customers("only_joins");
    let mut s = db.session();
    for sql in [
        "SELECT id FROM orders WHERE customer = $1",
        "UPDATE orders SET day = day WHERE customer = $1",
        "SELECT c.name FROM customers c JOIN orders o ON o.customer = c.id WHERE o.id = $1",
        "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT) UNION SELECT o.day FROM r JOIN orders o ON o.customer = r.n WHERE r.n = $1) SELECT n FROM r",
    ] {
        let statement = s.prepare(sql).unwrap();
        for customer in [2, 1] {
            s.execute_prepared(&statement, &[Value::Int64(customer)])
                .unwrap();
        }
        assert!(statement.plans_for_other_values().is_empty(), "{sql}");
    }
    // Wrong parameters give the same error as before.
    let items = s.prepare(ITEMS_OF_CUSTOMER).unwrap();
    for params in [vec![], vec![Value::VarChar("one".into())]] {
        let error = s.execute_prepared(&items, &params).unwrap_err().to_string();
        let plain = s.prepare_unoptimized(ITEMS_OF_CUSTOMER).unwrap();
        let expected = s.execute_prepared(&plain, &params).unwrap_err().to_string();
        assert_eq!(error, expected);
        assert!(s.execute_params(ITEMS_OF_CUSTOMER, &params).is_err());
    }
    drop(s);
    db.close();
}

/// Like a query of FRT for the newest tasks. No index begins with `id`, so only the sample of the table
/// knows how many rows match.
#[test]
fn a_filter_without_an_index_gets_a_plan_for_its_value() {
    let db = TestDb::new("filter_without_index");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE tasks (space BIGINT, id BIGINT, votes BIGINT, title VARCHAR, PRIMARY KEY (space, id));
         INSERT INTO tasks SELECT g % 20, g, g % 1000, 'task ' || g FROM generate_series(1, 40000) AS g",
    )
    .unwrap();
    db.db
        .refresh_statistics(db.db.table_id("tasks").unwrap())
        .unwrap();
    let sql = "SELECT a.id, b.title FROM tasks a JOIN tasks b ON b.space = a.space AND b.id = a.id
               WHERE a.id >= $1 AND a.votes <> $2";
    let statement = s.prepare(sql).unwrap();
    let plain = s.prepare_unoptimized(sql).unwrap();
    let mut run = |first: Value, votes: i64| {
        let params = [first, Value::Int64(votes)];
        let rows = |result: fdb::Result<SqlResult>| match result.unwrap() {
            SqlResult::Query { rows, .. } => {
                let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
                rows.sort();
                rows
            }
            other => panic!("{other:?}"),
        };
        let found = rows(s.execute_prepared(&statement, &params));
        assert_eq!(
            found,
            rows(s.execute_prepared(&plain, &params)),
            "{params:?}"
        );
        found.len()
    };
    // About as many as expected, so the usual plan is good.
    assert_eq!(run(Value::Int64(25_001), -1), 15_000);
    assert!(statement.plans_for_other_values().is_empty());
    // Few rows are looked up, and the next ones use the same plan.
    assert_eq!(run(Value::Int64(39_981), -1), 20);
    assert_eq!(run(Value::Int64(39_991), 5), 10);
    assert_eq!(run(Value::Null, 5), 0);
    let plans = statement.plans_for_other_values();
    assert_eq!(plans.len(), 1);
    let (usual, other) = (statement.plan().explain(), plans[0].explain());
    assert!(!usual.contains("index="), "{usual}");
    assert!(other.contains("index="), "{other}");
    drop(s);
    db.close();
}

/// ST-15: the next edition only comes after many changes. Until then, the numbers of the newest rows say
/// that there are some with values that the sample does not have yet.
#[test]
fn rows_after_the_sample_count() {
    let db = TestDb::new("after_the_sample");
    let mut s = db.session();
    let add = |s: &mut SqlSession, from: i64, to: i64| {
        let sql = format!(
            "INSERT INTO events SELECT g, g * 10, g % 2000 FROM generate_series({from}, {to}) AS g"
        );
        s.execute_batch(&sql).unwrap();
    };
    s.execute_batch(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, at BIGINT, user_id BIGINT);
         CREATE TABLE users (id BIGINT PRIMARY KEY, age BIGINT);
         INSERT INTO users SELECT g, g % 90 FROM generate_series(0, 1999) AS g",
    )
    .unwrap();
    add(&mut s, 1, 50_000);
    let events = db.db.table_id("events").unwrap();
    db.db.refresh_statistics(events).unwrap();
    let sql = "SELECT e.id FROM events e JOIN users u ON u.id = e.user_id WHERE e.at > $1";
    let statement = s.prepare(sql).unwrap();
    let usual = statement.plan();
    let looks_up = |plan: &str| plan.contains("IndexNestedLoopJoin");
    assert!(!looks_up(&usual.explain()), "{}", usual.explain());
    let since = (50_000 + 10) * 10;
    // No event is so new yet, and few users are looked up.
    assert_eq!(run(&mut s, &statement, &[since]).len(), 0);
    let [few] = &statement.plans_for_other_values()[..] else {
        panic!("a plan for few rows");
    };
    assert!(looks_up(&few.explain()), "{}", few.explain());

    let samples = |db: &TestDb| {
        let stats = db.db.stats().statistics;
        (stats.samples_by_statements, stats.samples_by_thread)
    };
    let before = samples(&db);
    add(&mut s, 50_001, 55_000);
    assert_eq!(run(&mut s, &statement, &[since]).len(), 4990);
    assert!(Arc::ptr_eq(&usual, &statement.plan()));
    // They are about as many as expected, so a statement without a plan for few rows needs none.
    let other = s.prepare(sql).unwrap();
    assert_eq!(run(&mut s, &other, &[since]).len(), 4990);
    assert!(other.plans_for_other_values().is_empty());
    // A plan with the value in its text is made now, and knows about them too.
    let text = sql.replace("$1", &since.to_string());
    let now = s.prepare(&text).unwrap().plan().explain();
    assert!(!looks_up(&now), "{now}");
    assert_eq!(samples(&db), before);
    drop((usual, statement, other, s));
    db.close();
}

/// ST-16: like the keys of an index, the arguments of a table function decide how many rows a join reads.
#[test]
fn a_longer_series_or_array_gets_a_plan_of_its_own() {
    let db = orders_of_customers("series");
    let mut s = db.session();
    let orders =
        "SELECT o.id, o.day FROM generate_series(1, $1) AS g(n) JOIN orders o ON o.id = g.n";
    let statement = s.prepare(orders).unwrap();
    let usual = statement.plan();
    let looks_up = |plan: &str| plan.contains("IndexNestedLoopJoin [Inner, table=orders");
    assert!(looks_up(&usual.explain()), "{}", usual.explain());
    let expected = |n: i64| (1..=n).map(|id| vec![id, id % 1000]).collect::<Vec<_>>();
    for n in [10, 0, 100] {
        assert_eq!(sorted(run(&mut s, &statement, &[n])), expected(n));
    }
    assert!(statement.plans_for_other_values().is_empty());
    for n in [40_000, 39_000] {
        assert_eq!(sorted(run(&mut s, &statement, &[n])), expected(n));
        let [other] = &statement.plans_for_other_values()[..] else {
            panic!("one more plan");
        };
        assert!(!looks_up(&other.explain()), "{}", other.explain());
    }
    assert!(Arc::ptr_eq(&usual, &statement.plan()));

    let of_list = "SELECT o.id, o.day FROM unnest($1) AS u(n) JOIN orders o ON o.id = u.n";
    let of_list = of_list.replace("$1", "CAST($1 AS BIGINT[])");
    let statement = s.prepare(&of_list).unwrap();
    let list = |n: i64| {
        let elem = fdb::ScalarType::Int64;
        let values = (1..=n).map(Value::Int64).collect();
        Value::List {
            elem,
            depth: std::num::NonZeroU8::MIN,
            values,
        }
    };
    for (n, plans) in [(10, 0), (30_000, 1)] {
        let SqlResult::Query { rows, .. } = s.execute_prepared(&statement, &[list(n)]).unwrap()
        else {
            panic!("rows");
        };
        assert_eq!(rows.len(), n as usize);
        assert_eq!(statement.plans_for_other_values().len(), plans);
    }

    // Wrong arguments give the same error as before.
    let step = "SELECT o.id FROM generate_series(1, 5, $1) AS g(n) JOIN orders o ON o.id = g.n";
    let statement = s.prepare(step).unwrap();
    for _ in 0..2 {
        let error = s.execute_prepared(&statement, &[Value::Int64(0)]);
        assert!(error.unwrap_err().to_string().contains("cannot be zero"));
        let error = s.execute_params(step, &[Value::Int64(0)]);
        assert!(error.unwrap_err().to_string().contains("cannot be zero"));
    }
    assert_eq!(run(&mut s, &statement, &[2]), [[1], [3], [5]]);
    drop((usual, statement, s));
    db.close();
}

const ORDERS_OF_CUSTOMER: &str =
    "SELECT o.id, o.day FROM customers c JOIN orders o ON o.customer = c.id WHERE c.id = $1";

/// The filter on the customers also holds for the orders, so an index counts them for each value.
#[test]
fn a_filter_with_a_parameter_reaches_the_other_side_of_a_join() {
    let db = orders_of_customers("copied_filter");
    let mut s = db.session();
    let logical = format!("EXPLAIN LOGICAL {ORDERS_OF_CUSTOMER}");
    for params in [
        &[][..],
        &[Value::Int64(1)],
        &[Value::Int32(1)],
        &[Value::Null],
    ] {
        let plan = format!("{:?}", s.execute_params(&logical, params).unwrap());
        assert!(plan.contains("derived=["), "{params:?}: {plan}");
    }
    let params = [Value::VarChar("abc".into())];
    let plan = format!("{:?}", s.execute_params(&logical, &params).unwrap());
    assert!(!plan.contains("derived=["), "{plan}");

    let statement = s.prepare(ORDERS_OF_CUSTOMER).unwrap();
    let usual = statement.plan();
    let by_index = |plan: &str| plan.contains(", index=orders_customer,");
    assert!(by_index(&usual.explain()), "{}", usual.explain());
    for customer in [2, 3, 4000, 5000] {
        let rows = run(&mut s, &statement, &[customer]);
        assert!(rows.len() < 10);
        assert!(s.last_exec_stats().rows_scanned < 30);
    }
    assert!(statement.plans_for_other_values().is_empty());
    assert_eq!(run(&mut s, &statement, &[1]).len(), 20_000);
    let [other] = &statement.plans_for_other_values()[..] else {
        panic!("one more plan");
    };
    assert!(!by_index(&other.explain()), "{}", other.explain());
    assert!(Arc::ptr_eq(&usual, &statement.plan()));
    drop((usual, statement, s));
    db.close();
}

/// A copied filter compares a parameter with more rows than the statement does. If that would fail, the
/// statement needs a plan without it: the error would say something about rows that it does not read.
#[test]
fn a_parameter_of_another_type_fails_only_where_the_statement_compares_it() {
    let db = TestDb::new("other_types");
    let mut host = db.session();
    host.execute_batch(
        "CREATE TABLE c (id BIGINT PRIMARY KEY, at TIMESTAMP, name VARCHAR);
         CREATE TABLE o (id BIGINT PRIMARY KEY, c BIGINT, at TIMESTAMP, name VARCHAR);
         CREATE INDEX o_c ON o (c);
         INSERT INTO o SELECT i, i % 5, CAST('2026-01-01 00:00:00' AS TIMESTAMP), 'n' || (i % 5)
             FROM generate_series(1, 50) AS g(i);
         CREATE USER app; GRANT SELECT ON c TO app WHERE id > 100; GRANT SELECT ON o TO app;",
    )
    .unwrap();
    let mut app = db.session();
    app.set_user(Some("app")).unwrap();
    let outcome = |result: fdb::Result<SqlResult>| match result {
        Ok(SqlResult::Query { rows, .. }) => {
            let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
            rows.sort();
            format!("{rows:?}")
        }
        Ok(other) => panic!("{other:?}"),
        Err(error) => format!("error: {error}"),
    };
    let values = [
        Some(Value::Int64(2)),
        Some(Value::VarChar("abc".into())),
        Some(Value::Int32(2)),
        Some(Value::Float64(2.0)),
        Some(Value::Float64(2.5)),
        Some(Value::UInt64(2)),
        Some(Value::Null),
        Some(Value::Bool(true)),
        Some(Value::VarChar("n2".into())),
        Some(Value::VarChar("2026-01-01 00:00:00".into())),
        Some(Value::Timestamp(1_767_225_600_000_000)),
        None,
    ];
    let mut errors = 0;
    // No customers, then one that matches nothing, then one that matches.
    for step in [
        "",
        "INSERT INTO c VALUES (1, NULL, 'n7')",
        "INSERT INTO c VALUES (2, CAST('2026-01-01 00:00:00' AS TIMESTAMP), 'n2')",
    ] {
        if !step.is_empty() {
            host.execute(step).unwrap();
        }
        for (who, s) in [("host", &mut host), ("app", &mut app)] {
            for (column, other) in [("id", "c"), ("at", "at"), ("name", "name")] {
                for op in ["=", ">="] {
                    let with_key = |key: &str| {
                        format!(
                            "SELECT o.id, c.id FROM c JOIN o ON {key} = c.{column}
                             WHERE c.{column} {op} $1"
                        )
                    };
                    let sql = with_key(&format!("o.{other}"));
                    // No filter gets through a key that is calculated.
                    let without = with_key(&format!("COALESCE(o.{other}, o.{other})"));
                    for (sql, is_copied) in [(&sql, true), (&without, false)] {
                        // Users cannot run this.
                        if who == "app" {
                            continue;
                        }
                        let plan = s.execute(&format!("EXPLAIN LOGICAL {sql}")).unwrap();
                        let plan = format!("{plan:?}");
                        assert_eq!(plan.contains("derived=["), is_copied, "{plan}");
                    }
                    let without = s.prepare(&without).unwrap();
                    let expected = values
                        .each_ref()
                        .map(|value| outcome(s.execute_prepared(&without, value.as_slice())));
                    errors += expected.iter().filter(|e| e.starts_with("error")).count();
                    // Each plan is made for one value, and then meets all others.
                    let mut statements = vec![s.prepare(&sql).unwrap()];
                    for value in &values[..3] {
                        statements.push(s.prepare_for_values(&sql, value.as_slice()).unwrap());
                    }
                    for turn in 0..2 {
                        for (value, expected) in values.iter().zip(&expected) {
                            let params = value.as_slice();
                            let context = format!("{who}, {step}: {sql} with {value:?}, {turn}");
                            for (at, statement) in statements.iter().enumerate() {
                                let found = outcome(s.execute_prepared(statement, params));
                                assert_eq!(&found, expected, "plan {at}: {context}");
                            }
                            let found = outcome(s.execute_params(&sql, params));
                            assert_eq!(&found, expected, "as text: {context}");
                        }
                    }
                }
            }
        }
    }
    // Otherwise, this test says little.
    assert!(errors > 30, "{errors}");
    drop((host, app));
    db.close();
}
