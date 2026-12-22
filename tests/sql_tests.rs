use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, Value};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_dir(tag: &str) -> PathBuf {
    let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("fdb_sql_test_{tag}_{pid}_{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn query_rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected Query result, got {other:?}"),
    }
}

fn mutation_count(res: SqlResult) -> u64 {
    match res {
        SqlResult::Mutation { rows_affected } => rows_affected,
        other => panic!("expected Mutation result, got {other:?}"),
    }
}

#[test]
fn sql_ddl_all_types_alter_drop_and_reopen() {
    let dir = fresh_dir("ddl");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute(
            "CREATE TABLE items (
                active BOOL NOT NULL DEFAULT true,
                qty INT NOT NULL,
                big BIGINT,
                uid UINT64,
                f32_col FLOAT,
                price DOUBLE,
                created_at TIMESTAMP,
                name VARCHAR NOT NULL,
                payload VARBYTES
            )",
        )
        .unwrap();

        // IF NOT EXISTS is idempotent
        s.execute("CREATE TABLE IF NOT EXISTS items (x INT)")
            .unwrap();

        let ret = query_rows(
            s.execute(
                "INSERT INTO items (qty, big, uid, f32_col, price, created_at, name, payload)
                 VALUES (10, -500, 999999, 1.5, 42.25, '2026-05-01 12:30:00', 'widget', X'deadbeef')
                 RETURNING _row_id, active, name",
            )
            .unwrap(),
        );
        assert_eq!(ret.len(), 1);
        assert_eq!(ret[0][0], Value::UInt64(1));
        assert_eq!(ret[0][1], Value::Bool(true));
        assert_eq!(ret[0][2], Value::VarChar("widget".into()));

        // Schema evolution via ALTER TABLE ADD COLUMN
        s.execute("ALTER TABLE items ADD COLUMN tier VARCHAR NOT NULL DEFAULT 'standard'")
            .unwrap();

        s.execute("INSERT INTO items (active, qty, name, tier) VALUES (false, 5, 'gadget', 'pro')")
            .unwrap();

        let rows = query_rows(
            s.execute("SELECT name, active, qty, tier, payload FROM items ORDER BY _row_id ASC")
                .unwrap(),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            vec![
                Value::VarChar("widget".into()),
                Value::Bool(true),
                Value::Int32(10),
                Value::VarChar("standard".into()),
                Value::VarBytes(vec![0xde, 0xad, 0xbe, 0xef]),
            ]
        );
        assert_eq!(
            rows[1],
            vec![
                Value::VarChar("gadget".into()),
                Value::Bool(false),
                Value::Int32(5),
                Value::VarChar("pro".into()),
                Value::Null,
            ]
        );

        let tables = query_rows(s.execute("SHOW TABLES").unwrap());
        assert_eq!(
            tables,
            vec![vec![
                Value::VarChar("items".into()),
                Value::VarChar("TABLE".into())
            ]]
        );

        let desc = query_rows(s.execute("DESCRIBE items").unwrap());
        assert_eq!(desc.len(), 10);

        s.execute("VACUUM items").unwrap();
        s.execute("CHECKPOINT").unwrap();
    }

    // Reopen and verify persistence, then DROP TABLE and reopen again
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        let rows = query_rows(
            s.execute("SELECT name, tier FROM items ORDER BY _row_id ASC")
                .unwrap(),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][1], Value::VarChar("standard".into()));
        assert_eq!(rows[1][1], Value::VarChar("pro".into()));

        s.execute("DROP TABLE items").unwrap();
        s.execute("DROP TABLE IF EXISTS items").unwrap();
        assert!(query_rows(s.execute("SHOW TABLES").unwrap()).is_empty());
    }

    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        assert!(query_rows(s.execute("SHOW TABLES").unwrap()).is_empty());
        assert!(matches!(
            s.execute("SELECT * FROM items"),
            Err(Error::TableNotFound(_))
        ));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_oltp_fast_paths_and_prepared_statements() {
    let dir = fresh_dir("fast_paths");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE accounts (owner VARCHAR NOT NULL, balance BIGINT NOT NULL)")
        .unwrap();

    // Verify EXPLAIN picks OLTP fast paths
    let explain_ins = query_rows(
        s.execute("EXPLAIN INSERT INTO accounts VALUES ('alice', 100)")
            .unwrap(),
    );
    assert!(explain_ins[0][0].as_ord().0.eq(&Value::VarChar(
        "ValuesInsert [table=accounts, rows=1]".into()
    )));

    let explain_get = query_rows(
        s.execute("EXPLAIN SELECT balance FROM accounts WHERE _row_id = 1")
            .unwrap(),
    );
    assert!(format!("{:?}", explain_get).contains("PointGet"));

    let explain_upd = query_rows(
        s.execute("EXPLAIN UPDATE accounts SET balance = balance + 10 WHERE _row_id = 1")
            .unwrap(),
    );
    assert!(format!("{:?}", explain_upd).contains("PointUpdate"));

    let explain_del = query_rows(
        s.execute("EXPLAIN DELETE FROM accounts WHERE _row_id = 1")
            .unwrap(),
    );
    assert!(format!("{:?}", explain_del).contains("PointDelete"));

    // Prepare statements once and execute repeatedly with positional parameters ($1, $2)
    let prep_ins = s
        .prepare("INSERT INTO accounts (owner, balance) VALUES ($1, $2) RETURNING _row_id")
        .unwrap();
    let prep_get = s
        .prepare("SELECT owner, balance FROM accounts WHERE _row_id = $1")
        .unwrap();
    let prep_upd = s
        .prepare("UPDATE accounts SET balance = balance + $2 WHERE _row_id = $1 RETURNING balance")
        .unwrap();
    let prep_del = s
        .prepare("DELETE FROM accounts WHERE _row_id = $1 RETURNING owner")
        .unwrap();

    let id1 = query_rows(
        s.execute_prepared(
            &prep_ins,
            &[Value::VarChar("alice".into()), Value::Int64(500)],
        )
        .unwrap(),
    )[0][0]
        .clone();
    let id2 = query_rows(
        s.execute_prepared(
            &prep_ins,
            &[Value::VarChar("bob".into()), Value::Int64(250)],
        )
        .unwrap(),
    )[0][0]
        .clone();

    assert_eq!(
        query_rows(
            s.execute_prepared(&prep_get, std::slice::from_ref(&id1))
                .unwrap()
        ),
        vec![vec![Value::VarChar("alice".into()), Value::Int64(500)]]
    );

    let new_bal = query_rows(
        s.execute_prepared(&prep_upd, &[id1.clone(), Value::Int64(75)])
            .unwrap(),
    );
    assert_eq!(new_bal, vec![vec![Value::Int64(575)]]);

    let del_owner = query_rows(s.execute_prepared(&prep_del, &[id2]).unwrap());
    assert_eq!(del_owner, vec![vec![Value::VarChar("bob".into())]]);
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM accounts").unwrap()),
        vec![vec![Value::Int64(1)]]
    );

    // Schema change invalidates previously prepared statements
    s.execute("ALTER TABLE accounts ADD COLUMN note VARCHAR")
        .unwrap();
    assert!(matches!(
        s.execute_prepared(&prep_get, &[id1]),
        Err(Error::SqlExec(_))
    ));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_expressions_and_three_valued_null_logic() {
    let dir = fresh_dir("exprs");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    // Constant expressions without FROM
    let row = query_rows(
        s.execute(
            "SELECT
                1 + 2 * 3,
                NULL = NULL,
                TRUE OR NULL,
                FALSE AND NULL,
                NOT NULL,
                COALESCE(NULL, 'fallback'),
                NULLIF(5, 5),
                NULLIF(5, 6),
                LOWER('HeLLo'),
                UPPER('world'),
                LENGTH('rust'),
                SUBSTRING('database', 5, 4),
                TRIM('  hi  '),
                CONCAT('a', '-', 42),
                ABS(-99),
                CAST('123' AS BIGINT) + 7",
        )
        .unwrap(),
    );
    assert_eq!(
        row[0],
        vec![
            Value::Int64(7),
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Null,
            Value::VarChar("fallback".into()),
            Value::Null,
            Value::Int64(5),
            Value::VarChar("hello".into()),
            Value::VarChar("WORLD".into()),
            Value::Int64(4),
            Value::VarChar("base".into()),
            Value::VarChar("hi".into()),
            Value::VarChar("a-42".into()),
            Value::Int64(99),
            Value::Int64(130),
        ]
    );

    // Division by zero errors cleanly
    assert!(matches!(s.execute("SELECT 10 / 0"), Err(Error::SqlExec(_))));

    // Table predicates: BETWEEN, IN, NOT IN with NULL, LIKE / ILIKE, CASE WHEN
    s.execute("CREATE TABLE t (n INT, tag VARCHAR)").unwrap();
    s.execute("INSERT INTO t VALUES (1, 'Alpha'), (5, 'beta_1'), (10, 'GAMMA'), (NULL, NULL)")
        .unwrap();

    assert_eq!(
        query_rows(
            s.execute("SELECT n FROM t WHERE n BETWEEN 2 AND 10 ORDER BY n")
                .unwrap()
        ),
        vec![vec![Value::Int32(5)], vec![Value::Int32(10)]]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT n FROM t WHERE n IN (1, 10) ORDER BY n")
                .unwrap()
        ),
        vec![vec![Value::Int32(1)], vec![Value::Int32(10)]]
    );
    // `n NOT IN (1, NULL)` evaluates to NULL (falsy) for every row!
    assert!(
        query_rows(
            s.execute("SELECT n FROM t WHERE n NOT IN (1, NULL)")
                .unwrap()
        )
        .is_empty()
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT tag FROM t WHERE tag ILIKE 'a%' OR tag LIKE '%\\_1' ORDER BY tag")
                .unwrap()
        ),
        vec![
            vec![Value::VarChar("Alpha".into())],
            vec![Value::VarChar("beta_1".into())],
        ]
    );
    let cased = query_rows(
        s.execute(
            "SELECT CASE WHEN n IS NULL THEN 'missing' WHEN n >= 10 THEN 'hi' ELSE 'lo' END AS b
             FROM t ORDER BY _row_id",
        )
        .unwrap(),
    );
    assert_eq!(
        cased,
        vec![
            vec![Value::VarChar("lo".into())],
            vec![Value::VarChar("lo".into())],
            vec![Value::VarChar("hi".into())],
            vec![Value::VarChar("missing".into())],
        ]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_aggregates_group_by_having_distinct_order_limit() {
    let dir = fresh_dir("agg");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE sales (dept VARCHAR, amount BIGINT)")
        .unwrap();

    // Ungrouped aggregate on empty table returns 1 row
    assert_eq!(
        query_rows(
            s.execute("SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM sales")
                .unwrap()
        ),
        vec![vec![
            Value::Int64(0),
            Value::Int64(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );
    // Grouped aggregate on empty table returns 0 rows
    assert!(
        query_rows(
            s.execute("SELECT dept, COUNT(*) FROM sales GROUP BY dept")
                .unwrap()
        )
        .is_empty()
    );

    s.execute(
        "INSERT INTO sales VALUES
         ('eng', 100), ('eng', 200), ('eng', 200), ('eng', NULL),
         ('ops', 50), ('ops', 150),
         (NULL, 10)",
    )
    .unwrap();

    let grouped = query_rows(
        s.execute(
            "SELECT dept, COUNT(*) AS cnt, COUNT(amount) AS non_null,
                    COUNT(DISTINCT amount) AS uniq_amt, SUM(amount) AS total
             FROM sales
             GROUP BY dept
             HAVING COUNT(*) >= 2
             ORDER BY total DESC",
        )
        .unwrap(),
    );
    assert_eq!(
        grouped,
        vec![
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(4),
                Value::Int64(3),
                Value::Int64(2),
                Value::Int64(500),
            ],
            vec![
                Value::VarChar("ops".into()),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(200),
            ],
        ]
    );

    // DISTINCT + ORDER BY NULLS FIRST / LAST + LIMIT / OFFSET
    let distinct_depts = query_rows(
        s.execute("SELECT DISTINCT dept FROM sales ORDER BY dept ASC NULLS FIRST")
            .unwrap(),
    );
    assert_eq!(
        distinct_depts,
        vec![
            vec![Value::Null],
            vec![Value::VarChar("eng".into())],
            vec![Value::VarChar("ops".into())],
        ]
    );

    let paged = query_rows(
        s.execute("SELECT amount FROM sales WHERE amount IS NOT NULL ORDER BY amount DESC LIMIT 2 OFFSET 1")
            .unwrap(),
    );
    assert_eq!(
        paged,
        vec![vec![Value::Int64(200)], vec![Value::Int64(150)]]
    );

    // INSERT INTO ... SELECT
    s.execute("CREATE TABLE big_sales (dept VARCHAR, doubled BIGINT)")
        .unwrap();
    let inserted = mutation_count(
        s.execute("INSERT INTO big_sales SELECT dept, amount * 2 FROM sales WHERE amount >= 150")
            .unwrap(),
    );
    assert_eq!(inserted, 3);
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM big_sales").unwrap()),
        vec![vec![Value::Int64(3)]]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_mvcc_transactions_isolation_conflicts_and_halloween() {
    let dir = fresh_dir("mvcc");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s1 = SqlSession::new(Arc::clone(&db));
        let mut s2 = SqlSession::new(Arc::clone(&db));

        s1.execute("CREATE TABLE kv (k VARCHAR NOT NULL, v INT NOT NULL)")
            .unwrap();
        s1.execute("INSERT INTO kv VALUES ('a', 1), ('b', 2)")
            .unwrap();

        // Snapshot isolation: no dirty reads, repeatable reads
        s1.execute("BEGIN").unwrap();
        s1.execute("UPDATE kv SET v = 10 WHERE k = 'a'").unwrap();
        s1.execute("INSERT INTO kv VALUES ('c', 3)").unwrap();

        // s2 begins before s1 commits -> must see old snapshot
        s2.execute("BEGIN").unwrap();
        assert_eq!(
            query_rows(s2.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
            vec![
                vec![Value::VarChar("a".into()), Value::Int32(1)],
                vec![Value::VarChar("b".into()), Value::Int32(2)],
            ]
        );

        // Concurrent write conflict on row 'a' (First-Updater-Wins)
        assert!(matches!(
            s2.execute("UPDATE kv SET v = 99 WHERE k = 'a'"),
            Err(Error::WriteConflict { .. })
        ));

        // Commit s1: s2's snapshot still repeatable!
        s1.execute("COMMIT").unwrap();
        assert_eq!(
            query_rows(s2.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
            vec![
                vec![Value::VarChar("a".into()), Value::Int32(1)],
                vec![Value::VarChar("b".into()), Value::Int32(2)],
            ]
        );
        s2.execute("ROLLBACK").unwrap();

        // After s2 ends txn, fresh read sees s1's committed state (and does not advance LSN!)
        let lsn_before = db.stats().current_lsn;
        let visible = query_rows(s2.execute("SELECT k, v FROM kv ORDER BY k").unwrap());
        let lsn_after = db.stats().current_lsn;
        assert_eq!(
            lsn_before, lsn_after,
            "autocommit SELECT must not write WAL"
        );
        assert_eq!(
            visible,
            vec![
                vec![Value::VarChar("a".into()), Value::Int32(10)],
                vec![Value::VarChar("b".into()), Value::Int32(2)],
                vec![Value::VarChar("c".into()), Value::Int32(3)],
            ]
        );

        // ROLLBACK undoes writes cleanly
        s1.execute("BEGIN").unwrap();
        s1.execute("DELETE FROM kv WHERE k = 'b'").unwrap();
        s1.execute("INSERT INTO kv VALUES ('ghost', 0)").unwrap();
        s1.execute("ROLLBACK").unwrap();
        assert_eq!(
            query_rows(s1.execute("SELECT COUNT(*) FROM kv").unwrap()),
            vec![vec![Value::Int64(3)]]
        );

        // Halloween-problem protection: self-referencing UPDATE touches each row once
        let updated = mutation_count(s1.execute("UPDATE kv SET v = v + 100").unwrap());
        assert_eq!(updated, 3);
        assert_eq!(
            query_rows(s1.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
            vec![
                vec![Value::VarChar("a".into()), Value::Int32(110)],
                vec![Value::VarChar("b".into()), Value::Int32(102)],
                vec![Value::VarChar("c".into()), Value::Int32(103)],
            ]
        );
    }

    // Reopen and confirm durability
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        assert_eq!(
            query_rows(s.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
            vec![
                vec![Value::VarChar("a".into()), Value::Int32(110)],
                vec![Value::VarChar("b".into()), Value::Int32(102)],
                vec![Value::VarChar("c".into()), Value::Int32(103)],
            ]
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_joins_inner_left_cross_and_multiway() {
    let dir = fresh_dir("joins");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE users (name VARCHAR NOT NULL)")
        .unwrap();
    s.execute("CREATE TABLE orders (user_id BIGINT, product_id INT, qty INT NOT NULL)")
        .unwrap();
    s.execute(
        "CREATE TABLE products (pid INT NOT NULL, title VARCHAR NOT NULL, price BIGINT NOT NULL)",
    )
    .unwrap();

    // _row_ids will be 1 (alice), 2 (bob), 3 (carol)
    s.execute("INSERT INTO users VALUES ('alice'), ('bob'), ('carol')")
        .unwrap();
    s.execute("INSERT INTO products VALUES (10, 'book', 20), (20, 'pen', 5)")
        .unwrap();
    // Note NULL user_id must never join!
    s.execute("INSERT INTO orders VALUES (1, 10, 2), (1, 20, 3), (2, 10, 1), (NULL, 10, 9)")
        .unwrap();

    // Multi-way INNER JOIN including INT64 (orders.user_id) = UINT64 (users._row_id) promotion
    let inner = query_rows(
        s.execute(
            "SELECT u.name, p.title, o.qty * p.price AS line_total
             FROM users u
             INNER JOIN orders o ON o.user_id = u._row_id
             INNER JOIN products p ON o.product_id = p.pid
             ORDER BY u.name, p.title",
        )
        .unwrap(),
    );
    assert_eq!(
        inner,
        vec![
            vec![
                Value::VarChar("alice".into()),
                Value::VarChar("book".into()),
                Value::Int64(40),
            ],
            vec![
                Value::VarChar("alice".into()),
                Value::VarChar("pen".into()),
                Value::Int64(15),
            ],
            vec![
                Value::VarChar("bob".into()),
                Value::VarChar("book".into()),
                Value::Int64(20),
            ],
        ]
    );

    // LEFT JOIN keeps carol with NULL order columns
    let left = query_rows(
        s.execute(
            "SELECT u.name, COUNT(o.qty) AS order_cnt
             FROM users u
             LEFT JOIN orders o ON u._row_id = o.user_id
             GROUP BY u.name
             ORDER BY u.name",
        )
        .unwrap(),
    );
    assert_eq!(
        left,
        vec![
            vec![Value::VarChar("alice".into()), Value::Int64(2)],
            vec![Value::VarChar("bob".into()), Value::Int64(1)],
            vec![Value::VarChar("carol".into()), Value::Int64(0)],
        ]
    );

    // Non-equi NestedLoopJoin
    let nl = query_rows(
        s.execute(
            "SELECT p.title, o.qty FROM products p JOIN orders o ON o.qty > p.price ORDER BY p.title, o.qty",
        )
        .unwrap(),
    );
    assert_eq!(
        nl,
        vec![vec![Value::VarChar("pen".into()), Value::Int32(9)]]
    );

    // CROSS JOIN
    let cross_cnt = query_rows(
        s.execute("SELECT COUNT(*) FROM users CROSS JOIN products")
            .unwrap(),
    );
    assert_eq!(cross_cnt, vec![vec![Value::Int64(6)]]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_dbsp_materialized_views_live_updates() {
    let dir = fresh_dir("dbsp_mv");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE emp (dept VARCHAR NOT NULL, name VARCHAR NOT NULL, salary BIGINT NOT NULL)",
    )
    .unwrap();
    s.execute("CREATE TABLE dept_info (dept VARCHAR NOT NULL, floor INT NOT NULL)")
        .unwrap();

    s.execute(
        "INSERT INTO emp VALUES ('eng', 'alice', 100), ('eng', 'bob', 150), ('ops', 'carol', 90)",
    )
    .unwrap();
    s.execute("INSERT INTO dept_info VALUES ('eng', 3), ('ops', 1)")
        .unwrap();

    // 1. Live DBSP DISTINCT materialized view
    s.execute("CREATE MATERIALIZED VIEW mv_high_depts AS SELECT DISTINCT dept FROM emp WHERE salary >= 100")
        .unwrap();
    // 2. Live DBSP GROUP BY materialized view
    s.execute(
        "CREATE MATERIALIZED VIEW mv_dept_stats AS
         SELECT dept, COUNT(*) AS headcount, SUM(salary) AS payroll, MAX(salary) AS top_salary
         FROM emp
         GROUP BY dept",
    )
    .unwrap();
    // 3. Live DBSP JOIN materialized view
    s.execute(
        "CREATE MATERIALIZED VIEW mv_emp_floor AS
         SELECT * FROM emp JOIN dept_info ON emp.dept = dept_info.dept",
    )
    .unwrap();

    assert_eq!(
        query_rows(
            s.execute("SELECT dept FROM mv_high_depts ORDER BY dept")
                .unwrap()
        ),
        vec![vec![Value::VarChar("eng".into())]]
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT dept, headcount, payroll, top_salary FROM mv_dept_stats ORDER BY dept"
            )
            .unwrap()
        ),
        vec![
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(2),
                Value::Int64(250),
                Value::Int64(150),
            ],
            vec![
                Value::VarChar("ops".into()),
                Value::Int64(1),
                Value::Int64(90),
                Value::Int64(90),
            ],
        ]
    );
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM mv_emp_floor").unwrap()),
        vec![vec![Value::Int64(3)]]
    );

    // Mutate base tables via SQL (including rollback that must NOT affect views!)
    s.execute("BEGIN").unwrap();
    s.execute("INSERT INTO emp VALUES ('ops', 'ghost', 999)")
        .unwrap();
    s.execute("ROLLBACK").unwrap();

    s.execute("UPDATE emp SET salary = 120 WHERE name = 'carol'")
        .unwrap();
    s.execute("DELETE FROM emp WHERE name = 'bob'").unwrap();

    // Live DBSP views reflect exact incremental state immediately!
    assert_eq!(
        query_rows(
            s.execute("SELECT dept FROM mv_high_depts ORDER BY dept")
                .unwrap()
        ),
        vec![
            vec![Value::VarChar("eng".into())],
            vec![Value::VarChar("ops".into())],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT dept, headcount, payroll, top_salary FROM mv_dept_stats ORDER BY dept"
            )
            .unwrap()
        ),
        vec![
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(1),
                Value::Int64(100),
                Value::Int64(100),
            ],
            vec![
                Value::VarChar("ops".into()),
                Value::Int64(1),
                Value::Int64(120),
                Value::Int64(120),
            ],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT name, floor FROM mv_emp_floor ORDER BY name")
                .unwrap()
        ),
        vec![
            vec![Value::VarChar("alice".into()), Value::Int32(3)],
            vec![Value::VarChar("carol".into()), Value::Int32(1)],
        ]
    );

    // Dropping base table while views depend on it is blocked
    assert!(matches!(
        s.execute("DROP TABLE emp"),
        Err(Error::SqlExec(_))
    ));

    // Drop views, then drop base tables cleanly
    s.execute("DROP MATERIALIZED VIEW mv_high_depts").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_dept_stats").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_emp_floor").unwrap();
    s.execute("DROP MATERIALIZED VIEW IF EXISTS mv_emp_floor")
        .unwrap();
    s.execute("DROP TABLE emp").unwrap();
    s.execute("DROP TABLE dept_info").unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}

/// F-040 (R24): `_weight` is a reserved identifier again. CDC carries Z-set weights in an
/// out-of-band weights array, so a user column literally named `_weight` would be read as the
/// Z-set weight by any consumer keying on that name. Reserving the name must *not* resurrect
/// `_weight` as a readable virtual column (the Phase 4A cutover removed it): `SELECT _weight`
/// stays an unknown-column error, unlike `_row_id`, which is still projectable.
#[test]
fn weight_is_a_reserved_column_name_but_not_a_virtual_column() {
    let dir = fresh_dir("reserved_weight");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    for ddl in [
        "CREATE TABLE t (_weight BIGINT)",
        "CREATE TABLE t (id INT, _weight BIGINT)",
        "CREATE TABLE t (id INT, _WEIGHT BIGINT)",
    ] {
        let err = s.execute(ddl).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("'_weight' is reserved"),
            "{ddl} was accepted or misreported: {msg}"
        );
    }
    // `_row_id` is still reserved too, with the same message.
    let err = s.execute("CREATE TABLE t (_row_id BIGINT)").unwrap_err();
    assert!(err.to_string().contains("'_row_id' is reserved"), "{err}");

    s.execute("CREATE TABLE t (id INT NOT NULL)").unwrap();
    // ALTER TABLE ADD COLUMN goes through the same check.
    let err = s
        .execute("ALTER TABLE t ADD COLUMN _weight BIGINT")
        .unwrap_err();
    assert!(err.to_string().contains("'_weight' is reserved"), "{err}");

    s.execute("INSERT INTO t (id) VALUES (1)").unwrap();

    // `_weight` is not a column of any kind: reading it is an unknown-column error, not a
    // successful projection of a resurrected virtual column.
    let err = s.execute("SELECT _weight FROM t").unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("_weight") && !msg.contains("reserved"),
        "expected an unknown-column error for `SELECT _weight`, got: {msg}"
    );
    assert!(s.execute("SELECT _weight FROM t WHERE id = 1").is_err());

    // `_row_id`, by contrast, is still readable.
    let rows = query_rows(s.execute("SELECT _row_id FROM t").unwrap());
    assert_eq!(rows.len(), 1);

    drop(s);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn ordinary_views_expand_in_the_callers_snapshot() {
    let dir = fresh_dir("ordinary");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(db.clone());
        let mut other = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE stock (sku INT PRIMARY KEY, qty BIGINT);
             INSERT INTO stock VALUES (1, 2), (2, 0), (3, 5);
             CREATE VIEW available (item, units) AS
                 WITH items AS (SELECT * FROM stock WHERE qty > 0) SELECT * FROM items;
             CREATE VIEW totals AS SELECT SUM(units) AS total FROM available;
             CREATE VIEW IF NOT EXISTS totals AS SELECT 0 AS changed;",
        )
        .unwrap();
        assert!(db.list_views().is_empty());
        assert_eq!(db.cdc_stats().min_pinned_commit_ts, None);
        let rows = query_rows(s.execute("SHOW TABLES").unwrap());
        assert!(rows.contains(&vec![
            Value::VarChar("available".into()),
            Value::VarChar("VIEW".into())
        ]));
        let cols = query_rows(s.execute("DESCRIBE available").unwrap());
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[1][0], Value::VarChar("units".into()));
        let result = s
            .execute(
                "WITH items AS (SELECT 1 AS k)
             SELECT b.units FROM available a JOIN available b ON a.item = b.item
             JOIN items ON items.k = a.item",
            )
            .unwrap();
        assert_eq!(query_rows(result), vec![vec![Value::Int64(2)]]);
        let prepared = s.prepare("SELECT total FROM totals").unwrap();
        s.execute("BEGIN").unwrap();
        other
            .execute("UPDATE stock SET qty = 10 WHERE sku = 1")
            .unwrap();
        s.execute("UPDATE stock SET qty = 7 WHERE sku = 3").unwrap();
        assert_eq!(
            query_rows(s.execute_prepared(&prepared, &[]).unwrap()),
            vec![vec![Value::Int64(9)]]
        );
        s.execute("ROLLBACK").unwrap();
        assert_eq!(
            query_rows(s.execute_prepared(&prepared, &[]).unwrap()),
            vec![vec![Value::Int64(15)]]
        );
        s.execute("CREATE TABLE copies AS SELECT * FROM available")
            .unwrap();
        assert_eq!(
            mutation_count(
                s.execute("INSERT INTO copies SELECT * FROM available")
                    .unwrap()
            ),
            2
        );
        let mut stream = s.execute_stream("SELECT * FROM available").unwrap();
        other.execute_batch("DROP VIEW totals; DROP VIEW available; CREATE VIEW available AS SELECT * FROM stock").unwrap();
        assert!(
            matches!(stream.next_batch(), Some(Err(Error::SqlExec(msg))) if msg.starts_with("prepared statement invalidated:"))
        );
        drop(stream);
        assert!(s.execute_prepared(&prepared, &[]).is_err());
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn ordinary_views_protect_dependencies_and_keep_saved_names_private() {
    let dir = fresh_dir("ordinary_names");
    {
        let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
        s.execute_batch(
            "CREATE TABLE t (x INT);
             INSERT INTO t VALUES (8);
             CREATE VIEW v AS SELECT * FROM t;
             CREATE VIEW w AS SELECT * FROM v;
             CREATE MATERIALIZED VIEW m AS SELECT * FROM t;",
        )
        .unwrap();
        for sql in [
            "DROP VIEW v",
            "DROP VIEW m",
            "DROP MATERIALIZED VIEW IF EXISTS v",
            "DROP TABLE t",
            "ALTER TABLE t RENAME TO r",
            "CREATE TABLE v (x INT)",
            "CREATE MATERIALIZED VIEW v AS SELECT 1 AS x",
            "CREATE VIEW m AS SELECT 1 AS x",
            "CREATE VIEW t AS SELECT 1 AS x",
            "CREATE VIEW v AS SELECT * FROM t",
            "CREATE VIEW bad AS SELECT * FROM m",
            "CREATE MATERIALIZED VIEW bad AS SELECT * FROM v",
            "CREATE VIEW bad AS SELECT $1::INT AS x",
            "CREATE VIEW bad AS SELECT random() AS x",
            "CREATE VIEW bad AS SELECT x FROM t WHERE _row_id = 1",
            "CREATE VIEW bad AS SELECT x FROM t LIMIT $1",
            "CREATE VIEW bad AS SELECT x INTO written FROM t",
            "CREATE VIEW bad AS SELECT * FROM t WITH CHECK OPTION",
            "CREATE VIEW bad AS SELECT x AS _weight FROM t",
            "DROP VIEW w CASCADE",
            "CREATE VIEW bad AS SELECT _row_id AS x FROM t",
            "CREATE VIEW bad AS SELECT NULL AS x",
            "CREATE VIEW bad AS SELECT x, x FROM t",
            "CREATE VIEW bad(a,b) AS SELECT x FROM t",
            "CREATE OR REPLACE VIEW v AS SELECT 1 AS x",
            "CREATE TEMP VIEW bad AS SELECT 1 AS x",
            "CREATE VIEW bad AS SELECT * FROM bad",
            "INSERT INTO v VALUES (2)",
            "UPDATE v SET x = 1",
            "DELETE FROM v",
            "SELECT _row_id FROM v",
        ] {
            assert!(s.execute(sql).is_err(), "{sql}");
        }
        let ddl = s
            .prepare("CREATE VIEW dependent AS SELECT * FROM v")
            .unwrap();
        let read = s.prepare("SELECT x FROM w").unwrap();
        let direct = s.prepare("SELECT x FROM v").unwrap();
        s.execute_batch("CREATE TEMP TABLE t (x INT); CREATE TEMP TABLE v (x INT)")
            .unwrap();
        assert!(s.execute("CREATE VIEW bad AS SELECT * FROM t").is_err());
        assert!(s.execute_prepared(&direct, &[]).is_err());
        assert!(s.execute_prepared(&ddl, &[]).is_err());
        assert_eq!(
            query_rows(s.execute_prepared(&read, &[]).unwrap()),
            vec![vec![Value::Int32(8)]]
        );
        assert_eq!(
            query_rows(
                s.execute("WITH t AS (SELECT 0 AS x) SELECT * FROM w")
                    .unwrap()
            ),
            vec![vec![Value::Int32(8)]]
        );
        s.execute_batch("DROP TABLE t; DROP TABLE v; BEGIN")
            .unwrap();
        assert!(s.execute("DROP VIEW w").is_err());
        assert!(s.execute("CREATE VIEW more AS SELECT 1 AS x").is_err());
        s.execute_batch("ROLLBACK; DROP VIEW w; DROP VIEW v; CREATE VIEW v AS SELECT * FROM t")
            .unwrap();
        assert!(
            matches!(s.execute_prepared(&direct, &[]), Err(Error::SqlExec(msg)) if msg.starts_with("prepared statement invalidated:"))
        );
        s.execute_batch(
            "DROP VIEW v; DROP VIEW IF EXISTS v; DROP MATERIALIZED VIEW m; DROP TABLE t",
        )
        .unwrap();
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Rows as an order-independent list that keeps duplicates.
fn row_bag(s: &mut SqlSession, sql: &str) -> Vec<String> {
    let result = s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows: Vec<_> = query_rows(result)
        .iter()
        .map(|r| format!("{r:?}"))
        .collect();
    rows.sort();
    rows
}

#[test]
fn ordinary_views_return_the_rows_of_their_defining_queries() {
    let dir = fresh_dir("ordinary_shapes");
    {
        let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
        s.execute_batch(
            "CREATE TABLE t (id INT PRIMARY KEY, g INT, x BIGINT, name VARCHAR);
             INSERT INTO t VALUES (1, 1, 10, 'a'), (2, 1, 20, 'b'), (3, 2, 20, NULL), (4, 2, 40, 'a');
             CREATE TABLE e (src INT, dst INT);
             INSERT INTO e VALUES (1, 2), (2, 3), (3, 4), (4, 1);
             CREATE VIEW base AS SELECT * FROM t;
             CREATE MATERIALIZED VIEW mat AS SELECT id, x FROM t;",
        )
        .unwrap();
        for (i, sql) in [
            "SELECT 1 AS one, 'x;y' AS txt",
            "VALUES (1, 'a'), (1, 'a'), (2, NULL)",
            "SELECT g FROM t UNION ALL SELECT g FROM base",
            "SELECT id FROM t EXCEPT SELECT src FROM e WHERE dst > 2",
            "SELECT a.id, b.id AS other FROM base a JOIN base b ON a.g = b.g",
            "SELECT t.id, e.dst FROM t LEFT JOIN e ON t.id = e.src AND e.dst > 2",
            "SELECT g, COUNT(*) AS n, SUM(x) AS total FROM base GROUP BY g HAVING COUNT(*) > 1",
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY x DESC, id) AS rn FROM t",
            "SELECT id, (SELECT MAX(b.x) FROM base b WHERE b.g = t.g) AS top FROM t",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM e WHERE e.src = t.id AND e.dst > 2)",
            "SELECT id FROM t WHERE id NOT IN (SELECT dst FROM e WHERE src < 3)",
            "SELECT DISTINCT name FROM t",
            "SELECT id, x FROM t ORDER BY x DESC, id LIMIT 2 OFFSET 1",
            "WITH unused AS (SELECT * FROM e), q AS (SELECT id FROM base) SELECT * FROM q",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT e.dst FROM r JOIN e ON e.src = r.n)
             SELECT n FROM r",
            "SELECT ARRAY(SELECT id FROM base ORDER BY id) AS ids",
            "SELECT id /* kept; */ FROM t -- trailing",
        ]
        .into_iter()
        .enumerate()
        {
            let want = row_bag(&mut s, sql);
            s.execute(&format!("CREATE VIEW q{i} AS {sql}"))
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(
                row_bag(&mut s, &format!("SELECT * FROM q{i}")),
                want,
                "{sql}"
            );
            let mut twice = [want.clone(), want].concat();
            twice.sort();
            let sql = format!("SELECT * FROM q{i} UNION ALL SELECT * FROM q{i}");
            assert_eq!(row_bag(&mut s, &sql), twice, "{sql}");
        }

        // The limit picks its rows before the caller filters them.
        s.execute("CREATE VIEW firsts AS SELECT id FROM t ORDER BY id LIMIT 2")
            .unwrap();
        assert!(row_bag(&mut s, "SELECT id FROM firsts WHERE id > 2").is_empty());
        assert_eq!(
            row_bag(&mut s, "SELECT m.x FROM firsts f JOIN mat m ON m.id = f.id"),
            row_bag(&mut s, "SELECT x FROM t WHERE id <= 2")
        );
        let by_id = s.prepare("SELECT name FROM base WHERE id = $1").unwrap();
        for (id, name) in [(1, "a"), (2, "b")] {
            assert_eq!(
                query_rows(s.execute_prepared(&by_id, &[Value::Int32(id)]).unwrap()),
                vec![vec![Value::VarChar(name.into())]]
            );
        }
        let plan = row_bag(&mut s, "EXPLAIN SELECT name FROM base WHERE id = 3").join("\n");
        assert!(plan.contains("t_pkey"), "{plan}");
        assert!(s.execute("EXPLAIN DBSP SELECT * FROM base").is_err());
        assert!(
            s.db()
                .create_materialized_view("bad", "SELECT * FROM base", Default::default())
                .is_err()
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn ordinary_views_are_dml_sources_but_never_targets() {
    let dir = fresh_dir("ordinary_dml");
    {
        let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
        s.execute_batch(
            "CREATE TABLE t (id INT PRIMARY KEY, x INT);
             INSERT INTO t VALUES (1, 10), (2, 20);
             CREATE VIEW v AS SELECT * FROM t;
             CREATE TABLE copy (id INT PRIMARY KEY, x INT);",
        )
        .unwrap();
        for sql in [
            "INSERT INTO v VALUES (3, 30)",
            "INSERT INTO v SELECT * FROM t",
            "UPDATE v SET x = 0",
            "UPDATE v SET x = 0 FROM copy WHERE copy.id = v.id",
            "DELETE FROM v WHERE id = 99",
            "DELETE FROM v USING copy WHERE copy.id = v.id",
            "MERGE INTO v USING copy c ON v.id = c.id WHEN MATCHED THEN DELETE",
            "TRUNCATE v",
            "TRUNCATE t, v",
            "ALTER TABLE v ADD COLUMN y INT",
            "ALTER TABLE v RENAME TO w",
            "ALTER TABLE v ENABLE CDC",
            "CREATE INDEX i ON v (x)",
            "VACUUM v",
            "DROP TABLE v",
            "DROP TABLE IF EXISTS v",
        ] {
            let err = s.execute(sql).expect_err(sql);
            assert!(
                matches!(&err, Error::SqlPlan(m) if m.contains("view")),
                "{sql}: {err:?}"
            );
        }
        let rows = row_bag(&mut s, "SELECT * FROM t");
        assert_eq!(
            rows,
            row_bag(&mut s, "VALUES (1::INT, 10::INT), (2::INT, 20::INT)")
        );
        assert_eq!(rows, row_bag(&mut s, "SELECT * FROM v"));

        for (sql, count) in [
            ("INSERT INTO copy SELECT id, 0 FROM v", 2),
            ("UPDATE copy SET x = v.x FROM v WHERE v.id = copy.id", 2),
            (
                "DELETE FROM copy USING v WHERE v.id = copy.id AND v.x > 10",
                1,
            ),
            (
                "MERGE INTO copy c USING v ON v.id = c.id
                 WHEN MATCHED THEN UPDATE SET x = c.x + v.x
                 WHEN NOT MATCHED THEN INSERT VALUES (v.id, v.x)",
                2,
            ),
        ] {
            assert_eq!(mutation_count(s.execute(sql).unwrap()), count, "{sql}");
        }
        assert_eq!(
            row_bag(&mut s, "SELECT * FROM copy"),
            row_bag(&mut s, "VALUES (1::INT, 20::INT), (2::INT, 20::INT)")
        );
        // A temporary table of the same name is an ordinary target.
        s.execute_batch(
            "CREATE TEMP TABLE v (id INT); INSERT INTO v VALUES (7); UPDATE v SET id = 8;
             TRUNCATE v; VACUUM v; DROP TABLE v",
        )
        .unwrap();
        assert_eq!(rows, row_bag(&mut s, "SELECT * FROM v"));
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn ordinary_view_expansion_is_bounded_in_depth_and_count() {
    let dir = fresh_dir("ordinary_limits");
    {
        let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
        let limit = |r: fdb::Result<SqlResult>| matches!(r, Err(Error::SqlPlan(m)) if m.contains("expansion limit"));
        s.execute("CREATE VIEW v1 AS SELECT 1 AS n").unwrap();
        for i in 2..=32 {
            s.execute(&format!("CREATE VIEW v{i} AS SELECT * FROM v{}", i - 1))
                .unwrap();
        }
        assert_eq!(row_bag(&mut s, "SELECT * FROM v32").len(), 1);
        assert!(limit(s.execute("CREATE VIEW v33 AS SELECT * FROM v32")));

        s.execute("CREATE VIEW r0 AS SELECT 1 AS n").unwrap();
        for i in 1..=7 {
            let p = i - 1;
            s.execute(&format!(
                "CREATE VIEW r{i} AS SELECT * FROM r{p} UNION ALL SELECT * FROM r{p}"
            ))
            .unwrap();
        }
        // r7 expands 255 views, so one more reference fits and two do not.
        assert_eq!(row_bag(&mut s, "SELECT * FROM r7, v1").len(), 128);
        assert!(limit(s.execute("SELECT * FROM r7, v2")));
        s.execute("CREATE TABLE sink (n INT)").unwrap();
        assert!(limit(s.execute("INSERT INTO sink SELECT r7.n FROM r7, r1")));
        assert!(row_bag(&mut s, "SELECT * FROM sink").is_empty());
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Every definition has its own syntax budget, so a chain multiplies the nesting that one
/// statement may have. It must succeed or fail with an error on a small stack.
#[test]
fn a_chain_of_deeply_nested_ordinary_views_does_not_overflow_the_stack() {
    let run = |name: &str, levels: usize, open: &str, close: &str| {
        let dir = fresh_dir(&format!("ordinary_deep_{name}"));
        // The definitions share one catalog page.
        let config = DbConfig {
            page_size: 65536,
            ..Default::default()
        };
        let mut s = SqlSession::new(Arc::new(Database::open(&dir, config.clone()).unwrap()));
        s.execute_batch("CREATE TABLE t (n INT); INSERT INTO t VALUES (1)")
            .unwrap();
        let mut source = "t".to_string();
        for i in 1..=32 {
            let (open, close) = (open.repeat(levels), close.repeat(levels));
            let sql = format!("CREATE VIEW {name}{i} AS {open}SELECT n FROM {source}{close}");
            s.execute(&sql).unwrap_or_else(|e| panic!("{name}{i}: {e}"));
            source = format!("{name}{i}");
        }
        let sql = format!("SELECT * FROM {source}");
        assert_eq!(
            query_rows(s.execute(&sql).unwrap()),
            vec![vec![Value::Int32(1)]]
        );
        drop(s);
        drop(Database::open(&dir, config).unwrap());
        let _ = std::fs::remove_dir_all(dir);
    };
    let shapes = [
        ("derived", 40, "SELECT n FROM (", ") q"),
        ("semi", 10, "SELECT n FROM t WHERE n IN (", ")"),
        (
            "scalar",
            10,
            "SELECT (SELECT MAX(n) FROM (",
            ") q) AS n FROM t",
        ),
    ];
    std::thread::scope(|scope| {
        for (name, levels, open, close) in shapes {
            std::thread::Builder::new()
                .stack_size(2 << 20)
                .spawn_scoped(scope, move || run(name, levels, open, close))
                .unwrap();
        }
    });
}

#[test]
fn cancelling_an_ordinary_view_stream_releases_its_snapshot() {
    let dir = fresh_dir("ordinary_cancel");
    {
        let mut config = DbConfig::default();
        config.exec.target_batch_size = 16;
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (n BIGINT);
             INSERT INTO t SELECT * FROM generate_series(1, 5000);
             CREATE VIEW v AS SELECT a.n FROM t a JOIN t b ON a.n = b.n;",
        )
        .unwrap();
        let token = fdb::CancelToken::new();
        let mut stream = s
            .execute_stream_params_with_token("SELECT * FROM v", &[], token.clone())
            .unwrap();
        let first = stream.next_batch().unwrap().unwrap().num_rows();
        assert!(first < 5000, "the whole result came in one batch");
        // DROP TABLE refuses to run while any transaction is open.
        let mut other = SqlSession::new(Arc::clone(&db));
        other.execute("CREATE TABLE spare (n INT)").unwrap();
        assert!(other.execute("DROP TABLE spare").is_err());
        token.cancel();
        assert!(stream.next_batch().is_none());
        other
            .execute_batch("DROP TABLE spare; DROP VIEW v; DROP TABLE t")
            .unwrap();
        drop(stream);
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
    let _ = std::fs::remove_dir_all(dir);
}
