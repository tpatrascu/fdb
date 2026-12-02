use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fdb_sql_index_{tag}_{}_{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn query_rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected Query result, got {other:?}"),
    }
}

fn explain_text(session: &mut SqlSession, sql: &str) -> String {
    let rows = query_rows(session.execute(&format!("EXPLAIN {sql}")).unwrap());
    rows.into_iter()
        .map(|r| match &r[0] {
            Value::VarChar(s) => s.clone(),
            _ => unreachable!(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn sql_primary_key_unique_and_create_drop_index_lifecycle() {
    let dir = temp_dir("ddl_lifecycle");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute(
            "CREATE TABLE users (
                id BIGINT PRIMARY KEY,
                email VARCHAR UNIQUE,
                dept VARCHAR NOT NULL,
                code INT
            )",
        )
        .unwrap();

        // Composite PRIMARY KEY table
        s.execute(
            "CREATE TABLE memberships (
                org_id INT,
                user_id BIGINT,
                role VARCHAR NOT NULL,
                PRIMARY KEY (org_id, user_id)
            )",
        )
        .unwrap();

        // PK forces NOT NULL
        assert!(matches!(
            s.execute("INSERT INTO users VALUES (NULL, 'a@x', 'eng', 1)"),
            Err(Error::NotNullViolation { .. })
        ));
        assert!(matches!(
            s.execute("INSERT INTO memberships VALUES (1, NULL, 'member')"),
            Err(Error::NotNullViolation { .. })
        ));

        // Insert valid rows, including multiple NULLs in UNIQUE email column
        s.execute("INSERT INTO users VALUES (1, 'alice@x', 'eng', 10), (2, NULL, 'eng', 20), (3, NULL, 'sales', 20)")
            .unwrap();
        // Duplicate PK rejected
        assert!(matches!(
            s.execute("INSERT INTO users VALUES (1, 'other@x', 'eng', 30)"),
            Err(Error::UniqueViolation { .. })
        ));
        // Duplicate non-NULL UNIQUE email rejected
        assert!(matches!(
            s.execute("INSERT INTO users VALUES (4, 'alice@x', 'eng', 30)"),
            Err(Error::UniqueViolation { .. })
        ));

        // CREATE UNIQUE INDEX backfill fails cleanly when duplicates already exist
        let pages_before = db.stats().total_pages_allocated;
        assert!(matches!(
            s.execute("CREATE UNIQUE INDEX idx_users_code_uniq ON users (code)"),
            Err(Error::UniqueViolation { .. })
        ));
        assert!(!db.index_exists("idx_users_code_uniq"));

        // Non-unique index on same column succeeds and reuses freed page!
        s.execute("CREATE INDEX idx_users_code ON users (code)")
            .unwrap();
        s.execute("CREATE INDEX IF NOT EXISTS idx_users_code ON users (code)")
            .unwrap();
        assert!(db.stats().total_pages_allocated <= pages_before + 1);

        // SHOW INDEXES lists all indexes
        let idxs = query_rows(s.execute("SHOW INDEXES ON users").unwrap());
        assert_eq!(idxs.len(), 3); // users_pkey, users_email_key, idx_users_code

        // Cannot DROP PRIMARY KEY index directly
        assert!(s.execute("DROP INDEX users_pkey").is_err());

        // DDL inside explicit transaction rejected
        s.execute("BEGIN").unwrap();
        assert!(
            s.execute("CREATE INDEX idx_in_txn ON users (dept)")
                .is_err()
        );
        assert!(s.execute("DROP INDEX idx_users_code").is_err());
        s.execute("ROLLBACK").unwrap();

        // DROP INDEX works outside transaction
        s.execute("DROP INDEX idx_users_code").unwrap();
        s.execute("DROP INDEX IF EXISTS idx_users_code").unwrap();
        assert_eq!(
            query_rows(s.execute("SHOW INDEXES ON users").unwrap()).len(),
            2
        );

        // Recreate index for reopen check
        s.execute("CREATE INDEX idx_users_dept_code ON users (dept, code)")
            .unwrap();
    }

    // Reopen and verify indexes persist & enforce uniqueness
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        assert_eq!(
            query_rows(s.execute("SHOW INDEXES ON users").unwrap()).len(),
            3
        );
        assert!(matches!(
            s.execute("INSERT INTO users VALUES (1, 'new@x', 'eng', 99)"),
            Err(Error::UniqueViolation { .. })
        ));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_index_scan_planner_explain_cross_numeric_and_invalidation() {
    let dir = temp_dir("index_scan");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE items (
            id INT PRIMARY KEY,
            category VARCHAR NOT NULL,
            price INT,
            note VARCHAR
        )",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_cat_price ON items (category, price)")
        .unwrap();

    s.execute(
        "INSERT INTO items VALUES
            (1, 'book', 10, 'a'),
            (2, 'book', 20, 'b'),
            (3, 'book', 30, 'c'),
            (4, 'book', NULL, 'null_price'),
            (5, 'game', 15, 'd'),
            (6, 'game', 45, 'e')",
    )
    .unwrap();

    // 1. Primary key equality uses IndexScan (and cross-numeric Int32 vs Int64 literal works!)
    let plan_pk = explain_text(&mut s, "SELECT note FROM items WHERE id = 2");
    assert!(
        plan_pk.contains("IndexScan") && plan_pk.contains("items_pkey"),
        "{plan_pk}"
    );
    assert_eq!(
        query_rows(s.execute("SELECT note FROM items WHERE id = 2").unwrap()),
        vec![vec![Value::VarChar("b".into())]]
    );

    // 2. `_row_id = 1` STILL selects OLTP PointGet fast path
    let plan_rid = explain_text(&mut s, "SELECT note FROM items WHERE _row_id = 1");
    assert!(plan_rid.contains("PointGet"), "{plan_rid}");

    // 3. Composite leftmost prefix + range excludes NULLs cleanly
    let plan_comp = explain_text(
        &mut s,
        "SELECT id, price FROM items WHERE category = 'book' AND price >= 15 AND price < 35 ORDER BY id",
    );
    assert!(
        plan_comp.contains("IndexScan") && plan_comp.contains("idx_cat_price"),
        "{plan_comp}"
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT id, price FROM items WHERE category = 'book' AND price >= 15 AND price < 35 ORDER BY id"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int32(2), Value::Int32(20)],
            vec![Value::Int32(3), Value::Int32(30)],
        ]
    );

    // 4. BETWEEN & cross-numeric float bounds (`id > 2.5 AND id <= 5.5` -> ids 3, 4, 5)
    let plan_bet = explain_text(
        &mut s,
        "SELECT id FROM items WHERE id BETWEEN 2 AND 4 ORDER BY id",
    );
    assert!(plan_bet.contains("IndexScan"), "{plan_bet}");
    assert_eq!(
        query_rows(
            s.execute("SELECT id FROM items WHERE id BETWEEN 2 AND 4 ORDER BY id")
                .unwrap()
        ),
        vec![
            vec![Value::Int32(2)],
            vec![Value::Int32(3)],
            vec![Value::Int32(4)],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT id FROM items WHERE id > 2.5 AND id <= 5.5 ORDER BY id")
                .unwrap()
        ),
        vec![
            vec![Value::Int32(3)],
            vec![Value::Int32(4)],
            vec![Value::Int32(5)],
        ]
    );
    // Out-of-range & non-integer equality return 0 rows cleanly
    assert!(query_rows(s.execute("SELECT id FROM items WHERE id = 2.5").unwrap()).is_empty());
    assert!(
        query_rows(
            s.execute("SELECT id FROM items WHERE id = 999999999999")
                .unwrap()
        )
        .is_empty()
    );

    // 5. UPDATE & DELETE use IndexScan
    let plan_upd = explain_text(&mut s, "UPDATE items SET note = 'updated' WHERE id = 3");
    assert!(
        plan_upd.contains("IndexScan") && plan_upd.contains("items_pkey"),
        "{plan_upd}"
    );
    s.execute("UPDATE items SET note = 'updated' WHERE id = 3")
        .unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT note FROM items WHERE id = 3").unwrap()),
        vec![vec![Value::VarChar("updated".into())]]
    );

    let plan_del = explain_text(&mut s, "DELETE FROM items WHERE id = 6");
    assert!(
        plan_del.contains("IndexScan") && plan_del.contains("items_pkey"),
        "{plan_del}"
    );
    s.execute("DELETE FROM items WHERE id = 6").unwrap();
    assert!(query_rows(s.execute("SELECT id FROM items WHERE id = 6").unwrap()).is_empty());

    // 6. PreparedStatement with parameters + invalidation on DROP INDEX
    let prep = s
        .prepare("SELECT id FROM items WHERE category = $1 AND price >= $2 ORDER BY id")
        .unwrap();
    assert!(prep.plan.explain().contains("IndexScan"));
    let res = query_rows(
        s.execute_prepared(&prep, &[Value::VarChar("book".into()), Value::Int64(20)])
            .unwrap(),
    );
    assert_eq!(res, vec![vec![Value::Int32(2)], vec![Value::Int32(3)]]);

    s.execute("DROP INDEX idx_cat_price").unwrap();
    assert!(matches!(
        s.execute_prepared(&prep, &[Value::VarChar("book".into()), Value::Int64(20)]),
        Err(Error::SqlExec(msg)) if msg.contains("invalidated")
    ));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_index_nested_loop_join_planner_and_execution() {
    let dir = temp_dir("inlj");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            name VARCHAR NOT NULL,
            tier VARCHAR NOT NULL
        )",
    )
    .unwrap();
    s.execute(
        "CREATE TABLE orders (
            oid BIGINT PRIMARY KEY,
            user_id BIGINT,
            amount INT NOT NULL
        )",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_orders_uid ON orders (user_id)")
        .unwrap();
    s.execute("CREATE TABLE unindexed (k BIGINT, label VARCHAR)")
        .unwrap();

    s.execute(
        "INSERT INTO users VALUES
            (1, 'alice', 'pro'),
            (2, 'bob', 'free'),
            (3, 'carol', 'pro')",
    )
    .unwrap();
    s.execute(
        "INSERT INTO orders VALUES
            (100, 1, 50),
            (101, 1, 75),
            (102, 2, 20),
            (103, NULL, 99),
            (104, 999, 10)",
    )
    .unwrap();
    s.execute("INSERT INTO unindexed VALUES (1, 'x'), (2, 'y')")
        .unwrap();

    // 1. PK lookup on right side -> IndexNestedLoopJoin (even without outer WHERE!)
    let plan_pk_join = explain_text(
        &mut s,
        "SELECT o.oid, u.name FROM orders o INNER JOIN users u ON o.user_id = u.id ORDER BY o.oid",
    );
    assert!(
        plan_pk_join.contains("IndexNestedLoopJoin") && plan_pk_join.contains("users_pkey"),
        "{plan_pk_join}"
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT o.oid, u.name FROM orders o INNER JOIN users u ON o.user_id = u.id ORDER BY o.oid"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(100), Value::VarChar("alice".into())],
            vec![Value::Int64(101), Value::VarChar("alice".into())],
            vec![Value::Int64(102), Value::VarChar("bob".into())],
        ]
    );

    // 2. LEFT JOIN preserves unmatched & NULL join-key outer rows with NULL padding
    let left_rows = query_rows(
        s.execute(
            "SELECT o.oid, u.name FROM orders o LEFT JOIN users u ON o.user_id = u.id ORDER BY o.oid",
        )
        .unwrap(),
    );
    assert_eq!(
        left_rows,
        vec![
            vec![Value::Int64(100), Value::VarChar("alice".into())],
            vec![Value::Int64(101), Value::VarChar("alice".into())],
            vec![Value::Int64(102), Value::VarChar("bob".into())],
            vec![Value::Int64(103), Value::Null],
            vec![Value::Int64(104), Value::Null],
        ]
    );

    // 3. Selective outer + non-unique right secondary index -> IndexNestedLoopJoin
    let plan_nonuniq = explain_text(
        &mut s,
        "SELECT u.name, o.oid FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.tier = 'pro' ORDER BY u.id, o.oid",
    );
    assert!(
        plan_nonuniq.contains("IndexNestedLoopJoin") && plan_nonuniq.contains("idx_orders_uid"),
        "{plan_nonuniq}"
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT u.name, o.oid FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.tier = 'pro' ORDER BY u.id, o.oid"
            )
            .unwrap()
        ),
        vec![
            vec![Value::VarChar("alice".into()), Value::Int64(100)],
            vec![Value::VarChar("alice".into()), Value::Int64(101)],
            vec![Value::VarChar("carol".into()), Value::Null],
        ]
    );

    // 4. Unindexed right table still uses HashJoin
    let plan_hash = explain_text(
        &mut s,
        "SELECT u.name, x.label FROM users u JOIN unindexed x ON u.id = x.k",
    );
    assert!(plan_hash.contains("HashJoin"), "{plan_hash}");

    // 5. MVCC recheck during IndexNestedLoopJoin: update right join key so old index entry is stale
    s.execute("UPDATE orders SET user_id = 3 WHERE oid = 102")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT u.name, o.oid FROM users u JOIN orders o ON u.id = o.user_id WHERE u.id = 2"
            )
            .unwrap()
        ),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT u.name, o.oid FROM users u JOIN orders o ON u.id = o.user_id WHERE u.id = 3"
            )
            .unwrap()
        ),
        vec![vec![Value::VarChar("carol".into()), Value::Int64(102)]]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_insert_on_conflict_do_nothing_do_update_and_dbsp_views() {
    let dir = temp_dir("on_conflict");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE inventory (
            sku VARCHAR PRIMARY KEY,
            dept VARCHAR NOT NULL,
            qty BIGINT NOT NULL,
            note VARCHAR
        )",
    )
    .unwrap();

    // Register live DBSP materialized view BEFORE upserts to verify delta accuracy!
    s.execute(
        "CREATE MATERIALIZED VIEW dept_totals AS
         SELECT dept, COUNT(*) AS items, SUM(qty) AS total_qty
         FROM inventory
         GROUP BY dept",
    )
    .unwrap();

    // Initial insert
    assert_eq!(
        s.execute("INSERT INTO inventory VALUES ('a', 'hw', 10, 'init'), ('b', 'sw', 5, 'init')")
            .unwrap(),
        SqlResult::Mutation { rows_affected: 2 }
    );

    // 1. ON CONFLICT DO NOTHING (both targetless and targeted)
    let r = query_rows(
        s.execute(
            "INSERT INTO inventory VALUES ('a', 'hw', 999, 'skip'), ('c', 'hw', 20, 'new')
             ON CONFLICT DO NOTHING RETURNING sku, qty",
        )
        .unwrap(),
    );
    assert_eq!(r, vec![vec![Value::VarChar("c".into()), Value::Int64(20)]]);

    assert_eq!(
        s.execute(
            "INSERT INTO inventory VALUES ('b', 'sw', 999, 'skip') ON CONFLICT (sku) DO NOTHING"
        )
        .unwrap(),
        SqlResult::Mutation { rows_affected: 0 }
    );

    // 2. ON CONFLICT (sku) DO UPDATE referencing target table & EXCLUDED + RETURNING
    let upserted = query_rows(
        s.execute(
            "INSERT INTO inventory (sku, dept, qty, note)
             VALUES ('a', 'hw', 7, 'restock'), ('d', 'sw', 12, 'fresh')
             ON CONFLICT (sku) DO UPDATE
               SET qty = inventory.qty + EXCLUDED.qty,
                   note = EXCLUDED.note
             RETURNING sku, qty, note",
        )
        .unwrap(),
    );
    assert_eq!(
        upserted,
        vec![
            vec![
                Value::VarChar("a".into()),
                Value::Int64(17),
                Value::VarChar("restock".into()),
            ],
            vec![
                Value::VarChar("d".into()),
                Value::Int64(12),
                Value::VarChar("fresh".into()),
            ],
        ]
    );

    // 3. ON CONFLICT DO UPDATE ... WHERE condition (false condition skips row)
    let cond_res = query_rows(
        s.execute(
            "INSERT INTO inventory VALUES ('a', 'hw', 5, 'too_small'), ('b', 'sw', 50, 'big')
             ON CONFLICT ON CONSTRAINT inventory_pkey DO UPDATE
               SET qty = EXCLUDED.qty, note = EXCLUDED.note
               WHERE EXCLUDED.qty > inventory.qty
             RETURNING sku, qty",
        )
        .unwrap(),
    );
    // 'a' (5 <= 17) skipped; 'b' (50 > 5) updated!
    assert_eq!(
        cond_res,
        vec![vec![Value::VarChar("b".into()), Value::Int64(50)]]
    );

    // 4. Intra-statement double-conflict on DO UPDATE returns PostgreSQL-style error
    assert!(matches!(
        s.execute(
            "INSERT INTO inventory VALUES ('x', 'hw', 1, '1'), ('x', 'hw', 2, '2')
             ON CONFLICT (sku) DO UPDATE SET qty = EXCLUDED.qty"
        ),
        Err(Error::SqlExec(msg)) if msg.contains("cannot affect row a second time")
    ));
    // Autocommit rollback ensured 'x' was NOT persisted!
    assert!(
        query_rows(
            s.execute("SELECT sku FROM inventory WHERE sku = 'x'")
                .unwrap()
        )
        .is_empty()
    );

    // 5. Sequential upserts inside an explicit transaction + ROLLBACK
    s.execute("BEGIN").unwrap();
    s.execute("INSERT INTO inventory VALUES ('tmp', 'hw', 100, 't1')")
        .unwrap();
    s.execute(
        "INSERT INTO inventory VALUES ('tmp', 'hw', 50, 't2')
         ON CONFLICT (sku) DO UPDATE SET qty = qty + EXCLUDED.qty",
    )
    .unwrap();
    assert_eq!(
        query_rows(
            s.execute("SELECT qty FROM inventory WHERE sku = 'tmp'")
                .unwrap()
        ),
        vec![vec![Value::Int64(150)]]
    );
    s.execute("ROLLBACK").unwrap();
    assert!(
        query_rows(
            s.execute("SELECT sku FROM inventory WHERE sku = 'tmp'")
                .unwrap()
        )
        .is_empty()
    );

    // 6. INSERT ... SELECT ... ON CONFLICT DO UPDATE (changing dept to exercise DBSP view moves!)
    s.execute("CREATE TABLE staging (s VARCHAR, d VARCHAR, q BIGINT)")
        .unwrap();
    s.execute("INSERT INTO staging VALUES ('c', 'sw', 30), ('e', 'hw', 40)")
        .unwrap();
    s.execute(
        "INSERT INTO inventory (sku, dept, qty, note)
         SELECT s, d, q, 'from_staging' FROM staging
         ON CONFLICT (sku) DO UPDATE SET dept = EXCLUDED.dept, qty = EXCLUDED.qty",
    )
    .unwrap();

    // 7. Verify live DBSP materialized view matches exact full recompute!
    let view_rows = query_rows(
        s.execute("SELECT dept, items, total_qty FROM dept_totals ORDER BY dept")
            .unwrap(),
    );
    let direct_rows = query_rows(
        s.execute("SELECT dept, COUNT(*), SUM(qty) FROM inventory GROUP BY dept ORDER BY dept")
            .unwrap(),
    );
    assert_eq!(view_rows, direct_rows);
    // Expected: hw = ('a':17, 'e':40) => (2, 57); sw = ('b':50, 'c':30, 'd':12) => (3, 92)
    assert_eq!(
        view_rows,
        vec![
            vec![
                Value::VarChar("hw".into()),
                Value::Int64(2),
                Value::Int64(57)
            ],
            vec![
                Value::VarChar("sw".into()),
                Value::Int64(3),
                Value::Int64(92)
            ],
        ]
    );

    // 8. Missing unique constraint on ON CONFLICT target returns error
    assert!(
        s.execute("INSERT INTO inventory VALUES ('z', 'hw', 1, 'n') ON CONFLICT (dept) DO NOTHING")
            .is_err()
    );

    let _ = std::fs::remove_dir_all(&dir);
}
