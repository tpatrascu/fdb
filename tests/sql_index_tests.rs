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

    // 6. PreparedStatement with parameters, which goes on without its index
    let prep = s
        .prepare("SELECT id FROM items WHERE category = $1 AND price >= $2 ORDER BY id")
        .unwrap();
    assert!(prep.plan().explain().contains("IndexScan"));
    let res = query_rows(
        s.execute_prepared(&prep, &[Value::VarChar("book".into()), Value::Int64(20)])
            .unwrap(),
    );
    assert_eq!(res, vec![vec![Value::Int32(2)], vec![Value::Int32(3)]]);

    s.execute("DROP INDEX idx_cat_price").unwrap();
    let params = [Value::VarChar("book".into()), Value::Int64(20)];
    let without = query_rows(s.execute_prepared(&prep, &params).unwrap());
    assert_eq!(without, res);
    assert!(!prep.plan().explain().contains("idx_cat_price"));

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

    // 4. Unindexed right table still uses HashJoin. The left side cannot be looked up, because all
    // of its rows are in the result.
    let plan_hash = explain_text(
        &mut s,
        "SELECT u.name, x.label FROM users u LEFT JOIN unindexed x ON u.id = x.k",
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

/// F-023: `PhysicalLowerer::lower_join` first makes a *speculative* "flipped INLJ" attempt
/// that lowers the right side, and lowering a scan with an `index_hint` stamps that index
/// into the prepared statement. When the attempt fails and the second attempt (right side as
/// the indexed inner) wins, the speculative stage is thrown away — so its stamp has to be
/// thrown away with it. Otherwise the statement is pinned to an index its plan never touches
/// and `DROP INDEX` on that unrelated index wrongly invalidates it.
#[test]
fn discarded_flipped_inlj_attempt_leaves_no_index_stamp() {
    let dir = temp_dir("inlj_stamp_leak");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    // `probes` has no index at all, so the flipped attempt (probing `probes` from the
    // selective `targets` side) cannot build an INLJ and `targets` is reached as the indexed
    // inner side by the second attempt instead.
    s.execute("CREATE TABLE probes (k BIGINT NOT NULL)")
        .unwrap();
    s.execute(
        "CREATE TABLE targets (
            id BIGINT PRIMARY KEY,
            bucket BIGINT NOT NULL,
            note VARCHAR NOT NULL
        )",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_targets_bucket ON targets (bucket)")
        .unwrap();
    s.execute("INSERT INTO probes VALUES (1), (2), (3)")
        .unwrap();
    s.execute("INSERT INTO targets VALUES (1, 5, 'a'), (2, 7, 'b'), (3, 5, 'c')")
        .unwrap();

    let targets_tid = db.table_id("targets").unwrap();
    let index_id = |name: &str| {
        db.list_indexes(targets_tid)
            .unwrap()
            .into_iter()
            .find(|i| i.name == name)
            .unwrap_or_else(|| panic!("no index named {name} on targets"))
            .index_id
    };
    let pkey = index_id("targets_pkey");
    let bucket = index_id("idx_targets_bucket");

    // `probes` is unfiltered while `targets` carries `bucket = 5`: exactly the shape that
    // triggers the speculative flipped attempt. The plan that survives probes
    // `targets_pkey` from `probes`, so `idx_targets_bucket` is touched only by the
    // `IndexScan` inside the discarded attempt.
    let sql = "SELECT p.k, t.note FROM probes p JOIN targets t ON p.k = t.id \
               WHERE t.bucket = 5 ORDER BY p.k";
    let prepared = s.prepare(sql).unwrap();
    let plan = prepared.plan().explain();
    assert!(
        plan.contains("IndexNestedLoopJoin") && plan.contains("index=targets_pkey"),
        "{plan}"
    );
    assert!(!plan.contains("idx_targets_bucket"), "{plan}");

    let stamped: Vec<_> = prepared.index_stamps().iter().map(|&(i, _)| i).collect();
    assert!(
        stamped.contains(&pkey),
        "the probed index must be stamped: {stamped:?}"
    );
    assert!(
        !stamped.contains(&bucket),
        "the discarded flipped-INLJ attempt leaked a stamp for idx_targets_bucket: {stamped:?}"
    );

    let expected = vec![
        vec![Value::Int64(1), Value::VarChar("a".into())],
        vec![Value::Int64(3), Value::VarChar("c".into())],
    ];
    assert_eq!(
        query_rows(s.execute_prepared(&prepared, &[]).unwrap()),
        expected
    );

    // Dropping the index the final plan never uses must leave the statement executable.
    s.execute("DROP INDEX idx_targets_bucket").unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&prepared, &[]).unwrap()),
        expected,
        "dropping an index the plan never probes must not invalidate the statement"
    );

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-029: INLJ side selection used to mix two different selectivity notions — a graph-level
/// one on the flipped branch and a descriptor-level one on the normal branch. The
/// descriptor-level one called every pipeline breaker unselective, because a breaker lowers
/// to an op-less spool source, so a tiny `GROUP BY` or `DISTINCT` outer side never earned an
/// index probe into a large table unless the index happened to be exactly unique. Both
/// branches now consult the one graph-level predicate, which counts inherently row-reducing
/// outputs as selective.
#[test]
fn aggregate_and_distinct_outer_sides_choose_index_nested_loop_join() {
    let dir = temp_dir("inlj_breaker_outer");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE keys (k BIGINT NOT NULL, v BIGINT NOT NULL)")
        .unwrap();
    // `idx_big_k` is deliberately NOT unique: a unique index would have been accepted even
    // under the old descriptor-level predicate, which hid the bug.
    s.execute(
        "CREATE TABLE big (
            id BIGINT PRIMARY KEY,
            k BIGINT NOT NULL,
            payload BIGINT NOT NULL
        )",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_big_k ON big (k)").unwrap();
    s.execute("INSERT INTO keys VALUES (1, 10), (1, 20), (2, 30)")
        .unwrap();
    s.execute("INSERT INTO big VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300), (4, 9, 400)")
        .unwrap();

    let expected = vec![
        vec![Value::Int64(1), Value::Int64(100)],
        vec![Value::Int64(1), Value::Int64(200)],
        vec![Value::Int64(2), Value::Int64(300)],
    ];

    for outer in [
        "SELECT k FROM keys GROUP BY k",
        "SELECT DISTINCT k FROM keys",
    ] {
        let sql = format!(
            "SELECT g.k, b.payload FROM ({outer}) g JOIN big b ON g.k = b.k \
             ORDER BY g.k, b.payload"
        );
        let plan = explain_text(&mut s, &sql);
        assert!(
            plan.contains("IndexNestedLoopJoin") && plan.contains("index=idx_big_k"),
            "a row-reducing outer side should probe big's index, got:\n{plan}"
        );
        assert!(
            !plan.contains("HashJoinBuildSink"),
            "the index probe should replace the hash join entirely, got:\n{plan}"
        );
        assert_eq!(query_rows(s.execute(&sql).unwrap()), expected, "{sql}");
    }

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-024: `try_build_inlj` ignores the inner scan's `row_id_range` and `index_hint`, and the
/// `Scan` arm of physical lowering ignores `row_id_bounds` whenever an `index_hint` is
/// present. Both are only safe because `pushed_filters` stays the authoritative predicate
/// set: `opt::access_path::extract_access_paths` *adds* those hints without ever removing
/// the conjunct it derived them from. This pins that contract down with a `WHERE` that feeds
/// both a `_row_id` range and a secondary-index hint into an INLJ inner scan.
#[test]
fn inlj_inner_scan_still_enforces_predicates_behind_its_access_path_hints() {
    let dir = temp_dir("inlj_hint_predicates");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE drivers (k BIGINT NOT NULL)")
        .unwrap();
    s.execute(
        "CREATE TABLE facts (
            id BIGINT PRIMARY KEY,
            bucket BIGINT NOT NULL,
            note VARCHAR NOT NULL
        )",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_facts_bucket ON facts (bucket)")
        .unwrap();
    s.execute("INSERT INTO drivers VALUES (1), (2), (3), (4)")
        .unwrap();
    s.execute("INSERT INTO facts VALUES (1, 5, 'a'), (2, 5, 'b'), (3, 7, 'c'), (4, 5, 'd')")
        .unwrap();

    // Standalone, this exact predicate set proves the `Scan` node really carries both
    // access-path hints: `bucket = 5` becomes an `index_hint` and `_row_id > 1` a
    // `row_id_range`. Note that the `IndexScan` drops `row_id_bounds` yet still replays the
    // whole conjunction in `filters` — that is the contract both sites rely on.
    let hinted = explain_text(
        &mut s,
        "SELECT id, note FROM facts WHERE _row_id > 1 AND bucket = 5",
    );
    assert!(
        hinted.contains("IndexScan") && hinted.contains("index=idx_facts_bucket"),
        "{hinted}"
    );
    assert!(
        hinted.contains("filters=[(_row_id > 1) AND (bucket = 5)]"),
        "the index hint must not consume either conjunct: {hinted}"
    );
    let bounded = explain_text(&mut s, "SELECT id, note FROM facts WHERE _row_id > 1");
    assert!(
        bounded.contains("row_id_bounds=(1,..)") && bounded.contains("filters=[(_row_id > 1)]"),
        "the row-id range must not consume its conjunct either: {bounded}"
    );

    // The same scan now becomes an INLJ inner side, where both hints are dropped. Every
    // conjunct must still be enforced, so the join agrees with the unjoined reference.
    let sql = "SELECT d.k, f.note FROM drivers d JOIN facts f ON d.k = f.id \
               WHERE f._row_id > 1 AND f.bucket = 5 ORDER BY d.k";
    let plan = explain_text(&mut s, sql);
    assert!(
        plan.contains("IndexNestedLoopJoin") && plan.contains("index=facts_pkey"),
        "{plan}"
    );
    assert_eq!(
        query_rows(s.execute(sql).unwrap()),
        vec![
            vec![Value::Int64(2), Value::VarChar("b".into())],
            vec![Value::Int64(4), Value::VarChar("d".into())],
        ],
        "{plan}"
    );
    assert_eq!(
        query_rows(s.execute(sql).unwrap()),
        query_rows(
            s.execute("SELECT id, note FROM facts WHERE _row_id > 1 AND bucket = 5 ORDER BY id")
                .unwrap()
        )
    );

    drop(s);
    drop(db);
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

/// F3 / T3: an index may not change which rows a comparison returns.
///
/// For both float widths, every comparison operator is evaluated twice — against an unindexed
/// table and against the same table with an index, so the planner switches from an Arrow PAX
/// scan to an `IndexScan` — and the two must agree. The bounds deliberately include both signed
/// zeros, both infinities and NaN, which is where the key codec used to disagree with the
/// engine's `total_cmp` ordering.
#[test]
fn sql_float_index_bounds_agree_with_unindexed_comparisons() {
    let dir = temp_dir("float_bounds");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE f (d DOUBLE, r REAL, tag BIGINT NOT NULL)")
        .unwrap();
    // Signed zeros and NaN payloads are written through parameters so the test controls the
    // exact bit pattern stored, independently of literal parsing.
    let values: &[(&str, f64)] = &[
        ("neg_nan", f64::NAN.copysign(-1.0)),
        ("neg_inf", f64::NEG_INFINITY),
        ("neg_one", -1.0),
        ("neg_zero", -0.0),
        ("pos_zero", 0.0),
        ("pos_one", 1.0),
        ("pos_inf", f64::INFINITY),
        ("pos_nan", f64::NAN),
    ];
    for (tag, (_, v)) in values.iter().enumerate() {
        s.execute_params(
            "INSERT INTO f VALUES ($1, $2, $3)",
            &[
                Value::Float64(*v),
                Value::Float32(*v as f32),
                Value::Int64(tag as i64),
            ],
        )
        .unwrap();
    }

    let bounds: &[f64] = &[
        -0.0,
        0.0,
        -1.0,
        1.0,
        f64::NEG_INFINITY,
        f64::INFINITY,
        f64::NAN,
        f64::NAN.copysign(-1.0),
    ];
    let ops = ["=", "<>", "<", "<=", ">", ">="];

    // Baseline: no index exists yet, so every predicate runs over an Arrow PAX scan.
    let mut expected = Vec::new();
    for column in ["d", "r"] {
        for op in ops {
            for &bound in bounds {
                // Each bound is supplied both at the column's own width and as the other
                // numeric type, so cross-type parameter coercion is covered too.
                let params = if column == "d" {
                    vec![Value::Float64(bound), Value::Float32(bound as f32)]
                } else {
                    vec![Value::Float32(bound as f32), Value::Float64(bound)]
                };
                for param in params {
                    let rows = query_rows(
                        s.execute_params(
                            &format!("SELECT tag FROM f WHERE {column} {op} $1 ORDER BY tag"),
                            std::slice::from_ref(&param),
                        )
                        .unwrap(),
                    );
                    expected.push((column, op, bound, param, rows));
                }
            }
        }
    }

    s.execute("CREATE INDEX f_d ON f (d)").unwrap();
    s.execute("CREATE INDEX f_r ON f (r)").unwrap();
    assert!(
        explain_text(&mut s, "SELECT tag FROM f WHERE d < 0.0").contains("IndexScan"),
        "the float index must actually be chosen for a range bound"
    );

    for (column, op, bound, param, want) in &expected {
        let got = query_rows(
            s.execute_params(
                &format!("SELECT tag FROM f WHERE {column} {op} $1 ORDER BY tag"),
                std::slice::from_ref(param),
            )
            .unwrap(),
        );
        assert_eq!(
            &got, want,
            "indexed `{column} {op} {bound:?}` disagrees with the unindexed answer"
        );
    }

    // DML driven by the same bounds must touch the same rows.
    let affected = match s
        .execute_params(
            "UPDATE f SET tag = tag + 100 WHERE d < $1",
            &[Value::Float64(0.0)],
        )
        .unwrap()
    {
        SqlResult::Mutation { rows_affected } => rows_affected,
        other => panic!("expected Mutation, got {other:?}"),
    };
    assert_eq!(
        affected, 4,
        "`d < +0.0` must update exactly -NaN, -inf, -1.0 and -0.0 under total ordering"
    );
    // DELETE through the index must touch the same rows the predicate selects.
    let deleted = match s
        .execute_params(
            "DELETE FROM f WHERE d >= $1",
            &[Value::Float64(f64::INFINITY)],
        )
        .unwrap()
    {
        SqlResult::Mutation { rows_affected } => rows_affected,
        other => panic!("expected Mutation, got {other:?}"),
    };
    assert_eq!(
        deleted, 2,
        "under total order `d >= +inf` is exactly +inf and +NaN: -NaN sorts below -inf"
    );

    // A composite index with the float as a trailing key column must agree too.
    s.execute("CREATE TABLE c (g BIGINT NOT NULL, d DOUBLE, tag BIGINT NOT NULL)")
        .unwrap();
    for (tag, v) in [(0i64, -0.0f64), (1, 0.0), (2, -1.0), (3, 1.0)] {
        s.execute_params(
            "INSERT INTO c VALUES (7, $1, $2)",
            &[Value::Float64(v), Value::Int64(tag)],
        )
        .unwrap();
    }
    let composite_before = query_rows(
        s.execute_params(
            "SELECT tag FROM c WHERE g = 7 AND d < $1 ORDER BY tag",
            &[Value::Float64(0.0)],
        )
        .unwrap(),
    );
    s.execute("CREATE INDEX c_gd ON c (g, d)").unwrap();
    let composite_after = query_rows(
        s.execute_params(
            "SELECT tag FROM c WHERE g = 7 AND d < $1 ORDER BY tag",
            &[Value::Float64(0.0)],
        )
        .unwrap(),
    );
    assert_eq!(
        composite_after, composite_before,
        "a composite index changed which rows a trailing float bound selects"
    );
    assert_eq!(
        composite_after,
        vec![vec![Value::Int64(0)], vec![Value::Int64(2)]],
        "`d < +0.0` must select -0.0 and -1.0"
    );

    // A UNIQUE float index must treat the two zeros as distinct, matching scalar `=`.
    s.execute("CREATE TABLE u (d DOUBLE)").unwrap();
    s.execute("CREATE UNIQUE INDEX u_d ON u (d)").unwrap();
    s.execute_params("INSERT INTO u VALUES ($1)", &[Value::Float64(0.0)])
        .unwrap();
    s.execute_params("INSERT INTO u VALUES ($1)", &[Value::Float64(-0.0)])
        .unwrap();
    let dup = s.execute_params("INSERT INTO u VALUES ($1)", &[Value::Float64(0.0)]);
    assert!(
        matches!(dup, Err(Error::UniqueViolation { .. })),
        "a genuine duplicate must still be rejected: {dup:?}"
    );
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM u").unwrap()),
        vec![vec![Value::Int64(2)]],
        "a UNIQUE float index must accept both signed zeros"
    );

    drop(s);
    drop(db);

    // The same answers must survive reopen.
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    let rows = query_rows(
        s.execute_params(
            "SELECT tag FROM f WHERE d < $1 ORDER BY tag",
            &[Value::Float64(0.0)],
        )
        .unwrap(),
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(100)],
            vec![Value::Int64(101)],
            vec![Value::Int64(102)],
            vec![Value::Int64(103)],
        ],
        "reopened index returned the wrong rows below +0.0"
    );
    assert_eq!(
        query_rows(
            s.execute_params(
                "SELECT tag FROM c WHERE g = 7 AND d < $1 ORDER BY tag",
                &[Value::Float64(0.0)],
            )
            .unwrap(),
        ),
        vec![vec![Value::Int64(0)], vec![Value::Int64(2)]]
    );
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// SQL-01: clauses the parser accepts but the engine does not implement must be rejected at
/// bind time rather than silently producing an ordinary immediate B+ tree index.
#[test]
fn sql_rejects_deferred_constraints_and_non_btree_index_methods() {
    let dir = temp_dir("unsupported_options");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    let rejected = [
        "CREATE TABLE t1 (id BIGINT UNIQUE DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE t2 (id BIGINT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE t3 (id BIGINT NOT NULL, PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE t4 (id BIGINT, UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE t5 (id BIGINT, UNIQUE (id) INITIALLY DEFERRED)",
        "CREATE TABLE t6 (id BIGINT NOT NULL, PRIMARY KEY (id) NOT ENFORCED)",
    ];
    for sql in rejected {
        let err = s.execute(sql).unwrap_err();
        let text = err.to_string();
        assert!(
            matches!(err, Error::SqlPlan(_))
                && (text.contains("deferred") || text.contains("NOT ENFORCED")),
            "`{sql}` should have been rejected as unsupported, got {err:?}"
        );
    }
    // Nothing from a rejected statement may reach the catalog.
    assert!(
        db.list_tables().is_empty(),
        "a rejected DDL created a table"
    );
    assert!(
        db.all_indexes().is_empty(),
        "a rejected DDL created an index"
    );

    // Characteristics that describe what the engine actually does stay accepted.
    s.execute(
        "CREATE TABLE ok (id BIGINT NOT NULL, email VARCHAR, PRIMARY KEY (id) NOT DEFERRABLE)",
    )
    .unwrap();
    s.execute("CREATE TABLE ok2 (id BIGINT, UNIQUE (id) INITIALLY IMMEDIATE)")
        .unwrap();

    // Index access methods: only the B+ tree, explicitly or by default. `sqlparser` stores
    // `USING` in a different AST field depending on whether it precedes or follows the column
    // list, so both spellings have to be covered at every site.
    let rejected_methods = [
        "CREATE INDEX ok_email_hash ON ok USING HASH (email)",
        "CREATE INDEX ok_email_hash ON ok (email) USING HASH",
        "CREATE INDEX ok_email_hash ON ok (email) USING HASH COMMENT 'c'",
        "CREATE UNIQUE INDEX ok_email_hash ON ok (email) USING HASH",
        "CREATE INDEX ok_email_hash ON ok (email) using hash",
        "CREATE INDEX ok_email_hash ON ok (email) USING BTREE USING HASH",
        "CREATE TABLE m1 (a BIGINT, UNIQUE (a) USING HASH)",
        "CREATE TABLE m2 (a BIGINT NOT NULL, PRIMARY KEY (a) USING HASH)",
        "CREATE TABLE m3 (a BIGINT NOT NULL, PRIMARY KEY (a) USING GIN)",
        "CREATE TABLE m4 (a BIGINT, UNIQUE (a) USING BTREE USING HASH)",
    ];
    for sql in rejected_methods {
        let err = s.execute(sql).unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)) && err.to_string().contains("B+ tree"),
            "`{sql}` should have been rejected as a non-B+tree method, got {err:?}"
        );
    }
    assert!(!db.index_exists("ok_email_hash"));

    // `INCLUDE` is rejected for `CREATE INDEX`, so it must be rejected on constraints too
    // rather than silently dropping the covered columns.
    for sql in [
        "CREATE TABLE m4 (a BIGINT, b BIGINT, UNIQUE (a) INCLUDE (b))",
        "CREATE TABLE m5 (a BIGINT NOT NULL, b BIGINT, PRIMARY KEY (a) INCLUDE (b))",
    ] {
        let err = s.execute(sql).unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)) && err.to_string().contains("INCLUDE"),
            "`{sql}` should have been rejected, got {err:?}"
        );
    }

    // `CONCURRENTLY` is a blocking-behaviour promise the engine does not honour.
    let err = s
        .execute("CREATE INDEX CONCURRENTLY ok_email_conc ON ok (email)")
        .unwrap_err();
    assert!(
        matches!(err, Error::SqlPlan(_)) && err.to_string().contains("CONCURRENTLY"),
        "CREATE INDEX CONCURRENTLY should have been rejected, got {err:?}"
    );
    assert!(!db.index_exists("ok_email_conc"));
    assert_eq!(
        db.all_indexes().len(),
        2,
        "a rejected index spelling reached the catalog: {:?}",
        db.all_indexes().iter().map(|i| &i.name).collect::<Vec<_>>()
    );
    s.execute("CREATE INDEX ok_email ON ok USING BTREE (email)")
        .unwrap();
    assert!(db.index_exists("ok_email"));
    s.execute("CREATE INDEX ok_email2 ON ok (email) USING BTREE")
        .unwrap();
    assert!(db.index_exists("ok_email2"));
    s.execute("CREATE INDEX ok_email3 ON ok (email) using btree")
        .unwrap();
    assert!(db.index_exists("ok_email3"));

    // Immediate enforcement is unchanged for the constraints that were accepted.
    s.execute("INSERT INTO ok VALUES (1, 'a@example.com')")
        .unwrap();
    let err = s
        .execute("INSERT INTO ok VALUES (1, 'b@example.com')")
        .unwrap_err();
    assert!(matches!(err, Error::UniqueViolation { .. }), "got {err:?}");

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// T6: prepared-plan index invalidation was only tested for `IndexScan`, even though the same
/// stamps are recorded by indexed joins and by targeted `ON CONFLICT`. Each consumer is checked
/// here, together with the documented difference for a *targetless* `ON CONFLICT`, which
/// resolves the current unique index set at execution time and therefore carries no stamp.
#[test]
fn prepared_plans_go_on_without_an_index_unless_on_conflict_needs_it() {
    let dir = temp_dir("prepared_consumers");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL)")
        .unwrap();
    s.execute(
        "CREATE TABLE orders (oid BIGINT PRIMARY KEY, uid BIGINT NOT NULL, total BIGINT NOT NULL)",
    )
    .unwrap();
    s.execute("CREATE INDEX idx_orders_uid ON orders (uid)")
        .unwrap();
    s.execute("INSERT INTO users VALUES (1, 'ada'), (2, 'grace')")
        .unwrap();
    s.execute("INSERT INTO orders VALUES (10, 1, 100), (11, 2, 200)")
        .unwrap();

    let invalidated = |res: Result<SqlResult, Error>, what: &str| match res {
        Err(Error::StatementInvalidated(_)) => {}
        other => panic!("{what} should have been invalidated, got {other:?}"),
    };

    // 1. A join that probed the index of its right side is planned again.
    let join = s
        .prepare(
            "SELECT u.name, o.total FROM users u JOIN orders o ON o.uid = u.id WHERE u.id = $1",
        )
        .unwrap();
    assert!(
        join.plan().explain().contains("IndexNestedLoopJoin"),
        "{}",
        join.plan().explain()
    );
    assert_eq!(
        query_rows(s.execute_prepared(&join, &[Value::Int64(1)]).unwrap()),
        vec![vec![Value::VarChar("ada".into()), Value::Int64(100)]]
    );
    s.execute("DROP INDEX idx_orders_uid").unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&join, &[Value::Int64(1)]).unwrap()),
        vec![vec![Value::VarChar("ada".into()), Value::Int64(100)]]
    );
    assert!(!join.plan().explain().contains("idx_orders_uid"));

    // 2. A targeted `ON CONFLICT (col)` stamps the unique index that backs its target.
    s.execute("CREATE TABLE inv (sku VARCHAR, qty BIGINT NOT NULL)")
        .unwrap();
    s.execute("CREATE UNIQUE INDEX inv_sku ON inv (sku)")
        .unwrap();
    let upsert = s
        .prepare(
            "INSERT INTO inv VALUES ($1, $2) ON CONFLICT (sku) DO UPDATE SET qty = EXCLUDED.qty",
        )
        .unwrap();
    s.execute_prepared(&upsert, &[Value::VarChar("a".into()), Value::Int64(1)])
        .unwrap();
    s.execute_prepared(&upsert, &[Value::VarChar("a".into()), Value::Int64(5)])
        .unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT qty FROM inv WHERE sku = 'a'").unwrap()),
        vec![vec![Value::Int64(5)]]
    );
    s.execute("DROP INDEX inv_sku").unwrap();
    invalidated(
        s.execute_prepared(&upsert, &[Value::VarChar("b".into()), Value::Int64(1)]),
        "a targeted ON CONFLICT over a dropped index",
    );
    // It works again as soon as there is such an index.
    s.execute("CREATE UNIQUE INDEX inv_sku_2 ON inv (sku)")
        .unwrap();
    s.execute_prepared(&upsert, &[Value::VarChar("a".into()), Value::Int64(9)])
        .unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT qty FROM inv WHERE sku = 'a'").unwrap()),
        vec![vec![Value::Int64(9)]]
    );

    // 3. A targetless `ON CONFLICT DO NOTHING` resolves unique indexes at execution time, so it
    //    stays valid across index changes and simply sees the new constraint set.
    s.execute("CREATE TABLE tl (k BIGINT, v BIGINT NOT NULL)")
        .unwrap();
    s.execute("CREATE UNIQUE INDEX tl_k ON tl (k)").unwrap();
    let targetless = s
        .prepare("INSERT INTO tl VALUES ($1, $2) ON CONFLICT DO NOTHING")
        .unwrap();
    s.execute_prepared(&targetless, &[Value::Int64(1), Value::Int64(1)])
        .unwrap();
    s.execute_prepared(&targetless, &[Value::Int64(1), Value::Int64(2)])
        .unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT v FROM tl WHERE k = 1").unwrap()),
        vec![vec![Value::Int64(1)]],
        "the conflicting row must not have been replaced"
    );
    s.execute("DROP INDEX tl_k").unwrap();
    s.execute_prepared(&targetless, &[Value::Int64(1), Value::Int64(3)])
        .unwrap();
    let rows = query_rows(
        s.execute("SELECT v FROM tl WHERE k = 1 ORDER BY v")
            .unwrap(),
    );
    assert_eq!(
        rows,
        vec![vec![Value::Int64(1)], vec![Value::Int64(3)]],
        "without the unique index the same key is no longer a conflict"
    );

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// T7: upsert permutations the audit found missing — a table with two distinct UNIQUE
/// constraints, a nullable composite conflict target, and a `DO UPDATE` that moves the row's
/// own primary key.
#[test]
fn sql_upsert_multiple_constraints_nullable_composites_and_key_changes() {
    let dir = temp_dir("upsert_permutations");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    // 1. Two distinct UNIQUE constraints on one table.
    s.execute(
        "CREATE TABLE accounts (
            id BIGINT PRIMARY KEY,
            email VARCHAR UNIQUE,
            handle VARCHAR UNIQUE,
            hits BIGINT NOT NULL
        )",
    )
    .unwrap();
    s.execute("INSERT INTO accounts VALUES (1, 'a@x', 'ada', 1), (2, 'g@x', 'grace', 1)")
        .unwrap();

    // Conflicting on the *other* unique index than the one named must still be an error:
    // `ON CONFLICT (email)` does not authorize replacing a row that collides on `handle`.
    let err = s
        .execute("INSERT INTO accounts VALUES (3, 'new@x', 'ada', 9) ON CONFLICT (email) DO UPDATE SET hits = EXCLUDED.hits")
        .unwrap_err();
    assert!(
        matches!(err, Error::UniqueViolation { .. }),
        "a collision on a non-target unique index must not be swallowed: {err:?}"
    );
    // The named target still works on its own index.
    s.execute("INSERT INTO accounts VALUES (3, 'a@x', 'newhandle', 9) ON CONFLICT (email) DO UPDATE SET hits = accounts.hits + EXCLUDED.hits")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute("SELECT id, handle, hits FROM accounts WHERE email = 'a@x'")
                .unwrap()
        ),
        vec![vec![
            Value::Int64(1),
            Value::VarChar("ada".into()),
            Value::Int64(10)
        ]],
        "DO UPDATE must have updated the existing row, not inserted a new one"
    );

    // 2. Nullable composite conflict target: NULLs are distinct, so they never conflict.
    s.execute("CREATE TABLE pairs (a BIGINT, b BIGINT, note VARCHAR NOT NULL)")
        .unwrap();
    s.execute("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b)")
        .unwrap();
    s.execute("INSERT INTO pairs VALUES (1, 1, 'first')")
        .unwrap();
    s.execute("INSERT INTO pairs VALUES (1, 1, 'second') ON CONFLICT (a, b) DO UPDATE SET note = EXCLUDED.note")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute("SELECT note FROM pairs WHERE a = 1 AND b = 1")
                .unwrap()
        ),
        vec![vec![Value::VarChar("second".into())]]
    );
    for _ in 0..2 {
        s.execute("INSERT INTO pairs VALUES (2, NULL, 'null-b') ON CONFLICT (a, b) DO UPDATE SET note = EXCLUDED.note")
            .unwrap();
    }
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM pairs WHERE a = 2").unwrap()),
        vec![vec![Value::Int64(2)]],
        "a NULL composite member is distinct, so both inserts must land as new rows"
    );

    // 3. A DO UPDATE that moves the conflicting row's own primary key.
    s.execute("INSERT INTO accounts VALUES (4, 'd@x', 'dora', 1)")
        .unwrap();
    s.execute("INSERT INTO accounts VALUES (4, 'd@x', 'dora', 7) ON CONFLICT (id) DO UPDATE SET id = 40, hits = EXCLUDED.hits")
        .unwrap();
    assert!(
        query_rows(s.execute("SELECT id FROM accounts WHERE id = 4").unwrap()).is_empty(),
        "the old primary key must be gone"
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT hits FROM accounts WHERE id = 40")
                .unwrap()
        ),
        vec![vec![Value::Int64(7)]]
    );
    // The moved row is reachable through both of its unique indexes.
    assert_eq!(
        query_rows(
            s.execute("SELECT id FROM accounts WHERE email = 'd@x'")
                .unwrap()
        ),
        vec![vec![Value::Int64(40)]]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT id FROM accounts WHERE handle = 'dora'")
                .unwrap()
        ),
        vec![vec![Value::Int64(40)]]
    );
    // Moving a key onto an occupied one must still be rejected.
    let err = s
        .execute("INSERT INTO accounts VALUES (40, 'd@x', 'dora', 1) ON CONFLICT (id) DO UPDATE SET id = 1")
        .unwrap_err();
    assert!(matches!(err, Error::UniqueViolation { .. }), "got {err:?}");

    drop(s);
    drop(db);

    // Everything above must survive a reopen.
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    assert_eq!(
        query_rows(
            s.execute("SELECT id FROM accounts WHERE handle = 'dora'")
                .unwrap()
        ),
        vec![vec![Value::Int64(40)]]
    );
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The cost comparison uses an index only while its matches are few, follows the current data and
/// its skew, and never changes an answer. EXPLAIN states the numbers behind either choice.
#[test]
fn access_path_follows_selectivity_skew_and_table_growth() {
    let dir = temp_dir("access_cost");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE a (id BIGINT NOT NULL UNIQUE, k BIGINT, skew INT, few INT, v BIGINT)")
        .unwrap();
    for sql in [
        "CREATE INDEX a_k ON a (k)",
        "CREATE INDEX a_skew ON a (skew)",
        "CREATE INDEX a_few ON a (few, k)",
    ] {
        s.execute(sql).unwrap();
    }
    let tid = db.table_id("a").unwrap();
    let load = |rows: std::ops::Range<i64>| {
        let mut txn = db.begin_txn();
        for i in rows {
            let k = match i % 50 {
                0 => Value::Null,
                _ => Value::Int64(i * 7_919 % 20_000),
            };
            // Half of the rows share one value. The others are nearly unique.
            let skew = if i % 2 == 0 { -1 } else { i as i32 };
            txn.insert(
                tid,
                vec![
                    Value::Int64(i),
                    k,
                    Value::Int32(skew),
                    Value::Int32((i % 4) as i32),
                    Value::Int64(i),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    };

    // A statement planned on the small table keeps its plan, and its answer, after growth.
    load(0..20);
    let stale = s.prepare("SELECT COUNT(*) FROM a WHERE few = $1").unwrap();
    assert!(stale.plan().explain().contains("IndexScan"));
    load(20..20_000);
    assert_eq!(
        query_rows(s.execute_prepared(&stale, &[Value::Int32(1)]).unwrap()),
        [vec![Value::Int64(5_000)]]
    );

    for (pred, hidden, index) in [
        ("id = 777", "id + 0 = 777", Some("a_id")),
        ("k = 777", "k + 0 = 777", Some("a_k")),
        ("k < 20", "k + 0 < 20", Some("a_k")),
        ("k BETWEEN 5 AND 30", "k + 0 BETWEEN 5 AND 30", Some("a_k")),
        ("k > 19990", "k + 0 > 19990", Some("a_k")),
        ("k > 100000", "k + 0 > 100000", Some("a_k")),
        (
            "k < 9223372036854775807",
            "k + 0 < 9223372036854775807",
            None,
        ),
        (
            "k >= -9223372036854775807",
            "k + 0 >= -9223372036854775807",
            None,
        ),
        ("k < 12000", "k + 0 < 12000", None),
        ("skew = 4001", "skew + 0 = 4001", Some("a_skew")),
        ("skew = -1", "skew + 0 = -1", None),
        ("few = 2", "few + 0 = 2", None),
        // The better of two indexes: few alone matches a quarter of the table.
        (
            "few = 2 AND k < 100",
            "few + 0 = 2 AND k + 0 < 100",
            Some("a_few"),
        ),
        (
            "skew = 4001 AND k < 12000",
            "skew + 0 = 4001 AND k + 0 < 12000",
            Some("a_skew"),
        ),
    ] {
        let sql = format!("SELECT id, v FROM a WHERE {pred} ORDER BY id");
        let plan = explain_text(&mut s, &sql);
        match index {
            Some(name) => assert!(
                plan.contains("IndexScan") && plan.contains(name),
                "{pred}:\n{plan}"
            ),
            None => assert!(
                !plan.contains("IndexScan") && plan.contains("rejected_index=a_"),
                "{pred}:\n{plan}"
            ),
        }
        assert!(
            plan.contains("index_cost=") && plan.contains("scan_cost="),
            "{pred}:\n{plan}"
        );
        assert_eq!(plan, explain_text(&mut s, &sql), "{pred}: plan must repeat");
        let full = format!("SELECT id, v FROM a WHERE {hidden} ORDER BY id");
        assert_eq!(
            query_rows(s.execute(&sql).unwrap()),
            query_rows(s.execute(&full).unwrap()),
            "{pred}"
        );
        // DML makes the same choice.
        let delete = explain_text(&mut s, &format!("DELETE FROM a WHERE {pred}"));
        assert_eq!(delete.contains("IndexScan"), index.is_some(), "{delete}");
    }

    let range = s.prepare("SELECT COUNT(*) FROM a WHERE k > $1").unwrap();
    assert!(range.plan().explain().contains("recheck_at_bind"));
    for (bound, selective) in [(19990, true), (-1, false), (19999, true), (50, false)] {
        let expected = query_rows(
            s.execute(&format!("SELECT COUNT(*) FROM a WHERE k + 0 > {bound}"))
                .unwrap(),
        );
        let actual = query_rows(s.execute_prepared(&range, &[Value::Int64(bound)]).unwrap());
        assert_eq!(actual, expected);
        let scanned = s.last_exec_stats().rows_scanned;
        assert_eq!(
            scanned < 20,
            selective,
            "k > {bound}, rows scanned {scanned}"
        );
    }

    // Parameters have no value at planning time, so the sampled distinct values decide.
    for (sql, indexed) in [
        ("SELECT v FROM a WHERE k = $1", true),
        ("SELECT v FROM a WHERE few = $1", false),
        ("SELECT v FROM a WHERE few = $1 AND k = $2", true),
        ("SELECT v FROM a WHERE k > $1", false),
    ] {
        let plan = s.prepare(sql).unwrap().plan().explain();
        assert_eq!(plan.contains("IndexScan"), indexed, "{sql}:\n{plan}");
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// FI-51: statements that were prepared while their table was empty find rows by the complete
/// unique key, and not by an index that had no match at that time.
#[test]
fn complete_unique_key_wins_although_the_table_is_still_empty() {
    for unique in [true, false] {
        let dir = temp_dir(&format!("empty_unique_{unique}"));
        let config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let kind = if unique { "UNIQUE" } else { "" };
        s.execute_batch(&format!(
            "CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT NOT NULL, title TEXT NOT NULL,
                votes BIGINT NOT NULL, PRIMARY KEY (space, id));
            CREATE {kind} INDEX by_title ON tasks (space, title)"
        ))
        .unwrap();

        let by_id = "FROM tasks WHERE space = $1 AND id = $2";
        let select = s.prepare(&format!("SELECT title, votes {by_id}")).unwrap();
        let update = "UPDATE tasks SET votes = votes + 1 WHERE space = $1 AND id = $2";
        let update = s.prepare(update).unwrap();
        let delete = s.prepare(&format!("DELETE {by_id}")).unwrap();
        for stmt in [&select, &update, &delete] {
            let plan = stmt.plan().explain();
            assert!(plan.contains("index=tasks_pkey"), "{plan}");
        }
        let by_title = "SELECT id FROM tasks WHERE space = $1 AND title = $2";
        let by_title = s.prepare(by_title).unwrap();
        if unique {
            let plan = by_title.plan().explain();
            assert!(plan.contains("index=by_title"), "{plan}");
        }

        s.execute(
            "INSERT INTO tasks SELECT 1, g, 'task ' || g, 0 FROM generate_series(1, 10000) AS g",
        )
        .unwrap();
        let key = [Value::Int64(1), Value::Int64(5000)];
        let one = SqlResult::Mutation { rows_affected: 1 };
        assert_eq!(s.execute_prepared(&update, &key).unwrap(), one);
        assert_eq!(s.last_exec_stats().rows_scanned, 1);
        let rows = query_rows(s.execute_prepared(&select, &key).unwrap());
        let title = || Value::VarChar("task 5000".into());
        assert_eq!(rows, [vec![title(), Value::Int64(1)]]);
        assert_eq!(s.last_exec_stats().rows_scanned, 1);
        let rows = s.execute_prepared(&by_title, &[Value::Int64(1), title()]);
        assert_eq!(query_rows(rows.unwrap()), [vec![Value::Int64(5000)]]);
        if unique {
            assert_eq!(s.last_exec_stats().rows_scanned, 1);
        }
        assert_eq!(s.execute_prepared(&delete, &key).unwrap(), one);
        assert_eq!(s.last_exec_stats().rows_scanned, 1);
        let rows = s.execute("SELECT id, votes FROM tasks WHERE id BETWEEN 4999 AND 5001");
        let mut rows = query_rows(rows.unwrap());
        rows.sort_by_key(|row| format!("{row:?}"));
        let unchanged = |id| vec![Value::Int64(id), Value::Int64(0)];
        assert_eq!(rows, [unchanged(4999), unchanged(5001)]);

        // The same for constants that match nothing yet in a full table.
        for sql in [
            "SELECT title FROM tasks WHERE space = 9 AND id = 5",
            "UPDATE tasks SET votes = 1 WHERE space = 9 AND id = 5",
            "DELETE FROM tasks WHERE space = 9 AND id = 5",
        ] {
            let plan = explain_text(&mut s, sql);
            assert!(plan.contains("index=tasks_pkey"), "{sql}:\n{plan}");
        }
        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn bound_range_on_a_temporary_index_switches_to_an_index_scan() {
    let dir = temp_dir("temp_range_recheck");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TEMP TABLE a (id BIGINT NOT NULL, k BIGINT);
        INSERT INTO a SELECT g, g * 7919 % 20000 FROM generate_series(0, 19999) AS g;
        CREATE INDEX a_k ON a (k)",
    )
    .unwrap();
    let range = s.prepare("SELECT COUNT(*) FROM a WHERE k > $1").unwrap();
    assert!(
        range.plan().explain().contains("recheck_at_bind"),
        "{}",
        range.plan().explain()
    );
    for (bound, selective) in [(19990, true), (-1, false), (19999, true), (50, false)] {
        let expected = query_rows(
            s.execute(&format!("SELECT COUNT(*) FROM a WHERE k + 0 > {bound}"))
                .unwrap(),
        );
        let actual = query_rows(s.execute_prepared(&range, &[Value::Int64(bound)]).unwrap());
        assert_eq!(actual, expected);
        let scanned = s.last_exec_stats().rows_scanned;
        assert_eq!(
            scanned < 20,
            selective,
            "k > {bound}, rows scanned {scanned}"
        );
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn updates_and_deletes_read_a_table_like_a_query() {
    let dir = temp_dir("dml_index_choice");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL, name VARCHAR);
             INSERT INTO t SELECT i, i % 5000, i % 2, 'n' || i FROM generate_series(1, 20000) AS g(i);
             CREATE INDEX t_a_b ON t (a, b);
             CREATE INDEX t_b ON t (b)",
        )
        .unwrap();
        // How a plan reads the table: the operator, the index and its keys, but no costs.
        let access = |s: &mut SqlSession, sql: &str| {
            let plan = explain_text(s, sql);
            let scan =
                (plan.lines()).find(|line| line.contains("Scan [") || line.contains("Source ["));
            let scan = scan.expect(&plan).trim();
            match (
                scan.split_once(", projection="),
                scan.split_once("rejected_index="),
            ) {
                (Some(_), Some((_, index))) => format!("not {}", index.split_once('(').unwrap().0),
                (Some((keys, _)), None) => keys.to_string(),
                _ => scan.to_string(),
            }
        };
        for (filter, index) in [
            ("a = 7", "index=t_a_b"),
            ("7 = a AND b = 1", "index=t_a_b"),
            ("a = $1", "index=t_a_b"),
            ("a >= 10 AND 12 > a", "index=t_a_b"),
            ("a BETWEEN 10 AND 11 AND name <> 'x'", "index=t_a_b"),
            ("a = 3 AND b >= $1", "index=t_a_b"),
            ("a = 7 AND id = 7", "index=t_pkey"),
            ("a = 7 AND b = 1 AND _row_id > 5", "index=t_a_b"),
            ("a = 7.0", "index=t_a_b"),
            ("a IN (7)", "index=t_a_b"),
            ("id IN ($1)", "index=t_pkey"),
            ("NOT (a <> 7)", "index=t_a_b"),
            (
                "NOT (a < 4990) AND NOT (b IS NOT NULL AND name IS NULL)",
                "index=t_a_b",
            ),
            ("NOT (name IS NOT NULL)", "PaxMorselSource [table=t"),
            // Half of all rows, which is cheaper to scan.
            ("b = 1", "not t_b"),
            ("a > 3", "not t_a_b"),
            // No index can help.
            ("name = 'n7'", "PaxMorselSource [table=t"),
            ("a + 1 = 7", "PaxMorselSource [table=t"),
        ] {
            let read = access(
                &mut s,
                &format!("SELECT id, a, b, name FROM t WHERE {filter}"),
            );
            assert!(read.contains(index), "{filter}: {read}");
            for write in ["UPDATE t SET name = 'y' WHERE", "DELETE FROM t WHERE"] {
                let found = access(&mut s, &format!("{write} {filter}"));
                assert_eq!(found, read, "{write} {filter}");
            }
        }
        // The keys that the scan gets are right.
        let changed = s
            .execute("UPDATE t SET name = 'y' WHERE a BETWEEN 10 AND 11 AND b = 1")
            .unwrap();
        assert!(
            matches!(changed, SqlResult::Mutation { rows_affected: 4 }),
            "{changed:?}"
        );
        let deleted = s
            .execute("DELETE FROM t WHERE 7 = a AND id > 5007")
            .unwrap();
        assert!(
            matches!(deleted, SqlResult::Mutation { rows_affected: 2 }),
            "{deleted:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-3, PL-5: conditions that read other ranges of an index than `=` and one pair of bounds. The
/// rows are those of a scan of the table, for a prepared query, a `DELETE` and a view.
#[test]
fn lists_patterns_null_and_rows_read_ranges_of_an_index() {
    let dir = temp_dir("key_ranges");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, state BIGINT, name VARCHAR, at BIGINT, pad VARCHAR)",
            "INSERT INTO t SELECT n, CASE WHEN n % 1000 = 0 THEN NULL ELSE n % 500 END, n % 3,
                 'name' || CAST(n AS VARCHAR), n / 4, 'a longer text, as many tables have it, so that reading all rows is not that cheap'
             FROM generate_series(1, 20000) AS g(n)",
            "CREATE INDEX by_space ON t (space, state)",
            "CREATE INDEX by_name ON t (name)",
            "CREATE INDEX by_time ON t (at, id)",
        ] {
            s.execute(sql).unwrap();
        }
        let text = |text: &str| Value::VarChar(text.into());
        let int = Value::Int64;
        for (filter, params, keys, count) in [
            ("space IN (3, 4)", vec![], "eq_prefix=[IN (3, 4)]", 80),
            (
                "space = 3 OR space = 4",
                vec![],
                "eq_prefix=[IN (3, 4)]",
                80,
            ),
            (
                "space IN ($1, $2) AND state = 1",
                vec![int(4), int(3)],
                "eq_prefix=[IN ($1, $2), 1]",
                27,
            ),
            // Equal values and `NULL` in parameters.
            (
                "space IN ($1, $2)",
                vec![int(3), int(3)],
                "eq_prefix=[IN ($1, $2)]",
                40,
            ),
            (
                "space IN ($1, $2)",
                vec![Value::Null, int(3)],
                "eq_prefix=[IN ($1, $2)]",
                40,
            ),
            (
                "space IN ($1, $2)",
                vec![Value::Float64(3.5), int(3)],
                "eq_prefix=[IN ($1, $2)]",
                40,
            ),
            (
                "space IN (3, 4) AND state IN (0, 1)",
                vec![],
                "eq_prefix=[IN (3, 4), IN (0, 1)]",
                54,
            ),
            ("space = ANY(ARRAY[3, 4])", vec![], "eq_prefix=[ANY(", 80),
            ("space IS NULL", vec![], "eq_prefix=[IS NULL]", 20),
            (
                "space IS NULL AND state = 1",
                vec![],
                "eq_prefix=[IS NULL, 1]",
                7,
            ),
            ("name LIKE 'name199%'", vec![], "range=LIKE 'name199%'", 111),
            ("name LIKE $1", vec![text("name199%")], "range=LIKE $1", 111),
            // All of them, so the scan reads the table after all.
            ("name LIKE $1", vec![text("%")], "range=LIKE $1", 20_000),
            ("name LIKE $1", vec![Value::Null], "range=LIKE $1", 0),
            (
                "name LIKE 'name199_9'",
                vec![],
                "range=LIKE 'name199_9'",
                10,
            ),
            (
                "space = 3 OR name = 'name77'",
                vec![],
                "eq_prefix=[3], or index=by_name, eq_prefix=['name77']",
                41,
            ),
            // The same rows in both indexes, and twice the same index.
            (
                "space = 3 OR name = 'name3'",
                vec![],
                "eq_prefix=[3], or index=by_name",
                40,
            ),
            (
                "space = $1 OR name = $2 OR space IS NULL",
                vec![int(3), text("name77")],
                "or index=by_name, eq_prefix=[$2], or index=by_space, eq_prefix=[IS NULL]",
                61,
            ),
            // Too many rows when it runs, so the scan reads the table.
            (
                "space = 3 OR name LIKE $1",
                vec![text("%")],
                "or index=by_name, range=LIKE $1",
                20_000,
            ),
            (
                "space = 3 AND state = 1 OR space = 4 AND state = 2",
                vec![],
                "eq_prefix=[3, 1], or index=by_space, eq_prefix=[4, 2]",
                26,
            ),
            (
                "state = 1 AND (space = 3 OR name = 'name7')",
                vec![],
                "eq_prefix=[3, 1], or index=by_name",
                14,
            ),
            // The common condition is the key.
            (
                "(space = 3 AND id < 5000) OR (space = 3 AND id > 15000)",
                vec![],
                "eq_prefix=[3]",
                20,
            ),
            (
                "(at, id) < (10, 42)",
                vec![],
                "range=(..,10), or index=by_time, eq_prefix=[10], range=(..,42)",
                41,
            ),
        ] {
            let sql = format!("SELECT id FROM t WHERE {filter}");
            let plan = explain_text(&mut s, &sql);
            assert!(plan.contains("IndexScan"), "{plan}");
            assert!(plan.contains(keys), "{keys} is not in {plan}");
            let ids = |result| {
                let mut ids: Vec<_> = (query_rows(result).iter())
                    .map(|row| match row[0] {
                        Value::Int64(id) => id,
                        ref other => panic!("{other:?}"),
                    })
                    .collect();
                ids.sort_unstable();
                ids
            };
            let plain = s.prepare_unoptimized(&sql).unwrap();
            let expected = ids(s.execute_prepared(&plain, &params).unwrap());
            assert_eq!(expected.len(), count, "{filter}");
            let plan = s.prepare(&sql).unwrap();
            assert_eq!(
                ids(s.execute_prepared(&plan, &params).unwrap()),
                expected,
                "{filter}"
            );
            s.execute("BEGIN").unwrap();
            let delete = format!("DELETE FROM t WHERE {filter} RETURNING id");
            assert_eq!(
                ids(s.execute_params(&delete, &params).unwrap()),
                expected,
                "{filter}"
            );
            s.execute("ROLLBACK").unwrap();
            if params.is_empty() {
                s.execute(&format!("CREATE MATERIALIZED VIEW v IN MEMORY AS {sql}"))
                    .unwrap();
                assert_eq!(
                    ids(s.execute("SELECT id FROM v").unwrap()),
                    expected,
                    "{filter}"
                );
                s.execute("DROP MATERIALIZED VIEW v").unwrap();
            }
        }
        for filter in [
            // No index helps with the second part.
            "space = 3 OR state = 1",
            // The other part can fail, and must do so for the same rows as without an index.
            "space = 3 OR name = 'name7' AND 10 / state < 5",
            "name ILIKE 'name199%'",
            "name NOT LIKE 'name199%'",
            "name LIKE '%99'",
            "space IS NOT NULL",
        ] {
            let plan = explain_text(&mut s, &format!("SELECT id FROM t WHERE {filter}"));
            assert!(plan.contains("PaxMorselSource"), "{plan}");
        }
        // The error is the same as without an index.
        let plan = s.prepare("SELECT id FROM t WHERE name LIKE $1").unwrap();
        let error = s.execute_prepared(&plan, &[int(1)]).unwrap_err();
        assert!(error.to_string().contains("VARCHAR"), "{error}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-4: the condition that both parts of the `OR` have becomes the key of a hash join.
#[test]
fn a_join_uses_the_common_condition_of_an_or_as_its_key() {
    let dir = temp_dir("common_condition");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, tier BIGINT)")
            .unwrap();
        s.execute("INSERT INTO t SELECT n, n % 7 FROM generate_series(1, 100) AS g(n)")
            .unwrap();
        for join in ["JOIN", "LEFT JOIN"] {
            let sql = format!(
                "SELECT a.id, b.id FROM t a {join} t b
                 ON (a.tier = b.tier AND a.id < 5) OR (a.tier = b.tier AND b.id > 95) ORDER BY 1, 2"
            );
            let plan = explain_text(&mut s, &sql);
            assert!(
                plan.contains("HashJoin") && plan.contains("probe_keys=[tier]"),
                "{plan}"
            );
            let plain = s.prepare_unoptimized(&sql).unwrap();
            let expected = query_rows(s.execute_prepared(&plain, &[]).unwrap());
            assert!(expected.len() > 100);
            assert_eq!(query_rows(s.execute(&sql).unwrap()), expected);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
