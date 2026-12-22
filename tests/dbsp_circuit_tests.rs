//! Comprehensive Phase 5 integration tests for the composable out-of-core `ColumnarSpine` +
//! `PlanGraph -> DbspCircuit` materialized view engine (`REFRESH SYNC`, `REFRESH ASYNC`,
//! `SpineScanSource`, `EXPLAIN DBSP`, and `open_view_cdc_reader`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use fdb::dbsp::AbelianGroup;
use fdb::{
    ArrowZSetBatch, CdcEntry, Database, DbConfig, Error, ExecutionConfig, GroupCommitConfig,
    MaterializedView, RowTuple, SpineSnapshot, SqlResult, SqlSession, Value, ZSet, values_to_tuple,
};

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fdb_p5_{name}_{}_{}", std::process::id(), n));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn path(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn query_rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected SqlResult::Query, got {other:?}"),
    }
}

fn explain_text(res: SqlResult) -> String {
    query_rows(res)
        .into_iter()
        .map(|mut r| match r.remove(0) {
            Value::VarChar(s) => s,
            other => panic!("expected VarChar in EXPLAIN, got {other:?}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Bitwise multiset comparison of SQL query results (distinguishes `-0.0` vs `+0.0`, `NaN` bits,
/// `NULL`s, and exact multiplicities).
fn rows_to_multiset(rows: Vec<Vec<Value>>) -> BTreeMap<RowTuple, usize> {
    let mut map = BTreeMap::new();
    for r in rows {
        *map.entry(values_to_tuple(&r)).or_insert(0) += 1;
    }
    map
}

fn assert_view_matches_sql(session: &mut SqlSession, view_name: &str, defining_sql: &str) {
    let mv_rows = query_rows(
        session
            .execute(&format!("SELECT * FROM {view_name}"))
            .unwrap_or_else(|e| panic!("SELECT * FROM {view_name} failed: {e}")),
    );
    let sql_rows = query_rows(
        session
            .execute(defining_sql)
            .unwrap_or_else(|e| panic!("defining SQL for {view_name} failed: {e}")),
    );
    assert_eq!(
        rows_to_multiset(mv_rows),
        rows_to_multiset(sql_rows),
        "materialized view '{view_name}' diverged from fresh SQL execution:\n  SQL: {defining_sql}"
    );
}

fn snapshot_to_zset(snap: &SpineSnapshot) -> ZSet<RowTuple> {
    let cancel = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancel).unwrap();
    let mut z = ZSet::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let az = ArrowZSetBatch::new(eb.batch, eb.weights.unwrap()).unwrap();
        z.add_assign(&az.to_zset().unwrap());
    }
    z
}

// ============================================================================
// 1. Algebraic Equivalence: Linear, Joins (Inner/Cross/Left/Semi/Anti), Set Ops
// ============================================================================

#[test]
fn algebraic_equivalence_linear_joins_and_set_ops() {
    let dir = TestDir::new("alg_joins_setops");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE users (id INT, name VARCHAR, dept_id BIGINT, joined_ts TIMESTAMP);
         CREATE TABLE depts (dept_id UINT64, label VARCHAR, budget FLOAT64);
         CREATE TABLE tags (uid INT, tag VARCHAR, active BOOL, score INT);
         CREATE TABLE events (id INT, ts_str VARCHAR);

         INSERT INTO depts VALUES
             (10, 'eng', 500.0),
             (20, 'ops', 200.0),
             (30, 'fin', 300.0),
             (NULL, 'ghost', 0.0);
         INSERT INTO users VALUES
             (1, 'alice', 10, TIMESTAMP '2025-01-01 00:00:00'),
             (2, 'bob', 10, TIMESTAMP '2025-01-02 00:00:00'),
             (3, 'carol', 20, TIMESTAMP '2025-01-03 00:00:00'),
             (4, 'dave', 99, TIMESTAMP '2025-01-04 00:00:00'),
             (5, 'eve', NULL, TIMESTAMP '2025-01-05 00:00:00');
         INSERT INTO tags VALUES
             (1, 'rust', true, 10),
             (1, 'db', true, 20),
             (2, 'rust', false, 5),
             (3, 'sql', true, 15);
         INSERT INTO events VALUES
             (1, '2025-01-01 00:00:00'),
             (2, '2025-01-03 00:00:00');",
    )
    .unwrap();

    let views: Vec<(&str, &str)> = vec![
        // Stateless linear projection + CASE + COALESCE + CAST
        (
            "mv_linear",
            "SELECT id, UPPER(name) AS uname, COALESCE(dept_id, -1) AS did, \
             CASE WHEN id % 2 = 0 THEN 'even' ELSE 'odd' END AS parity \
             FROM users WHERE id >= 2",
        ),
        // 3-way INNER JOIN with mixed numeric keys (BIGINT = UINT64) + residual predicate
        (
            "mv_three_way",
            "SELECT u.id, u.name, d.label, t.tag, t.score \
             FROM users u \
             JOIN depts d ON u.dept_id = d.dept_id \
             JOIN tags t ON u.id = t.uid AND t.score > 6 \
             WHERE d.budget >= 200.0",
        ),
        // Self-join
        (
            "mv_self_join",
            "SELECT a.id AS id1, b.id AS id2 \
             FROM users a JOIN users b ON a.dept_id = b.dept_id AND a.id < b.id",
        ),
        // Cross join (small)
        (
            "mv_cross",
            "SELECT u.id, e.id AS eid FROM users u CROSS JOIN events e WHERE u.id <= 3",
        ),
        // Timestamp = VarChar join
        (
            "mv_ts_join",
            "SELECT u.name, e.id AS eid FROM users u JOIN events e ON u.joined_ts = e.ts_str",
        ),
        // LEFT JOIN with NULL keys & residual predicate
        (
            "mv_left_join",
            "SELECT u.id, u.name, t.tag, t.score \
             FROM users u LEFT JOIN tags t ON u.id = t.uid AND t.active = true",
        ),
        // IS NOT DISTINCT FROM join (NULL matches NULL)
        (
            "mv_null_safe_join",
            "SELECT u.name, d.label FROM users u JOIN depts d ON u.dept_id IS NOT DISTINCT FROM d.dept_id",
        ),
        // EXISTS (Semi) & NOT EXISTS (Anti)
        (
            "mv_semi",
            "SELECT u.id, u.name FROM users u WHERE EXISTS (SELECT 1 FROM tags t WHERE t.uid = u.id AND t.active = true)",
        ),
        (
            "mv_anti",
            "SELECT u.id, u.name FROM users u WHERE NOT EXISTS (SELECT 1 FROM tags t WHERE t.uid = u.id AND t.active = true)",
        ),
        // IN / NOT IN (non-nullable)
        (
            "mv_in",
            "SELECT id, name FROM users WHERE id IN (SELECT uid FROM tags WHERE score >= 10)",
        ),
        // Set ops: UNION ALL, UNION, INTERSECT, EXCEPT (exercises negative weights!)
        (
            "mv_union_all",
            "SELECT id FROM users WHERE id <= 3 UNION ALL SELECT uid AS id FROM tags",
        ),
        (
            "mv_union",
            "SELECT id FROM users WHERE id <= 3 UNION SELECT uid AS id FROM tags",
        ),
        (
            "mv_intersect",
            "SELECT id FROM users INTERSECT SELECT uid AS id FROM tags WHERE active = true",
        ),
        (
            "mv_except",
            "SELECT id FROM users EXCEPT SELECT uid AS id FROM tags WHERE active = true",
        ),
    ];

    for &(name, sql) in &views {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
            .unwrap_or_else(|e| panic!("failed to create view {name}: {e}"));
    }

    let check_all = |s: &mut SqlSession| {
        for &(name, sql) in &views {
            assert_view_matches_sql(s, name, sql);
        }
    };

    // Initial seeded equivalence
    check_all(&mut s);

    // Step 1: Multi-table simultaneous transaction (exercises dL join dR, LEFT 0->1->2, EXCEPT transitions)
    s.execute_batch(
        "BEGIN;
         INSERT INTO users VALUES (6, 'frank', 30, TIMESTAMP '2025-01-01 00:00:00');
         INSERT INTO tags VALUES (4, 'new', true, 12), (4, 'extra', true, 25), (6, 'go', true, 8);
         INSERT INTO depts VALUES (99, 'lab', 900.0);
         COMMIT;",
    )
    .unwrap();
    check_all(&mut s);

    // Step 2: Rolled-back transaction must leave every view untouched
    s.execute_batch(
        "BEGIN;
         INSERT INTO users VALUES (99, 'ghost', 10, TIMESTAMP '2025-01-01 00:00:00');
         DELETE FROM tags WHERE uid = 1;
         ROLLBACK;",
    )
    .unwrap();
    check_all(&mut s);

    // Step 3: Updates flipping NULLs, active flags, join keys, and shrinking right side 2->1->0
    s.execute_batch(
        "UPDATE tags SET active = false WHERE uid = 4 AND tag = 'new';
         UPDATE users SET dept_id = NULL WHERE id = 2;
         UPDATE depts SET budget = 150.0 WHERE dept_id = 20;",
    )
    .unwrap();
    check_all(&mut s);

    // Step 4: Delete remaining active tag for uid=4 (LEFT 1->0 -> NULL-padded row reappears!)
    // and delete all tags for uid=1 (EXCEPT transitions uid=1 back into positive!).
    s.execute_batch(
        "DELETE FROM tags WHERE uid = 4;
         DELETE FROM tags WHERE uid = 1;
         DELETE FROM events WHERE id = 1;",
    )
    .unwrap();
    check_all(&mut s);

    // Step 5: ALTER TABLE ADD COLUMN on source tables while views are live
    s.execute("ALTER TABLE users ADD COLUMN note VARCHAR DEFAULT 'ok'")
        .unwrap();
    s.execute("INSERT INTO users VALUES (7, 'grace', 10, TIMESTAMP '2025-01-03 00:00:00', 'hi')")
        .unwrap();
    s.execute("INSERT INTO tags VALUES (7, 'cpp', true, 30)")
        .unwrap();
    check_all(&mut s);
}

// ============================================================================
// 2. Algebraic Equivalence: GROUP BY, HAVING, DISTINCT Aggs, Exact Float Retraction
// ============================================================================

#[test]
fn algebraic_equivalence_group_by_having_distinct_and_float_retraction() {
    let dir = TestDir::new("alg_groupby_float");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE metrics (
            grp VARCHAR,
            x INT,
            y BIGINT,
            u UINT64,
            f FLOAT64
        );",
    )
    .unwrap();

    // Create views while table is EMPTY to test ungrouped empty-table semantics!
    let views: Vec<(&str, &str)> = vec![
        (
            "mv_ungrouped",
            "SELECT COUNT(*) AS c_all, COUNT(x) AS c_x, SUM(y) AS sum_y, \
             AVG(y) AS avg_y, MIN(x) AS min_x, MAX(x) AS max_x FROM metrics",
        ),
        (
            "mv_grouped_having",
            "SELECT grp, COUNT(*) AS cnt, COUNT(x + 1) AS cnt_expr, SUM(y) AS sum_y, \
             SUM(u) AS sum_u, AVG(y) AS avg_y, MIN(f) AS min_f, MAX(f) AS max_f \
             FROM metrics GROUP BY grp HAVING COUNT(*) >= 1",
        ),
        (
            "mv_distinct_aggs",
            "SELECT grp, COUNT(DISTINCT x) AS cd_x, SUM(DISTINCT y) AS sd_y, \
             AVG(DISTINCT y) AS ad_y FROM metrics GROUP BY grp",
        ),
        (
            "mv_float_exact",
            "SELECT grp, SUM(f) AS sum_f, AVG(f) AS avg_f, MIN(f) AS min_f, MAX(f) AS max_f \
             FROM metrics GROUP BY grp",
        ),
    ];

    for &(name, sql) in &views {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
            .unwrap();
    }

    let check_all = |s: &mut SqlSession| {
        for &(name, sql) in &views {
            assert_view_matches_sql(s, name, sql);
        }
    };

    // Empty table: mv_ungrouped MUST have 1 row: (0, 0, NULL, NULL, NULL, NULL)!
    check_all(&mut s);
    assert_eq!(
        query_rows(s.execute("SELECT * FROM mv_ungrouped").unwrap()),
        vec![vec![
            Value::Int64(0),
            Value::Int64(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );

    // Insert all-NULL group + normal group + duplicates for DISTINCT + signed zeros & catastrophic cancellation
    let tid = db.table_id("metrics").unwrap();
    let (r_big, r_nan, r_inf, r_neg_zero) = {
        let mut txn = db.begin_txn();
        // Group 'nulls': all NULL value columns -> SUM must be NULL, not 0!
        txn.insert(
            tid,
            vec![
                Value::VarChar("nulls".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        )
        .unwrap();
        // Group 'a': duplicates + UINT64
        txn.insert(
            tid,
            vec![
                Value::VarChar("a".into()),
                Value::Int32(10),
                Value::Int64(100),
                Value::UInt64(50),
                Value::Float64(0.0),
            ],
        )
        .unwrap();
        txn.insert(
            tid,
            vec![
                Value::VarChar("a".into()),
                Value::Int32(10),
                Value::Int64(100),
                Value::UInt64(75),
                Value::Float64(1.0),
            ],
        )
        .unwrap();
        let r_big = txn
            .insert(
                tid,
                vec![
                    Value::VarChar("a".into()),
                    Value::Int32(20),
                    Value::Int64(200),
                    Value::UInt64(25),
                    Value::Float64(1e16),
                ],
            )
            .unwrap();
        let r_neg_zero = txn
            .insert(
                tid,
                vec![
                    Value::VarChar("a".into()),
                    Value::Int32(30),
                    Value::Int64(300),
                    Value::UInt64(10),
                    Value::Float64(-0.0),
                ],
            )
            .unwrap();
        // Group 'special': NaN + +Inf + finite value
        txn.insert(
            tid,
            vec![
                Value::VarChar("special".into()),
                Value::Int32(1),
                Value::Int64(5),
                Value::UInt64(1),
                Value::Float64(42.5),
            ],
        )
        .unwrap();
        let r_nan = txn
            .insert(
                tid,
                vec![
                    Value::VarChar("special".into()),
                    Value::Int32(2),
                    Value::Int64(6),
                    Value::UInt64(2),
                    Value::Float64(f64::NAN),
                ],
            )
            .unwrap();
        let r_inf = txn
            .insert(
                tid,
                vec![
                    Value::VarChar("special".into()),
                    Value::Int32(3),
                    Value::Int64(7),
                    Value::UInt64(3),
                    Value::Float64(f64::INFINITY),
                ],
            )
            .unwrap();
        txn.commit().unwrap();
        (r_big, r_nan, r_inf, r_neg_zero)
    };
    check_all(&mut s);

    // Verify all-NULL group returns NULL for SUM(y) and SUM(u)
    let null_grp = query_rows(
        s.execute("SELECT sum_y, sum_u FROM mv_grouped_having WHERE grp = 'nulls'")
            .unwrap(),
    );
    assert_eq!(null_grp, vec![vec![Value::Null, Value::Null]]);

    // Retract 1e16 from group 'a' -> exact sum MUST recover 1.0 (zero IEEE-754 drift!)
    // Retract -0.0 -> MIN(f) transitions bitwise from -0.0 to +0.0!
    // Retract NaN and +Inf from group 'special' -> exact finite sum MUST recover 42.5!
    {
        let mut txn = db.begin_txn();
        txn.delete(tid, r_big).unwrap();
        txn.delete(tid, r_neg_zero).unwrap();
        txn.delete(tid, r_nan).unwrap();
        txn.delete(tid, r_inf).unwrap();
        txn.commit().unwrap();
    }
    check_all(&mut s);

    let a_float = query_rows(
        s.execute("SELECT sum_f, min_f FROM mv_float_exact WHERE grp = 'a'")
            .unwrap(),
    );
    assert_eq!(a_float.len(), 1);
    match (&a_float[0][0], &a_float[0][1]) {
        (Value::Float64(sum_f), Value::Float64(min_f)) => {
            assert_eq!(sum_f.to_bits(), 1.0_f64.to_bits());
            assert_eq!(min_f.to_bits(), 0.0_f64.to_bits()); // +0.0, NOT -0.0!
        }
        other => panic!("unexpected float values: {other:?}"),
    }

    let spec_float = query_rows(
        s.execute("SELECT sum_f, avg_f FROM mv_float_exact WHERE grp = 'special'")
            .unwrap(),
    );
    assert_eq!(
        spec_float,
        vec![vec![Value::Float64(42.5), Value::Float64(42.5)]]
    );

    // Delete EVERY row -> mv_ungrouped transitions back to (0, 0, NULL, NULL, NULL, NULL)!
    s.execute("DELETE FROM metrics").unwrap();
    check_all(&mut s);
    assert_eq!(
        query_rows(s.execute("SELECT * FROM mv_ungrouped").unwrap()),
        vec![vec![
            Value::Int64(0),
            Value::Int64(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );
}

// ============================================================================
// 3. Algebraic Equivalence: WINDOW, TopK, Shared CTE, Cascading Sync -> Sync
// ============================================================================

#[test]
fn algebraic_equivalence_window_topk_cte_and_cascading_views() {
    let dir = TestDir::new("alg_win_topk_cascade");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE scores (id INT, team VARCHAR, pts BIGINT);
         CREATE TABLE bonus (team VARCHAR, mult BIGINT);
         INSERT INTO bonus VALUES ('red', 2), ('blue', 3);
         INSERT INTO scores VALUES
             (1, 'red', 100),
             (2, 'red', 100),
             (3, 'red', 80),
             (4, 'red', 60),
             (5, 'blue', 90),
             (6, 'blue', 70),
             (7, 'blue', 70),
             (8, 'blue', 50);",
    )
    .unwrap();

    let win_sql = "SELECT id, team, pts, \
        ROW_NUMBER() OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS rn, \
        RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS rnk, \
        DENSE_RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS drnk, \
        LAG(pts, 1, -1) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS prev_pts, \
        LEAD(pts, 1, -1) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS next_pts, \
        FIRST_VALUE(pts) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS top_pts, \
        LAST_VALUE(pts) OVER (PARTITION BY team ORDER BY pts DESC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cur_pts, \
        SUM(pts) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS run_sum, \
        MIN(pts) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS run_min, \
        MAX(pts) OVER (PARTITION BY team ORDER BY pts DESC, id ASC) AS run_max \
        FROM scores";

    let topk_sql = "SELECT id, team, pts FROM scores ORDER BY pts DESC, id ASC LIMIT 4 OFFSET 2";

    let cte_sql = "WITH team_totals AS ( \
            SELECT team, SUM(pts) AS tot FROM scores GROUP BY team \
        ) \
        SELECT a.team AS t1, b.team AS t2, a.tot + b.tot AS combined \
        FROM team_totals a JOIN team_totals b ON a.team < b.team";

    s.execute(&format!("CREATE MATERIALIZED VIEW mv_win AS {win_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_topk AS {topk_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_cte AS {cte_sql}"))
        .unwrap();

    // Cascading Sync -> Sync chain: mv_team_sum -> mv_weighted -> mv_top_team
    let mv1_sql = "SELECT team, COUNT(*) AS cnt, SUM(pts) AS tot FROM scores GROUP BY team";
    let mv2_sql = "SELECT m.team, m.cnt, m.tot * b.mult AS weighted \
        FROM mv_team_sum m JOIN bonus b ON m.team = b.team";
    let mv3_sql = "SELECT team, weighted FROM mv_weighted ORDER BY weighted DESC, team ASC LIMIT 1";

    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_team_sum AS {mv1_sql}"
    ))
    .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_weighted AS {mv2_sql}"
    ))
    .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_top_team AS {mv3_sql}"
    ))
    .unwrap();

    let check_all = |s: &mut SqlSession| {
        assert_view_matches_sql(s, "mv_win", win_sql);
        assert_view_matches_sql(s, "mv_topk", topk_sql);
        assert_view_matches_sql(s, "mv_cte", cte_sql);
        assert_view_matches_sql(s, "mv_team_sum", mv1_sql);
        assert_view_matches_sql(
            s,
            "mv_weighted",
            "SELECT m.team, m.cnt, m.tot * b.mult AS weighted \
             FROM (SELECT team, COUNT(*) AS cnt, SUM(pts) AS tot FROM scores GROUP BY team) m \
             JOIN bonus b ON m.team = b.team",
        );
        assert_view_matches_sql(
            s,
            "mv_top_team",
            "SELECT m.team, m.tot * b.mult AS weighted \
             FROM (SELECT team, SUM(pts) AS tot FROM scores GROUP BY team) m \
             JOIN bonus b ON m.team = b.team \
             ORDER BY weighted DESC, m.team ASC LIMIT 1",
        );
    };

    check_all(&mut s);

    // Mutate scores & bonus across multiple commits: ties, new partition 'green', TopK churn
    s.execute_batch(
        "INSERT INTO scores VALUES (9, 'green', 200), (10, 'blue', 100);
         INSERT INTO bonus VALUES ('green', 5);
         UPDATE scores SET pts = 110 WHERE id = 3;
         UPDATE bonus SET mult = 10 WHERE team = 'blue';",
    )
    .unwrap();
    check_all(&mut s);

    // Delete rows causing TopK eviction & shrinking below OFFSET later
    s.execute_batch(
        "DELETE FROM scores WHERE id IN (1, 2, 9);
         UPDATE scores SET team = 'blue' WHERE id = 4;",
    )
    .unwrap();
    check_all(&mut s);

    // Shrink table down to 1 row (< OFFSET 2) -> mv_topk must become empty!
    s.execute("DELETE FROM scores WHERE id > 3").unwrap();
    check_all(&mut s);
    assert!(
        query_rows(s.execute("SELECT * FROM mv_topk").unwrap()).is_empty(),
        "TopK with OFFSET 2 over 1 row must be empty"
    );

    // Drop protection: dropping upstream mv_team_sum or mv_weighted or base table scores must fail!
    assert!(matches!(
        s.execute("DROP MATERIALIZED VIEW mv_team_sum"),
        Err(Error::SqlExec(msg)) if msg.contains("referenced by dependent")
    ));
    assert!(matches!(
        s.execute("DROP MATERIALIZED VIEW mv_weighted"),
        Err(Error::SqlExec(msg)) if msg.contains("referenced by dependent")
    ));
    assert!(matches!(
        s.execute("DROP TABLE scores"),
        Err(Error::SqlExec(_))
    ));

    // Dropping in reverse dependency order succeeds cleanly
    s.execute("DROP MATERIALIZED VIEW mv_top_team").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_weighted").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_team_sum").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_win").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_topk").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_cte").unwrap();
    s.execute("DROP TABLE scores").unwrap();
    s.execute("DROP TABLE bonus").unwrap();
}

// ============================================================================
// 4. Pre-Commit Overflow & Cascading Error Rejection
// ============================================================================

#[test]
fn pre_commit_overflow_and_cascading_error_rejection() {
    let dir = TestDir::new("precommit_overflow");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE vals (g INT, x BIGINT, u UINT64, d BIGINT);
         INSERT INTO vals VALUES (1, 9223372036854775700, 18446744073709551610, 2);",
    )
    .unwrap();

    // 1. SUM(INT64), SUM(UINT64), and downstream division-by-zero in Project after GroupBy
    s.execute(
        "CREATE MATERIALIZED VIEW mv_sums AS \
         SELECT g, SUM(x) AS sx, SUM(u) AS su, SUM(d) AS sd FROM vals GROUP BY g",
    )
    .unwrap();
    // Cascading view: divides by sd (triggers div-by-zero when sd becomes 0) and adds 10 to sx (triggers overflow!)
    s.execute(
        "CREATE MATERIALIZED VIEW mv_cascade_check AS \
         SELECT g, 100 / sd AS ratio, sx + 10 AS shifted FROM mv_sums",
    )
    .unwrap();

    let ts_before = db.latest_commit_ts();

    // Test A: SUM(INT64) overflow aborts pre-WAL
    let err = s
        .execute("INSERT INTO vals VALUES (1, 200, 1, 1)")
        .unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(ref m) if m.contains("overflow")),
        "expected SUM(INT64) overflow, got {err:?}"
    );
    assert_eq!(db.latest_commit_ts(), ts_before);

    // Test B: SUM(UINT64) overflow aborts pre-WAL
    let err = s
        .execute("INSERT INTO vals VALUES (1, 0, 100, 1)")
        .unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(ref m) if m.contains("overflow")),
        "expected SUM(UINT64) overflow, got {err:?}"
    );
    assert_eq!(db.latest_commit_ts(), ts_before);

    // Test C: Cascading Sync view arithmetic overflow (`sx + 10`) aborts pre-WAL (even though `mv_sums` fits!)
    let err = s
        .execute("INSERT INTO vals VALUES (1, 100, 0, 1)")
        .unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(ref m) if m.contains("overflow")),
        "expected cascading INT64 overflow, got {err:?}"
    );
    assert_eq!(db.latest_commit_ts(), ts_before);

    // Test D: Cascading Sync view division-by-zero aborts pre-WAL (leaves BOTH mv_sums and vals untouched!)
    let err = s
        .execute("INSERT INTO vals VALUES (1, 0, 0, -2)")
        .unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(ref m) if m.contains("division by zero")),
        "expected cascading div-by-zero, got {err:?}"
    );
    assert_eq!(db.latest_commit_ts(), ts_before);
    assert_view_matches_sql(
        &mut s,
        "mv_sums",
        "SELECT g, SUM(x) AS sx, SUM(u) AS su, SUM(d) AS sd FROM vals GROUP BY g",
    );

    // Test E: Cancelling integer weights inside ONE transaction succeed via exact I256!
    // Current sx = i64::MAX - 107; add +500 and -520 in same txn -> net -20, fits cleanly in i64!
    s.execute_batch(
        "BEGIN;
         INSERT INTO vals VALUES (1, 500, 0, 1);
         INSERT INTO vals VALUES (1, -520, 0, 1);
         COMMIT;",
    )
    .unwrap();
    assert_eq!(db.latest_commit_ts(), ts_before + 1);
    assert_view_matches_sql(
        &mut s,
        "mv_sums",
        "SELECT g, SUM(x) AS sx, SUM(u) AS su, SUM(d) AS sd FROM vals GROUP BY g",
    );
    assert_view_matches_sql(
        &mut s,
        "mv_cascade_check",
        "SELECT g, 100 / SUM(d) AS ratio, SUM(x) + 10 AS shifted FROM vals GROUP BY g",
    );
}

// ============================================================================
// 5. Out-of-Core ColumnarSpine Stress + Oversized Spilled Window Partition
// ============================================================================

#[test]
fn out_of_core_spine_stress_and_spilled_window_partition() {
    let dir = TestDir::new("ooc_spine_stress");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: false,
        exec: ExecutionConfig {
            memory_limit_bytes: 4 * 1024 * 1024, // 4 MiB hard global cap!
            spill_trigger_ratio: 0.70,
            spine_mem_budget_bytes: 64 * 1024, // 64 KiB spine L0 RAM budget!
            target_batch_size: 256,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Arc::new(Database::open(dir.path(), cfg.clone()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE items (id INT, grp INT, score BIGINT, payload VARCHAR);
         CREATE TABLE lookup (grp INT, label VARCHAR);
         INSERT INTO lookup VALUES (0, 'g0'), (1, 'g1'), (2, 'g2'), (3, 'g3'), (4, 'g4'),
                                   (5, 'g5'), (6, 'g6'), (7, 'g7'), (8, 'g8'), (9, 'g9');",
    )
    .unwrap();

    // Create high-cardinality GroupBy (with MIN/MAX), Join, TopK, and Window views!
    let gb_sql = "SELECT grp, COUNT(*) AS c, SUM(score) AS s, MIN(score) AS lo, MAX(score) AS hi \
                  FROM items GROUP BY grp";
    let join_sql = "SELECT i.id, i.grp, l.label, i.score \
                    FROM items i JOIN lookup l ON i.grp = l.grp";
    let topk_sql = "SELECT id, grp, score FROM items ORDER BY score DESC, id ASC LIMIT 10 OFFSET 3";
    let win_sql = "SELECT id, grp, score, payload, \
                   ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) AS rn \
                   FROM items";

    s.execute(&format!("CREATE MATERIALIZED VIEW mv_gb AS {gb_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_join AS {join_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_topk AS {topk_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_win AS {win_sql}"))
        .unwrap();
    // Downstream cascading view over mv_win (receives potentially oversized window deltas!)
    s.execute(
        "CREATE MATERIALIZED VIEW mv_win_top3 AS \
         SELECT id, grp, score, rn FROM mv_win WHERE rn <= 3",
    )
    .unwrap();

    // Subscribe a view CDC reader to mv_win to verify oversized deltas stream in bounded chunks!
    let (mut win_cdc, win_init_snap) = db.open_view_cdc_reader_with_snapshot("mv_win").unwrap();
    let mut win_cdc_zset = snapshot_to_zset(&win_init_snap);
    let drain_win_cdc = |reader: &mut fdb::CdcReader, acc: &mut ZSet<RowTuple>| {
        while let Some(batch) = reader.next_batch().unwrap() {
            for entry in batch.entries {
                if let CdcEntry::ViewZSetDelta { delta, .. } = entry {
                    acc.add_assign(&snapshot_to_zset(&delta));
                }
            }
        }
    };

    let items_tid = db.table_id("items").unwrap();
    let mut inserted_rids = Vec::new();

    // Ingest 3,000 rows across 30 transactions (forcing multi-level L0->L1->L2 .spine compactions!)
    let pad = "p".repeat(120);
    for batch_idx in 0..30i64 {
        let mut txn = db.begin_txn();
        for j in 0..100i64 {
            let id = (batch_idx * 100 + j) as i32;
            let grp = id % 10;
            let score = ((id as i64 * 37) % 1000) - 250;
            let rid = txn
                .insert(
                    items_tid,
                    vec![
                        Value::Int32(id),
                        Value::Int32(grp),
                        Value::Int64(score),
                        Value::VarChar(format!("r{id:04}-{pad}")),
                    ],
                )
                .unwrap();
            inserted_rids.push(rid);
        }
        txn.commit().unwrap();
        drain_win_cdc(&mut win_cdc, &mut win_cdc_zset);
    }

    // Now force ONE SINGLE WINDOW PARTITION (grp = 99) strictly larger than the 4 MiB global cap!
    // 2,100 rows * ~2,200 bytes = ~4.62 MiB > 4 MiB memory_limit_bytes!
    let wide_payload = "W".repeat(2100);
    let mut wide_rids = Vec::new();
    for chunk in 0..3i32 {
        let mut txn = db.begin_txn();
        for k in 0..700i32 {
            let id = 10_000 + chunk * 700 + k;
            let rid = txn
                .insert(
                    items_tid,
                    vec![
                        Value::Int32(id),
                        Value::Int32(99),
                        Value::Int64(i64::from(id)),
                        Value::VarChar(format!("{id:05}-{wide_payload}")),
                    ],
                )
                .unwrap();
            wide_rids.push(rid);
        }
        txn.commit().unwrap();
        drain_win_cdc(&mut win_cdc, &mut win_cdc_zset);
    }

    // Mutate & retract inside BOTH regular groups and the oversized partition 99!
    {
        let mut txn = db.begin_txn();
        for &rid in inserted_rids.iter().step_by(13) {
            txn.delete(items_tid, rid).unwrap();
        }
        txn.delete(items_tid, wide_rids[0]).unwrap();
        txn.update(items_tid, wide_rids[500], &[(2, Value::Int64(999_999))])
            .unwrap();
        txn.commit().unwrap();
    }
    drain_win_cdc(&mut win_cdc, &mut win_cdc_zset);
    drop(win_cdc);

    // Check spine telemetry: multi-level disk compactions MUST have occurred!
    let mv_gb_stats = db.get_view("mv_gb").unwrap().spine_stats();
    let mv_win_stats = db.get_view("mv_win").unwrap().spine_stats();
    assert!(
        db.stats().spine_compactions > 0,
        "expected global spine_compactions > 0"
    );
    assert!(
        mv_win_stats.compactions > 0 && mv_win_stats.total_disk_bytes > 0,
        "expected mv_win to compact to disk: {mv_win_stats:?}"
    );
    assert!(
        mv_gb_stats.compactions > 0,
        "expected mv_gb compactions > 0: {mv_gb_stats:?}"
    );

    // Exact equivalence against full SQL recomputation!
    assert_view_matches_sql(&mut s, "mv_gb", gb_sql);
    assert_view_matches_sql(&mut s, "mv_join", join_sql);
    assert_view_matches_sql(&mut s, "mv_topk", topk_sql);
    assert_view_matches_sql(
        &mut s,
        "mv_win_top3",
        "SELECT id, grp, score, rn FROM ( \
             SELECT id, grp, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) AS rn \
             FROM items \
         ) t WHERE rn <= 3",
    );
    // Verify CDC reconstructed Z-set of mv_win matches mv_win's snapshot!
    let mv_win_snap_zset =
        snapshot_to_zset(&db.get_view("mv_win").unwrap().snapshot_output().unwrap());
    assert_eq!(win_cdc_zset, mv_win_snap_zset);

    // Drop all views and verify ZERO memory or .spine file leaks!
    drop(win_init_snap);
    drop(win_cdc_zset);
    drop(mv_win_snap_zset);
    s.execute("DROP MATERIALIZED VIEW mv_win_top3").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_win").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_topk").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_join").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_gb").unwrap();

    assert_eq!(
        db.memory_manager().used_bytes(),
        0,
        "MemoryManager leaked bytes after dropping all views"
    );
    assert_eq!(
        db.spill_manager().active_file_count(),
        0,
        "SpillManager leaked active .spine files after dropping all views"
    );

    // Plant an orphan .spine file and verify Database::open sweeps it cleanly!
    let spill_dir = db.spill_manager().dir().to_path_buf();
    drop(s);
    drop(db);
    let orphan = spill_dir.join("s_9999_1.spine");
    std::fs::write(&orphan, b"orphan").unwrap();
    assert!(orphan.exists());
    let reopened = Database::open(dir.path(), cfg).unwrap();
    assert!(!orphan.exists(), "orphan .spine file was not swept on open");
    drop(reopened);
}

// ============================================================================
// 6. Concurrent HTAP + Lock-Free Snapshot Retention + Memory Hard-Cap Rejection
// ============================================================================

#[test]
fn concurrent_htap_group_commit_lock_free_reads_and_memory_pressure() {
    let dir = TestDir::new("concurrent_htap_p5");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 100,
            max_batch_size: 16,
            ..Default::default()
        },
        exec: ExecutionConfig {
            memory_limit_bytes: 2 * 1024 * 1024, // 2 MiB tight cap
            spill_trigger_ratio: 0.70,
            spine_mem_budget_bytes: 32 * 1024,
            target_batch_size: 128,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
    let mut setup = SqlSession::new(Arc::clone(&db));
    setup
        .execute_batch(
            "CREATE TABLE orders (id INT, bucket INT, amount BIGINT, note VARCHAR);
             INSERT INTO orders VALUES (0, 0, 100, 'seed');",
        )
        .unwrap();

    // Create BOTH an OptimisticLinear view and a stateful GroupBy view
    let lin_sql = "SELECT id, bucket, amount FROM orders WHERE amount >= 50";
    let agg_sql =
        "SELECT bucket, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY bucket";
    setup
        .execute(&format!("CREATE MATERIALIZED VIEW mv_lin AS {lin_sql}"))
        .unwrap();
    setup
        .execute(&format!("CREATE MATERIALIZED VIEW mv_agg AS {agg_sql}"))
        .unwrap();

    // Hold an old SpineSnapshot across concurrent writers + compactions!
    let pinned_old_snap = db.get_view("mv_agg").unwrap().snapshot_output().unwrap();
    let pinned_before_rows = snapshot_to_zset(&pinned_old_snap);

    let tid = db.table_id("orders").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let view_reads = Arc::new(AtomicUsize::new(0));
    let olap_reads = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(8));

    let mut writers = Vec::new();
    for w in 0..4usize {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        writers.push(thread::spawn(move || {
            barrier.wait();
            let mut my_rids = Vec::new();
            for i in 0..40i64 {
                let mut txn = db.begin_txn();
                let rid = txn
                    .insert(
                        tid,
                        vec![
                            Value::Int32((w as i32) * 1000 + (i as i32) + 1),
                            Value::Int32(((w as i64 + i) % 8) as i32),
                            Value::Int64(50 + i * 5),
                            Value::VarChar(format!("w{w}-i{i}-{}", "x".repeat(80))),
                        ],
                    )
                    .unwrap();
                if let Some(&prev) = my_rids.last()
                    && i % 5 == 0
                {
                    let _ = txn.update(tid, prev, &[(2, Value::Int64(25))]);
                }
                match txn.commit() {
                    Ok(_) => my_rids.push(rid),
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        // Clean pre-WAL backpressure under tight 2 MiB cap is allowed; base table
                        // and views must remain consistent!
                    }
                    Err(e) => panic!("unexpected writer error: {e}"),
                }
            }
        }));
    }

    let mut readers = Vec::new();
    for r in 0..4usize {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        let view_reads = Arc::clone(&view_reads);
        let olap_reads = Arc::clone(&olap_reads);
        readers.push(thread::spawn(move || {
            let mut sess = SqlSession::new(db);
            barrier.wait();
            while !stop.load(Ordering::Acquire) {
                if r % 2 == 0 {
                    if sess.execute("SELECT * FROM mv_agg ORDER BY bucket").is_ok() {
                        view_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = sess.execute("SELECT COUNT(*) FROM mv_lin");
                } else if sess
                    .execute(
                        "SELECT bucket, SUM(amount) FROM orders GROUP BY bucket ORDER BY bucket",
                    )
                    .is_ok()
                {
                    olap_reads.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    for h in writers {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    for h in readers {
        h.join().unwrap();
    }

    assert!(view_reads.load(Ordering::Relaxed) > 0);
    assert!(olap_reads.load(Ordering::Relaxed) > 0);

    // Pinned pre-mutation SpineSnapshot MUST still see the exact initial state!
    assert_eq!(snapshot_to_zset(&pinned_old_snap), pinned_before_rows);
    drop(pinned_old_snap);

    // Live views must match full SQL recomputation identically!
    assert_view_matches_sql(&mut setup, "mv_lin", lin_sql);
    assert_view_matches_sql(&mut setup, "mv_agg", agg_sql);

    // Force hard-cap exhaustion during commit preparation -> verify clean pre-WAL failure & retry!
    let before: Vec<_> = ["mv_lin", "mv_agg"]
        .into_iter()
        .map(|name| {
            let view = db.get_view(name).unwrap();
            (
                name,
                view.applied_commit_ts(),
                snapshot_to_zset(&view.snapshot_output().unwrap()),
            )
        })
        .collect();
    let ts_before = db.latest_commit_ts();
    let avail = db
        .memory_manager()
        .limit_bytes()
        .saturating_sub(db.memory_manager().used_bytes());
    let mut hog = db.memory_manager().reserve("test_hog", None);
    hog.try_grow(avail.saturating_sub(64)).unwrap();
    {
        let mut txn = db.begin_txn();
        for k in 0..50i32 {
            txn.insert(
                tid,
                vec![
                    Value::Int32(90_000 + k),
                    Value::Int32(k % 8),
                    Value::Int64(500),
                    Value::VarChar("Z".repeat(256)),
                ],
            )
            .unwrap();
        }
        let res = txn.commit();
        assert!(
            matches!(res, Err(Error::MemoryLimitExceeded { .. })),
            "expected MemoryLimitExceeded under hard cap, got {res:?}"
        );
    }
    assert_eq!(
        db.latest_commit_ts(),
        ts_before,
        "failed memory-cap commit must not advance commit_ts"
    );

    // Release memory pressure -> verify views were untouched by failed commit & retry succeeds!
    drop(hog);
    for (name, watermark, rows) in before {
        let view = db.get_view(name).unwrap();
        assert_eq!(view.applied_commit_ts(), watermark);
        assert_eq!(snapshot_to_zset(&view.snapshot_output().unwrap()), rows);
    }
    assert_view_matches_sql(&mut setup, "mv_lin", lin_sql);
    assert_view_matches_sql(&mut setup, "mv_agg", agg_sql);

    setup
        .execute("INSERT INTO orders VALUES (99999, 1, 777, 'after_pressure')")
        .unwrap();
    assert_eq!(db.latest_commit_ts(), ts_before + 1);
    assert_view_matches_sql(&mut setup, "mv_lin", lin_sql);
    assert_view_matches_sql(&mut setup, "mv_agg", agg_sql);

    setup.execute("DROP MATERIALIZED VIEW mv_lin").unwrap();
    setup.execute("DROP MATERIALIZED VIEW mv_agg").unwrap();
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

// ============================================================================
// 7. ViewRefreshMode::Async: CdcConfig::enabled=false, Barriers, Vacuum, Errors
// ============================================================================

#[test]
fn async_refresh_mode_cdc_watermarks_barriers_and_error_propagation() {
    let dir = TestDir::new("async_refresh");
    // Explicitly use default config where `cdc_config.capture == CdcCaptureMode::Auto`!
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
    assert_eq!(db.cdc_config().capture, fdb::CdcCaptureMode::Auto);
    assert_eq!(db.cdc_recording_scope(), fdb::CdcRecordingScope::None);
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE a (id INT, k INT, v BIGINT);
         CREATE TABLE b (k INT, tag VARCHAR);
         CREATE TABLE unrelated (u INT);
         INSERT INTO b VALUES (1, 'one'), (2, 'two');
         INSERT INTO a VALUES (1, 1, 10), (2, 2, 20);",
    )
    .unwrap();

    // Sync view, Async view over join, and Async view referencing Sync view!
    let sync_sql = "SELECT k, SUM(v) AS sv FROM a GROUP BY k";
    let async_join_sql = "SELECT a.k, b.tag, COUNT(*) AS cnt, SUM(a.v) AS total \
                          FROM a JOIN b ON a.k = b.k GROUP BY a.k, b.tag";
    let async_over_sync_sql = "SELECT k, sv * 2 AS doubled FROM mv_sync_base";

    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_sync_base AS {sync_sql}"
    ))
    .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_async_join REFRESH ASYNC AS {async_join_sql}"
    ))
    .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_async_over_sync REFRESH ASYNC AS {async_over_sync_sql}"
    ))
    .unwrap();

    // Even with cdc.enabled == false, async views MUST pin CDC watermarks!
    assert!(
        db.cdc_stats().min_pinned_commit_ts.is_some(),
        "async views must pin the CDC log"
    );

    // Burst of commits + unrelated table commits + empty read-only commit
    let a_tid = db.table_id("a").unwrap();
    let u_tid = db.table_id("unrelated").unwrap();
    let mut rids = Vec::new();
    for i in 3..=25i32 {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(
                a_tid,
                vec![Value::Int32(i), Value::Int32((i % 2) + 1), Value::Int64(10)],
            )
            .unwrap();
        txn.commit().unwrap();
        rids.push(rid);
    }
    // Delete a few rows so VACUUM has dead slots to reclaim
    {
        let mut txn = db.begin_txn();
        for &rid in &rids[0..5] {
            txn.delete(a_tid, rid).unwrap();
        }
        txn.commit().unwrap();
    }
    // Commit on unrelated table
    let unrelated_ts = {
        let mut txn = db.begin_txn();
        txn.insert(u_tid, vec![Value::Int32(42)]).unwrap();
        txn.commit().unwrap()
    };
    // Empty commit
    let empty_ts = db.begin_txn().commit().unwrap();
    assert!(empty_ts > unrelated_ts);

    // Wait for BOTH async views to catch up through the unrelated AND empty commits!
    assert!(
        db.wait_for_view_commit_ts("mv_async_join", empty_ts, Some(Duration::from_secs(5)))
            .unwrap()
    );
    assert!(
        db.wait_for_view_commit_ts("mv_async_over_sync", empty_ts, Some(Duration::from_secs(5)))
            .unwrap()
    );
    assert!(db.view_applied_commit_ts("mv_async_join").unwrap() >= empty_ts);
    assert!(db.view_applied_commit_ts("mv_async_over_sync").unwrap() >= empty_ts);

    assert_view_matches_sql(&mut s, "mv_async_join", async_join_sql);
    assert_view_matches_sql(
        &mut s,
        "mv_async_over_sync",
        "SELECT k, SUM(v) * 2 AS doubled FROM a GROUP BY k",
    );

    // VACUUM reclaims dead base-table slots cleanly alongside async views + checkpoint
    let vac = db.vacuum(a_tid).unwrap();
    assert!(vac.slots_reclaimed >= 5);
    db.checkpoint().unwrap();

    // Error propagation in Async view: trigger SUM(INT64) overflow in an Async view on table `ov`
    s.execute("CREATE TABLE ov (k INT, x BIGINT)").unwrap();
    s.execute("INSERT INTO ov VALUES (1, 9223372036854775800)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_async_ov REFRESH ASYNC AS SELECT k, SUM(x) FROM ov GROUP BY k",
    )
    .unwrap();
    // Base table commit succeeds immediately (Async view is off commit path!), then worker fails!
    let ov_tid = db.table_id("ov").unwrap();
    let fail_ts = {
        let mut txn = db.begin_txn();
        txn.insert(ov_tid, vec![Value::Int32(1), Value::Int64(100)])
            .unwrap();
        txn.commit().unwrap()
    };
    let wait_err = db
        .wait_for_view_commit_ts("mv_async_ov", fail_ts, Some(Duration::from_secs(5)))
        .unwrap_err();
    assert!(
        matches!(wait_err, Error::SqlExec(ref m) if m.contains("overflow")),
        "expected async overflow error from wait_for_view_commit_ts, got {wait_err:?}"
    );
    assert!(db.get_view("mv_async_ov").unwrap().last_error().is_some());

    // Dropping async views stops their workers cleanly and unpins CDC watermarks!
    s.execute("DROP MATERIALIZED VIEW mv_async_ov").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_async_over_sync")
        .unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_async_join").unwrap();
    assert_eq!(
        db.cdc_stats().min_pinned_commit_ts,
        db.view_checkpoint_commit_ts("mv_sync_base").unwrap(),
        "only the checkpoint of the remaining sync view may pin the log"
    );
    s.execute("DROP MATERIALIZED VIEW mv_sync_base").unwrap();
    assert_eq!(db.cdc_stats().min_pinned_commit_ts, None);
}

// ============================================================================
// 8. Live View Output Z-Set Streaming (`open_view_cdc_reader*` & Eviction)
// ============================================================================

#[test]
fn live_view_cdc_streaming_snapshot_plus_delta_and_eviction() {
    let dir = TestDir::new("view_cdc_stream");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE sales (dept VARCHAR, amt BIGINT);
         INSERT INTO sales VALUES ('eng', 100), ('ops', 50);",
    )
    .unwrap();

    let sql = "SELECT dept, COUNT(*) AS cnt, SUM(amt) AS total FROM sales GROUP BY dept";
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_sync AS {sql}"))
        .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_async REFRESH ASYNC AS {sql}"
    ))
    .unwrap();

    // Atomic snapshot + tail subscription on BOTH Sync and Async views
    let (mut sync_reader, sync_snap) = db.open_view_cdc_reader_with_snapshot("mv_sync").unwrap();
    let (mut async_reader, async_snap) = db.open_view_cdc_reader_with_snapshot("mv_async").unwrap();
    let mut sync_state = snapshot_to_zset(&sync_snap);
    let mut async_state = snapshot_to_zset(&async_snap);

    // Spawn a blocking tailer on `open_view_cdc_reader("mv_sync")` to verify live wakeup & drop exit
    let mut blocking_reader = db.open_view_cdc_reader("mv_sync").unwrap();
    let tail_handle = thread::spawn(move || {
        let mut received_commits = Vec::new();
        while let Some(batch) = blocking_reader
            .next_batch_blocking(Some(Duration::from_secs(5)))
            .unwrap()
        {
            received_commits.push(batch.commit_ts);
        }
        received_commits
    });

    // Execute inserts, updates, deletes, and a rollback
    s.execute("INSERT INTO sales VALUES ('eng', 250)").unwrap();
    s.execute("UPDATE sales SET amt = 80 WHERE dept = 'ops'")
        .unwrap();
    s.execute_batch(
        "BEGIN;
         INSERT INTO sales VALUES ('ghost', 999);
         ROLLBACK;",
    )
    .unwrap();
    s.execute("DELETE FROM sales WHERE dept = 'ops'").unwrap();
    let last_ts = db.latest_commit_ts();

    assert!(
        db.wait_for_view_commit_ts("mv_async", last_ts, Some(Duration::from_secs(5)))
            .unwrap()
    );

    // Apply all deltas from both readers
    while let Some(batch) = sync_reader.next_batch().unwrap() {
        for e in batch.entries {
            match e {
                CdcEntry::ViewZSetDelta {
                    view_name, delta, ..
                } => {
                    assert_eq!(view_name, "mv_sync");
                    sync_state.add_assign(&snapshot_to_zset(&delta));
                }
                other => panic!("unexpected entry on view CDC reader: {other:?}"),
            }
        }
    }
    while let Some(batch) = async_reader.next_batch().unwrap() {
        for e in batch.entries {
            match e {
                CdcEntry::ViewZSetDelta {
                    view_name, delta, ..
                } => {
                    assert_eq!(view_name, "mv_async");
                    async_state.add_assign(&snapshot_to_zset(&delta));
                }
                other => panic!("unexpected entry on view CDC reader: {other:?}"),
            }
        }
    }

    let expected_zset =
        snapshot_to_zset(&db.get_view("mv_sync").unwrap().snapshot_output().unwrap());
    assert_eq!(sync_state, expected_zset);
    assert_eq!(async_state, expected_zset);
    assert_view_matches_sql(&mut s, "mv_sync", sql);
    assert_view_matches_sql(&mut s, "mv_async", sql);

    // Slow subscriber eviction test: lower queue cap to 2 batches and push 4 commits without reading
    let mv_sync: Arc<MaterializedView> = db.get_view("mv_sync").unwrap();
    mv_sync.set_cdc_buffer_limits(2, 1024 * 1024);
    let mut slow_reader = db.open_view_cdc_reader("mv_sync").unwrap();
    for i in 1..=4i64 {
        s.execute(&format!("INSERT INTO sales VALUES ('s{i}', {i})"))
            .unwrap();
    }
    let evict_err = slow_reader.next_batch().unwrap_err();
    assert!(
        matches!(evict_err, Error::CdcSlotExpired { .. }),
        "expected Error::CdcSlotExpired for evicted slow view CDC reader, got {evict_err:?}"
    );
    drop(slow_reader);
    drop(sync_reader);
    drop(async_reader);
    drop(mv_sync);

    // Dropping mv_sync MUST wake `blocking_reader.next_batch_blocking` and return `Ok(None)` cleanly!
    s.execute("DROP MATERIALIZED VIEW mv_sync").unwrap();
    let seen = tail_handle.join().unwrap();
    assert!(
        seen.len() >= 3,
        "blocking tailer should have received live commits before drop, got {seen:?}"
    );
}

// ============================================================================
// 9. EXPLAIN DBSP & Error::ViewNotIncremental Matrix
// ============================================================================

#[test]
fn explain_dbsp_and_view_not_incremental_matrix() {
    let dir = TestDir::new("explain_dbsp_matrix");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE t (id INT, k INT, x INT);
         CREATE TABLE u (k INT, y INT);",
    )
    .unwrap();

    for prefix in ["CREATE MATERIALIZED VIEW keyed AS", "EXPLAIN DBSP"] {
        let sql = format!(
            "{prefix} WITH RECURSIVE r(k) USING KEY (k) AS (SELECT 1 UNION SELECT k FROM r WHERE FALSE) SELECT * FROM r"
        );
        assert!(
            matches!(s.execute(&sql), Err(Error::ViewNotIncremental(msg)) if msg.contains("USING KEY"))
        );
    }

    // 1. EXPLAIN DBSP on SELECT with shared CTE + Join + GroupBy + TopK
    let plan = explain_text(
        s.execute(
            "EXPLAIN DBSP WITH c AS (SELECT id, k, x FROM t WHERE x > 0) \
             SELECT a.k, COUNT(*) AS cnt FROM c a JOIN c b ON a.k = b.k \
             GROUP BY a.k ORDER BY cnt DESC LIMIT 5",
        )
        .unwrap(),
    );
    assert!(plan.contains("DbspCircuit"), "missing header:\n{plan}");
    assert!(plan.contains("Stateless"), "missing Stateless:\n{plan}");
    assert!(
        plan.contains("ColumnarSpine"),
        "missing ColumnarSpine:\n{plan}"
    );
    assert!(
        plan.contains("refs=2"),
        "missing shared CTE refs=2:\n{plan}"
    );

    // 2. EXPLAIN DBSP on CREATE MATERIALIZED VIEW ... REFRESH ASYNC must NOT create the view!
    let mv_plan = explain_text(
        s.execute(
            "EXPLAIN DBSP CREATE MATERIALIZED VIEW ghost_v REFRESH ASYNC AS \
             SELECT k, SUM(x) FROM t GROUP BY k",
        )
        .unwrap(),
    );
    assert!(
        mv_plan.contains("Refresh: Async"),
        "expected Refresh: Async:\n{mv_plan}"
    );
    assert!(
        db.get_view("ghost_v").is_none(),
        "EXPLAIN DBSP must not register the view"
    );

    // 3. Invalid REFRESH mode -> Error::SqlParse
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW bad_mode REFRESH BOGUS AS SELECT x FROM t"),
        Err(Error::SqlParse(_))
    ));

    // 4. Create an Async view so we can test Sync -> Async rejection
    s.execute("CREATE MATERIALIZED VIEW v_async REFRESH ASYNC AS SELECT k, SUM(x) AS sx FROM t GROUP BY k")
        .unwrap();

    // 5. Complete Error::ViewNotIncremental matrix
    let non_incremental = [
        ("row_id_proj", "SELECT _row_id FROM t"),
        ("row_id_filter", "SELECT x FROM t WHERE _row_id > 5"),
        ("unbounded_order", "SELECT x FROM t ORDER BY x"),
        ("offset_no_limit", "SELECT x FROM t OFFSET 5"),
        ("query_param", "SELECT x FROM t WHERE x > $1"),
        (
            "scalar_subquery",
            "SELECT x, (SELECT MAX(y) FROM u) AS m FROM t",
        ),
        (
            "mark_join_in",
            "SELECT x, k IN (SELECT k FROM u) AS hit FROM t",
        ),
        ("sync_over_async", "SELECT k, sx FROM v_async"),
    ];

    for (name, query) in non_incremental {
        let create_sql = format!("CREATE MATERIALIZED VIEW mv_{name} AS {query}");
        let err = s.execute(&create_sql).unwrap_err();
        assert!(
            matches!(err, Error::ViewNotIncremental(_)),
            "expected ViewNotIncremental for `{create_sql}`, got {err:?}"
        );
        assert!(
            db.get_view(&format!("mv_{name}")).is_none(),
            "rejected view mv_{name} must not be registered"
        );

        let explain_err = s.execute(&format!("EXPLAIN DBSP {query}")).unwrap_err();
        assert!(
            matches!(explain_err, Error::ViewNotIncremental(_)),
            "expected ViewNotIncremental for `EXPLAIN DBSP {query}`, got {explain_err:?}"
        );
    }
}

#[test]
fn f006_memory_admission_wide_expander_linear_fallback_view_cdc_ring_and_async_burst() {
    let dir = TestDir::new("f006_admission");
    let mem_limit = 768 * 1024; // Tight 768 KiB cap (< 936 KiB 4-way UNION ALL commit)
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        exec: ExecutionConfig {
            memory_limit_bytes: mem_limit,
            spill_trigger_ratio: 0.70,
            spine_mem_budget_bytes: 16 * 1024,
            target_batch_size: 128,
            target_batch_bytes: 32 * 1024,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute_batch(
        "CREATE TABLE wide_src (id INT, k INT, payload VARCHAR);
         CREATE TABLE dim (k INT, tag VARCHAR);
         INSERT INTO dim VALUES (0, 'd0'), (1, 'd1'), (2, 'd2'), (3, 'd3');",
    )
    .unwrap();

    // 1. Linear UNION ALL view (exercises admitted LinearCircuitEval + clean Tier-2 fallback on
    //    oversized wide deltas, AND high-multiplicity wide PositiveWeightExpander on SELECT!).
    let union_sql = "SELECT id, k, payload FROM wide_src UNION ALL SELECT id, k, payload FROM wide_src \
         UNION ALL SELECT id, k, payload FROM wide_src UNION ALL SELECT id, k, payload FROM wide_src";
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_union AS {union_sql}"))
        .unwrap();

    // 2. Stateful GroupBy, Join, Window, and ASYNC views under the same tight 512 KiB cap.
    let gb_sql = "SELECT k, COUNT(*) AS cnt, MAX(id) AS hi FROM wide_src GROUP BY k";
    let join_sql = "SELECT w.id, w.k, d.tag, w.payload FROM wide_src w JOIN dim d ON w.k = d.k";
    let win_sql = "SELECT id, k, payload, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn \
                   FROM wide_src";
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_gb AS {gb_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_join AS {join_sql}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_win AS {win_sql}"))
        .unwrap();
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW mv_async REFRESH ASYNC AS {gb_sql}"
    ))
    .unwrap();

    // 3. ViewCdcHub subscriber ring admission (`ReservationKind::ViewCdc`):
    //    - Opening a reader reserves ring bytes under `view_cdc_used_bytes()`.
    //    - Requesting a ring that exceeds `memory_limit_bytes` fails with `MemoryLimitExceeded`
    //      without leaking `view_cdc_used_bytes()`.
    assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
    {
        let _r = db.open_view_cdc_reader("mv_union").unwrap();
        assert!(
            db.memory_manager().view_cdc_used_bytes() > 0,
            "subscriber ring must be tracked under view_cdc_used_bytes()"
        );
    }
    assert_eq!(
        db.memory_manager().view_cdc_used_bytes(),
        0,
        "dropping subscriber must release ring reservation"
    );
    let mv_union = db.get_view("mv_union").unwrap();
    mv_union.set_cdc_buffer_limits(100_000, 64 * 1024 * 1024);
    assert!(
        matches!(
            db.open_view_cdc_reader("mv_union"),
            Err(Error::MemoryLimitExceeded { .. })
        ),
        "oversized subscriber ring must be rejected by MemoryManager"
    );
    assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
    mv_union.set_cdc_buffer_limits(64, 1024 * 1024);

    // 4. Commit a burst of wide rows (each ~520 bytes; one large commit of 450 rows = ~234 KiB raw,
    //    > 936 KiB after 4-way UNION ALL > 768 KiB cap so LinearCircuitEval falls back cleanly).
    let tid = db.table_id("wide_src").unwrap();
    let pad = "Z".repeat(512);
    {
        let mut txn = db.begin_txn();
        for i in 0..450i32 {
            txn.insert(
                tid,
                vec![
                    Value::Int32(i),
                    Value::Int32(i % 4),
                    Value::VarChar(format!("big_{i:03}_{pad}")),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    // Rapid burst of 15 smaller wide commits to exercise async burst coalescing under tight cap.
    let mut last_ts = 0u64;
    for batch in 0..15i32 {
        let mut txn = db.begin_txn();
        for j in 0..12i32 {
            let idx = 500 + batch * 12 + j;
            txn.insert(
                tid,
                vec![
                    Value::Int32(idx),
                    Value::Int32(idx % 4),
                    Value::VarChar(format!("burst_{idx:03}_{pad}")),
                ],
            )
            .unwrap();
        }
        last_ts = match txn.commit() {
            Ok(ts) => ts,
            Err(err) => {
                let trace = db.memory_manager().admission_trace();
                panic!("{err:?}\n{:#?}", &trace[trace.len().saturating_sub(16)..]);
            }
        };
    }

    // Async view must catch up cleanly without OOM under the tight 768 KiB cap.
    assert!(
        db.wait_for_view_commit_ts("mv_async", last_ts, Some(Duration::from_secs(30)))
            .unwrap()
    );
    assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);

    // 5. Querying `mv_union` exercises `PositiveWeightExpander` expanding 4x multiplicity over
    //    wide rows (~1.3 MiB expanded) under the 768 KiB cap (`peak_memory_bytes <= mem_limit`).
    let union_rows = query_rows(s.execute("SELECT id, k, payload FROM mv_union").unwrap());
    assert_eq!(union_rows.len(), (450 + 15 * 12) * 4);
    assert!(
        s.last_exec_stats().peak_memory_bytes <= mem_limit as u64,
        "wide expander query peak {} exceeded {mem_limit}",
        s.last_exec_stats().peak_memory_bytes
    );

    // Exact equivalence across all views!
    assert_view_matches_sql(&mut s, "mv_gb", gb_sql);
    assert_view_matches_sql(&mut s, "mv_join", join_sql);
    assert_view_matches_sql(&mut s, "mv_win", win_sql);
    assert_view_matches_sql(&mut s, "mv_async", gb_sql);
    assert_eq!(db.memory_manager().olap_used_bytes(), 0);
}

#[test]
fn f026_spine_compactions_reported_in_database_and_execution_stats() {
    let dir = TestDir::new("f026_compactions");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    memory_limit_bytes: 16 * 1024 * 1024,
                    spine_mem_budget_bytes: 8 * 1024,
                    target_batch_size: 64,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE metrics (k INT, v BIGINT);
         CREATE MATERIALIZED VIEW mv_metrics REFRESH SYNC AS
           SELECT k, SUM(v) AS total FROM metrics GROUP BY k;",
    )
    .unwrap();

    // 1. Autocommit DMLs triggering L0->L1 / L2 compaction must report `spine_compactions > 0`
    //    in both `ExecutionStats` and `DatabaseStats`.
    let mut autocommit_compactions = 0u64;
    for i in 0..8i32 {
        s.execute(&format!(
            "INSERT INTO metrics VALUES ({}, {})",
            i % 4,
            i64::from(i) * 10
        ))
        .unwrap();
        autocommit_compactions += s.last_exec_stats().spine_compactions;
    }
    assert!(
        autocommit_compactions > 0,
        "expected autocommit DML ExecutionStats::spine_compactions > 0"
    );
    assert!(
        db.stats().spine_compactions >= autocommit_compactions,
        "expected DatabaseStats::spine_compactions ({}) >= {autocommit_compactions}",
        db.stats().spine_compactions
    );

    // 2. Explicit BEGIN / INSERT / COMMIT must report `spine_compactions > 0` on COMMIT.
    let mut explicit_commit_compactions = 0u64;
    for round in 0..8i32 {
        s.execute("BEGIN").unwrap();
        s.execute(&format!(
            "INSERT INTO metrics VALUES ({}, {})",
            round % 4,
            100 + i64::from(round)
        ))
        .unwrap();
        s.execute("COMMIT").unwrap();
        explicit_commit_compactions += s.last_exec_stats().spine_compactions;
    }
    assert!(
        explicit_commit_compactions > 0,
        "expected explicit COMMIT ExecutionStats::spine_compactions > 0"
    );
    assert!(db.stats().spine_compactions >= autocommit_compactions + explicit_commit_compactions);

    assert_view_matches_sql(
        &mut s,
        "mv_metrics",
        "SELECT k, SUM(v) AS total FROM metrics GROUP BY k",
    );
}

/// `F-015`: `EXPLAIN DBSP` reports a constant `VALUES` cardinality even though the circuit's
/// empty-state initialization has already consumed and released the constant rows.
#[test]
fn explain_dbsp_keeps_values_row_count_after_initialization() {
    let dir = TestDir::new("explain_values_rows");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    let plan = explain_text(
        s.execute("EXPLAIN DBSP SELECT x FROM (VALUES (1), (2)) AS v(x)")
            .unwrap(),
    );
    assert!(
        plan.contains("Values [rows=2]"),
        "missing VALUES rows:\n{plan}"
    );
}

/// V5: the fused DBSP filter and passthrough projection, including a repeated
/// wide column and a guarded division, matches a Rust model after every
/// transaction. Each view's signed delta is reconstructed from the
/// transaction's own operations and compared with the change in the sync view
/// and in the async view after a barrier.
#[test]
fn fused_filter_views_match_model_deltas_after_each_commit_sync_and_async() {
    type Delta = BTreeMap<RowTuple, i64>;
    let dir = TestDir::new("fused_filter_parity");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE t (id BIGINT, grp BIGINT, d BIGINT, payload VARCHAR)")
        .unwrap();
    let wide = "SELECT id, payload, payload AS p2 FROM t WHERE grp < 3 AND id % 4 <> 1";
    let guard = "SELECT id, d FROM t WHERE CASE WHEN d <> 0 THEN 100 / d > 10 ELSE false END";
    let views = [
        ("v_wide_sync", "", wide),
        ("v_wide_async", "REFRESH ASYNC ", wide),
        ("v_guard_sync", "", guard),
        ("v_guard_async", "REFRESH ASYNC ", guard),
    ];
    for (name, mode, sql) in views {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} {mode}AS {sql}"))
            .unwrap();
    }
    // Rust model of each view's row for a base row, or None when filtered out.
    type Row = (i64, i64, i64, Option<String>);
    let project = |view: &str, r: &Row| -> Option<RowTuple> {
        let (id, grp, d, payload) = r;
        let p = payload.clone().map_or(Value::Null, Value::VarChar);
        if view.starts_with("v_wide") {
            (*grp < 3 && id % 4 != 1).then(|| values_to_tuple(&[Value::Int64(*id), p.clone(), p]))
        } else {
            (*d != 0 && 100 / d > 10)
                .then(|| values_to_tuple(&[Value::Int64(*id), Value::Int64(*d)]))
        }
    };
    let state = |s: &mut SqlSession, view: &str| -> Delta {
        let mut m = Delta::new();
        for r in query_rows(s.execute(&format!("SELECT * FROM {view}")).unwrap()) {
            *m.entry(values_to_tuple(&r)).or_insert(0) += 1;
        }
        m
    };
    let tid = db.table_id("t").unwrap();
    let mut live: Vec<(fdb::RowId, Row)> = Vec::new();
    let mut prev: Vec<Delta> = views.iter().map(|_| Delta::new()).collect();
    let mut seed = 0x5EED_F00Du64;
    let mut rand = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n.max(1)
    };
    let mut next_id = 0i64;
    for commit in 0..40 {
        let mut txn = db.begin_txn();
        let mut deltas: Vec<Delta> = views.iter().map(|_| Delta::new()).collect();
        let mut apply = |row: &Row, w: i64| {
            for (v, (name, ..)) in views.iter().enumerate() {
                if let Some(t) = project(name, row) {
                    *deltas[v].entry(t).or_insert(0) += w;
                }
            }
        };
        // Commit 7 is empty and commit 13 only touches filtered-out rows.
        let ops = match commit {
            7 => 0,
            _ => 1 + rand(12),
        };
        for _ in 0..ops {
            let pick = rand(10);
            if commit == 13 || pick < 5 || live.is_empty() {
                // Insert, sometimes duplicating a live row's values exactly.
                let row: Row = if pick == 0 && !live.is_empty() && commit != 13 {
                    live[rand(live.len() as u64) as usize].1.clone()
                } else {
                    let id = next_id;
                    next_id += 1;
                    let payload = match rand(4) {
                        0 => None,
                        1 => Some(format!("s{id}")),
                        _ => Some(format!(
                            "{id:06}_{}",
                            "w".repeat(500 + 97 * rand(40) as usize)
                        )),
                    };
                    let grp = if commit == 13 { 9 } else { rand(5) as i64 };
                    (id, grp, rand(15) as i64 - 3, payload)
                };
                let rid = txn
                    .insert(
                        tid,
                        vec![
                            Value::Int64(row.0),
                            Value::Int64(row.1),
                            Value::Int64(row.2),
                            row.3.clone().map_or(Value::Null, Value::VarChar),
                        ],
                    )
                    .unwrap();
                apply(&row, 1);
                live.push((rid, row));
            } else if pick < 8 {
                // Move a row into or out of both filters, including d = 0.
                let i = rand(live.len() as u64) as usize;
                let old = live[i].1.clone();
                let new = (old.0, rand(5) as i64, rand(15) as i64 - 3, old.3.clone());
                assert!(
                    txn.update(
                        tid,
                        live[i].0,
                        &[(1, Value::Int64(new.1)), (2, Value::Int64(new.2))]
                    )
                    .unwrap()
                );
                apply(&old, -1);
                apply(&new, 1);
                live[i].1 = new;
            } else {
                let i = rand(live.len() as u64) as usize;
                let (rid, old) = live.swap_remove(i);
                assert!(txn.delete(tid, rid).unwrap());
                apply(&old, -1);
            }
        }
        let ts = txn.commit().unwrap();
        for (v, (name, mode, _)) in views.iter().enumerate() {
            if !mode.is_empty() {
                assert!(
                    db.wait_for_view_commit_ts(name, ts, Some(Duration::from_secs(10)))
                        .unwrap(),
                    "{name} did not reach commit {commit}"
                );
            }
            let now = state(&mut s, name);
            let mut observed = now.clone();
            for (k, w) in &prev[v] {
                *observed.entry(k.clone()).or_insert(0) -= w;
            }
            observed.retain(|_, w| *w != 0);
            deltas[v].retain(|_, w| *w != 0);
            assert_eq!(
                observed, deltas[v],
                "{name} delta diverged at commit {commit}"
            );
            prev[v] = now;
        }
        for (sync, asynch) in [(0, 1), (2, 3)] {
            assert_eq!(
                prev[sync], prev[asynch],
                "sync/async state diverged at commit {commit}"
            );
        }
    }
    assert_view_matches_sql(&mut s, "v_wide_sync", wide);
    assert_view_matches_sql(&mut s, "v_guard_async", guard);
}

#[test]
fn a3_bootstrap_finalizes_once_and_keeps_scan_slots_across_live_deltas() {
    let dir = TestDir::new("a3_seed");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    target_batch_size: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE t(id BIGINT, unused VARCHAR, v BIGINT)")
        .unwrap();
    let t = db.table_id("t").unwrap();
    let mut tx = db.begin_txn();
    for i in 0..300 {
        let v = match i {
            0 => i64::MAX,
            1 => 7,
            299 => -7,
            _ => 0,
        };
        tx.insert(
            t,
            vec![
                Value::Int64(i),
                Value::VarChar("x".repeat(512)),
                Value::Int64(v),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let sql = "SELECT 10 / COUNT(*) AS ratio, SUM(v) AS total FROM t";
    s.execute(&format!("EXPLAIN DBSP {sql}")).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW seeded AS {sql}"))
        .unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT * FROM seeded").unwrap()),
        vec![vec![Value::Int64(0), Value::Int64(i64::MAX)]]
    );
    let projections = "SELECT id FROM t UNION ALL SELECT v FROM t UNION ALL SELECT COUNT(*) FROM t";
    for (name, mode) in [("vs", "SYNC"), ("va", "ASYNC")] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {projections}"
        ))
        .unwrap();
        assert_view_matches_sql(&mut s, name, projections);
    }
    s.execute("INSERT INTO t VALUES (301,'extra',-3)").unwrap();
    assert!(
        db.wait_for_view_commit_ts("va", db.latest_commit_ts(), Some(Duration::from_secs(10)))
            .unwrap()
    );
    for name in ["vs", "va"] {
        assert_view_matches_sql(&mut s, name, projections);
    }
}

#[test]
fn a3_view_headers_dependencies_and_range_diagnostics() {
    let dir = TestDir::new("a3_ddl");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE t(i BIGINT)").unwrap();
    s.execute("  /* élève */\n CREATE MATERIALIZED VIEW v (x) REFRESH ASYNC AS SELECT i FROM t LIMIT 0; -- end").unwrap();
    assert_eq!(
        db.get_view("v").unwrap().sql_definition(),
        "SELECT i FROM t LIMIT 0"
    );
    s.execute("SELECT x FROM v").unwrap();
    assert!(s.execute("DROP TABLE t").is_err());
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW bad AS SELECT x FROM v LIMIT 0"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(
        s.execute("CREATE MATERIALIZED VIEW bad REFRESH ; ASYNC AS SELECT 1")
            .is_err()
    );
    for prefix in ["CREATE MATERIALIZED VIEW bad AS", "EXPLAIN DBSP"] {
        assert!(matches!(s.execute(&format!("{prefix} SELECT SUM(i) OVER (ORDER BY i RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) FROM t")), Err(Error::SqlPlan(_))));
    }
    let branch = vec!["SELECT x FROM v"; 20].join(" UNION ALL ");
    let wide = vec![format!("({branch})"); 10].join(" UNION ALL ");
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW shallow REFRESH ASYNC AS {wide}"
    ))
    .unwrap();
    assert!(s.execute("DROP MATERIALIZED VIEW v").is_err());
}

#[test]
fn a3_join_defers_timestamp_and_cancels_transient_pairs_before_residuals() {
    let dir = TestDir::new("a3_join");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute_batch(
        "CREATE TABLE a(i BIGINT,s VARCHAR); CREATE TABLE b(i BIGINT,t TIMESTAMP);
    INSERT INTO a VALUES (NULL,'bad'),(1,'bad')",
    )
    .unwrap();
    let ts = "SELECT a.i FROM a JOIN b ON a.s=b.t AND a.i=b.i";
    s.execute(&format!("CREATE MATERIALIZED VIEW timestamps AS {ts}"))
        .unwrap();
    assert_view_matches_sql(&mut s, "timestamps", ts);
    s.execute("DELETE FROM a WHERE i=1").unwrap();
    s.execute("INSERT INTO b VALUES(1,'2024-01-01')").unwrap();
    assert_view_matches_sql(&mut s, "timestamps", ts);
    assert!(s.execute("INSERT INTO a VALUES (1,'bad')").is_err());
    s.execute("DROP MATERIALIZED VIEW timestamps").unwrap();
    s.execute("INSERT INTO a VALUES (1,'z')").unwrap();
    let mixed = "SELECT a.i FROM a JOIN b ON CASE WHEN a.i=0 THEN 7 ELSE a.s END = CASE WHEN b.i=0 THEN 7 ELSE 'z' END";
    s.execute(&format!("CREATE MATERIALIZED VIEW mixed AS {mixed}"))
        .unwrap();
    assert_view_matches_sql(&mut s, "mixed", mixed);
    s.execute("DROP MATERIALIZED VIEW mixed").unwrap();
    let dynamic_ts =
        "SELECT a.i FROM a JOIN b ON a.i=b.i AND CASE WHEN a.i=1 THEN '2024-01-01' ELSE 7 END=b.t";
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW dynamic_ts AS {dynamic_ts}"
    ))
    .unwrap();
    assert_view_matches_sql(&mut s, "dynamic_ts", dynamic_ts);
    s.execute("DROP MATERIALIZED VIEW dynamic_ts").unwrap();
    let both = "SELECT a.i FROM a JOIN b ON a.i=b.i AND CASE WHEN a.i=0 THEN 7 ELSE a.s END=CASE WHEN b.i=0 THEN 7 ELSE 'z' END";
    s.execute(&format!("CREATE MATERIALIZED VIEW both_keys AS {both}"))
        .unwrap();
    s.execute_batch(
        "BEGIN; INSERT INTO a VALUES (0,'unused'); INSERT INTO b VALUES (0,'2024-01-01'); COMMIT",
    )
    .unwrap();
    assert_view_matches_sql(&mut s, "both_keys", both);
    assert_eq!(
        query_rows(s.execute("SELECT COUNT(*) FROM both_keys").unwrap()),
        vec![vec![Value::Int64(2)]]
    );
    s.execute("DROP MATERIALIZED VIEW both_keys").unwrap();
    let guarded = "SELECT a.i FROM a JOIN b ON a.i=b.i AND a.i>b.i AND 10/(a.i-b.i)>0";
    s.execute(&format!("CREATE MATERIALIZED VIEW guarded AS {guarded}"))
        .unwrap();
    assert_view_matches_sql(&mut s, "guarded", guarded);
    s.execute("DELETE FROM a").unwrap();
    let transient = "SELECT a.i FROM a JOIN b ON a.i=b.i AND 10/(a.i-b.i)>0";
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW transient AS {transient}"
    ))
    .unwrap();
    let mut sub = db.open_view_cdc_reader("transient").unwrap();
    s.execute_batch("BEGIN; INSERT INTO a VALUES(1,'z'); DELETE FROM b; COMMIT")
        .unwrap();
    assert_view_matches_sql(&mut s, "transient", transient);
    assert!(sub.next_batch().unwrap().is_none());
}

#[test]
fn a3_exact_window_frames_agree_in_ram_spill_and_incremental_replay() {
    let ram_dir = TestDir::new("a3_window_ram");
    let spill_dir = TestDir::new("a3_window_spill");
    let open = |dir: &TestDir, limit| {
        Arc::new(
            Database::open(
                dir.path(),
                DbConfig {
                    sync_on_commit: false,
                    exec: ExecutionConfig {
                        memory_limit_bytes: limit,
                        spine_mem_budget_bytes: 64 * 1024,
                        target_batch_size: 128,
                        worker_threads: 1,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap(),
        )
    };
    let ram = open(&ram_dir, 64 * 1024 * 1024);
    let spill = open(&spill_dir, 768 * 1024);
    for db in [&ram, &spill] {
        let mut s = SqlSession::new(db.clone());
        s.execute("CREATE TABLE t(id INT, k INT, x FLOAT32, y FLOAT64, pad VARCHAR)")
            .unwrap();
        let id = db.table_id("t").unwrap();
        let mut tx = db.begin_txn();
        for i in 0..1200 {
            let v = [1e16, 1.0, -1e16][i % 3];
            tx.insert(
                id,
                vec![
                    Value::Int32(i as i32),
                    Value::Int32((i / 6) as i32),
                    Value::Float32(v as f32),
                    Value::Float64(v),
                    Value::VarChar("x".repeat(680)),
                ],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    let mut rs = SqlSession::new(ram);
    let mut ss = SqlSession::new(spill.clone());
    for (order, frame) in [
        ("id", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING"),
        ("id", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
        ("k", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW"),
        ("k", "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
    ] {
        let over = format!("OVER (ORDER BY {order} {frame})");
        let sql = format!(
            "SELECT id,pad,SUM(id) {over} AS a,SUM(x) {over} AS b,SUM(y) {over} AS c,AVG(CASE WHEN id%2=0 THEN x ELSE y END) {over} AS d,MIN(y) {over} AS e,MAX(y) {over} AS f FROM t"
        );
        let expected = query_rows(rs.execute(&sql).unwrap());
        assert_eq!(rs.last_exec_stats().bytes_spilled, 0);
        let actual = query_rows(ss.execute(&sql).unwrap());
        assert!(ss.last_exec_stats().bytes_spilled > 0);
        let expected = rows_to_multiset(expected);
        assert!(rows_to_multiset(actual) == expected, "spill {frame}");
        ss.execute(&format!("CREATE MATERIALIZED VIEW w AS {sql}"))
            .unwrap();
        assert!(spill.get_view("w").unwrap().spine_stats().total_disk_bytes > 0);
        assert!(
            rows_to_multiset(query_rows(ss.execute("SELECT * FROM w").unwrap())) == expected,
            "seed {frame}"
        );
        for session in [&mut rs, &mut ss] {
            session.execute("UPDATE t SET y=y+2 WHERE id=1").unwrap();
        }
        let live = query_rows(ss.execute("SELECT * FROM w").unwrap());
        assert!(
            rows_to_multiset(live) == rows_to_multiset(query_rows(rs.execute(&sql).unwrap())),
            "live {frame}"
        );
        ss.execute("DROP MATERIALIZED VIEW w").unwrap();
    }
}

#[test]
fn durable_view_cascade_delivers_child_differences_across_checkpoint_cuts() {
    let dir = TestDir::new("durable_cascade");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(dir.path(), cfg.clone()).unwrap());
    let mut sql = SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(k BIGINT, v BIGINT);
        CREATE MATERIALIZED VIEW p AS SELECT k, SUM(v) AS total FROM t GROUP BY k;
        CREATE MATERIALIZED VIEW c AS SELECT total FROM p WHERE total > 2",
    )
    .unwrap();
    for name in ["c", "p"] {
        db.create_view_cdc_slot_with_snapshot(name, name)
            .unwrap()
            .1
            .scan(|_| panic!())
            .unwrap()
            .complete()
            .unwrap();
    }
    sql.execute("INSERT INTO t VALUES (1,5),(2,5),(3,NULL)")
        .unwrap();
    let first = db.checkpoint_view("c").unwrap();
    assert!(db.view_checkpoint_commit_ts("p").unwrap().unwrap() < first);
    sql.execute("UPDATE t SET v=2 WHERE k=1").unwrap();
    let second = db.latest_commit_ts();
    drop(sql);
    drop(db);
    let db = Database::open(dir.path(), cfg).unwrap();
    let mut r = db.open_cdc_slot("c").unwrap();
    for (ts, w) in [(first, 2), (second, -1)] {
        let Some(fdb::CdcReadEvent::Batch(b)) = r.next_event().unwrap() else {
            panic!()
        };
        assert_eq!(b.commit_ts, ts);
        let [
            CdcEntry::ViewZSetDelta {
                view_name, delta, ..
            },
        ] = b.entries.as_slice()
        else {
            panic!()
        };
        assert_eq!(view_name, "c");
        assert_eq!(
            snapshot_to_zset(delta),
            ZSet::from_pairs([(values_to_tuple(&[Value::Int64(5)]), w)])
        );
    }
    assert_eq!(db.stats().view_recovery.base_scans, 0);
}

#[test]
fn p7_5_recursive_materialized_views_reachability_diamond_cdc_spill_and_inlining() {
    use std::collections::{BTreeSet, VecDeque};

    fn bfs_reach(
        roots: &[Option<i64>],
        edges: &[(Option<i64>, Option<i64>)],
    ) -> BTreeSet<Option<i64>> {
        let mut seen = BTreeSet::new();
        let mut q = VecDeque::new();
        for &r in roots {
            if seen.insert(r) {
                q.push_back(r);
            }
        }
        while let Some(u) = q.pop_front() {
            let Some(u_val) = u else {
                continue;
            };
            for &(s, d) in edges {
                if s == Some(u_val) && seen.insert(d) {
                    q.push_back(d);
                }
            }
        }
        seen
    }

    fn bag_paths(roots: &[i64], edges: &[(i64, i64)]) -> BTreeMap<i64, usize> {
        let mut counts = BTreeMap::new();
        let mut frontier: BTreeMap<i64, usize> = BTreeMap::new();
        for &r in roots {
            *frontier.entry(r).or_insert(0) += 1;
        }
        while !frontier.is_empty() {
            let mut next = BTreeMap::new();
            for (u, c) in frontier {
                *counts.entry(u).or_insert(0) += c;
                for &(s, d) in edges {
                    if s == u {
                        *next.entry(d).or_insert(0) += c;
                    }
                }
            }
            frontier = next;
        }
        counts
    }

    // ---- Part A & B: Acceptance reachability (UNION) + diamond (UNION ALL) + View CDC ----
    {
        let dir = TestDir::new("p7_5_accept");
        let db = Arc::new(
            Database::open(
                dir.path(),
                DbConfig {
                    sync_on_commit: false,
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE roots (id BIGINT);
             CREATE TABLE edges (src BIGINT, dst BIGINT);
             INSERT INTO roots VALUES (1);
             INSERT INTO edges VALUES (1, 2), (2, 3), (3, 2);",
        )
        .unwrap();

        let reach_sql = "WITH RECURSIVE reach(node) AS (
                SELECT id FROM roots
                UNION
                SELECT e.dst FROM reach r JOIN edges e ON e.src = r.node
            ) SELECT node FROM reach";
        let explain = explain_text(s.execute(&format!("EXPLAIN DBSP {reach_sql}")).unwrap());
        assert!(
            explain.contains("FixedPoint("),
            "EXPLAIN DBSP should show FixedPoint:\n{explain}"
        );

        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_reach_sync REFRESH SYNC AS {reach_sql}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_reach_async REFRESH ASYNC AS {reach_sql}"
        ))
        .unwrap();

        // Durable view CDC slot for exact signed delta / zero-delta Progress verification.
        let (_, snap_cur) = db
            .create_view_cdc_slot_with_snapshot("slot_reach", "mv_reach_sync")
            .unwrap();
        let mut init_rows = Vec::new();
        snap_cur
            .scan(|eb| {
                let col = eb
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                for i in 0..col.len() {
                    init_rows.push(col.value(i));
                }
                Ok(())
            })
            .unwrap()
            .complete()
            .unwrap();
        init_rows.sort();
        assert_eq!(init_rows, vec![1, 2, 3]);
        let mut slot_reader = db.open_cdc_slot("slot_reach").unwrap();

        let assert_reach =
            |s: &mut SqlSession,
             expected_roots: &[Option<i64>],
             expected_edges: &[(Option<i64>, Option<i64>)]| {
                let head = s.db().latest_commit_ts();
                assert!(
                    s.db()
                        .wait_for_view_commit_ts(
                            "mv_reach_async",
                            head,
                            Some(Duration::from_secs(10))
                        )
                        .unwrap()
                );
                assert_view_matches_sql(s, "mv_reach_sync", reach_sql);
                assert_view_matches_sql(s, "mv_reach_async", reach_sql);
                let oracle = bfs_reach(expected_roots, expected_edges);
                let got: BTreeSet<Option<i64>> =
                    query_rows(s.execute("SELECT node FROM mv_reach_sync").unwrap())
                        .into_iter()
                        .map(|r| match r[0] {
                            Value::Int64(v) => Some(v),
                            Value::Null => None,
                            ref o => panic!("expected Int64 or Null, got {o:?}"),
                        })
                        .collect();
                assert_eq!(got, oracle, "oracle mismatch for reach");
            };

        let mut cur_roots = vec![Some(1i64)];
        let mut cur_edges = vec![
            (Some(1i64), Some(2i64)),
            (Some(2), Some(3)),
            (Some(3), Some(2)),
        ];
        assert_reach(&mut s, &cur_roots, &cur_edges);

        // 1. Add 1->3: net delta MUST be empty (Progress).
        s.execute("INSERT INTO edges VALUES (1, 3)").unwrap();
        let ts_add_13 = db.latest_commit_ts();
        cur_edges.push((Some(1), Some(3)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        let ev = slot_reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
            .unwrap();
        assert!(
            matches!(ev, fdb::CdcReadEvent::Progress { through_commit_ts } if through_commit_ts == ts_add_13),
            "adding 1->3 should produce zero-delta Progress through {ts_add_13}, got {ev:?}"
        );

        // 2. Delete 1->2: admits suppressed 2 at round 2; net delta MUST be empty (Progress).
        s.execute("DELETE FROM edges WHERE src = 1 AND dst = 2")
            .unwrap();
        let ts_del_12 = db.latest_commit_ts();
        cur_edges.retain(|&e| e != (Some(1), Some(2)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        let ev = slot_reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
            .unwrap();
        assert!(
            matches!(ev, fdb::CdcReadEvent::Progress { through_commit_ts } if through_commit_ts == ts_del_12),
            "deleting 1->2 should produce zero-delta Progress through {ts_del_12}, got {ev:?}"
        );

        // 3. Delete 1->3: cyclic component {2, 3} retracts completely ({2: -1, 3: -1}).
        s.execute("DELETE FROM edges WHERE src = 1 AND dst = 3")
            .unwrap();
        cur_edges.retain(|&e| e != (Some(1), Some(3)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        let Some(fdb::CdcReadEvent::Batch(b)) = slot_reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
        else {
            panic!("expected Batch for retraction of {{2, 3}}");
        };
        let [CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
            panic!("expected ViewZSetDelta");
        };
        assert_eq!(
            snapshot_to_zset(delta),
            ZSet::from_pairs([
                (values_to_tuple(&[Value::Int64(2)]), -1),
                (values_to_tuple(&[Value::Int64(3)]), -1),
            ])
        );

        // 4. Reconnect 1->2: {2: +1, 3: +1}.
        s.execute("INSERT INTO edges VALUES (1, 2)").unwrap();
        cur_edges.push((Some(1), Some(2)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        let Some(fdb::CdcReadEvent::Batch(b)) = slot_reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
        else {
            panic!("expected Batch for reconnection of {{2, 3}}");
        };
        let [CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
            panic!("expected ViewZSetDelta");
        };
        assert_eq!(
            snapshot_to_zset(delta),
            ZSet::from_pairs([
                (values_to_tuple(&[Value::Int64(2)]), 1),
                (values_to_tuple(&[Value::Int64(3)]), 1),
            ])
        );

        // 5. Delete root 1: {1: -1, 2: -1, 3: -1}.
        s.execute("DELETE FROM roots WHERE id = 1").unwrap();
        cur_roots.clear();
        assert_reach(&mut s, &cur_roots, &cur_edges);
        let Some(fdb::CdcReadEvent::Batch(b)) = slot_reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
        else {
            panic!("expected Batch for deleting root 1");
        };
        let [CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
            panic!("expected ViewZSetDelta");
        };
        assert_eq!(
            snapshot_to_zset(delta),
            ZSet::from_pairs([
                (values_to_tuple(&[Value::Int64(1)]), -1),
                (values_to_tuple(&[Value::Int64(2)]), -1),
                (values_to_tuple(&[Value::Int64(3)]), -1),
            ])
        );

        // 6. Simultaneous anchor + side changes, duplicate supports, self-loops, NULLs, rollback.
        s.execute_batch(
            "BEGIN;
             INSERT INTO roots VALUES (1), (1), (10);
             INSERT INTO edges VALUES (1, 2), (2, 2), (3, 4), (4, 5), (10, 11), (NULL, 99), (2, NULL);
             COMMIT;",
        )
        .unwrap();
        cur_roots.extend([Some(1), Some(1), Some(10)]);
        cur_edges.extend([
            (Some(1), Some(2)),
            (Some(2), Some(2)),
            (Some(3), Some(4)),
            (Some(4), Some(5)),
            (Some(10), Some(11)),
            (None, Some(99)),
            (Some(2), None),
        ]);
        assert_reach(&mut s, &cur_roots, &cur_edges);

        // Rollback must leave view & internal state completely untouched.
        s.execute_batch(
            "BEGIN;
             DELETE FROM roots;
             DELETE FROM edges;
             ROLLBACK;",
        )
        .unwrap();
        assert_reach(&mut s, &cur_roots, &cur_edges);

        // Depth shortening (1->5) then lengthening (delete 1->5, delete duplicate 1->2).
        s.execute("INSERT INTO edges VALUES (1, 5)").unwrap();
        cur_edges.push((Some(1), Some(5)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        s.execute("DELETE FROM edges WHERE src = 1 AND dst = 5")
            .unwrap();
        cur_edges.retain(|&e| e != (Some(1), Some(5)));
        assert_reach(&mut s, &cur_roots, &cur_edges);
        // Remove all copies of root 1: 10->11 survives, component of 1 vanishes!
        s.execute("DELETE FROM roots WHERE id = 1").unwrap();
        cur_roots.retain(|&r| r != Some(1));
        assert_reach(&mut s, &cur_roots, &cur_edges);

        // ---- Diamond UNION ALL acceptance fixture ----
        s.execute_batch(
            "CREATE TABLE d_roots (id BIGINT);
             CREATE TABLE d_edges (src BIGINT, dst BIGINT);
             INSERT INTO d_roots VALUES (1);
             INSERT INTO d_edges VALUES (1, 2), (1, 3), (2, 4), (3, 4);",
        )
        .unwrap();
        let diamond_sql = "WITH RECURSIVE paths(node) AS (
                SELECT id FROM d_roots
                UNION ALL
                SELECT e.dst FROM paths p JOIN d_edges e ON e.src = p.node
            ) SELECT node FROM paths";
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_diamond_sync REFRESH SYNC AS {diamond_sql}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_diamond_async REFRESH ASYNC AS {diamond_sql}"
        ))
        .unwrap();
        let (_, d_cur) = db
            .create_view_cdc_slot_with_snapshot("slot_diamond", "mv_diamond_sync")
            .unwrap();
        d_cur.scan(|_| Ok(())).unwrap().complete().unwrap();
        let mut d_slot = db.open_cdc_slot("slot_diamond").unwrap();

        let assert_diamond = |s: &mut SqlSession, dr: &[i64], de: &[(i64, i64)]| {
            let head = s.db().latest_commit_ts();
            assert!(
                s.db()
                    .wait_for_view_commit_ts(
                        "mv_diamond_async",
                        head,
                        Some(Duration::from_secs(10))
                    )
                    .unwrap()
            );
            assert_view_matches_sql(s, "mv_diamond_sync", diamond_sql);
            assert_view_matches_sql(s, "mv_diamond_async", diamond_sql);
            let expected: BTreeMap<RowTuple, usize> = bag_paths(dr, de)
                .into_iter()
                .map(|(k, c)| (values_to_tuple(&[Value::Int64(k)]), c))
                .collect();
            let got = rows_to_multiset(query_rows(
                s.execute("SELECT node FROM mv_diamond_sync").unwrap(),
            ));
            assert_eq!(got, expected);
        };

        let mut dr = vec![1i64];
        let mut de = vec![(1i64, 2i64), (1, 3), (2, 4), (3, 4)];
        assert_diamond(&mut s, &dr, &de);

        // Delete 2->4 -> {4: -1}, result {1:1, 2:1, 3:1, 4:1}.
        s.execute("DELETE FROM d_edges WHERE src = 2 AND dst = 4")
            .unwrap();
        de.retain(|&e| e != (2, 4));
        assert_diamond(&mut s, &dr, &de);
        let Some(fdb::CdcReadEvent::Batch(b)) = d_slot
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
        else {
            panic!("expected Batch for diamond edge deletion");
        };
        let [CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
            panic!("expected ViewZSetDelta");
        };
        assert_eq!(
            snapshot_to_zset(delta),
            ZSet::from_pairs([(values_to_tuple(&[Value::Int64(4)]), -1)])
        );

        // Add a second copy of root 1 -> doubles every path count!
        s.execute("INSERT INTO d_roots VALUES (1)").unwrap();
        dr.push(1);
        assert_diamond(&mut s, &dr, &de);

        // ---- Self-join (same table in anchor + step, reversed join order) + two inlined recursive views ----
        let tc_sql = "WITH RECURSIVE tc(a, b) AS (
                SELECT src, dst FROM d_edges
                UNION
                SELECT tc.a, e.dst FROM d_edges e JOIN tc ON tc.b = e.src
            ) SELECT a, b FROM tc";
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_tc REFRESH SYNC AS {tc_sql}"
        ))
        .unwrap();
        assert_view_matches_sql(&mut s, "mv_tc", tc_sql);

        // Two independently inlined recursive views inside one ASYNC view!
        let combined_sql = "SELECT r.node AS r_node, d.node AS d_node \
                            FROM mv_reach_sync r JOIN mv_diamond_sync d ON r.node = d.node";
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_two_rec_async REFRESH ASYNC AS {combined_sql}"
        ))
        .unwrap();
        // Values-only anchor recursive view
        let val_anchor_sql = "WITH RECURSIVE r(n) AS (
                SELECT CAST(1 AS BIGINT)
                UNION
                SELECT e.dst FROM r JOIN d_edges e ON e.src = r.n
            ) SELECT n FROM r";
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_val_anchor REFRESH SYNC AS {val_anchor_sql}"
        ))
        .unwrap();

        // Inserting a cycle into `d_edges` MUST fail `mv_diamond_sync` (UNION ALL) with
        // `RecursionLimitExceeded` and abort atomically without mutating `d_edges` or any view!
        let err = s
            .execute("INSERT INTO d_edges VALUES (4, 5), (5, 1)")
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::RecursionLimitExceeded { ref cte, .. } if cte == "paths"
            ),
            "expected RecursionLimitExceeded on cyclic UNION ALL view, got {err:?}"
        );
        assert_view_matches_sql(&mut s, "mv_diamond_sync", diamond_sql);

        // Acyclic edge extension updates all views cleanly (including two inlined recursive views).
        s.execute_batch(
            "INSERT INTO roots VALUES (1);
             INSERT INTO d_edges VALUES (4, 5);",
        )
        .unwrap();
        let head = db.latest_commit_ts();
        assert!(
            db.wait_for_view_commit_ts("mv_two_rec_async", head, Some(Duration::from_secs(10)))
                .unwrap()
        );
        assert_view_matches_sql(&mut s, "mv_tc", tc_sql);
        assert_view_matches_sql(&mut s, "mv_two_rec_async", combined_sql);
        assert_view_matches_sql(&mut s, "mv_val_anchor", val_anchor_sql);
    }

    // ---- Part C: Forced spill under tight memory/spine caps ----
    {
        let dir = TestDir::new("p7_5_spill");
        let mut cfg = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        cfg.exec = ExecutionConfig {
            memory_limit_bytes: 512 * 1024,
            spill_trigger_ratio: 0.5,
            spine_mem_budget_bytes: 16 * 1024,
            target_batch_size: 16,
            target_batch_bytes: 32 * 1024,
            ..Default::default()
        };
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE sp_roots (id BIGINT, pad VARCHAR);
             CREATE TABLE sp_edges (src BIGINT, dst BIGINT, pad VARCHAR);",
        )
        .unwrap();
        let pad = "x".repeat(800);
        s.execute(&format!("INSERT INTO sp_roots VALUES (0, '{pad}')"))
            .unwrap();
        for i in 0..40i64 {
            s.execute(&format!(
                "INSERT INTO sp_edges VALUES ({i}, {}, '{pad}')",
                i + 1
            ))
            .unwrap();
        }
        // Add cycle back-edge from 40 -> 10.
        s.execute(&format!("INSERT INTO sp_edges VALUES (40, 10, '{pad}')"))
            .unwrap();

        let sql = "WITH RECURSIVE r(id, pad) AS (
                SELECT id, pad FROM sp_roots
                UNION
                SELECT e.dst, e.pad FROM r JOIN sp_edges e ON e.src = r.id
            ) SELECT id, pad FROM r";
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_spill_rec REFRESH SYNC AS {sql}"
        ))
        .unwrap();
        assert!(
            db.get_view("mv_spill_rec")
                .unwrap()
                .spine_stats()
                .total_disk_bytes
                > 0,
            "expected recursive view spines to spill under 16 KiB budget"
        );
        assert_view_matches_sql(&mut s, "mv_spill_rec", sql);

        // Break bridge into cycle at 9->10: nodes 10..=40 must all retract!
        s.execute("DELETE FROM sp_edges WHERE src = 9 AND dst = 10")
            .unwrap();
        assert_view_matches_sql(&mut s, "mv_spill_rec", sql);
        assert_eq!(
            query_rows(s.execute("SELECT id FROM mv_spill_rec").unwrap()).len(),
            10
        );

        s.execute("DROP MATERIALIZED VIEW mv_spill_rec").unwrap();
    }
}

#[test]
fn temporal_views_follow_duplicate_winners_spans_and_simultaneous_edits() {
    let dir = TestDir::new("temporal");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE trades (id BIGINT, symbol VARCHAR, ts TIMESTAMP NOT NULL)")
        .unwrap();
    s.execute("CREATE TABLE quotes (id BIGINT, symbol VARCHAR, ts TIMESTAMP NOT NULL)")
        .unwrap();
    for (table, rows) in [
        (
            "trades",
            vec![(7, 7), (9, 9), (10, 10), (12, 12), (12, 12), (13, 13)],
        ),
        (
            "quotes",
            vec![(108, 8), (110, 10), (111, 10), (111, 10), (113, 13)],
        ),
    ] {
        let vs = rows
            .iter()
            .map(|(i, m)| format!("({i},'A', CAST({} AS TIMESTAMP))", m * 60000000))
            .collect::<Vec<_>>()
            .join(",");
        s.execute(&format!("INSERT INTO {table} VALUES {vs}"))
            .unwrap();
    }
    s.execute("INSERT INTO trades VALUES (99,'TONLY',CAST(600000000 AS TIMESTAMP))")
        .unwrap();
    s.execute("INSERT INTO quotes VALUES (999,'QONLY',CAST(600000000 AS TIMESTAMP))")
        .unwrap();
    let mut views = vec![];
    for mode in ["SYNC", "ASYNC"] {
        for (name, q) in [
            (
                "asof_v",
                "SELECT l.id,r.id AS rid FROM trades l ASOF JOIN quotes r MATCH_CONDITION (l.ts>=r.ts) ON l.symbol=r.symbol",
            ),
            (
                "band_v",
                "SELECT l.id,r.id AS rid,l.ts-r.ts AS age_us FROM trades l JOIN quotes r ON l.symbol=r.symbol AND r.ts BETWEEN l.ts-INTERVAL '2 minutes' AND l.ts+INTERVAL '1 minute'",
            ),
            (
                "trail_v",
                "SELECT l.id,r.id AS rid,l.ts-r.ts AS age_us FROM trades l JOIN quotes r ON l.symbol=r.symbol AND r.ts>=l.ts-INTERVAL '2 minutes' AND r.ts<=l.ts",
            ),
            (
                "self_v",
                "SELECT l.id,r.id AS rid FROM trades l ASOF JOIN trades r MATCH_CONDITION (l.ts>=r.ts)",
            ),
        ] {
            let view = format!("{name}_{mode}").to_lowercase();
            s.execute(&format!(
                "CREATE MATERIALIZED VIEW {view} REFRESH {mode} AS {q}"
            ))
            .unwrap();
            views.push((view, q));
        }
    }
    for edits in [
        vec![],
        vec!["INSERT INTO quotes VALUES (112,'A',CAST(660000000 AS TIMESTAMP))"],
        vec!["DELETE FROM quotes WHERE id=112"],
        vec![
            "DELETE FROM quotes WHERE id=111",
            "INSERT INTO quotes VALUES (111,'A',CAST(600000000 AS TIMESTAMP))",
        ],
        vec!["DELETE FROM quotes WHERE id=111"],
        vec!["DELETE FROM quotes WHERE id=108"],
        vec![
            "INSERT INTO quotes VALUES (108,'A',CAST(480000000 AS TIMESTAMP)),(112,'A',CAST(660000000 AS TIMESTAMP))",
            "DELETE FROM trades WHERE id=10",
            "UPDATE trades SET ts=CAST(680000000 AS TIMESTAMP) WHERE id=9",
        ],
        vec![
            "DELETE FROM quotes",
            "INSERT INTO trades VALUES (8,'A',CAST(480000000 AS TIMESTAMP))",
        ],
    ] {
        if !edits.is_empty() {
            s.execute("BEGIN").unwrap();
            for edit in edits {
                s.execute(edit).unwrap();
            }
            s.execute("COMMIT").unwrap();
        }
        // Independent, all-pairs oracle for the hidden ordering and duplicate weights.
        let parse = |rows: Vec<Vec<Value>>| {
            rows.into_iter()
                .map(|row| {
                    let [Value::Int64(id), Value::VarChar(sym), Value::Timestamp(ts)] =
                        row.as_slice()
                    else {
                        panic!("unexpected trade or quote")
                    };
                    (*ts, *id, sym.clone())
                })
                .collect::<Vec<_>>()
        };
        let trades = parse(query_rows(
            s.execute("SELECT id,symbol,ts FROM trades").unwrap(),
        ));
        let quotes = parse(query_rows(
            s.execute("SELECT id,symbol,ts FROM quotes").unwrap(),
        ));
        let mut asof = vec![];
        let mut eager = vec![];
        let mut trailing = vec![];
        for (t, id, key) in trades {
            let mut winner = None;
            for (qt, qid, qkey) in &quotes {
                if key != *qkey {
                    continue;
                }
                let age = t - qt;
                if age >= 0 {
                    winner = winner.max(Some((*qt, *qid)));
                }
                if (-60_000_000..=120_000_000).contains(&age) {
                    let row = vec![Value::Int64(id), Value::Int64(*qid), Value::Int64(age)];
                    if age >= 0 {
                        trailing.push(row.clone());
                    }
                    eager.push(row);
                }
            }
            asof.push(vec![
                Value::Int64(id),
                winner.map_or(Value::Null, |(_, n)| Value::Int64(n)),
            ]);
        }
        for ((_, query), expected) in views.iter().zip([asof, eager, trailing]) {
            assert_eq!(
                rows_to_multiset(query_rows(s.execute(query).unwrap())),
                rows_to_multiset(expected)
            );
        }
        for (v, q) in &views {
            db.wait_for_view_commit_ts(v, db.latest_commit_ts(), Some(Duration::from_secs(10)))
                .unwrap();
            assert_view_matches_sql(&mut s, v, q);
        }
    }
}

#[test]
fn rolling_range_replays_inverse_centers_in_both_directions() {
    let dir = TestDir::new("rolling");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE trades (id BIGINT, symbol VARCHAR, ts TIMESTAMP NOT NULL,qty BIGINT)")
        .unwrap();
    let mut vs = vec!["(100,'B',CAST(600000000 AS TIMESTAMP),1)".to_string()];
    for (i, t) in [
        479999999, 480000000, 480000000, 599999999, 600000000, 600000000, 720000000, 780000000,
        780000000, 780000001, 840000000, 840000001,
    ]
    .iter()
    .enumerate()
    {
        vs.push(format!("({i},'A',CAST({t} AS TIMESTAMP),{})", 1 << i));
    }
    s.execute(&format!("INSERT INTO trades VALUES {}", vs.join(",")))
        .unwrap();
    let mut views = vec![];
    for (name, order, p, q) in [("forward_v", "ASC", 2, 1), ("reverse_v", "DESC", 1, 2)] {
        let sql = format!(
            "SELECT id, SUM(qty) OVER (PARTITION BY symbol ORDER BY ts {order} RANGE BETWEEN INTERVAL '{p} minutes' PRECEDING AND INTERVAL '{q} minute' FOLLOWING) AS total FROM trades"
        );
        for mode in ["sync", "async"] {
            let v = format!("{name}_{mode}");
            s.execute(&format!(
                "CREATE MATERIALIZED VIEW {v} REFRESH {mode} AS {sql}"
            ))
            .unwrap();
            views.push((v, sql.clone()));
        }
    }
    for (step, edit) in [
        "",
        "INSERT INTO trades VALUES (12,'A',CAST(660000000 AS TIMESTAMP),4096)",
        "DELETE FROM trades WHERE id=12",
        "UPDATE trades SET ts=CAST(840000000 AS TIMESTAMP) WHERE id=0",
    ]
    .iter()
    .enumerate()
    {
        if !edit.is_empty() {
            s.execute(edit).unwrap();
        }
        let base = query_rows(s.execute("SELECT id,symbol,ts,qty FROM trades").unwrap());
        let expected = rows_to_multiset(
            base.iter()
                .map(|center| {
                    let Value::Timestamp(t) = center[2] else {
                        panic!()
                    };
                    let sum = base
                        .iter()
                        .filter_map(|row| {
                            let (Value::Timestamp(at), Value::Int64(qty)) = (&row[2], &row[3])
                            else {
                                panic!()
                            };
                            (center[1] == row[1] && (t - 120_000_000..=t + 60_000_000).contains(at))
                                .then_some(*qty)
                        })
                        .sum();
                    vec![center[0].clone(), Value::Int64(sum)]
                })
                .collect(),
        );
        for (v, q) in &views {
            db.wait_for_view_commit_ts(v, db.latest_commit_ts(), Some(Duration::from_secs(10)))
                .unwrap();
            assert_view_matches_sql(&mut s, v, q);
            assert_eq!(
                rows_to_multiset(query_rows(s.execute(q).unwrap())),
                expected
            );
            let rows = query_rows(
                s.execute(&format!(
                    "SELECT total FROM {v} WHERE id IN (4,5,6,7,8,12) ORDER BY id"
                ))
                .unwrap(),
            );
            if step < 3 {
                let expected = if step == 1 {
                    vec![4158, 4158, 4592, 6080, 6080, 4216]
                } else {
                    vec![62, 62, 496, 1984, 1984]
                };
                assert_eq!(
                    rows,
                    expected
                        .into_iter()
                        .map(|n| vec![Value::Int64(n)])
                        .collect::<Vec<_>>()
                );
            }
        }
    }
    for bad in [
        "ORDER BY ts RANGE 1 PRECEDING",
        "ORDER BY qty RANGE INTERVAL '1 minute' PRECEDING",
        "ORDER BY qty,id RANGE 1 PRECEDING",
        "ORDER BY symbol RANGE 1 PRECEDING",
        "ORDER BY qty RANGE -1 PRECEDING",
    ] {
        assert!(
            s.prepare(&format!("SELECT SUM(qty) OVER ({bad}) FROM trades"))
                .is_err()
        );
    }
    s.execute("CREATE TABLE ints (i BIGINT)").unwrap();
    s.execute("INSERT INTO ints VALUES (1),(2),(2),(5),(NULL),(NULL)")
        .unwrap();
    let sql = "SELECT i,COUNT(*) OVER (ORDER BY i DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS n FROM ints";
    s.execute(&format!("CREATE MATERIALIZED VIEW iv AS {sql}"))
        .unwrap();
    s.execute("INSERT INTO ints VALUES (3),(NULL)").unwrap();
    assert_view_matches_sql(&mut s, "iv", sql);
    let rows = query_rows(
        s.execute("SELECT n FROM iv ORDER BY i DESC NULLS LAST")
            .unwrap(),
    );
    assert_eq!(
        rows,
        [2, 4, 4, 4, 3, 3, 3, 3].map(|n| vec![Value::Int64(n)])
    );
}

#[test]
fn recursive_temporal_window_composition_tracks_cascades_and_rollback() {
    let dir = TestDir::new("recursive_temporal");
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute_batch("CREATE TABLE roots (v BIGINT);
        CREATE TABLE edges (src BIGINT,dst BIGINT);
        CREATE TABLE events (id BIGINT, ts TIMESTAMP NOT NULL);
        CREATE TABLE ticks (ts TIMESTAMP NOT NULL,v BIGINT);
        INSERT INTO roots VALUES (1);
        INSERT INTO edges VALUES (1,2),(2,3),(3,2);
        INSERT INTO events VALUES (1,CAST(1 AS TIMESTAMP)),(2,CAST(2 AS TIMESTAMP)),(3,CAST(3 AS TIMESTAMP));
        INSERT INTO ticks VALUES (CAST(1 AS TIMESTAMP),1),(CAST(3 AS TIMESTAMP),4);").unwrap();
    let reach = "WITH RECURSIVE reach(v) AS (SELECT v FROM roots UNION SELECT e.dst FROM reach r JOIN edges e ON e.src=r.v) SELECT t.id,t.ts FROM reach r JOIN events t ON r.v=t.id";
    let temporal = "SELECT l.id,SUM(r.v) OVER (ORDER BY l.ts RANGE INTERVAL '1 microsecond' PRECEDING) AS qty FROM reached l ASOF JOIN ticks r MATCH_CONDITION (l.ts>=r.ts)";
    s.execute(&format!("CREATE MATERIALIZED VIEW reached AS {reach}"))
        .unwrap();
    for mode in ["sync", "async"] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW roll_{mode} REFRESH {mode} AS {temporal}"
        ))
        .unwrap();
        assert!(
            db.advance_view_event_time(&format!("roll_{mode}"), 1)
                .is_err()
        );
    }
    for edit in [
        "BEGIN; DELETE FROM roots; ROLLBACK;",
        "INSERT INTO ticks VALUES(CAST(2 AS TIMESTAMP),2)",
        "DELETE FROM edges WHERE src=1",
        "INSERT INTO edges VALUES (1,3)",
        "DELETE FROM roots",
    ] {
        s.execute_batch(edit).unwrap();
        assert_view_matches_sql(&mut s, "reached", reach);
        db.wait_for_view_commit_ts(
            "roll_async",
            db.latest_commit_ts(),
            Some(Duration::from_secs(10)),
        )
        .unwrap();
        for v in ["roll_sync", "roll_async"] {
            assert_view_matches_sql(&mut s, v, temporal);
        }
    }
}
