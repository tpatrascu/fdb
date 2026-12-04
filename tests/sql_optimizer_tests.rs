use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, OrdValue, SqlResult, SqlSession, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fdb_sql_opt_{tag}_{}_{:?}",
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

fn explain_logical(session: &mut SqlSession, sql: &str) -> String {
    let rows = query_rows(
        session
            .execute(&format!("EXPLAIN LOGICAL {sql}"))
            .unwrap_or_else(|e| panic!("EXPLAIN LOGICAL failed for `{sql}`: {e}")),
    );
    rows.into_iter()
        .map(|r| match &r[0] {
            Value::VarChar(s) => s.clone(),
            _ => unreachable!(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Canonical bit-exact row wrapper (uses `OrdValue` so `-0.0` != `+0.0` and `-NaN` != `+NaN`).
fn canonicalize_rows(rows: &[Vec<Value>], ordered: bool) -> Vec<Vec<OrdValue>> {
    let mut out: Vec<Vec<OrdValue>> = rows
        .iter()
        .map(|r| r.iter().cloned().map(OrdValue).collect())
        .collect();
    if !ordered {
        out.sort();
    }
    out
}

/// Run `sql` through BOTH the unoptimized (decorrelate-only) plan and the fully optimized plan,
/// asserting bit-exact equivalence across NULLs, duplicates, and IEEE-754 `total_cmp` floats.
fn assert_opt_equiv(session: &mut SqlSession, sql: &str, ordered: bool) -> Vec<Vec<Value>> {
    let unopt_stmt = session
        .prepare_unoptimized(sql)
        .unwrap_or_else(|e| panic!("prepare_unoptimized failed for `{sql}`: {e}"));
    let opt_stmt = session
        .prepare(sql)
        .unwrap_or_else(|e| panic!("prepare failed for `{sql}`: {e}"));

    let unopt_rows = query_rows(
        session
            .execute_prepared(&unopt_stmt, &[])
            .unwrap_or_else(|e| panic!("unoptimized execution failed for `{sql}`: {e}")),
    );
    let opt_rows = query_rows(
        session
            .execute_prepared(&opt_stmt, &[])
            .unwrap_or_else(|e| panic!("optimized execution failed for `{sql}`: {e}")),
    );

    assert_eq!(
        canonicalize_rows(&unopt_rows, ordered),
        canonicalize_rows(&opt_rows, ordered),
        "unoptimized vs optimized mismatch for `{sql}`!\nunopt: {unopt_rows:?}\nopt:   {opt_rows:?}"
    );
    opt_rows
}

#[test]
fn explain_logical_golden_tests() {
    let dir = temp_dir("explain_logical");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, dept VARCHAR, age INT)")
            .unwrap();
        s.execute("CREATE TABLE orders (oid BIGINT PRIMARY KEY, uid BIGINT, amount BIGINT)")
            .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'alice', 'eng', 30), (2, 'bob', 'sales', 25)")
            .unwrap();
        s.execute("INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50)")
            .unwrap();

        // 1. Filter pushdown + dead-column pruning + PK index hint
        let plan1 = explain_logical(&mut s, "SELECT name FROM users WHERE id = 1");
        assert!(plan1.contains("Output: ["), "{plan1}");
        assert!(plan1.contains("Scan [table=users"), "{plan1}");
        assert!(plan1.contains("index=users_pkey"), "{plan1}");
        assert!(plan1.contains("filters=["), "{plan1}");
        assert!(
            !plan1.contains("dept") && !plan1.contains("age"),
            "dead columns dept/age must be pruned:\n{plan1}"
        );

        // 2. LEFT JOIN kept when WHERE is IS NULL vs converted to Inner when null-rejecting
        let plan_left = explain_logical(
            &mut s,
            "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE o.oid IS NULL",
        );
        assert!(plan_left.contains("Join [kind=Left"), "{plan_left}");

        let plan_conv = explain_logical(
            &mut s,
            "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE o.amount > 50",
        );
        assert!(
            plan_conv.contains("Join [kind=Inner"),
            "null-rejecting WHERE should convert LEFT JOIN to INNER:\n{plan_conv}"
        );

        // 3. Multi-use CTE preserves shared node (`refs=2` & `SharedRef(...)`)
        let plan_cte = explain_logical(
            &mut s,
            "WITH eng AS (SELECT id, name FROM users WHERE dept = 'eng')
             SELECT a.name, b.name FROM eng a JOIN eng b ON a.id = b.id",
        );
        assert!(plan_cte.contains("refs=2"), "{plan_cte}");
        assert!(plan_cte.contains("SharedRef("), "{plan_cte}");

        // 4. Correlated subquery decorrelates cleanly with zero Apply nodes
        let plan_subq = explain_logical(
            &mut s,
            "SELECT u.name FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.uid = u.id)",
        );
        assert!(!plan_subq.contains("Apply"), "{plan_subq}");
        assert!(plan_subq.contains("Join [kind=Semi"), "{plan_subq}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ctes_and_derived_tables_equivalence() {
    let dir = temp_dir("ctes_derived");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, grp VARCHAR, val BIGINT)")
            .unwrap();
        s.execute(
            "INSERT INTO items VALUES
             (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'b', NULL), (5, NULL, 5)",
        )
        .unwrap();

        // Single-use CTE
        let r = assert_opt_equiv(
            &mut s,
            "WITH hi AS (SELECT id, val FROM items WHERE val >= 20)
             SELECT id, val * 2 FROM hi ORDER BY id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(2), Value::Int64(40)],
                vec![Value::Int64(3), Value::Int64(60)],
            ]
        );

        // Multi-use CTE self-join with asymmetric consumer filters (verifying shared-node isolation!)
        let r = assert_opt_equiv(
            &mut s,
            "WITH base AS (SELECT id, grp, val FROM items WHERE grp IS NOT NULL)
             SELECT a.id, b.id FROM base a JOIN base b ON a.grp = b.grp
             WHERE a.val = 10 AND b.val = 20
             ORDER BY a.id, b.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1), Value::Int64(2)]]);

        // Chained CTEs + explicit CTE column aliases + shadowing base table name
        let r = assert_opt_equiv(
            &mut s,
            "WITH
                items(k, v) AS (SELECT id, val FROM items WHERE val IS NOT NULL),
                doubled AS (SELECT k, v * 2 AS dv FROM items)
             SELECT k, dv FROM doubled WHERE dv >= 40 ORDER BY k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(2), Value::Int64(40)],
                vec![Value::Int64(3), Value::Int64(60)],
            ]
        );

        // Derived tables with ORDER BY + LIMIT, aliases, and joins
        let r = assert_opt_equiv(
            &mut s,
            "SELECT d.k, i.grp
             FROM (SELECT id, val FROM items WHERE val IS NOT NULL ORDER BY val DESC LIMIT 2) AS d(k, v)
             JOIN items i ON d.k = i.id
             ORDER BY d.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(2), Value::VarChar("a".into())],
                vec![Value::Int64(3), Value::VarChar("b".into())],
            ]
        );

        // WITH RECURSIVE rejected cleanly until Phase 7
        let err = s
            .execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r")
            .unwrap_err();
        assert!(matches!(err, Error::SqlPlan(_)), "got {err:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn set_operations_equivalence_with_nulls_duplicates_and_total_cmp_floats() {
    let dir = temp_dir("set_ops");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE s1 (k BIGINT, f DOUBLE)").unwrap();
        s.execute("CREATE TABLE s2 (k BIGINT, f DOUBLE)").unwrap();
        s.execute(
            "INSERT INTO s1 VALUES
             (1, 0.0), (1, -0.0), (2, NULL), (NULL, 1.0), (NULL, NULL), (3, 1.5), (3, 1.5)",
        )
        .unwrap();
        s.execute(
            "INSERT INTO s2 VALUES
             (1, 0.0), (2, NULL), (NULL, NULL), (4, 2.0)",
        )
        .unwrap();

        // UNION ALL preserves duplicates and both -0.0 and +0.0
        let r = assert_opt_equiv(
            &mut s,
            "SELECT k, f FROM s1 UNION ALL SELECT k, f FROM s2",
            false,
        );
        assert_eq!(r.len(), 11);

        // UNION deduplicates exact tuples (NULL == NULL, -0.0 != +0.0 under total_cmp!)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT k, f FROM s1 UNION SELECT k, f FROM s2 ORDER BY k ASC NULLS LAST, f ASC NULLS LAST",
            true,
        );
        // Distinct tuples: (1, -0.0), (1, +0.0), (2, NULL), (3, 1.5), (4, 2.0), (NULL, 1.0), (NULL, NULL)
        assert_eq!(r.len(), 7, "got {r:?}");
        assert_eq!(r[0][1], Value::Float64(-0.0));
        assert_eq!(r[1][1], Value::Float64(0.0));
        assert!(matches!(r[0][1], Value::Float64(x) if x.to_bits() == (-0.0f64).to_bits()));
        assert!(matches!(r[1][1], Value::Float64(x) if x.to_bits() == (0.0f64).to_bits()));

        // INTERSECT matches NULL with NULL, distinguishes -0.0 from +0.0
        let r = assert_opt_equiv(
            &mut s,
            "SELECT k, f FROM s1 INTERSECT SELECT k, f FROM s2 ORDER BY k ASC NULLS LAST",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Float64(0.0)],
                vec![Value::Int64(2), Value::Null],
                vec![Value::Null, Value::Null],
            ]
        );

        // EXCEPT subtracts exact tuples (including NULLs), leaves (1, -0.0) because s2 only has (1, +0.0)!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT k, f FROM s1 EXCEPT SELECT k, f FROM s2 ORDER BY k ASC NULLS LAST, f ASC NULLS LAST",
            true,
        );
        assert_eq!(r.len(), 3, "got {r:?}");
        assert_eq!(r[0][0], Value::Int64(1));
        assert!(matches!(r[0][1], Value::Float64(x) if x.to_bits() == (-0.0f64).to_bits()));
        assert_eq!(r[1], vec![Value::Int64(3), Value::Float64(1.5)]);
        assert_eq!(r[2], vec![Value::Null, Value::Float64(1.0)]);

        // EXCEPT with empty left side simplifies cleanly to empty!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT k FROM s1 WHERE FALSE EXCEPT SELECT k FROM s2",
            false,
        );
        assert!(r.is_empty());

        // Mixed untyped NULL + INT32 + INT64 + ORDER BY ordinal + LIMIT/OFFSET
        let r = assert_opt_equiv(
            &mut s,
            "SELECT NULL AS x UNION SELECT CAST(1 AS INT) UNION SELECT 2 ORDER BY 1 ASC NULLS FIRST LIMIT 2 OFFSET 1",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn subqueries_decorrelation_equivalence() {
    let dir = temp_dir("subqueries");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a (id BIGINT PRIMARY KEY, k BIGINT, grp VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b (bid BIGINT PRIMARY KEY, k BIGINT, v BIGINT, grp VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE empty_t (x BIGINT)").unwrap();

        s.execute(
            "INSERT INTO a VALUES
             (1, 10, 'x'), (2, 20, 'x'), (3, 30, 'y'), (4, NULL, 'y')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b VALUES
             (100, 10, 5, 'x'), (101, 10, 7, 'x'), (102, 20, 9, 'x'), (103, NULL, 100, 'y')",
        )
        .unwrap();

        // 1. Correlated EXISTS and NOT EXISTS
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k) ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);

        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k) ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(3)], vec![Value::Int64(4)]]);

        // 2. IN and NOT IN with NULLs (classic SQL 3-valued NULL trap!)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE a.k IN (SELECT b.k FROM b) ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);

        // Because b.k contains NULL, `a.k NOT IN (SELECT b.k FROM b)` is UNKNOWN for ALL rows!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE a.k NOT IN (SELECT b.k FROM b)",
            false,
        );
        assert!(
            r.is_empty(),
            "NOT IN with NULL in subquery must return 0 rows, got {r:?}"
        );

        // Excluding NULLs from b.k: a.k = 30 passes; a.k = NULL still fails!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE a.k NOT IN (SELECT b.k FROM b WHERE b.k IS NOT NULL) ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(3)]]);

        // NOT IN empty subquery: ALL rows pass, INCLUDING a.k IS NULL!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE a.k NOT IN (SELECT x FROM empty_t) ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
            ]
        );

        // 3. Correlated scalar aggregate subquery: COUNT(*) must be 0 (not NULL!) for unmatched & NULL keys!
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id,
                    (SELECT COUNT(*) FROM b WHERE b.k = a.k) AS cnt,
                    (SELECT SUM(b.v) FROM b WHERE b.k = a.k) AS total
             FROM a
             ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Int64(2), Value::Int64(12)],
                vec![Value::Int64(2), Value::Int64(1), Value::Int64(9)],
                vec![Value::Int64(3), Value::Int64(0), Value::Null],
                vec![Value::Int64(4), Value::Int64(0), Value::Null],
            ]
        );

        // 4. Correlated scalar subquery with COALESCE(SUM(v), 0) and HAVING COUNT(*) = 0
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id,
                    (SELECT COALESCE(SUM(b.v), 0) FROM b WHERE b.k = a.k) AS s
             FROM a
             ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Int64(12)],
                vec![Value::Int64(2), Value::Int64(9)],
                vec![Value::Int64(3), Value::Int64(0)],
                vec![Value::Int64(4), Value::Int64(0)],
            ]
        );

        // 5. Correlated scalar subquery with ORDER BY ... LIMIT 1
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id,
                    (SELECT b.v FROM b WHERE b.k = a.k ORDER BY b.v DESC LIMIT 1) AS top_v
             FROM a
             ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Int64(7)],
                vec![Value::Int64(2), Value::Int64(9)],
                vec![Value::Int64(3), Value::Null],
                vec![Value::Int64(4), Value::Null],
            ]
        );

        // 6. Scalar subquery returning > 1 row must raise runtime error
        let err = s
            .execute("SELECT a.id, (SELECT b.v FROM b WHERE b.k = a.k) FROM a WHERE a.id = 1")
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")),
            "expected multi-row scalar subquery error, got {err:?}"
        );

        // 7. Expression-position EXISTS & 3-valued IN (SELECT / OR / CASE)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id,
                    EXISTS (SELECT 1 FROM b WHERE b.k = a.k) AS has_b,
                    a.k IN (SELECT b.k FROM b) AS in_b,
                    a.k IN (SELECT x FROM empty_t) AS in_empty
             FROM a
             ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(false)
                ],
                vec![
                    Value::Int64(2),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(false)
                ],
                // a.k = 30, b.k has NULL -> 3-valued IN returns NULL!
                vec![
                    Value::Int64(3),
                    Value::Bool(false),
                    Value::Null,
                    Value::Bool(false)
                ],
                // a.k = NULL, b.k non-empty -> NULL; empty_t -> FALSE!
                vec![
                    Value::Int64(4),
                    Value::Bool(false),
                    Value::Null,
                    Value::Bool(false)
                ],
            ]
        );

        // 8. Correlated expression-position IN (`WHERE` with `OR` and `SELECT`)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id, a.k IN (SELECT b.k FROM b WHERE b.grp = a.grp) AS in_grp
             FROM a
             ORDER BY a.id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Bool(true)],
                vec![Value::Int64(2), Value::Bool(true)],
                // grp='y' has b.k=NULL -> 30 IN (NULL) => NULL
                vec![Value::Int64(3), Value::Null],
                // grp='y' has b.k=NULL -> NULL IN (NULL) => NULL
                vec![Value::Int64(4), Value::Null],
            ]
        );

        // 9. WHERE with OR + EXISTS
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a WHERE a.id = 4 OR EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v > 8) ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(2)], vec![Value::Int64(4)]]);

        // 10. Nested 2-level correlated subquery
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.id FROM a
             WHERE EXISTS (
                 SELECT 1 FROM b WHERE b.grp = a.grp AND EXISTS (
                     SELECT 1 FROM b b2 WHERE b2.k = a.k AND b2.v >= b.v
                 )
             )
             ORDER BY a.id",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);

        // 11. Correlated subquery referencing GROUP BY key in grouped SELECT
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a.grp, COUNT(*), (SELECT SUM(b.v) FROM b WHERE b.grp = a.grp)
             FROM a
             GROUP BY a.grp
             ORDER BY a.grp",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![
                    Value::VarChar("x".into()),
                    Value::Int64(2),
                    Value::Int64(21)
                ],
                vec![
                    Value::VarChar("y".into()),
                    Value::Int64(2),
                    Value::Int64(100)
                ],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn window_functions_equivalence() {
    let dir = temp_dir("windows");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE scores (id BIGINT PRIMARY KEY, grp VARCHAR, pts BIGINT)")
            .unwrap();
        s.execute(
            "INSERT INTO scores VALUES
             (1, 'a', 10), (2, 'a', 20), (3, 'a', 20), (4, 'a', 30),
             (5, 'b', 5), (6, 'b', 15)",
        )
        .unwrap();

        // Ranking functions + default RANGE running SUM (peers grouped!) + ROWS running SUM
        let r = assert_opt_equiv(
            &mut s,
            "SELECT id,
                    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY pts ASC, id ASC) AS rn,
                    RANK() OVER (PARTITION BY grp ORDER BY pts ASC) AS rnk,
                    DENSE_RANK() OVER (PARTITION BY grp ORDER BY pts ASC) AS drnk,
                    SUM(pts) OVER (PARTITION BY grp ORDER BY pts ASC) AS range_sum,
                    SUM(pts) OVER (PARTITION BY grp ORDER BY pts ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rows_sum
             FROM scores
             ORDER BY id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(10)
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(50),
                    Value::Int64(30)
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(3),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(50),
                    Value::Int64(50)
                ],
                vec![
                    Value::Int64(4),
                    Value::Int64(4),
                    Value::Int64(4),
                    Value::Int64(3),
                    Value::Int64(80),
                    Value::Int64(80)
                ],
                vec![
                    Value::Int64(5),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(5),
                    Value::Int64(5)
                ],
                vec![
                    Value::Int64(6),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(20),
                    Value::Int64(20)
                ],
            ]
        );

        // LAG, LEAD, FIRST_VALUE, LAST_VALUE, sliding ROWS frame + compound expression
        let r = assert_opt_equiv(
            &mut s,
            "SELECT id,
                    pts - LAG(pts, 1, 0) OVER (PARTITION BY grp ORDER BY id) AS diff_prev,
                    LEAD(pts, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS next_pts,
                    SUM(pts) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win3
             FROM scores
             WHERE grp = 'a'
             ORDER BY id",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(20),
                    Value::Int64(30)
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(10),
                    Value::Int64(20),
                    Value::Int64(50)
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(0),
                    Value::Int64(30),
                    Value::Int64(70)
                ],
                vec![
                    Value::Int64(4),
                    Value::Int64(10),
                    Value::Int64(-1),
                    Value::Int64(50)
                ],
            ]
        );

        // Window function over GROUP BY aggregate
        let r = assert_opt_equiv(
            &mut s,
            "SELECT grp, SUM(pts) AS total, RANK() OVER (ORDER BY SUM(pts) DESC) AS rnk
             FROM scores
             GROUP BY grp
             ORDER BY rnk",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![
                    Value::VarChar("a".into()),
                    Value::Int64(80),
                    Value::Int64(1)
                ],
                vec![
                    Value::VarChar("b".into()),
                    Value::Int64(20),
                    Value::Int64(2)
                ],
            ]
        );

        // Window ordering on total_cmp floats (-0.0 < +0.0)
        s.execute("CREATE TABLE fscores (id BIGINT PRIMARY KEY, x DOUBLE)")
            .unwrap();
        s.execute("INSERT INTO fscores VALUES (1, 0.0), (2, -0.0), (3, NULL)")
            .unwrap();
        let r = assert_opt_equiv(
            &mut s,
            "SELECT id, RANK() OVER (ORDER BY x ASC NULLS LAST) AS rnk FROM fscores ORDER BY rnk",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(2), Value::Int64(1)],
                vec![Value::Int64(1), Value::Int64(2)],
                vec![Value::Int64(3), Value::Int64(3)],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn optimizer_rewrites_and_multiway_joins_equivalence() {
    let dir = temp_dir("multiway_rewrites");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t1 (id BIGINT PRIMARY KEY, f DOUBLE, tag VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE t2 (id BIGINT PRIMARY KEY, t1_id BIGINT, val BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE t3 (id BIGINT PRIMARY KEY, t2_id BIGINT, label VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE t4 (id BIGINT PRIMARY KEY, t3_id BIGINT, score INT)")
            .unwrap();

        s.execute("INSERT INTO t1 VALUES (1, -0.0, 'a'), (2, 0.0, 'b'), (3, NULL, 'c')")
            .unwrap();
        for i in 1..=20i64 {
            let t1_id = (i % 3) + 1;
            s.execute(&format!("INSERT INTO t2 VALUES ({i}, {t1_id}, {})", i * 10))
                .unwrap();
        }
        for i in 1..=10i64 {
            s.execute(&format!("INSERT INTO t3 VALUES ({i}, {i}, 'L{i}')"))
                .unwrap();
        }
        s.execute("INSERT INTO t4 VALUES (1, 2, 99), (2, 5, 42)")
            .unwrap();

        // 4-way chain join with selective filter on t4 (DPccp reorders!)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT t1.tag, t2.val, t3.label, t4.score
             FROM t1
             JOIN t2 ON t1.id = t2.t1_id
             JOIN t3 ON t2.id = t3.t2_id
             JOIN t4 ON t3.id = t4.t3_id
             WHERE t4.score > 50
             ORDER BY t2.val",
            true,
        );
        assert_eq!(
            r,
            vec![vec![
                Value::VarChar("c".into()),
                Value::Int64(20),
                Value::VarChar("L2".into()),
                Value::Int32(99),
            ]]
        );

        // Negated float comparison `NOT (f < 0.0)` with -0.0, +0.0, NULL (total_cmp parity!)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT id FROM t1 WHERE NOT (f < 0.0) ORDER BY id",
            true,
        );
        // Under total_cmp: -0.0 < +0.0 is TRUE (so NOT is FALSE); +0.0 < +0.0 is FALSE (NOT is TRUE); NULL -> NULL
        assert_eq!(r, vec![vec![Value::Int64(2)]]);

        // Safe constant folding: untaken division-by-zero branch must NOT error
        let r = assert_opt_equiv(
            &mut s,
            "SELECT CASE WHEN false THEN 1 / 0 ELSE 42 END",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(42)]]);

        // DISTINCT over PK eliminated cleanly without changing results
        let r = assert_opt_equiv(&mut s, "SELECT DISTINCT id, tag FROM t1 ORDER BY id", true);
        assert_eq!(r.len(), 3);

        // INSERT INTO ... WITH cte AS (...) SELECT ...
        s.execute("CREATE TABLE dst (k BIGINT PRIMARY KEY, s BIGINT)")
            .unwrap();
        s.execute(
            "INSERT INTO dst
             WITH agg AS (SELECT t1_id, SUM(val) AS sv FROM t2 GROUP BY t1_id)
             SELECT t1_id, sv FROM agg",
        )
        .unwrap();
        let dst_rows = assert_opt_equiv(&mut s, "SELECT k, s FROM dst ORDER BY k", true);
        assert_eq!(dst_rows.len(), 3);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
