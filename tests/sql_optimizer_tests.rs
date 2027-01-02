use std::collections::BTreeSet;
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

/// Extract the `est_rows=<val>` numeric estimate from a single `EXPLAIN LOGICAL` line.
fn parse_est_rows(line: &str) -> Option<f64> {
    let (_, rest) = line.split_once("est_rows=")?;
    let num = rest
        .split(|c: char| !c.is_ascii_digit() && c != '.')
        .next()?;
    num.parse::<f64>().ok()
}

/// Extract the `NodeId` prefix (e.g. `"n2"`) from an indented `EXPLAIN LOGICAL` node line.
fn parse_node_id(line: &str) -> Option<&str> {
    let trimmed = line.trim_start();
    let (id, _) = trimmed.split_once(": ")?;
    id.starts_with('n').then_some(id)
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

        // 1. Filter pushdown + dead-column pruning + PK index hint + exact ColIds & est_rows
        let plan1 = explain_logical(&mut s, "SELECT name FROM users WHERE id = 1");
        assert!(plan1.contains("Output: [c1(name)]"), "{plan1}");
        assert!(plan1.contains("Scan [table=users"), "{plan1}");
        assert!(
            plan1.contains("cols=[u0->c0(id), u1->c1(name)]"),
            "dead columns dept/age must be pruned to exact live Scan cols:\n{plan1}"
        );
        assert!(
            plan1.contains("index=users_pkey(eq=1, range=(false,false))"),
            "{plan1}"
        );
        assert!(plan1.contains("filters=[(c0(id) = 1)]"), "{plan1}");
        assert!(
            !plan1.contains("dept") && !plan1.contains("age"),
            "dead columns dept/age must be pruned:\n{plan1}"
        );
        let scan1_line = plan1
            .lines()
            .find(|l| l.contains("Scan [table=users"))
            .unwrap();
        assert_eq!(
            parse_est_rows(scan1_line),
            Some(1.0),
            "PK point lookup must estimate est_rows=1.0:\n{plan1}"
        );

        // 2. LEFT JOIN kept when WHERE is IS NULL vs converted to Inner when null-rejecting
        let plan_left = explain_logical(
            &mut s,
            "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE o.oid IS NULL",
        );
        assert!(plan_left.contains("Output: [c1(name)]"), "{plan_left}");
        assert!(
            plan_left.contains("Join [kind=Left, eq=[c0(id) = c6(uid)], method=hash, rows~2 x 2,"),
            "{plan_left}"
        );
        assert!(
            plan_left.contains("Filter [predicates=[(c5(oid) IS NULL)], est_rows=1.0]"),
            "{plan_left}"
        );
        let users_left_line = plan_left
            .lines()
            .find(|l| l.contains("Scan [table=users"))
            .unwrap();
        let orders_left_line = plan_left
            .lines()
            .find(|l| l.contains("Scan [table=orders"))
            .unwrap();
        assert_eq!(parse_est_rows(users_left_line), Some(2.0), "{plan_left}");
        assert_eq!(parse_est_rows(orders_left_line), Some(2.0), "{plan_left}");

        let plan_conv = explain_logical(
            &mut s,
            "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE o.amount > 50",
        );
        assert!(
            plan_conv.contains("Join [kind=Inner"),
            "null-rejecting WHERE should convert LEFT JOIN to INNER:\n{plan_conv}"
        );
        assert!(
            plan_conv.contains("filters=[(c7(amount) > 50)]"),
            "pushed right filter should land on orders Scan:\n{plan_conv}"
        );
        let conv_join_line = plan_conv
            .lines()
            .find(|l| l.contains("Join [kind=Inner"))
            .unwrap();
        assert!(
            parse_est_rows(conv_join_line).is_some_and(|r| (1.0..=4.0).contains(&r)),
            "expected bounded est_rows on converted inner join:\n{plan_conv}"
        );

        // 3. Multi-use CTE preserves exact shared NodeId (`refs=2` & matching `SharedRef(n...)`)
        let plan_cte = explain_logical(
            &mut s,
            "WITH eng AS (SELECT DISTINCT id, name FROM users WHERE dept = 'eng')
             SELECT a.name, b.name FROM eng a JOIN eng b ON a.id = b.id",
        );
        let shared_line = plan_cte
            .lines()
            .find(|l| l.contains("refs=2"))
            .unwrap_or_else(|| panic!("expected refs=2 shared CTE node:\n{plan_cte}"));
        let shared_nid = parse_node_id(shared_line)
            .unwrap_or_else(|| panic!("expected NodeId on shared line `{shared_line}`"));
        assert!(
            plan_cte.contains(&format!("SharedRef({shared_nid})")),
            "expected SharedRef({shared_nid}) matching shared CTE node:\n{plan_cte}"
        );
        assert!(
            plan_cte.contains("filters=[(c2(dept) = 'eng')]"),
            "CTE predicate must be pushed into shared Scan:\n{plan_cte}"
        );

        // 4. Correlated subquery decorrelates cleanly with exact Semi join eq key and zero Apply
        let plan_subq = explain_logical(
            &mut s,
            "SELECT u.name FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.uid = u.id)",
        );
        assert!(!plan_subq.contains("Apply"), "{plan_subq}");
        assert!(
            plan_subq.contains("Join [kind=Semi, eq=[c0(id) = c6(uid)]"),
            "expected concrete Semi join equality key:\n{plan_subq}"
        );
        assert!(
            plan_subq.contains("cols=[u0->c0(id), u1->c1(name)]"),
            "outer users Scan should prune unused dept/age cols:\n{plan_subq}"
        );
        assert!(
            plan_subq.contains("cols=[u1->c6(uid)]"),
            "inner orders Scan should prune unused oid/amount cols:\n{plan_subq}"
        );

        // 5. Concrete 3-way join ordering golden check: `big(100) ⋈ med(30) ⋈ small(3)`
        //    Written in suboptimal order `(big JOIN med) JOIN small`; DPccp must join `small`
        //    with `big` before `med` and place the smaller side on the right (build side) of
        //    every Join node. `big.sk` spans 10 values and `small` holds 3 of them, so the
        //    sampled NDVs (ENG-6) make `big ⋈ small` (~30 rows) more selective than
        //    `big ⋈ med` (~100 rows).
        s.execute("CREATE TABLE big (id BIGINT PRIMARY KEY, mk BIGINT, sk BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE med (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE small (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)")
            .unwrap();
        for i in 1..=100i64 {
            s.execute(&format!(
                "INSERT INTO big VALUES ({i}, {}, {})",
                (i % 30) + 1,
                (i % 10) + 1
            ))
            .unwrap();
        }
        for i in 1..=30i64 {
            s.execute(&format!("INSERT INTO med VALUES ({i}, {i}, {})", i * 10))
                .unwrap();
        }
        for i in 1..=3i64 {
            s.execute(&format!("INSERT INTO small VALUES ({i}, {i}, {})", i * 100))
                .unwrap();
        }

        let plan_3way = explain_logical(
            &mut s,
            "SELECT big.id, med.v, small.v
             FROM big
             JOIN med ON big.mk = med.k
             JOIN small ON big.sk = small.k",
        );
        let lines: Vec<&str> = plan_3way.lines().collect();
        let big_line = lines
            .iter()
            .find(|l| l.contains("Scan [table=big"))
            .unwrap_or_else(|| panic!("missing big scan:\n{plan_3way}"));
        let med_line = lines
            .iter()
            .find(|l| l.contains("Scan [table=med"))
            .unwrap_or_else(|| panic!("missing med scan:\n{plan_3way}"));
        let small_line = lines
            .iter()
            .find(|l| l.contains("Scan [table=small"))
            .unwrap_or_else(|| panic!("missing small scan:\n{plan_3way}"));
        assert_eq!(parse_est_rows(big_line), Some(100.0), "{plan_3way}");
        assert_eq!(parse_est_rows(med_line), Some(30.0), "{plan_3way}");
        assert_eq!(parse_est_rows(small_line), Some(3.0), "{plan_3way}");

        // Find every Join line and its two direct child lines (indent + 2 spaces) to assert
        // both join order (`small` deeper than `med`) and build-side orientation (`r_est <= l_est`).
        let indent_of = |l: &str| l.len() - l.trim_start().len();
        assert!(
            indent_of(small_line) > indent_of(med_line),
            "DPccp must join `small` inside the inner join before `med`:\n{plan_3way}"
        );
        assert_eq!(
            indent_of(big_line),
            indent_of(small_line),
            "`big` and `small` should be siblings in the inner join:\n{plan_3way}"
        );
        let mut join_count = 0usize;
        for (i, line) in lines.iter().enumerate() {
            if !line.contains(": Join [") {
                continue;
            }
            join_count += 1;
            let child_indent = indent_of(line) + 2;
            let mut direct_children = Vec::new();
            for &sub in &lines[(i + 1)..] {
                let ind = indent_of(sub);
                if ind < child_indent {
                    break;
                }
                if ind == child_indent {
                    direct_children.push(sub);
                }
            }
            assert_eq!(
                direct_children.len(),
                2,
                "expected 2 direct children under `{line}`:\n{plan_3way}"
            );
            let l_est = parse_est_rows(direct_children[0])
                .unwrap_or_else(|| panic!("missing est_rows on `{}`", direct_children[0]));
            let r_est = parse_est_rows(direct_children[1])
                .unwrap_or_else(|| panic!("missing est_rows on `{}`", direct_children[1]));
            assert!(
                r_est <= l_est,
                "build side (right={r_est}) must be <= probe side (left={l_est}) under `{line}`:\n{plan_3way}"
            );
        }
        assert_eq!(
            join_count, 2,
            "expected 2 Join nodes in 3-way join:\n{plan_3way}"
        );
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
            "WITH base AS MATERIALIZED (SELECT id, grp, val FROM items WHERE grp IS NOT NULL)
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

        // Phase 7 (P7.3–P7.4): WITH RECURSIVE evaluates to exact rows 1, 2, 3 across opt and unopt.
        let rec_rows = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r ORDER BY n",
            true,
        );
        assert_eq!(
            rec_rows,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
            ]
        );

        // Distinct invalid WITH RECURSIVE definitions rejected cleanly with SqlPlan.
        for bad_sql in [
            // No anchor
            "WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT n FROM r) SELECT * FROM r",
            // Mutual recursion / forward reference
            "WITH RECURSIVE a(n) AS (SELECT n FROM b), b(n) AS (SELECT n FROM a) SELECT * FROM a",
            // Reserved name must not fall through to catalog table `items`
            "WITH RECURSIVE items(id) AS (SELECT id FROM items) SELECT * FROM items",
            // Non-linear (multiple self-references)
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r1.n + r2.n FROM r r1 JOIN r r2 ON r1.n = r2.n) SELECT * FROM r",
            // Null-supplying side and recursive references inside subqueries
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n FROM items i LEFT JOIN r ON i.id = r.n) SELECT * FROM r",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 1 WHERE EXISTS (SELECT 1 FROM r)) SELECT * FROM r",
            // DISTINCT on feedback path
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT DISTINCT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
            // Aggregation on feedback path
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT SUM(n) FROM r) SELECT * FROM r",
            // Window on feedback path
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT ROW_NUMBER() OVER (ORDER BY n) FROM r WHERE n < 3) SELECT * FROM r",
            // ORDER BY / LIMIT on recursive CTE definition
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 ORDER BY n LIMIT 2) SELECT * FROM r",
            // UNION inside step
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT n + 2 FROM r WHERE n < 3)) SELECT * FROM r",
            // Untyped NULL in anchor without CAST
            "WITH RECURSIVE r(n) AS (SELECT NULL UNION ALL SELECT 1 FROM r) SELECT * FROM r",
            // Incompatible/widening step type without CAST
            "WITH RECURSIVE r(n) AS (SELECT CAST(1 AS INT) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(_)),
                "expected SqlPlan for `{bad_sql}`, got {err:?}"
            );
        }

        // A recursion that depends on the enclosing row is decorrelated.
        let SqlResult::Query { rows, .. } = s
            .execute(
                "SELECT i.id FROM items i WHERE 3 IN (WITH RECURSIVE r(n) AS (SELECT 1
                 UNION ALL SELECT n + 1 FROM r WHERE n < i.id) SELECT n FROM r) ORDER BY i.id",
            )
            .unwrap()
        else {
            panic!("not a query")
        };
        assert_eq!(
            rows,
            [3, 4, 5].map(|id| vec![Value::Int64(id)]),
            "correlated recursion"
        );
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

#[test]
fn pushdown_join_multi_conjunct_and_subqueries_regression() {
    let dir = temp_dir("pushdown_join_multi_conjunct");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a1 (k BIGINT PRIMARY KEY, g BIGINT, v BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k BIGINT PRIMARY KEY, g BIGINT, v BIGINT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, 40), (5, 2, 50), (6, 3, 60)",
        )
        .unwrap();
        s.execute("INSERT INTO b1 VALUES (1, 1, 50), (2, 2, 200), (3, 3, 300), (4, NULL, 400)")
            .unwrap();

        // Multi-conjunct INNER JOIN ON + WHERE
        let mut r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND b1.v > 100 WHERE a1.k < 5",
            false,
        );
        r.sort_by_key(|row| match row[0] {
            Value::Int64(v) => v,
            _ => unreachable!(),
        });
        assert_eq!(r, vec![vec![Value::Int64(3)], vec![Value::Int64(4)]]);

        // LEFT JOIN ... ON ... AND ... WHERE ... (both left-only and non-null-rejecting IS NULL)
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.v
             FROM a1 LEFT JOIN b1 ON a1.g = b1.g AND b1.v > 100
             WHERE a1.k < 5
             ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Null],
                vec![Value::Int64(2), Value::Null],
                vec![Value::Int64(3), Value::Int64(200)],
                vec![Value::Int64(4), Value::Int64(200)],
            ]
        );

        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k
             FROM a1 LEFT JOIN b1 ON a1.g = b1.g AND b1.v > 100
             WHERE b1.v IS NULL
             ORDER BY a1.k",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);

        // Correlated non-equi EXISTS ... AND ...
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k
             FROM a1
             WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND b1.v > a1.v * 5)
               AND a1.k < 5
             ORDER BY a1.k",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(3)]]);

        // NOT IN (subquery WHERE ...) AND ...
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k
             FROM a1
             WHERE a1.g NOT IN (SELECT b1.g FROM b1 WHERE b1.v > 100 AND b1.g IS NOT NULL)
               AND a1.k < 5
             ORDER BY a1.k",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);

        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k
             FROM a1
             WHERE a1.g NOT IN (SELECT b1.g FROM b1 WHERE b1.v > 100)
               AND a1.k < 5",
            false,
        );
        assert!(r.is_empty());

        // CTE self-join ON ... AND ... WHERE ...
        let r = assert_opt_equiv(
            &mut s,
            "WITH c AS (SELECT k, g, v FROM a1)
             SELECT x.k, y.k
             FROM c x JOIN c y ON x.g = y.g AND y.v > 30
             WHERE x.k < 5
             ORDER BY x.k, y.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(3), Value::Int64(4)],
                vec![Value::Int64(3), Value::Int64(5)],
                vec![Value::Int64(4), Value::Int64(4)],
                vec![Value::Int64(4), Value::Int64(5)],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn union_all_zero_live_columns_pruning_regression() {
    let dir = temp_dir("union_all_zero_live");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE u (a BIGINT PRIMARY KEY, b BIGINT)")
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 10), (2, 20)").unwrap();
        s.execute("INSERT INTO u VALUES (3, 30), (4, 40), (5, 50)")
            .unwrap();

        let r = assert_opt_equiv(
            &mut s,
            "SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(2)]]);

        let r = assert_opt_equiv(
            &mut s,
            "SELECT count(*) FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(5)]]);

        let r = assert_opt_equiv(
            &mut s,
            "SELECT 1 FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(1)]; 5]);

        let r = assert_opt_equiv(
            &mut s,
            "WITH z AS (SELECT a FROM t UNION ALL SELECT a FROM u) SELECT count(*) FROM z",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(5)]]);

        // Shared branch in UnionAll where another consumer reads columns from the same CTE.
        let r = assert_opt_equiv(
            &mut s,
            "WITH bt AS (SELECT a, b FROM t)
             SELECT
                 (SELECT count(*) FROM (SELECT a FROM bt UNION ALL SELECT a FROM u) z),
                 sum(bt.b)
             FROM bt",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(5), Value::Int64(30)]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dead_inner_order_by_beneath_project_eliminated() {
    let dir = temp_dir("dead_inner_order_by");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE big (k BIGINT PRIMARY KEY, g BIGINT)")
            .unwrap();
        s.execute("INSERT INTO big VALUES (1, 30), (2, 10), (3, 20), (4, 40)")
            .unwrap();

        let plan = explain_logical(
            &mut s,
            "SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z",
        );
        assert!(
            !plan.contains("TopK"),
            "dead inner ORDER BY beneath Project+Aggregate must be eliminated:\n{plan}"
        );

        let r = assert_opt_equiv(
            &mut s,
            "SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(4)]]);

        // Inner ORDER BY with LIMIT MUST remain intact and return 2.
        let plan_lim = explain_logical(
            &mut s,
            "SELECT count(*) FROM (SELECT k FROM big ORDER BY g LIMIT 2) z",
        );
        assert!(
            plan_lim.contains("TopK"),
            "TopK with LIMIT must not be eliminated:\n{plan_lim}"
        );
        let r_lim = assert_opt_equiv(
            &mut s,
            "SELECT count(*) FROM (SELECT k FROM big ORDER BY g LIMIT 2) z",
            false,
        );
        assert_eq!(r_lim, vec![vec![Value::Int64(2)]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn binder_alias_hides_base_name_and_depth2_correlation_regression() {
    let dir = temp_dir("binder_alias_f02");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
        s.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (1, 40), (NULL, 50)")
            .unwrap();

        // F-02: Correlated inner aliased table must not capture outer base table qualifier `t`.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t ORDER BY b",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(10), Value::Int64(40)],
                vec![Value::Int64(20), Value::Int64(20)],
                vec![Value::Int64(30), Value::Int64(30)],
                vec![Value::Int64(40), Value::Int64(40)],
                vec![Value::Int64(50), Value::Null],
            ]
        );

        // F-02: Self-join with one aliased side must not report spurious ambiguity on `t`.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT t.b FROM t JOIN t t2 ON t.a = t2.a ORDER BY t.b",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(10)],
                vec![Value::Int64(10)],
                vec![Value::Int64(20)],
                vec![Value::Int64(30)],
                vec![Value::Int64(40)],
                vec![Value::Int64(40)],
            ]
        );

        // F-02: CTE self-join with one aliased side resolves `x` exclusively to un-aliased `x`.
        let r = assert_opt_equiv(
            &mut s,
            "WITH x AS (SELECT a, b FROM t)
             SELECT x.a, y.b FROM x JOIN x y ON x.a = y.a ORDER BY x.a, y.b",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(1), Value::Int64(40)],
                vec![Value::Int64(1), Value::Int64(40)],
                vec![Value::Int64(2), Value::Int64(20)],
                vec![Value::Int64(3), Value::Int64(30)],
            ]
        );

        // F-02: Referencing hidden base table name when aliased returns an error.
        let err = s
            .execute("SELECT t2.b FROM t t2 WHERE t.b = 1")
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("unknown table qualifier 't'")),
            "expected unknown table qualifier 't', got {err:?}"
        );

        // F-02: Qualified wildcard respects alias hiding and detects ambiguity.
        let r = assert_opt_equiv(&mut s, "SELECT t2.* FROM t t2 ORDER BY t2.b", true);
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(20)],
                vec![Value::Int64(3), Value::Int64(30)],
                vec![Value::Int64(1), Value::Int64(40)],
                vec![Value::Null, Value::Int64(50)],
            ]
        );
        let err = s.execute("SELECT t.* FROM t t2").unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("unknown table qualifier 't'")),
            "expected unknown table qualifier 't', got {err:?}"
        );
        let err = s
            .execute("SELECT t.* FROM t JOIN t ON t.a = t.a")
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("ambiguous")),
            "expected ambiguous qualifier error, got {err:?}"
        );

        // F-02: All 7 depth-2 queries from `queries_depth2.txt` + 2 scalar-subquery depth-2
        // queries from `probe02_depth2_correlation.log` verbatim (`FROM a1 ... FROM a1 a2`).
        s.execute("CREATE TABLE a1 (k INT PRIMARY KEY, g INT, v INT, w VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k INT PRIMARY KEY, g INT, v INT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10, 'p'), (2, 1, 20, 'q'), (3, 2, NULL, 'p'), (4, 2, 40, NULL),
             (5, 3, 10, 'r'), (6, NULL, 60, 'p'), (7, 3, NULL, 'q'), (8, 1, 20, 'p')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b1 VALUES
             (1, 1, 100), (2, 2, 200), (3, 2, NULL), (4, NULL, 400), (5, 3, 100), (6, 9, 600)",
        )
        .unwrap();

        let r1 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.k <> a1.k)) ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r1,
            vec![1, 2, 3, 4, 5, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        let r2 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k <> a1.k)) ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r2,
            vec![1, 2, 3, 4, 5, 6, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        let r3 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k <> a1.k)) ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r3,
            vec![1, 2, 3, 4, 5, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        let r4 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.k = a1.k)) ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r4,
            vec![1, 2, 3, 4, 5, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        let r5 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v > a1.v)) ORDER BY a1.k",
            true,
        );
        assert_eq!(r5, vec![vec![Value::Int32(1)]]);

        let expected_group_counts = vec![
            vec![Value::Int32(1), Value::Int64(1)],
            vec![Value::Int32(2), Value::Int64(1)],
            vec![Value::Int32(3), Value::Int64(2)],
            vec![Value::Int32(4), Value::Int64(2)],
            vec![Value::Int32(5), Value::Int64(1)],
            vec![Value::Int32(6), Value::Int64(0)],
            vec![Value::Int32(7), Value::Int64(1)],
            vec![Value::Int32(8), Value::Int64(1)],
        ];

        let r6 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, (SELECT count(*) FROM b1 WHERE b1.g = a1.g) FROM a1 ORDER BY a1.k",
            true,
        );
        assert_eq!(r6, expected_group_counts);

        let r7 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, (SELECT count(*) FROM b1 WHERE EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g)) FROM a1 ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r7,
            (1..=8)
                .map(|k| vec![Value::Int32(k), Value::Int64(4)])
                .collect::<Vec<_>>()
        );

        let r8 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, (SELECT count(*) FROM b1 WHERE b1.g IN (SELECT g FROM a1 a2 WHERE a2.k = a1.k)) FROM a1 ORDER BY a1.k",
            true,
        );
        assert_eq!(r8, expected_group_counts);

        let r9 = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, (SELECT count(*) FROM b1 WHERE EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k = a1.k AND a2.g = b1.g)) FROM a1 ORDER BY a1.k",
            true,
        );
        assert_eq!(r9, expected_group_counts);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn correlated_derived_table_inside_subquery_regression() {
    let dir = temp_dir("correlated_derived_f11");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a1 (k INT PRIMARY KEY, g INT, v INT, w VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k INT PRIMARY KEY, g INT, v INT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10, 'p'), (2, 1, 20, 'q'), (3, 2, NULL, 'p'), (4, 2, 40, NULL),
             (5, 3, 10, 'r'), (6, NULL, 60, 'p'), (7, 3, NULL, 'q'), (8, 1, 20, 'p')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b1 VALUES
             (1, 1, 100), (2, 2, 200), (3, 2, NULL), (4, NULL, 400), (5, 3, 100), (6, 9, 600)",
        )
        .unwrap();

        // F-11: Derived table inside a correlated subquery can reference enclosing outer scopes.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, (SELECT count(*) FROM (SELECT g FROM b1 WHERE b1.g = a1.g UNION ALL SELECT g FROM b1 WHERE b1.g = a1.g) y) FROM a1 ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(2)],
                vec![Value::Int32(2), Value::Int64(2)],
                vec![Value::Int32(3), Value::Int64(4)],
                vec![Value::Int32(4), Value::Int64(4)],
                vec![Value::Int32(5), Value::Int64(2)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(2)],
                vec![Value::Int32(8), Value::Int64(2)],
            ]
        );

        // F-11 + post-agg remap: Correlated derived table inside HAVING.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.g, COUNT(*)
             FROM a1
             GROUP BY a1.g
             HAVING (SELECT count(*) FROM (SELECT g FROM b1 WHERE b1.g = a1.g) y) > 1
             ORDER BY a1.g",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int32(2), Value::Int64(2)]]);

        // Non-LATERAL sibling reference in the same FROM clause must still be rejected.
        let err = s.execute("SELECT * FROM a1, (SELECT a1.k) s").unwrap_err();
        assert!(matches!(err, Error::SqlPlan(_)), "got {err:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn correlated_group_by_expression_and_cte_and_unaliased_derived_regressions() {
    let dir = temp_dir("binder_f15_f16_f17");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a INT, b INT)").unwrap();
        s.execute("CREATE TABLE u (a INT, c VARCHAR)").unwrap();
        s.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (1, 40), (NULL, 50)")
            .unwrap();
        s.execute("INSERT INTO u VALUES (1, 'p'), (2, 'q'), (NULL, 'r')")
            .unwrap();

        // F-15: Correlated outer expression matching enclosing GROUP BY expression key.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a + 1, COUNT(*) FROM t GROUP BY a + 1 HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a + 1)",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int64(2), Value::Int64(2)]]);

        // F-15: Correlated outer expression in grouped SELECT scalar subquery.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a + 1, (SELECT COUNT(*) FROM u WHERE u.a = t.a + 1)
             FROM t
             GROUP BY a + 1
             ORDER BY a + 1 ASC NULLS LAST",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int64(2), Value::Int64(1)],
                vec![Value::Int64(3), Value::Int64(0)],
                vec![Value::Int64(4), Value::Int64(0)],
                vec![Value::Null, Value::Int64(0)],
            ]
        );

        // F-15 negative: Bare ungrouped column `t.a` inside subquery must still fail.
        let err = s
            .execute(
                "SELECT a + 1, COUNT(*) FROM t GROUP BY a + 1 HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
            )
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("must appear in GROUP BY")),
            "expected GROUP BY error, got {err:?}"
        );

        // F-16: Duplicate CTE names in the same WITH clause must return an error.
        let err = s
            .execute("WITH c AS (SELECT 1 AS x), c AS (SELECT 2 AS x) SELECT * FROM c")
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("specified more than once")),
            "expected duplicate CTE error, got {err:?}"
        );

        // F-16: Nested CTE shadowing must still work, and outer CTE stays intact.
        let r = assert_opt_equiv(
            &mut s,
            "WITH c AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT 2 AS x) SELECT * FROM c) s",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(2)]]);

        let r = assert_opt_equiv(
            &mut s,
            "WITH c AS (SELECT 1 AS x) SELECT c.x, s.x FROM c, (WITH c AS (SELECT 2 AS x) SELECT x FROM c) s",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(1), Value::Int64(2)]]);

        // F-17: Un-aliased derived tables succeed without collisions and do not expose `__subquery`.
        let r = assert_opt_equiv(&mut s, "SELECT p FROM (SELECT 1 AS p)", false);
        assert_eq!(r, vec![vec![Value::Int64(1)]]);

        let r = assert_opt_equiv(
            &mut s,
            "SELECT p, q FROM (SELECT 1 AS p), (SELECT 2 AS q)",
            false,
        );
        assert_eq!(r, vec![vec![Value::Int64(1), Value::Int64(2)]]);

        let err = s
            .execute("SELECT __subquery.p FROM (SELECT 1 AS p)")
            .unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(ref m) if m.contains("unknown table qualifier '__subquery'")),
            "expected unknown table qualifier '__subquery', got {err:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn subquery_projecting_outer_column_ssa_regression() {
    let dir = temp_dir("subquery_outer_col_f04");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE u (a INT PRIMARY KEY, b INT, c VARCHAR)")
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, NULL, 'z')")
            .unwrap();
        s.execute("INSERT INTO u VALUES (1, 10, 'u1'), (2, 30, 'u2')")
            .unwrap();

        // F-04: Scalar subquery projecting an outer column must mint a fresh ColId.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a, (SELECT t.c FROM u LIMIT 1) FROM t ORDER BY a",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::VarChar("x".into())],
                vec![Value::Int32(2), Value::VarChar("y".into())],
                vec![Value::Int32(3), Value::VarChar("z".into())],
            ]
        );

        // F-04: Same-name inner column in scalar subquery.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a FROM t WHERE b = (SELECT b FROM u LIMIT 1) ORDER BY a",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int32(1)]]);

        // F-04: EXISTS subquery projecting an outer column.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a FROM t WHERE EXISTS (SELECT t.c FROM u LIMIT 1) ORDER BY a",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1)],
                vec![Value::Int32(2)],
                vec![Value::Int32(3)],
            ]
        );

        // F-04: IN subquery projecting an outer column.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a FROM t WHERE b IN (SELECT t.b FROM u LIMIT 1) ORDER BY a",
            true,
        );
        assert_eq!(r, vec![vec![Value::Int32(1)], vec![Value::Int32(2)]]);

        // F-04: Depth-2 nested scalar subquery projecting grandparent outer column.
        s.execute("CREATE TABLE a1 (k INT PRIMARY KEY, g INT, v INT, w VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k INT PRIMARY KEY, g INT, v INT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10, 'p'), (2, 1, 20, 'q'), (3, 2, NULL, 'p'), (4, 2, 40, NULL),
             (5, 3, 10, 'r'), (6, NULL, 60, 'p'), (7, 3, NULL, 'q'), (8, 1, 20, 'p')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b1 VALUES
             (1, 1, 100), (2, 2, 200), (3, 2, NULL), (4, NULL, 400), (5, 3, 100), (6, 9, 600)",
        )
        .unwrap();

        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k, (SELECT (SELECT oa.k FROM a1 a2 WHERE a2.k = b1.k) FROM b1 WHERE b1.k = oa.k) FROM a1 oa ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(2)],
                vec![Value::Int32(3), Value::Int32(3)],
                vec![Value::Int32(4), Value::Int32(4)],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(6), Value::Int32(6)],
                vec![Value::Int32(7), Value::Null],
                vec![Value::Int32(8), Value::Null],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn join_on_subqueries_and_values_subquery_rejection_regression() {
    let dir = temp_dir("join_on_subq_f10");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a1 (k INT PRIMARY KEY, g INT, v INT, w VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k INT PRIMARY KEY, g INT, v INT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10, 'p'), (2, 1, 20, 'q'), (3, 2, NULL, 'p'), (4, 2, 40, NULL),
             (5, 3, 10, 'r'), (6, NULL, 60, 'p'), (7, 3, NULL, 'q'), (8, 1, 20, 'p')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b1 VALUES
             (1, 1, 100), (2, 2, 200), (3, 2, NULL), (4, NULL, 400), (5, 3, 100), (6, 9, 600)",
        )
        .unwrap();

        // F-10: INNER JOIN ... ON with EXISTS.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g) ORDER BY a1.k",
            true,
        );
        assert_eq!(
            r,
            vec![1, 2, 3, 3, 4, 4, 5, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        // F-10: INNER JOIN ... ON with NOT EXISTS.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 JOIN b1
               ON a1.g = b1.g AND NOT EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g AND b2.v IS NULL)
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(7), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-10: INNER JOIN ... ON with IN subquery.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 JOIN b1
               ON a1.g = b1.g AND b1.v IN (SELECT v FROM b1 b2 WHERE b2.g = a1.g)
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(3), Value::Int32(2)],
                vec![Value::Int32(4), Value::Int32(2)],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(7), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-10: INNER JOIN ... ON with scalar subquery.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 JOIN b1
               ON a1.g = b1.g AND (SELECT count(*) FROM b1 b2 WHERE b2.g = a1.g) = 2
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(3), Value::Int32(2)],
                vec![Value::Int32(3), Value::Int32(3)],
                vec![Value::Int32(4), Value::Int32(2)],
                vec![Value::Int32(4), Value::Int32(3)],
            ]
        );

        // F-10: 3-way JOIN with subquery in the first ON clause (verifies positional column alignment).
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k, a2.k
             FROM a1
             JOIN b1 ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g AND b2.v = 100)
             JOIN a1 a2 ON a2.k = b1.k
             ORDER BY a1.k, b1.k, a2.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(5), Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(7), Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1), Value::Int32(1)],
            ]
        );

        // F-10: LEFT JOIN ... ON with correlated EXISTS referencing left table only.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 LEFT JOIN b1
               ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g AND b2.v = 100)
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(3), Value::Null],
                vec![Value::Int32(4), Value::Null],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-10: LEFT JOIN ... ON with correlated EXISTS referencing right table only.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 LEFT JOIN b1
               ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.k = b1.k AND b2.v IS NOT NULL)
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(3), Value::Int32(2)],
                vec![Value::Int32(4), Value::Int32(2)],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-10: LEFT JOIN ... ON with correlated EXISTS referencing BOTH left and right tables.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 LEFT JOIN b1
               ON a1.g = b1.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v > a1.v)
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Null],
                vec![Value::Int32(3), Value::Null],
                vec![Value::Int32(4), Value::Null],
                vec![Value::Int32(5), Value::Null],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Null],
                vec![Value::Int32(8), Value::Null],
            ]
        );

        // F-10: LEFT JOIN ... ON with OR + correlated EXISTS (exercises Mark + Project trim).
        let r = assert_opt_equiv(
            &mut s,
            "SELECT a1.k, b1.k
             FROM a1 LEFT JOIN b1
               ON a1.g = b1.g AND (b1.v = 100 OR EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.k = a1.k AND a2.v = 40))
             ORDER BY a1.k, b1.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(3), Value::Null],
                vec![Value::Int32(4), Value::Int32(2)],
                vec![Value::Int32(4), Value::Int32(3)],
                vec![Value::Int32(5), Value::Int32(5)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int32(5)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-10: LEFT JOIN ... ON subquery nested inside a correlated subquery (depth shift).
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*)
                     FROM a1 a2 LEFT JOIN b1
                       ON a2.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = oa.g AND b2.k = b1.k)
                     WHERE a2.k = oa.k AND b1.k IS NOT NULL)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(1)],
                vec![Value::Int32(2), Value::Int64(1)],
                vec![Value::Int32(3), Value::Int64(2)],
                vec![Value::Int32(4), Value::Int64(2)],
                vec![Value::Int32(5), Value::Int64(1)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(1)],
                vec![Value::Int32(8), Value::Int64(1)],
            ]
        );

        // F-10: Subqueries in VALUES are rejected cleanly in the binder.
        for bad_sql in [
            "VALUES ((SELECT 1))",
            "VALUES (EXISTS (SELECT 1))",
            "VALUES (1 IN (SELECT 1))",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(ref m) if m.contains("VALUES")),
                "expected VALUES binder error for `{bad_sql}`, got {err:?}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn correlated_cte_multi_reference_and_depth2_depth3_regression() {
    let dir = temp_dir("corr_cte_n01_f03");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a1 (k INT PRIMARY KEY, g INT, v INT, w VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE b1 (k INT PRIMARY KEY, g INT, v INT)")
            .unwrap();
        s.execute(
            "INSERT INTO a1 VALUES
             (1, 1, 10, 'p'), (2, 1, 20, 'q'), (3, 2, NULL, 'p'), (4, 2, 40, NULL),
             (5, 3, 10, 'r'), (6, NULL, 60, 'p'), (7, 3, NULL, 'q'), (8, 1, 20, 'p')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b1 VALUES
             (1, 1, 100), (2, 2, 200), (3, 2, NULL), (4, NULL, 400), (5, 3, 100), (6, 9, 600)",
        )
        .unwrap();

        // N-01: Correlated CTE referenced multiple times inside EXISTS.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k
             FROM a1 oa
             WHERE EXISTS (
                 WITH c AS (SELECT g, count(*) cnt FROM b1 WHERE b1.g = oa.g GROUP BY g)
                 SELECT 1 FROM c c1 JOIN c c2 ON c1.g = c2.g AND c1.cnt = c2.cnt
             )
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![1, 2, 3, 4, 5, 7, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );

        // N-02a end-to-end: UNION ALL over (uncorrelated_left JOIN correlated_right).
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*)
                     FROM (
                         SELECT b1.k FROM b1 JOIN a1 a2 ON b1.g = a2.g WHERE a2.k = oa.k
                         UNION ALL
                         SELECT b1.k FROM b1 WHERE b1.g = oa.g
                     ) z)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(2)],
                vec![Value::Int32(2), Value::Int64(2)],
                vec![Value::Int32(3), Value::Int64(4)],
                vec![Value::Int32(4), Value::Int64(4)],
                vec![Value::Int32(5), Value::Int64(2)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(2)],
                vec![Value::Int32(8), Value::Int64(2)],
            ]
        );

        // F-03: Depth-2 nested MAX((SELECT COUNT(*) ...)) exercising shared correlated domain + outer.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT MAX((SELECT COUNT(*) FROM a1 a2 WHERE a2.g = b1.g AND a2.v > oa.v))
                     FROM b1 WHERE b1.g = oa.g)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(2)],
                vec![Value::Int32(2), Value::Int64(0)],
                vec![Value::Int32(3), Value::Int64(0)],
                vec![Value::Int32(4), Value::Int64(0)],
                vec![Value::Int32(5), Value::Int64(0)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int64(0)],
                vec![Value::Int32(8), Value::Int64(0)],
            ]
        );

        // F-03: Depth-2 NOT EXISTS.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*) FROM b1 WHERE NOT EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.k = oa.k))
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(5)],
                vec![Value::Int32(2), Value::Int64(5)],
                vec![Value::Int32(3), Value::Int64(4)],
                vec![Value::Int32(4), Value::Int64(4)],
                vec![Value::Int32(5), Value::Int64(5)],
                vec![Value::Int32(6), Value::Int64(6)],
                vec![Value::Int32(7), Value::Int64(5)],
                vec![Value::Int32(8), Value::Int64(5)],
            ]
        );

        // F-03: Depth-2 NOT IN with NULL semantics.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*) FROM b1 WHERE b1.g NOT IN (SELECT a2.g FROM a1 a2 WHERE a2.k = oa.k))
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(4)],
                vec![Value::Int32(2), Value::Int64(4)],
                vec![Value::Int32(3), Value::Int64(3)],
                vec![Value::Int32(4), Value::Int64(3)],
                vec![Value::Int32(5), Value::Int64(4)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(4)],
                vec![Value::Int32(8), Value::Int64(4)],
            ]
        );

        // F-03: Depth-2 CASE WHEN ... IN (subquery) ...
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*)
                     FROM b1
                     WHERE CASE WHEN b1.v IS NOT NULL THEN b1.g IN (SELECT a2.g FROM a1 a2 WHERE a2.k = oa.k) ELSE FALSE END)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(1)],
                vec![Value::Int32(2), Value::Int64(1)],
                vec![Value::Int32(3), Value::Int64(1)],
                vec![Value::Int32(4), Value::Int64(1)],
                vec![Value::Int32(5), Value::Int64(1)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(1)],
                vec![Value::Int32(8), Value::Int64(1)],
            ]
        );

        // F-03: Depth-2 TopK (ORDER BY ... LIMIT 1) with IS NOT NULL.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT (SELECT b1.v FROM b1 WHERE b1.g = a2.g AND b1.v IS NOT NULL ORDER BY b1.k LIMIT 1)
                     FROM a1 a2 WHERE a2.k = oa.k)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(100)],
                vec![Value::Int32(2), Value::Int32(100)],
                vec![Value::Int32(3), Value::Int32(200)],
                vec![Value::Int32(4), Value::Int32(200)],
                vec![Value::Int32(5), Value::Int32(100)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int32(100)],
                vec![Value::Int32(8), Value::Int32(100)],
            ]
        );

        // F-03: Depth-2 UNION ALL.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT count(*)
                     FROM (
                         SELECT b1.g FROM b1 WHERE b1.g = oa.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.k <> oa.k)
                         UNION ALL
                         SELECT b1.g FROM b1 WHERE b1.g = oa.g
                     ) y)
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int64(2)],
                vec![Value::Int32(2), Value::Int64(2)],
                vec![Value::Int32(3), Value::Int64(4)],
                vec![Value::Int32(4), Value::Int64(4)],
                vec![Value::Int32(5), Value::Int64(2)],
                vec![Value::Int32(6), Value::Int64(0)],
                vec![Value::Int32(7), Value::Int64(2)],
                vec![Value::Int32(8), Value::Int64(2)],
            ]
        );

        // F-03: Depth-2 DISTINCT.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k,
                    (SELECT DISTINCT g
                     FROM b1
                     WHERE b1.g = oa.g AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v IS NOT NULL))
             FROM a1 oa
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![
                vec![Value::Int32(1), Value::Int32(1)],
                vec![Value::Int32(2), Value::Int32(1)],
                vec![Value::Int32(3), Value::Int32(2)],
                vec![Value::Int32(4), Value::Int32(2)],
                vec![Value::Int32(5), Value::Int32(3)],
                vec![Value::Int32(6), Value::Null],
                vec![Value::Int32(7), Value::Int32(3)],
                vec![Value::Int32(8), Value::Int32(1)],
            ]
        );

        // F-03: Depth-3 correlated EXISTS referencing all three enclosing scopes.
        let r = assert_opt_equiv(
            &mut s,
            "SELECT oa.k
             FROM a1 oa
             WHERE EXISTS (
                 SELECT 1 FROM b1
                 WHERE b1.g = oa.g AND EXISTS (
                     SELECT 1 FROM a1 a2
                     WHERE a2.g = b1.g AND a2.k <> oa.k AND EXISTS (
                         SELECT 1 FROM b1 b2
                         WHERE b2.g = a2.g AND b2.k = b1.k AND oa.v IS NOT NULL
                     )
                 )
             )
             ORDER BY oa.k",
            true,
        );
        assert_eq!(
            r,
            vec![1, 2, 4, 5, 8]
                .into_iter()
                .map(|k| vec![Value::Int32(k)])
                .collect::<Vec<_>>()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stack_safe_long_and_or_chains_and_expr_budget_regression() {
    let dir = temp_dir("stack_safe_f08");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (k INT PRIMARY KEY, v INT)")
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 10), (2, 20), (399, 3990), (400, 4000), (500, 5000)")
            .unwrap();

        // F-08 Goal 2: 400-term flat AND chain succeeds end-to-end and returns exact expected rows.
        let and_400 = format!(
            "SELECT k FROM t WHERE {} ORDER BY k",
            (0..400)
                .map(|i| format!("k <> {i}"))
                .collect::<Vec<_>>()
                .join(" AND ")
        );
        let rows_and = assert_opt_equiv(&mut s, &and_400, true);
        assert_eq!(
            rows_and,
            vec![vec![Value::Int32(400)], vec![Value::Int32(500)]]
        );

        // F-08 Goal 2: 400-term flat OR chain succeeds end-to-end and returns exact expected rows.
        let or_400 = format!(
            "SELECT k FROM t WHERE {} ORDER BY k",
            (0..400)
                .map(|i| format!("k = {i}"))
                .collect::<Vec<_>>()
                .join(" OR ")
        );
        let rows_or = assert_opt_equiv(&mut s, &or_400, true);
        assert_eq!(
            rows_or,
            vec![
                vec![Value::Int32(1)],
                vec![Value::Int32(2)],
                vec![Value::Int32(399)],
            ]
        );

        // Preserve exact left-to-right 3-valued short-circuiting on balanced AND/OR chains.
        let r = query_rows(
            s.execute("SELECT (NULL AND FALSE AND (1 / 0 = 1)), (NULL OR TRUE OR (1 / 0 = 1))")
                .unwrap(),
        );
        assert_eq!(r, vec![vec![Value::Bool(false), Value::Bool(true)]]);

        // F-08 Goal 3: 5,000-term OR chain returns Err(Error::SqlPlan) without aborting.
        let or_5000 = format!(
            "SELECT k FROM t WHERE {}",
            (0..5000)
                .map(|i| format!("k = {i}"))
                .collect::<Vec<_>>()
                .join(" OR ")
        );
        let err = s.execute(&or_5000).unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)),
            "expected SqlPlan error for 5,000-term OR chain, got {err:?}"
        );

        // F-08 Goal 3: 5,000-term AND chain returns Err(Error::SqlPlan) without aborting.
        let and_5000 = format!(
            "SELECT k FROM t WHERE {}",
            (0..5000)
                .map(|i| format!("k <> {i}"))
                .collect::<Vec<_>>()
                .join(" AND ")
        );
        let err = s.execute(&and_5000).unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)),
            "expected SqlPlan error for 5,000-term AND chain, got {err:?}"
        );

        // F-08 Goal 3: 2,000-term arithmetic chain returns Err(Error::SqlPlan) without aborting.
        let plus_2000 = format!(
            "SELECT {}",
            (0..2000).map(|_| "1").collect::<Vec<_>>().join(" + ")
        );
        let err = s.execute(&plus_2000).unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)),
            "expected SqlPlan error for 2,000-term arithmetic chain, got {err:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn order_by_ordinal_validation_regression() {
    let dir = temp_dir("order_by_ordinal_f12");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a INT, b INT)").unwrap();
        s.execute("CREATE TABLE u (a INT)").unwrap();
        s.execute("INSERT INTO t VALUES (2, 10), (1, 30), (3, 20)")
            .unwrap();
        s.execute("INSERT INTO u VALUES (4), (1)").unwrap();

        for bad_sql in [
            "SELECT a, b FROM t ORDER BY 7",
            "SELECT a, b FROM t ORDER BY 0",
            "SELECT a, b FROM t ORDER BY -1",
            "SELECT a, b FROM t ORDER BY 1.5",
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 2",
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 0",
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY -1",
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1.5",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(_)),
                "expected SqlPlan error for `{bad_sql}`, got {err:?}"
            );
        }

        // Valid ordinals continue to work in both SELECT and set-operation ORDER BY.
        let r1 = query_rows(s.execute("SELECT a, b FROM t ORDER BY 1").unwrap());
        assert_eq!(
            r1,
            vec![
                vec![Value::Int32(1), Value::Int32(30)],
                vec![Value::Int32(2), Value::Int32(10)],
                vec![Value::Int32(3), Value::Int32(20)],
            ]
        );
        let r2 = query_rows(s.execute("SELECT a, b FROM t ORDER BY 2 DESC").unwrap());
        assert_eq!(
            r2,
            vec![
                vec![Value::Int32(1), Value::Int32(30)],
                vec![Value::Int32(3), Value::Int32(20)],
                vec![Value::Int32(2), Value::Int32(10)],
            ]
        );
        let r3 = query_rows(
            s.execute("SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 DESC")
                .unwrap(),
        );
        assert_eq!(
            r3,
            vec![
                vec![Value::Int32(4)],
                vec![Value::Int32(3)],
                vec![Value::Int32(2)],
                vec![Value::Int32(1)],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn explain_modifiers_and_nesting_rejected_regression() {
    let dir = temp_dir("explain_f18");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        for bad_sql in [
            "EXPLAIN LOGICAL EXPLAIN SELECT 1",
            "EXPLAIN EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE EXPLAIN SELECT 1",
            "EXPLAIN VERBOSE SELECT 1",
            "EXPLAIN (ANALYZE, VERBOSE) SELECT 1",
            "EXPLAIN (FORMAT JSON) SELECT 1",
            "EXPLAIN ANALYZE CREATE TABLE t (x BIGINT)",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(_)),
                "expected SqlPlan error for `{bad_sql}`, got {err:?}"
            );
        }

        assert!(s.execute("EXPLAIN SELECT 1").is_ok());
        assert!(s.execute("EXPLAIN LOGICAL SELECT 1").is_ok());
        // ENG-10: `EXPLAIN ANALYZE` and `EXPLAIN (ANALYZE)` run the query.
        assert!(s.execute("EXPLAIN ANALYZE SELECT 1").is_ok());
        assert!(s.execute("EXPLAIN (ANALYZE) SELECT 1").is_ok());
        assert!(s.execute("EXPLAIN (ANALYZE FALSE) SELECT 1").is_ok());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn from_table_factor_modifiers_rejected_regression() {
    let dir = temp_dir("table_factor_f20");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE t (a INT PRIMARY KEY)").unwrap();
        s.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();

        for bad_sql in [
            "SELECT * FROM t TABLESAMPLE BERNOULLI (50)",
            "SELECT * FROM t WITH ORDINALITY",
            "SELECT * FROM ONLY t",
            "SELECT * FROM t(1)",
            "SELECT * FROM (SELECT a FROM t) s TABLESAMPLE (1)",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(_)),
                "expected SqlPlan error for `{bad_sql}`, got {err:?}"
            );
        }

        // Destructive DML with TABLESAMPLE or ONLY must fail without modifying rows.
        let err = s.execute("DELETE FROM t TABLESAMPLE (1)").unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)),
            "expected SqlPlan error for DELETE TABLESAMPLE, got {err:?}"
        );
        let err = s.execute("UPDATE ONLY t SET a = 99").unwrap_err();
        assert!(
            matches!(err, Error::SqlPlan(_)),
            "expected SqlPlan error for UPDATE ONLY, got {err:?}"
        );

        let remaining = query_rows(s.execute("SELECT a FROM t ORDER BY a").unwrap());
        assert_eq!(
            remaining,
            vec![
                vec![Value::Int32(1)],
                vec![Value::Int32(2)],
                vec![Value::Int32(3)],
            ]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn non_ascii_hex_literal_returns_parse_error_regression() {
    let dir = temp_dir("hex_literal_b08");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        for bad_sql in ["SELECT X'日本'", "SELECT X'€€'", "SELECT X'日'"] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlParse(_)),
                "expected SqlParse error for `{bad_sql}`, got {err:?}"
            );
        }

        let ok = query_rows(s.execute("SELECT X'4142'").unwrap());
        assert_eq!(ok, vec![vec![Value::VarBytes(vec![0x41, 0x42])]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn external_oracle_verified_sql_results() {
    // Independent oracle test suite: every expected output below was independently derived
    // and cross-checked against SQLite 3.53.3, and every query is ALSO checked for
    // unoptimized-vs-optimized equivalence via `assert_opt_equiv`.
    let dir = temp_dir("external_oracle_r5_3");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute(
            "CREATE TABLE emp (id BIGINT PRIMARY KEY, dept_id BIGINT, name VARCHAR, salary BIGINT)",
        )
        .unwrap();
        s.execute("CREATE TABLE dept (id BIGINT PRIMARY KEY, dname VARCHAR, budget BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE bonus (bid BIGINT PRIMARY KEY, emp_id BIGINT, amt BIGINT)")
            .unwrap();
        s.execute("CREATE TABLE bag_a (k BIGINT, v VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE bag_b (k BIGINT, v VARCHAR)")
            .unwrap();

        s.execute(
            "INSERT INTO emp VALUES
             (1, 10, 'alice', 100),
             (2, 10, 'bob', 120),
             (3, 10, 'carol', 120),
             (4, 20, 'dave', 90),
             (5, 20, 'eve', NULL),
             (6, 30, 'frank', 150),
             (7, NULL, 'grace', 80)",
        )
        .unwrap();
        s.execute("INSERT INTO dept VALUES (10, 'eng', 500), (20, 'sales', 300), (40, 'hr', 200)")
            .unwrap();
        s.execute("INSERT INTO bonus VALUES (1, 1, 15), (2, 1, 25), (3, 2, 10), (4, 4, 30), (5, NULL, 50)")
            .unwrap();
        s.execute(
            "INSERT INTO bag_a VALUES
             (1, 'x'), (1, 'x'), (2, 'y'), (2, NULL), (NULL, 'z'), (NULL, NULL)",
        )
        .unwrap();
        s.execute("INSERT INTO bag_b VALUES (1, 'x'), (2, NULL), (3, 'w'), (NULL, NULL)")
            .unwrap();

        let i = Value::Int64;
        let v = |text: &str| Value::VarChar(text.into());
        let b = Value::Bool;

        let oracle_cases: Vec<(&str, &str, Vec<Vec<Value>>)> = vec![
            // 1. CTEs: single-use, multi-use self-join, sequential deps, column aliases, shadowing
            (
                "cte_single",
                "WITH hi AS (SELECT id, name, salary FROM emp WHERE salary >= 120)
                 SELECT id, name FROM hi ORDER BY id",
                vec![
                    vec![i(2), v("bob")],
                    vec![i(3), v("carol")],
                    vec![i(6), v("frank")],
                ],
            ),
            (
                "cte_multi_self_join",
                "WITH active AS (SELECT id, dept_id, salary FROM emp WHERE salary IS NOT NULL)
                 SELECT a.id, b.id
                 FROM active a JOIN active b ON a.dept_id = b.dept_id
                 WHERE a.salary < b.salary
                 ORDER BY a.id, b.id",
                vec![vec![i(1), i(2)], vec![i(1), i(3)]],
            ),
            (
                "cte_sequential_col_aliases",
                "WITH
                     filtered(eid, did, sal) AS (SELECT id, dept_id, salary FROM emp WHERE dept_id IS NOT NULL),
                     dept_tot(did, tot) AS (SELECT did, SUM(sal) FROM filtered GROUP BY did)
                 SELECT did, tot FROM dept_tot ORDER BY did",
                vec![vec![i(10), i(340)], vec![i(20), i(90)], vec![i(30), i(150)]],
            ),
            (
                "cte_shadow_base_table",
                "WITH dept(did, label) AS (SELECT id, name FROM emp WHERE id <= 2)
                 SELECT did, label FROM dept ORDER BY did",
                vec![vec![i(1), v("alice")], vec![i(2), v("bob")]],
            ),
            (
                "cte_nested_shadow",
                "WITH c(x) AS (SELECT 10)
                 SELECT c.x, sub.x
                 FROM c, (WITH c(x) AS (SELECT 20) SELECT x FROM c) sub",
                vec![vec![i(10), i(20)]],
            ),
            // 2. Derived tables: aliased, un-aliased, column aliases
            (
                "derived_aliased",
                "SELECT d.did, d.cnt
                 FROM (SELECT dept_id AS did, COUNT(*) AS cnt FROM emp WHERE dept_id IS NOT NULL GROUP BY dept_id) AS d
                 ORDER BY d.did",
                vec![vec![i(10), i(3)], vec![i(20), i(2)], vec![i(30), i(1)]],
            ),
            (
                "derived_col_aliases",
                "SELECT d.did, d.cnt
                 FROM (SELECT dept_id, COUNT(*) FROM emp WHERE dept_id IS NOT NULL GROUP BY dept_id) AS d(did, cnt)
                 ORDER BY d.did",
                vec![vec![i(10), i(3)], vec![i(20), i(2)], vec![i(30), i(1)]],
            ),
            (
                "derived_unaliased",
                "SELECT x, y FROM (SELECT id AS x, salary AS y FROM emp WHERE id <= 3) ORDER BY x",
                vec![vec![i(1), i(100)], vec![i(2), i(120)], vec![i(3), i(120)]],
            ),
            // 3. All 4 set operations with NULLs & duplicates
            (
                "set_union_all",
                "SELECT k, v FROM bag_a UNION ALL SELECT k, v FROM bag_b
                 ORDER BY k ASC NULLS LAST, v ASC NULLS LAST",
                vec![
                    vec![i(1), v("x")],
                    vec![i(1), v("x")],
                    vec![i(1), v("x")],
                    vec![i(2), v("y")],
                    vec![i(2), Value::Null],
                    vec![i(2), Value::Null],
                    vec![i(3), v("w")],
                    vec![Value::Null, v("z")],
                    vec![Value::Null, Value::Null],
                    vec![Value::Null, Value::Null],
                ],
            ),
            (
                "set_union",
                "SELECT k, v FROM bag_a UNION SELECT k, v FROM bag_b
                 ORDER BY k ASC NULLS LAST, v ASC NULLS LAST",
                vec![
                    vec![i(1), v("x")],
                    vec![i(2), v("y")],
                    vec![i(2), Value::Null],
                    vec![i(3), v("w")],
                    vec![Value::Null, v("z")],
                    vec![Value::Null, Value::Null],
                ],
            ),
            (
                "set_intersect",
                "SELECT k, v FROM bag_a INTERSECT SELECT k, v FROM bag_b
                 ORDER BY k ASC NULLS LAST, v ASC NULLS LAST",
                vec![
                    vec![i(1), v("x")],
                    vec![i(2), Value::Null],
                    vec![Value::Null, Value::Null],
                ],
            ),
            (
                "set_except",
                "SELECT k, v FROM bag_a EXCEPT SELECT k, v FROM bag_b
                 ORDER BY k ASC NULLS LAST, v ASC NULLS LAST",
                vec![vec![i(2), v("y")], vec![Value::Null, v("z")]],
            ),
            // 4. Uncorrelated & correlated EXISTS/NOT EXISTS, IN/NOT IN (with & without NULLs),
            //    scalar subqueries (COUNT(*)=0, SUM=NULL, HAVING), 3-valued IN in SELECT/CASE/NOT
            (
                "subq_uncorr_exists",
                "SELECT id FROM dept WHERE EXISTS (SELECT 1 FROM bonus WHERE amt > 40) ORDER BY id",
                vec![vec![i(10)], vec![i(20)], vec![i(40)]],
            ),
            (
                "subq_uncorr_not_exists",
                "SELECT id FROM dept WHERE NOT EXISTS (SELECT 1 FROM bonus WHERE amt > 100) ORDER BY id",
                vec![vec![i(10)], vec![i(20)], vec![i(40)]],
            ),
            (
                "subq_corr_exists",
                "SELECT e.id FROM emp e WHERE EXISTS (SELECT 1 FROM bonus b WHERE b.emp_id = e.id) ORDER BY e.id",
                vec![vec![i(1)], vec![i(2)], vec![i(4)]],
            ),
            (
                "subq_corr_not_exists",
                "SELECT e.id FROM emp e WHERE NOT EXISTS (SELECT 1 FROM bonus b WHERE b.emp_id = e.id) ORDER BY e.id",
                vec![vec![i(3)], vec![i(5)], vec![i(6)], vec![i(7)]],
            ),
            (
                "subq_in_with_null_rhs",
                "SELECT e.id FROM emp e WHERE e.id IN (SELECT emp_id FROM bonus) ORDER BY e.id",
                vec![vec![i(1)], vec![i(2)], vec![i(4)]],
            ),
            (
                "subq_not_in_with_null_rhs",
                "SELECT e.id FROM emp e WHERE e.id NOT IN (SELECT emp_id FROM bonus) ORDER BY e.id",
                vec![],
            ),
            (
                "subq_not_in_without_null_rhs",
                "SELECT e.id FROM emp e WHERE e.id NOT IN (SELECT emp_id FROM bonus WHERE emp_id IS NOT NULL) ORDER BY e.id",
                vec![vec![i(3)], vec![i(5)], vec![i(6)], vec![i(7)]],
            ),
            (
                "subq_scalar_count_sum_empty",
                "SELECT e.id,
                        (SELECT COUNT(*) FROM bonus b WHERE b.emp_id = e.id) AS bcnt,
                        (SELECT SUM(b.amt) FROM bonus b WHERE b.emp_id = e.id) AS bsum
                 FROM emp e
                 ORDER BY e.id",
                vec![
                    vec![i(1), i(2), i(40)],
                    vec![i(2), i(1), i(10)],
                    vec![i(3), i(0), Value::Null],
                    vec![i(4), i(1), i(30)],
                    vec![i(5), i(0), Value::Null],
                    vec![i(6), i(0), Value::Null],
                    vec![i(7), i(0), Value::Null],
                ],
            ),
            (
                "subq_scalar_having",
                "SELECT e.id,
                        (SELECT SUM(b.amt) FROM bonus b WHERE b.emp_id = e.id HAVING COUNT(*) >= 2) AS multi_bonus
                 FROM emp e
                 ORDER BY e.id",
                vec![
                    vec![i(1), i(40)],
                    vec![i(2), Value::Null],
                    vec![i(3), Value::Null],
                    vec![i(4), Value::Null],
                    vec![i(5), Value::Null],
                    vec![i(6), Value::Null],
                    vec![i(7), Value::Null],
                ],
            ),
            (
                "subq_3val_in_select_case_not",
                "SELECT e.id,
                        e.dept_id IN (SELECT id FROM dept) AS in_dept,
                        CASE WHEN e.id IN (SELECT emp_id FROM bonus) THEN 1 ELSE 0 END AS case_in,
                        NOT (e.id IN (SELECT emp_id FROM bonus)) AS not_in_expr
                 FROM emp e
                 ORDER BY e.id",
                vec![
                    vec![i(1), b(true), i(1), b(false)],
                    vec![i(2), b(true), i(1), b(false)],
                    vec![i(3), b(true), i(0), Value::Null],
                    vec![i(4), b(true), i(1), b(false)],
                    vec![i(5), b(true), i(0), Value::Null],
                    vec![i(6), b(false), i(0), Value::Null],
                    vec![i(7), Value::Null, i(0), Value::Null],
                ],
            ),
            // 5. Multi-way INNER + LEFT joins with multi-conjunct ON + WHERE
            (
                "multiway_inner_left_on_where",
                "SELECT e.id, d.dname, b.amt
                 FROM emp e
                 JOIN dept d ON e.dept_id = d.id AND d.budget >= 300
                 LEFT JOIN bonus b ON b.emp_id = e.id AND b.amt >= 15
                 WHERE e.id <= 5
                 ORDER BY e.id, b.amt ASC NULLS LAST",
                vec![
                    vec![i(1), v("eng"), i(15)],
                    vec![i(1), v("eng"), i(25)],
                    vec![i(2), v("eng"), Value::Null],
                    vec![i(3), v("eng"), Value::Null],
                    vec![i(4), v("sales"), i(30)],
                    vec![i(5), v("sales"), Value::Null],
                ],
            ),
            (
                "multiway_left_is_null",
                "SELECT e.id, d.dname
                 FROM emp e
                 LEFT JOIN dept d ON e.dept_id = d.id AND d.budget > 250
                 WHERE d.id IS NULL
                 ORDER BY e.id",
                vec![vec![i(6), Value::Null], vec![i(7), Value::Null]],
            ),
            (
                "multiway_left_null_rejecting",
                "SELECT e.id, d.dname
                 FROM emp e
                 LEFT JOIN dept d ON e.dept_id = d.id
                 WHERE d.budget > 350
                 ORDER BY e.id",
                vec![
                    vec![i(1), v("eng")],
                    vec![i(2), v("eng")],
                    vec![i(3), v("eng")],
                ],
            ),
            // 6. All window functions: ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD,
            //    FIRST_VALUE, LAST_VALUE, SUM/COUNT with RANGE peer default & ROWS frame
            (
                "window_ranking_and_frames",
                "SELECT id,
                        ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary ASC NULLS LAST, id ASC) AS rn,
                        RANK() OVER (PARTITION BY dept_id ORDER BY salary ASC NULLS LAST) AS rnk,
                        DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary ASC NULLS LAST) AS drnk,
                        SUM(salary) OVER (PARTITION BY dept_id ORDER BY salary ASC NULLS LAST) AS range_sum,
                        COUNT(salary) OVER (PARTITION BY dept_id ORDER BY salary ASC NULLS LAST, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rows_cnt
                 FROM emp
                 WHERE dept_id IS NOT NULL
                 ORDER BY id",
                vec![
                    vec![i(1), i(1), i(1), i(1), i(100), i(1)],
                    vec![i(2), i(2), i(2), i(2), i(340), i(2)],
                    vec![i(3), i(3), i(2), i(2), i(340), i(3)],
                    vec![i(4), i(1), i(1), i(1), i(90), i(1)],
                    vec![i(5), i(2), i(2), i(2), i(90), i(1)],
                    vec![i(6), i(1), i(1), i(1), i(150), i(1)],
                ],
            ),
            (
                "window_lag_lead_first_last",
                "SELECT id,
                        LAG(salary, 1, -1) OVER (PARTITION BY dept_id ORDER BY id) AS prev_sal,
                        LEAD(salary, 1, -1) OVER (PARTITION BY dept_id ORDER BY id) AS next_sal,
                        FIRST_VALUE(name) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_n,
                        LAST_VALUE(name) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_n
                 FROM emp
                 WHERE dept_id IN (10, 20)
                 ORDER BY id",
                vec![
                    vec![i(1), i(-1), i(120), v("alice"), v("carol")],
                    vec![i(2), i(100), i(120), v("alice"), v("carol")],
                    vec![i(3), i(120), i(-1), v("alice"), v("carol")],
                    vec![i(4), i(-1), Value::Null, v("dave"), v("eve")],
                    vec![i(5), i(90), i(-1), v("dave"), v("eve")],
                ],
            ),
        ];

        for (label, sql, expected) in oracle_cases {
            let actual = assert_opt_equiv(&mut s, sql, true);
            assert_eq!(
                actual, expected,
                "oracle mismatch for `{label}`:\nSQL: {sql}\nactual:   {actual:?}\nexpected: {expected:?}"
            );
        }

        // Scalar subquery returning > 1 row must fail consistently in both unoptimized and optimized modes.
        let multi_row_sql = "SELECT e.id, (SELECT b.amt FROM bonus b WHERE b.emp_id = e.id) FROM emp e WHERE e.id = 1";
        let unopt = s.prepare_unoptimized(multi_row_sql).unwrap();
        let err_unopt = s.execute_prepared(&unopt, &[]).unwrap_err();
        let err_opt = s.execute(multi_row_sql).unwrap_err();
        assert!(
            matches!(err_unopt, Error::SqlExec(ref m) if m.contains("more than one row")),
            "expected multi-row error (unopt), got {err_unopt:?}"
        );
        assert!(
            matches!(err_opt, Error::SqlExec(ref m) if m.contains("more than one row")),
            "expected multi-row error (opt), got {err_opt:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn p7_3_and_p7_4_recursive_sql_semantics_spill_workers_limits_and_isolation() {
    use fdb::CancelToken;

    let dir = temp_dir("p7_3_4_recursive");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE roots (v BIGINT)").unwrap();
        s.execute("CREATE TABLE edges (src BIGINT, dst BIGINT)")
            .unwrap();
        s.execute("INSERT INTO roots VALUES (1)").unwrap();
        s.execute("INSERT INTO edges VALUES (1, 2), (2, 3), (3, 2)")
            .unwrap();

        // 1. Acceptance reachability query with cycle `2 <-> 3` and EXPLAIN LOGICAL / physical EXPLAIN.
        let reach_sql = "WITH RECURSIVE reach(v) AS (
            SELECT v FROM roots
            UNION
            SELECT e.dst FROM reach r JOIN edges e ON e.src = r.v
        ) SELECT v FROM reach ORDER BY v";
        let log = explain_logical(&mut s, reach_sql);
        assert!(
            log.contains("RecursiveGroup"),
            "EXPLAIN LOGICAL missing RecursiveGroup:\n{log}"
        );
        assert!(
            log.contains("RecursiveSelfRef"),
            "EXPLAIN LOGICAL missing RecursiveSelfRef:\n{log}"
        );
        let phys_rows = query_rows(s.execute(&format!("EXPLAIN {reach_sql}")).unwrap());
        let phys: String = phys_rows
            .into_iter()
            .map(|r| match &r[0] {
                Value::VarChar(t) => t.clone(),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            phys.contains("RecursiveGroup"),
            "EXPLAIN missing RecursiveGroup:\n{phys}"
        );
        let got = assert_opt_equiv(&mut s, reach_sql, true);
        assert_eq!(
            got,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)]
            ]
        );

        // 2. Empty anchor, one round, self-loop, diamond (UNION vs UNION ALL), NULL/float dedup.
        let empty_anchor = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(v) AS (
                SELECT v FROM roots WHERE v < 0
                UNION
                SELECT e.dst FROM r JOIN edges e ON e.src = r.v
            ) SELECT v FROM r",
            false,
        );
        assert!(empty_anchor.is_empty());

        let one_round = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(v) AS (
                SELECT 99
                UNION
                SELECT e.dst FROM r JOIN edges e ON e.src = r.v
            ) SELECT v FROM r",
            false,
        );
        assert_eq!(one_round, vec![vec![Value::Int64(99)]]);

        // Empty step after simplification folds cleanly to correctly typed (possibly distinct) anchor.
        let folded_empty_step = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(v) AS (
                SELECT v FROM (VALUES (1), (1), (2)) AS t(v)
                UNION
                SELECT v + 1 FROM r WHERE 1 = 0
            ) SELECT v FROM r ORDER BY v",
            true,
        );
        assert_eq!(
            folded_empty_step,
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );

        // Acyclic diamond with UNION ALL multiplicities vs UNION set.
        s.execute("CREATE TABLE diamond (src BIGINT, dst BIGINT)")
            .unwrap();
        s.execute("INSERT INTO diamond VALUES (1, 2), (1, 3), (2, 4), (3, 4)")
            .unwrap();
        let bag_diamond = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE p(v) AS (
                SELECT 1
                UNION ALL
                SELECT d.dst FROM p JOIN diamond d ON d.src = p.v
            ) SELECT v FROM p ORDER BY v",
            true,
        );
        assert_eq!(
            bag_diamond,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(4)],
            ]
        );

        // Self-loop + duplicate/NULL rows under UNION.
        s.execute("CREATE TABLE loops (src BIGINT, dst BIGINT)")
            .unwrap();
        s.execute("INSERT INTO loops VALUES (1, 1), (1, 2), (2, NULL), (2, NULL)")
            .unwrap();
        let null_loop = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(v) AS (
                SELECT 1
                UNION
                SELECT l.dst FROM r JOIN loops l ON l.src = r.v
            ) SELECT v FROM r ORDER BY v ASC NULLS LAST",
            true,
        );
        assert_eq!(
            null_loop,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Null]
            ]
        );

        // 3. Repeated use of one recursive CTE, nested shadowing, projection onto strict subset of key,
        //    and ordinary non-recursive UNION CTE with widening/LIMIT inside WITH RECURSIVE.
        let repeated = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE reach(v) AS (
                SELECT v FROM roots
                UNION
                SELECT e.dst FROM reach r JOIN edges e ON e.src = r.v
            ) SELECT a.v, b.v FROM reach a JOIN reach b ON a.v = b.v ORDER BY a.v",
            true,
        );
        assert_eq!(
            repeated,
            vec![
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(2), Value::Int64(2)],
                vec![Value::Int64(3), Value::Int64(3)],
            ]
        );

        // Projection onto strict subset of recursive key preserves unprojected termination/identity columns!
        let subset_proj = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE seq(id, step) AS (
                SELECT 10, 0
                UNION
                SELECT id, step + 1 FROM seq WHERE step < 3
            ) SELECT id FROM seq",
            false,
        );
        // 4 distinct (id, step) tuples: (10,0),(10,1),(10,2),(10,3) -> outer SELECT id returns 4 copies of 10!
        assert_eq!(subset_proj.len(), 4);

        // Nested shadowing: inner WITH r shadows outer recursive name so outer CTE is ordinary non-recursive.
        let shadowed = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE
                nonrec(x) AS (SELECT 1 AS x UNION SELECT 1.5 ORDER BY x LIMIT 1),
                r(v) AS (
                    WITH r(v) AS (SELECT 7)
                    SELECT v FROM r
                    UNION
                    SELECT 8
                )
             SELECT (SELECT x FROM nonrec), v FROM r ORDER BY v",
            true,
        );
        assert_eq!(
            shadowed,
            vec![
                vec![Value::Float64(1.0), Value::Int64(7)],
                vec![Value::Float64(1.0), Value::Int64(8)],
            ]
        );

        // Lossless narrowing coercion (INT32 step -> BIGINT anchor) works cleanly.
        let coerced = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE r(n) AS (
                SELECT CAST(1 AS BIGINT)
                UNION ALL
                SELECT CAST(n + 1 AS INT) FROM r WHERE n < 3
            ) SELECT n FROM r ORDER BY n",
            true,
        );
        assert_eq!(
            coerced,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)]
            ]
        );

        // 4. Long chain (250 rounds) off the Rust stack, plus round-limit enforcement & exact boundary.
        let chain = assert_opt_equiv(
            &mut s,
            "WITH RECURSIVE c(n) AS (
                SELECT 1
                UNION ALL
                SELECT n + 1 FROM c WHERE n < 250
            ) SELECT COUNT(*), MIN(n), MAX(n) FROM c",
            false,
        );
        assert_eq!(
            chain,
            vec![vec![Value::Int64(250), Value::Int64(1), Value::Int64(250)]]
        );

        // Exact boundary: limit=5 allows 5 nonempty frontiers + the 6th empty check!
        s.execute("SET max_recursion_rounds = 5").unwrap();
        let at_limit = {
            query_rows(
                s.execute("WITH RECURSIVE b(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM b WHERE n < 5) SELECT n FROM b ORDER BY n")
                    .unwrap(),
            )
        };
        assert_eq!(at_limit.len(), 5);

        // Exceeding limit (bag & distinct endless growth) returns named RecursionLimitExceeded.
        let bag_err = {
            s.execute("WITH RECURSIVE endless_bag(n) AS (SELECT 1 UNION ALL SELECT n FROM endless_bag) SELECT * FROM endless_bag")
                .unwrap_err()
        };
        assert!(
            matches!(bag_err, Error::RecursionLimitExceeded { ref cte, kind: fdb::RecursionLimitKind::Rounds, count: 6, limit: 5 } if cte == "endless_bag"),
            "expected RecursionLimitExceeded for endless_bag, got {bag_err:?}"
        );
        let dist_err = {
            s.execute("WITH RECURSIVE endless_set(n) AS (SELECT 1 UNION SELECT n + 1 FROM endless_set) SELECT * FROM endless_set")
                .unwrap_err()
        };
        assert!(
            matches!(dist_err, Error::RecursionLimitExceeded { ref cte, kind: fdb::RecursionLimitKind::Rounds, count: 6, limit: 5 } if cte == "endless_set"),
            "expected RecursionLimitExceeded for endless_set, got {dist_err:?}"
        );

        // Outer LIMIT 0 skips the recursive driver completely (even for an infinite CTE).
        let lim0 = {
            query_rows(
                s.execute("WITH RECURSIVE inf(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM inf) SELECT * FROM inf LIMIT 0")
                    .unwrap(),
            )
        };
        assert!(lim0.is_empty());
        s.execute("RESET max_recursion_rounds").unwrap();

        // 5. Repeated prepared executions with different parameter bindings.
        let prep = s
            .prepare("WITH RECURSIVE seq(n) AS (SELECT $1::BIGINT UNION ALL SELECT n + 1 FROM seq WHERE n < $2::BIGINT) SELECT n FROM seq ORDER BY n")
            .unwrap();
        assert_eq!(
            query_rows(
                s.execute_prepared(&prep, &[Value::Int64(1), Value::Int64(3)])
                    .unwrap()
            ),
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)]
            ]
        );
        assert_eq!(
            query_rows(
                s.execute_prepared(&prep, &[Value::Int64(10), Value::Int64(11)])
                    .unwrap()
            ),
            vec![vec![Value::Int64(10)], vec![Value::Int64(11)]]
        );

        // 6. Snapshot isolation: concurrent writer committing while a recursive stream is open
        //    cannot alter the snapshot-isolated result.
        let s_stream = SqlSession::new(Arc::clone(&db));
        let mut s_writer = SqlSession::new(Arc::clone(&db));
        let stream_stmt = s_stream.prepare(reach_sql).unwrap();
        let mut stream = s_stream.execute_prepared_stream(&stream_stmt, &[]).unwrap();
        // Mutate `edges` concurrently before consuming the stream.
        s_writer
            .execute("INSERT INTO edges VALUES (3, 4), (4, 5)")
            .unwrap();
        let mut streamed_vals = Vec::new();
        while let Some(batch) = stream.next_batch() {
            let batch = batch.unwrap();
            let col = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                streamed_vals.push(col.value(i));
            }
        }
        assert_eq!(streamed_vals, vec![1, 2, 3]);
        drop(stream);

        // 7. Cancellation aborts cleanly without hanging or leaking memory.
        let token = CancelToken::new();
        token.cancel();
        let cancel_err = s
            .execute_stream_params_with_token(
                "WITH RECURSIVE inf(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM inf) SELECT * FROM inf",
                &[],
                token,
            )
            .err()
            .expect("cancelled stream must fail");
        assert!(matches!(cancel_err, Error::Cancelled), "got {cancel_err:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);

    // 8. Compare single-worker vs multi-worker AND RAM vs tight-spill (256 KiB cap).
    for (label, workers, mem_cap) in [
        ("ram_1w", 1usize, 32 * 1024 * 1024usize),
        ("ram_2w", 2, 32 * 1024 * 1024),
        ("spill_1w", 1, 256 * 1024),
        ("spill_2w", 2, 256 * 1024),
    ] {
        let d = temp_dir(&format!("p7_4_{label}"));
        {
            let mut cfg = DbConfig::default();
            cfg.exec.worker_threads = workers;
            cfg.exec.memory_limit_bytes = mem_cap;
            cfg.exec.target_batch_size = 32;
            let db = Arc::new(Database::open(&d, cfg).unwrap());
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE g (src BIGINT, dst BIGINT, pad VARCHAR)")
                .unwrap();
            // Build a 120-node graph with back-edges & wide padding to force spill under 256 KiB.
            let pad = "x".repeat(256);
            let mut vals = Vec::new();
            for i in 0..120i64 {
                let next = (i + 1) % 120;
                vals.push(format!("({i}, {next}, '{pad}')"));
                if i % 10 == 0 {
                    vals.push(format!("({i}, {}, '{pad}')", (i + 5) % 120));
                }
            }
            s.execute(&format!("INSERT INTO g VALUES {}", vals.join(",")))
                .unwrap();
            let got = query_rows(
                s.execute(
                    "WITH RECURSIVE reach(v, pad) AS (
                        SELECT 0, ''
                        UNION
                        SELECT g.dst, g.pad FROM reach r JOIN g ON g.src = r.v
                    ) SELECT COUNT(DISTINCT v), COUNT(*) FROM reach",
                )
                .unwrap(),
            );
            // v=0 appears once with '' and once with pad (since 119 -> 0 with pad), plus 1..119 with pad = 121 rows, 120 distinct v.
            assert_eq!(
                got,
                vec![vec![Value::Int64(120), Value::Int64(121)]],
                "mismatch in mode {label}"
            );
            assert_eq!(
                db.memory_manager().used_bytes(),
                0,
                "leaked memory in mode {label}"
            );
        }
        let _ = std::fs::remove_dir_all(&d);
    }
}

#[test]
fn temporal_band_and_predecessor_preserve_ties_nulls_and_duplicates() {
    let dir = temp_dir("temporal");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(db);
        s.execute("CREATE TABLE trades (id BIGINT, k INT, ts TIMESTAMP)")
            .unwrap();
        s.execute(
            "CREATE TABLE quotes (priority BIGINT NOT NULL, id BIGINT, k BIGINT, ts TIMESTAMP)",
        )
        .unwrap();
        s.execute("INSERT INTO trades VALUES (1,1,CAST(7 AS TIMESTAMP)), (2,1,CAST(10 AS TIMESTAMP)), (3,1,NULL), (4,NULL,CAST(11 AS TIMESTAMP))").unwrap();
        s.execute("INSERT INTO quotes VALUES (1,108,1,CAST(8 AS TIMESTAMP)), (2,111,1,CAST(10 AS TIMESTAMP)), (2,111,1,CAST(10 AS TIMESTAMP)), (1,112,1,CAST(10 AS TIMESTAMP)), (1,113,NULL,CAST(11 AS TIMESTAMP)), (3,114,1,NULL)").unwrap();
        let base = "SELECT l.id,r.id AS rid FROM trades l ASOF JOIN quotes r MATCH_CONDITION (r.ts <= l.ts)";
        for (on, last) in [
            ("", 113),
            (" ON TRUE", 113),
            (" ON l.k = r.k", 0),
            (" ON l.k IS NOT DISTINCT FROM r.k", 113),
        ] {
            let rows = assert_opt_equiv(&mut s, &format!("{base}{on} ORDER BY l.id"), true);
            assert_eq!(
                rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
                vec![
                    Value::Null,
                    Value::Int64(111),
                    Value::Null,
                    if last == 0 {
                        Value::Null
                    } else {
                        Value::Int64(last)
                    }
                ]
            );
        }
        for pred in [
            "r.ts BETWEEN l.ts - INTERVAL '2 microseconds' AND l.ts + INTERVAL '1 microsecond'",
            "l.ts >= r.ts AND r.ts > l.ts - INTERVAL '3 microseconds'",
        ] {
            let sql = format!(
                "SELECT l.id,r.id,l.ts-r.ts FROM trades l JOIN quotes r ON l.k=r.k AND {pred}"
            );
            let rows = assert_opt_equiv(&mut s, &sql, false);
            assert_eq!(rows.len(), if pred.starts_with('r') { 5 } else { 4 });
            let plan = format!("{:?}", s.execute(&format!("EXPLAIN {sql}")).unwrap());
            assert!(plan.contains("TemporalJoinProbe"), "{plan}");
        }
        assert!(s.prepare(&base.replace("<=", ">=")).is_err());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn band_seeks_preserve_empty_inputs_guards_and_difference_overflow() {
    let dir = temp_dir("band_overflow");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(db);
        s.execute_batch(
            "CREATE TABLE a (k BIGINT, ts TIMESTAMP); CREATE TABLE b (k BIGINT, ts TIMESTAMP);
            INSERT INTO a VALUES (1, CAST(0 AS TIMESTAMP));",
        )
        .unwrap();
        let base = "SELECT l.k FROM a l JOIN b r ON l.k=r.k AND ";
        let diff = "l.ts-r.ts BETWEEN 0 AND 1";
        let checked =
            "r.ts BETWEEN l.ts-INTERVAL '1 microsecond' AND l.ts+INTERVAL '1 microsecond'";
        s.execute("INSERT INTO a VALUES (2, CAST(9223372036854775807 AS TIMESTAMP))")
            .unwrap();
        assert!(assert_opt_equiv(&mut s, &format!("{base}{checked}"), false).is_empty());
        s.execute("INSERT INTO b VALUES (1, CAST('-9223372036854775808' AS TIMESTAMP)), (2, CAST(0 AS TIMESTAMP))").unwrap();
        assert!(
            assert_opt_equiv(&mut s, &format!("{base}l.k<>r.k AND {checked}"), false).is_empty()
        );
        for pred in [
            diff,
            checked,
            "r.ts > l.ts+INTERVAL '1 microsecond' AND r.ts < l.ts",
        ] {
            let sql = format!("{base}{pred}");
            for stmt in [
                s.prepare_unoptimized(&sql).unwrap(),
                s.prepare(&sql).unwrap(),
            ] {
                assert!(
                    matches!(s.execute_prepared(&stmt, &[]), Err(Error::SqlExec(_))),
                    "{pred}"
                );
            }
        }
        // The shifted difference can overflow even with both operand shifts safe.
        s.execute("DELETE FROM b").unwrap();
        s.execute("INSERT INTO b VALUES (1, CAST('-9223372036854775807' AS TIMESTAMP))")
            .unwrap();
        for pred in [
            "(l.ts + INTERVAL '1 microsecond') - r.ts BETWEEN 0 AND 1",
            "(l.ts + INTERVAL '1 microsecond') - r.ts >= 0 AND (l.ts + INTERVAL '1 microsecond') - r.ts <= 1",
        ] {
            let sql = format!("{base}{pred}");
            for stmt in [
                s.prepare_unoptimized(&sql).unwrap(),
                s.prepare(&sql).unwrap(),
            ] {
                assert!(
                    matches!(s.execute_prepared(&stmt, &[]), Err(Error::SqlExec(_))),
                    "{pred}"
                );
            }
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn temporal_prepared_streams_rebind_over_spilled_composite_keys() {
    let dir = temp_dir("temporal_streams");
    let mut cfg = DbConfig::default();
    cfg.exec.worker_threads = 2;
    cfg.exec.memory_limit_bytes = 512 * 1024;
    cfg.exec.spine_mem_budget_bytes = 8192;
    cfg.exec.target_batch_size = 8;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute_batch(
        "CREATE TABLE asks (k INT, g BIGINT, ts TIMESTAMP);
        CREATE TABLE bids (k BIGINT, g BIGINT, ts TIMESTAMP, id BIGINT, pad VARCHAR);
        INSERT INTO asks VALUES (1,NULL,CAST(23 AS TIMESTAMP)),(1,NULL,CAST(93 AS TIMESTAMP));",
    )
    .unwrap();
    let tid = db.table_id("bids").unwrap();
    let mut tx = db.begin_txn();
    for i in 0..128 {
        tx.insert(
            tid,
            vec![
                Value::Int64(1),
                if i % 2 == 0 {
                    Value::Null
                } else {
                    Value::Int64(1)
                },
                Value::Timestamp(i),
                Value::Int64(i),
                Value::VarChar("x".repeat(512)),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    for join in [
        "ASOF JOIN bids r MATCH_CONDITION (l.ts>=r.ts) ON l.k=r.k AND l.g IS NOT DISTINCT FROM r.g",
        "JOIN bids r ON l.k=r.k AND l.g IS NOT DISTINCT FROM r.g AND r.ts BETWEEN l.ts-INTERVAL '1 microsecond' AND l.ts",
    ] {
        let sql = format!("SELECT r.id,r.pad FROM asks l {join} WHERE l.ts=CAST($1 AS TIMESTAMP)");
        let stmt = s.prepare(&sql).unwrap();
        for t in [23, 93] {
            let params = [Value::Timestamp(t)];
            let mut rows = vec![];
            {
                let mut stream = s.execute_prepared_stream(&stmt, &params).unwrap();
                while let Some(batch) = stream.next_batch() {
                    batch.unwrap().append_rows(&mut rows).unwrap();
                }
                assert!(stream.stats().bytes_spilled > 0);
            }
            assert_eq!(
                rows,
                [vec![Value::Int64(t - 1), Value::VarChar("x".repeat(512))]]
            );
            assert_eq!(db.memory_manager().used_bytes(), 0);
            let mut early = s.execute_prepared_stream(&stmt, &params).unwrap();
            assert!(early.next_batch().unwrap().is_ok());
            drop(early);
            assert_eq!(db.memory_manager().used_bytes(), 0);
        }
    }
    drop((s, db));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn g1_right_and_full_outer_join_equivalence_rewrites_and_spill() {
    let dir = temp_dir("g1_outer_joins");
    {
        let cfg = DbConfig {
            sync_on_commit: false,
            exec: fdb::ExecutionConfig {
                worker_threads: 2,
                target_batch_size: 16,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute("CREATE TABLE a (id BIGINT, av VARCHAR)").unwrap();
        s.execute("CREATE TABLE b (id BIGINT, bv VARCHAR)").unwrap();
        s.execute("CREATE TABLE c (k BIGINT, cv BIGINT)").unwrap();
        s.execute("CREATE TABLE bf (id DOUBLE, bv VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE empty_t (id BIGINT, ev VARCHAR)")
            .unwrap();

        s.execute(
            "INSERT INTO a VALUES
                (1, 'a1'), (1, 'a1b'), (2, 'a2'), (NULL, 'anull')",
        )
        .unwrap();
        s.execute(
            "INSERT INTO b VALUES
                (1, 'b1'), (3, 'b3'), (NULL, 'bnull')",
        )
        .unwrap();
        s.execute("INSERT INTO c VALUES (1, 10), (2, 20), (3, 30)")
            .unwrap();
        s.execute("INSERT INTO bf VALUES (1.0, 'bf1'), (3.0, 'bf3'), (NULL, 'bfnull')")
            .unwrap();

        // 1. RIGHT OUTER JOIN preserves SELECT * column order (left then right) & semantics.
        let right_star = assert_opt_equiv(
            &mut s,
            "SELECT * FROM a RIGHT OUTER JOIN b ON a.id = b.id ORDER BY b.id, b.bv, a.av",
            true,
        );
        assert_eq!(
            right_star,
            vec![
                vec![
                    Value::Int64(1),
                    Value::VarChar("a1".into()),
                    Value::Int64(1),
                    Value::VarChar("b1".into()),
                ],
                vec![
                    Value::Int64(1),
                    Value::VarChar("a1b".into()),
                    Value::Int64(1),
                    Value::VarChar("b1".into()),
                ],
                vec![
                    Value::Null,
                    Value::Null,
                    Value::Int64(3),
                    Value::VarChar("b3".into()),
                ],
                vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::VarChar("bnull".into()),
                ],
            ]
        );

        // 2. FULL OUTER JOIN: matches, left-only, right-only, NULL keys on both sides, empty sides,
        //    cross-numeric families (Int64 = Float64), and non-equi NLJ.
        let full_eq = assert_opt_equiv(
            &mut s,
            "SELECT a.id, a.av, b.id, b.bv FROM a FULL OUTER JOIN b ON a.id = b.id",
            false,
        );
        assert_eq!(full_eq.len(), 6); // 2 matched (1,1), 1 left-only (2), 1 left-NULL, 1 right-only (3), 1 right-NULL

        assert_opt_equiv(
            &mut s,
            "SELECT a.id, a.av, bf.id, bf.bv FROM a FULL OUTER JOIN bf ON a.id = bf.id",
            false,
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id < b.id",
            false,
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, e.id FROM a FULL OUTER JOIN empty_t e ON a.id = e.id",
            false,
        );
        assert_opt_equiv(
            &mut s,
            "SELECT e.id, b.id FROM empty_t e FULL OUTER JOIN b ON e.id = b.id",
            false,
        );

        // 3. Correlated subquery decorrelation over FULL OUTER JOIN.
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id, (SELECT MAX(c.cv) FROM c WHERE c.k = COALESCE(a.id, b.id))
             FROM a FULL OUTER JOIN b ON a.id = b.id",
            false,
        );

        // 4. Optimizer outer-join conversion rewrites & GREATEST/LEAST null-rejection accuracy.
        let p_left = explain_logical(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE a.id > 0",
        );
        assert!(
            p_left.contains("Join [kind=Left") && !p_left.contains("Join [kind=Full"),
            "Filter rejecting NULL left must convert Full -> Left:\n{p_left}"
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE a.id > 0",
            false,
        );
        let p_right = explain_logical(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE b.id > 0",
        );
        assert!(
            p_right.contains("Join [kind=Left") && !p_right.contains("Join [kind=Full"),
            "Filter rejecting NULL right must convert Full -> swapped Left:\n{p_right}"
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE b.id > 0",
            false,
        );
        let p_inner = explain_logical(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE a.id > 0 AND b.id > 0",
        );
        assert!(
            p_inner.contains("Join [kind=Inner") && !p_inner.contains("Join [kind=Full"),
            "Filter rejecting both NULL sides must convert Full -> Inner:\n{p_inner}"
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id FROM a FULL OUTER JOIN b ON a.id = b.id WHERE a.id > 0 AND b.id > 0",
            false,
        );
        // GREATEST(b.id, 1) > 0 is TRUE when b.id is NULL -> must NOT convert Left to Inner!
        let p_greatest_keep = explain_logical(
            &mut s,
            "SELECT a.id, b.id FROM a LEFT OUTER JOIN b ON a.id = b.id WHERE GREATEST(b.id, 1) > 0",
        );
        assert!(
            p_greatest_keep.contains("Join [kind=Left"),
            "GREATEST(b.id, 1) > 0 does not reject NULL b.id:\n{p_greatest_keep}"
        );
        assert_opt_equiv(
            &mut s,
            "SELECT a.id, b.id FROM a LEFT OUTER JOIN b ON a.id = b.id WHERE GREATEST(b.id, 1) > 0",
            false,
        );

        // 5. FULL OUTER JOIN has a symmetric incremental plan.
        s.execute(
            "EXPLAIN DBSP SELECT a.id AS aid, b.id AS bid FROM a FULL OUTER JOIN b ON a.id = b.id",
        )
        .unwrap();

        // 6. Forced Grace spill & spilled NLJ parity for FULL OUTER JOIN (including NULL build keys,
        //    build-only partitions, mixed numeric families, and empty probe side).
        s.execute("CREATE TABLE big_l (k BIGINT, pad VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE big_r (k BIGINT, pad VARCHAR)")
            .unwrap();
        s.execute("CREATE TABLE big_rf (k DOUBLE, pad VARCHAR)")
            .unwrap();
        let lid = db.table_id("big_l").unwrap();
        let rid = db.table_id("big_r").unwrap();
        let rfid = db.table_id("big_rf").unwrap();
        let mut tx = db.begin_txn();
        for i in 0..180i64 {
            let lk = if i % 15 == 0 {
                Value::Null
            } else {
                Value::Int64(i * 2) // even keys 0..358
            };
            tx.insert(
                lid,
                vec![lk, Value::VarChar(format!("L_{i}_{}", "x".repeat(128)))],
            )
            .unwrap();
        }
        for i in 0..220i64 {
            let rk = if i % 11 == 0 {
                Value::Null
            } else {
                Value::Int64(i * 3) // multiples of 3 -> matches on multiples of 6, plus many unmatched build keys
            };
            let rk_f = match &rk {
                Value::Int64(v) => Value::Float64(*v as f64),
                _ => Value::Null,
            };
            let pad = Value::VarChar(format!("R_{i}_{}", "y".repeat(128)));
            tx.insert(rid, vec![rk, pad.clone()]).unwrap();
            tx.insert(rfid, vec![rk_f, pad]).unwrap();
        }
        tx.commit().unwrap();

        let grace_sql = "SELECT l.k, r.k, COUNT(*) FROM big_l l FULL OUTER JOIN big_r r ON l.k = r.k GROUP BY l.k, r.k";
        let cross_fam_sql = "SELECT l.k, r.k, COUNT(*) FROM big_l l FULL OUTER JOIN big_rf r ON l.k = r.k GROUP BY l.k, r.k";
        let empty_probe_sql =
            "SELECT e.id, r.k FROM empty_t e FULL OUTER JOIN big_r r ON e.id = r.k";

        let expected_grace = canonicalize_rows(&query_rows(s.execute(grace_sql).unwrap()), false);
        let expected_cross =
            canonicalize_rows(&query_rows(s.execute(cross_fam_sql).unwrap()), false);
        let expected_empty_probe =
            canonicalize_rows(&query_rows(s.execute(empty_probe_sql).unwrap()), false);

        // Tighten statement_memory_limit_bytes to force Grace hash-join spilling.
        s.execute("SET statement_memory_limit_bytes = 65536")
            .unwrap();
        assert_eq!(
            canonicalize_rows(&query_rows(s.execute(grace_sql).unwrap()), false),
            expected_grace
        );
        assert_eq!(
            canonicalize_rows(&query_rows(s.execute(cross_fam_sql).unwrap()), false),
            expected_cross
        );
        assert_eq!(
            canonicalize_rows(&query_rows(s.execute(empty_probe_sql).unwrap()), false),
            expected_empty_probe
        );

        // Spilled non-equi NLJ FULL OUTER JOIN.
        let nlj_sql = "SELECT a.id, r.k FROM a FULL OUTER JOIN big_r r ON a.id < r.k AND r.k < 20";
        s.execute("RESET statement_memory_limit_bytes").unwrap();
        let expected_nlj = canonicalize_rows(&query_rows(s.execute(nlj_sql).unwrap()), false);
        s.execute("SET statement_memory_limit_bytes = 65536")
            .unwrap();
        assert_eq!(
            canonicalize_rows(&query_rows(s.execute(nlj_sql).unwrap()), false),
            expected_nlj
        );

        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Estimated rows of the first `EXPLAIN LOGICAL` line containing `needle`.
fn est_of(plan: &str, needle: &str) -> f64 {
    plan.lines()
        .find(|l| l.contains(needle))
        .and_then(parse_est_rows)
        .unwrap_or_else(|| panic!("no `{needle}` line with est_rows:\n{plan}"))
}

#[test]
fn eng6_column_ndv_and_heavy_hitter_statistics_drive_estimates() {
    let dir = temp_dir("eng6_ndv");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE e (src BIGINT NOT NULL, dst BIGINT NOT NULL)")
            .unwrap();
        // 50 edges leave hub 0, and 50 more leave 50 distinct vertices: NDV(src) = 51, and
        // the heavy hitter holds half of the rows.
        let values: Vec<String> = (0..50)
            .map(|i| format!("(0, {i})"))
            .chain((1..=50).map(|i| format!("({i}, {})", i + 100)))
            .collect();
        s.execute(&format!("INSERT INTO e VALUES {}", values.join(",")))
            .unwrap();

        // GROUP BY on one column is bounded by its NDV, not a fixed share of the input.
        let plan = explain_logical(&mut s, "SELECT src, COUNT(*) FROM e GROUP BY src");
        assert_eq!(est_of(&plan, "Aggregate"), 51.0, "{plan}");
        let plan = explain_logical(&mut s, "SELECT DISTINCT dst FROM e");
        assert_eq!(est_of(&plan, "Distinct"), 100.0, "{plan}");

        // Self-join on the skewed key: the uniform estimate 100·100/51 ≈ 196 misses the hub,
        // which alone matches 50·50 = 2500 pairs (the true size is 2550).
        let sql = "SELECT a.dst, b.dst FROM e a JOIN e b ON a.src = b.src";
        let plan = explain_logical(&mut s, sql);
        assert_eq!(est_of(&plan, "Join [kind=Inner"), 2500.0, "{plan}");
        assert_eq!(query_rows(s.execute(sql).unwrap()).len(), 2550);

        // A pushed equality pins its column to a single value.
        let plan = explain_logical(
            &mut s,
            "SELECT a.dst FROM e a JOIN e b ON a.src = b.src WHERE a.src = 7",
        );
        assert!(est_of(&plan, "Join [kind=Inner") <= 100.0, "{plan}");

        // Statistics follow the data. Do not wait until the thread has noticed.
        let more: Vec<String> = (0..400).map(|i| format!("({}, 0)", 1000 + i)).collect();
        s.execute(&format!("INSERT INTO e VALUES {}", more.join(",")))
            .unwrap();
        db.refresh_statistics(db.table_id("e").unwrap()).unwrap();
        let plan = explain_logical(&mut s, "SELECT src, COUNT(*) FROM e GROUP BY src");
        assert_eq!(est_of(&plan, "Aggregate"), 451.0, "{plan}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn eng6_recursive_cardinality_uses_domain_bounds_and_fanout() {
    let dir = temp_dir("eng6_recursive");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL)")
            .unwrap();
        // A ring of 200 vertices plus chords: every vertex has out-degree 3.
        let values: Vec<String> = (0..200)
            .flat_map(|i| [1, 7, 50].map(|k| format!("({i}, {})", (i + k) % 200)))
            .collect();
        s.execute(&format!("INSERT INTO edges VALUES {}", values.join(",")))
            .unwrap();

        // Mode F UNION: fanout 3 over 8 rounds would give ~9841 rows, but `v` only takes the
        // anchor's single value plus the 200 destinations.
        let reach = "WITH RECURSIVE r(v) AS (SELECT CAST(0 AS BIGINT) UNION
            SELECT e.dst FROM r JOIN edges e ON e.src = r.v) SELECT v FROM r";
        let plan = explain_logical(&mut s, reach);
        assert_eq!(est_of(&plan, "RecursiveOutput"), 201.0, "{plan}");

        // Pairs are bounded by NDV(src) · NDV(dst) = 200 · 200 and by 8 rounds of growth
        // from 600 anchor rows.
        let plan = explain_logical(
            &mut s,
            "WITH RECURSIVE tc(a, b) AS (SELECT src, dst FROM edges UNION
                SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a) SELECT a, b FROM tc",
        );
        let est = est_of(&plan, "RecursiveOutput");
        assert!((600.0..=40_000.0).contains(&est), "{plan}");

        // UNION ALL with a computed depth column: no domain bound, so the estimate follows
        // the anchor and the step fanout. The step yields 100 · 600 / 200 = 300 rows for the
        // assumed 100 input rows, a fanout of 3: 1 + 3 + ... + 3^8 = 9841.
        let plan = explain_logical(
            &mut s,
            "WITH RECURSIVE w(v, d) AS (SELECT CAST(0 AS BIGINT), 0 UNION ALL
                SELECT e.dst, w.d + 1 FROM w JOIN edges e ON e.src = w.v)
             SELECT v, d FROM w",
        );
        let est = est_of(&plan, "RecursiveOutput");
        assert!((9000.0..=10_000.0).contains(&est), "{plan}");
        // A depth filter (selectivity 0.33) brings the fanout to about 1: about 9 rows.
        let plan = explain_logical(
            &mut s,
            "WITH RECURSIVE w(v, d) AS (SELECT CAST(0 AS BIGINT), 0 UNION ALL
                SELECT e.dst, w.d + 1 FROM w JOIN edges e ON e.src = w.v WHERE w.d < 3)
             SELECT v, d FROM w",
        );
        let est = est_of(&plan, "RecursiveOutput");
        assert!((8.0..=10.0).contains(&est), "{plan}");

        // Mode I: bounded by the key's domain.
        let plan = explain_logical(
            &mut s,
            "WITH RECURSIVE bfs(v, d) USING KEY (v) AS (SELECT CAST(0 AS BIGINT), 0 UNION
                SELECT e.dst, MIN(b.d) + 1 FROM bfs b JOIN edges e ON e.src = b.v GROUP BY e.dst)
             SELECT v, d FROM bfs",
        );
        assert!(est_of(&plan, "RecursiveOutput") <= 201.0, "{plan}");

        // A mutually recursive member without anchors of its own still estimates rows.
        let plan = explain_logical(
            &mut s,
            "WITH RECURSIVE
                even(v) AS (SELECT CAST(0 AS BIGINT) UNION SELECT e.dst FROM odd o JOIN edges e ON e.src = o.v),
                odd(v) AS (SELECT e.dst FROM even x JOIN edges e ON e.src = x.v)
             SELECT v FROM odd",
        );
        let est = est_of(&plan, "RecursiveOutput");
        assert!((1.0..=201.0).contains(&est), "{plan}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scan_filters_keep_their_order_for_any_number_of_conditions() {
    let dir = temp_dir("filter_order");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute(
            "CREATE TABLE n (id BIGINT PRIMARY KEY, x BIGINT NOT NULL, y BIGINT NOT NULL, \
             empty BOOLEAN NOT NULL, tag VARCHAR NOT NULL, usable BOOLEAN)",
        )
        .unwrap();
        s.execute(
            "INSERT INTO n VALUES (1, 0, 1, TRUE, 'no', NULL), (2, 5, 1, FALSE, 'yes', TRUE)",
        )
        .unwrap();

        let only_2 = vec![vec![Value::Int64(2)]];
        let mut next_id = 10;
        for (g, guard) in ["NOT empty", "x <> 0", "tag LIKE 'y%'", "tag <> 'no'"]
            .into_iter()
            .enumerate()
        {
            s.execute(&format!(
                "CREATE VIEW guarded_{g} AS SELECT id, x, y FROM n WHERE {guard}"
            ))
            .unwrap();
            for extra in [0, 14, 15, 40] {
                let more: String = (0..extra)
                    .map(|i| format!(" AND y < {}", 1001 + i))
                    .collect();
                let case = format!("guard `{guard}` with {extra} more conditions");

                for fallible in ["10 / x > 1", "10 / x <> 7"] {
                    for filter in [
                        format!("{guard} AND {fallible}{more}"),
                        format!("y > 0{more} AND {guard} AND {fallible}"),
                    ] {
                        let sql = format!("SELECT id FROM n WHERE {filter}");
                        assert_eq!(assert_opt_equiv(&mut s, &sql, false), only_2, "{case}");
                    }
                    let sql = format!("SELECT id FROM guarded_{g} WHERE {fallible}{more}");
                    assert_eq!(assert_opt_equiv(&mut s, &sql, false), only_2, "{case}");
                }

                // The same conditions protect creating a materialized view and later writes.
                s.execute(&format!(
                    "CREATE MATERIALIZED VIEW mv AS SELECT id FROM n \
                     WHERE {guard} AND 10 / x > 1{more}"
                ))
                .unwrap_or_else(|e| panic!("creating a view failed for {case}: {e}"));
                s.execute(&format!(
                    "INSERT INTO n VALUES ({next_id}, 0, 1, TRUE, 'no', NULL)"
                ))
                .unwrap_or_else(|e| panic!("INSERT failed for {case}: {e}"));
                next_id += 1;
                assert_eq!(
                    query_rows(s.execute("SELECT id FROM mv").unwrap()),
                    only_2,
                    "{case}"
                );
                s.execute("DROP MATERIALIZED VIEW mv").unwrap();
            }
        }

        // A guard that is NULL removes the row before the next condition, however many follow.
        for extra in [0, 14, 15, 40] {
            let more: String = (0..extra)
                .map(|i| format!(" AND y <> {}", 1001 + i))
                .collect();
            let sql = format!("SELECT id FROM n WHERE usable AND 10 / x <> 7{more}");
            assert_eq!(query_rows(s.execute(&sql).unwrap()), only_2, "{extra} more");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn index_lookup_is_found_among_many_conditions() {
    let dir = temp_dir("filter_order_index");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE n (id BIGINT PRIMARY KEY, y BIGINT NOT NULL, empty BOOLEAN)")
            .unwrap();
        s.execute("INSERT INTO n SELECT i, i, FALSE FROM generate_series(1, 5000) AS g(i)")
            .unwrap();
        let more: String = (0..40).map(|i| format!(" AND y < {}", 9001 + i)).collect();
        let filter = format!("NOT empty{more} AND id = ");

        let plan = query_rows(
            s.execute(&format!("EXPLAIN SELECT y FROM n WHERE {filter}7"))
                .unwrap(),
        );
        assert!(format!("{plan:?}").contains("IndexScan"), "{plan:?}");

        let stmt = s
            .prepare(&format!("SELECT y FROM n WHERE {filter}$1"))
            .unwrap();
        let rows = query_rows(s.execute_prepared(&stmt, &[Value::Int64(7)]).unwrap());
        assert_eq!(rows, vec![vec![Value::Int64(7)]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Views on `tasks` for which only the rows 1 and 2 are visible. The hidden rows have the price
/// 777, and no row has the price 778.
const HIDING_VIEWS: &[(&str, &str)] = &[
    (
        "exists",
        "SELECT id, price, at FROM tasks t WHERE EXISTS \
         (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'ana')",
    ),
    (
        "in_list",
        "SELECT id, price, at FROM tasks WHERE space IN \
         (SELECT space FROM members WHERE person = 'ana')",
    ),
    (
        "not_exists",
        "SELECT id, price, at FROM tasks t WHERE NOT EXISTS \
         (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'bob')",
    ),
    (
        "not_in",
        "SELECT id, price, at FROM tasks WHERE space NOT IN \
         (SELECT space FROM members WHERE person = 'bob')",
    ),
    (
        "joined",
        "SELECT t.id, t.price, t.at FROM tasks t JOIN members m \
         ON m.space = t.space WHERE m.person = 'ana'",
    ),
    (
        "left_joined",
        "SELECT t.id, t.price, t.at FROM tasks t LEFT JOIN members m \
         ON m.space = t.space AND m.person = 'ana' WHERE m.person IS NOT NULL",
    ),
    (
        "grouped",
        "SELECT MIN(id) AS id, price, MIN(at) AS at FROM tasks \
         GROUP BY price HAVING MAX(space) = 1",
    ),
    ("on_view", "SELECT id, price, at FROM joined WHERE id > 0"),
    (
        "counted",
        "SELECT id, price, at FROM tasks t WHERE \
         (SELECT COUNT(*) FROM members m WHERE m.space = t.space AND m.person = 'ana') > 0",
    ),
    (
        "compared",
        "SELECT id, price, at FROM tasks WHERE space = 1",
    ),
    (
        "negated",
        "SELECT id, price, at FROM tasks WHERE NOT archived",
    ),
    ("null_guard", "SELECT id, price, at FROM tasks WHERE usable"),
    (
        "null_guard_computed",
        "SELECT id, price, at FROM (SELECT id, price, at, \
         CASE WHEN space = 1 THEN TRUE END AS mine FROM tasks) t WHERE mine",
    ),
    (
        "filtered_groups",
        "SELECT MIN(id) AS id, price, MIN(at) AS at FROM tasks WHERE usable GROUP BY price",
    ),
    (
        "filtered_union",
        "SELECT id, price, at FROM tasks WHERE usable AND id = 1 \
         UNION ALL SELECT id, price, at FROM tasks WHERE usable AND id <> 1",
    ),
    (
        "except",
        "SELECT id, price, at FROM tasks EXCEPT SELECT id, price, at FROM tasks WHERE space = 2",
    ),
    (
        "distinct_rows",
        "SELECT DISTINCT t.id, t.price, t.at FROM tasks t JOIN members m \
         ON m.space = t.space AND m.person = 'ana'",
    ),
    (
        "windowed",
        "SELECT id, price, at FROM (SELECT id, price, at, \
         MAX(space) OVER (PARTITION BY price) AS space FROM tasks) t WHERE space = 1",
    ),
    (
        "first_two",
        "SELECT id, price, at FROM tasks ORDER BY id LIMIT 2",
    ),
];

/// Every place where a query on `{v}` can put a condition `{c}` or a value `{e}` that divides by
/// `price - {n}`. `{more}` is a list of further conditions.
const PROBES: &[&str] = &[
    "SELECT id FROM {v} v WHERE {c}{more}",
    "SELECT id FROM {v} v WHERE id > 0{more} AND {c}",
    "SELECT id, {e} FROM {v} v WHERE id > 0{more}",
    "SELECT id FROM {v} v WHERE id > 0{more} ORDER BY {e}, id",
    "SELECT id FROM (SELECT id, {e} AS x FROM {v} v) s WHERE x > -1000 AND id > 0",
    "SELECT SUM({e}) FROM {v} v WHERE id > 0{more}",
    "SELECT COUNT(*) FILTER (WHERE {c}) FROM {v} v WHERE id > 0{more}",
    "SELECT {e}, COUNT(*) FROM {v} v WHERE id > 0{more} GROUP BY {e}",
    "SELECT id FROM {v} v GROUP BY id, price HAVING {c}{more}",
    "SELECT price FROM {v} v GROUP BY price HAVING MIN(1 / (v.price - {n})) > -1000{more}",
    "SELECT id, RANK() OVER (ORDER BY {e}) FROM {v} v WHERE id > 0{more}",
    "WITH w AS (SELECT * FROM {v}) SELECT v.id FROM w v JOIN w x ON x.id = v.id WHERE {c}{more}",
    "SELECT id FROM {v} v WHERE {c}{more} UNION ALL SELECT id FROM {v} v WHERE NOT {c}",
    // Hash and index nested-loop joins, `others` has an index on `k`.
    "SELECT v.id, o.k FROM {v} v JOIN others o ON o.k = v.id AND {c}{more}",
    "SELECT v.id, o.k FROM others o JOIN {v} v ON o.k = v.id AND {c}{more}",
    "SELECT v.id, o.k FROM {v} v JOIN others o ON o.k = v.id WHERE {c}{more}",
    "SELECT v.id, o.n FROM {v} v JOIN others o ON o.n = {e}",
    "SELECT v.id, o.n FROM others o JOIN {v} v ON o.n = v.id AND o.n + {e} > 0{more}",
    "SELECT v.id, o.k FROM {v} v LEFT JOIN others o ON o.k = v.id AND {c}{more}",
    "SELECT v.id, o.k FROM others o LEFT JOIN {v} v ON o.k = v.id AND {c}{more}",
    "SELECT v.id, o.k FROM {v} v RIGHT JOIN others o ON o.k = v.id AND {c}{more}",
    "SELECT v.id, o.n FROM {v} v FULL JOIN others o ON o.n = v.id AND {c}{more}",
    "SELECT v.id, o.n FROM others o FULL JOIN {v} v ON o.n = v.id AND {c}{more}",
    // Nested-loop joins.
    "SELECT v.id, o.k FROM {v} v JOIN others o ON o.k <> v.id AND {c}{more}",
    "SELECT v.id, o.k FROM others o JOIN {v} v ON o.k <> v.id AND {c}{more}",
    "SELECT v.id, o.k FROM {v} v CROSS JOIN others o WHERE o.k + {e} > 0{more}",
    // Semi, anti, mark and single joins.
    "SELECT k FROM others o WHERE EXISTS (SELECT 1 FROM {v} v WHERE v.id = o.k AND {c}{more})",
    "SELECT k FROM others o WHERE NOT EXISTS (SELECT 1 FROM {v} v WHERE v.id = o.k AND {c}{more})",
    "SELECT k FROM others o WHERE k IN (SELECT id FROM {v} v WHERE {c}{more})",
    "SELECT k FROM others o WHERE k NOT IN (SELECT id FROM {v} v WHERE {c}{more})",
    "SELECT k, k IN (SELECT {e} FROM {v} v) FROM others o",
    "SELECT k, (SELECT {e} FROM {v} v WHERE v.id = o.k) FROM others o",
    "SELECT id FROM {v} v WHERE EXISTS (SELECT 1 FROM others o WHERE o.k = v.id AND {c}){more}",
    "SELECT v.id, s.x FROM {v} v, LATERAL (SELECT o.n + {e} AS x FROM others o WHERE o.k = v.id) s",
    // Temporal joins.
    "SELECT v.id, o.k FROM {v} v JOIN others o \
     ON o.at BETWEEN v.at - INTERVAL '1' SECOND AND v.at + INTERVAL '1' SECOND AND {c}{more}",
    "SELECT v.id, o.k FROM others o JOIN {v} v \
     ON v.at BETWEEN o.at - INTERVAL '1' SECOND AND o.at + INTERVAL '1' SECOND AND {c}{more}",
    "SELECT v.id, o.k FROM {v} v ASOF JOIN others o MATCH_CONDITION (v.at >= o.at) WHERE {c}{more}",
    "SELECT v.id, o.k FROM others o ASOF JOIN {v} v MATCH_CONDITION (o.at >= v.at) \
     WHERE o.k > 0 AND COALESCE({e}, 0) > -1000",
    // Multiway joins over a cycle.
    "SELECT v.id, a.k, b.k FROM {v} v, others a, others b \
     WHERE v.id = a.k AND a.n = b.n AND b.k = v.id AND a.n = v.id AND {c}{more}",
    "SELECT a.k, v.id, x.id FROM others a, {v} v, {v} x \
     WHERE a.k = v.id AND v.price = x.price AND x.id = a.n AND {c}{more}",
];

fn hiding_session(tag: &str) -> (PathBuf, SqlSession) {
    let dir = temp_dir(tag);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db);
    for sql in [
        "CREATE TABLE members (space BIGINT, person VARCHAR, PRIMARY KEY (space, person))",
        "CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT PRIMARY KEY, \
         price BIGINT NOT NULL, archived BOOLEAN NOT NULL, usable BOOLEAN, note VARCHAR, \
         at TIMESTAMP NOT NULL)",
        "CREATE TABLE others (k BIGINT PRIMARY KEY, n BIGINT, at TIMESTAMP NOT NULL)",
        "INSERT INTO members VALUES (1, 'ana'), (2, 'bob')",
        "INSERT INTO tasks VALUES \
         (1, 1, 50, FALSE, TRUE, NULL, TIMESTAMP '2026-01-01 00:00:01'), \
         (1, 2, 10, FALSE, TRUE, NULL, TIMESTAMP '2026-01-01 00:00:02'), \
         (2, 3, 777, TRUE, NULL, 'x', TIMESTAMP '2026-01-01 00:00:03'), \
         (2, 4, 777, TRUE, NULL, 'x', TIMESTAMP '2026-01-01 00:00:04')",
        "INSERT INTO others SELECT i, i, TIMESTAMP '2026-01-01 00:00:03' \
         FROM generate_series(1, 6) AS g(i)",
        "SET multiway_join = on",
    ] {
        s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (name, definition) in HIDING_VIEWS {
        s.execute(&format!("CREATE VIEW {name} AS {definition}"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    s.set_view_boundaries(true);
    (dir, s)
}

/// Fill in a probe that divides by `price - n`.
fn probe_sql(probe: &str, view: &str, n: i64, extra: usize) -> String {
    let more: String = (0..extra)
        .map(|i| format!(" AND v.price < {}", 10_001 + i))
        .collect();
    probe
        .replace("{more}", &more)
        .replace("{c}", "1 / (v.price - {n}) >= -1000")
        .replace("{e}", "(1 / (v.price - {n}))")
        .replace("{n}", &n.to_string())
        .replace("{v}", view)
}

/// A value that exists only in hidden rows must have the same effect as one that does not exist.
fn assert_probes_reveal_nothing(extra: usize) {
    let (dir, mut s) = hiding_session(&format!("hiding_{extra}"));
    let mut plans = String::new();
    let mut problems = Vec::new();
    for (view, _) in HIDING_VIEWS {
        for probe in PROBES {
            let mut run = |n| -> Vec<Result<Vec<Vec<OrdValue>>, String>> {
                let sql = probe_sql(probe, view, n, extra);
                [s.prepare(&sql), s.prepare_unoptimized(&sql)]
                    .into_iter()
                    .map(|stmt| {
                        let rows = stmt.and_then(|stmt| s.execute_prepared(&stmt, &[]));
                        rows.map(|rows| canonicalize_rows(&query_rows(rows), false))
                            .map_err(|e| e.to_string())
                    })
                    .collect()
            };
            let absent = run(778);
            let hidden = run(777);
            if absent[0].is_err() || absent[0] != absent[1] || hidden != absent {
                problems.push(format!(
                    "view {view}, probe `{probe}`:\n absent {absent:?}\n hidden {hidden:?}"
                ));
            }
            let sql = probe_sql(probe, view, 777, extra);
            plans += &format!("{:?}", s.execute(&format!("EXPLAIN {sql}")));
        }
    }
    assert!(
        problems.is_empty(),
        "{} problems with {extra} more conditions:\n{}",
        problems.len(),
        problems.join("\n")
    );
    for join in [
        "HashJoin [",
        "NestedLoopJoin",
        "IndexNestedLoopJoin [Inner",
        "IndexNestedLoopJoin [Semi",
        "IndexNestedLoopJoin [Anti",
        "TemporalJoinProbe [",
        "MultiwayJoin [",
    ] {
        assert!(plans.contains(join), "no probe runs a {join}");
    }
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn view_boundary_hides_rows_from_conditions() {
    assert_probes_reveal_nothing(0);
}

#[test]
fn view_boundary_hides_rows_with_14_more_conditions() {
    assert_probes_reveal_nothing(14);
}

#[test]
fn view_boundary_hides_rows_with_15_more_conditions() {
    assert_probes_reveal_nothing(15);
}

#[test]
fn view_boundary_hides_rows_with_40_more_conditions() {
    assert_probes_reveal_nothing(40);
}

/// The condition can also belong to a view that reads the view hiding the rows.
#[test]
fn view_boundary_hides_rows_from_other_views() {
    let (dir, mut s) = hiding_session("hiding_nested");
    for (view, _) in HIDING_VIEWS {
        let mut run = |n| {
            s.execute(&format!(
                "CREATE VIEW outer_{n} AS SELECT id FROM {view} WHERE 1 / (price - {n}) >= -1000"
            ))
            .unwrap();
            let sql = format!("SELECT id FROM outer_{n}");
            let rows = [s.prepare(&sql), s.prepare_unoptimized(&sql)].map(|stmt| {
                let rows = s.execute_prepared(&stmt.unwrap(), &[]);
                let rows = rows.unwrap_or_else(|e| panic!("{view} with {n}: {e}"));
                canonicalize_rows(&query_rows(rows), false)
            });
            s.execute(&format!("DROP VIEW outer_{n}")).unwrap();
            rows
        };
        assert_eq!(run(777), run(778), "{view}");
    }
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn view_boundary_admits_only_conditions_that_cannot_fail() {
    let (dir, mut s) = hiding_session("hiding_pushdown");
    s.execute(
        "CREATE VIEW notes AS SELECT t.id, t.price, t.note FROM tasks t \
         JOIN members m ON m.space = t.space WHERE m.person = 'ana'",
    )
    .unwrap();

    for (condition, moves_in) in [
        ("price < 40", true),
        ("price IN (10, 40)", true),
        ("price NOT IN (10, NULL)", true),
        ("note LIKE 'a%' OR price BETWEEN 1 AND 20", true),
        ("price * 2 < 40", false),
        ("price IN (10, 1 / (id - 1))", false),
        ("price IN (10, id)", false),
        ("NOT (price < 40 AND 1 / id = 1)", false),
    ] {
        let plan = explain_logical(&mut s, &format!("SELECT id FROM notes WHERE {condition}"));
        let (outside, _) = plan.split_once("Boundary [").expect("a boundary");
        assert_eq!(
            !outside.contains("Filter ["),
            moves_in,
            "`{condition}`:\n{plan}"
        );
    }

    // The conditions that can move do so, even if one that cannot stands before them.
    let plan = explain_logical(
        &mut s,
        "SELECT id FROM notes WHERE 1 / (price - 777) > -5 AND price < 40",
    );
    let (outside, inside) = plan.split_once("Boundary [").unwrap();
    assert!(
        outside.contains("777") && !outside.contains("< 40"),
        "{plan}"
    );
    assert!(inside.contains("< 40") && !inside.contains("777"), "{plan}");

    // A text that is used as a condition fails where it is not NULL, which only hidden rows are.
    let text = s.execute("SELECT id FROM notes WHERE id > 0 AND note");
    assert!(query_rows(text.unwrap()).is_empty());
    let stmt = s
        .prepare("SELECT id FROM notes WHERE note IS NULL AND price < $1 ORDER BY id")
        .unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&stmt, &[Value::Int64(40)]).unwrap()),
        [[Value::Int64(2)]]
    );
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn view_boundary_over_a_filtered_table_does_not_change_the_plan() {
    let dir = temp_dir("plain_boundary");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(db);
        for sql in [
            "CREATE TABLE users (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, name VARCHAR)",
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, uid BIGINT NOT NULL, \
             space BIGINT NOT NULL, price BIGINT NOT NULL, open BOOLEAN)",
            "CREATE TABLE items (id BIGINT PRIMARY KEY, oid BIGINT NOT NULL, \
             space BIGINT NOT NULL, n BIGINT NOT NULL)",
            "CREATE INDEX orders_uid ON orders (uid)",
            "CREATE INDEX items_oid ON items (oid)",
            "INSERT INTO users SELECT i, i % 4, 'u' FROM generate_series(1, 500) AS g(i)",
            "INSERT INTO orders SELECT i, i % 500, i % 4, i % 97, i % 3 = 0 \
             FROM generate_series(1, 3000) AS g(i)",
            "INSERT INTO items SELECT i, i % 3000, i % 4, i % 7 \
             FROM generate_series(1, 6000) AS g(i)",
            "CREATE VIEW v_users AS SELECT id, name, space FROM users WHERE space = 1",
            "CREATE VIEW v_orders AS SELECT * FROM orders WHERE open AND space = 1",
            "CREATE VIEW v_items AS SELECT * FROM items WHERE space IN (1, 2) AND n <> 3",
            "CREATE VIEW v_all AS SELECT id AS oid, price FROM orders",
            "CREATE VIEW v_some AS SELECT price, uid FROM orders WHERE open",
            "CREATE VIEW v_nested AS SELECT uid, id, price + 1 AS more FROM v_orders \
             WHERE price > 5",
            "CREATE VIEW v_deep AS SELECT uid AS who, id FROM v_nested WHERE id > 10",
        ] {
            s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for (sql, plan_has) in [
            (
                "SELECT u.name, o.* FROM v_users u LEFT JOIN v_orders o ON o.uid = u.id \
                 WHERE u.id = 5",
                "IndexNestedLoopJoin",
            ),
            (
                "SELECT i.*, o.price FROM v_orders o LEFT JOIN v_items i ON i.oid = o.id \
                 AND 100 / (i.n + 1) > 2 WHERE o.uid = 9",
                "IndexNestedLoopJoin",
            ),
            (
                "SELECT COUNT(*) FROM v_items i, v_users u, v_orders o \
                 WHERE i.oid = o.id AND o.uid = u.id AND 10 / u.id >= 0",
                "Join",
            ),
            (
                "SELECT d.id, a.price FROM v_deep d JOIN v_all a ON a.oid = d.id WHERE d.who = 9",
                "Join",
            ),
            (
                "SELECT more FROM v_nested WHERE uid = 7 AND 1 / id >= 0",
                "IndexScan",
            ),
            // A `Project` above the scan rules out an index join, with and without a boundary.
            (
                "SELECT o.price, u.name FROM v_some o JOIN v_users u ON o.uid = u.id",
                "Join",
            ),
            ("SELECT id FROM v_items WHERE id = 7", "IndexScan"),
            ("SELECT oid FROM v_all ORDER BY oid LIMIT 3", "limit"),
            (
                "SELECT id FROM v_users u WHERE EXISTS \
                 (SELECT 1 FROM v_orders o WHERE o.uid = u.id AND o.price > 3)",
                "Join",
            ),
            (
                "SELECT a.price FROM v_all a WHERE a.price > \
                 (SELECT AVG(price) FROM v_orders o WHERE o.id = a.oid)",
                "Join",
            ),
        ] {
            let mut rows = Vec::new();
            let mut plans = Vec::new();
            for on in [false, true] {
                s.set_view_boundaries(on);
                let explain = s.prepare(&format!("EXPLAIN {sql}")).unwrap();
                plans.push(query_rows(s.execute_prepared(&explain, &[]).unwrap()));
                assert!(!explain_logical(&mut s, sql).contains("Boundary"), "{sql}");
                rows.push(query_rows(s.execute(sql).unwrap()));
            }
            assert_eq!(plans[0], plans[1], "{sql}");
            assert!(
                format!("{:?}", plans[1])
                    .to_lowercase()
                    .contains(&plan_has.to_lowercase()),
                "{sql}: {:?}",
                plans[1]
            );
            assert_eq!(
                canonicalize_rows(&rows[0], false),
                canonicalize_rows(&rows[1], false),
                "{sql}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn explain_logical_shows_the_method_of_a_join() {
    let dir = std::env::temp_dir().join(format!("fdb_join_methods_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, k BIGINT NOT NULL);
         CREATE TABLE b (id BIGINT PRIMARY KEY, k BIGINT NOT NULL);
         CREATE INDEX a_k ON a (k)",
    )
    .unwrap();
    for (join, method) in [
        ("a JOIN b ON b.id = a.k", "look up right side"),
        ("a LEFT JOIN b ON b.k = a.k", "hash"),
        ("a LEFT JOIN b ON b.k < a.k", "nested loop"),
        (
            "a JOIN (SELECT k FROM b WHERE id = 1) b ON b.k = a.k",
            "look up left side",
        ),
    ] {
        let plan = explain_logical(&mut s, &format!("SELECT a.id, b.k FROM {join}"));
        let found = plan.split("method=").nth(1).unwrap_or(&plan);
        assert!(found.starts_with(method), "{join}\n{plan}");
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-9. How the plan joins, in the order of its operators: `hash`, or the table with the index.
fn join_methods(plan: &str) -> Vec<&str> {
    let joins = plan.lines().filter_map(|line| {
        if let Some((_, join)) = line.split_once("IndexNestedLoopJoin [") {
            let table = join.split_once("table=").unwrap().1;
            return Some(table.split(',').next().unwrap());
        }
        line.contains("HashJoin [").then_some("hash")
    });
    joins.collect()
}

#[test]
fn the_method_of_a_join_follows_its_cost() {
    let dir = std::env::temp_dir().join(format!("fdb_join_costs_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    // 20,000 customers with 2 orders each, but customer 0 has 20,000 more.
    s.execute_batch(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);
         CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, total BIGINT NOT NULL);
         CREATE TABLE lists (space BIGINT NOT NULL, id BIGINT NOT NULL, PRIMARY KEY (space, id));
         CREATE TABLE tasks (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, list BIGINT NOT NULL);
         CREATE TABLE one (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL);
         CREATE TABLE numbers (id BIGINT PRIMARY KEY);
         INSERT INTO numbers SELECT i FROM generate_series(0, 249999) AS g(i);
         INSERT INTO customers SELECT i, 'c' || i FROM generate_series(0, 19999) AS g(i);
         INSERT INTO orders SELECT i, CASE WHEN i < 20000 THEN 0 ELSE i % 20000 END, i % 100
             FROM generate_series(0, 59999) AS g(i);
         INSERT INTO lists SELECT i % 20, i FROM generate_series(0, 1999) AS g(i);
         INSERT INTO tasks SELECT i, i % 20, i % 2000 FROM generate_series(0, 19999) AS g(i);
         INSERT INTO one VALUES (1, 77);
         CREATE INDEX orders_customer ON orders (customer);
         CREATE INDEX tasks_list ON tasks (space, list);
         CREATE MATERIALIZED VIEW small AS SELECT id AS k FROM customers WHERE id < 100;
         CREATE MATERIALIZED VIEW large AS SELECT id AS k FROM customers WHERE id >= 0",
    )
    .unwrap();
    let customers = "customers c JOIN orders o ON o.customer = c.id";
    for (from, expected) in [
        // Everything on both sides.
        (customers.to_string(), vec!["hash"]),
        // One order.
        (format!("{customers} WHERE o.id = 5"), vec!["customers"]),
        // The index knows how many orders the two customers have.
        (
            format!("{customers} WHERE o.customer = 5 AND c.name <> ''"),
            vec!["customers"],
        ),
        (
            format!("{customers} WHERE o.customer = 0 AND c.name <> ''"),
            vec!["hash"],
        ),
        // The filter also holds for the orders, which are then the smaller work.
        (format!("{customers} WHERE c.id = 5"), vec!["customers"]),
        // A key of two columns.
        (
            "tasks t JOIN lists l ON l.space = t.space AND l.id = t.list".into(),
            vec!["hash"],
        ),
        (
            "tasks t JOIN lists l ON l.space = t.space AND l.id = t.list WHERE t.id = 7".into(),
            vec!["lists"],
        ),
        // Rows of a view.
        (
            "small v JOIN customers c ON c.id = v.k".into(),
            vec!["customers"],
        ),
        (
            "large v JOIN customers c ON c.id = v.k".into(),
            vec!["hash"],
        ),
        // Only the first orders are needed.
        (
            "orders o LEFT JOIN customers c ON c.id = o.customer".into(),
            vec!["hash"],
        ),
        (
            "one JOIN customers c ON c.id = one.customer JOIN orders o ON o.customer = c.id".into(),
            vec!["customers", "orders"],
        ),
    ] {
        let sql = format!("SELECT * FROM {from}");
        let plan = s.prepare(&sql).unwrap().plan().explain();
        assert_eq!(join_methods(&plan), expected, "{sql}\n{plan}");
        assert_opt_equiv(&mut s, &sql, false);
    }
    // With a limit, only the first orders have to be looked up. `EXPLAIN` shows it.
    let all = "SELECT * FROM orders o LEFT JOIN customers c ON c.id = o.customer";
    let cost = |sql: &str| -> f64 {
        let plan = s.prepare(sql).unwrap().plan().explain();
        let cost = plan.split("look_up_right_cost=").nth(1).expect(&plan);
        cost[..cost.find(']').unwrap()].parse().unwrap()
    };
    assert!(cost(&format!("{all} LIMIT 10")) * 4.0 < cost(all));
    // Building a hash table of a large table is more work than two batches of lookups.
    let numbers = "SELECT * FROM orders o LEFT JOIN numbers n ON n.id = o.customer";
    let method = |sql: &str| {
        let plan = s.prepare(sql).unwrap().plan().explain();
        join_methods(&plan)
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>()
    };
    assert_eq!(method(numbers), ["hash"]);
    assert_eq!(method(&format!("{numbers} LIMIT 10")), ["numbers"]);
    // Maybe no order passes, and then all are looked up.
    let without = format!("{numbers} WHERE n.id IS NULL LIMIT 10");
    assert_eq!(method(&without), ["hash"]);
    // Also if they are sorted first, but not if that needs the customers.
    let sorted = |by: &str| cost(&format!("{all} ORDER BY {by} LIMIT 10"));
    assert!(sorted("o.total") * 4.0 < cost(all));
    assert_eq!(sorted("c.name, o.total"), cost(all));
    // A subquery that is stored is computed completely.
    let stored = format!("WITH j AS MATERIALIZED ({all}) SELECT * FROM j");
    assert_eq!(cost(&format!("{stored} LIMIT 10")), cost(&stored));
    // Maybe no row passes the condition, and then all orders are looked up for the first ten.
    let conditions = [
        format!("{all} WHERE c.id IS NULL"),
        "SELECT * FROM orders o
         WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer)"
            .into(),
    ];
    for condition in &conditions {
        let first = cost(&format!("{condition} LIMIT 10"));
        assert!(
            first > 1.5 * cost(&format!("{all} LIMIT 10")),
            "{condition}"
        );
        assert!(first < cost(condition), "{condition}");
    }
    for condition in &conditions {
        assert_opt_equiv(&mut s, &format!("{condition} LIMIT 10"), false);
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_recursive_step_looks_up_few_rows_before_it_joins_whole_tables() {
    // PL-19. Joining all edges with their nodes before the recursion only pays off for many rows.
    let dir = std::env::temp_dir().join(format!("fdb_step_lookups_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE nodes (id BIGINT PRIMARY KEY, kind BIGINT NOT NULL);
         CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL);
         INSERT INTO nodes SELECT i, i % 10 FROM generate_series(0, 4999) AS g(i);
         INSERT INTO edges SELECT i % 5000, (i * 7 + 1) % 5000 FROM generate_series(0, 19999) AS g(i);
         CREATE INDEX edges_src ON edges (src)",
    )
    .unwrap();
    let step = |start: &str| {
        format!(
            "WITH RECURSIVE r(v) AS ({start} UNION SELECT e.dst FROM r JOIN edges e ON e.src = r.v \
             JOIN nodes n ON n.id = e.dst WHERE n.kind IN (1, 2, 3)) SELECT * FROM r"
        )
    };
    let one = step("SELECT CAST(17 AS BIGINT)");
    let many = step("SELECT id FROM nodes");
    let plan = s.prepare(&one).unwrap().plan().explain();
    assert!(
        plan.contains("AdaptiveIndexVariant #0 [tables=[edges, nodes]"),
        "{plan}"
    );
    let plan = s.prepare(&many).unwrap().plan().explain();
    assert!(!plan.contains("AdaptiveIndexVariant"), "{plan}");
    for sql in [&one, &many] {
        assert_opt_equiv(&mut s, sql, false);
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The join of an anchor gets a new node when it is ordered. The step of the other member is
/// ordered after that, and depends on how many rows the anchors have.
#[test]
fn recursive_tables_that_use_each_other_can_start_with_a_join() {
    let dir = temp_dir("mutual_anchor_join");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE a (x BIGINT NOT NULL);
         CREATE TABLE b (y BIGINT NOT NULL);
         CREATE TABLE e (src BIGINT NOT NULL, dst BIGINT NOT NULL);
         INSERT INTO a VALUES (1), (2), (3);
         INSERT INTO b SELECT i FROM generate_series(2, 9) AS g(i);
         INSERT INTO e SELECT i, i + 1 FROM generate_series(1, 20) AS g(i);
         CREATE INDEX e_src ON e (src)",
    )
    .unwrap();
    let step = "r1(v, w) AS (SELECT e.dst, r2.w FROM r2 JOIN e ON e.src = r2.v)";
    for anchor in ["a JOIN b ON a.x = b.y", "b JOIN a ON a.x = b.y"] {
        let start =
            format!("r2(v, w) AS (SELECT a.x, b.y FROM {anchor} UNION SELECT v, w FROM r1)");
        for members in [format!("{step}, {start}"), format!("{start}, {step}")] {
            for result in ["r1", "r2"] {
                let sql = format!("WITH RECURSIVE {members} SELECT v, w FROM {result}");
                let rows = assert_opt_equiv(&mut s, &sql, false);
                // From 2 and from 3 up to 21.
                let starts = if result == "r2" { 2 } else { 0 };
                assert_eq!(rows.len(), 19 + 18 + starts, "{sql}");
            }
        }
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A join that looks up rows stops after those that a `LIMIT` needs, and the planner knows it.
#[test]
fn a_join_looks_up_only_what_a_limit_needs() {
    let dir = temp_dir("limited_lookups");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    // Customer 0 has 500 orders, those from 100 on have about 4 each. Each order has 3 items.
    s.execute_batch(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);
         CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL);
         CREATE TABLE items (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, product BIGINT NOT NULL);
         INSERT INTO customers SELECT i, 'c' || i FROM generate_series(0, 4999) AS g(i);
         INSERT INTO orders SELECT i, CASE WHEN i % 40 = 0 THEN 0 ELSE 100 + i % 4900 END
             FROM generate_series(0, 19999) AS g(i);
         INSERT INTO items SELECT i, i % 20000, i % 50 FROM generate_series(0, 59999) AS g(i);
         CREATE INDEX orders_customer ON orders (customer);
         CREATE INDEX items_order ON items (order_id)",
    )
    .unwrap();
    let items = "SELECT i.id FROM orders o JOIN items i ON i.order_id = o.id";
    let of_customer = "SELECT o.id, c.name FROM customers c JOIN orders o ON o.customer = c.id";
    // For each query, the table that is looked up and how many rows are read at most.
    for (sql, expected) in [
        // The index finds the orders.
        (
            format!("{items} WHERE o.customer BETWEEN 100 AND 109"),
            Some(("items", 100)),
        ),
        // A scan finds them, in parts.
        (
            format!("{items} WHERE o.customer = 0"),
            Some(("items", 5_000)),
        ),
        // A part of the first join is enough too.
        (
            "SELECT i.id, c.name FROM customers c JOIN orders o ON o.customer = c.id
             JOIN items i ON i.order_id = o.id WHERE c.id BETWEEN 100 AND 250"
                .into(),
            Some(("items", 800)),
        ),
        // One customer has all of them.
        (
            format!("{of_customer} WHERE c.id = 0"),
            Some(("orders", 50)),
        ),
        // Here, nobody knows how many are needed.
        (
            format!("{items} WHERE o.customer = 0 AND i.product + o.customer < 10"),
            None,
        ),
        (
            "SELECT o.id FROM orders o WHERE o.customer BETWEEN 100 AND 250
             AND EXISTS (SELECT 1 FROM items i WHERE i.order_id = o.id)"
                .into(),
            None,
        ),
    ] {
        let every: BTreeSet<String> = (assert_opt_equiv(&mut s, &sql, false).iter())
            .map(|row| format!("{row:?}"))
            .collect();
        assert!(every.len() > 100, "{sql}: {}", every.len());
        for (rows, sql) in [
            (20, format!("{sql} LIMIT 20")),
            (20, format!("{sql} LIMIT 20 OFFSET 5")),
            (every.len(), format!("{sql} LIMIT 100000")),
            (every.len() - 7, format!("{sql} LIMIT 100000 OFFSET 7")),
        ] {
            let plan = s.prepare(&sql).unwrap();
            let found = query_rows(s.execute_prepared(&plan, &[]).unwrap());
            let scanned = s.last_exec_stats().rows_scanned;
            let plan = plan.plan().explain();
            let found: BTreeSet<String> = found.iter().map(|row| format!("{row:?}")).collect();
            assert_eq!(found.len(), rows, "{sql}\n{plan}");
            assert!(found.is_subset(&every), "{sql}\n{plan}");
            if let (20, Some((table, most))) = (rows, expected) {
                assert!(join_methods(&plan).contains(&table), "{sql}\n{plan}");
                assert!(scanned < most, "{sql}: {scanned}\n{plan}");
            }
        }
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-12: filters are tried on sampled rows, and an index knows the values that are too rare for them.
#[test]
fn filters_are_estimated_from_sampled_rows() {
    let dir = temp_dir("filter_shares");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    let schema = "CREATE TABLE people (id BIGINT PRIMARY KEY, country BIGINT NOT NULL,
                                       language BIGINT NOT NULL, name VARCHAR, rare BIGINT NOT NULL);
         CREATE TABLE countries (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);
         CREATE INDEX people_rare ON people (rare);";
    s.execute_batch(schema).unwrap();
    let of_circuit = |s: &mut SqlSession| {
        let sql = "EXPLAIN DBSP SELECT p.id FROM people p JOIN countries c ON c.id = p.country
                   WHERE p.language <> 3 AND c.name LIKE 'c1%'";
        format!("{:?}", s.execute(sql).unwrap())
    };
    let empty_circuit = of_circuit(&mut s);
    // 20,000 people. Half live in country 0, and each country has its own language. Every fifth has
    // no name. One has the rare value 1.
    s.execute_batch(
        "INSERT INTO people
             SELECT i, CASE WHEN i % 2 = 0 THEN 0 ELSE i % 20 END,
                    CASE WHEN i % 2 = 0 THEN 0 ELSE i % 20 END + 100,
                    CASE WHEN i % 5 = 0 THEN NULL ELSE 'n' || (i % 100) END,
                    CASE WHEN i = 7777 THEN 1 ELSE 0 END
             FROM generate_series(1, 20000) AS g(i);
         INSERT INTO countries SELECT i, 'c' || i FROM generate_series(0, 19) AS g(i);",
    )
    .unwrap();
    db.refresh_statistics(db.table_id("people").unwrap())
        .unwrap();
    for (filter, share) in [
        ("p.country = 0", 0.5),
        ("p.country <> 0", 0.5),
        // These belong together. Independent, they would be a quarter.
        ("p.country = 0 AND p.language = 100", 0.5),
        ("p.name IS NULL", 0.2),
        ("p.name LIKE 'n1%'", 0.09),
        ("p.id < 5000", 0.25),
        ("p.country IN (0, 1, 3)", 0.6),
        // Never both. The table may still have a few.
        ("p.country = 0 AND p.language = 101", 0.0),
        // Only the index knows that there is one.
        ("p.rare = 1", 0.0),
    ] {
        let sql = format!(
            "SELECT p.id FROM people p JOIN countries c ON c.id = p.country WHERE {filter}"
        );
        let plan = explain_logical(&mut s, &sql);
        let found = est_of(&plan, "table=people") / 20_000.0;
        assert!((found - share).abs() < 0.08, "{filter}: {found}\n{plan}");
        assert_opt_equiv(&mut s, &sql, false);
        if filter.contains("rare") {
            assert!(found * 20_000.0 < 3.0, "{plan}");
        }
    }
    assert_eq!(of_circuit(&mut s), empty_circuit);

    // A filter that fails for some rows is not tried. The statement can be prepared, and fails or
    // not as without an estimate.
    let failing = "SELECT p.id FROM people p JOIN countries c ON c.id = p.country
                   WHERE 10 / (p.rare - 1) < 0 AND p.id < $1";
    let failing = s.prepare(failing).unwrap();
    s.execute_prepared(&failing, &[Value::Int64(7777)]).unwrap();
    let error = s.execute_prepared(&failing, &[Value::Int64(8000)]);
    let error = error.unwrap_err().to_string();
    assert!(error.contains("division by zero"), "{error}");

    // All filters of a query are answered from one sample.
    let before = db.stats().statistics;
    assert!(before.sampled_bytes > 1000, "{before:?}");
    assert!(before.samples_by_statements <= 3, "{before:?}");
    drop((failing, s, db));
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-15: few leaves are sampled, and hardly any of the newest rows are on them. But the values of a
/// column that rises with the rows say how many are behind a certain one.
#[test]
fn the_newest_rows_are_estimated() {
    const ROWS: i64 = 50_000;
    let dir = temp_dir("newest_rows");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    for temporary in ["", "TEMP"] {
        // Ten ticks for each event, up to 100 events out of order. Only the newest 100 are open.
        let schema = format!(
            "CREATE {temporary} TABLE events (id BIGINT PRIMARY KEY, at BIGINT NOT NULL,
                                              user_id BIGINT NOT NULL, open BIGINT NOT NULL);
             CREATE {temporary} TABLE users (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);
             INSERT INTO events
                 SELECT i, i * 10 + i * 7919 % 1000, i * 31 % 2000,
                        CASE WHEN i > {ROWS} - 100 THEN 1 ELSE 0 END
                 FROM generate_series(1, {ROWS}) AS g(i);
             INSERT INTO users SELECT i, 'u' || i FROM generate_series(0, 1999) AS g(i);"
        );
        s.execute_batch(&schema).unwrap();
        let join = "SELECT e.id FROM events e JOIN users u ON u.id = e.user_id WHERE";
        let mut expect = |filter: &str, params: &[i64], from: f64, to: f64| {
            let sql = format!("EXPLAIN LOGICAL {join} {filter}");
            let params: Vec<_> = params.iter().map(|&n| Value::Int64(n)).collect();
            let lines = query_rows(s.execute_params(&sql, &params).unwrap());
            let lines = lines.iter().map(|row| match &row[0] {
                Value::VarChar(line) => line.as_str(),
                other => panic!("{other:?}"),
            });
            let plan = lines.collect::<Vec<_>>().join("\n");
            let found = est_of(&plan, "table=events");
            assert!(
                (from..=to).contains(&found),
                "{filter} {params:?}: {found}\n{plan}"
            );
        };
        for newest in [20, 150, 1500, 6000] {
            let from = (ROWS - newest) * 10 + 500;
            let (low, high) = (newest as f64 * 0.85 - 30.0, newest as f64 * 1.15 + 30.0);
            expect(&format!("e.at > {from}"), &[], low, high);
            expect(&format!("{from} <= e.at"), &[], low, high);
            expect("e.at > $1", &[from], low, high);
            expect("e.at > $1 - 1000", &[from + 1000], low, high);
            expect("e.at BETWEEN $1 AND $2", &[from, ROWS * 20], low, high);
            // The size of the table is an estimate as well.
            let others = (ROWS - newest) as f64;
            expect("e.at <= $1", &[from], others * 0.9, others * 1.1);
        }
        // Both columns say the same. Independent, they would be a hundredth.
        let newest = (ROWS - 5000, (ROWS - 5000) * 10);
        let both = format!("e.id > {} AND e.at > {}", newest.0, newest.1);
        expect(&both, &[], 4300.0, 5700.0);
        // Nothing is so new.
        expect("e.at > $1", &[ROWS * 20], 0.0, 1.0);
        // The last leaf does not count for other columns, or each fifth event would be open.
        expect("e.open = 1", &[], 0.0, 60.0);
        expect("e.at > $1 AND e.open = 0", &[ROWS * 5], 20_000.0, 30_000.0);

        // The newest 20 are looked up, and the newest 6,000 are not.
        for (newest, looks_up) in [(20, true), (6000, false)] {
            let sql = format!("{join} e.at > {}", (ROWS - newest) * 10 + 500);
            let plan = s.prepare(&sql).unwrap().plan().explain();
            assert_eq!(plan.contains("IndexNestedLoopJoin"), looks_up, "{plan}");
            assert_opt_equiv(&mut s, &sql, false);
        }
        s.execute_batch("DROP TABLE events; DROP TABLE users")
            .unwrap();
    }
    drop((s, db));
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-17: the events of a session were written together, so each leaf has all events of most of its
/// sessions. An update puts rows in other places of their leaf, which changes nothing.
#[test]
fn groups_of_rows_that_lie_together_are_estimated() {
    let dir = temp_dir("lie_together");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, session BIGINT NOT NULL, day VARCHAR NOT NULL,
                              seen BIGINT NOT NULL);
         CREATE TABLE sessions (id BIGINT PRIMARY KEY, device VARCHAR NOT NULL);
         INSERT INTO events SELECT i, i / 4, 'day ' || (i / 2000), 0 FROM generate_series(0, 59999) AS g(i);
         INSERT INTO sessions SELECT i, 'd' || i FROM generate_series(0, 59999) AS g(i);",
    )
    .unwrap();
    let events = db.table_id("events").unwrap();
    let join = "SELECT s.device, e.n FROM (SELECT session, COUNT(*) AS n FROM events GROUP BY session) AS e
                JOIN sessions s ON s.id = e.session";
    let days =
        "SELECT d.day, d.n, s.device FROM (SELECT day, COUNT(*) AS n FROM events GROUP BY day) AS d
                JOIN sessions s ON s.id = d.n";
    for change in ["", "UPDATE events SET seen = 1 WHERE id % 10 = 3"] {
        if !change.is_empty() {
            s.execute(change).unwrap();
        }
        db.refresh_statistics(events).unwrap();
        // 15,000 sessions, which are not looked up one by one.
        let plan = explain_logical(&mut s, join);
        let groups = est_of(&plan, "Aggregate");
        assert!(
            (12_000.0..18_000.0).contains(&groups),
            "{change}: {groups}\n{plan}"
        );
        let physical = s.prepare(join).unwrap().plan().explain();
        assert!(!physical.contains("IndexNestedLoopJoin"), "{physical}");
        // 30 days. Each one fills several leaves, so they are too few, but not hundreds.
        let plan = explain_logical(&mut s, days);
        let groups = est_of(&plan, "Aggregate");
        assert!((5.0..40.0).contains(&groups), "{change}: {groups}\n{plan}");
        assert_opt_equiv(&mut s, join, false);
    }
    drop((s, db));
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-18: a view with one row for each user has as many users as rows. So only those of a rare country are
/// expected in a join over it, and not all events.
#[test]
fn a_join_over_the_key_of_a_view_keeps_the_filters_of_others() {
    let dir = temp_dir("view_keys");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, country VARCHAR NOT NULL);
         CREATE TABLE events (id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL);
         CREATE INDEX events_user ON events (user_id);
         INSERT INTO users SELECT i, CASE WHEN i % 1000 = 0 THEN 'XK' ELSE 'DE' END FROM generate_series(0, 19999) AS g(i);
         INSERT INTO events SELECT i, i % 20000 FROM generate_series(0, 59999) AS g(i);
         CREATE MATERIALIZED VIEW per_user AS SELECT user_id, COUNT(*) AS n FROM events GROUP BY user_id;
         CREATE MATERIALIZED VIEW per_number AS SELECT 2 * user_id AS twice, COUNT(*) AS n FROM events GROUP BY 2 * user_id;
         CREATE MATERIALIZED VIEW late AS SELECT id, user_id FROM events WHERE id >= 30000;",
    )
    .unwrap();
    for table in ["users", "events"] {
        db.refresh_statistics(db.table_id(table).unwrap()).unwrap();
    }
    let rare = "WHERE u.country = 'XK'";
    for (sql, rows) in [
        (
            format!(
                "SELECT u.id, v.n, e.id FROM users u JOIN per_user v ON v.user_id = u.id
                 JOIN events e ON e.user_id = v.user_id {rare}"
            ),
            60,
        ),
        // Calculated values are in no table, but these are unique too.
        (
            format!(
                "SELECT u.id, v.n FROM users u JOIN per_number v ON v.twice = u.id
                 JOIN events e ON e.user_id = v.twice {rare}"
            ),
            60,
        ),
        // Not unique, but the events know how many users there are.
        (
            format!("SELECT u.id, v.id FROM users u JOIN late v ON v.user_id = u.id {rare}"),
            30,
        ),
    ] {
        let plan = explain_logical(&mut s, &sql);
        let expected = est_of(&plan, "Join");
        // A sample does not tell exactly how rare the country is.
        let all = rows as f64 * 1000.0;
        assert!(expected < all / 50.0, "{expected} of {rows}\n{plan}");
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::ViewKeys));
        let before = est_of(&explain_logical(&mut s, &sql), "Join");
        db.switch_off_for_tests(None);
        println!("{rows}: {expected}, before {before}");
        assert_eq!(assert_opt_equiv(&mut s, &sql, false).len(), rows);
    }
    drop((s, db));
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-9: the first rows of a left join or of `UNION ALL` need no other rows of its inputs than their
/// first ones.
#[test]
fn a_limit_moves_below_left_joins_and_into_unions() {
    let dir = temp_dir("limit_below");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            "CREATE TABLE u (id BIGINT PRIMARY KEY, a BIGINT, name VARCHAR)",
            "INSERT INTO t SELECT n, n % 10, NULLIF(n % 7, 3) FROM generate_series(1, 300) AS g(n)",
            // Each `a` below 8 has two rows in `u`.
            "INSERT INTO u SELECT n, n % 8, 'n' || (n % 5) FROM generate_series(1, 16) AS g(n)",
            "CREATE VIEW v AS SELECT t.id, t.a + 1 AS next, t.b, u.name FROM t LEFT JOIN u ON u.a = t.a",
        ] {
            s.execute(sql).unwrap();
        }
        // The number of `TopK` in the plan. One is always there.
        for (sql, count) in [
            (
                "SELECT t.id, u.id FROM t LEFT JOIN u ON u.a = t.a ORDER BY t.b, t.id, u.id LIMIT 7",
                1,
            ),
            (
                "SELECT t.id FROM t LEFT JOIN u ON u.a = t.a ORDER BY t.b, t.id LIMIT 7",
                2,
            ),
            (
                "SELECT t.id FROM t LEFT JOIN u ON u.a = t.a ORDER BY t.b, t.id LIMIT 7 OFFSET 30",
                2,
            ),
            (
                "SELECT t.id FROM u RIGHT JOIN t ON u.a = t.a ORDER BY t.b DESC, t.id LIMIT 7",
                2,
            ),
            ("SELECT id, next FROM v ORDER BY next DESC, id LIMIT 9", 2),
            // The subquery reads the rows of the view too, so its join stays as it is.
            (
                "SELECT id, (SELECT MAX(u.id) FROM u WHERE u.a = v.next) FROM v ORDER BY next, id LIMIT 9",
                2,
            ),
            (
                "SELECT id FROM v WHERE name = 'n1' ORDER BY next, id LIMIT 9",
                1,
            ),
            (
                "SELECT id FROM v WHERE name IS NULL ORDER BY next, id LIMIT 9",
                1,
            ),
            (
                "SELECT t.id FROM t JOIN u ON u.a = t.a ORDER BY t.b, t.id LIMIT 7",
                1,
            ),
            (
                "SELECT t.id FROM t FULL JOIN u ON u.a = t.a ORDER BY t.b, t.id LIMIT 7",
                1,
            ),
            (
                "SELECT id, a FROM t UNION ALL SELECT id, a FROM u ORDER BY a, id LIMIT 6 OFFSET 2",
                3,
            ),
            (
                "SELECT id, a FROM t UNION SELECT id, a FROM u ORDER BY a, id LIMIT 6",
                1,
            ),
            (
                "SELECT id, a FROM t EXCEPT SELECT id, a FROM u ORDER BY a, id LIMIT 6",
                1,
            ),
            (
                "SELECT id, next FROM v UNION ALL SELECT id, a FROM u ORDER BY next, id LIMIT 6",
                4,
            ),
        ] {
            let plan = explain_logical(&mut s, sql);
            assert_eq!(plan.matches(": TopK [").count(), count, "{sql}\n{plan}");
            let plain = s.prepare_unoptimized(sql).unwrap();
            let expected = query_rows(s.execute_prepared(&plain, &[]).unwrap());
            assert!(!expected.is_empty(), "{sql}");
            assert_eq!(query_rows(s.execute(sql).unwrap()), expected, "{sql}");
        }

        // Limits that are only known when the query runs, also the wrong ones.
        let sql =
            "SELECT t.id FROM t LEFT JOIN u ON u.a = t.a ORDER BY t.b, t.id LIMIT $1 OFFSET $2";
        assert_eq!(
            explain_logical(&mut s, sql).matches(": TopK [").count(),
            2,
            "{sql}"
        );
        let (query, plain) = (s.prepare(sql).unwrap(), s.prepare_unoptimized(sql).unwrap());
        let outcome = |result: fdb::Result<SqlResult>| match result {
            Ok(rows) => Ok(query_rows(rows)),
            Err(error) => Err(error.to_string()),
        };
        let n = Value::Int64;
        for params in [
            [n(7), n(0)],
            [n(7), n(30)],
            [n(0), n(5)],
            [n(i64::MAX), n(500)],
            [n(3), n(i64::MAX)],
            [n(i64::MAX), n(i64::MAX)],
            [n(-1), n(5)],
            [n(5), n(-1)],
            [Value::Null, n(1)],
            [n(1), Value::Null],
            [Value::UInt64(4), Value::Int32(2)],
            [Value::Float64(2.5), n(0)],
            [Value::VarChar("3".into()), n(1)],
            [Value::VarChar("x".into()), n(1)],
        ] {
            let found = outcome(s.execute_prepared(&query, &params));
            assert_eq!(
                found,
                outcome(s.execute_prepared(&plain, &params)),
                "{params:?}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-6: the first rows in the order of an index are read through it, forwards or backwards. The
/// rest of the order is sorted, and other tables are looked up.
#[test]
fn the_first_rows_are_read_in_the_order_of_an_index() {
    let dir = temp_dir("index_order");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, at BIGINT NOT NULL, b BIGINT, kind VARCHAR)",
            "CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR)",
            "INSERT INTO t SELECT n, n % 10, n * 7919 % 20011 / 3, NULLIF(n * 31 % 997, 5),
                CASE WHEN n % 4 = 0 THEN 'rare' ELSE 'usual' END FROM generate_series(1, 20000) AS g(n)",
            "INSERT INTO u SELECT n, 'n' || n FROM generate_series(0, 8) AS g(n)",
            "CREATE INDEX t_at ON t (at)",
            "CREATE INDEX t_space ON t (space, at)",
            "CREATE INDEX t_b ON t (b)",
            "CREATE VIEW v AS SELECT id, at + 1 AS next, 10 / (at + 1) AS part FROM t",
        ] {
            s.execute(sql).unwrap();
        }
        // What the plan says about the index and the order, or nothing if it sorts.
        for (sql, parts) in [
            (
                "SELECT id, at FROM t ORDER BY at DESC, id LIMIT 5",
                &["index=t_at", "backwards", "sorted_keys=1"][..],
            ),
            (
                "SELECT at FROM t ORDER BY at LIMIT 5",
                &["index=t_at", "sorted_keys=1"],
            ),
            (
                "SELECT id, at FROM t ORDER BY at, id DESC LIMIT 5 OFFSET 11",
                &["index=t_at", "sorted_keys=1"],
            ),
            (
                "SELECT id FROM t WHERE space = 3 ORDER BY at DESC, id LIMIT 5",
                &["index=t_space", "backwards"],
            ),
            (
                "SELECT id FROM t WHERE space = 3 ORDER BY space, at DESC, id LIMIT 5",
                &["index=t_space", "sorted_keys=2"],
            ),
            (
                "SELECT id FROM t WHERE space IN (3, 4, 3) ORDER BY at DESC, id LIMIT 5",
                &["index=t_space", "merged, backwards"],
            ),
            (
                "SELECT id FROM t WHERE space IN (3, 4) ORDER BY space DESC, at DESC, id LIMIT 5",
                &["index=t_space", "sorted_keys=2"],
            ),
            (
                "SELECT id FROM t WHERE kind = 'rare' ORDER BY at, id LIMIT 5",
                &["index=t_at"],
            ),
            (
                "SELECT id FROM t WHERE at > 500 ORDER BY at, id LIMIT 5",
                &["index=t_at"],
            ),
            ("SELECT id, b FROM t ORDER BY b, id LIMIT 5", &["index=t_b"]),
            (
                "SELECT id, b FROM t ORDER BY b DESC, id LIMIT 40",
                &["index=t_b", "backwards"],
            ),
            (
                "SELECT id, part FROM v ORDER BY next DESC, id LIMIT 5",
                &["index=t_at", "backwards"],
            ),
            (
                "SELECT t.id, u.name FROM t JOIN u ON u.id = t.space ORDER BY t.at, t.id LIMIT 5",
                &["index=t_at", "IndexNestedLoopJoin"],
            ),
            (
                "SELECT t.id, u.name FROM u JOIN t ON u.id = t.space ORDER BY t.at, t.id LIMIT 5",
                &["index=t_at", "IndexNestedLoopJoin"],
            ),
            (
                "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.space) ORDER BY t.at DESC, t.id LIMIT 5",
                &["index=t_at", "IndexNestedLoopJoin"],
            ),
            (
                "SELECT t.id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.space) ORDER BY t.at, t.id LIMIT 5",
                &["index=t_at", "IndexNestedLoopJoin"],
            ),
            (
                "SELECT t.id, u.name FROM t LEFT JOIN u ON u.id = t.space ORDER BY t.at, t.id LIMIT 5",
                &["index=t_at"],
            ),
            // Other orders than the index has.
            (
                "SELECT id, b FROM t ORDER BY b NULLS FIRST, id LIMIT 5",
                &[],
            ),
            (
                "SELECT id, b FROM t ORDER BY b DESC NULLS LAST, id LIMIT 5",
                &[],
            ),
            (
                "SELECT id FROM t WHERE space IN (3, 4) ORDER BY space, at DESC, id LIMIT 5",
                &[],
            ),
            ("SELECT id FROM t ORDER BY 5 - at, id LIMIT 5", &[]),
            ("SELECT id FROM t ORDER BY kind, at, id LIMIT 5", &[]),
            // Nearly all rows, or conditions that can fail.
            ("SELECT id FROM t ORDER BY at, id LIMIT 15000", &[]),
            (
                "SELECT id FROM t WHERE 10 / (at + 1) = 0 ORDER BY at, id LIMIT 5",
                &[],
            ),
        ] {
            let plan = s.prepare(sql).unwrap().plan().explain();
            for part in parts {
                assert!(plan.contains(part), "{part}: {sql}\n{plan}");
            }
            assert_eq!(
                plan.contains("sorted_keys="),
                !parts.is_empty(),
                "{sql}\n{plan}"
            );
            let plain = s.prepare_unoptimized(sql).unwrap();
            let expected = query_rows(s.execute_prepared(&plain, &[]).unwrap());
            assert!(!expected.is_empty(), "{sql}");
            assert_eq!(query_rows(s.execute(sql).unwrap()), expected, "{sql}");
        }

        // The same plan has to do for all limits. After too many entries, the other one runs.
        for sql in [
            "SELECT id, at FROM t ORDER BY at DESC, id LIMIT $1 OFFSET $2",
            "SELECT t.id, u.name FROM t JOIN u ON u.id = t.space ORDER BY t.at, t.id LIMIT $1 OFFSET $2",
        ] {
            let (query, plain) = (s.prepare(sql).unwrap(), s.prepare_unoptimized(sql).unwrap());
            assert!(query.plan().explain().contains("sorted_keys=1"));
            let n = Value::Int64;
            for params in [
                [n(1), n(0)],
                [n(5), n(200)],
                [n(0), n(3)],
                [n(300), n(1000)],
                [n(30_000), n(0)],
                [n(5), n(17_990)],
                [n(i64::MAX), n(i64::MAX)],
                [n(-1), n(0)],
                [Value::Null, n(0)],
            ] {
                let mut run = |query| match s.execute_prepared(query, &params) {
                    Ok(rows) => Ok(query_rows(rows)),
                    Err(error) => Err(error.to_string()),
                };
                assert_eq!(run(&query), run(&plain), "{sql} {params:?}");
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-6: all rows that pass the filter are at the wrong end of the index. The planner cannot know
/// that, so reading in order gives up after its budget.
#[test]
fn reading_in_order_gives_up_if_it_needs_too_many_entries() {
    let dir = temp_dir("index_order_budget");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, at BIGINT NOT NULL, old BOOLEAN NOT NULL, space BIGINT)",
            "INSERT INTO t SELECT n, n * 7919 % 20011, n * 7919 % 20011 < 2000, n % 10 FROM generate_series(1, 20000) AS g(n)",
            "CREATE INDEX t_at ON t (at)",
        ] {
            s.execute(sql).unwrap();
        }
        let sql = "SELECT id, at FROM t WHERE old ORDER BY at DESC LIMIT 5";
        let explain = query_rows(s.execute(&format!("EXPLAIN ANALYZE {sql}")).unwrap());
        let explain = format!("{explain:?}");
        assert!(explain.contains("entries instead"), "{explain}");
        let plain = s.prepare_unoptimized(sql).unwrap();
        let expected = query_rows(s.execute_prepared(&plain, &[]).unwrap());
        assert_eq!(expected[0][1], Value::Int64(1999));
        assert_eq!(expected.len(), 5);
        let query = s.prepare(sql).unwrap();
        for _ in 0..3 {
            assert_eq!(
                query_rows(s.execute_prepared(&query, &[]).unwrap()),
                expected
            );
        }
        // Also in a transaction that has changed the rows, and next to another part of the query.
        s.execute("BEGIN").unwrap();
        s.execute("UPDATE t SET at = 50000 WHERE at = 1000")
            .unwrap();
        let rows = query_rows(s.execute_prepared(&query, &[]).unwrap());
        assert_eq!(rows[0][1], Value::Int64(50_000));
        assert_eq!(rows[1..], expected[..4]);
        s.execute("ROLLBACK").unwrap();
        let both = format!(
            "SELECT a.id FROM ({sql}) AS a JOIN ({}) AS b ON b.id = a.id ORDER BY a.at DESC",
            sql.replace("LIMIT 5", "LIMIT 3")
        );
        let ids = query_rows(s.execute(&both).unwrap());
        let expected: Vec<_> = expected[..3]
            .iter()
            .map(|row| vec![row[0].clone()])
            .collect();
        assert_eq!(ids, expected);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-7: `MIN` and `MAX` read one end of an index, and `DISTINCT` one row for each value.
#[test]
fn the_ends_and_the_values_of_an_index_are_read_without_the_others() {
    let dir = temp_dir("index_ends");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, at BIGINT NOT NULL, b BIGINT, kind VARCHAR, f DOUBLE)",
            // Every second `b` is `NULL`, and all of them in space 9.
            "INSERT INTO t SELECT n, n % 10, n * 7919 % 20011,
                CASE WHEN n % 2 = 0 OR n % 10 = 9 THEN NULL ELSE n * 31 % 997 END,
                CASE WHEN n % 4 = 0 THEN 'rare' WHEN n % 4 = 1 THEN NULL ELSE 'usual' END,
                CASE WHEN n % 3 = 0 THEN CAST('NaN' AS DOUBLE) WHEN n % 3 = 1 THEN CAST('-0.0' AS DOUBLE) ELSE 0.0 END
                FROM generate_series(1, 20000) AS g(n)",
            "CREATE INDEX t_at ON t (at)",
            "CREATE INDEX t_space ON t (space, at)",
            "CREATE INDEX t_b ON t (b)",
            "CREATE INDEX t_space_b ON t (space, b)",
            "CREATE INDEX t_kind ON t (kind, space)",
            "CREATE INDEX t_f ON t (f)",
            "CREATE TABLE none (id BIGINT PRIMARY KEY, a BIGINT)",
            "CREATE INDEX none_a ON none (a)",
            "CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR)",
            "INSERT INTO u VALUES (3, 'three'), (4, 'four')",
        ] {
            s.execute(sql).unwrap();
        }
        // How many scans read an index in order, and how many the first row of each group.
        for (sql, ends, groups) in [
            ("SELECT MIN(at) FROM t", 1, 0),
            ("SELECT MAX(at) AS last FROM t", 1, 0),
            ("SELECT MAX(at), MIN(at), MAX(b) FROM t", 3, 0),
            ("SELECT MIN(b) FROM t", 1, 0),
            ("SELECT MAX(b) FROM t WHERE b IS NOT NULL", 1, 0),
            ("SELECT MIN(at), MAX(at) FROM t WHERE space = 3", 2, 0),
            ("SELECT MAX(at) FROM t WHERE space IN (3, 4)", 1, 0),
            ("SELECT MAX(b) FROM t WHERE space = 3", 1, 0),
            ("SELECT MAX(at) + 1 FROM t WHERE at < 500", 1, 0),
            ("SELECT MIN(f), MAX(f) FROM t", 2, 0),
            (
                "SELECT (SELECT MAX(at) FROM t), (SELECT MIN(at) FROM t)",
                2,
                0,
            ),
            // No row at all, or only `NULL`.
            ("SELECT MAX(b), MIN(b) FROM t WHERE space = 9", 2, 0),
            // Something else is needed of all rows.
            ("SELECT MAX(at), COUNT(*) FROM t", 0, 0),
            ("SELECT MAX(at) FILTER (WHERE space = 1) FROM t", 0, 0),
            ("SELECT space, MAX(at) FROM t GROUP BY space", 0, 0),
            ("SELECT MAX(at), MAX(id + at) FROM t", 0, 0),
            ("SELECT DISTINCT space FROM t", 0, 1),
            ("SELECT DISTINCT kind FROM t", 0, 1),
            ("SELECT DISTINCT kind, space FROM t", 0, 1),
            ("SELECT kind FROM t GROUP BY kind", 0, 1),
            ("SELECT DISTINCT space FROM t WHERE kind = 'rare'", 0, 1),
            ("SELECT DISTINCT space IS NULL FROM t", 0, 1),
            ("SELECT DISTINCT f FROM t", 0, 1),
            (
                "SELECT COUNT(*) FROM (SELECT DISTINCT space FROM t) AS s",
                0,
                1,
            ),
            // Too many values, or a column that no index has.
            ("SELECT DISTINCT at FROM t", 0, 0),
            ("SELECT DISTINCT space FROM t WHERE id > 5", 0, 0),
        ] {
            let plan = s.prepare(sql).unwrap().plan().explain();
            assert_eq!(plan.matches("sorted_keys=").count(), ends, "{sql}\n{plan}");
            assert_eq!(
                plan.matches("first of each group=").count(),
                groups,
                "{sql}\n{plan}"
            );
            let plain = s.prepare_unoptimized(sql).unwrap();
            let sorted = |rows: SqlResult| {
                let mut rows: Vec<_> = query_rows(rows)
                    .iter()
                    .map(|row| format!("{row:?}"))
                    .collect();
                rows.sort();
                rows
            };
            let expected = sorted(s.execute_prepared(&plain, &[]).unwrap());
            assert!(!expected.is_empty(), "{sql}");
            assert_eq!(sorted(s.execute(sql).unwrap()), expected, "{sql}");
        }
        let empty = query_rows(s.execute("SELECT MIN(a), MAX(a) FROM none").unwrap());
        assert_eq!(empty, [[Value::Null, Value::Null]]);

        // Most entries belong to rows that are gone.
        s.execute("DELETE FROM t WHERE at > 100 AND space <> 4")
            .unwrap();
        for (sql, expected) in [
            (
                "SELECT DISTINCT space FROM t WHERE space > 3 AND space < 5",
                vec![vec![Value::Int64(4)]],
            ),
            (
                "SELECT MIN(space) FROM t WHERE at > 100",
                vec![vec![Value::Int64(4)]],
            ),
        ] {
            assert_eq!(query_rows(s.execute(sql).unwrap()), expected, "{sql}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-6 and PL-7: an index orders the values of each type that it can have as `ORDER BY`, `MIN` and `MAX` do, also
/// `NULL`, `NaN`, -0.0 and zero bytes.
#[test]
fn an_index_has_the_order_of_every_type() {
    let dir = temp_dir("index_order_types");
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let types = [
            "BOOLEAN",
            "INTEGER",
            "BIGINT",
            "BIGINT UNSIGNED",
            "REAL",
            "DOUBLE",
            "VARCHAR",
            "BYTEA",
            "TIMESTAMP",
        ];
        let columns: Vec<_> = (types.iter().enumerate())
            .map(|(i, name)| format!("c{i} {name}"))
            .collect();
        s.execute(&format!(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, {})",
            columns.join(", ")
        ))
        .unwrap();
        // A few special values of each type at both ends, and many others.
        let ends = [
            "FALSE, -2147483648, -9223372036854775807, 0, CAST('-Infinity' AS REAL), CAST('-Infinity' AS DOUBLE), '', CAST('' AS BYTEA), TIMESTAMP '1960-01-01 00:00:00'",
            "TRUE, 2147483647, 9223372036854775807, 18446744073709551615, CAST('NaN' AS REAL), CAST('NaN' AS DOUBLE), 'é', CAST('zz' AS BYTEA), TIMESTAMP '2100-01-01 00:00:00'",
            "FALSE, 0, 0, 1, CAST('-0.0' AS REAL), CAST('-0.0' AS DOUBLE), 'a', CAST('a' AS BYTEA), TIMESTAMP '1970-01-01 00:00:00'",
            "TRUE, 1, 1, 2, CAST(0 AS REAL), CAST(0 AS DOUBLE), 'a\0b', CAST('ab' AS BYTEA), TIMESTAMP '1970-01-01 00:00:01'",
            "TRUE, -1, -1, 3, CAST('Infinity' AS REAL), CAST('Infinity' AS DOUBLE), 'a\0', CAST('b' AS BYTEA), TIMESTAMP '1969-12-31 23:59:59'",
            "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL",
        ];
        for (i, values) in ends.iter().enumerate() {
            let sql = format!(
                "INSERT INTO t VALUES ({i}, {values}), ({}, {values})",
                i + 100_000
            );
            s.execute(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        s.execute(
            "INSERT INTO t SELECT n, n % 3 = 0, n % 700 - 350, n * 7 % 5000 - 2500, n, CAST(n % 900 AS REAL) / 8 - 50, CAST(n % 900 AS DOUBLE) / 8 - 50,
                'x' || (n % 800), CAST('x' || (n % 800) AS BYTEA), TIMESTAMP '2020-01-01 00:00:00'
             FROM generate_series(1000, 9000) AS g(n)",
        )
        .unwrap();
        for i in 0..types.len() {
            s.execute(&format!("CREATE INDEX i{i} ON t (c{i})"))
                .unwrap();
        }
        let mut read = 0;
        for (i, name) in types.iter().enumerate() {
            for sql in [
                format!("SELECT c{i}, id FROM t ORDER BY c{i}, id LIMIT 9"),
                format!("SELECT c{i}, id FROM t ORDER BY c{i} DESC, id LIMIT 14"),
                format!("SELECT c{i} FROM t WHERE c{i} IS NOT NULL ORDER BY c{i} DESC LIMIT 14"),
                format!("SELECT c{i} FROM t WHERE c{i} IS NULL ORDER BY c{i} LIMIT 14"),
                format!("SELECT MIN(c{i}), MAX(c{i}) FROM t"),
            ] {
                let plain = match s.prepare_unoptimized(&sql) {
                    Ok(plain) => plain,
                    // There is no `MIN` for some types.
                    Err(_) if sql.contains("MIN") => continue,
                    Err(error) => panic!("{name}: {sql}: {error}"),
                };
                let expected = query_rows(s.execute_prepared(&plain, &[]).unwrap());
                let query = s.prepare(&sql).unwrap();
                read += usize::from(query.plan().explain().contains("sorted_keys="));
                let found = query_rows(s.execute_prepared(&query, &[]).unwrap());
                // `==` does not tell 0.0 from -0.0.
                assert_eq!(
                    format!("{found:?}"),
                    format!("{expected:?}"),
                    "{name}: {sql}"
                );
            }
        }
        assert!(read >= 30, "{read} queries read an index in order");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Views leave out unused joins too, but only if the query itself proves that they find at most one
/// row. The removed tables still belong to the view.
#[test]
fn a_view_leaves_out_left_joins_that_nobody_needs() {
    let dir = temp_dir("unused_view_joins");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config.clone()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, u BIGINT);
         CREATE TABLE u (id BIGINT PRIMARY KEY, kind BIGINT, x BIGINT);
         INSERT INTO t SELECT g, g % 7 FROM generate_series(1, 50) AS g;
         INSERT INTO u SELECT g, g % 3, g FROM generate_series(1, 6) AS g;",
    )
    .unwrap();
    let views = [
        (
            0,
            "SELECT t.id FROM t LEFT JOIN (SELECT kind, SUM(x) AS n FROM u GROUP BY kind) c ON c.kind = t.u",
        ),
        (
            0,
            "SELECT t.u, COUNT(*) AS n FROM t LEFT JOIN (SELECT DISTINCT kind FROM u) c ON c.kind = t.u GROUP BY t.u",
        ),
        (
            0,
            "SELECT t.id FROM t LEFT JOIN (SELECT MAX(x) AS m FROM u) c ON TRUE",
        ),
        (
            1,
            "SELECT t.id, c.n FROM t LEFT JOIN (SELECT kind, SUM(x) AS n FROM u GROUP BY kind) c ON c.kind = t.u",
        ),
        // Two rows can match.
        (1, "SELECT t.id FROM t LEFT JOIN u ON u.kind = t.u"),
        // Only an index says that one row matches, and it could be dropped.
        (1, "SELECT t.id FROM t LEFT JOIN u ON u.id = t.u"),
    ];
    let sorted_rows = |s: &mut SqlSession, sql: &str| {
        canonicalize_rows(&query_rows(s.execute(sql).unwrap()), false)
    };
    let check = |s: &mut SqlSession, when: &str| {
        for (i, (_, sql)) in views.iter().enumerate() {
            let view = sorted_rows(s, &format!("SELECT * FROM v{i}"));
            assert_eq!(view, sorted_rows(s, sql), "{when}: {sql}");
        }
    };
    for (i, (joins, sql)) in views.iter().enumerate() {
        let explain = format!(
            "{:?}",
            query_rows(s.execute(&format!("EXPLAIN DBSP {sql}")).unwrap())
        );
        assert_eq!(
            explain.matches(": Join(").count(),
            *joins,
            "{sql}\n{explain}"
        );
        s.execute(&format!("CREATE MATERIALIZED VIEW v{i} AS {sql}"))
            .unwrap();
    }
    check(&mut s, "created");
    for sql in [
        "INSERT INTO u VALUES (7, 1, 9), (8, 5, 9)",
        "DELETE FROM u WHERE kind = 2",
        "UPDATE t SET u = 5 WHERE id < 9",
        "DELETE FROM u",
        "INSERT INTO t VALUES (100, NULL), (101, 1)",
    ] {
        s.execute(sql).unwrap();
        check(&mut s, sql);
    }
    // Without the other views, the removed join is all that still names `u`.
    for i in 1..views.len() {
        s.execute(&format!("DROP MATERIALIZED VIEW v{i}")).unwrap();
    }
    assert!(s.execute("DROP TABLE u").is_err());
    drop(s);
    drop(db);
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("INSERT INTO u VALUES (1, 1, 1)").unwrap();
    s.execute("INSERT INTO t VALUES (102, 1)").unwrap();
    assert_eq!(
        sorted_rows(&mut s, "SELECT * FROM v0"),
        sorted_rows(&mut s, views[0].1)
    );
    assert!(s.execute("DROP TABLE u").is_err());
    s.execute("DROP MATERIALIZED VIEW v0").unwrap();
    s.execute("DROP TABLE u").unwrap();
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A text is parsed before it is compared with a time. So two texts of a unique column can both be equal
/// to one time, and such a join doubles rows.
#[test]
fn a_unique_text_does_not_make_a_join_with_a_time_unique() {
    let dir = temp_dir("text_and_time");
    let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
    s.execute_batch(
        "CREATE TABLE event (id BIGINT PRIMARY KEY, at TIMESTAMP);
         CREATE TABLE day (d VARCHAR PRIMARY KEY);
         CREATE TABLE t (id BIGINT PRIMARY KEY);
         INSERT INTO event VALUES (1, TIMESTAMP '2024-01-01 00:00:00');
         INSERT INTO day VALUES ('2024-01-01'), ('2024-01-01 00:00:00');
         INSERT INTO t VALUES (1);",
    )
    .unwrap();
    let inner = "SELECT e.id FROM event e JOIN day ON day.d = e.at";
    let swapped = "SELECT e.id FROM day JOIN event e ON e.at = day.d";
    for inner in [inner, swapped] {
        for (sql, rows) in [
            (
                format!("SELECT t.id FROM t LEFT JOIN ({inner}) x ON x.id = t.id"),
                2,
            ),
            (format!("SELECT DISTINCT id FROM ({inner}) x"), 1),
            (format!("{inner} EXCEPT SELECT id FROM t"), 0),
            (format!("{inner} INTERSECT SELECT id FROM t"), 1),
        ] {
            assert_opt_equiv(&mut s, &sql, false);
            assert_eq!(query_rows(s.execute(&sql).unwrap()).len(), rows, "{sql}");
        }
        let sql =
            format!("SELECT t.id, (SELECT x.id FROM ({inner}) x WHERE x.id = t.id) AS y FROM t");
        let unread = format!("SELECT id FROM ({sql}) q");
        assert!(s.execute(&unread).is_err(), "{unread}");
    }
    // Views leave out unused joins on their own.
    s.execute_batch(
        "CREATE MATERIALIZED VIEW v AS SELECT t.id FROM t LEFT JOIN (
             SELECT a.id FROM (SELECT id, MAX(at) AS at FROM event GROUP BY id) a
             LEFT JOIN (SELECT d, COUNT(*) AS n FROM day GROUP BY d) c ON c.d = a.at
         ) x ON x.id = t.id",
    )
    .unwrap();
    let view = "SELECT id FROM v";
    assert_eq!(query_rows(s.execute(view).unwrap()).len(), 2);
    s.execute("DELETE FROM day WHERE d = '2024-01-01'").unwrap();
    assert_eq!(query_rows(s.execute(view).unwrap()).len(), 1);
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Each row takes one of two random keys, and both of them find exactly one row. Joins that computed the
/// keys on their own would find none or two.
#[test]
fn a_recursion_that_joins_a_random_key_with_or_keeps_one_join() {
    let dir = temp_dir("or_join_random");
    let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL);
         INSERT INTO t VALUES (1, 1, 2);
         INSERT INTO t SELECT g, g + 100, g + 100 FROM generate_series(2, 5000) AS g;",
    )
    .unwrap();
    for (key, name) in [("", "r(v, d)"), ("USING KEY (v)", "r(v, d)")] {
        let sql = format!(
            "WITH RECURSIVE {name} {key} AS (
                 SELECT g, 0 FROM generate_series(1, 1000) AS g
                 UNION ALL
                 SELECT q.v, q.d + 1
                 FROM (SELECT v, d, CASE WHEN random() < 0.5 THEN 1 ELSE 2 END AS k
                       FROM r WHERE d < 1) q
                 JOIN t x ON x.a = q.k OR x.b = q.k)
             SELECT COUNT(*), COUNT(DISTINCT v) FROM r WHERE d = 1"
        );
        let rows = query_rows(s.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
        assert_eq!(rows, [[Value::Int64(1000), Value::Int64(1000)]], "{sql}");
    }
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Cases in which the columns that leave the grouping are easily mixed up with others.
#[test]
fn grouping_by_the_key_only_keeps_rows_and_columns_apart() {
    let dir = temp_dir("group_key_mixups");
    let mut s = SqlSession::new(Arc::new(Database::open(&dir, DbConfig::default()).unwrap()));
    s.execute_batch(
        "CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR, code VARCHAR NOT NULL UNIQUE);
         CREATE TABLE o (id BIGINT PRIMARY KEY, c BIGINT, item BIGINT, code VARCHAR);
         CREATE TABLE q (id BIGINT PRIMARY KEY, name VARCHAR, ts TIMESTAMP);
         CREATE TABLE t (id BIGINT PRIMARY KEY, ts TIMESTAMP);
         INSERT INTO c SELECT g, 'n' || (g % 40), 'c' || g FROM generate_series(1, 60) AS g;
         INSERT INTO o SELECT g, g % 60 + 1, g % 50, 'c' || (g % 60 + 1)
             FROM generate_series(1, 3000) AS g;
         INSERT INTO q SELECT g, 'q' || g, CAST(g * 1000000 AS TIMESTAMP)
             FROM generate_series(1, 5) AS g;
         INSERT INTO t SELECT g, CAST((g % 5 + 1) * 1000000 AS TIMESTAMP)
             FROM generate_series(1, 1000) AS g;",
    )
    .unwrap();
    let by_code = "SELECT c.name, c.code FROM c JOIN o ON o.code = c.code GROUP BY c.name, c.code";
    let by_id =
        "SELECT c.id, c.name, COUNT(*) AS n FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name";
    let mut queries = vec![
        // One grouping over another one.
        format!("SELECT name, MAX(id) FROM ({by_id}) g GROUP BY name"),
        format!(
            "SELECT g.id, g.name, COUNT(*) FROM ({by_id}) g JOIN o ON o.c = g.id GROUP BY g.id, g.name"
        ),
        // Columns that are found by position.
        format!("({by_code} ORDER BY c.code LIMIT 2) UNION ALL SELECT 'x', 'y'"),
        format!("{by_code} UNION ALL SELECT 'x', 'y'"),
        format!("SELECT name, code FROM c EXCEPT {by_code}"),
        format!("{by_code} EXCEPT SELECT name, code FROM c WHERE id < 9"),
        format!("SELECT name, code FROM c WHERE id < 9 INTERSECT {by_code}"),
        format!("SELECT code FROM ({by_code} UNION ALL SELECT 'x', 'y') u"),
        // The right side of an `ASOF JOIN` keeps all its columns.
        "SELECT q.id, q.name, COUNT(*) FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts)
         GROUP BY q.id, q.name"
            .into(),
    ];
    // Two readers of one CTE see different rows of its tables.
    for materialized in ["", "MATERIALIZED"] {
        let with = format!(
            "WITH x AS {materialized} (SELECT c.id, c.name, o.item FROM c JOIN o ON o.c = c.id)"
        );
        let join = "FROM x AS a JOIN x AS b ON a.item = b.item AND a.id <> b.id";
        for (columns, group) in [
            ("a.id, COUNT(*)", "a.id, b.name"),
            ("a.id, b.name, COUNT(*)", "a.id, b.name"),
            ("a.id, a.name, b.id, COUNT(*)", "a.id, a.name, b.id"),
            (
                "a.id, a.name, b.id, b.name, COUNT(*)",
                "a.id, a.name, b.id, b.name",
            ),
        ] {
            queries.push(format!("{with} SELECT {columns} {join} GROUP BY {group}"));
        }
    }
    for sql in &queries {
        assert_opt_equiv(&mut s, sql, false);
    }
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_left_join_goes_away_if_nobody_needs_it() {
    let dir = temp_dir("unused_joins");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, u BIGINT, small INT, f DOUBLE, k BIGINT);
         CREATE TABLE u (id BIGINT PRIMARY KEY, kind BIGINT, name VARCHAR, code BIGINT NOT NULL, maybe BIGINT);
         CREATE TABLE pairs (a BIGINT, b BIGINT, x BIGINT, PRIMARY KEY (a, b));
         CREATE UNIQUE INDEX u_code ON u (code);
         CREATE UNIQUE INDEX u_maybe ON u (maybe);
         INSERT INTO t SELECT g, g % 7, g % 5, g % 3, g FROM generate_series(1, 50) AS g;
         INSERT INTO u SELECT g, g % 2, 'n' || g, g + 100, NULL FROM generate_series(1, 6) AS g;
         INSERT INTO pairs SELECT g % 5, g, g FROM generate_series(1, 20) AS g;
         CREATE VIEW wide AS SELECT t.id, t.k, u.name, c.n, p.x FROM t
             LEFT JOIN u ON u.id = t.u
             LEFT JOIN (SELECT kind, COUNT(*) AS n FROM u GROUP BY kind) c ON c.kind = t.u
             LEFT JOIN pairs p ON p.a = t.u AND p.b = t.id",
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let joins = |s: &mut SqlSession, sql: &str| {
        assert_opt_equiv(s, sql, false);
        explain_logical(s, sql).matches("Join [").count()
    };
    for (left, sql) in [
        (0, "SELECT id, k FROM wide"),
        (0, "SELECT COUNT(*) FROM wide WHERE k < 20"),
        (1, "SELECT id, name FROM wide"),
        (1, "SELECT id FROM wide WHERE x > 3"),
        (2, "SELECT id, n FROM wide ORDER BY name"),
        (0, "SELECT t.id FROM t LEFT JOIN u ON u.code = t.id"),
        (0, "SELECT t.id FROM t LEFT JOIN u ON u.id = t.small"),
        (
            0,
            "SELECT t.id FROM t LEFT JOIN u ON u.id = t.u AND u.name > 'n3'",
        ),
        (
            0,
            "SELECT t.id FROM t LEFT JOIN pairs p ON p.b = t.id AND p.a = 2",
        ),
        (0, "SELECT t.id FROM t LEFT JOIN u ON u.id = 3"),
        (
            0,
            "SELECT t.id FROM t LEFT JOIN (SELECT MAX(x) FROM pairs) m ON TRUE",
        ),
        (
            0,
            "SELECT a.id FROM t a LEFT JOIN u ON u.id = a.u LEFT JOIN u v ON v.id = u.kind",
        ),
        (
            0,
            "SELECT x.id FROM (SELECT id, (SELECT name FROM u WHERE u.id = t.u) FROM t) x",
        ),
        (
            0,
            "SELECT x.id FROM (SELECT id, u IN (SELECT kind FROM u) FROM t) x",
        ),
        (0, "SELECT t.id FROM u RIGHT JOIN t ON u.id = t.u"),
        // More than one row can match.
        (1, "SELECT t.id FROM t LEFT JOIN u ON u.kind = t.u"),
        (1, "SELECT t.id FROM t LEFT JOIN pairs p ON p.a = t.u"),
        (1, "SELECT t.id FROM t LEFT JOIN u ON u.id > t.u"),
        // This index allows `NULL` in many rows.
        (
            1,
            "SELECT t.id FROM t LEFT JOIN u ON u.maybe IS NOT DISTINCT FROM t.u",
        ),
        // Two large integers can be near the same fraction. The planner does not look closer.
        (1, "SELECT t.id FROM t LEFT JOIN u ON u.id = t.f"),
        // Rows without a match, on either side, make a difference.
        (1, "SELECT t.id FROM t JOIN u ON u.id = t.u"),
        (1, "SELECT t.id FROM t FULL JOIN u ON u.id = t.u"),
        // Volatile functions are always called.
        (
            1,
            "SELECT t.id FROM t LEFT JOIN u ON u.id = t.u AND random() < 0.5",
        ),
        (
            1,
            "SELECT t.id FROM t LEFT JOIN (SELECT id, random() AS r FROM u) v ON v.id = t.u AND v.r < 2",
        ),
    ] {
        assert_eq!(
            joins(&mut s, sql),
            left,
            "{sql}\n{}",
            explain_logical(&mut s, sql)
        );
    }
    // Views that hide rows keep doing so.
    s.set_view_boundaries(true);
    for (left, sql) in [
        (0, "SELECT id, k FROM wide"),
        (0, "SELECT t.id FROM t LEFT JOIN wide ON wide.id = t.id"),
        (1, "SELECT id FROM wide WHERE 10 / k > 0 AND n = 3"),
    ] {
        assert_eq!(
            joins(&mut s, sql),
            left,
            "{sql}\n{}",
            explain_logical(&mut s, sql)
        );
    }
    s.set_view_boundaries(false);
    // More than one row in a subquery stays an error.
    let error = "SELECT x.id FROM (SELECT id, (SELECT name FROM u WHERE kind = 1) FROM t) x";
    assert!(s.execute(error).is_err());

    // A prepared statement whose plan left out the join notices that the index is gone, or the table.
    let sql = "SELECT t.id FROM t LEFT JOIN u ON u.code = t.id + 100 WHERE t.id < 3";
    let prepared = s.prepare(sql).unwrap();
    let count = |s: &mut SqlSession| {
        s.execute_prepared(&prepared, &[])
            .map(|r| query_rows(r).len())
    };
    assert_eq!(count(&mut s).unwrap(), 2);
    s.execute_batch("DROP INDEX u_code; INSERT INTO u VALUES (50, 1, 'again', 101, NULL)")
        .unwrap();
    assert_eq!(count(&mut s).unwrap(), 3);
    s.execute("DROP VIEW wide").unwrap();
    s.execute("DROP TABLE u").unwrap();
    assert!(count(&mut s).is_err());
    drop((prepared, s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_key_in_group_by_decides_the_other_columns_of_its_table() {
    let dir = temp_dir("group_key");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR, country VARCHAR, code BIGINT NOT NULL, size INT);
         CREATE TABLE o (id BIGINT PRIMARY KEY, c BIGINT, x BIGINT, note VARCHAR);
         CREATE TABLE kinds (id BIGINT PRIMARY KEY, name VARCHAR);
         INSERT INTO kinds VALUES (1, 'a'), (2, 'b'), (3, 'c');
         CREATE TABLE floats (f DOUBLE PRIMARY KEY, name VARCHAR);
         CREATE UNIQUE INDEX c_code ON c (code);
         INSERT INTO c SELECT g, 'n' || g % 40, 'k' || g % 7, g + 1000, g % 3 FROM generate_series(1, 60) AS g;
         INSERT INTO o SELECT g, g % 70, g % 11, 'o' || g FROM generate_series(1, 3000) AS g;
         INSERT INTO floats VALUES (0.0, 'plus'), (-0.0, 'minus')",
    )
    .unwrap();
    // The group columns that are left, and how many joins there are.
    for (groups, joins, sql) in [
        (
            1,
            2,
            "SELECT c.id, c.name, c.country, COUNT(*) FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name, c.country",
        ),
        (
            1,
            2,
            "SELECT c.name, SUM(o.x) FROM c JOIN o ON o.c = c.id GROUP BY c.code, c.name",
        ),
        // Nobody needs these.
        (
            1,
            1,
            "SELECT c.id, COUNT(*) FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name, c.country, c.size",
        ),
        (1, 0, "SELECT id, MAX(x) FROM o GROUP BY id, note"),
        // Rows without a partner are one group, and all columns of `c` are `NULL` in it.
        (
            1,
            2,
            "SELECT c.id, c.name, COUNT(*) FROM o LEFT JOIN c ON o.c = c.id GROUP BY c.id, c.name",
        ),
        // Two tables with their keys.
        (
            2,
            4,
            "SELECT a.name, b.name, COUNT(*) FROM kinds a JOIN o ON o.x = a.id CROSS JOIN kinds b GROUP BY a.id, a.name, b.id, b.name",
        ),
        // About one row per group.
        (
            4,
            2,
            "SELECT c.name, d.name, COUNT(*) FROM c JOIN o ON o.c = c.id JOIN c d ON d.id = o.x GROUP BY c.id, c.name, d.id, d.name",
        ),
        // A small column is carried along, and so is one that an aggregate reads anyway.
        (
            2,
            1,
            "SELECT c.id, c.size, COUNT(*) FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.size",
        ),
        (
            2,
            1,
            "SELECT c.id, c.name, COUNT(c.name) FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name",
        ),
        // One row per group.
        (2, 0, "SELECT id, note, COUNT(*) FROM o GROUP BY id, note"),
        // No key, or not a whole one.
        (
            2,
            1,
            "SELECT c.name, c.country, COUNT(*) FROM c JOIN o ON o.c = c.id GROUP BY c.name, c.country",
        ),
        // Both zeros are different keys.
        (
            2,
            1,
            "SELECT f, name, COUNT(*) FROM floats JOIN o ON o.x > f GROUP BY f, name",
        ),
    ] {
        assert_opt_equiv(&mut s, sql, false);
        let plan = explain_logical(&mut s, sql);
        let list = plan
            .split("group_by=[")
            .nth(1)
            .unwrap()
            .split(']')
            .next()
            .unwrap();
        let found = (list.split(", ").count(), plan.matches("Join [").count());
        assert_eq!(found, (groups, joins), "{sql}\n{plan}");
    }
    // Only the groups that are returned are looked up.
    let sql = "SELECT c.id, c.name, SUM(o.x) AS n FROM c JOIN o ON o.c = c.id GROUP BY c.id, c.name
               ORDER BY n DESC, c.id LIMIT 3";
    assert_opt_equiv(&mut s, sql, true);
    let plan = explain_logical(&mut s, sql);
    let [join, limit] = ["Join [kind=Left", "TopK"].map(|node| plan.rfind(node));
    assert!(join.unwrap() < limit.unwrap(), "{plan}");
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `docs/SQL.md` promises the order among conditions on the same table.
#[test]
fn a_condition_that_can_fail_does_not_pass_the_one_before_it() {
    let dir = temp_dir("guards");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, x BIGINT);
         INSERT INTO t VALUES (1, 1, 5), (2, 2, 0), (3, 1, 2)",
    )
    .unwrap();
    let odd = "(SELECT id, x FROM (SELECT id, x, a % 2 AS odd FROM t) AS i WHERE odd = 1)";
    let mut queries = vec![
        ("SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) = 2 AND 10 / (a - 2) < 0".into(), 1),
        ("SELECT * FROM (SELECT x, COUNT(*) OVER (PARTITION BY x) AS n, SUM(a) OVER (PARTITION BY x) AS s FROM t) AS w WHERE s = 1 AND 10 / x > 1".into(), 2),
        ("SELECT * FROM (SELECT id, x, a % 2 AS odd FROM t) AS i WHERE odd = 1 AND 10 / x > 1 AND id > 1".into(), 1),
    ];
    for keep in ["", "MATERIALIZED", "NOT MATERIALIZED"] {
        for read in [
            "SELECT p.id, q.id FROM w p JOIN w q ON q.id = p.id WHERE 10 / p.x > 1",
            "SELECT id FROM w WHERE 10 / x > 1",
        ] {
            queries.push((format!("WITH w AS {keep} {odd} {read}"), 2));
        }
    }
    for (sql, rows) in queries {
        assert_eq!(assert_opt_equiv(&mut s, &sql, false).len(), rows, "{sql}");
    }
    // The key still gets to the index, whatever else is calculated.
    let sql =
        "EXPLAIN SELECT * FROM (SELECT id, x, a % 2 AS odd FROM t) AS i WHERE odd = 1 AND id = $1";
    let plan = query_rows(s.execute_params(sql, &[Value::Int64(3)]).unwrap());
    assert!(format!("{plan:?}").contains("Index"), "{plan:?}");
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn each_reader_of_a_simple_cte_gets_its_own_copy() {
    let dir = temp_dir("copy_cte");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, x BIGINT);
         CREATE MATERIALIZED VIEW m AS SELECT id, a FROM t WHERE x > 0;
         INSERT INTO t SELECT g, g % 7, g % 5 FROM generate_series(1, 5000) AS g",
    )
    .unwrap();
    let readers =
        "SELECT p.a, q.a FROM w p JOIN w q ON q.id = p.id + 1 WHERE p.id = 5 AND q.id < 9";
    // How often the table or view is read.
    for (scans, cte) in [
        (2, "AS (SELECT * FROM t)"),
        (2, "AS (SELECT id, a * 2 AS a FROM t WHERE x < 3)"),
        (
            2,
            "AS (SELECT * FROM (SELECT id, a FROM t WHERE a > 1) AS i WHERE id > 1)",
        ),
        (2, "AS (SELECT * FROM t), v AS (SELECT 1)"),
        (2, "AS NOT MATERIALIZED (SELECT DISTINCT id, a FROM t)"),
        (1, "AS MATERIALIZED (SELECT * FROM t)"),
        (1, "AS (SELECT DISTINCT id, a FROM t)"),
        (1, "AS (SELECT id, a FROM t ORDER BY x LIMIT 100)"),
        (1, "AS (SELECT id, a FROM m)"),
        (
            1,
            "AS (WITH i AS MATERIALIZED (SELECT * FROM t) SELECT * FROM i)",
        ),
    ] {
        let sql = format!("WITH w {cte} {readers}");
        assert_opt_equiv(&mut s, &sql, false);
        let plan = explain_logical(&mut s, &sql);
        assert_eq!(plan.matches("Scan [").count(), scans, "{sql}\n{plan}");
    }
    // Readers that need all rows share one result.
    let counts = "(SELECT COUNT(*) FROM w), (SELECT SUM(a) FROM w)";
    for (scans, columns) in [
        (1, counts.to_string()),
        (2, format!("{counts}, (SELECT a FROM w WHERE id = 8)")),
        (
            3,
            format!("{counts}, (SELECT a FROM w WHERE id = 8), (SELECT x FROM w WHERE id = 9)"),
        ),
        (1, "id, a * 100 / (SELECT SUM(a) FROM w) FROM w".into()),
        (1, "id, (SELECT MAX(a) FROM w) FROM w ORDER BY a, id".into()),
        (
            2,
            "id, (SELECT MAX(a) FROM w) FROM w ORDER BY a, id LIMIT 2".into(),
        ),
        (2, "id, (SELECT SUM(a) FROM w) FROM w WHERE id < 9".into()),
    ] {
        let sql = format!("WITH w AS (SELECT * FROM t WHERE x < 3) SELECT {columns}");
        assert_opt_equiv(&mut s, &sql, false);
        let plan = explain_logical(&mut s, &sql);
        assert_eq!(plan.matches("Scan [").count(), scans, "{sql}\n{plan}");
    }
    // Two others read `w`, and both need all of it.
    for (scans, filter) in [(1, ""), (2, " WHERE id = 8")] {
        let sql = format!(
            "WITH w AS (SELECT * FROM t WHERE x < 3), v AS (SELECT id, a FROM w)
             SELECT (SELECT COUNT(*) FROM v), (SELECT SUM(a) FROM v{filter}), (SELECT MAX(x) FROM w)"
        );
        assert_opt_equiv(&mut s, &sql, false);
        let plan = explain_logical(&mut s, &sql);
        assert_eq!(plan.matches("Scan [").count(), scans, "{sql}\n{plan}");
    }
    // Both readers see the same random numbers.
    let same = "WITH w AS (SELECT id, random() AS r FROM t)
                SELECT COUNT(*) FROM w p JOIN w q ON p.id = q.id AND p.r = q.r";
    let rows = query_rows(s.execute(same).unwrap());
    assert_eq!(rows, vec![vec![Value::Int64(5000)]]);
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_long_chain_of_ctes_does_not_grow_with_its_square() {
    let dir = temp_dir("cte_chain");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT);
         INSERT INTO t SELECT g, g FROM generate_series(1, 100) AS g",
    )
    .unwrap();
    // Each CTE filters the one before it, and the query reads all of them.
    let mut lines = |ctes: usize| {
        let mut chain = vec!["w0 AS (SELECT * FROM t)".to_string()];
        let mut reads = Vec::new();
        for i in 1..=ctes {
            chain.push(format!(
                "w{i} AS (SELECT * FROM w{} WHERE a + 0 <> {i})",
                i - 1
            ));
            reads.push(format!("SELECT id FROM w{i} WHERE id = {}", i + 1));
        }
        let sql = format!("WITH {} {}", chain.join(", "), reads.join(" UNION ALL "));
        let plan = explain_logical(&mut s, &sql);
        assert_eq!(assert_opt_equiv(&mut s, &sql, false).len(), ctes);
        plan.lines().count()
    };
    let (short, long) = (lines(20), lines(40));
    assert!(long < short * 3, "{short} {long}");
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn filters_enter_a_recursion_if_that_changes_nothing() {
    let dir = temp_dir("enter_recursion");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    // A long chain with some short cuts.
    s.execute_batch(
        "CREATE TABLE nodes (id BIGINT PRIMARY KEY, parent BIGINT);
         CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, maybe BIGINT, w BIGINT NOT NULL);
         CREATE INDEX edges_src ON edges (src);
         INSERT INTO nodes SELECT g, CASE WHEN g > 1 THEN g - 1 END FROM generate_series(1, 30) AS g;
         INSERT INTO edges SELECT g, g + 1, g + 1, 1 FROM generate_series(1, 29) AS g;
         INSERT INTO edges VALUES (3, 9, NULL, 1), (9, 3, 3, 1), (5, 5, 5, 1);
         CREATE VIEW subtrees AS WITH RECURSIVE s(root, id, d) AS (
             SELECT id, id, 0 FROM nodes UNION ALL
             SELECT s.root, n.id, s.d + 1 FROM s JOIN nodes n ON n.parent = s.id) SELECT * FROM s;
         CREATE VIEW distances AS WITH RECURSIVE r(root, v, d) USING KEY (root, v) AS (
             SELECT id, id, 0 FROM nodes UNION
             SELECT r.root, e.dst, MIN(r.d) + 1 FROM r JOIN edges e ON e.src = r.v
             WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.root = r.root AND k.v = e.dst)
             GROUP BY r.root, e.dst) SELECT * FROM r",
    )
    .unwrap();
    let keyed = |start: &str, more: &str, column: &str, exclude: &str, filter: &str| {
        format!(
            "WITH RECURSIVE r(v, d) USING KEY (v) AS ({start} UNION
             SELECT {column}, MIN(r.d) + {more} FROM r JOIN edges e ON e.src = r.v {exclude}
             GROUP BY {column}) SELECT * FROM r WHERE {filter}"
        )
    };
    let one = "SELECT 1, 0";
    let exists = "WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst)";
    let joined = "LEFT JOIN recurring.r k ON k.v = e.dst WHERE k.v IS NULL";
    let maybe = "WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.maybe)";
    let maybe_same =
        "WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v IS NOT DISTINCT FROM e.maybe)";
    let shallow =
        "WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst AND k.d > 3) AND r.d < 25";
    let bag = |more: &str, filter: &str| {
        format!(
            "WITH RECURSIVE s(id, d) AS (SELECT id, id % 3 FROM nodes UNION ALL
             SELECT n.id, s.d + {more} FROM s JOIN nodes n ON n.parent = s.id)
             SELECT * FROM s WHERE {filter}"
        )
    };
    let both_ways = |other: &str, filter: &str| {
        format!(
            "WITH RECURSIVE r(v, d) USING KEY (v) AS (SELECT CAST(1 AS BIGINT), 0 UNION
             SELECT n.v, MIN(n.d) FROM (
                 SELECT CASE WHEN e.src = r.v THEN e.dst ELSE {other} END AS v, r.d + 1 AS d
                 FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v WHERE r.d < 45) AS n
             WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = n.v)
             GROUP BY n.v) SELECT * FROM r WHERE {filter}"
        )
    };
    let all = usize::MAX;
    // At most this many rounds are left, or the filter changes nothing.
    for (rounds, sql) in [
        (24, "SELECT * FROM subtrees WHERE root = 8".to_string()),
        (4, "SELECT * FROM subtrees WHERE d <= 2".into()),
        (4, "SELECT * FROM subtrees WHERE d BETWEEN 1 AND 2 AND root < 9".into()),
        (3, "SELECT * FROM subtrees WHERE 2 > d AND id > 3".into()),
        (24, "SELECT s.id FROM nodes n JOIN subtrees s ON s.root = n.id WHERE n.id = 8".into()),
        (4, "SELECT * FROM distances WHERE root = 5 AND d <= 2".into()),
        (4, "SELECT * FROM distances WHERE d = 2".into()),
        (4, bag("1", "d <= 2")),
        (4, bag("2", "d < 5")),
        (4, keyed(one, "1", "e.dst", exists, "d <= 2")),
        (4, keyed(one, "1", "e.dst", joined, "d <= 2")),
        (4, keyed(one, "5", "e.dst", exists, "d <= 10")),
        (4, keyed(one, "1", "e.maybe", maybe_same, "d <= 2")),
        (4, both_ways("e.src", "d <= 2")),
        // The other end can be `NULL`, which is found again.
        (all, both_ways("e.maybe", "d <= 2")),
        // The depth can shrink, or grows by another number for each edge.
        (all, bag("-1", "d <= 2")),
        (all, "WITH RECURSIVE s(id, d) AS (SELECT 1, CAST(0 AS BIGINT) UNION SELECT e.dst, s.d + e.w FROM s JOIN edges e ON e.src = s.id WHERE s.d < 20) SELECT * FROM s WHERE d <= 2".into()),
        // Different starts, replaced rows, and a key that is found again because it is `NULL`.
        (all, keyed("SELECT id, id - 1 FROM nodes WHERE id < 3", "1", "e.dst", exists, "d <= 2")),
        (all, keyed(one, "1", "e.dst", shallow, "d <= 2")),
        (all, keyed(one, "1", "e.maybe", &format!("{maybe} AND r.d < 25"), "d <= 2")),
        // Without `GROUP BY`, a step returns a row also if the filter leaves nothing to read.
        (all, "WITH RECURSIVE r(k, d, v) USING KEY (k) AS (SELECT CAST(1 AS BIGINT), 0, CAST(100 AS BIGINT) UNION
             SELECT s.k, s.d, s.v FROM (SELECT MAX(r.k) % 5 + 1 AS k, MIN(r.d) + 1 AS d, 100 / COUNT(*) AS v FROM r) AS s
             WHERE NOT EXISTS (SELECT 1 FROM recurring.r q WHERE q.k IS NOT DISTINCT FROM s.k))
             SELECT * FROM r WHERE d <= 2".into()),
        // A lower limit says nothing about what follows.
        (all, "SELECT * FROM subtrees WHERE d >= 2".into()),
        // The other reader needs all rows.
        (all, "WITH w AS (SELECT * FROM subtrees) SELECT (SELECT COUNT(*) FROM w WHERE d <= 2), (SELECT COUNT(*) FROM w)".into()),
    ] {
        assert_opt_equiv(&mut s, &sql, false);
        let found = s.last_exec_stats().recursive_rounds as usize;
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::EnterRecursion));
        let without = explain_logical(&mut s, &sql);
        db.switch_off_for_tests(None);
        let plan = explain_logical(&mut s, &sql);
        assert_eq!(plan == without, rounds == all, "{sql}\n{plan}");
        assert!(found <= rounds, "{found} rounds: {sql}\n{plan}");
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_recursion_stops_when_its_answer_is_complete() {
    let dir = temp_dir("stop_recursion");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    // A circle of 40 nodes with a second edge at each one.
    s.execute_batch(
        "CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, maybe BIGINT);
         CREATE INDEX edges_src ON edges (src);
         INSERT INTO edges SELECT g, g % 40 + 1, g % 40 + 1 FROM generate_series(1, 40) AS g;
         INSERT INTO edges SELECT g, 41, NULL FROM generate_series(1, 40) AS g;
         CREATE TABLE some (id BIGINT PRIMARY KEY);
         INSERT INTO some VALUES (1), (2)",
    )
    .unwrap();
    let reach = |query: &str| {
        format!(
            "WITH RECURSIVE r(v) AS (SELECT CAST(1 AS BIGINT) UNION
             SELECT e.dst FROM r JOIN edges e ON e.src = r.v) {query}"
        )
    };
    let keyed = |column: &str, exclude: &str, query: &str| {
        format!(
            "WITH RECURSIVE r(v, d) USING KEY (v) AS (SELECT CAST(1 AS BIGINT), 0 UNION
             SELECT {column}, MIN(r.d) + 1 FROM r JOIN edges e ON e.src = r.v
             WHERE {exclude} GROUP BY {column}) {query}"
        )
    };
    let known = "NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst)";
    let maybe = "NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.maybe) AND r.d < 45";
    let deeper =
        "NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst AND k.d < 9) AND r.d < 45";
    let all = usize::MAX;
    for (rounds, sql) in [
        (
            4,
            reach("SELECT COUNT(*) FROM (SELECT v FROM r LIMIT 3) AS f"),
        ),
        (5, reach("SELECT v + 1 FROM r WHERE v = 5 LIMIT 1")),
        (
            7,
            reach(
                "SELECT COUNT(*) FROM (SELECT v * 2 FROM r WHERE v > 4 AND v < 41 LIMIT 2 OFFSET 1) AS f",
            ),
        ),
        (5, reach("SELECT EXISTS (SELECT 1 FROM r WHERE v = 5)")),
        (
            5,
            reach("SELECT id FROM some WHERE EXISTS (SELECT 1 FROM r WHERE v = 5)"),
        ),
        (
            5,
            reach("SELECT id FROM some WHERE NOT EXISTS (SELECT 1 FROM r WHERE v = 5)"),
        ),
        (5, keyed("e.dst", known, "SELECT * FROM r WHERE v = 5")),
        (
            5,
            keyed("e.dst", known, "SELECT MAX(d) FROM r WHERE v = 5 AND d > 3"),
        ),
        (
            5,
            keyed(
                "e.dst",
                known,
                "SELECT EXISTS (SELECT 1 FROM r WHERE v IN (5, 6))",
            ),
        ),
        // The row with this key does not count, as if it was not there.
        (
            all,
            keyed(
                "e.dst",
                known,
                "SELECT MAX(d) FROM r WHERE v = 5 AND d > 30",
            ),
        ),
        // Nobody is there, so every round has to run.
        (all, reach("SELECT EXISTS (SELECT 1 FROM r WHERE v = 50)")),
        // All rows are needed: for the order, for a group, or by a second reader.
        (all, reach("SELECT v FROM r WHERE v = 5")),
        (all, reach("SELECT v FROM r ORDER BY v DESC LIMIT 1")),
        (all, reach("SELECT COUNT(*) FROM r WHERE v = 5 LIMIT 1")),
        (
            all,
            reach("SELECT (SELECT COUNT(*) FROM r), EXISTS (SELECT 1 FROM r WHERE v = 5)"),
        ),
        // The query of `EXISTS` depends on the row outside.
        (
            all,
            reach("SELECT id FROM some WHERE EXISTS (SELECT 1 FROM r WHERE v = id + 3)"),
        ),
        // The row can still be replaced.
        (all, keyed("e.dst", deeper, "SELECT * FROM r WHERE v = 41")),
        (
            all,
            keyed(
                "e.maybe",
                maybe,
                "SELECT EXISTS (SELECT 1 FROM r WHERE d = 4)",
            ),
        ),
    ] {
        assert_opt_equiv(&mut s, &sql, false);
        let found = s.last_exec_stats().recursive_rounds as usize;
        let plan = query_rows(s.execute(&format!("EXPLAIN {sql}")).unwrap());
        let plan = format!("{plan:?}");
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::StopRecursion));
        s.execute(&sql).unwrap();
        let without = s.last_exec_stats().recursive_rounds as usize;
        db.switch_off_for_tests(None);
        let stops = plan.contains("stop_after");
        if rounds == all {
            assert_eq!(found, without, "{sql}\n{plan}");
        } else {
            assert!(
                stops && found <= rounds && without >= 40,
                "{found} {without}: {sql}\n{plan}"
            );
        }
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_join_with_or_becomes_several_joins() {
    let dir = temp_dir("or_joins");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, x BIGINT NOT NULL, y BIGINT);
         CREATE TABLE b (id BIGINT PRIMARY KEY, x BIGINT NOT NULL, y BIGINT, z REAL);
         CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL);
         CREATE INDEX b_x ON b (x);
         CREATE INDEX b_y ON b (y);
         CREATE INDEX edges_src ON edges (src);
         CREATE INDEX edges_dst ON edges (dst);
         INSERT INTO a SELECT g, g % 700, CASE WHEN g % 3 > 0 THEN g % 500 END
             FROM generate_series(1, 2000) AS g;
         INSERT INTO b SELECT g, g % 900, CASE WHEN g % 4 > 0 THEN g % 700 END, g % 50
             FROM generate_series(1, 3000) AS g;
         INSERT INTO edges SELECT g, g % 2500 + 1 FROM generate_series(1, 2500) AS g;
         INSERT INTO edges SELECT 7, g FROM generate_series(1, 40) AS g",
    )
    .unwrap();
    let count = |from: &str| format!("SELECT COUNT(*), SUM(a.id * b.id) FROM {from}");
    let both_ways = |union: &str, limit: &str| {
        format!(
            "WITH RECURSIVE r(v, d) AS (SELECT CAST(9 AS BIGINT), 0 {union}
             SELECT CASE WHEN e.src = r.v THEN e.dst ELSE e.src END, r.d + 1
             FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v WHERE r.d < 4)
             SELECT * FROM r {limit}"
        )
    };
    let keyed = "WITH RECURSIVE r(v, d) USING KEY (v) AS (SELECT CAST(9 AS BIGINT), 0 UNION
         SELECT n.v, MIN(n.d) FROM (
             SELECT CASE WHEN e.src = r.v THEN e.dst ELSE e.src END AS v, r.d + 1 AS d
             FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v WHERE r.d < 4) AS n
         WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = n.v)
         GROUP BY n.v) SELECT * FROM r";
    // The step has another join, which does not read the recursion.
    let with_other = |other: &str| {
        format!(
            "WITH RECURSIVE r(v, d) AS (SELECT CAST(9 AS BIGINT), 0 UNION
             SELECT n.v, n.d FROM (
                 SELECT CASE WHEN e.src = r.v THEN e.dst ELSE e.src END AS v, r.d + 1 AS d
                 FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v WHERE r.d < 4) AS n {other})
             SELECT * FROM r"
        )
    };
    for (splits, sql) in [
        (true, with_other("JOIN a ON a.id = n.v")),
        (
            true,
            with_other("LEFT JOIN a ON a.id = n.v AND a.x < 9 WHERE a.id IS NULL"),
        ),
        (
            true,
            with_other("WHERE EXISTS (SELECT 1 FROM a WHERE a.id = n.v)"),
        ),
        (
            true,
            with_other("WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.id = n.v AND a.x < 300)"),
        ),
        (
            true,
            with_other("JOIN (SELECT x, COUNT(*) AS n FROM a GROUP BY x) AS f ON f.x = n.v"),
        ),
        (
            false,
            with_other("JOIN (SELECT id, random() AS n FROM a) AS f ON f.id = n.v AND f.n >= 0"),
        ),
        (
            true,
            "WITH RECURSIVE r(v, d) AS (SELECT CAST(9 AS BIGINT), 0 UNION
             SELECT n.id, r.d + 1 FROM r JOIN edges e ON e.src = r.v OR e.dst = r.v
             JOIN a n ON n.id = CASE WHEN e.src = r.v THEN e.dst ELSE e.src END WHERE r.d < 3)
             SELECT COUNT(*) FROM r"
                .into(),
        ),
        (true, count("a JOIN b ON a.x = b.x OR a.x = b.y")),
        (true, count("a JOIN b ON a.y = b.x OR a.y = b.y")),
        (
            true,
            count("a, b WHERE (a.x = b.x OR b.y = a.y) AND a.id < 900"),
        ),
        (
            true,
            count("a JOIN b ON a.x = b.x OR a.x = b.y OR a.y = b.id"),
        ),
        (
            true,
            count("a JOIN b ON a.x = b.x AND b.id < 90 OR a.x = b.y AND a.y > 3"),
        ),
        (
            true,
            count("a JOIN b ON (a.x = b.x OR a.x = b.y) AND a.id < b.id"),
        ),
        // One side is a result of its own, which both joins read.
        (
            true,
            "SELECT f.x, f.n, b.id FROM (SELECT x, COUNT(*) AS n FROM a GROUP BY x) AS f
             JOIN b ON f.x = b.x OR f.n = b.y"
                .into(),
        ),
        (
            true,
            "SELECT a.id, b.id FROM a JOIN edges e ON e.src = a.id
             JOIN b ON b.x = a.x OR b.x = e.dst WHERE a.id < 1500"
                .into(),
        ),
        // Another reader of the same rows.
        (
            true,
            "WITH w AS MATERIALIZED (SELECT * FROM a WHERE id < 900)
             SELECT (SELECT COUNT(*) FROM w), COUNT(*) FROM w JOIN b ON w.x = b.x OR w.x = b.y"
                .into(),
        ),
        (true, both_ways("UNION", "")),
        (true, both_ways("UNION ALL", "")),
        (true, keyed.into()),
        // An alternative without a key, other joins, and few rows.
        (false, count("a JOIN b ON a.x = b.x OR a.id < 3")),
        (false, count("a LEFT JOIN b ON a.x = b.x OR a.x = b.y")),
        (
            false,
            "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.x = b.x OR a.x = b.y)".into(),
        ),
        (
            false,
            count("a JOIN b ON a.x = b.id OR a.y = b.id WHERE a.id < 4 AND b.id < 4"),
        ),
        // An alternative that can fail must not run more often.
        (
            false,
            count("a JOIN b ON a.x = b.x OR a.x = 10 / (b.x + 1)"),
        ),
    ] {
        assert_opt_equiv(&mut s, &sql, false);
        let plan = explain_logical(&mut s, &sql);
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::OrJoins));
        let without = explain_logical(&mut s, &sql);
        db.switch_off_for_tests(None);
        assert_eq!(plan != without, splits, "{sql}\n{plan}");
        // The new rows first meet the edges, and not all rows of the other table.
        assert!(
            !sql.contains("JOIN a n ON") || !plan.contains("kind=Cross"),
            "{plan}"
        );
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// PL-14.
#[test]
fn a_window_keeps_only_the_rows_that_a_filter_on_their_number_needs() {
    let dir = temp_dir("first_of_partition");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE o (id BIGINT PRIMARY KEY, customer BIGINT, created BIGINT, note VARCHAR);
         CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR);
         INSERT INTO o SELECT g, g * 7919 % 300, g * 104729 % 1000, 'note ' || g
             FROM generate_series(1, 9000) AS g;
         INSERT INTO c SELECT g, 'customer ' || g FROM generate_series(1, 400) AS g",
    )
    .unwrap();
    let numbered = |function: &str, condition: &str| {
        format!(
            "SELECT customer, id, n FROM (SELECT customer, id, {function} OVER
             (PARTITION BY customer ORDER BY created DESC, id) AS n FROM o) AS t WHERE {condition}"
        )
    };
    let row_number = |condition: &str| numbered("ROW_NUMBER()", condition);
    for (first, sql) in [
        (Some("1"), row_number("n = 1")),
        (Some("3"), row_number("n <= 3")),
        (Some("3"), row_number("n < 4")),
        (Some("3"), row_number("4 > n AND id % 2 = 0")),
        (Some("2"), row_number("2 = n")),
        (Some("3"), row_number("n BETWEEN 2 AND 3")),
        (Some("0"), row_number("n <= 0")),
        (
            Some("1"),
            "SELECT DISTINCT ON (customer) customer, id FROM o ORDER BY customer, created, id"
                .into(),
        ),
        (
            Some("2"),
            "SELECT c.name, f.id FROM c, LATERAL (SELECT id FROM o WHERE customer = c.id
             ORDER BY created, id LIMIT 2) AS f"
                .into(),
        ),
        (
            Some("1"),
            "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY created, id) AS n FROM o) AS t
             WHERE n = 1"
                .into(),
        ),
        // Other rows are needed: for a frame that looks ahead, for equal ranks, and for other readers.
        (None, numbered("RANK()", "n <= 2")),
        (None, numbered("COUNT(*)", "n <= 2")),
        (None, row_number("n > 2")),
        (None, row_number("n <= id")),
        (None, row_number("n <= 2 OR id = 3")),
        (
            None,
            "SELECT id, later FROM (SELECT id, ROW_NUMBER() OVER w AS n, LEAD(id) OVER w AS later
             FROM o WINDOW w AS (PARTITION BY customer ORDER BY created, id)) AS t WHERE n = 1"
                .into(),
        ),
        (
            None,
            "WITH t AS MATERIALIZED (SELECT id, ROW_NUMBER() OVER (PARTITION BY customer
             ORDER BY created, id) AS n FROM o)
             SELECT (SELECT COUNT(*) FROM t), COUNT(*) FROM t WHERE n = 1"
                .into(),
        ),
        // Nearly all rows are the first ones, or sorting is as cheap.
        (
            None,
            "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY id ORDER BY created) AS n
             FROM o) AS t WHERE n = 1"
                .into(),
        ),
        (None, row_number("n <= 33")),
    ] {
        assert_opt_equiv(&mut s, &sql, false);
        let plan = explain_logical(&mut s, &sql);
        let found = plan.split(", first=").nth(1);
        let found = found.map(|rest| rest.split([',', ']', ' ']).next().unwrap());
        assert_eq!(found, first, "{sql}\n{plan}");
    }
    // A parameter decides when the statement runs.
    let plan = s.prepare(&row_number("n <= $1")).unwrap();
    assert!(plan.plan().explain().contains("first=$"));
    for (most, rows) in [
        (Value::Int64(2), 600),
        (Value::Int64(-1), 0),
        (Value::Int64(i64::MAX), 9000),
        (Value::Null, 0),
    ] {
        let found = query_rows(
            s.execute_prepared(&plan, std::slice::from_ref(&most))
                .unwrap(),
        );
        assert_eq!(found.len(), rows, "{most:?}");
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// PL-11.
#[test]
fn joins_of_other_kinds_take_part_in_the_order() {
    let dir = temp_dir("outer_join_order");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE o (id BIGINT PRIMARY KEY, customer BIGINT, product BIGINT, note BIGINT);
         CREATE TABLE c (id BIGINT PRIMARY KEY, name VARCHAR);
         CREATE TABLE p (id BIGINT PRIMARY KEY, kind BIGINT);
         CREATE TABLE n (id BIGINT PRIMARY KEY, body VARCHAR);
         INSERT INTO o SELECT g, g % 700, g % 500, g * 2 FROM generate_series(1, 20000) AS g;
         INSERT INTO c SELECT g, 'customer ' || g FROM generate_series(0, 690) AS g;
         INSERT INTO p SELECT g, g % 250 FROM generate_series(0, 499) AS g;
         INSERT INTO n SELECT g, 'note ' || g FROM generate_series(1, 30000) AS g",
    )
    .unwrap();
    // Only some products are wanted, so their join comes before the others.
    for (changes, sql) in [
        (
            true,
            "SELECT o.id, n.body FROM o LEFT JOIN n ON n.id = o.note JOIN p ON p.id = o.product
             WHERE p.kind = 7",
        ),
        (
            true,
            "SELECT o.id, n.body, c.name FROM o LEFT JOIN n ON n.id = o.note
             LEFT JOIN c ON c.id = o.customer JOIN p ON p.id = o.product WHERE p.kind = 7",
        ),
        (
            true,
            "SELECT o.id FROM (SELECT * FROM o WHERE EXISTS (SELECT 1 FROM n WHERE n.id = o.note)) AS o
             JOIN p ON p.id = o.product WHERE p.kind = 7",
        ),
        (
            true,
            "SELECT o.id FROM (SELECT * FROM o WHERE NOT EXISTS (SELECT 1 FROM n WHERE n.id = o.note)) AS o
             JOIN p ON p.id = o.product WHERE p.kind = 7",
        ),
        // A condition without a column of its own side, and one that needs two tables which nothing else
        // connects.
        (
            true,
            "SELECT o.id, p.id FROM (SELECT * FROM o WHERE EXISTS (SELECT 1 FROM n WHERE o.note < 90)) AS o
             JOIN p ON p.id = o.product WHERE p.kind = 7",
        ),
        (
            false,
            "SELECT p.id, c.id FROM p, c WHERE p.kind = 7 AND c.id < 40
             AND EXISTS (SELECT 1 FROM o WHERE o.product = p.id AND o.customer = c.id)",
        ),
        (
            false,
            "SELECT p.id, c.id, o.id FROM (SELECT * FROM p WHERE kind = 7) AS p
             CROSS JOIN (SELECT * FROM c WHERE id < 40) AS c
             LEFT JOIN o ON o.product = p.id AND o.customer = c.id",
        ),
        // `DISTINCT` must not see the columns that only the joins need.
        (
            true,
            "SELECT DISTINCT * FROM (SELECT o.customer, p.kind FROM
             (SELECT customer, product FROM o WHERE EXISTS (SELECT 1 FROM n WHERE n.id = o.note)) AS o
             JOIN p ON p.id = o.product WHERE p.kind = 7) AS t",
        ),
        // A filter on the rows of the left join stays between the joins.
        (
            false,
            "SELECT DISTINCT o.customer FROM o LEFT JOIN n ON n.id = o.note JOIN p ON p.id = o.product
             WHERE p.kind = 7 AND (n.body IS NULL OR n.body > 'note 3')",
        ),
        // The later join uses a column that the left join returns.
        (
            false,
            "SELECT o.id, p.kind FROM o LEFT JOIN n ON n.id = o.note JOIN p ON p.id = n.id - o.id",
        ),
        // Another order could divide by a value that the join with `p` removes, or the other way around.
        (
            false,
            "SELECT o.id, n.body FROM o LEFT JOIN n ON n.id = 10 / (o.product + 1)
             JOIN p ON p.id = o.product WHERE p.kind = 7",
        ),
        (
            false,
            "SELECT o.id, n.body FROM o FULL JOIN n ON n.id = o.note JOIN p ON p.id = o.product
             WHERE p.kind = 7",
        ),
    ] {
        assert_opt_equiv(&mut s, sql, false);
        let now = explain_logical(&mut s, sql);
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::OuterJoinOrder));
        let before = explain_logical(&mut s, sql);
        db.switch_off_for_tests(None);
        assert_eq!(now != before, changes, "{sql}\n{now}\n{before}");
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// PL-11.
#[test]
fn a_subquery_with_few_rows_is_read_first() {
    let dir = temp_dir("inside_out");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE o (id BIGINT PRIMARY KEY, customer BIGINT, short INT, rate DOUBLE, state BIGINT, name VARCHAR);
         CREATE INDEX o_state ON o (state);
         CREATE TABLE c (id BIGINT PRIMARY KEY, rate DOUBLE, name VARCHAR);
         CREATE INDEX c_rate ON c (rate);
         CREATE INDEX c_name ON c (name);
         INSERT INTO o SELECT g, g % 300, g % 300, g % 300, g % 2000, 'c' || g % 300
             FROM generate_series(1, 10000) AS g;
         INSERT INTO c SELECT g, g, 'c' || g FROM generate_series(1, 20000) AS g",
    )
    .unwrap();
    for (changes, sql) in [
        (
            true,
            "SELECT name FROM c WHERE id IN (SELECT customer FROM o WHERE state = 7)",
        ),
        (
            true,
            "SELECT name FROM c WHERE EXISTS (SELECT 1 FROM o WHERE customer = c.id AND state = 7)",
        ),
        (
            true,
            "SELECT * FROM c WHERE id IN (SELECT short FROM o WHERE state = 7)",
        ),
        (
            true,
            "SELECT id FROM c WHERE name IN (SELECT name FROM o WHERE state = 7)",
        ),
        (
            true,
            "SELECT COUNT(*) FROM c WHERE id IN (SELECT customer + 1 FROM o WHERE state = 7)",
        ),
        // Nearly all rows have a match.
        (false, "SELECT name FROM c WHERE id IN (SELECT id FROM o)"),
        // 0.0 and -0.0 are two values that are equal.
        (
            false,
            "SELECT id FROM c WHERE rate IN (SELECT rate FROM o WHERE state = 7)",
        ),
        (
            false,
            "SELECT name FROM c WHERE id NOT IN (SELECT id FROM o WHERE state = 7)",
        ),
        (
            false,
            "SELECT name FROM c WHERE EXISTS (SELECT 1 FROM o WHERE customer = c.id AND state = 7 AND o.name < c.name)",
        ),
        // The division is evaluated for the same rows in both plans.
        (
            true,
            "SELECT name FROM c WHERE id IN (SELECT 10 / customer FROM o WHERE state = 7)",
        ),
    ] {
        assert_opt_equiv(&mut s, sql, false);
        let now = explain_logical(&mut s, sql);
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::InsideOut));
        let before = explain_logical(&mut s, sql);
        db.switch_off_for_tests(None);
        assert_eq!(now != before, changes, "{sql}\n{now}\n{before}");
        if changes {
            assert!(!now.contains("kind=Semi"), "{now}");
            assert!(now.contains("look up left side"), "{now}");
        }
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// PL-10.
#[test]
fn only_the_groups_that_a_join_needs_are_computed() {
    let dir = temp_dir("needed_groups");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE o (id BIGINT PRIMARY KEY, customer BIGINT, total BIGINT, rate DOUBLE);
         CREATE INDEX o_customer ON o (customer);
         CREATE INDEX o_rate ON o (rate);
         CREATE TABLE c (id BIGINT PRIMARY KEY, country BIGINT, rate DOUBLE, name VARCHAR);
         INSERT INTO o SELECT g, g % 2000, g % 77, g % 2000 FROM generate_series(1, 20000) AS g;
         INSERT INTO c SELECT g, g % 400, g, 'c' || g FROM generate_series(0, 2100) AS g",
    )
    .unwrap();
    let counted = "(SELECT customer, COUNT(*) AS n, SUM(total) AS t FROM o GROUP BY customer) AS g";
    for (changes, sql) in [
        (true, format!("SELECT c.name, g.n, g.t FROM c JOIN {counted} ON g.customer = c.id WHERE c.country = 7")),
        (true, format!("SELECT c.name, g.n FROM c LEFT JOIN {counted} ON g.customer = c.id WHERE c.country = 7")),
        (true, format!("SELECT c.name, g.n FROM c JOIN {counted} ON g.customer = c.id WHERE c.country = 7 AND g.n > 3")),
        // A correlated subquery only counts the rows of its own customers anyway.
        (false, "SELECT c.name, (SELECT COUNT(*) FROM o WHERE customer = c.id) FROM c WHERE c.country = 7".into()),
        (
            true,
            "SELECT c.name, g.id FROM c JOIN (SELECT id, customer, ROW_NUMBER() OVER (PARTITION BY customer
             ORDER BY total, id) AS r FROM o) AS g ON g.customer = c.id WHERE c.country = 7 AND g.r = 1"
                .into(),
        ),
        (
            true,
            "SELECT c.name, g.customer FROM c JOIN (SELECT DISTINCT customer, total FROM o) AS g
             ON g.customer = c.id WHERE c.country = 7"
                .into(),
        ),
        // Nearly all groups are needed.
        (false, format!("SELECT c.name, g.n FROM c JOIN {counted} ON g.customer = c.id")),
        // All rows of `g` come out.
        (false, format!("SELECT c.name, g.n FROM (SELECT * FROM c WHERE country = 7) AS c RIGHT JOIN {counted} ON g.customer = c.id")),
        // The key is no group, but a result.
        (false, format!("SELECT c.name, g.n FROM c JOIN {counted} ON g.n = c.id WHERE c.country = 7")),
        // Each window function sees all rows.
        (
            false,
            "SELECT c.name, g.id FROM c JOIN (SELECT id, customer, ROW_NUMBER() OVER (ORDER BY id) AS r
             FROM o) AS g ON g.customer = c.id WHERE c.country = 7"
                .into(),
        ),
        // 0.0 and -0.0 are equal, but may be two groups.
        (
            false,
            "SELECT c.name, g.n FROM c JOIN (SELECT rate, COUNT(*) AS n FROM o GROUP BY rate) AS g
             ON g.rate = c.rate WHERE c.country = 7"
                .into(),
        ),
    ] {
        assert_opt_equiv(&mut s, &sql, false);
        let now = explain_logical(&mut s, &sql);
        db.switch_off_for_tests(Some(fdb::sql::opt::stats::PlanRule::NeededGroups));
        let before = explain_logical(&mut s, &sql);
        db.switch_off_for_tests(None);
        assert_eq!(now != before, changes, "{sql}\n{now}\n{before}");
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A sample hardly knows how many rows pass a filter that only a few of its rows pass. So rows are
/// not looked up if that is only cheaper when there are as few as expected.
#[test]
fn rows_are_not_looked_up_if_that_is_hardly_cheaper() {
    let dir = temp_dir("hardly_cheaper");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE lists (space BIGINT, id BIGINT, name VARCHAR, PRIMARY KEY (space, id));
         CREATE TABLE tasks (space BIGINT, id BIGINT, list BIGINT, votes BIGINT, PRIMARY KEY (space, id));
         INSERT INTO lists SELECT 1 + g / 500, g % 500, 'list ' || g FROM generate_series(0, 999) AS g;
         INSERT INTO tasks SELECT 1 + g / 50000, g, g % 500, g % 1000 FROM generate_series(0, 99999) AS g",
    )
    .unwrap();
    for table in ["lists", "tasks"] {
        db.refresh_statistics(db.table_id(table).unwrap()).unwrap();
    }
    let explain = |s: &mut SqlSession, sql: &str| -> String {
        let rows = query_rows(s.execute(&format!("EXPLAIN {sql}")).unwrap());
        let lines = rows.iter().map(|row| format!("{:?}\n", row[0]));
        lines.collect()
    };
    let sql = "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list
               WHERE t.space = 1 AND t.votes > 990";
    assert_eq!(assert_opt_equiv(&mut s, sql, false).len(), 450);
    let plan = explain(&mut s, sql);
    assert_eq!(join_methods(&plan), ["hash"], "{plan}");
    // Reading the other table as a whole costs far more than some lookups too many.
    let sql = "SELECT a.id, b.votes FROM tasks a JOIN tasks b ON b.space = a.space AND b.id = a.id
               WHERE a.id >= 99980";
    assert_eq!(assert_opt_equiv(&mut s, sql, false).len(), 20);
    let plan = explain(&mut s, sql);
    assert_ne!(join_methods(&plan), ["hash"], "{plan}");
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The table that comes first has no condition with the next one, and a later join needs both.
#[test]
fn a_cross_join_can_come_before_outer_semi_and_anti_joins() {
    let dir = temp_dir("cross_join_before_outer_joins");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    for (table, rows) in [("a", 3), ("b", 4), ("c", 5), ("d", 6)] {
        s.execute_batch(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT);
             INSERT INTO {table} SELECT g, g % 3, g % 2 FROM generate_series(0, {}) AS g",
            rows - 1
        ))
        .unwrap();
    }
    for (count, rest) in [
        (28, "LEFT JOIN d ON c.k = d.k AND a.v > 0"),
        (21, "LEFT JOIN d ON c.k = d.k AND a.k = d.v"),
        (
            21,
            "WHERE EXISTS (SELECT 1 FROM d WHERE d.k = c.k AND d.v = a.v)",
        ),
        (
            20,
            "WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.v < a.v AND a.k = c.id)",
        ),
        (
            19,
            "WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.k = c.k AND d.v > a.v AND d.id > 3)",
        ),
    ] {
        let sql = format!("SELECT COUNT(*) FROM a CROSS JOIN b LEFT JOIN c ON b.k = c.k {rest}");
        let rows = assert_opt_equiv(&mut s, &sql, false);
        assert_eq!(rows, [[Value::Int64(count)]], "{sql}");
    }
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// ST-16: the planner calculates the rows of a table function like the execution does.
#[test]
fn rows_of_table_functions_are_known_before_they_run() {
    let dir = temp_dir("table_func_rows");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT, list BIGINT[]);
         INSERT INTO t VALUES (1, 3, ARRAY[1, 2]), (2, 0, NULL), (3, 5, ARRAY[7])",
    )
    .unwrap();
    let estimated = |s: &mut SqlSession, from: &str| {
        let plan = explain_logical(s, &format!("SELECT * FROM {from}"));
        let line = plan.lines().find(|line| line.contains("TableFunc ["));
        parse_est_rows(line.expect(&plan)).expect(&plan)
    };
    for from in [
        "generate_series(1, 40000) AS g",
        "generate_series(-5, 20, 4) WITH ORDINALITY AS g",
        "generate_series(20, -5, -4) AS g",
        "generate_series(1 + 1, 10 * 10) AS g",
        "generate_series(CAST(0 AS UINT64), CAST(99 AS UINT64)) AS g",
        "generate_series(TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01', INTERVAL '1 hour') AS g",
        "unnest(ARRAY[1, 2, 3], ARRAY['a', 'b', 'c', 'd', 'e']) AS u",
        "unnest(ARRAY[1, 2, 3] || 4) WITH ORDINALITY AS u",
    ] {
        let count = s.execute(&format!("SELECT COUNT(*) FROM {from}")).unwrap();
        let Value::Int64(rows) = query_rows(count)[0][0] else {
            panic!("{from}");
        };
        assert_eq!(estimated(&mut s, from), rows as f64, "{from}");
    }
    // No rows count as one, as for a table. The others are not known.
    for (from, rows) in [
        ("generate_series(5, 1) AS g", 1.0),
        ("generate_series(1, NULL) AS g", 1.0),
        (
            "generate_series(1, 9223372036854775807) AS g",
            2_f64.powi(63),
        ),
        ("generate_series(1, 5, 0) AS g", 100.0),
        ("t, generate_series(1, t.n) AS g", 300.0),
        ("t, unnest(t.list) AS u", 12.0),
        (
            "generate_series(1, 7 + CAST(random() AS BIGINT)) AS g",
            100.0,
        ),
    ] {
        assert_eq!(estimated(&mut s, from), rows, "{from}");
    }
    // All values are different, so each one finds one at most.
    let plan = explain_logical(
        &mut s,
        "SELECT a.n FROM generate_series(1, 50000) AS a(n) JOIN generate_series(1, 1000) AS b(n) ON a.n = b.n",
    );
    let join = plan.lines().find(|line| line.contains("Join ["));
    assert_eq!(parse_est_rows(join.expect(&plan)), Some(1000.0), "{plan}");
    // The circuit of a view has to come out the same after a restart, so it does not know them.
    let mut circuit = |last: i64| {
        let joins = "JOIN t a ON a.n = g.n JOIN t b ON b.n = a.id";
        let sql = format!(
            "EXPLAIN DBSP SELECT g.n, b.id FROM generate_series(1, {last}) AS g(n) {joins}"
        );
        format!("{:?}", query_rows(s.execute(&sql).unwrap()))
    };
    assert_eq!(circuit(1), circuit(40_000_000));
    let error = s.execute("SELECT * FROM generate_series(1, 5, 0) AS g");
    assert!(error.unwrap_err().to_string().contains("cannot be zero"));
    drop((s, db));
    std::fs::remove_dir_all(&dir).unwrap();
}
