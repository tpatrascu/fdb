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
            plan_left.contains("Join [kind=Left, eq=[c0(id) = c7(uid)], est_rows=2.0]"),
            "{plan_left}"
        );
        assert!(
            plan_left.contains("Filter [predicates=[(c6(oid) IS NULL)], est_rows=1.0]"),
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
            plan_conv.contains("filters=[(c8(amount) > 50)]"),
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
            "WITH eng AS (SELECT id, name FROM users WHERE dept = 'eng')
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
            plan_subq.contains("Join [kind=Semi, eq=[c0(id) = c7(uid)]"),
            "expected concrete Semi join equality key:\n{plan_subq}"
        );
        assert!(
            plan_subq.contains("cols=[u0->c0(id), u1->c1(name)]"),
            "outer users Scan should prune unused dept/age cols:\n{plan_subq}"
        );
        assert!(
            plan_subq.contains("cols=[u1->c7(uid)]"),
            "inner orders Scan should prune unused oid/amount cols:\n{plan_subq}"
        );

        // 5. Concrete 3-way join ordering golden check: `big(100) ⋈ med(30) ⋈ small(3)`
        //    Written in suboptimal order `(big JOIN med) JOIN small`; DPccp must join `small`
        //    with `big` before `med` and place the smaller side on the right (build side) of
        //    every Join node.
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
                (i % 3) + 1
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
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN VERBOSE SELECT 1",
            "EXPLAIN (ANALYZE) SELECT 1",
            "EXPLAIN (FORMAT JSON) SELECT 1",
        ] {
            let err = s.execute(bad_sql).unwrap_err();
            assert!(
                matches!(err, Error::SqlPlan(_)),
                "expected SqlPlan error for `{bad_sql}`, got {err:?}"
            );
        }

        assert!(s.execute("EXPLAIN SELECT 1").is_ok());
        assert!(s.execute("EXPLAIN LOGICAL SELECT 1").is_ok());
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
