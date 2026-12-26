use fdb::sql::binder::{BoundStatement, parse_and_bind};
use fdb::sql::ir::lower;
use fdb::sql::ir::validate::validate;
use fdb::sql::opt::stats::TableStatsProvider;
use fdb::sql::opt::{OptimizeConfig, optimize_with_config};
use fdb::{Database, DbConfig, SqlSession};
use std::path::PathBuf;
use std::sync::Arc;

fn setup(tag: &str) -> Arc<Database> {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("fdb_zz_rec_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE t1(k INT PRIMARY KEY, g INT, v INT, w TEXT)")
        .unwrap();
    s.execute("INSERT INTO t1 VALUES (1,1,10,'p'),(2,1,20,'q')")
        .unwrap();
    db
}

/// STAGE=bind|lower|validate|optimize  N=<terms>  OP=AND|OR|PAREN  STACK=<bytes>
#[test]
fn stage_recursion_one_shot() {
    let stage = std::env::var("STAGE").unwrap_or_else(|_| "lower".into());
    let n: usize = std::env::var("N")
        .map(|v| v.parse().unwrap())
        .unwrap_or(100);
    let op = std::env::var("OP").unwrap_or_else(|_| "AND".into());
    let stack: usize = std::env::var("STACK")
        .map(|v| v.parse().unwrap())
        .unwrap_or(1 << 20);
    let db = setup("oneshot");
    let db2 = db.clone();
    let sql = match op.as_str() {
        "OR" => format!(
            "SELECT k FROM t1 WHERE {}",
            (0..n)
                .map(|i| format!("k = {i}"))
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
        "PLUS" => format!(
            "SELECT {} FROM t1",
            (0..n)
                .map(|i| format!("{i}"))
                .collect::<Vec<_>>()
                .join(" + ")
        ),
        "UNION" => union_all_chain(n),
        "MIXED" => {
            let levels: usize = std::env::var("LEVELS")
                .map(|v| v.parse().unwrap())
                .unwrap_or(1);
            let branches: usize = std::env::var("BRANCHES")
                .map(|v| v.parse().unwrap())
                .unwrap_or(1);
            nested_wrapping_union(levels, branches)
        }
        "SUBQ" => in_subquery_chain(n),
        "DERIVED" => derived_nesting(n),
        _ => format!(
            "SELECT k FROM t1 WHERE {}",
            (0..n)
                .map(|i| format!("k <> {i}"))
                .collect::<Vec<_>>()
                .join(" AND ")
        ),
    };
    if stage == "execute" {
        let sql2 = sql.clone();
        let r = std::thread::Builder::new()
            .stack_size(stack)
            .spawn(move || SqlSession::new(db2).execute(&sql2))
            .unwrap()
            .join()
            .unwrap();
        println!(
            "OK stage=execute n={n} op={op} stack={stack} ok={}",
            r.is_ok()
        );
        if let Err(e) = r {
            println!("ERRMSG {e}");
        }
        return;
    }
    let stage2 = stage.clone();
    let h = std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            let bs = parse_and_bind(&db2, &sql).unwrap();
            if stage2 == "bind" {
                return;
            }
            let q = match bs {
                BoundStatement::Query(q) => q,
                _ => panic!(),
            };
            let g = lower::lower_query(&q).unwrap();
            if stage2 == "lower" {
                return;
            }
            if stage2 == "validate" {
                validate(&g, true).unwrap();
                return;
            }
            let cfg = OptimizeConfig {
                validate_each_pass: false,
                ..Default::default()
            };
            let p: &dyn TableStatsProvider = &*db2;
            let _ = optimize_with_config(g, p, &cfg).unwrap();
        })
        .unwrap();
    h.join().unwrap();
    println!("OK stage={stage} n={n} op={op} stack={stack}");
}

// ---------------------------------------------------------------------------------------------
// `F-030`: relational-nesting shapes and the two budgets that bound them.
//
// `src/sql/binder/budget.rs` budgets two dimensions independently along each path of the relational
// tree, because a set-op branch costs far less stack than a nesting level. Keep these mirrored
// with those constants.
// ---------------------------------------------------------------------------------------------

const MAX_RELATION_NESTING_DEPTH: usize = 64;
const MAX_SET_OP_BRANCHES: usize = 65;

/// `SELECT ... UNION ALL SELECT ... UNION ALL ...` with `n` branches (depth `n - 1`).
///
/// The shape that matters most: sqlparser parses a flat set-operation chain in a loop, so its
/// own recursion counter never trips and only `MAX_SET_OP_BRANCHES` bounds the recursion.
fn union_all_chain(n: usize) -> String {
    (0..n)
        .map(|i| format!("SELECT k FROM t1 WHERE k = {i}"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// `n` levels of nested derived tables (depth `n`).
fn derived_nesting(n: usize) -> String {
    let mut q = String::from("SELECT k FROM t1");
    for _ in 0..n {
        q = format!("SELECT k FROM ({q}) AS d");
    }
    q
}

/// `n` levels of nested `IN (SELECT ...)`. Includes an expression subquery at each level.
fn in_subquery_chain(n: usize) -> String {
    let mut q = String::from("SELECT k FROM t1 WHERE k = 1");
    for _ in 0..n {
        q = format!("SELECT k FROM t1 WHERE k IN ({q})");
    }
    q
}

/// `levels` nested derived tables wrapping a `branches`-wide union chain: the shape that puts
/// both dimensions on one stack path at once, which is what the combined frontier must cover.
fn nested_wrapping_union(levels: usize, branches: usize) -> String {
    let mut q = format!("SELECT k FROM ({}) AS u0", union_all_chain(branches));
    for i in 0..levels.saturating_sub(1) {
        q = format!("SELECT k FROM ({q}) AS m{i}");
    }
    q
}

/// Run `sql` to completion on a thread with `stack` bytes, returning the session result.
///
/// 2 MiB is the minimum stack both budgets are calibrated for (Rust's default for a spawned
/// thread; the main thread gets 8 MiB). Running the budget tests at exactly that floor is the
/// point: if the guard were set too high, these would abort the whole test process rather than
/// fail, which is precisely the `F-030` defect.
fn run_on_stack(tag: &str, sql: String, stack: usize) -> Result<fdb::SqlResult, fdb::Error> {
    let db = setup(tag);
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || SqlSession::new(db).execute(&sql))
        .unwrap()
        .join()
        .unwrap()
}

const MIN_SUPPORTED_STACK: usize = 2 << 20;

fn query_row_count(result: fdb::SqlResult) -> usize {
    match result {
        fdb::SqlResult::Query { rows, .. } => rows.len(),
        other => panic!("expected a query result, got {other:?}"),
    }
}

#[test]
fn set_op_chain_past_its_budget_is_rejected_instead_of_overflowing_the_stack() {
    // A flat chain is the one shape sqlparser never bounds, so pre-fix these aborted the
    // process. 5000 branches is far past any stack.
    for branches in [MAX_SET_OP_BRANCHES + 1, 100, 400, 5000] {
        let err = run_on_stack(
            &format!("deep_union{branches}"),
            union_all_chain(branches),
            MIN_SUPPORTED_STACK,
        )
        .expect_err("a chain past the budget must be an error, not an abort");
        let message = err.to_string();
        assert!(
            message.contains("set operation chain too long"),
            "branches={branches}: unexpected error: {message}"
        );
    }
}

#[test]
fn set_op_chain_within_its_budget_still_executes() {
    // The budget must not halve the usable query space: a union over a couple of dozen
    // partition tables is ordinary SQL. Each branch matches exactly one seeded row, so the row
    // count pins that the chain really ran rather than being silently truncated.
    let db = setup("ok_union");
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            let mut session = SqlSession::new(db);
            for branches in [2, 17, 18, 24, MAX_SET_OP_BRANCHES] {
                let sql = (0..branches)
                    .map(|_| "SELECT k FROM t1 WHERE k = 1".to_string())
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let rows = query_row_count(
                    session
                        .execute(&sql)
                        .unwrap_or_else(|e| panic!("branches={branches} must execute: {e}")),
                );
                assert_eq!(rows, branches, "branches={branches} returned {rows} rows");
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn relational_nesting_past_its_budget_is_rejected_instead_of_overflowing_the_stack() {
    let err = run_on_stack(
        "deep_nesting",
        derived_nesting(MAX_RELATION_NESTING_DEPTH + 1),
        MIN_SUPPORTED_STACK,
    )
    .expect_err("nesting past the budget must be an error, not an abort");
    assert!(
        err.to_string().contains("query nesting too deep"),
        "unexpected error: {err}"
    );

    // Well past sqlparser's own subquery cap, either guard may fire first; what is
    // pinned is that it stays a clean error rather than a process abort.
    let err = run_on_stack(
        "very_deep_nesting",
        derived_nesting(160),
        MIN_SUPPORTED_STACK,
    )
    .expect_err("very deep nesting must be an error, not an abort");
    let message = err.to_string();
    assert!(
        message.contains("query nesting too deep") || message.contains("recursion limit exceeded"),
        "unexpected error: {message}"
    );
}

#[test]
fn relational_nesting_within_its_budget_still_executes() {
    let rows = query_row_count(
        run_on_stack(
            "ok_nesting",
            derived_nesting(MAX_RELATION_NESTING_DEPTH),
            MIN_SUPPORTED_STACK,
        )
        .expect("nesting at the budget must still execute"),
    );
    assert_eq!(rows, 2, "the fixture has two rows");
}

#[test]
fn combined_frontier_at_both_budgets_never_overflows() {
    // Splitting the budget changes the frontier, so sweep where both dimensions load the same
    // stack path: `levels` nested derived tables wrapping a `branches`-wide chain. Reaching the
    // end of each loop is the guarantee -- an over-budget shape would abort the process.
    let db = setup("frontier");
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            let mut session = SqlSession::new(db);
            let mut cases: Vec<(usize, usize)> = Vec::new();
            // Max set-op width at every allowed nesting depth.
            for levels in [1, 16, 19, 20, 21, 32, 63, MAX_RELATION_NESTING_DEPTH] {
                cases.push((levels, MAX_SET_OP_BRANCHES));
            }
            // Max nesting depth across a range of widths, including the far corner.
            for branches in [1, 2, 8, 16, 24, MAX_SET_OP_BRANCHES] {
                cases.push((MAX_RELATION_NESTING_DEPTH, branches));
            }
            for (levels, branches) in cases {
                let sql = nested_wrapping_union(levels, branches);
                let result = session.execute(&sql);
                assert!(
                    result.is_ok(),
                    "levels={levels} branches={branches} is within both budgets but failed: {:?}",
                    result.err()
                );
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn set_op_branches_accumulate_across_nesting_on_the_same_path() {
    // The counters are cumulative per path, so a chain whose *deepest* branch nests another
    // chain is rejected: those frames really do stack. The same nesting in the chain's last
    // branch is shallow (a left-nested chain's last branch sits at the top) and must still run.
    let inner = nested_wrapping_union(12, 49);
    let tail = " UNION ALL SELECT k FROM t1 WHERE k = 1".repeat(19);

    let err = run_on_stack(
        "cumulative_deep",
        format!("{inner}{tail}"),
        MIN_SUPPORTED_STACK,
    )
    .expect_err("a chain nested inside the deepest branch must exceed the budget");
    assert!(
        err.to_string().contains("set operation chain too long"),
        "unexpected error: {err}"
    );

    let head = "SELECT k FROM t1 WHERE k = 1".to_string() + &tail;
    run_on_stack(
        "cumulative_shallow",
        format!("{head} UNION ALL {inner}"),
        MIN_SUPPORTED_STACK,
    )
    .expect("the same nesting in the shallow last branch must still execute");
}

#[test]
fn nested_subqueries_and_unions_execute_on_two_mib() {
    for (name, sql, rows) in [
        ("in64", in_subquery_chain(64), 1),
        ("derived64", nested_wrapping_union(64, 2), 1),
        ("union64", union_all_chain(65), 2),
    ] {
        let result = run_on_stack(name, sql, MIN_SUPPORTED_STACK).unwrap();
        assert_eq!(query_row_count(result), rows, "{name}");
    }
}

/// `n` nested copies of `template`, whose `{q}` is the next inner query and `{i}` the level.
fn nest(n: usize, template: &str) -> String {
    let mut q = String::from("SELECT k FROM t1 WHERE k = 1");
    for i in 0..n {
        q = template.replace("{i}", &i.to_string()).replace("{q}", &q);
    }
    q
}

#[test]
fn every_subquery_position_nests_to_the_budget_on_two_mib() {
    // `JOIN ON` and `ORDER BY` subqueries lower recursively, and a subquery in `LEFT JOIN ON`
    // is also rewritten at every level above it. Expressions around the subquery multiply the
    // frames per level.
    let cases = [
        (
            "order_by",
            64,
            "SELECT k FROM t1 WHERE k = 1 ORDER BY ({q}), k LIMIT 1",
        ),
        (
            "join_on",
            64,
            "SELECT a{i}.k FROM t1 a{i} JOIN t1 b{i} ON a{i}.k = b{i}.k AND a{i}.k IN ({q})",
        ),
        (
            "join_on_exists",
            64,
            "SELECT a{i}.k FROM t1 a{i} JOIN t1 b{i} ON a{i}.k = b{i}.k AND a{i}.k = 1 AND EXISTS ({q})",
        ),
        (
            "left_join_on",
            32,
            "SELECT a{i}.k FROM t1 a{i} LEFT JOIN t1 b{i} ON a{i}.k = b{i}.k \
             AND abs(abs(1 + (1 + (CASE WHEN b{i}.k IN ({q}) THEN 1 ELSE 0 END)))) > 0 \
             WHERE a{i}.k = 1",
        ),
        ("select_list", 64, "SELECT ({q}) + 0 + 0 + 0 + 0 + 0 AS k"),
        (
            "having",
            64,
            "SELECT max(k) AS k FROM t1 GROUP BY g HAVING max(k) > ({q})",
        ),
        (
            "correlated",
            64,
            "SELECT c{i}.k FROM t1 c{i} WHERE c{i}.k = 1 \
             AND EXISTS (SELECT 1 FROM ({q}) d{i} WHERE d{i}.k <= c{i}.k)",
        ),
        ("cte", 64, "WITH c{i} AS ({q}) SELECT k FROM c{i}"),
    ];
    let db = setup("positions");
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            let mut session = SqlSession::new(db);
            for (name, levels, template) in cases {
                let sql = nest(levels, template);
                // The only group has `max(k) = 2`, so the second HAVING level is already empty.
                let rows = query_row_count(
                    session
                        .execute(&sql)
                        .unwrap_or_else(|e| panic!("{name}: {e}")),
                );
                assert_eq!(rows, usize::from(name != "having"), "{name}");
                session
                    .execute(&format!("EXPLAIN {sql}"))
                    .unwrap_or_else(|e| panic!("EXPLAIN {name}: {e}"));
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn expression_depth_is_bounded_with_and_without_parentheses_on_two_mib() {
    let nested = |open: &str, n: usize, close: &str| {
        format!(
            "SELECT {}k{} FROM t1 WHERE k = 1",
            open.repeat(n),
            close.repeat(n)
        )
    };
    let chain = |n: usize, sep: &str| format!("SELECT {} FROM t1", vec!["1"; n].join(sep));
    let intersect = |n: usize| vec!["SELECT k FROM t1"; n].join(" INTERSECT ");
    let joins = |n: usize| {
        format!(
            "SELECT 1 FROM t1 {}{}",
            "JOIN t1 ".repeat(n),
            "ON true ".repeat(n)
        )
    };
    let db = setup("expressions");
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            let mut session = SqlSession::new(db);
            for (sql, rows) in [
                (nested("- ", 120, ""), 1),
                (nested("abs(", 120, ")"), 1),
                (nested("CASE WHEN k = 1 THEN ", 120, " ELSE 2 END"), 1),
                (
                    format!("SELECT k FROM t1 WHERE {}k = 1", "NOT ".repeat(120)),
                    1,
                ),
                // Two semi joins per level of the same pipeline.
                (intersect(MAX_SET_OP_BRANCHES), 2),
            ] {
                let result = session.execute(&sql);
                assert_eq!(query_row_count(result.unwrap()), rows, "{:.60}", sql);
            }
            for (sql, expected) in [
                (nested("- ", 300, ""), "expression nesting too deep"),
                (chain(8_000, " + "), "expression nesting too deep"),
                // Long enough that dropping the syntax tree alone overflowed.
                (chain(50_000, " + "), "statement syntax too deep"),
                (intersect(10_000), "set operation chain too long"),
                (intersect(50_000), "statement syntax too deep"),
                // The parser does not count these against its own limit.
                (joins(2_000), "query nesting too deep"),
                // Each expression is within its own budget, the path is not.
                (
                    nest(16, &format!("SELECT ({{q}}){} AS k", " + 1".repeat(100))),
                    "expression nesting too deep",
                ),
            ] {
                let err = session.execute(&sql).expect_err(expected).to_string();
                assert!(err.contains(expected), "{sql:.60}: {err}");
            }
            // Width is not depth. A bulk insert has far more tokens than the syntax limit.
            let rows: Vec<_> = (10..20_010).map(|k| format!("({k}, 1, -1, 'x')")).collect();
            session
                .execute(&format!("INSERT INTO t1 VALUES {}", rows.join(",")))
                .unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn lowered_subqueries_resolve_every_enclosing_scope() {
    // Subqueries in WHERE, GROUP BY, HAVING and SELECT are lowered ahead of the expression
    // that uses them. Each case reads columns from more than one enclosing query, where a
    // wrong scope would pick another column of the same type and return different rows.
    let db = setup("scopes");
    let mut session = SqlSession::new(db);
    session
        .execute("CREATE TABLE a(k INT PRIMARY KEY, x INT, y INT)")
        .unwrap();
    session
        .execute("CREATE TABLE b(k INT PRIMARY KEY, x INT, y INT)")
        .unwrap();
    session
        .execute("INSERT INTO a VALUES (1,10,100),(2,20,200),(3,20,300)")
        .unwrap();
    session
        .execute("INSERT INTO b VALUES (1,10,7),(2,10,8),(3,20,9),(4,30,1)")
        .unwrap();
    for (sql, expected) in [
        // Two levels up, below another correlated level.
        (
            "SELECT a.k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.x = a.x AND EXISTS \
             (SELECT 1 FROM b c WHERE c.k > b.k AND c.x = a.x)) ORDER BY 1",
            "1",
        ),
        // Through a derived table that itself holds the correlated subquery.
        (
            "SELECT a.k FROM a WHERE a.k IN (SELECT d.k FROM (SELECT b.k FROM b WHERE b.k < 4) d \
             WHERE EXISTS (SELECT 1 FROM b e WHERE e.k = d.k AND e.x = a.x)) ORDER BY 1",
            "1 3",
        ),
        // Before aggregation, after aggregation and in HAVING of the same SELECT.
        (
            "SELECT a.x, sum(a.y), (SELECT count(*) FROM b WHERE b.x = a.x) FROM a \
             WHERE EXISTS (SELECT 1 FROM b WHERE b.x = a.x) GROUP BY a.x \
             HAVING sum(a.y) > (SELECT min(b.y) FROM b WHERE b.x = a.x) ORDER BY 1",
            "10,100,2 20,500,1",
        ),
        // A mark column from the first subquery must not shift the scope of the second.
        (
            "SELECT a.k, CASE WHEN a.x IN (SELECT b.x FROM b WHERE b.k = a.k) THEN 1 ELSE 0 END, \
             (SELECT max(b.y) FROM b WHERE b.x = a.x) FROM a ORDER BY 1",
            "1,1,8 2,0,9 3,1,9",
        ),
        // JOIN ON, with the left side one scope out after the rewrite.
        (
            "SELECT a.k, b.k FROM a LEFT JOIN b ON a.x = b.x AND EXISTS \
             (SELECT 1 FROM b c WHERE c.x = a.x AND c.k > b.k) ORDER BY 1, 2",
            "1,1 2,NULL 3,NULL",
        ),
        (
            "SELECT a.k FROM a ORDER BY (SELECT max(b.y) FROM b WHERE b.x = a.x) DESC, a.k DESC",
            "3 2 1",
        ),
    ] {
        let unoptimized = session.prepare_unoptimized(sql).unwrap();
        for result in [
            session.execute(sql),
            session.execute_prepared(&unoptimized, &[]),
        ] {
            let fdb::SqlResult::Query { rows, .. } =
                result.unwrap_or_else(|e| panic!("{sql}: {e}"))
            else {
                panic!("{sql}: expected rows")
            };
            let rows: Vec<String> = rows
                .iter()
                .map(|r| {
                    r.iter()
                        .map(fdb::sql::types::format_value)
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            assert_eq!(rows.join(" "), expected, "{sql}");
        }
    }
}

/// Stack segments count against `memory_limit_bytes` while a statement uses them, so a deep
/// statement fails cleanly under a small limit. Long but flat statements are unaffected.
#[test]
fn stack_segments_are_charged_to_the_memory_limit() {
    let dir = std::env::temp_dir().join(format!("fdb_zz_rec_charge_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut config = DbConfig::default();
    config.exec.memory_limit_bytes = 1024 * 1024;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let session_db = db.clone();
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            let mut session = SqlSession::new(session_db);
            session
                .execute("CREATE TABLE t1(k INT PRIMARY KEY, g INT, v INT, w TEXT)")
                .unwrap();
            session
                .execute("INSERT INTO t1 VALUES (1,1,10,'p'),(2,1,20,'q')")
                .unwrap();
            let used = session.db().memory_manager().used_bytes();

            let deep = in_subquery_chain(60);
            for attempt in [
                session.execute(&deep).map(|_| ()),
                session
                    .execute(&format!("INSERT INTO t1(k) {deep}"))
                    .map(|_| ()),
                session.execute_stream(&deep).map(|_| ()),
                session
                    .db()
                    .create_materialized_view("mv", &deep, Default::default())
                    .map(|_| ()),
            ] {
                assert!(
                    matches!(attempt, Err(fdb::Error::MemoryLimitExceeded { .. })),
                    "{attempt:?}"
                );
                assert_eq!(session.db().memory_manager().used_bytes(), used);
            }

            let flat = vec!["v <> 5"; 120].join(" AND ");
            let result = session
                .execute(&format!("SELECT k FROM t1 WHERE {flat}"))
                .unwrap();
            assert_eq!(query_row_count(result), 2);
        })
        .unwrap()
        .join()
        .unwrap();

    // The same statement runs under the default limit.
    let result = run_on_stack("charge_ok", in_subquery_chain(60), MIN_SUPPORTED_STACK).unwrap();
    assert!(query_row_count(result) > 0);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The parser's own stack check does not cover every frame, so each depth has to fit the
/// headroom reserved for it. The cheapest text per level is the hardest case.
#[test]
fn parser_recursion_fits_its_reserved_stack_at_every_depth() {
    let db = setup("parse_depths");
    std::thread::Builder::new()
        .stack_size(MIN_SUPPORTED_STACK)
        .spawn(move || {
            for depth in (1..60).chain([100, 200, 383, 400]) {
                for (prefix, open, core, close) in [
                    ("SELECT 1 FROM ", "(", "t1", ")"),
                    ("", "(", "SELECT k FROM t1", ")"),
                    ("SELECT ", "(", "1", ")"),
                    ("SELECT ", "abs(", "1", ")"),
                    ("SELECT ", "- ", "1", ""),
                    ("SELECT k FROM t1 WHERE ", "NOT ", "k = 1", ""),
                    ("SELECT ", "CASE WHEN true THEN ", "1", " END"),
                ] {
                    let (open, close) = (open.repeat(depth), close.repeat(depth));
                    // Reaching the next statement is the assertion: an overflow aborts.
                    let _ = parse_and_bind(&db, &format!("{prefix}{open}{core}{close}"));
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn recursive_branches_lower_strata_and_scoped_key_extensions() {
    let db = setup("g2_scopes");
    let mut s = SqlSession::new(db.clone());
    for sql in [
        "WITH RECURSIVE r(n) AS (SELECT 1::INT UNION SELECT n+1 FROM r WHERE n<3 UNION SELECT 2) SELECT n FROM r ORDER BY n",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT DISTINCT n+1 FROM r LEFT JOIN t1 t ON t.k=r.n WHERE r.n IN (SELECT k FROM t1)) SELECT n FROM r ORDER BY n",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE EXISTS (SELECT 1 FROM t1 t WHERE t.k=r.n)) SELECT n FROM r ORDER BY n",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n+1 FROM r WHERE (SELECT COUNT(*) FROM t1 t WHERE t.k=r.n)>0) SELECT n FROM r ORDER BY n",
        "WITH r AS (WITH RECURSIVE r(n) USING KEY(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM recurring.r WHERE n<3) SELECT * FROM r) SELECT n FROM r ORDER BY n",
        "WITH RECURSIVE r(n) USING KEY(n) AS (SELECT 1 UNION (SELECT n+1 FROM r WHERE n<3 ORDER BY n LIMIT 1)) SELECT n FROM r ORDER BY n",
    ] {
        let fdb::SqlResult::Query { rows, .. } =
            s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
        else {
            panic!()
        };
        assert_eq!(
            rows,
            (1..=3)
                .map(|v| vec![fdb::Value::Int64(v)])
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

#[test]
fn a_long_with_recursive_reference_chain_binds_on_two_mib() {
    // Review 5bd8f2b F-02: ordering the CTEs of a WITH RECURSIVE list by their references
    // recursed once per CTE in a chain, so a long generated list aborted the process.
    const N: usize = 50_000;
    let mut sql = String::from("WITH RECURSIVE ");
    for i in 0..N {
        if i > 0 {
            sql.push_str(", ");
        }
        if i + 1 < N {
            sql.push_str(&format!("c{i} AS (SELECT k FROM c{})", i + 1));
        } else {
            sql.push_str(&format!("c{i} AS (SELECT k FROM t1)"));
        }
    }
    sql.push_str(" SELECT k FROM t1");
    let rows = query_row_count(
        run_on_stack("cte_chain", sql, MIN_SUPPORTED_STACK)
            .expect("a long CTE reference chain must bind"),
    );
    assert_eq!(rows, 2, "the fixture has two rows");
}
