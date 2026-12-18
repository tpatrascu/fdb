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
// `src/sql/binder.rs` budgets two dimensions independently along each path of the relational
// tree, because a set-op branch costs far less stack than a nesting level. Keep these mirrored
// with those constants.
// ---------------------------------------------------------------------------------------------

const MAX_RELATION_NESTING_DEPTH: usize = 16;
const MAX_SET_OP_BRANCHES: usize = 32;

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

/// `n` levels of nested `IN (SELECT ...)`. sqlparser rejects this shape itself at ~40 levels.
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

    // Well past sqlparser's own ~24-level subquery cap, either guard may fire first; what is
    // pinned is that it stays a clean error rather than a process abort.
    let err = run_on_stack(
        "very_deep_nesting",
        derived_nesting(60),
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
            for levels in 1..=MAX_RELATION_NESTING_DEPTH {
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
    let inner = nested_wrapping_union(12, 20);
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
