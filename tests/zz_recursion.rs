use fdb::sql::binder::{parse_and_bind, BoundStatement};
use fdb::sql::ir::lower;
use fdb::sql::ir::validate::validate;
use fdb::sql::opt::stats::TableStatsProvider;
use fdb::sql::opt::{optimize_with_config, OptimizeConfig};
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
    s.execute("INSERT INTO t1 VALUES (1,1,10,'p'),(2,1,20,'q')").unwrap();
    db
}

/// STAGE=bind|lower|validate|optimize  N=<terms>  OP=AND|OR|PAREN  STACK=<bytes>
#[test]
fn stage_recursion_one_shot() {
    let stage = std::env::var("STAGE").unwrap_or_else(|_| "lower".into());
    let n: usize = std::env::var("N").map(|v| v.parse().unwrap()).unwrap_or(100);
    let op = std::env::var("OP").unwrap_or_else(|_| "AND".into());
    let stack: usize = std::env::var("STACK").map(|v| v.parse().unwrap()).unwrap_or(1 << 20);
    let db = setup("oneshot");
    let db2 = db.clone();
    let sql = match op.as_str() {
        "OR" => format!(
            "SELECT k FROM t1 WHERE {}",
            (0..n).map(|i| format!("k = {i}")).collect::<Vec<_>>().join(" OR ")
        ),
        "PLUS" => format!(
            "SELECT {} FROM t1",
            (0..n).map(|i| format!("{i}")).collect::<Vec<_>>().join(" + ")
        ),
        _ => format!(
            "SELECT k FROM t1 WHERE {}",
            (0..n).map(|i| format!("k <> {i}")).collect::<Vec<_>>().join(" AND ")
        ),
    };
    let stage2 = stage.clone();
    let h = std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            let bs = parse_and_bind(&db2, &sql).unwrap();
            if stage2 == "bind" { return; }
            let q = match bs { BoundStatement::Query(q) => q, _ => panic!() };
            let g = lower::lower_query(&q).unwrap();
            if stage2 == "lower" { return; }
            if stage2 == "validate" { validate(&g, true).unwrap(); return; }
            let cfg = OptimizeConfig { validate_each_pass: false, ..Default::default() };
            let p: &dyn TableStatsProvider = &*db2;
            let _ = optimize_with_config(g, p, &cfg).unwrap();
        })
        .unwrap();
    h.join().unwrap();
    println!("OK stage={stage} n={n} op={op} stack={stack}");
}
