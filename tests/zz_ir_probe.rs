use fdb::sql::binder::{BoundStatement, parse_and_bind};
use fdb::sql::ir::{PlanGraph, lower, validate::validate};
use fdb::sql::opt::stats::TableStatsProvider;
use fdb::sql::opt::{OptimizeConfig, optimize_with_config};
use fdb::{Database, DbConfig, SqlSession};
use std::path::PathBuf;
use std::sync::Arc;

fn tmp(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("fdb_zz_ir_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn setup(tag: &str) -> (Arc<Database>, PathBuf) {
    let dir = tmp(tag);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(db.clone());
    for stmt in [
        "CREATE TABLE t1(k INT PRIMARY KEY, g INT, v INT, w TEXT)",
        "CREATE TABLE t2(k INT PRIMARY KEY, g INT, v INT)",
        "CREATE TABLE t3(k INT PRIMARY KEY, g INT, v INT)",
        "INSERT INTO t1 VALUES (1,1,10,'p'),(2,1,20,'q'),(3,2,NULL,'p'),(4,2,40,NULL),(5,3,10,'r'),(6,NULL,60,'p'),(7,3,NULL,'q'),(8,1,20,'p')",
        "INSERT INTO t2 VALUES (1,1,100),(2,2,200),(3,2,NULL),(4,NULL,400),(5,3,100),(6,9,600)",
        "INSERT INTO t3 VALUES (1,1,7),(2,2,8),(3,3,9),(4,1,10),(5,NULL,11)",
    ] {
        s.execute(stmt).unwrap();
    }
    (db, dir)
}

fn lower_sql(db: &Database, sql: &str) -> PlanGraph {
    let bs = parse_and_bind(db, sql).unwrap();
    let q = match bs {
        BoundStatement::Query(q) => q,
        other => panic!("not a query: {other:?}"),
    };
    lower::lower_query(&q).unwrap()
}

#[test]
fn raw_lowered_plans() {
    let (db, _d) = setup("raw");
    let sqls = [
        "SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z",
        "SELECT * FROM (SELECT 1 UNION ALL SELECT 2) z",
        "SELECT k, (SELECT t1.k FROM t2 LIMIT 1) FROM t1",
        "SELECT 1 UNION ALL SELECT 2",
        "SELECT k FROM t1 EXCEPT SELECT k FROM t2",
        "SELECT k FROM t1 INTERSECT SELECT k FROM t2",
        "SELECT k FROM t1 UNION SELECT k FROM t2",
    ];
    for sql in sqls {
        println!("\n===== {sql}");
        let g = lower_sql(&db, sql);
        println!("{}", g.explain_logical(None));
        match validate(&g, true) {
            Ok(()) => println!("validate(allow_apply=true): OK"),
            Err(e) => println!("validate(allow_apply=true): ERR {e}"),
        }
    }
}

#[test]
fn release_mode_no_validate() {
    let (db, _d) = setup("norel");
    let cfg = OptimizeConfig {
        validate_each_pass: false,
        ..Default::default()
    };
    let provider: &dyn TableStatsProvider = &*db;
    for sql in [
        "SELECT k, (SELECT t1.k FROM t2 LIMIT 1) FROM t1",
        "SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z",
        "SELECT k FROM t1 WHERE k IN (SELECT t1.k FROM t2)",
    ] {
        println!("\n===== {sql}");
        let g = lower_sql(&db, sql);
        match optimize_with_config(g, provider, &cfg) {
            Ok(opt) => println!("{}", opt.explain_logical(None)),
            Err(e) => println!("ERR {e}"),
        }
    }
}
