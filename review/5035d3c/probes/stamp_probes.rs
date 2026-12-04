//! Review probes for `5035d3c` (prepared-statement invalidation stamps across the
//! new PlanGraph node types). Temporarily copied into `tests/` to run, then removed.
use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    p.push(format!("fdb_stamp_probe_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn probe_stamps_cte_and_view_paths() {
    let dir = temp_dir("stamps");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE t (k BIGINT PRIMARY KEY, v BIGINT)").unwrap();
    s.execute("INSERT INTO t VALUES (1,10),(2,20),(3,30)").unwrap();

    // (a) prepared statement over a multi-use CTE (spooled) -> ALTER TABLE must invalidate.
    let st = s
        .prepare("WITH c AS (SELECT k, v FROM t) SELECT c1.k, c2.v FROM c c1 JOIN c c2 ON c1.k = c2.k")
        .unwrap();
    let before = rows(s.execute_prepared(&st, &[]).unwrap());
    assert_eq!(before.len(), 3, "cte join rows: {before:?}");
    s.execute("ALTER TABLE t ADD COLUMN w VARCHAR").unwrap();
    let after = s.execute_prepared(&st, &[]);
    println!("PROBE-A cte-spool after ALTER: {after:?}");

    // (b) prepared statement over a set operation -> ALTER TABLE must invalidate.
    let st2 = s.prepare("SELECT k FROM t UNION SELECT v FROM t").unwrap();
    let _ = s.execute_prepared(&st2, &[]).unwrap();
    s.execute("ALTER TABLE t ADD COLUMN w2 VARCHAR").unwrap();
    println!("PROBE-B setop after ALTER: {:?}", s.execute_prepared(&st2, &[]));

    // (c) prepared statement whose plan used an index -> DROP INDEX must invalidate.
    s.execute("CREATE INDEX iv ON t(v)").unwrap();
    let st3 = s.prepare("SELECT k FROM t WHERE v = 20").unwrap();
    let _ = s.execute_prepared(&st3, &[]).unwrap();
    s.execute("DROP INDEX iv").unwrap();
    println!("PROBE-C index plan after DROP INDEX: {:?}", s.execute_prepared(&st3, &[]));

    // (d) prepared statement over a materialized view -> DROP must invalidate.
    s.execute("CREATE MATERIALIZED VIEW mv AS SELECT v, count(*) AS n FROM t GROUP BY v").unwrap();
    let st4 = s.prepare("SELECT v, n FROM mv").unwrap();
    let _ = s.execute_prepared(&st4, &[]).unwrap();
    s.execute("DROP MATERIALIZED VIEW mv").unwrap();
    println!("PROBE-D matview after DROP: {:?}", s.execute_prepared(&st4, &[]));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_single_join_multirow_and_mark() {
    let dir = temp_dir("single");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE o (k BIGINT PRIMARY KEY, g BIGINT)").unwrap();
    s.execute("CREATE TABLE i (g BIGINT, v BIGINT)").unwrap();
    s.execute("INSERT INTO o VALUES (1,1),(2,2)").unwrap();
    s.execute("INSERT INTO i VALUES (1,10),(1,11),(2,20)").unwrap();
    // correlated scalar subquery with >1 match must error (Single join cardinality check)
    println!(
        "PROBE-E correlated scalar >1 row: {:?}",
        s.execute("SELECT k, (SELECT v FROM i WHERE i.g = o.g) FROM o")
    );
    // uncorrelated scalar subquery with >1 row must error
    println!(
        "PROBE-F uncorrelated scalar >1 row: {:?}",
        s.execute("SELECT k, (SELECT v FROM i) FROM o")
    );
    // 3-valued IN in expression position
    println!(
        "PROBE-G mark IN: {:?}",
        rows(s.execute("SELECT k, g IN (SELECT g FROM i) FROM o").unwrap())
    );
    let _ = std::fs::remove_dir_all(&dir);
}
