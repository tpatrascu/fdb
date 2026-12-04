//! Review probe for `5035d3c`: does the `opt/rewrite.rs` planning panic leave the
//! `Database` / buffer pool usable (no poisoned locks) when it happens inside an
//! open transaction? Temporarily copied into `tests/` to run, then removed.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

#[test]
fn probe_planning_panic_does_not_poison_database() {
    let dir = std::env::temp_dir().join(format!("fdb_panic_probe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE a (k BIGINT PRIMARY KEY, g BIGINT, v BIGINT)").unwrap();
    s.execute("CREATE TABLE b (k BIGINT PRIMARY KEY, g BIGINT, v BIGINT)").unwrap();
    s.execute("INSERT INTO a VALUES (1,1,10),(2,2,20),(3,2,30)").unwrap();
    s.execute("INSERT INTO b VALUES (1,1,100),(2,2,200)").unwrap();

    s.execute("BEGIN").unwrap();
    s.execute("INSERT INTO a VALUES (9,9,90)").unwrap();

    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let caught = catch_unwind(AssertUnwindSafe(|| {
        s.execute("SELECT a.k FROM a JOIN b ON a.g = b.g AND b.v > 100 WHERE a.k < 5")
    }));
    std::panic::set_hook(prev);
    println!("PROBE-H planning call outcome: {}", match &caught {
        Ok(Ok(_)) => "Ok(rows)".to_string(),
        Ok(Err(e)) => format!("Ok(Err({e}))"),
        Err(_) => "PANICKED (unwound)".to_string(),
    });

    // Is the session/database still usable afterwards?
    println!("PROBE-I post-panic SELECT: {:?}", s.execute("SELECT count(*) FROM a").map(|r| match r {
        SqlResult::Query { rows, .. } => format!("{rows:?}"),
        other => format!("{other:?}"),
    }));
    println!("PROBE-J post-panic ROLLBACK: {:?}", s.execute("ROLLBACK").is_ok());
    println!("PROBE-K post-rollback count: {:?}", s.execute("SELECT count(*) FROM a").map(|r| match r {
        SqlResult::Query { rows, .. } => format!("{rows:?}"),
        other => format!("{other:?}"),
    }));
    println!("PROBE-L post-panic INSERT: {:?}", s.execute("INSERT INTO a VALUES (10,1,1)").is_ok());
    let _: Value = Value::Null;
    let _ = std::fs::remove_dir_all(&dir);
}
