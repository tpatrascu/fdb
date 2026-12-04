use std::sync::Arc;
use fdb::{DbConfig, Database, SqlSession};

#[test]
fn parent_limit_one_leaf_fetches() {
    let dir = std::env::temp_dir().join(format!("fdb_parent_limit_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig { page_size: 8192, buffer_pool_pages: 1024, avg_varlen_budget: 64,
        sync_on_commit: false, ..Default::default() };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (a BIGINT NOT NULL, b VARCHAR NOT NULL)").unwrap();
        for i in 0..4000 {
            s.execute(&format!("INSERT INTO t VALUES ({i}, 'pad-{i}-{}')", "x".repeat(200))).unwrap();
        }
    }
    db.checkpoint().unwrap();
    let before = db.stats().buffer_pool;
    { let mut s = SqlSession::new(Arc::clone(&db));
      println!("PARENT limit1 -> {:?}", s.execute("SELECT a FROM t LIMIT 1").unwrap()); }
    let after = db.stats().buffer_pool;
    println!("PARENT arrow_snapshots delta for LIMIT 1 = {}", after.arrow_snapshots - before.arrow_snapshots);
    let _ = std::fs::remove_dir_all(&dir);
}
