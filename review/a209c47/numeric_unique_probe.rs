use fdb::{Database,DbConfig,SqlSession};use std::sync::Arc;
fn main(){let path=format!("/tmp/fdb_numeric_unique_{}",std::process::id());let mut s=SqlSession::new(Arc::new(Database::open(path,DbConfig::default()).unwrap()));
println!("scalar equality {:?}",s.execute("SELECT CAST('-0.0' AS DOUBLE)=CAST('0.0' AS DOUBLE)"));
s.execute("CREATE TABLE t(f DOUBLE UNIQUE)").unwrap();s.execute("INSERT INTO t VALUES (CAST('-0.0' AS DOUBLE))").unwrap();println!("positive zero unique insert {:?}",s.execute("INSERT INTO t VALUES (CAST('0.0' AS DOUBLE))"));}
