use fdb::{ColumnDef, DataType, Database, DbConfig, Value};
fn main() {
 let dir = "/tmp/fdb-audit-catalog-publication";
 let _ = std::fs::remove_dir_all(dir);
 let cfg = DbConfig {page_size:8192, ..Default::default()};
 let long_name = "x".repeat(9000);
 {
  let db = Database::open(dir, cfg.clone()).unwrap();
  let tid = db.create_table("t", vec![ColumnDef::new("id", DataType::Int64, false)]).unwrap();
  println!("create result={:?}", db.create_index(long_name.clone(),tid,vec![0],true));
  println!("index_exists after error={}", db.index_exists(&long_name));
  let mut txn=db.begin_txn();
  println!("first insert={:?}",txn.insert(tid,vec![Value::Int64(1)]));
  println!("duplicate before reopen rejected={}",txn.insert(tid,vec![Value::Int64(1)]).is_err());
  txn.commit().unwrap();
 }
 {
  let db=Database::open(dir,cfg).unwrap();
  let tid=db.table_id("t").unwrap();
  println!("index_exists after reopen={}",db.index_exists(&long_name));
  let mut txn=db.begin_txn();
  println!("duplicate after reopen accepted={}",txn.insert(tid,vec![Value::Int64(1)]).is_ok());
  txn.commit().unwrap();
 }
}
