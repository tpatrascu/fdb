use fdb::{ColumnDef, DataType, Database, DbConfig, Value};
fn main() {
 let dir="/tmp/fdb-storage-repro-id"; let _=std::fs::remove_dir_all(dir);
 let cfg=DbConfig { page_size:8192,buffer_pool_pages:64,sync_on_commit:true,..Default::default() };
 {
 let db=Database::open(dir,cfg.clone()).unwrap();
 let t=db.create_table("old",vec![ColumnDef::new("k",DataType::VarChar,false)]).unwrap();
 let ix=db.create_index("old_idx",t,vec![0],false).unwrap();
 let mut tx=db.begin_txn(); for i in 0..50 { tx.insert(t,vec![Value::VarChar(format!("{i:05}{}","k".repeat(800)))]).unwrap(); } tx.commit().unwrap();
 println!("first index {ix:?}"); db.drop_table("old").unwrap();
 }
 {
 let db=Database::open(dir,cfg.clone()).unwrap();
 let t=db.create_table("new",vec![ColumnDef::new("k",DataType::Int64,false)]).unwrap();
 let ix=db.create_index("new_idx",t,vec![0],false).unwrap();
 println!("second index {ix:?}"); let mut tx=db.begin_txn(); tx.insert(t,vec![Value::Int64(42)]).unwrap(); tx.commit().unwrap();
 }
 let db=Database::open(dir,cfg).unwrap();
 let ix=db.all_indexes()[0].index_id; let tx=db.begin_txn(); println!("lookup: {:?}",tx.index_get(ix,&[Value::Int64(42)]));
}
