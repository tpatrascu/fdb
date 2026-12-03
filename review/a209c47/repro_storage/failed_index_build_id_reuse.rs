use fdb::{ColumnDef, DataType, Database, DbConfig, Value};
fn main() {
 let dir="/tmp/fdb-storage-repro-failed-build"; let _=std::fs::remove_dir_all(dir);
 let cfg=DbConfig { page_size:8192,buffer_pool_pages:64,sync_on_commit:true,..Default::default() };
 {
 let db=Database::open(dir,cfg.clone()).unwrap();
 let t=db.create_table("t",vec![ColumnDef::new("k",DataType::VarChar,false),ColumnDef::new("v",DataType::Int64,false)]).unwrap();
 let mut tx=db.begin_txn(); for i in 0..50 { tx.insert(t,vec![Value::VarChar(format!("{:05}{}",i%49,"k".repeat(800))),Value::Int64(i)]).unwrap(); } tx.commit().unwrap();
 println!("failed build {:?}",db.create_index("bad",t,vec![0],true));
 let ix=db.create_index("good",t,vec![1],false).unwrap();
 println!("new index {ix:?}"); let tx=db.begin_txn(); println!("before reopen lookup {:?}",tx.index_get(ix,&[Value::Int64(42)]));
 }
 let db=Database::open(dir,cfg).unwrap();
 let ix=db.index_by_name("good").unwrap().index_id; let tx=db.begin_txn(); println!("after reopen lookup: {:?}",tx.index_get(ix,&[Value::Int64(42)]));
}
