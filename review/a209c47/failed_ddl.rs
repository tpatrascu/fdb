use fdb::{Database,DbConfig,ColumnDef,DataType,Value};
fn main(){
 let path=format!("/tmp/fdb-audit-failed-ddl-{}",std::process::id());
 let db=Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap();
 let table=db.create_table("t",vec![ColumnDef::new("k",DataType::Int64,false)]).unwrap();
 let name="x".repeat(40000);
 println!("create result {:?}",db.create_index(&name,table,vec![0],true));
 println!("index exists after failed create: {}",db.index_exists(&name));
 {let mut t=db.begin_txn();t.insert(table,vec![Value::Int64(1)]).unwrap();println!("second insert after failed DDL: {:?}", t.insert(table,vec![Value::Int64(1)]).map_err(|e|match e {fdb::Error::UniqueViolation{..}=>"UniqueViolation",_=>"other"}));t.commit().unwrap();}
 drop(db);
 let reopened=Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap();
 println!("index exists after reopen: {}",reopened.index_exists(&name));
 let mut t=reopened.begin_txn();println!("same key insert after reopen: {:?}",t.insert(table,vec![Value::Int64(1)]));
}
