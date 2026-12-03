use std::sync::Arc;
use fdb::{Database,DbConfig,ColumnDef,DataType,Value,SqlSession,SqlResult,RowId,PageId};
use fdb::page::meta::CatalogData;
use fdb::page::index_page::IndexInternalRef;
use fdb::storage::disk::DiskManager;
fn key(n:usize)->Value { Value::VarChar(format!("{n:05}-{}", "z".repeat(800))) }
fn main(){
 let path=format!("/tmp/fdb_deep_index_probe_{}",std::process::id());
 let cfg=DbConfig{page_size:8192,buffer_pool_pages:16,sync_on_commit:false,..Default::default()};
 let db=Arc::new(Database::open(&path,cfg.clone()).unwrap());
 let tid=db.create_table("t",vec![ColumnDef::new("k",DataType::VarChar,false),ColumnDef::new("v",DataType::Int64,false)]).unwrap();
 let iid=db.create_index("i",tid,vec![0],true).unwrap();
 let mut rid=vec![RowId(0);1000];
 let mut t=db.begin_owned_txn();
 for n in 0..1000 { let v=(n*127)%1000;rid[v]=t.insert(tid,vec![key(v),Value::Int64(v as i64)]).unwrap(); }
 t.commit().unwrap();
 let t=db.begin_owned_txn();for n in 0..1000{ assert_eq!(t.index_get(iid,&[key(n)]).unwrap(),vec![rid[n]]); } t.finish_readonly().unwrap();
 db.checkpoint().unwrap();
 let disk=DiskManager::open_readonly(format!("{path}/data.pax"),8192).unwrap();let cat=CatalogData::read_from(&disk.read_page(PageId(1)).unwrap()).unwrap();let page=disk.read_page(cat.indexes[0].root_page_id).unwrap();let root=IndexInternalRef::new(&page).unwrap();println!("1000 randomized wide keys, root level {}",root.level());assert!(root.level()>=2);
 let mut s=SqlSession::new(db.clone()); let expected=vec![vec![Value::Int64(1000)]];if let SqlResult::Query{rows,..}=s.execute("SELECT COUNT(*) FROM t WHERE k >= '00000'").unwrap(){assert_eq!(rows,expected);}else{panic!()}
 drop(s);drop(db);
 let db=Arc::new(Database::open(&path,cfg).unwrap());let mut s=SqlSession::new(db.clone());for n in 0..1000{let r=s.execute_params("SELECT v FROM t WHERE k=$1",&[key(n)]).unwrap(); if let SqlResult::Query{rows,..}=r{assert_eq!(rows,vec![vec![Value::Int64(n as i64)]]);}else{panic!()}}
 s.execute("DELETE FROM t WHERE v < 500").unwrap();s.execute("VACUUM t").unwrap();db.checkpoint().unwrap();drop(s);drop(db);
 let db=Arc::new(Database::open(&path,DbConfig::default()).unwrap());let mut s=SqlSession::new(db);if let SqlResult::Query{rows,..}=s.execute("SELECT COUNT(*) FROM t WHERE k >= '00000'").unwrap(){assert_eq!(rows,vec![vec![Value::Int64(500)]]);}else{panic!()};println!("all 1000 lookup checks and range/delete/vacuum/reopen passed");
}
