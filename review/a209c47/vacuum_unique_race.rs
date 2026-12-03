use fdb::{Database,DbConfig,ColumnDef,DataType,Value};
use std::sync::{Arc,atomic::{AtomicBool, Ordering}};
fn main(){
 let path=format!("/tmp/fdb-audit-vacuum-race-{}",std::process::id());
 let db=Arc::new(Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap());
 let table=db.create_table("t",vec![ColumnDef::new("k",DataType::Int64,false)]).unwrap();
 let idx=db.create_index("i",table,vec![0],true).unwrap();
 let mut t=db.begin_owned_txn();
 let rid=t.insert(table,vec![Value::Int64(0)]).unwrap();
 let stop=Arc::new(AtomicBool::new(false));
 let th={let db=db.clone();let stop=stop.clone();std::thread::spawn(move||{let mut n=0;while !stop.load(Ordering::Relaxed){db.vacuum(table).unwrap();n+=1;}n})};
 for n in 0..200_000 {
   let v=Value::Int64(n%2);
   t.update(table,rid,&[(0,v.clone())]).unwrap();
   let ids=t.index_get(idx,&[v.clone()]).unwrap();
   if !ids.contains(&rid){
    stop.store(true,Ordering::Relaxed);let vacs=th.join().unwrap();
    println!("CONFIRMED missing live key at iteration {n}, vacuum passes {vacs}, row {:?}, index {:?}",t.get(table,rid).unwrap(),ids);
    t.commit().unwrap(); db.checkpoint().unwrap();drop(db);
    let reopened=Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap();let r=reopened.begin_txn();
    println!("after reopen: row {:?}, index {:?}",r.get(table,rid).unwrap(),r.index_get(idx,&[v.clone()]).unwrap()); drop(r); let mut dupe=reopened.begin_txn();println!("duplicate unique key insert: {:?}", dupe.insert(table,vec![v]));
    return;
   }
 }
 stop.store(true,Ordering::Relaxed);println!("no reproduction, vacuums {}",th.join().unwrap());
}
