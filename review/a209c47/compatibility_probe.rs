use fdb::{Database,DbConfig,ColumnDef,DataType,Value};
fn main(){
 let args:Vec<String>=std::env::args().collect();
 let db=Database::open(&args[2],DbConfig::default());
 match db{Err(e)=>println!("open failed: {e}"),Ok(db)=>{println!("open succeeded");if args[1]=="create"{let t=db.create_table("t",vec![ColumnDef::new("k",DataType::Int64,false)]).unwrap();let mut tx=db.begin_txn();tx.insert(t,vec![Value::Int64(42)]).unwrap();tx.commit().unwrap();db.checkpoint().unwrap();println!("created and checkpointed");}}}
}
