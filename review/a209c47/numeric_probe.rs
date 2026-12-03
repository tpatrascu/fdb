use fdb::{Database,DbConfig,SqlSession,SqlResult,Value};
use std::sync::Arc;
fn rows(r:SqlResult)->Vec<Vec<Value>>{match r{SqlResult::Query{rows,..}=>rows,_=>panic!()}}
fn main(){
 let path=std::env::temp_dir().join(format!("fdb_audit_numeric_{}",std::process::id()));
 let db=Arc::new(Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap());
 let mut s=SqlSession::new(db);
 for typ in ["REAL","DOUBLE"]{
 let t=format!("t_{typ}");
 s.execute(&format!("CREATE TABLE {t}(f {typ})")).unwrap();
 let ins=s.prepare(&format!("INSERT INTO {t} VALUES ($1),($2),($3),($4),($5),($6)" )).unwrap();
 let vals=if typ=="REAL" {vec![Value::Float32(-0.),Value::Float32(0.),Value::Float32(-1.),Value::Float32(1.),Value::Float32(f32::INFINITY),Value::Float32(f32::NAN)]}else{vec![Value::Float64(-0.),Value::Float64(0.),Value::Float64(-1.),Value::Float64(1.),Value::Float64(f64::INFINITY),Value::Float64(f64::NAN)]};
 s.execute_prepared(&ins,&vals).unwrap();
 let mut expected=vec![];
 for op in ["=","<",">","<=",">="]{ for val in &vals {let q=s.prepare(&format!("SELECT _row_id FROM {t} WHERE f {op} $1 ORDER BY _row_id")).unwrap();let r=rows(s.execute_prepared(&q,&[val.clone()]).unwrap());expected.push((op,val.clone(),r));}}
 s.execute(&format!("CREATE INDEX idx_{typ} ON {t}(f)")).unwrap();
 for (op,val,exp) in expected{let q=s.prepare(&format!("SELECT _row_id FROM {t} WHERE f {op} $1 ORDER BY _row_id")).unwrap();let got=rows(s.execute_prepared(&q,&[val.clone()]).unwrap());if got!=exp{println!("{typ} f {op} {val:?}: before={exp:?} indexed={got:?}");}}
 }
}
