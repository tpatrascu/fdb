use fdb::{Database,DbConfig,SqlSession,SqlResult,Value};
use std::sync::Arc;
fn rows(r:SqlResult)->Vec<Vec<Value>> {match r{SqlResult::Query{rows,..}=>rows,_=>panic!()}}
fn main(){
 let path=std::env::temp_dir().join(format!("fdb_audit_numeric_matrix_{}",std::process::id()));
 let db=Arc::new(Database::open(&path,DbConfig{sync_on_commit:false,..Default::default()}).unwrap());
 let mut s=SqlSession::new(db);
 let iv=vec![Value::Int32(i32::MIN),Value::Int32(-1),Value::Int32(0),Value::Int32(1),Value::Int32(i32::MAX)];
 let lv=vec![Value::Int64(i64::MIN),Value::Int64(-1),Value::Int64(0),Value::Int64(1),Value::Int64(9007199254740993),Value::Int64(i64::MAX)];
 let uv=vec![Value::UInt64(0),Value::UInt64(1),Value::UInt64(9007199254740993),Value::UInt64(u64::MAX)];
 let fv=vec![f32::NEG_INFINITY,-1.5,-1.,-0.,0.,1.,1.5,f32::INFINITY,f32::NAN,f32::from_bits(0xff800001),f32::from_bits(0x7f800001)].into_iter().map(Value::Float32).collect::<Vec<_>>();
 let dv=vec![f64::NEG_INFINITY,-1.5,-1.,-0.,0.,1.,1.00000001,1.5,9007199254740992.,f64::INFINITY,f64::NAN,f64::from_bits(0xfff0000020000001),f64::from_bits(0x7ff0000020000001)].into_iter().map(Value::Float64).collect::<Vec<_>>();
 let tables=vec![("i","INT",iv),("l","BIGINT",lv),("u","UINT64",uv),("f","REAL",fv),("d","DOUBLE",dv)];
 let bounds=tables.iter().flat_map(|(_,_,v)|v.clone()).chain([Value::Null]).collect::<Vec<_>>();
 let mut checked=0;let mut mismatches=0;
 for (t,typ,vals) in tables {
 s.execute(&format!("CREATE TABLE {t}(v {typ})")).unwrap();let ins=s.prepare(&format!("INSERT INTO {t} VALUES ($1)")).unwrap();
 for val in vals.iter().chain([&Value::Null]){s.execute_prepared(&ins,&[val.clone()]).unwrap();}
 s.execute(&format!("CREATE INDEX idx_{t} ON {t}(v)")).unwrap();
 for op in ["=","<",">","<=",">="] {
 let cmp=s.prepare(&format!("SELECT _row_id,v {op} $1 FROM {t} ORDER BY _row_id")).unwrap();
 let scan=s.prepare(&format!("SELECT _row_id FROM {t} WHERE v {op} $1 ORDER BY _row_id")).unwrap();
 for val in &bounds {
 let expected=rows(s.execute_prepared(&cmp,&[val.clone()]).unwrap()).into_iter().filter(|r|r[1]==Value::Bool(true)).map(|r|vec![r[0].clone()]).collect::<Vec<_>>();
 let actual=rows(s.execute_prepared(&scan,&[val.clone()]).unwrap());
 checked+=1;if actual!=expected{mismatches+=1;println!("{t} {op} {val:?}: expected={expected:?} actual={actual:?}");}
 }
 }
 }
 println!("checked {checked} indexed predicates against scalar projection; mismatches {mismatches}");
}
