use fdb::{Database,DbConfig,ColumnDef,DataType,Value,PageId};
use fdb::wal::record::{WalRecord,encode_wal_frame};
use fdb::wal::manager::WalManager;
use fdb::storage::disk::DiskManager;
use fdb::page::{PageHeader,PageType};
fn main(){
 let path=format!("/tmp/fdb_interrupted_build_source_{}",std::process::id());
 let crash=format!("/tmp/fdb_interrupted_build_crash_{}",std::process::id());
 let cfg=DbConfig{page_size:8192,buffer_pool_pages:16,sync_on_commit:true,..Default::default()};
 let db=Database::open(&path,cfg.clone()).unwrap();
 let tid=db.create_table("t",vec![ColumnDef::new("k",DataType::VarChar,false)]).unwrap();
 let mut t=db.begin_txn(); for n in 0..500{t.insert(tid,vec![Value::VarChar(format!("{n:05}-{}","x".repeat(800)))]).unwrap();}t.commit().unwrap();db.checkpoint().unwrap();
 let base=std::fs::read(format!("{path}/data.pax")).unwrap();let before=db.stats().total_pages_allocated;
 db.create_index("i",tid,vec![0],true).unwrap();
 let (frames,tail)=WalManager::inspect_file(format!("{path}/wal.log")).unwrap();assert!(tail.is_none());
 let cut=frames.iter().rposition(|f| matches!(f.record,WalRecord::PageImage{page_id:PageId::CATALOG,..})).unwrap();
 assert!(frames[..cut].iter().any(|f|matches!(f.record,WalRecord::IndexTreeSplit{..})));
 let mut prefix=vec![];for f in &frames[..cut]{encode_wal_frame(f.lsn,f.txn_id,&f.record,&mut prefix);}
 std::fs::create_dir(&crash).unwrap();std::fs::write(format!("{crash}/data.pax"),&base).unwrap();std::fs::write(format!("{crash}/wal.log"),&prefix).unwrap();drop(db);
 let db=Database::open(&crash,cfg).unwrap();let after=db.stats().total_pages_allocated;println!("pre-build allocated={before}; recovered={after}; published indexes={}",db.all_indexes().len());assert!(db.all_indexes().is_empty());
 db.vacuum(tid).unwrap();db.drop_table("t").unwrap();db.checkpoint().unwrap();assert_eq!(db.stats().table_count,0);drop(db);
 let disk=DiskManager::open_readonly(format!("{crash}/data.pax"),8192).unwrap();let mut orphan=vec![];for n in 2..disk.num_pages_on_disk().unwrap(){let page=disk.read_page(PageId(n)).unwrap();let h=PageHeader::read_from(&page,None).unwrap();if matches!(h.page_type,PageType::IndexLeaf|PageType::IndexInternal){orphan.push(n);}}
 println!("after VACUUM, DROP only table, CHECKPOINT: unreachable index pages={} ({} bytes), first={:?}",orphan.len(),orphan.len()*8192,orphan.first());assert!(!orphan.is_empty());println!("crash fixture: {crash}");
}
