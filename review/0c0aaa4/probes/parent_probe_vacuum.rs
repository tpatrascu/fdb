use std::sync::Arc;
use fdb::{ColumnDef, DataType, DbConfig, Database, RowId, Value};

#[test]
fn parent_scan_holds_smo_lock_for_whole_scan() {
    let dir = std::env::temp_dir().join(format!("fdb_parent_probe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig { page_size: 8192, buffer_pool_pages: 512, avg_varlen_budget: 64,
        sync_on_commit: false, ..Default::default() };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db.create_table("ovf", vec![
        ColumnDef::new("v", DataType::Int64, false),
        ColumnDef::new("big", DataType::VarChar, false),
    ]).unwrap();
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        let r = (0..400i64).map(|i| txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())]).unwrap()).collect();
        txn.commit().unwrap(); r
    };
    { let mut txn = db.begin_txn();
      for (i,&rid) in rids.iter().enumerate() { if i%2==0 { assert!(txn.delete(tid, rid).unwrap()); } }
      txn.commit().unwrap(); }
    for _ in 0..3 { let mut txn = db.begin_txn();
      txn.insert(tid, vec![Value::Int64(-1), Value::VarChar("z".repeat(1500))]).unwrap();
      txn.commit().unwrap(); }

    let reader = db.begin_txn();
    let db2 = Arc::clone(&db);
    let mut vacuumed = false;
    // Vacuum from a SEPARATE thread so a self-deadlock on smo_lock becomes a visible timeout
    // instead of hanging the whole process on the same thread.
    let res = reader.scan_arrow_streaming(tid, RowId(0)..RowId(u64::MAX), None, false, false, |_b| {
        if !vacuumed {
            vacuumed = true;
            let d = Arc::clone(&db2);
            let h = std::thread::spawn(move || d.vacuum(tid));
            std::thread::sleep(std::time::Duration::from_millis(1500));
            println!("PARENT: vacuum finished during scan? {}", h.is_finished());
            if h.is_finished() { println!("PARENT vacuum stats = {:?}", h.join().unwrap()); }
            else { println!("PARENT: vacuum BLOCKED by scan's smo_lock.read() -> old code serialized them"); std::mem::forget(h); }
        }
        Ok(true)
    });
    println!("PARENT scan result = {res:?}");
    assert!(res.is_ok(), "parent commit also broke: {res:?}");
    drop(reader);
    let _ = std::fs::remove_dir_all(&dir);
}
