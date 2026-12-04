use std::sync::Arc;
use fdb::{ColumnDef, DataType, DbConfig, Database, RowId, Value};

#[test]
fn parent_rollback_ovf_during_scan() {
    let dir = std::env::temp_dir().join(format!("fdb_parent_rb_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig { page_size: 8192, buffer_pool_pages: 512, avg_varlen_budget: 64,
        sync_on_commit: false, ..Default::default() };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db.create_table("ovf", vec![
        ColumnDef::new("v", DataType::Int64, false),
        ColumnDef::new("big", DataType::VarChar, false)]).unwrap();
    { let mut txn = db.begin_txn(); let pad = "o".repeat(1500);
      for i in 0..200i64 { txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())]).unwrap(); }
      txn.commit().unwrap(); }
    let mut writer = db.begin_owned_txn();
    writer.insert(tid, vec![Value::Int64(9999), Value::VarChar("w".repeat(4000))]).unwrap();
    let mut writer = Some(writer);
    let reader = db.begin_txn();
    let res = reader.scan_arrow_streaming(tid, RowId(0)..RowId(u64::MAX), None, false, false, |_b| {
        if let Some(w) = writer.take() {
            // Abort from a worker thread: on the parent commit the scan holds smo_lock.read()
            // for its entire duration, so undo_row cannot run until the scan finishes.
            let h = std::thread::spawn(move || w.abort());
            std::thread::sleep(std::time::Duration::from_millis(1000));
            println!("PARENT: abort finished during scan? {}", h.is_finished());
            if h.is_finished() { h.join().unwrap().unwrap(); } else { std::mem::forget(h); }
        }
        Ok(true)
    });
    println!("PARENT rollback-scan result = {res:?}");
    assert!(res.is_ok(), "parent also broke: {res:?}");
    drop(reader);
    let _ = std::fs::remove_dir_all(&dir);
}
