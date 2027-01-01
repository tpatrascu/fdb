//! `ALTER TABLE ... ADD COLUMN` while others write.

use super::crash_copy::crash_copy;
use super::maintenance::{Fixture, config};
use super::*;

const DEFAULT: i64 = 7;

/// The values that were written, without the columns that were added later.
type Written = HashMap<RowId, Vec<Value>>;

fn check(db: &Database, table: TableId, written: &Written) {
    let columns = db.table_schema(table).unwrap().columns.len();
    let txn = db.begin_txn();
    for (&id, values) in written {
        let mut expected = values.clone();
        expected.resize(columns, Value::Int64(DEFAULT));
        let found = txn.get(table, id).unwrap().map(|row| row.values);
        assert_eq!(found.as_ref(), Some(&expected), "{id:?}");
    }
}

/// A row that is written with the columns from before must not land in a leaf that has the new one
/// already: it would miss the default, and recovery would refuse it. And an update must not delete
/// the old version of a row, and then find that the new one has too few columns.
#[test]
fn rows_written_while_columns_are_added_are_whole_and_survive_a_crash() {
    const WRITERS: u64 = 8;
    let fx = Fixture::with("add_column", config(false));
    let db = &fx.db;
    let columns = vec![
        ColumnDef::new("k", DataType::Int64, false),
        ColumnDef::new("v", DataType::VarChar, false),
    ];
    let table = db.create_table("t", columns).unwrap();
    let done = AtomicBool::new(false);
    let written = std::thread::scope(|scope| {
        let write = |writer: u64| {
            let mut written = Written::new();
            let mut ids = Vec::new();
            for k in 0u64.. {
                if done.load(AtomicOrdering::Relaxed) {
                    break;
                }
                let text = Value::VarChar(format!("{writer} {k:0150}"));
                let mut txn = db.begin_txn();
                let changed = if k % 3 == 2 {
                    let id = ids[(k * 7919) as usize % ids.len()];
                    let result = txn.update(table, id, &[(1, text.clone())]);
                    result.map(|found| {
                        assert!(found);
                        written.get_mut(&id).unwrap()[1] = text;
                    })
                } else {
                    let mut values = vec![Value::Int64(k as i64), text];
                    let columns = db.table_schema(table).unwrap().columns.len();
                    values.extend((2..columns).map(|column| Value::Int64(column as i64)));
                    txn.insert(table, values.clone()).map(|id| {
                        ids.push(id);
                        written.insert(id, values);
                    })
                };
                // Nothing was changed by such a statement, so the transaction can go on.
                if let Err(err) = changed {
                    assert!(matches!(err, Error::InvalidSchema(_)), "{err}");
                }
                txn.commit().unwrap();
            }
            written
        };
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| scope.spawn(move || write(writer)))
            .collect();
        for column in 0..60 {
            std::thread::sleep(Duration::from_millis(10));
            let column = ColumnDef::new(format!("c{column}"), DataType::Int64, false)
                .with_default(Value::Int64(DEFAULT));
            db.alter_table_add_column(table, column).unwrap();
        }
        done.store(true, AtomicOrdering::Relaxed);
        let mut written = Written::new();
        for writer in writers {
            written.extend(writer.join().unwrap());
        }
        written
    });
    println!("{} rows", written.len());
    db.wal.flush_sync().unwrap();
    let copy = fx.dir.with_extension("crash");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    check(db, table, &written);
    let crashed = Database::open(&copy, config(false)).unwrap();
    check(&crashed, table, &written);
    drop(crashed);
    std::fs::remove_dir_all(&copy).unwrap();
    fx.close();
}
