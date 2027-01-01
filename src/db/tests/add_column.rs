//! `ALTER TABLE ... ADD COLUMN` while others write.

use super::crash_copy::crash_copy;
use super::maintenance::{Fixture, config};
use super::*;
use crate::{SqlResult, SqlSession};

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

/// `ALTER TABLE` does not wait for the end of a statement. The plan of an upsert has the columns of
/// the new row right behind those of the existing one.
#[test]
fn an_upsert_writes_the_right_columns_while_one_is_added() {
    const ROWS: i64 = 1_000;
    let fx = Fixture::with("add_column_upsert", config(false));
    let db = &fx.db;
    let mut session = SqlSession::new(Arc::clone(db));
    (session.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, qty BIGINT, other BIGINT)")).unwrap();
    let fill = format!("INSERT INTO t SELECT g, 0, -g FROM generate_series(1, {ROWS}) AS s(g)");
    session.execute(&fill).unwrap();
    let table = db.table_id("t").unwrap();
    let mut in_the_middle = 0;
    for round in 1..=12 {
        let upsert = format!(
            "INSERT INTO t (id, qty, other) SELECT id, {round} * 1000000 + id, 0 FROM t \
             ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty RETURNING id, qty, other"
        );
        let (start, started) = std::sync::mpsc::channel();
        let (result, statement_end, added) = std::thread::scope(|scope| {
            let add = scope.spawn(move || {
                started.recv().unwrap();
                std::thread::sleep(Duration::from_millis(round % 6 * 2));
                let column = ColumnDef::new(format!("c{round}"), DataType::Int64, true);
                let begin = Instant::now();
                db.alter_table_add_column(table, column).unwrap();
                (begin, Instant::now())
            });
            start.send(()).unwrap();
            let result = session.execute(&upsert);
            let end = Instant::now();
            (result, end, add.join().unwrap())
        });
        let rows = match result {
            Ok(SqlResult::Query { rows, .. }) => rows,
            // It was planned before, but had not begun yet.
            Err(Error::StatementInvalidated(_)) => continue,
            other => panic!("{other:?}"),
        };
        in_the_middle += usize::from(added.1 < statement_end);
        let found = session.execute("SELECT id, qty, other FROM t ORDER BY id");
        let Ok(SqlResult::Query { rows: found, .. }) = found else {
            panic!("{found:?}");
        };
        for rows in [rows, found] {
            assert_eq!(rows.len() as i64, ROWS);
            for row in rows {
                let Value::Int64(id) = row[0] else { panic!() };
                let qty = round as i64 * 1_000_000 + id;
                assert_eq!(row[1..], [Value::Int64(qty), Value::Int64(-id)]);
            }
        }
    }
    println!("{in_the_middle} columns were added in time");
    assert!(in_the_middle > 0);
    drop(session);
    fx.close();
}
