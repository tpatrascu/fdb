//! A view over rows that the program has, without a database: the open tasks with a
//! text in their title.

use arrow_array::RecordBatch;
use fdb_query::error::Result;
use fdb_query::exec::batch::ExecBatch;
use fdb_query::local::{LocalLimits, LocalQuery, LocalTable, LocalView};
use fdb_query::types::{ColumnDef, DataType, Value};

fn main() -> Result<()> {
    let tasks = LocalTable::new(
        "tasks",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("title", DataType::VarChar, false),
        ],
    );
    let rows = |rows: &[(i64, &str)]| -> Result<RecordBatch> {
        tasks.batch(
            rows.iter()
                .map(|&(id, title)| vec![Value::Int64(id), Value::VarChar(title.into())]),
        )
    };

    let sql = "SELECT id, title FROM tasks WHERE title ILIKE '%' || $1 || '%'";
    let query = LocalQuery::new(
        std::slice::from_ref(&tasks),
        &[DataType::VarChar],
        sql,
        None,
    )?;

    let first = rows(&[(1, "split fdb"), (2, "lunch")])?;
    let mut found = LocalView::create(
        &query,
        &[Value::VarChar("fdb".into())],
        LocalLimits::memory(1 << 20),
        |_table, add| add(first.clone()),
    )?;
    assert_eq!(
        found.rows().to_vec()?,
        [(vec![Value::Int64(1), Value::VarChar("split fdb".into())], 1)]
    );

    // Task 1 is done, task 3 is new.
    let delta = ExecBatch::with_weights(
        rows(&[(1, "split fdb"), (3, "FDB spec")])?,
        vec![-1, 1].into(),
    )?;
    let changes = found.apply(&[("tasks", delta)])?;
    assert_eq!(
        changes.to_vec()?,
        [
            (
                vec![Value::Int64(1), Value::VarChar("split fdb".into())],
                -1
            ),
            (vec![Value::Int64(3), Value::VarChar("FDB spec".into())], 1),
        ]
    );
    for (row, weight) in changes.to_vec()? {
        println!("{weight:+} {row:?}");
    }
    Ok(())
}

#[test]
fn the_example_works() -> Result<()> {
    main()
}
