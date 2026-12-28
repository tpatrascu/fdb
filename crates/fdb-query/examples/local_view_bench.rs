//! How long an app waits for its views: checking a query, creating a view, and a change of one row.
//!
//! `cargo run --release -p fdb-query --example local_view_bench` takes a few seconds. It uses one thread
//! and no files, so it also runs in a sandbox.

use std::hint::black_box;
use std::time::{Duration, Instant};

use fdb_query::error::Result;
use fdb_query::exec::batch::ExecBatch;
use fdb_query::local::{LocalLimits, LocalQuery, LocalTable, LocalView};
use fdb_query::types::{ColumnDef, DataType, Value};

const LISTS: i64 = 50;
const STEPS: usize = 2000;

struct Case {
    name: &'static str,
    sql: &'static str,
    parameters: Vec<(DataType, Value)>,
}

fn cases() -> Vec<Case> {
    let case = |name, sql, parameters| Case {
        name,
        sql,
        parameters,
    };
    let text = |value: &str| (DataType::VarChar, Value::VarChar(value.into()));
    vec![
        case(
            "search",
            "SELECT id, title FROM tasks WHERE title ILIKE '%' || $1 || '%'",
            vec![text("task 7")],
        ),
        case(
            "one list",
            "SELECT id, title FROM tasks WHERE list = $1",
            vec![(DataType::Int64, Value::Int64(3))],
        ),
        case("copy", "SELECT * FROM tasks", Vec::new()),
        case(
            "sums",
            "SELECT list, COUNT(*) AS tasks, SUM(position) AS total FROM tasks GROUP BY list",
            Vec::new(),
        ),
        case(
            "join",
            "SELECT tasks.id, tasks.title, lists.name FROM tasks JOIN lists \
             ON lists.id = tasks.list WHERE tasks.done",
            Vec::new(),
        ),
        case(
            "LIMIT 50",
            "SELECT id, title, position FROM tasks ORDER BY position, id LIMIT 50",
            Vec::new(),
        ),
    ]
}

fn tables() -> [LocalTable; 2] {
    [
        LocalTable::new(
            "tasks",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("list", DataType::Int64, false),
                ColumnDef::new("title", DataType::VarChar, false),
                ColumnDef::new("position", DataType::Int64, false),
                ColumnDef::new("done", DataType::Bool, false),
            ],
        ),
        LocalTable::new(
            "lists",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, false),
            ],
        ),
    ]
}

/// The same numbers in every run.
struct Random(u64);

impl Random {
    fn below(&mut self, below: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % below
    }

    fn task(&mut self, id: i64) -> Vec<Value> {
        vec![
            Value::Int64(id),
            Value::Int64(self.below(LISTS as usize) as i64),
            Value::VarChar(format!("task {} of number {id}", self.below(100))),
            Value::Int64(self.below(1_000_000) as i64),
            Value::Bool(self.below(2) == 0),
        ]
    }
}

/// The median, the slowest of a hundred and the slowest.
fn spread(mut times: Vec<Duration>) -> [f64; 3] {
    times.sort();
    let at = |index: usize| times[index].as_secs_f64() * 1e3;
    [
        at(times.len() / 2),
        at(times.len() * 99 / 100),
        at(times.len() - 1),
    ]
}

fn main() -> Result<()> {
    println!("times in ms. A step replaces one row, {STEPS} steps\n");
    println!(
        "{:<10}{:>8}{:>9}{:>9}{:>9}{:>9}{:>9}{:>9}{:>9}{:>9}",
        "view", "rows", "new", "create", "slowest", "step", "p99", "slowest", "result", "KiB"
    );
    for rows in [10_000, 100_000] {
        for case in cases() {
            measure(&case, rows)?;
        }
    }
    println!("\nlimits for 10,000 rows: new 0.1, create a search 5, step 1");
    Ok(())
}

fn measure(case: &Case, rows: usize) -> Result<()> {
    let tables = tables();
    let mut random = Random(0x7a5c);
    let mut tasks: Vec<_> = (0..rows as i64).map(|id| random.task(id)).collect();
    let lists = (0..LISTS).map(|id| vec![Value::Int64(id), Value::VarChar(format!("list {id}"))]);
    let loaded = [
        tables[0].batch(tasks.iter().cloned())?,
        tables[1].batch(lists)?,
    ];
    let (types, values): (Vec<_>, Vec<_>) = case.parameters.iter().cloned().unzip();

    let mut new = Vec::new();
    for _ in 0..200 {
        let at = Instant::now();
        black_box(LocalQuery::new(&tables, &types, case.sql, None)?);
        new.push(at.elapsed());
    }
    let query = LocalQuery::new(&tables, &types, case.sql, None)?;
    let create = || {
        LocalView::create(
            &query,
            &values,
            LocalLimits::memory(1 << 30),
            |name, add| add(loaded[usize::from(name == "lists")].clone()),
        )
    };
    let mut created = Vec::new();
    for _ in 0..(200_000 / rows).max(5) {
        let at = Instant::now();
        let view = create()?;
        created.push(at.elapsed());
        drop(view);
    }

    let mut view = create()?;
    let mut steps = Vec::new();
    for id in 0..STEPS {
        let at = random.below(rows);
        let row = random.task((rows + id) as i64);
        let old = std::mem::replace(&mut tasks[at], row.clone());
        let delta = ExecBatch::with_weights(tables[0].batch([old, row])?, vec![-1, 1].into())?;
        let at = Instant::now();
        black_box(view.apply(&[("tasks", delta)])?);
        steps.push(at.elapsed());
    }
    let mut result = 0;
    for batch in view.rows().batches()? {
        result += batch?.num_rows();
    }
    let ([new, ..], [create, _, slowest], [step, p99, max]) =
        (spread(new), spread(created), spread(steps));
    println!(
        "{:<10}{rows:>8}{new:>9.3}{create:>9.2}{slowest:>9.2}{step:>9.4}{p99:>9.3}{max:>9.3}\
         {result:>9}{:>9}",
        case.name,
        view.state_bytes() / 1024
    );
    Ok(())
}
