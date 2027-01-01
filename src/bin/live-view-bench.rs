//! `live-view-bench`: what in-memory views and maintenance cost the commits of an application that
//! changes one row at a time. Its cases are those of `specs/frt_improvements.md`.
//!
//! | Part | Measures |
//! | --- | --- |
//! | `views` | Commits with 0 to 100 views on one table |
//! | `pool` | 100 small views of a user that share their memory, and that have a pool each (FI-6) |
//! | `limit` | Commits with one `ORDER BY ... LIMIT` view (FI-9) |
//! | `merge` | The slowest of many commits, when views merge their runs, and reads in between (FI-10) |
//! | `step` | A commit that makes one view compute much (FI-2) |
//! | `changes` | Creating views with `contents = none`, and commits with 1 to 100 of them (FI-19) |
//! | `skip` | Commits that change no row of 0 to 500 views (FI-26) |
//! | `create` | How long creating an expensive view takes, and cancelling that (FI-3) |
//! | `maintenance` | Commits during `CHECKPOINT`, `VACUUM`, `CREATE INDEX` and creating a view (FI-11) |
//! | `open` | One app opens and drops views of 100 rows without pause, and another one commits (FI-42, FI-43) |
//! | `index` | Building an index that is larger than the buffer pool, and the checkpoint after it (FI-18, FI-41) |
//! | `cancel` | Cancelling the build of an index (FI-18) |
//! | `idle` | Wakeups per second of an open database that nobody uses (FI-12, Linux only) |
//!
//! Name parts as arguments to run only those. `rows=N` sets the size of the table for
//! `maintenance`, `open`, `index`, `cancel`, `create` and `changes`, and `secs=N` how long `idle` counts.
//! `pages=N` sets the buffer pool of `open`, `index` and `cancel`, which is that of a new database
//! otherwise, and `rounds=N` how often `index` builds the same index. With `disk`, `index` and `cancel` also sync a
//! file of their own all the time, to compare it with slow commits. All parts take about eight
//! minutes. Uses up to about 1 GiB of memory and of disk space, more with many `rows`, in a directory
//! of its own under `$TMPDIR`, which has to be on a local disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fdb::{
    CancelToken, Database, DatabaseStats, DbConfig, Error, Result, RowId, SqlSession, TableId,
    Value,
};

mod bench_tmp;

/// Lists of table `tasks`, which take turns.
const LISTS: i64 = 100;
/// Has no common factor with any table size used here, so its multiples visit every row.
const STRIDE: usize = 61_803;
/// What all parts need with their usual numbers of rows.
const DISK: u64 = 1 << 30;
const RAM: u64 = 1 << 30;
/// What `maintenance` needs for each row of `rows=N`. With 1,000,000 rows it had 1.4 GiB of files
/// and used 0.5 GiB of memory.
const DISK_PER_ROW: u64 = 2 << 10;
const RAM_PER_ROW: u64 = 1 << 10;
const PARTS: [&str; 13] = [
    "views",
    "pool",
    "limit",
    "merge",
    "step",
    "changes",
    "skip",
    "create",
    "maintenance",
    "open",
    "index",
    "cancel",
    "idle",
];

fn main() -> Result<()> {
    let args = arguments();
    let rows = u64::from(args.rows.unwrap_or(0));
    let dir = bench_tmp::local_tmp(DISK.max(rows * DISK_PER_ROW), RAM.max(rows * RAM_PER_ROW))
        .join(format!("fdb_live_view_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let result = run(&dir, &args);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

struct Args {
    /// All parts if empty.
    parts: Vec<String>,
    rows: Option<u32>,
    secs: u32,
    pages: Option<u32>,
    rounds: u32,
    log: Option<u32>,
    disk: bool,
}

fn arguments() -> Args {
    let (mut log, mut disk) = (None, false);
    let mut parts = Vec::new();
    let (mut rows, mut secs, mut pages, mut rounds) = (None, 20, None, 1);
    for arg in std::env::args().skip(1) {
        let number = |text: &str| text.parse().ok().filter(|&n: &u32| n > 0);
        if arg == "disk" {
            disk = true;
            continue;
        }
        let known = match arg.split_once('=') {
            Some(("rows", n)) => {
                rows = number(n);
                rows.is_some()
            }
            Some(("secs", n)) => number(n).map(|n| secs = n).is_some(),
            Some(("pages", n)) => {
                // 4096 pages are 128 MiB, as in the other parts.
                pages = number(n).filter(|&n| n <= 4096);
                pages.is_some()
            }
            Some(("log", n)) => {
                log = number(n);
                log.is_some()
            }
            Some(("rounds", n)) => number(n).map(|n| rounds = n).is_some(),
            _ => PARTS.contains(&arg.as_str()),
        };
        if !known {
            eprintln!(
                "usage: live-view-bench [{}] [rows=N] [secs=N] [pages=N, at most 4096] \
                 [rounds=N] [log=MiB] [disk]",
                PARTS.join("] [")
            );
            std::process::exit(2);
        }
        if !arg.contains('=') {
            parts.push(arg);
        }
    }
    Args {
        parts,
        rows,
        secs,
        pages,
        rounds,
        log,
        disk,
    }
}

fn run(dir: &Path, args: &Args) -> Result<()> {
    let Args {
        parts,
        rows,
        secs,
        pages,
        ..
    } = args;
    let wanted = |part: &str| parts.is_empty() || parts.iter().any(|p| p == part);
    if wanted("views") {
        views(dir)?;
    }
    if wanted("pool") {
        pool(dir)?;
    }
    if wanted("limit") {
        limit(dir)?;
        large_limit(dir, rows.unwrap_or(1_000_000) as usize, *pages)?;
    }
    if wanted("merge") {
        merge(dir)?;
    }
    if wanted("step") {
        step(dir)?;
    }
    if wanted("changes") {
        changes(dir, rows.unwrap_or(1_000_000) as usize)?;
    }
    if wanted("skip") {
        skip(dir)?;
    }
    if wanted("create") {
        create(dir, rows.unwrap_or(1_000) as usize)?;
    }
    if wanted("maintenance") {
        maintenance(dir, rows.unwrap_or(300_000) as usize)?;
    }
    if wanted("open") {
        open(dir, rows.unwrap_or(1_000_000) as usize, *pages)?;
    }
    if wanted("index") {
        index(dir, rows.unwrap_or(1_000_000) as usize, args)?;
    }
    if wanted("cancel") {
        cancel(dir, rows.unwrap_or(1_000_000) as usize, *pages, args.disk)?;
    }
    if wanted("idle") {
        idle(dir, Duration::from_secs((*secs).into()))?;
    }
    Ok(())
}

/// Commits are not synced, because the disk would hide everything else, and the sweeper is off as
/// in FRT. The budget has room for the views of every case, which use far less than their limits.
fn config() -> DbConfig {
    let mut config = DbConfig {
        sync_on_commit: false,
        buffer_pool_pages: 4096,
        ..DbConfig::default()
    };
    config.hint_sweeper.enabled = false;
    config.exec.in_memory_view_budget_bytes = 4 << 30;
    config.exec.in_memory_view_default_limit_bytes = 32 << 20;
    config
}

/// A new database with the table `tasks`.
struct Tasks {
    db: Arc<Database>,
    session: SqlSession,
    table: TableId,
    rows: Vec<RowId>,
    dir: PathBuf,
    changes: i64,
}

impl Drop for Tasks {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn task(id: usize, n: i64, title: i64) -> Vec<Value> {
    vec![
        Value::Int64(id as i64),
        Value::Int64(id as i64 % LISTS),
        Value::Int64(n),
        Value::Bool(false),
        new_title(title).1,
    ]
}

/// Column `title` and its value.
fn new_title(title: i64) -> (usize, Value) {
    (4, Value::VarChar(format!("title {title}")))
}

impl Tasks {
    fn new(dir: &Path, count: usize, config: DbConfig) -> Result<Self> {
        Self::with(dir, count, config, |id| id as i64)
    }

    /// `n` gives the value of column `n` for each row.
    fn with(dir: &Path, count: usize, config: DbConfig, n: fn(usize) -> i64) -> Result<Self> {
        let dir = dir.join("db");
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, config)?);
        let mut session = SqlSession::new(Arc::clone(&db));
        session.execute(
            "CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT NOT NULL, n BIGINT NOT NULL,
                                 done BOOLEAN NOT NULL, title VARCHAR NOT NULL)",
        )?;
        let table = db.table_id("tasks")?;
        let mut rows = Vec::with_capacity(count);
        while rows.len() < count {
            let mut txn = db.begin_txn();
            for id in rows.len()..count.min(rows.len() + 20_000) {
                rows.push(txn.insert(table, task(id, n(id), 0))?);
            }
            txn.commit()?;
        }
        Ok(Self {
            db,
            session,
            table,
            rows,
            dir,
            changes: 0,
        })
    }

    fn sql(&mut self, sql: &str) -> Result<()> {
        self.session.execute(sql).map(|_| ())
    }

    /// Change the title of row `id` in a commit of its own.
    fn change(&mut self, id: usize) -> Result<Duration> {
        self.changes += 1;
        change(&self.db, self.table, self.rows[id], self.changes)
    }

    /// Change `count` rows, one per commit, chosen by `row`.
    fn commits(&mut self, count: usize, row: impl Fn(usize) -> usize) -> Result<Times> {
        (0..count).map(|i| self.change(row(i))).collect()
    }
}

fn change(db: &Database, table: TableId, row: RowId, title: i64) -> Result<Duration> {
    let start = Instant::now();
    let mut txn = db.begin_txn();
    txn.update(table, row, &[new_title(title)])?;
    txn.commit()?;
    Ok(start.elapsed())
}

struct Times(Vec<Duration>);

impl FromIterator<Duration> for Times {
    fn from_iter<T: IntoIterator<Item = Duration>>(times: T) -> Self {
        let mut times: Vec<_> = times.into_iter().collect();
        times.sort_unstable();
        Self(times)
    }
}

impl Times {
    fn print(&self, name: &str) {
        let at = |per_mille: usize| ms(self.0[(self.0.len() - 1) * per_mille / 1000]);
        println!(
            "| {name} | {} | {:.3} | {:.3} | {:.3} |",
            self.0.len(),
            at(500),
            at(990),
            at(1000)
        );
    }
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1e3
}

fn title(text: &str) {
    println!("\n## {text}\n");
}

fn times_header() {
    println!("| Case | Commits | Median ms | p99 ms | Slowest ms |");
    println!("| --- | --- | --- | --- | --- |");
}

fn views(dir: &Path) -> Result<()> {
    const ROWS: usize = 20_000;
    title("Views on one table with 20,000 rows, a commit changes one row");
    times_header();
    for (name, condition) in [
        ("all rows match", "n >= 0"),
        ("200 rows each", "list = $k"),
        ("no row matches", "list = 1000 + $k"),
    ] {
        for count in [0, 1, 10, 100] {
            let mut tasks = Tasks::new(dir, ROWS, config())?;
            for k in 0..count {
                let condition = condition.replace("$k", &k.to_string());
                tasks.sql(&live(&format!("v{k}"), &condition))?;
            }
            tasks
                .commits(300, |i| i * STRIDE % ROWS)?
                .print(&format!("{count} views, {name}"));
        }
    }
    for count in [1, 10, 100] {
        let mut tasks = Tasks::new(dir, ROWS, config())?;
        for k in 0..count {
            let view = live(&format!("v{k}"), "n >= 0");
            tasks.sql(&view.replace("IN MEMORY", "IN MEMORY (limit_step_ms = 1000)"))?;
        }
        tasks
            .commits(300, |i| i * STRIDE % ROWS)?
            .print(&format!("{count} views with a time limit, all rows match"));
    }
    Ok(())
}

fn pool(dir: &Path) -> Result<()> {
    const ROWS: usize = 20_000;
    const VIEWS: usize = 100;
    title("100 views of one user with 200 rows each, a commit changes one row");
    let mut memory = Vec::new();
    times_header();
    for (case, condition, changed) in [
        ("different rows", "list = $k", ROWS),
        ("the same rows", "id < 200", 200),
    ] {
        for (name, shared) in [("a pool each", 0), ("one pool of 64 MiB", 64 << 20)] {
            let mut config = config();
            config.exec.in_memory_view_user_budget_bytes = shared;
            let mut tasks = Tasks::new(dir, ROWS, config)?;
            for sql in [
                "CREATE USER app",
                "GRANT CREATE VIEW ON DATABASE TO app",
                "GRANT SELECT ON tasks TO app",
            ] {
                tasks.sql(sql)?;
            }
            tasks.session.set_user(Some("app"))?;
            for k in 0..VIEWS {
                let condition = condition.replace("$k", &k.to_string());
                tasks.sql(&live(&format!("v{k}"), &condition))?;
            }
            let name = format!("{case}, {name}");
            tasks.commits(5000, |i| i * STRIDE % changed)?.print(&name);
            let (mut used, mut peak) = (0, 0);
            for k in 0..VIEWS {
                let stats = tasks.db.view_memory_stats(&format!("v{k}"))?;
                used += stats.used_bytes;
                // Of the pool, or the sum of the peaks of the views, which is not less.
                peak = stats
                    .user_pool
                    .map_or(peak + stats.peak_bytes, |pool| pool.peak_bytes);
            }
            let stats = tasks.db.stats().in_memory_views;
            memory.push((name, stats.claimed_bytes, used, peak, stats.evictions));
        }
    }
    println!("\n| Case | Claimed MiB | Used MiB | Peak MiB | Evictions |");
    println!("| --- | --- | --- | --- | --- |");
    let mib = |bytes: usize| bytes as f64 / f64::from(1 << 20);
    for (name, claimed, used, peak, evictions) in memory {
        let (claimed, used, peak) = (mib(claimed), mib(used), mib(peak));
        println!("| {name} | {claimed:.0} | {used:.1} | {peak:.1} | {evictions} |");
    }
    Ok(())
}

fn live(name: &str, condition: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW {name} REFRESH SYNC IN MEMORY AS
         SELECT id, n, title FROM tasks WHERE {condition}"
    )
}

fn limit(dir: &Path) -> Result<()> {
    const ROWS: usize = 20_000;
    title("One view with ORDER BY n, id LIMIT on 20,000 rows");
    times_header();
    Tasks::new(dir, ROWS, config())?
        .commits(1000, |i| i * STRIDE % ROWS)?
        .print("no view");
    for limit in [10, 100, 1000] {
        let mut tasks = Tasks::new(dir, ROWS, config())?;
        tasks.sql(&format!(
            "CREATE MATERIALIZED VIEW top REFRESH SYNC IN MEMORY AS
             SELECT id, n, title FROM tasks ORDER BY n, id LIMIT {limit}"
        ))?;
        // Rows are ordered by their ID.
        tasks
            .commits(1000, |i| limit + i * STRIDE % (ROWS - limit))?
            .print(&format!("LIMIT {limit}, change outside"));
        tasks
            .commits(1000, |i| i * STRIDE % limit)?
            .print(&format!("LIMIT {limit}, change inside"));
    }
    Ok(())
}

fn large_limit(dir: &Path, rows: usize, pages: Option<u32>) -> Result<()> {
    let mut cfg = config();
    cfg.exec.in_memory_view_default_limit_bytes = 64 << 20;
    if let Some(n) = pages {
        cfg.buffer_pool_pages = n as usize;
    }
    let mut tasks = Tasks::new(dir, rows, cfg)?;
    tasks.sql("CREATE INDEX votes ON tasks(n)")?;
    tasks.sql("CREATE INDEX by_list ON tasks(list,n)")?;
    tasks.sql("CREATE TABLE other (id BIGINT PRIMARY KEY)")?;
    tasks.sql("CHECKPOINT")?;
    let (median, p99) = sync_alone(dir)?;
    println!(
        "Disk sync median {:.2} ms p99 {:.2} ms",
        ms(median),
        ms(p99)
    );
    for (name, filter) in [("one_list", "WHERE list=3"), ("whole", "")] {
        let q = format!("SELECT id,n,title FROM tasks {filter} ORDER BY n,id LIMIT 20");
        let start = Instant::now();
        tasks.sql(&q)?;
        let query = ms(start.elapsed());
        let start = Instant::now();
        let result = tasks.sql(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH SYNC IN MEMORY (limit_step_ms=50) AS {q}"
        ));
        let create = ms(start.elapsed());
        if let Err(e @ (Error::MemoryLimitExceeded { .. } | Error::ViewMemoryExceeded { .. })) =
            result
        {
            println!("{name} query {query:.2} ms refused after {create:.2} ms {e}");
            continue;
        }
        result?;
        let stats = tasks.db.view_memory_stats(name)?;
        println!(
            "{name} query {query:.2} ms create {create:.2} ms used {} peak {} bytes",
            stats.used_bytes, stats.peak_bytes
        );
    }
    let db = &tasks.db;
    let other = db.table_id("other")?;
    let n = rows.min(5000);
    let writer = thread::spawn({
        let db = db.clone();
        move || -> Result<Times> {
            (0..n)
                .map(|i| {
                    let start = Instant::now();
                    let mut txn = db.begin_txn();
                    txn.insert(other, vec![Value::Int64(i as i64)])?;
                    txn.commit()?;
                    Ok(start.elapsed())
                })
                .collect()
        }
    });
    let delete = |ids: &[RowId]| -> Result<Duration> {
        let start = Instant::now();
        let mut txn = db.begin_txn();
        for &id in ids {
            txn.delete(tasks.table, id)?;
        }
        txn.commit()?;
        Ok(start.elapsed())
    };
    times_header();
    tasks.rows[..n]
        .chunks(1)
        .map(delete)
        .collect::<Result<Times>>()?
        .print("delete first");
    writer.join().unwrap()?.print("other app");
    println!("Evictions {}", db.stats().in_memory_views.evictions);
    let stats = db.stats().view_seeds;
    println!(
        "Refills in commit {} after commit {}",
        stats.commit_refills, stats.post_commit_refills
    );
    let batch = &tasks.rows[n..rows.min(n + 5000)];
    println!(
        "Delete {} in {:.2} ms, evictions {}",
        batch.len(),
        ms(delete(batch)?),
        db.stats().in_memory_views.evictions
    );
    Ok(())
}

fn merge(dir: &Path) -> Result<()> {
    title("Many commits, each changes one row in all views");
    times_header();
    for (count, rows, commits) in [(1, 100_000, 4500), (10, 100_000, 4500), (50, 20_000, 4500)] {
        let mut tasks = Tasks::new(dir, rows, config())?;
        for k in 0..count {
            tasks.sql(&live(&format!("v{k}"), "n >= 0"))?;
        }
        tasks
            .commits(commits, |i| i * STRIDE % rows)?
            .print(&format!("{count} views with {rows} rows"));
    }
    // Once the changed rows are half as large as a view, it is written again as a whole.
    for (count, rows, commits) in [(1, 100_000, 40_000), (10, 20_000, 10_000)] {
        let mut tasks = Tasks::new(dir, rows, config())?;
        for k in 0..count {
            tasks.sql(&live(&format!("v{k}"), "n >= 0"))?;
        }
        tasks
            .commits(commits, |i| i * STRIDE % rows)?
            .print(&format!("{count} views with {rows} rows, all rewritten"));
    }

    const VIEWS: usize = 50;
    const ROWS: usize = 20_000;
    title("Reading one of 50 views with 20,000 rows after every 10 commits");
    times_header();
    let mut tasks = Tasks::new(dir, ROWS, config())?;
    for k in 0..VIEWS {
        tasks.sql(&live(&format!("v{k}"), "n >= 0"))?;
    }
    let mut reads = Vec::new();
    for i in 0..4500 {
        tasks.change(i * STRIDE % ROWS)?;
        if i % 10 == 9 {
            let view = i / 10 % VIEWS;
            let start = Instant::now();
            tasks.sql(&format!("SELECT SUM(n), MAX(title) FROM v{view}"))?;
            reads.push(start.elapsed());
        }
    }
    reads.into_iter().collect::<Times>().print("all rows");
    Ok(())
}

fn step(dir: &Path) -> Result<()> {
    title("A view that compares every changed row with 500,000 numbers");
    println!("| Case | ms |");
    println!("| --- | --- |");
    let slow = "CREATE MATERIALIZED VIEW slow REFRESH SYNC IN MEMORY (limit_bytes = 268435456) AS
                SELECT t.id FROM tasks t, generate_series(1, 500000) AS g(i) WHERE g.i + t.n = -1";
    // The commit of 200 rows alone, with another one 0.1 s later, with DROP 0.2 s later, and with a
    // time limit.
    for case in 0..5 {
        // Few rows, because creating the view compares those too.
        let mut tasks = Tasks::new(dir, 10, config())?;
        tasks.sql("CREATE TABLE other (id BIGINT PRIMARY KEY)")?;
        if case == 4 {
            tasks.sql(&slow.replace("268435456", "268435456, limit_step_ms = 50"))?;
        } else {
            tasks.sql(slow)?;
        }
        let (db, table) = (Arc::clone(&tasks.db), tasks.table);
        let other = db.table_id("other")?;
        let writer = thread::spawn({
            let db = Arc::clone(&db);
            move || -> Result<Duration> {
                let start = Instant::now();
                let mut txn = db.begin_txn();
                for id in 0..200 {
                    txn.insert(table, task(1_000_000 + id, id as i64, 0))?;
                }
                txn.commit()?;
                Ok(start.elapsed())
            }
        });
        let second = |name: &str, table: TableId, values: Vec<Value>| -> Result<()> {
            thread::sleep(Duration::from_millis(100));
            let start = Instant::now();
            let mut txn = db.begin_txn();
            txn.insert(table, values)?;
            txn.commit()?;
            println!("| {name} | {:.1} |", ms(start.elapsed()));
            Ok(())
        };
        let name = match case {
            0 => "commit of 200 rows",
            1 => {
                let row = task(2_000_000, 1, 0);
                second("commit to the same table, 0.1 s later", table, row)?;
                ""
            }
            2 => {
                let row = vec![Value::Int64(1)];
                second("commit to a different table, 0.1 s later", other, row)?;
                ""
            }
            4 => "commit of 200 rows, limit of 50 ms",
            _ => {
                thread::sleep(Duration::from_millis(200));
                tasks.sql("DROP MATERIALIZED VIEW slow")?;
                "commit of 200 rows, DROP after 0.2 s"
            }
        };
        let took = writer.join().expect("writer panicked")?;
        if !name.is_empty() {
            println!("| {name} | {:.1} |", ms(took));
        }
    }
    Ok(())
}

/// The view that [`live`] returns, without contents.
fn without_contents(sql: &str) -> String {
    sql.replace("IN MEMORY", "IN MEMORY (contents = none)")
}

fn changes(dir: &Path, rows: usize) -> Result<()> {
    title("Creating a view with contents = none and opening a reader for it");
    println!("| Rows in the table | Times | Median ms | p99 ms | Slowest ms |");
    println!("| --- | --- | --- | --- | --- |");
    let sql = without_contents(&live("v", "n >= 0"));
    for rows in [0, rows] {
        let mut tasks = Tasks::new(dir, rows, config())?;
        let mut times = Vec::new();
        for _ in 0..1000 {
            let start = Instant::now();
            tasks.sql(&sql)?;
            let reader = tasks.session.open_view_cdc_reader("v")?;
            times.push(start.elapsed());
            drop(reader);
            tasks.sql("DROP MATERIALIZED VIEW v")?;
        }
        times
            .into_iter()
            .collect::<Times>()
            .print(&rows.to_string());
    }

    const ROWS: usize = 20_000;
    /// The kinds take turns, so that whatever else the computer does hits all of them.
    const ROUNDS: usize = 10;
    title("Views on one table with 20,000 rows, all rows match");
    times_header();
    for changed in [1, 2000] {
        for count in [1, 10, 100] {
            let mut kinds = Vec::new();
            for kind in [
                "with contents",
                "without contents",
                "without, each followed",
            ] {
                let mut tasks = Tasks::new(&dir.join(kind), ROWS, config())?;
                let mut readers = Vec::new();
                for k in 0..count {
                    let mut sql = live(&format!("v{k}"), "n >= 0");
                    if kind != "with contents" {
                        sql = without_contents(&sql);
                    }
                    tasks.sql(&sql)?;
                    if kind.ends_with("followed") {
                        readers.push(tasks.session.open_view_cdc_reader(&format!("v{k}"))?);
                    }
                }
                kinds.push((kind, tasks, readers, Vec::new()));
            }
            let commits = if changed == 1 { 30 } else { 3 };
            for round in 0..ROUNDS {
                for (_, tasks, readers, times) in &mut kinds {
                    for i in 0..commits {
                        let first = (round * commits + i) * changed;
                        let start = Instant::now();
                        let mut txn = tasks.db.begin_txn();
                        for i in first..first + changed {
                            tasks.changes += 1;
                            let row = tasks.rows[i * STRIDE % ROWS];
                            txn.update(tasks.table, row, &[new_title(tasks.changes)])?;
                        }
                        // The updates are the same for all kinds.
                        let start = if changed == 1 { start } else { Instant::now() };
                        txn.commit()?;
                        times.push(start.elapsed());
                        for reader in readers.iter_mut() {
                            assert!(reader.next_batch()?.is_some(), "a change is missing");
                        }
                    }
                }
            }
            for (kind, _, _, times) in kinds {
                let name = format!("{count} views {kind}, {changed} rows per commit");
                times.into_iter().collect::<Times>().print(&name);
            }
        }
    }
    Ok(())
}

/// All commits change rows of list 0. The views read one of the other lists each, or the same
/// lists with a condition that every view has to check for itself.
fn skip(dir: &Path) -> Result<()> {
    const ROWS: usize = 20_000;
    title("Commits that change no row of the views, table with 20,000 rows");
    times_header();
    let columns = "(id BIGINT PRIMARY KEY, list BIGINT NOT NULL, title VARCHAR NOT NULL)";
    for changed in [1, 2000] {
        for (condition, counts) in [
            ("list = ", &[0, 1, 10, 100, 500][..]),
            ("list + 0 = ", &[1, 10, 100, 500]),
        ] {
            for &count in counts {
                let path = dir.join("skip");
                _ = std::fs::remove_dir_all(&path);
                let db = Arc::new(Database::open(&path, config())?);
                let mut session = SqlSession::new(Arc::clone(&db));
                session.execute(&format!("CREATE TABLE tasks {columns}"))?;
                session.execute(&format!(
                    "INSERT INTO tasks SELECT i, 0, 'title ' || i
                     FROM generate_series(0, {}) AS s(i)",
                    ROWS - 1
                ))?;
                for k in 1..=count {
                    session.execute(&format!(
                        "CREATE MATERIALIZED VIEW v{k} IN MEMORY (contents = none, limit_bytes = 4194304)
                         AS SELECT id, title FROM tasks WHERE {condition}{k}"
                    ))?;
                }
                let commits = if changed == 1 { 2000 } else { 30 };
                let mut times = Vec::new();
                for i in 0..commits {
                    let first = i * changed * 7 % (ROWS - changed);
                    session.execute("BEGIN")?;
                    session.execute(&format!(
                        "UPDATE tasks SET title = 'new {i}' WHERE id BETWEEN {first} AND {}",
                        first + changed - 1
                    ))?;
                    // The update is the same for all.
                    let start = Instant::now();
                    session.execute("COMMIT")?;
                    times.push(start.elapsed());
                }
                let name = format!("{count} views `{condition}k`, {changed} rows per commit");
                times.into_iter().collect::<Times>().print(&name);
            }
        }
    }
    Ok(())
}

fn create(dir: &Path, rows: usize) -> Result<()> {
    title("Creating a view of all pairs of rows, also cancelled after 0.2 s");
    let mut config = config();
    config.exec.in_memory_view_default_limit_bytes = 1 << 30;
    let mut tasks = Tasks::new(dir, rows, config)?;
    let sql = "CREATE MATERIALIZED VIEW pairs REFRESH SYNC IN MEMORY AS
               SELECT a.id AS x, b.id AS y FROM tasks a, tasks b";
    let token = CancelToken::new();
    tasks.session.set_cancel_token(Some(token.clone()));
    let cancel = thread::spawn(move || {
        thread::sleep(Duration::from_millis(200));
        let at = Instant::now();
        token.cancel();
        at
    });
    let cancelled = tasks.sql(sql);
    let end = Instant::now();
    let at = cancel.join().expect("canceller panicked");
    tasks.session.set_cancel_token(None);
    match cancelled {
        Err(Error::Cancelled) => {
            println!("{rows} rows: ended {:.1} ms after cancel()", ms(end - at))
        }
        Ok(()) => tasks.sql("DROP MATERIALIZED VIEW pairs")?,
        Err(_) => return cancelled,
    }
    let start = Instant::now();
    let created = tasks.sql(sql);
    match &created {
        Ok(()) | Err(Error::MemoryLimitExceeded { .. } | Error::ViewMemoryExceeded { .. }) => {}
        Err(_) => return created,
    }
    println!(
        "{rows} rows: {:.0} ms, {}",
        ms(start.elapsed()),
        if created.is_ok() {
            "created"
        } else {
            "out of memory"
        }
    );
    Ok(())
}

/// The case of `maintenance` where few rows are left.
const DELETED: &str = "VACUUM, all but 1 in 10,000 rows deleted";

fn maintenance(dir: &Path, rows: usize) -> Result<()> {
    title(&format!(
        "Longest wait of a commit during maintenance, {rows} rows, all changed before"
    ));
    println!("| Work | Took ms | Longest commit ms | Commits | MiB written to data.pax |");
    println!("| --- | --- | --- | --- | --- |");
    for (name, work) in [
        ("CHECKPOINT", "CHECKPOINT"),
        ("VACUUM", "VACUUM tasks"),
        (DELETED, "VACUUM tasks"),
        ("CREATE INDEX", "CREATE INDEX tasks_n ON tasks (n)"),
        ("creating a view", ""),
    ] {
        let mut tasks = Tasks::new(dir, rows, config())?;
        for from in (0..rows).step_by(20_000) {
            let mut txn = tasks.db.begin_txn();
            for id in from..rows.min(from + 20_000) {
                match name {
                    DELETED if id % 10_000 != 0 => {
                        txn.delete(tasks.table, tasks.rows[id])?;
                    }
                    _ => {
                        txn.update(tasks.table, tasks.rows[id], &[new_title(1)])?;
                    }
                }
            }
            txn.commit()?;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = thread::spawn({
            let (db, table, stop) = (Arc::clone(&tasks.db), tasks.table, Arc::clone(&stop));
            let mut rows = tasks.rows.clone();
            if name == DELETED {
                rows = rows.into_iter().step_by(10_000).collect();
            }
            move || -> Result<Vec<(Instant, Duration)>> {
                let mut times = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let row = rows[times.len() * STRIDE % rows.len()];
                    let start = Instant::now();
                    // The first view ends the transactions that began before it.
                    while let Err(e) = change(&db, table, row, 2) {
                        if !matches!(e, Error::CdcConsumerRaced { .. }) {
                            return Err(e);
                        }
                    }
                    times.push((start, start.elapsed()));
                    thread::sleep(Duration::from_micros(500));
                }
                Ok(times)
            }
        });
        thread::sleep(Duration::from_millis(100));
        let work = match work {
            "" => live("v", "n >= 0").replace("IN MEMORY", "IN MEMORY (limit_bytes = 1073741824)"),
            work => work.to_string(),
        };
        let written = tasks.db.stats().data_bytes_written;
        let deadline = Instant::now() + Duration::from_secs(30);
        let (start, result) = loop {
            let start = Instant::now();
            let result = tasks.sql(&work);
            if result.is_ok() || Instant::now() >= deadline {
                break (start, result);
            }
        };
        let end = Instant::now();
        let written = tasks.db.stats().data_bytes_written - written;
        thread::sleep(Duration::from_millis(100));
        stop.store(true, Ordering::Relaxed);
        let times = writer.join().expect("writer panicked")?;
        result?;
        let during: Vec<_> = times
            .iter()
            .filter(|(at, took)| *at + *took >= start && *at <= end)
            .map(|&(_, took)| took)
            .collect();
        println!(
            "| {name} | {:.0} | {:.0} | {} | {} |",
            ms(end - start),
            ms(during.iter().max().copied().unwrap_or_default()),
            during.len(),
            written >> 20
        );
    }
    Ok(())
}

/// Synced commits as a database has by default, and also its buffer pool without `pages`.
fn synced(pages: Option<u32>) -> DbConfig {
    let mut config = DbConfig::default();
    config.hint_sweeper.enabled = false;
    if let Some(pages) = pages {
        config.buffer_pool_pages = pages as usize;
    }
    config
}

/// A table of which column `n` has other values in each row, and neighbours are far from each other.
fn random_tasks(dir: &Path, rows: usize, pages: Option<u32>) -> Result<Tasks> {
    // The multiplier is odd, so all numbers differ.
    let random = |id: usize| (id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) as i64;
    let mut tasks = Tasks::with(dir, rows, synced(pages), random)?;
    tasks.sql("CHECKPOINT")?;
    Ok(tasks)
}

/// How long syncing a small file takes by itself, to compare with. The median and p99.
fn sync_alone(dir: &Path) -> Result<(Duration, Duration)> {
    let path = dir.join("sync");
    let file = std::fs::File::create(&path)?;
    let mut times = Vec::new();
    for i in 0..200 {
        std::os::unix::fs::FileExt::write_all_at(&file, &[1; 4096], i * 4096)?;
        let start = Instant::now();
        file.sync_data()?;
        times.push(start.elapsed());
    }
    std::fs::remove_file(path)?;
    times.sort_unstable();
    Ok((times[100], times[198]))
}

/// Syncs a file of its own every 20 ms until it is stopped. Returns when each sync began, and how long
/// it took.
fn sync_beside(dir: &Path, stop: Arc<AtomicBool>) -> thread::JoinHandle<Result<Vec<Timed>>> {
    let path = dir.join("sync");
    thread::spawn(move || {
        let file = std::fs::File::create(&path)?;
        let mut times = Vec::new();
        while !stop.load(Ordering::Relaxed) {
            std::os::unix::fs::FileExt::write_all_at(&file, &[1; 4096], times.len() as u64 * 4096)?;
            let start = Instant::now();
            file.sync_data()?;
            times.push((start, start.elapsed()));
            thread::sleep(Duration::from_millis(20).saturating_sub(start.elapsed()));
        }
        std::fs::remove_file(path)?;
        Ok(times)
    })
}

/// When something began, and how long it took.
type Timed = (Instant, Duration);

/// Changes 50 rows per second, one per commit, until it is stopped.
fn change_beside(tasks: &Tasks, stop: Arc<AtomicBool>) -> thread::JoinHandle<Result<Vec<Timed>>> {
    let (db, table, rows) = (Arc::clone(&tasks.db), tasks.table, tasks.rows.clone());
    thread::spawn(move || {
        let mut times = Vec::new();
        while !stop.load(Ordering::Relaxed) {
            let row = rows[times.len() * STRIDE % rows.len()];
            let start = Instant::now();
            let took = change(&db, table, row, 1)?;
            times.push((start, took));
            thread::sleep(Duration::from_millis(20).saturating_sub(took));
        }
        Ok(times)
    })
}

/// Commits of 100 ms and more, and how long the disk alone took meanwhile.
fn show_slow(changes: &[Timed], syncs: Option<&[Timed]>) {
    for &(at, commit) in changes.iter().filter(|(_, took)| took.as_millis() >= 100) {
        let meanwhile = |(from, took): &&Timed| *from < at + commit && *from + *took > at;
        let beside = syncs.unwrap_or_default().iter().filter(meanwhile);
        let longest = beside.map(|(_, took)| ms(*took)).reduce(f64::max);
        let longest = longest.map_or("not measured".into(), |longest| format!("{longest:.0} ms"));
        println!(
            "A commit took {:.0} ms. The longest sync of the disk alone meanwhile: {longest}",
            ms(commit)
        );
    }
}

fn index(dir: &Path, rows: usize, args: &Args) -> Result<()> {
    let &Args {
        pages,
        rounds,
        log,
        disk,
        ..
    } = args;
    title(&format!(
        "Building an index on {rows} rows while an app changes 50 rows per second"
    ));
    let mut tasks = random_tasks(dir, rows, pages)?;
    let (median, p99) = sync_alone(dir)?;
    println!(
        "A sync of the disk alone takes {:.1} ms, p99 {:.1} ms.\n",
        ms(median),
        ms(p99)
    );
    println!(
        "| Work | Took ms | CPU ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits | Above 100 ms | MiB written to data.pax | Changed pages evicted, MiB | New pages, MiB | MiB in wal.log |"
    );
    println!("|{}", " --- |".repeat(12));
    let random = [
        ("CREATE INDEX, random keys", "CREATE INDEX i ON tasks (n)"),
        ("CHECKPOINT after it", "CHECKPOINT"),
        ("", "DROP INDEX i"),
    ];
    let ordered = [
        (
            "CREATE INDEX, keys in the order of the rows",
            "CREATE INDEX i ON tasks (id)",
        ),
        ("CHECKPOINT after it", "CHECKPOINT"),
    ];
    let mut kept = false;
    for (name, sql) in std::iter::repeat_n(random, rounds as usize)
        .flatten()
        .chain(ordered)
    {
        if name.is_empty() {
            tasks.sql(sql)?;
            // So that each round adds as many pages as the first.
            tasks.sql("CHECKPOINT")?;
            continue;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = change_beside(&tasks, Arc::clone(&stop));
        let syncs = disk.then(|| sync_beside(dir, Arc::clone(&stop)));
        let building = sql.starts_with("CREATE");
        tasks.db.bench_record_sizes(building);
        let monitor = log.filter(|_| building).map(|limit| {
            let (db, stop) = (tasks.db.clone(), stop.clone());
            thread::spawn(move || -> Result<_> {
                let (mut high, mut count) = (0, 0);
                while !stop.load(Ordering::Relaxed) {
                    let bytes = db.stats().size.wal_bytes;
                    high = high.max(bytes);
                    if bytes > u64::from(limit) << 20 {
                        db.checkpoint()?;
                        count += 1;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Ok((high, count))
            })
        });
        let before = tasks.db.stats();
        let (start, cpu) = (Instant::now(), cpu_time());
        let result = tasks.sql(sql);
        let (took, cpu) = (start.elapsed(), cpu_time() - cpu);
        let stats = tasks.db.stats();
        stop.store(true, Ordering::Relaxed);
        let changes = writer.join().expect("writer panicked")?;
        let syncs = syncs.map(|syncs| syncs.join().expect("syncs panicked"));
        let syncs = syncs.transpose()?;
        result?;
        let mut times: Vec<_> = changes.iter().map(|change| change.1).collect();
        times.sort_unstable();
        let pct = |num: usize, den: usize| -> Duration {
            if times.is_empty() {
                Duration::ZERO
            } else {
                times[((times.len() - 1) * num) / den]
            }
        };
        let evicted = stats.buffer_pool.written_evictions - before.buffer_pool.written_evictions;
        let evicted = evicted * tasks.db.config().page_size as u64;
        let new = used_bytes(&stats).saturating_sub(used_bytes(&before));
        println!(
            "| {name} | {:.0} | {:.0} | {:.2} | {:.2} | {:.0} | {} | {} | {} | {} | {} | {} |",
            ms(took),
            ms(cpu),
            ms(pct(50, 100)),
            ms(pct(99, 100)),
            ms(times.last().copied().unwrap_or_default()),
            times.len(),
            times.iter().filter(|t| t.as_millis() >= 100).count(),
            (stats.data_bytes_written - before.data_bytes_written) >> 20,
            evicted >> 20,
            new >> 20,
            stats.size.wal_bytes >> 20
        );
        show_slow(&changes, syncs.as_deref());
        if let Some(thread) = monitor {
            let (high, count) = thread.join().unwrap()?;
            println!(
                "{count} checkpoints, sampled maximum {} MiB",
                high.max(stats.size.wal_bytes) >> 20
            );
        }
        for (kind, (count, bytes)) in tasks.db.bench_record_sizes(false) {
            println!("{kind} {count} records {bytes} bytes");
        }
        kept |= sql.starts_with("CREATE") && evicted * 2 < new;
    }
    if kept {
        println!(
            "\nThe buffer pool kept more than half of an index until it was written on purpose. Use \
             more rows, or fewer `pages`, to measure evictions."
        );
    }
    Ok(())
}

/// The pages of `data.pax` that are not free.
fn used_bytes(stats: &DatabaseStats) -> u64 {
    stats.size.data_bytes - stats.size.free_data_bytes
}

fn cancel(dir: &Path, rows: usize, pages: Option<u32>, disk: bool) -> Result<()> {
    title(&format!("Cancelling the build of an index on {rows} rows"));
    let mut tasks = random_tasks(dir, rows, pages)?;
    let start = Instant::now();
    tasks.sql("CREATE INDEX i ON tasks (n)")?;
    let build_time = start.elapsed();
    tasks.sql("DROP INDEX i")?;
    println!("| Cancelled after ms | Ended ms later |\n| --- | --- |");
    for percent in [3, 10, 25, 45, 65, 85] {
        let token = CancelToken::new();
        tasks.session.set_cancel_token(Some(token.clone()));
        let after = build_time * percent / 100;
        let cancel = thread::spawn(move || {
            thread::sleep(after);
            token.cancel();
            Instant::now()
        });
        let result = tasks.sql("CREATE INDEX i ON tasks (n)");
        let end = Instant::now();
        let at = cancel.join().expect("canceller panicked");
        tasks.session.set_cancel_token(None);
        match result {
            Err(Error::Cancelled) => {}
            // It was faster than the first time.
            Ok(()) => return tasks.sql("DROP INDEX i"),
            Err(_) => return result,
        }
        println!(
            "| {:.0} | {:.1} |",
            ms(after),
            ms(end.saturating_duration_since(at))
        );
    }
    title("Commits while nothing else happens, and while the abandoned index is freed");
    println!(
        "| Work | Took ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits | MiB freed |"
    );
    println!("| --- | --- | --- | --- | --- | --- | --- |");
    for (name, sql) in [
        ("Nothing", ""),
        ("CHECKPOINT that frees it", "CHECKPOINT"),
        ("CHECKPOINT without it", "CHECKPOINT"),
    ] {
        let stop = Arc::new(AtomicBool::new(false));
        let used = used_bytes(&tasks.db.stats());
        let writer = change_beside(&tasks, Arc::clone(&stop));
        let syncs = disk.then(|| sync_beside(dir, Arc::clone(&stop)));
        // So that there are commits before and after it too.
        thread::sleep(Duration::from_secs(1));
        let start = Instant::now();
        let result = match sql {
            "" => Ok(()),
            sql => tasks.sql(sql),
        };
        let end = Instant::now();
        thread::sleep(Duration::from_secs(1));
        stop.store(true, Ordering::Relaxed);
        let changes = writer.join().expect("writer panicked")?;
        let syncs = syncs.map(|syncs| syncs.join().expect("syncs panicked"));
        let syncs = syncs.transpose()?;
        result?;
        let meanwhile = |(at, took): &&Timed| sql.is_empty() || *at < end && *at + *took > start;
        let times: Vec<_> = (changes.iter().filter(meanwhile))
            .map(|change| change.1)
            .collect();
        let mut times = times;
        times.sort_unstable();
        let at = |percent: usize| match times.len() {
            0 => 0.0,
            count => ms(times[(count - 1) * percent / 100]),
        };
        println!(
            "| {name} | {:.0} | {:.2} | {:.2} | {:.2} | {} | {} |",
            ms(end - start),
            at(50),
            at(99),
            at(100),
            times.len(),
            used.saturating_sub(used_bytes(&tasks.db.stats())) >> 20
        );
        show_slow(&changes, syncs.as_deref());
    }
    Ok(())
}

/// The live queries of an app that shows one list. Each has 100 rows, `$s` and `$l` say of which list.
const LIVE_QUERIES: [(&str, &str); 5] = [
    (
        "total",
        "SELECT COUNT(*) AS c, SUM(votes) AS v FROM tasks WHERE space = $s AND list = $l",
    ),
    (
        "DISTINCT",
        "SELECT DISTINCT votes FROM tasks WHERE space = $s AND list = $l",
    ),
    (
        "LIMIT",
        "SELECT id, votes FROM tasks WHERE space = $s AND list = $l ORDER BY votes DESC, id LIMIT 20",
    ),
    (
        "join, filters repeated",
        "SELECT t.id, t.votes, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list
         WHERE t.space = $s AND t.list = $l AND l.space = $s AND l.id = $l",
    ),
    (
        "join",
        "SELECT t.id, t.votes, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list
         WHERE t.space = $s AND t.list = $l",
    ),
];

/// Creates view `v` for one of [`LIVE_QUERIES`], and drops it. Returns how long creating it took and
/// the memory it used.
fn open_view(session: &mut SqlSession, sql: &str, list: usize) -> Result<(Duration, usize)> {
    let sql = sql
        .replace("$s", &(list % 2).to_string())
        .replace("$l", &(list / 2).to_string());
    let sql = format!("CREATE MATERIALIZED VIEW v REFRESH SYNC IN MEMORY AS {sql}");
    let start = Instant::now();
    session.execute(&sql)?;
    let took = start.elapsed();
    let used = session.db().view_memory_stats("v")?.used_bytes;
    session.execute("DROP MATERIALIZED VIEW v")?;
    Ok((took, used))
}

fn open(dir: &Path, rows: usize, pages: Option<u32>) -> Result<()> {
    const PER_LIST: usize = 100;
    let lists = (rows / PER_LIST).max(2);
    title(&format!(
        "Opening views of {PER_LIST} of {rows} rows, which an index finds, with {lists} lists"
    ));
    let dir = dir.join("db");
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, synced(pages))?);
    let mut session = SqlSession::new(Arc::clone(&db));
    session.execute(
        "CREATE TABLE lists (space BIGINT NOT NULL, id BIGINT NOT NULL, name VARCHAR NOT NULL,
                             PRIMARY KEY (space, id))",
    )?;
    session.execute(
        "CREATE TABLE tasks (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, list BIGINT NOT NULL,
                             votes BIGINT NOT NULL, title VARCHAR NOT NULL)",
    )?;
    let list = |i: usize| {
        vec![
            Value::Int64((i % 2) as i64),
            Value::Int64((i / 2) as i64),
            Value::VarChar(format!("list {i}")),
        ]
    };
    let task = |id: usize| {
        let list = id % lists;
        vec![
            Value::Int64(id as i64),
            Value::Int64((list % 2) as i64),
            Value::Int64((list / 2) as i64),
            Value::Int64((id / lists % 10) as i64),
            new_title(0).1,
        ]
    };
    let mut row_ids = Vec::new();
    for (name, count, row) in [
        ("lists", lists, &list as &dyn Fn(usize) -> Vec<Value>),
        ("tasks", rows, &task),
    ] {
        row_ids.clear();
        let table = db.table_id(name)?;
        while row_ids.len() < count {
            let mut txn = db.begin_txn();
            for i in row_ids.len()..count.min(row_ids.len() + 20_000) {
                row_ids.push(txn.insert(table, row(i))?);
            }
            txn.commit()?;
        }
    }
    session.execute("CREATE INDEX tasks_list ON tasks (space, list)")?;
    session.execute("CHECKPOINT")?;
    let (median, p99) = sync_alone(&dir)?;
    println!(
        "A sync of the disk alone takes {:.1} ms, p99 {:.1} ms.\n",
        ms(median),
        ms(p99)
    );

    println!("| Query | Views | Median ms | p99 ms | Slowest ms | KiB of memory |");
    println!("|{}", " --- |".repeat(6));
    let next = |i: usize| i * STRIDE % lists;
    for (name, sql) in LIVE_QUERIES {
        // So that the first view of each kind does not wait for the pages of another.
        open_view(&mut session, sql, next(1000))?;
        let mut times = Vec::new();
        let mut memory = 0;
        let start = Instant::now();
        while times.len() < 1000 && (times.len() < 20 || start.elapsed() < Duration::from_secs(5)) {
            let (took, used) = open_view(&mut session, sql, next(times.len()))?;
            times.push(took);
            memory = memory.max(used);
        }
        times.sort_unstable();
        let at = |percent| ms(times[(times.len() - 1) * percent / 100]);
        println!(
            "| {name} | {} | {:.2} | {:.2} | {:.2} | {} |",
            times.len(),
            at(50),
            at(99),
            at(100),
            memory >> 10
        );
    }

    println!(
        "\n| Another app | Views per second | Commits | Median ms | p99 ms | Slowest ms | Repeated |"
    );
    println!("|{}", " --- |".repeat(7));
    let table = db.table_id("tasks")?;
    // Alternate, so that a change of the disk hits both alike.
    let mut results = [(); 2].map(|()| (0, Duration::ZERO, Vec::new(), 0));
    for round in 0..6 {
        let opens = round % 2 == 1;
        let stop = AtomicBool::new(false);
        let result = &mut results[usize::from(opens)];
        let start = Instant::now();
        let views = thread::scope(|scope| -> Result<usize> {
            let app = scope.spawn(|| -> Result<usize> {
                let mut session = SqlSession::new(Arc::clone(&db));
                let mut views = 0;
                while opens && !stop.load(Ordering::Relaxed) {
                    // Without the last, which can take much longer.
                    let (_, sql) = LIVE_QUERIES[views % (LIVE_QUERIES.len() - 1)];
                    open_view(&mut session, sql, next(views))?;
                    views += 1;
                }
                Ok(views)
            });
            let mut write = || -> Result<()> {
                while start.elapsed() < Duration::from_secs(4) {
                    let row = row_ids[result.2.len() * STRIDE % row_ids.len()];
                    let begin = Instant::now();
                    while let Err(e) = change(&db, table, row, 1) {
                        if !matches!(e, Error::CdcConsumerRaced { .. }) {
                            return Err(e);
                        }
                        result.3 += 1;
                    }
                    result.2.push(begin.elapsed());
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            };
            let written = write();
            stop.store(true, Ordering::Relaxed);
            let views = app.join().expect("app panicked");
            written.and(views)
        })?;
        result.0 += views;
        result.1 += start.elapsed();
    }
    for (name, (views, time, mut times, repeated)) in
        ["does nothing", "opens views"].into_iter().zip(results)
    {
        times.sort_unstable();
        let at = |percent| ms(times[(times.len() - 1) * percent / 100]);
        println!(
            "| {name} | {:.0} | {} | {:.2} | {:.2} | {:.2} | {repeated} |",
            views as f64 / time.as_secs_f64(),
            times.len(),
            at(50),
            at(99),
            at(100)
        );
    }
    drop((session, db));
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

fn idle(dir: &Path, time: Duration) -> Result<()> {
    title(&format!(
        "Wakeups per second while idle, counted for {} s, 1,000 rows",
        time.as_secs()
    ));
    println!("| Case | Per second | By thread |");
    println!("| --- | --- | --- |");
    let sweeper = |on| {
        let mut config = config();
        config.hint_sweeper.enabled = on;
        config
    };
    for (name, config, sql) in [
        ("sweeper off", sweeper(false), ""),
        ("sweeper on", sweeper(true), ""),
        ("durable view slot, SYNC", sweeper(false), "SYNC"),
        ("durable view slot, ASYNC", sweeper(false), "ASYNC"),
        (
            "maximum age of the log",
            sweeper(false),
            "ALTER DATABASE SET CDC (max_retention_secs = 86400)",
        ),
    ] {
        let mut tasks = Tasks::new(dir, 1_000, config)?;
        match sql {
            "" => {}
            "SYNC" | "ASYNC" => {
                tasks.sql(&format!(
                    "CREATE MATERIALIZED VIEW v REFRESH {sql} AS
                     SELECT list, SUM(n) AS n FROM tasks GROUP BY list"
                ))?;
                let (_, snapshot) = tasks.db.create_view_cdc_slot_with_snapshot("s", "v")?;
                snapshot.scan(|_| Ok(()))?.complete()?;
            }
            _ => tasks.sql(sql)?,
        }
        tasks.commits(100, |i| i)?;
        // Until the threads are done with these commits.
        thread::sleep(Duration::from_secs(20));
        let before = wakeups();
        thread::sleep(time);
        let mut threads = Vec::new();
        let mut total = 0;
        for (tid, name, count) in wakeups() {
            // This thread itself wakes up once to look.
            if tid == std::process::id() {
                continue;
            }
            let old = before.iter().find(|t| t.0 == tid).map_or(0, |t| t.2);
            if count > old {
                threads.push(format!("{name} {}", count - old));
                total += count - old;
            }
        }
        println!(
            "| {name} | {:.3} | {} |",
            total as f64 / time.as_secs_f64(),
            threads.join(", ")
        );
    }
    Ok(())
}

/// How long this thread has used a processor. 0 where there is no `/proc`.
fn cpu_time() -> Duration {
    let text = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    let nanos = text.split_whitespace().next().and_then(|n| n.parse().ok());
    Duration::from_nanos(nanos.unwrap_or(0))
}

/// ID, name and context switches of every thread of this process. A thread that waits gives up
/// its processor once per wakeup. Empty where there is no `/proc`.
fn wakeups() -> Vec<(u32, String, u64)> {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return Vec::new();
    };
    let read = |task: std::fs::DirEntry| {
        let status = std::fs::read_to_string(task.path().join("status")).ok()?;
        let field = |name| {
            let line = status.lines().find_map(|line| line.strip_prefix(name))?;
            Some(line.trim().to_string())
        };
        Some((
            field("Pid:")?.parse().ok()?,
            field("Name:")?,
            field("voluntary_ctxt_switches:")?.parse().ok()?,
        ))
    };
    tasks.flatten().filter_map(read).collect()
}
