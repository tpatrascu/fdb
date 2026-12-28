//! `ingest-bench`: what Z-set ingestion costs. Applies deltas of 1 and 10,000 rows to a table with
//! a primary key, with another index and without any, pushes from several streams at once, lets
//! copies catch up after many commits of their source, and follows a source while it is written.
//!
//! Name any of `apply`, `streams`, `catchup` and `live` as arguments to run only those parts.
//! `commits=<n>` changes the number of source commits to catch up with, 100,000 by default, and
//! `pages=<n>` the size of the buffer pools, 4096 pages by default. Uses up to about 8 GiB in a directory of its own under `$TMPDIR`, which
//! has to be on a local disk.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::Int64Array;
use fdb::exec::batch::rows_to_record_batch;
use fdb::{
    ColumnDef, DataType, Database, DatabaseSource, DbConfig, ExecBatch, IngestDelta, IngestTarget,
    ReplicationScope, Result, RowId, StepOutcome, Subscription, SubscriptionOptions, TableId,
    Value,
};

mod bench_tmp;

/// Rows of the table that deltas are applied to.
const ROWS: i64 = 1_000_000;
/// Rows of the tables that are pushed to or copied.
const SMALL_ROWS: i64 = 100_000;
/// Has no common factor with the numbers of rows, so multiples of it visit every row once.
const STRIDE: i64 = 618_033;
/// How long each case of `streams` and `live` writes, and how often.
const RUN: Duration = Duration::from_secs(1);
const ROUNDS: usize = 3;
/// What `apply` needs, about 8 GiB of files.
const DISK: u64 = 8192_u64 << 20;
/// What `catchup` needs on the source and the copy together for every commit it catches up with.
const DISK_PER_COMMIT: u64 = 3 << 10;
const RAM: u64 = 1 << 30;
/// `pages=<n>`.
static POOL_PAGES: AtomicUsize = AtomicUsize::new(4096);

fn main() -> Result<()> {
    let Args {
        parts,
        commits,
        pages,
    } = arguments();
    let disk = DISK.max(DISK_PER_COMMIT.saturating_mul(commits as u64));
    let dir =
        bench_tmp::local_tmp(disk, RAM).join(format!("fdb_ingest_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    POOL_PAGES.store(pages, Ordering::Relaxed);
    let result = run(&dir, &parts, commits);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

struct Args {
    /// All parts if empty.
    parts: Vec<String>,
    /// How many commits to catch up with.
    commits: usize,
    /// The size of every buffer pool.
    pages: usize,
}

fn arguments() -> Args {
    let mut args = Args {
        parts: Vec::new(),
        commits: 100_000,
        pages: 4096,
    };
    for arg in std::env::args().skip(1) {
        let number = |text: &str| text.parse().ok().filter(|&n: &usize| n > 0);
        let known = match arg.split_once('=') {
            Some(("commits", n)) => number(n).map(|n| args.commits = n).is_some(),
            // Every page of the pool is in memory, so this is bounded like the default.
            Some(("pages", n)) => number(n)
                .filter(|&n| n <= 4096)
                .map(|n| args.pages = n)
                .is_some(),
            _ => ["apply", "streams", "catchup", "live"].contains(&arg.as_str()),
        };
        if !known {
            eprintln!(
                "usage: ingest-bench [apply] [streams] [catchup] [live] [commits=<n>] \
                 [pages=<n>, at most 4096]"
            );
            std::process::exit(2);
        }
        if !arg.contains('=') {
            args.parts.push(arg);
        }
    }
    args
}

fn run(dir: &Path, parts: &[String], commits: usize) -> Result<()> {
    let wanted = |part: &str| parts.is_empty() || parts.iter().any(|p| p == part);
    if wanted("apply") {
        apply(dir)?;
    }
    if wanted("streams") {
        streams(dir)?;
    }
    if wanted("catchup") {
        catch_up(dir, commits)?;
    }
    if wanted("live") {
        live(dir)?;
    }
    Ok(())
}

fn open(dir: &Path, name: &str, sync_on_commit: bool) -> Result<Arc<Database>> {
    let config = DbConfig {
        sync_on_commit,
        buffer_pool_pages: POOL_PAGES.load(Ordering::Relaxed),
        ..DbConfig::default()
    };
    Database::open(dir.join(name), config).map(Arc::new)
}

/// Bytes of all files below `dir`.
fn disk_bytes(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .filter_map(|entry| Some((entry.path(), entry.metadata().ok()?)))
        .map(|(path, meta)| {
            if meta.is_dir() {
                disk_bytes(&path)
            } else {
                meta.len()
            }
        })
        .sum()
}

fn mib(bytes: u64) -> u64 {
    bytes >> 20
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1e3
}

fn median(times: &mut [Duration]) -> Duration {
    times.sort_unstable();
    times[times.len() / 2]
}

#[derive(Clone, Copy, PartialEq)]
enum Access {
    PrimaryKey,
    /// An index on a column in which ten rows have the same value.
    Index,
    None,
}

impl Access {
    fn name(self) -> &'static str {
        match self {
            Self::PrimaryKey => "primary key",
            Self::Index => "non-unique index",
            Self::None => "none",
        }
    }
}

/// Row `id` in its version `n`.
fn row(id: i64, n: i64) -> Vec<Value> {
    vec![
        Value::Int64(id),
        Value::Int64(id / 10),
        Value::VarChar(format!("name of row {id}")),
        Value::Int64(n),
    ]
}

/// Create table `t` with rows `0..rows` in version 0. Returns the row IDs by row.
fn load(db: &Database, access: Access, rows: i64) -> Result<(TableId, Vec<RowId>)> {
    let columns = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("grp", DataType::Int64, false),
        ColumnDef::new("name", DataType::VarChar, false),
        ColumnDef::new("n", DataType::Int64, false),
    ];
    let indexes = match access {
        Access::PrimaryKey => vec![("t_pkey".into(), vec![0], true, true)],
        Access::Index => vec![("t_grp".into(), vec![1], false, false)],
        Access::None => Vec::new(),
    };
    let (table, _) = db.create_table_with_indexes("t", columns, indexes)?;
    let mut row_ids = Vec::with_capacity(rows as usize);
    for from in (0..rows).step_by(20_000) {
        let mut txn = db.begin_txn();
        for id in from..rows.min(from + 20_000) {
            row_ids.push(txn.insert(table, row(id, 0))?);
        }
        txn.commit()?;
    }
    Ok((table, row_ids))
}

fn delta(target: &IngestTarget, rows: Vec<(Vec<Value>, i64)>) -> Result<IngestDelta> {
    let (rows, weights): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let batch = rows_to_record_batch(target.schema(), &rows)?;
    Ok(IngestDelta {
        target: target.clone(),
        rows: ExecBatch::with_weights(batch, Int64Array::from(weights))?,
    })
}

/// The cost of finding rows by their contents. Each round updates, deletes and inserts other rows.
fn apply(dir: &Path) -> Result<()> {
    println!("\n## Deltas applied to {ROWS} rows, `sync_on_commit` on, median times\n");
    println!(
        "| rows found through | early writeback | operation | rows | rounds | apply ms | commit ms |"
    );
    println!("|{}", " --- |".repeat(7));
    let mut disk = 0;
    for access in [Access::PrimaryKey, Access::Index, Access::None] {
        let db = open(dir, "apply", true)?;
        load(&db, access, ROWS)?;
        let target = db.ingest_target("t")?;
        let mut next = 0;
        let rounds = 24;
        for batch in [1, 10_000] {
            // For each operation, the times of the call and of its commit.
            let mut variants: [[[Vec<Duration>; 2]; 3]; 2] = Default::default();
            for round in 0..2 * rounds {
                let variant = round % 2;
                db.bench_early_writeback(variant == 1)?;
                let times = &mut variants[variant];
                let ids: Vec<i64> = (next..next + batch).map(|i| i * STRIDE % ROWS).collect();
                next += batch;
                let update = |id| [(row(id, 0), -1), (row(id, 1), 1)];
                let steps = [
                    ids.iter().flat_map(|&id| update(id)).collect(),
                    ids.iter().map(|&id| (row(id, 1), -1)).collect(),
                    ids.iter().map(|&id| (row(id, 0), 1)).collect(),
                ];
                for (rows, times) in steps.into_iter().zip(times) {
                    let delta = [delta(&target, rows)?];
                    let mut txn = db.begin_owned_txn();
                    let start = Instant::now();
                    let counts = txn.apply_zset(&delta)?;
                    times[0].push(start.elapsed());
                    // Without a primary key, an update deletes and inserts.
                    let rows = counts.updated + counts.deleted.max(counts.inserted);
                    assert_eq!(rows, batch as u64);
                    let start = Instant::now();
                    txn.commit()?;
                    times[1].push(start.elapsed());
                }
            }
            for (enabled, times) in [false, true].into_iter().zip(&mut variants) {
                for (operation, [apply, commit]) in ["update", "delete", "insert"].iter().zip(times)
                {
                    println!(
                        "| {} | {enabled} | {operation} | {batch} | {rounds} | {:.3} | {:.1} |",
                        access.name(),
                        ms(median(apply)),
                        ms(median(commit)),
                    );
                }
            }
        }
        disk = disk.max(disk_bytes(dir));
        drop(db);
        std::fs::remove_dir_all(dir)?;
    }
    println!("\nAt most {} MiB on disk.", mib(disk));
    Ok(())
}

/// The result of one case of [`streams`].
struct Commits {
    per_second: f64,
    p50: Duration,
    p99: Duration,
    per_sync: f64,
}

/// The result in the middle by `key`.
fn middle<T>(mut runs: Vec<T>, key: impl Fn(&T) -> f64) -> T {
    runs.sort_by(|a, b| key(a).total_cmp(&key(b)));
    runs.swap_remove(runs.len() / 2)
}

/// Updates of single rows by several threads, through a stream each and by row ID without one.
fn streams(dir: &Path) -> Result<()> {
    println!(
        "\n## Commits that update one of {SMALL_ROWS} rows, median of {ROUNDS} rounds\n\n\
         | sync_on_commit | threads | writes | commits/s | p50 µs | p99 µs | commits per sync |"
    );
    println!("|{}", " --- |".repeat(7));
    let mut disk = 0;
    for sync in [true, false] {
        let db = open(dir, "streams", sync)?;
        let (table, row_ids) = load(&db, Access::PrimaryKey, SMALL_ROWS)?;
        let mut versions = vec![0; SMALL_ROWS as usize];
        let cases = [1, 2, 4, 8].map(|threads| [(threads, false), (threads, true)]);
        let cases = cases.as_flattened();
        let mut runs: Vec<Vec<Commits>> = cases.iter().map(|_| Vec::new()).collect();
        for round in 0..ROUNDS {
            // Start with another case each time, so that drift of the machine hits all alike.
            for i in 0..cases.len() {
                let case = (i + round * 3) % cases.len();
                let (threads, through_streams) = cases[case];
                let run = update(
                    &db,
                    table,
                    &row_ids,
                    &mut versions,
                    threads,
                    through_streams,
                );
                runs[case].push(run?);
            }
        }
        for ((threads, through_streams), runs) in cases.iter().zip(runs) {
            let run = middle(runs, |run| run.per_second);
            println!(
                "| {sync} | {threads} | {} | {:.0} | {:.0} | {:.0} | {} |",
                ["row ID", "stream"][usize::from(*through_streams)],
                run.per_second,
                ms(run.p50) * 1e3,
                ms(run.p99) * 1e3,
                if sync {
                    format!("{:.1}", run.per_sync)
                } else {
                    "-".into()
                },
            );
        }
        disk = disk.max(disk_bytes(dir));
        drop(db);
        std::fs::remove_dir_all(dir)?;
    }
    println!("\nAt most {} MiB on disk.", mib(disk));
    Ok(())
}

/// Let every thread update its own part of the rows for [`RUN`].
fn update(
    db: &Arc<Database>,
    table: TableId,
    row_ids: &[RowId],
    versions: &mut [i64],
    threads: usize,
    through_streams: bool,
) -> Result<Commits> {
    let part = versions.len() / threads;
    let before = db.wal_stats().sync_epochs;
    let start = Instant::now();
    let mut times = thread::scope(|scope| -> Result<Vec<Duration>> {
        let workers: Vec<_> = versions
            .chunks_mut(part)
            .zip(row_ids.chunks(part))
            .enumerate()
            .map(|(i, (versions, row_ids))| {
                scope.spawn(move || {
                    if through_streams {
                        push_updates(db, &format!("s{i}"), (i * part) as i64, versions)
                    } else {
                        plain_updates(db, table, row_ids, versions)
                    }
                })
            })
            .collect();
        let mut times = Vec::new();
        for worker in workers {
            times.extend(worker.join().unwrap()?);
        }
        Ok(times)
    })?;
    let elapsed = start.elapsed();
    let syncs = db.wal_stats().sync_epochs - before;
    times.sort_unstable();
    Ok(Commits {
        per_second: times.len() as f64 / elapsed.as_secs_f64(),
        p50: times[times.len() / 2],
        p99: times[times.len() * 99 / 100],
        per_sync: times.len() as f64 / syncs as f64,
    })
}

/// Update the rows from `first` on, whose current versions are given, for [`RUN`].
fn push_updates(
    db: &Arc<Database>,
    name: &str,
    first: i64,
    versions: &mut [i64],
) -> Result<Vec<Duration>> {
    let target = db.ingest_target("t")?;
    let mut stream = db.open_ingest_stream(name)?;
    let mut seq = stream.position()?.last_seq;
    let mut times = Vec::new();
    let end = Instant::now() + RUN;
    while Instant::now() < end {
        let at = times.len() * STRIDE as usize % versions.len();
        let (id, n) = (first + at as i64, versions[at]);
        let delta = [delta(&target, vec![(row(id, n), -1), (row(id, n + 1), 1)])?];
        seq += 1;
        let start = Instant::now();
        stream.push(seq, &delta)?;
        times.push(start.elapsed());
        versions[at] += 1;
    }
    Ok(times)
}

/// The same without a stream, for rows whose IDs are known.
fn plain_updates(
    db: &Database,
    table: TableId,
    row_ids: &[RowId],
    versions: &mut [i64],
) -> Result<Vec<Duration>> {
    let mut times = Vec::new();
    let end = Instant::now() + RUN;
    while Instant::now() < end {
        let at = times.len() * STRIDE as usize % versions.len();
        let start = Instant::now();
        let mut txn = db.begin_txn();
        txn.update(table, row_ids[at], &[(3, Value::Int64(versions[at] + 1))])?;
        txn.commit()?;
        times.push(start.elapsed());
        versions[at] += 1;
    }
    Ok(times)
}

fn follow(copy: &Arc<Database>, source: &Arc<Database>) -> Result<Subscription> {
    copy.create_subscription(
        "source",
        Box::new(DatabaseSource::new(Arc::clone(source))),
        SubscriptionOptions::new(ReplicationScope::AllTables),
    )
}

/// The sum of all versions, which every update increments.
fn versions(db: &Arc<Database>) -> Result<i64> {
    let txn = db.begin_txn();
    let mut sum = 0;
    for batch in txn.scan_arrow(
        db.table_id("t")?,
        RowId(0)..RowId(u64::MAX),
        Some(&[3]),
        false,
    )? {
        let column = batch
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>();
        sum += column.expect("integers").values().iter().sum::<i64>();
    }
    Ok(sum)
}

/// Copies that were detached while their source committed updates.
fn catch_up(dir: &Path, commits: usize) -> Result<()> {
    println!("\n## Catching up with a table of {SMALL_ROWS} rows\n");
    println!(
        "| copy finds rows through | source commits | rows each | sync_on_commit | seconds | \
         commits/s | rows/s | WAL syncs | source MiB | copy MiB |"
    );
    println!("|{}", " --- |".repeat(10));
    // Without an index, every commit scans the table.
    let few = commits.min(1000);
    for (access, sync, commits, rows) in [
        (Access::PrimaryKey, false, commits, 1),
        (Access::PrimaryKey, true, commits, 1),
        (Access::PrimaryKey, false, commits / 10, 10),
        (Access::PrimaryKey, true, commits / 10, 10),
        (Access::Index, false, commits / 10, 1),
        (Access::None, false, few, 1),
    ] {
        if commits == 0 {
            continue;
        }
        let source = open(dir, "source", false)?;
        let (table, row_ids) = load(&source, access, SMALL_ROWS)?;
        let copy = open(dir, "copy", sync)?;
        drop(follow(&copy, &source)?);
        if access == Access::Index {
            // Subscriptions copy primary keys, but no other indexes.
            copy.create_index("t_grp", copy.table_id("t")?, vec![1], false)?;
        }
        let mut versions = vec![0; row_ids.len()];
        for commit in 0..commits {
            let mut txn = source.begin_txn();
            for i in 0..rows {
                let at = (commit * rows + i) * STRIDE as usize % versions.len();
                versions[at] += 1;
                txn.update(table, row_ids[at], &[(3, Value::Int64(versions[at]))])?;
            }
            txn.commit()?;
        }

        let head = source.latest_commit_ts();
        let origin = Box::new(DatabaseSource::new(Arc::clone(&source)));
        let mut subscription = copy.attach_subscription("source", origin)?;
        let syncs = copy.wal_stats().sync_epochs;
        let start = Instant::now();
        let mut reached = 0;
        while reached < head {
            match subscription.step(Duration::from_secs(1))? {
                StepOutcome::Applied {
                    source_commit_ts, ..
                }
                | StepOutcome::Progress { source_commit_ts } => reached = source_commit_ts,
                outcome => panic!("unexpected {outcome:?}"),
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        assert_eq!(self::versions(&copy)?, (commits * rows) as i64);
        println!(
            "| {} | {commits} | {rows} | {sync} | {seconds:.1} | {:.0} | {:.0} | {} | {} | {} |",
            access.name(),
            commits as f64 / seconds,
            (commits * rows) as f64 / seconds,
            copy.wal_stats().sync_epochs - syncs,
            mib(disk_bytes(&dir.join("source"))),
            mib(disk_bytes(&dir.join("copy"))),
        );
        drop((subscription, copy, source));
        std::fs::remove_dir_all(dir)?;
    }
    Ok(())
}

/// The result of one case of [`live`].
struct Followed {
    committed: f64,
    applied: f64,
    behind: u64,
    caught_up: Duration,
}

/// A copy that follows while its source is written. Both use the same disk.
fn live(dir: &Path) -> Result<()> {
    println!(
        "\n## Following a source that syncs commits, while threads update single rows. Median of \
         {ROUNDS} rounds\n\n\
         | source threads | sync_on_commit of the copy | source commits/s | applied/s meanwhile | \
         commits behind at the end | caught up after ms |"
    );
    println!("|{}", " --- |".repeat(6));
    let cases = [(1, true), (1, false), (8, true), (8, false)];
    let mut runs: Vec<Vec<Followed>> = cases.iter().map(|_| Vec::new()).collect();
    for round in 0..ROUNDS {
        for i in 0..cases.len() {
            let case = (i + round) % cases.len();
            let (threads, sync) = cases[case];
            runs[case].push(follow_writers(dir, threads, sync)?);
            std::fs::remove_dir_all(dir)?;
        }
    }
    for ((threads, sync), runs) in cases.iter().zip(runs) {
        let run = middle(runs, |run| run.applied);
        println!(
            "| {threads} | {sync} | {:.0} | {:.0} | {} | {:.0} |",
            run.committed,
            run.applied,
            run.behind,
            ms(run.caught_up),
        );
    }
    Ok(())
}

fn follow_writers(dir: &Path, threads: usize, sync: bool) -> Result<Followed> {
    let source = open(dir, "source", true)?;
    let (table, row_ids) = load(&source, Access::PrimaryKey, SMALL_ROWS)?;
    let mut new = vec![0; row_ids.len()];
    let copy = open(dir, "copy", sync)?;
    let worker = follow(&copy, &source)?.spawn()?;
    let start = Instant::now();
    let written = update(&source, table, &row_ids, &mut new, threads, false)?;
    let seconds = start.elapsed().as_secs_f64();
    let applied = copy.list_subscriptions()?[0].applied_commits;
    let start = Instant::now();
    copy.wait_for_source_commit("source", source.latest_commit_ts(), None)?;
    let caught_up = start.elapsed();
    assert_eq!(versions(&copy)?, new.iter().sum::<i64>());
    worker.stop()?;
    // Every update increments one version.
    let commits = new.iter().sum::<i64>() as u64;
    Ok(Followed {
        committed: written.per_second,
        applied: applied as f64 / seconds,
        behind: commits - applied,
        caught_up,
    })
}
