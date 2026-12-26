//! `view-cdc-bench`: what durable materialized view slots cost the commits, the view and the
//! disk. Compares no slot, one slot and four overlapping slots on one view, then measures a
//! delta larger than the memory budget and a consumer that never comes back. Last, compares
//! in-memory views with durable ones.
//!
//! Name any of `steady`, `large`, `abandoned` and `memory` as arguments to run only those parts.
//! All of them take about four minutes. Uses up to about 1.1 GiB in a directory of its own under
//! `$TMPDIR`, which has to be on a local disk. `large` and `memory` write more than 10 GB each.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fdb::{
    CdcReadEvent, ColumnDef, DataType, Database, DbConfig, Error, Result, TableId, Value,
    ViewCdcStats, ViewRefreshMode,
};

mod bench_tmp;

/// What `large` needs, about 1.1 GiB of files at a time.
const DISK: u64 = 1200 << 20;
const RAM: u64 = 256 << 20;
const GROUPS: i64 = 1000;
const ROUNDS: usize = 3;

fn main() -> Result<()> {
    let dir =
        bench_tmp::local_tmp(DISK, RAM).join(format!("fdb_view_cdc_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let result = run(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

fn run(dir: &Path) -> Result<()> {
    let parts: Vec<String> = std::env::args().skip(1).collect();
    let wanted = |part: &str| parts.is_empty() || parts.iter().any(|p| p == part);
    if wanted("steady") {
        compare_slots(dir)?;
    }
    if wanted("large") {
        large_delta(dir)?;
    }
    if wanted("abandoned") {
        abandoned(dir)?;
    }
    if wanted("memory") {
        in_memory(dir)?;
        smallest_limits(dir)?;
    }
    Ok(())
}

fn compare_slots(dir: &Path) -> Result<()> {
    for (durable, commits) in [(true, 1000), (false, 10_000)] {
        println!("\n## {commits} commits, sync_on_commit = {durable}, median of {ROUNDS} rounds\n");
        println!(
            "| mode | slots | commits/s | p50 µs | p99 µs | applied after ms | WAL syncs | \
             writer CPU ms | commits out | KiB out | publications | file syncs | max queue | \
             max A-D | max D-K | overflows | repairs | ckpt waits | ckpt wait ms |"
        );
        println!("|{}", " --- |".repeat(19));
        let mut runs: Vec<Vec<Run>> = (0..6).map(|_| Vec::new()).collect();
        for round in 0..ROUNDS {
            // Alternate, so that drift of the machine hits all cases alike.
            for i in 0..6 {
                let case = (i + round) % 6;
                let mode = [ViewRefreshMode::Sync, ViewRefreshMode::Async][case / 3];
                let slots = [0, 1, 4][case % 3];
                runs[case].push(steady(dir, mode, slots, durable, commits)?);
            }
        }
        for (case, mut runs) in runs.into_iter().enumerate() {
            runs.sort_by_key(|r| r.elapsed);
            let r = &runs[ROUNDS / 2];
            let s = &r.stats;
            println!(
                "| {} | {} | {:.0} | {:.0} | {:.0} | {:.1} | {} | {:.1} | {} | {} | {} | {} | {} \
                 | {} | {} | {} | {} | {} | {:.1} |",
                ["sync", "async"][case / 3],
                [0, 1, 4][case % 3],
                commits as f64 / r.elapsed.as_secs_f64(),
                r.p50.as_nanos() as f64 / 1e3,
                r.p99.as_nanos() as f64 / 1e3,
                r.caught_up.as_secs_f64() * 1e3,
                r.wal_syncs,
                r.writer_cpu.as_secs_f64() * 1e3,
                s.commits_written,
                s.bytes_written / 1024,
                s.publications,
                s.data_syncs,
                s.max_queued_commits,
                r.max_output_lag,
                r.max_ack_lag,
                s.queue_overflows,
                s.repairs,
                s.checkpoint_waits,
                s.checkpoint_wait_ns as f64 / 1e6,
            );
        }
    }
    Ok(())
}

struct Run {
    elapsed: Duration,
    p50: Duration,
    p99: Duration,
    /// From the last commit until the view had applied it.
    caught_up: Duration,
    wal_syncs: u64,
    writer_cpu: Duration,
    max_output_lag: u64,
    max_ack_lag: u64,
    stats: ViewCdcStats,
}

fn fresh(dir: &Path, name: &str) -> PathBuf {
    let dir = dir.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn columns(names: &[&str]) -> Vec<ColumnDef> {
    let column = |n: &&str| ColumnDef::new(*n, DataType::Int64, false);
    names.iter().map(column).collect()
}

fn subscribe(db: &Database, name: &str, predicate: Option<&str>) -> Result<()> {
    let (_, snapshot) = match predicate {
        Some(p) => db.create_filtered_view_cdc_slot_with_snapshot(name, "v", p)?,
        None => db.create_view_cdc_slot_with_snapshot(name, "v")?,
    };
    snapshot.scan(|_| Ok(()))?.complete()
}

/// CPU time of all output writers of this process.
fn writer_cpu() -> Duration {
    let mut total = 0;
    for task in std::fs::read_dir("/proc/self/task").into_iter().flatten() {
        let Ok(task) = task else { continue };
        let read = |f: &str| std::fs::read_to_string(task.path().join(f)).unwrap_or_default();
        if read("comm").trim() == "fdb-view-output" {
            let stat = read("schedstat");
            total += stat
                .split(' ')
                .next()
                .and_then(|ns| ns.parse::<u64>().ok())
                .unwrap_or(0);
        }
    }
    Duration::from_nanos(total)
}

/// One writer updating sums, one consumer per slot that acknowledges as it goes.
fn steady(
    dir: &Path,
    mode: ViewRefreshMode,
    slots: usize,
    durable: bool,
    commits: usize,
) -> Result<Run> {
    let dir = fresh(dir, "steady");
    let config = DbConfig {
        sync_on_commit: durable,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config)?);
    let t = db.create_table("t", columns(&["k", "v"]))?;
    let mut txn = db.begin_txn();
    for k in 0..GROUPS {
        txn.insert(t, vec![Value::Int64(k), Value::Int64(1)])?;
    }
    txn.commit()?;
    db.create_materialized_view("v", "SELECT k, SUM(v) AS s FROM t GROUP BY k", mode)?;
    for i in 0..slots {
        let predicate = (i >= 2).then(|| format!("k < {}", GROUPS / i as i64));
        subscribe(&db, &format!("s{i}"), predicate.as_deref())?;
    }
    let done = Arc::new(AtomicBool::new(false));
    let last = Arc::new(AtomicU64::new(u64::MAX));
    let consumers: Vec<_> = (0..slots)
        .map(|i| {
            let mut reader = db.open_cdc_slot(&format!("s{i}"))?;
            let last = last.clone();
            Ok(thread::spawn(move || -> Result<()> {
                let mut unacked = 0;
                while reader.position() < last.load(Ordering::Acquire) {
                    let event = reader.next_event_blocking(Some(Duration::from_millis(20)))?;
                    unacked += u64::from(event.is_some());
                    // Acknowledgements rewrite the slot directory, so do it now and then.
                    if unacked >= 256 || (event.is_none() && unacked > 0) {
                        reader.ack(reader.position())?;
                        unacked = 0;
                    }
                }
                reader.ack(reader.position())
            }))
        })
        .collect::<Result<_>>()?;
    let monitor = {
        let (db, done) = (db.clone(), done.clone());
        thread::spawn(move || {
            let mut max = (0, 0);
            while !done.load(Ordering::Acquire) {
                if let Ok(Some(s)) = db.view_cdc_stats("v") {
                    max.0 = s
                        .applied_commit_ts
                        .saturating_sub(s.durable_commit_ts)
                        .max(max.0);
                    let acked = s.min_acked_commit_ts.unwrap_or(s.durable_commit_ts);
                    max.1 = s.durable_commit_ts.saturating_sub(acked).max(max.1);
                }
                thread::sleep(Duration::from_millis(1));
            }
            max
        })
    };
    let syncs = db.wal_stats().sync_epochs;
    let cpu = writer_cpu();
    let mut latency = Vec::with_capacity(commits);
    let start = Instant::now();
    for i in 0..commits {
        let mut txn = db.begin_txn();
        let k = i as i64 * 7919 % GROUPS;
        txn.insert(t, vec![Value::Int64(k), Value::Int64(i as i64)])?;
        let at = Instant::now();
        txn.commit()?;
        latency.push(at.elapsed());
        if i == commits / 2 {
            // Outside the latency of commits, but it competes with them for the disk.
            db.checkpoint_view("v")?;
        }
    }
    let elapsed = start.elapsed();
    let wal_syncs = db.wal_stats().sync_epochs - syncs;
    let head = db.latest_commit_ts();
    let end = Instant::now();
    db.wait_for_view_commit_ts("v", head, None)?;
    let caught_up = end.elapsed();
    last.store(head, Ordering::Release);
    for c in consumers {
        c.join().unwrap()?;
    }
    done.store(true, Ordering::Release);
    let (max_output_lag, max_ack_lag) = monitor.join().unwrap();
    latency.sort_unstable();
    Ok(Run {
        elapsed,
        p50: latency[commits / 2],
        p99: latency[commits * 99 / 100],
        caught_up,
        wal_syncs,
        writer_cpu: writer_cpu() - cpu,
        max_output_lag,
        max_ack_lag,
        stats: db.view_cdc_stats("v")?.unwrap_or_default(),
    })
}

/// One row joined with many makes a delta several times the memory budget.
fn large_delta(dir: &Path) -> Result<()> {
    const ROWS: i64 = 1_500_000;
    println!("\n## One commit whose output exceeds the memory budget\n");
    println!(
        "| mode | budget MiB | rows out | MiB out | peak MiB | MiB spilled | commit s | durable after s | \
         read s | repairs |"
    );
    println!("|{}", " --- |".repeat(10));
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = fresh(dir, "large");
        let mut config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        config.exec.memory_limit_bytes = 16 << 20;
        config.exec.spine_mem_budget_bytes = 2 << 20;
        let db = Database::open(&dir, config)?;
        let one = db.create_table("one", columns(&["k"]))?;
        let many = db.create_table("many", columns(&["k", "a", "b"]))?;
        fill(&db, many, ROWS)?;
        db.create_materialized_view(
            "v",
            "SELECT many.a, many.b FROM one JOIN many ON one.k = many.k",
            mode,
        )?;
        subscribe(&db, "s", None)?;
        let spilled = db.spill_manager().total_bytes_spilled();
        let start = Instant::now();
        let mut txn = db.begin_txn();
        txn.insert(one, vec![Value::Int64(1)])?;
        let ts = txn.commit()?;
        let commit = start.elapsed();
        let mut reader = db.open_cdc_slot("s")?;
        while db.view_cdc_stats("v")?.unwrap().durable_commit_ts < ts {
            thread::sleep(Duration::from_millis(1));
        }
        let durable = start.elapsed();
        let start = Instant::now();
        let mut rows = 0;
        while reader.position() < ts {
            if let Some(CdcReadEvent::Batch(b)) = reader.next_event_blocking(None)? {
                let fdb::CdcEntry::ViewZSetDelta { delta, .. } = &b.entries[0] else {
                    unreachable!("a view slot only delivers view changes")
                };
                let stop = AtomicBool::new(false);
                let mut scan = delta.scan_all(&stop)?;
                while let Some((batch, _)) = scan.next_batch()? {
                    rows += batch.num_rows();
                }
            }
        }
        assert_eq!(rows as i64, ROWS);
        let stats = db.view_cdc_stats("v")?.unwrap();
        println!(
            "| {mode:?} | 16 | {rows} | {} | {:.1} | {} | {:.2} | {:.2} | {:.2} | {} |",
            stats.bytes_written >> 20,
            db.memory_manager().peak_bytes() as f64 / f64::from(1 << 20),
            (db.spill_manager().total_bytes_spilled() - spilled) >> 20,
            commit.as_secs_f64(),
            durable.as_secs_f64(),
            start.elapsed().as_secs_f64(),
            stats.repairs,
        );
    }
    Ok(())
}

fn fill(db: &Database, table: TableId, rows: i64) -> Result<()> {
    for from in (0..rows).step_by(20_000) {
        let mut txn = db.begin_txn();
        for i in from..rows.min(from + 20_000) {
            txn.insert(
                table,
                vec![Value::Int64(1), Value::Int64(i), Value::Int64(-i)],
            )?;
        }
        txn.commit()?;
    }
    Ok(())
}

/// A consumer that never returns beside one that keeps up, with a small retention limit.
fn abandoned(dir: &Path) -> Result<()> {
    const LIMIT: usize = 1 << 20;
    println!("\n## A disconnected slot beside an active one, 1 MiB of retention\n");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Database::open(fresh(dir, "abandoned"), config)?;
    db.update_cdc_config(|cdc| {
        cdc.view_max_retention_bytes = LIMIT;
    })?;
    let t = db.create_table("t", columns(&["k", "v"]))?;
    db.create_materialized_view(
        "v",
        "SELECT k, SUM(v) AS s FROM t GROUP BY k",
        ViewRefreshMode::Sync,
    )?;
    subscribe(&db, "gone", None)?;
    subscribe(&db, "active", None)?;
    let mut reader = db.open_cdc_slot("active")?;
    let mut max = 0;
    let mut commits = 0;
    loop {
        for i in 0..100 {
            let mut txn = db.begin_txn();
            txn.insert(t, vec![Value::Int64(i), Value::Int64(1)])?;
            txn.commit()?;
        }
        commits += 100;
        while reader.position() < db.latest_commit_ts() {
            reader.next_event_blocking(None)?;
        }
        reader.ack(reader.position())?;
        max = max.max(db.view_cdc_stats("v")?.unwrap().retained_bytes);
        match db.open_cdc_slot("gone") {
            Ok(_) => {}
            Err(Error::CdcSlotExpired { .. }) => break,
            Err(e) => return Err(e),
        }
    }
    let stats = db.view_cdc_stats("v")?.unwrap();
    println!(
        "Expired after {commits} commits with at most {} KiB retained. Afterwards {} KiB in {} \
         segments, {} active and {} expired slots, {} KiB held by readers.",
        max >> 10,
        stats.retained_bytes >> 10,
        stats.segments,
        stats.active_slots,
        stats.expired_slots,
        stats.leased_bytes >> 10,
    );
    Ok(())
}

const VIEWS: [(&str, &str, i64); 3] = [
    ("sums", "SELECT k, SUM(v) AS s FROM t GROUP BY k", 1000),
    (
        "many sums",
        "SELECT k, SUM(v) AS s FROM t GROUP BY k",
        100_000,
    ),
    ("copy", "SELECT _k, k, v FROM t", 100_000),
];

#[derive(Default)]
struct MemoryRun {
    elapsed: Duration,
    p50: Duration,
    p99: Duration,
    max: Duration,
    caught_up: Duration,
    wal_bytes: u64,
    cdc_bytes: u64,
    state: usize,
    peak: usize,
}

/// Commits of 10 changed rows on a table of `keys` rows, without WAL syncs, which would hide the
/// cost of the views.
fn in_memory(dir: &Path) -> Result<()> {
    const COMMITS: usize = 10_000;
    println!("\n## In-memory views, {COMMITS} commits, median of {ROUNDS} rounds\n");
    println!(
        "| view | rows | storage | mode | commits/s | p50 µs | p99 µs | max ms | applied after ms | \
         WAL MiB | CDC MiB | state MiB | peak MiB |"
    );
    println!("|{}", " --- |".repeat(13));
    for (name, sql, keys) in VIEWS {
        let mut runs: Vec<Vec<MemoryRun>> = (0..5).map(|_| Vec::new()).collect();
        for round in 0..ROUNDS {
            for i in 0..5 {
                let case = (i + round) % 5;
                runs[case].push(in_memory_run(dir, sql, keys, case, 200, COMMITS)?);
            }
        }
        for (case, mut runs) in runs.into_iter().enumerate() {
            runs.sort_by_key(|r| r.elapsed);
            let r = &runs[ROUNDS / 2];
            let mib = |bytes: usize| bytes as f64 / (1 << 20) as f64;
            println!(
                "| {name} | {keys} | {} | {} | {:.0} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} |",
                ["no view", "durable", "durable", "in memory", "in memory"][case],
                ["", "sync", "async", "sync", "async"][case],
                COMMITS as f64 / r.elapsed.as_secs_f64(),
                r.p50.as_nanos() as f64 / 1e3,
                r.p99.as_nanos() as f64 / 1e3,
                r.max.as_secs_f64() * 1e3,
                r.caught_up.as_secs_f64() * 1e3,
                mib(r.wal_bytes as usize),
                mib(r.cdc_bytes as usize),
                mib(r.state),
                mib(r.peak),
            );
        }
    }
    Ok(())
}

/// Which limits are enough. A larger one than needed costs nothing but budget.
fn smallest_limits(dir: &Path) -> Result<()> {
    println!("\n## In-memory views, 5000 commits, by `limit_bytes`\n");
    println!("| view | rows | limit MiB | result | state MiB | peak MiB | max ms |");
    println!("|{}", " --- |".repeat(7));
    for (name, sql, keys) in VIEWS {
        for limit in [1, 8, 16, 32, 48, 64, 96, 128] {
            let mib = |bytes: usize| bytes as f64 / (1 << 20) as f64;
            let (result, r) = match in_memory_run(dir, sql, keys, 3, limit, 5000) {
                Ok(r) => ("enough", r),
                Err(Error::ViewMemoryExceeded { .. }) => ("not created", MemoryRun::default()),
                Err(Error::ViewEvicted { .. }) => ("evicted", MemoryRun::default()),
                Err(err) => return Err(err),
            };
            println!(
                "| {name} | {keys} | {limit} | {result} | {:.1} | {:.1} | {:.1} |",
                mib(r.state),
                mib(r.peak),
                r.max.as_secs_f64() * 1e3
            );
        }
    }
    Ok(())
}

fn in_memory_run(
    dir: &Path,
    sql: &str,
    keys: i64,
    case: usize,
    limit_mib: usize,
    commits: usize,
) -> Result<MemoryRun> {
    let dir = fresh(dir, "memory");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Database::open(&dir, config)?;
    let t = db.create_table("t", columns(&["_k", "k", "v"]))?;
    let mut rows = Vec::with_capacity(keys as usize);
    for chunk in (0..keys).collect::<Vec<_>>().chunks(10_000) {
        let mut txn = db.begin_txn();
        for &k in chunk {
            rows.push(txn.insert(t, vec![Value::Int64(k), Value::Int64(k), Value::Int64(1)])?);
        }
        txn.commit()?;
    }
    let mode = [ViewRefreshMode::Sync, ViewRefreshMode::Async][(case + 1) % 2];
    match case {
        0 => {}
        1 | 2 => _ = db.create_materialized_view("v", sql, mode)?,
        _ => _ = db.create_in_memory_view("v", sql, mode, Some(limit_mib << 20))?,
    }
    let before = db.stats();
    let mut latency = Vec::with_capacity(commits);
    let start = Instant::now();
    for i in 0..commits {
        let mut txn = db.begin_txn();
        for j in 0..10 {
            let k = (i * 10 + j) as i64 * 7919 % keys;
            txn.update(t, rows[k as usize], &[(2, Value::Int64(i as i64))])?;
        }
        let at = Instant::now();
        txn.commit()?;
        latency.push(at.elapsed());
    }
    let elapsed = start.elapsed();
    let end = Instant::now();
    if case > 0 {
        db.wait_for_view_commit_ts("v", db.latest_commit_ts(), None)?;
    }
    let caught_up = end.elapsed();
    let after = db.stats();
    let memory = (case > 2).then(|| db.view_memory_stats("v")).transpose()?;
    latency.sort_unstable();
    Ok(MemoryRun {
        elapsed,
        p50: latency[commits / 2],
        p99: latency[commits * 99 / 100],
        max: latency[commits - 1],
        caught_up,
        wal_bytes: after.wal.bytes_written - before.wal.bytes_written,
        cdc_bytes: after.cdc.total_bytes_appended - before.cdc.total_bytes_appended,
        state: memory.map_or(0, |m| m.state_bytes),
        peak: memory.map_or(0, |m| m.peak_bytes),
    })
}
