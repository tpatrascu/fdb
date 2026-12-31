//! Refuse every kind of retained block read at its first, second, middle and last occurrence in
//! real SQL plans. One worker runs inline, so the injection reaches each read and a refusal has
//! no sibling to ask. Each run must return the exact rows or fail with `MemoryLimitExceeded`,
//! and leave no charge or file behind.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};
use crate::exec::spill::memory::{
    act_at_nth_admission, record_admission_labels, refuse_nth_labelled,
};
use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

impl Fixture {
    fn new(name: &str, memory_limit_bytes: usize) -> Self {
        Self::with_batch(name, memory_limit_bytes, 64)
    }

    fn with_batch(name: &str, memory_limit_bytes: usize, target_batch_size: usize) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "fdb_read_sweep_{name}_{memory_limit_bytes}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: false,
            exec: ExecutionConfig {
                memory_limit_bytes,
                worker_threads: 1,
                target_batch_size,
                ..ExecutionConfig::default()
            },
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, config).unwrap());
        Self { dir, db }
    }

    /// `l(id, k, pad)` and `r(id, k, pad)`, keyed by the given functions.
    fn load(&self, sizes: [i64; 2], keys: [fn(i64) -> i64; 2]) {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        for (side, table) in ["l", "r"].into_iter().enumerate() {
            session
                .execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL, k BIGINT NOT NULL, pad VARCHAR NOT NULL)"
                ))
                .unwrap();
            let id = self.db.table_id(table).unwrap();
            let mut txn = self.db.begin_txn();
            for i in 0..sizes[side] {
                let pad = format!("{table}{:05}{}", i * 7919 % 10_007, "p".repeat(400));
                txn.insert(
                    id,
                    vec![
                        Value::Int64(i),
                        Value::Int64(keys[side](i)),
                        Value::VarChar(pad),
                    ],
                )
                .unwrap();
            }
            txn.commit().unwrap();
        }
    }

    fn query(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut rows = match SqlSession::new(Arc::clone(&self.db)).execute(sql)? {
            SqlResult::Query { rows, .. } => rows,
            other => panic!("{other:?}"),
        };
        if !sql.contains("ORDER BY l.pad, l.id") {
            rows.sort_by_key(|row| format!("{row:?}"));
        }
        Ok(rows)
    }

    fn assert_clean(&self, context: &str) {
        assert_eq!(self.db.memory_manager().used_bytes(), 0, "{context}");
        assert_eq!(self.db.spill_manager().active_file_count(), 0, "{context}");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Sweep `labels` in `sql`. Every label must occur, and its refusal must fire.
fn sweep(
    name: &str,
    sizes: [i64; 2],
    keys: [fn(i64) -> i64; 2],
    sql: &str,
    labels: &[&'static str],
) {
    sweep_at(128 * 1024, name, sizes, keys, sql, labels);
}

fn sweep_at(
    limit: usize,
    name: &str,
    sizes: [i64; 2],
    keys: [fn(i64) -> i64; 2],
    sql: &str,
    labels: &[&'static str],
) {
    let reference = Fixture::new(name, 512 * 1024 * 1024);
    reference.load(sizes, keys);
    let expected = reference.query(sql).unwrap();
    assert!(!expected.is_empty());
    let spill = Fixture::new(name, limit);
    spill.load(sizes, keys);
    let (rows, seen) = record_admission_labels(|| spill.query(sql));
    if let Err(error) = &rows {
        let trace = spill.db.memory_manager().admission_trace();
        panic!(
            "{name}: {error}: {:#?}",
            &trace[trace.len().saturating_sub(12)..]
        );
    }
    assert!(rows.unwrap() == expected, "{name}: uninjected rows differ");
    spill.assert_clean(name);
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for label in &seen {
        *counts.entry(label).or_default() += 1;
    }
    let mut outcomes: BTreeMap<&str, [usize; 2]> = BTreeMap::new();
    for &label in labels {
        let count = counts.get(label).copied().unwrap_or_default();
        assert!(count > 0, "{name}: no {label} in {counts:?}");
        let mut positions = vec![0, 1, count / 2, count - 1];
        positions.sort_unstable();
        positions.dedup();
        for nth in positions {
            let context = format!("{name}: {label} occurrence {nth}/{count}");
            let (result, fired) = refuse_nth_labelled(label, nth, || spill.query(sql));
            // Partition seeds change the number of later reads. The first always exists.
            assert!(fired || nth > 0, "{context} did not fire");
            let outcome = outcomes.entry(label).or_default();
            match result {
                Ok(rows) => {
                    outcome[0] += usize::from(fired);
                    assert!(rows == expected, "{context} changed rows");
                }
                Err(Error::MemoryLimitExceeded { .. }) if fired => outcome[1] += 1,
                Err(error) => panic!("{context}: {error}"),
            }
            spill.assert_clean(&context);
        }
        // The operator state survives a refused read, so a later query is unaffected.
        assert!(
            spill.query(sql).unwrap() == expected,
            "{name}: after {label}"
        );
    }
    eprintln!("{name}: [exact, refused] {outcomes:?}");
}

const UNIFORM: [fn(i64) -> i64; 2] = [|i| i % 211, |i| i % 197];
const SKEWED: [fn(i64) -> i64; 2] = [|i| 41 + i % 2, |_| 42];

#[test]
fn grace_partition_reads() {
    sweep(
        "grace",
        [600, 900],
        UNIFORM,
        "SELECT l.id, r.id, l.pad, r.pad FROM l JOIN r ON l.k = r.k AND l.id + r.id >= 0",
        &["grace_probe_read", "grace_build_read"],
    );
}

#[test]
fn grace_repartition_reads() {
    sweep(
        "repartition",
        [700, 4_000],
        [|i| i, |i| i % 3_500],
        "SELECT l.id, r.id, r.pad FROM l LEFT JOIN r ON l.k = r.k AND l.id + r.id >= 0",
        &[
            "grace_repartition_build_read",
            "grace_repartition_probe_read",
        ],
    );
}

#[test]
fn skew_fallback_reads() {
    sweep(
        "skew",
        [60, 700],
        SKEWED,
        "SELECT l.id, r.id, r.pad FROM l LEFT JOIN r ON l.k = r.k AND r.id + l.id * 0 = 595",
        &["grace_build_read", "grace_probe_read"],
    );
}

#[test]
fn skewed_single_reads() {
    sweep(
        "single",
        [60, 700],
        SKEWED,
        "SELECT l.id, (SELECT r.pad FROM r WHERE r.k = l.k AND r.id + l.id * 0 = 595) FROM l",
        &[
            "grace_skew_single_probe_block",
            "spilled_single_build_block",
        ],
    );
}

#[test]
fn nested_loop_reads() {
    sweep(
        "nlj",
        [40, 700],
        UNIFORM,
        "SELECT l.id, r.id, r.pad FROM l LEFT JOIN r ON l.id + r.id = 650 AND r.pad > 'a'",
        &["nlj_build_block"],
    );
}

#[test]
fn window_and_spool_reads() {
    sweep(
        "window",
        [900, 1],
        [|i| i % 3, |i| i],
        "SELECT COUNT(*), MAX(w.s), MIN(w.pad) FROM \
         (SELECT l.pad AS pad, ROW_NUMBER() OVER () AS s FROM l) w",
        &["window_run_read"],
    );
    sweep(
        "spool",
        [900, 40],
        UNIFORM,
        "WITH c AS MATERIALIZED (SELECT id, k, pad FROM l WHERE id + k > 3) \
         SELECT x.id, y.pad FROM c x JOIN c y ON x.id = y.id",
        &["spool_read_block"],
    );
}

/// A probe fed by a lazy sorted merge, with a build small enough for RAM. Its block reads draw
/// on the protected workspace first and never ask the manager, so only opening it can be refused.
#[test]
fn sorted_merge_probe_reads() {
    sweep_at(
        256 * 1024,
        "merge_probe",
        [1_500, 20],
        [|i| i % 40, |i| i],
        "SELECT COUNT(*), MIN(x.pad), MAX(r.id) FROM \
         (SELECT l.k AS k, l.pad AS pad FROM l ORDER BY l.pad, l.id LIMIT 1200) x \
         JOIN r ON x.k = r.k",
        &["spool_sorted_merge", "merge_sources"],
    );
}

/// A spilled sort feeding a join used to force Grace at any budget, because the probe's read
/// size was unknown. The merge now reports it and takes its share of the handoff, so the small
/// build stays in RAM. A second probe reads the same kind of merge through `UNION ALL`.
#[test]
fn a_sorted_merge_probe_keeps_a_small_build_in_ram() {
    let sorted = "SELECT l.k AS k, l.pad AS pad FROM l ORDER BY l.pad, l.id LIMIT 1200";
    for sql in [
        format!("SELECT COUNT(*), MIN(x.pad), MAX(r.id) FROM ({sorted}) x JOIN r ON x.k = r.k"),
        format!(
            "SELECT COUNT(*), MIN(x.pad), MAX(r.id) FROM \
             (SELECT * FROM ({sorted}) y UNION ALL SELECT k, pad FROM l WHERE id < 9) x \
             JOIN r ON x.k = r.k"
        ),
    ] {
        let mut answers = Vec::new();
        for limit in [256 * 1024, 512 * 1024 * 1024] {
            let fixture = Fixture::new("ram_merge_probe", limit);
            fixture.load([1_500, 20], [|i| i % 40, |i| i]);
            let mut session = SqlSession::new(Arc::clone(&fixture.db));
            let result = session.execute(&sql).unwrap();
            let SqlResult::Query { rows, .. } = result else {
                panic!("{result:?}")
            };
            let stats = session.last_exec_stats();
            assert_eq!(
                (stats.ram_hash_builds, stats.grace_hash_builds),
                (1, 0),
                "{limit}: {stats:?}"
            );
            assert_eq!(stats.bytes_spilled > 0, limit == 256 * 1024, "{stats:?}");
            fixture.assert_clean(&sql);
            answers.push(rows);
        }
        assert_eq!(answers[0], answers[1]);
    }
}

/// Every retained run used to keep up to 16 KiB of fences whatever the limit, so a sort on
/// kilobyte keys ran out of memory after about fifteen runs. One worker makes it repeatable.
#[test]
fn wide_key_sorts_fit_a_small_budget() {
    let sql = "SELECT COUNT(*), MIN(x.pad), MAX(x.pad) FROM \
               (SELECT l.pad AS pad FROM l ORDER BY l.pad, l.id LIMIT 1200) x";
    let mut answers = Vec::new();
    for limit in [256 * 1024, 512 * 1024 * 1024] {
        let fixture = Fixture::with_batch("wide_sort", limit, 4096);
        fixture.load([0, 0], UNIFORM);
        let table = fixture.db.table_id("l").unwrap();
        let mut txn = fixture.db.begin_txn();
        for i in 0..1_500 {
            let pad = format!("{:05}{}", i * 7919 % 10007, "p".repeat(1000));
            let row = vec![Value::Int64(i), Value::Int64(i), Value::VarChar(pad)];
            txn.insert(table, row).unwrap();
        }
        txn.commit().unwrap();
        answers.push(fixture.query(sql).unwrap());
        fixture.assert_clean("wide_sort");
    }
    assert_eq!(answers[0], answers[1]);
}

/// A competitor takes every free byte at one admission and keeps it until the query ends. Once
/// a RAM join is published, its probe input, matches, output and stage queue run on the handoff
/// alone, so the query must still answer exactly from its first pull on.
fn assert_probe_needs_no_free_memory(
    name: &str,
    sql: &str,
    pull: &str,
    run: impl Fn(&Fixture, &str) -> Result<Vec<Vec<Value>>>,
) {
    let fixture = Fixture::new(name, 256 * 1024);
    fixture.load([1_500, 20], [|i| i % 400, |i| i]);
    let (expected, labels) = record_admission_labels(|| run(&fixture, sql));
    let expected = expected.unwrap();
    assert!(!expected.is_empty());
    // Every build has published once the last one is funded.
    let published = labels
        .iter()
        .rposition(|&label| label == "hash_join_table_workspace")
        .unwrap_or_else(|| panic!("{name}: no RAM build in {labels:?}"));
    let first = published
        + labels[published..]
            .iter()
            .position(|&label| label == pull)
            .unwrap_or_else(|| panic!("{name}: no {pull} in {:?}", &labels[published..]));
    let end = labels.len();
    // The first pulls one by one, then a sample up to the last admission.
    let step = (end - first).div_ceil(24).max(1);
    for nth in
        (first..end).filter(|nth| nth - first < 8 || (nth - first) % step == 0 || nth + 1 == end)
    {
        let manager = Arc::clone(fixture.db.memory_manager());
        let held = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&held);
        let (result, fired) = act_at_nth_admission(
            nth,
            move || {
                let mut competitor = manager.reserve("competitor", None);
                competitor.try_grow(manager.available_bytes()).unwrap();
                *slot.lock().unwrap() = Some(competitor);
            },
            || run(&fixture, sql),
        );
        match result {
            Ok(rows) => assert!(rows == expected, "{name}: {nth} {fired:?} changed rows"),
            Err(error) => {
                let trace = fixture.db.memory_manager().admission_trace();
                let tail = &trace[trace.len().saturating_sub(3)..];
                panic!("{name}: {nth} ({first}..{end}) {fired:?}: {error}: {tail:#?}")
            }
        }
        assert!(held.lock().unwrap().take().is_some(), "{name}: {nth}");
        fixture.assert_clean(name);
    }
    eprintln!("{name}: {} admissions after the handoff", end - first);
}

const MERGE_PROBE: &str = "SELECT x.k FROM (SELECT l.k AS k, l.pad AS pad FROM l \
    ORDER BY l.pad, l.id LIMIT 1200) x JOIN r ON x.k = r.k WHERE r.id < 2";

#[test]
fn a_published_ram_join_probes_without_any_free_memory() {
    assert_probe_needs_no_free_memory(
        "paused_merge",
        MERGE_PROBE,
        "spool_sorted_merge",
        Fixture::query,
    );
}

/// A streamed result and a `UNION ALL` branch queue their outputs between pulls.
#[test]
fn a_stepped_ram_join_probes_without_any_free_memory() {
    assert_probe_needs_no_free_memory(
        "paused_stream",
        MERGE_PROBE,
        "spool_sorted_merge",
        |fixture, sql| {
            let session = SqlSession::new(Arc::clone(&fixture.db));
            let mut stream = session.execute_stream(sql)?;
            let mut rows = Vec::new();
            while let Some(batch) = stream.next_batch() {
                batch?.append_rows(&mut rows)?;
            }
            Ok(rows)
        },
    );
    assert_probe_needs_no_free_memory(
        "paused_union",
        "WITH c AS MATERIALIZED (SELECT id, k, pad FROM l WHERE id + k > 3) \
         SELECT c.id, c.pad FROM c JOIN r ON c.k = r.k WHERE r.id < 2 \
         UNION ALL SELECT c.id, c.pad FROM c JOIN r ON c.k = r.k WHERE r.id = 5",
        "spool_read_block",
        Fixture::query,
    );
}
