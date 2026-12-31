//! Phase 4B out-of-core spill-to-disk differential & low-memory stress tests.
//!
//! Verifies byte-exact SQL parity between low-memory spilled execution (`memory_limit_bytes = 2 MiB`
//! and tight `256 KiB`–`512 KiB` limits) and full in-memory execution (`512 MiB`) across:
//! - External merge sort & multi-pass fan-in (`ORDER BY`, floats `-0.0`/`+0.0`/`NaN`, `NULLS FIRST`/`LAST`)
//! - Large `TopK` (`ORDER BY ... LIMIT k OFFSET o`) external-sort fallback
//! - Grace `HashJoin` across all 7 `JoinKind`s (`INNER`, `LEFT`, `EXISTS`/`SEMI`, `NOT EXISTS`/`ANTI`,
//!   scalar subquery/`SINGLE`, `IN`/`NOT IN`/`MARK`, `CROSS`/non-equi `NestedLoopJoin`), chained 3-way
//!   joins, lazy `execute_stream`, and 100% single-key skew fallback
//! - Partitioned `HashAggregate` (exact `i128` `SUM(INT64)`, `SUM(UINT64)`, `SUM(FLOAT64)`, `AVG`,
//!   `MIN`/`MAX`, grouped & ungrouped `COUNT/SUM/AVG(DISTINCT ...)`) and Z-set `DISTINCT` / `EXCEPT`
//! - External `Window` (multi-partition + oversized unpartitioned streaming/2-pass fallback)
//! - Spilled multi-consumer `WITH` CTEs (`CteSpoolSink`)
//! - Resource hygiene: zero leaked `MemoryManager` bytes and zero leaked `tmp_spill/*.run` files
//!   after completion, early `LIMIT` stop, cancellation, runtime errors, and dropped `SqlBatchStream`,
//!   plus crash-orphan sweep on `Database::open()`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::exec::VecExpr;
use fdb::exec::pipeline::{OpDesc, PipelinePlan, SinkDesc, SourceDesc};
use fdb::exec::spill::RunFileReader;
use fdb::sql::binder::JoinKind;
use fdb::sql::planner::PhysicalPlan;
use fdb::{
    AtomicExecutionStats, CancelToken, ColumnDef, DataType, Database, DbConfig, Error,
    ExecutionConfig, SqlResult, SqlSession, Value,
};

const MIB: usize = 1024 * 1024;
const SPILL_LIMIT: usize = 2 * MIB;
const RAM_LIMIT: usize = 512 * MIB;

fn unique_test_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "fdb_spill_test_{tag}_{}_{}",
        std::process::id(),
        id
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        Self(unique_test_dir(tag))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_db(dir: &Path, memory_limit_bytes: usize, worker_threads: usize) -> Arc<Database> {
    open_db_with_batch_size(dir, memory_limit_bytes, worker_threads, 512)
}

fn open_db_with_batch_size(
    dir: &Path,
    memory_limit_bytes: usize,
    worker_threads: usize,
    target_batch_size: usize,
) -> Arc<Database> {
    open_db_with_ratio(
        dir,
        memory_limit_bytes,
        worker_threads,
        target_batch_size,
        0.75,
    )
}

fn open_db_with_ratio(
    dir: &Path,
    memory_limit_bytes: usize,
    worker_threads: usize,
    target_batch_size: usize,
    spill_trigger_ratio: f64,
) -> Arc<Database> {
    let cfg = DbConfig {
        sync_on_commit: false,
        exec: ExecutionConfig {
            memory_limit_bytes,
            spill_trigger_ratio,
            worker_threads,
            target_batch_size,
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    Arc::new(Database::open(dir, cfg).unwrap())
}

#[track_caller]
fn assert_clean_resources(db: &Database) {
    assert_eq!(
        db.memory_manager().used_bytes(),
        0,
        "MemoryManager leaked {} reserved bytes",
        db.memory_manager().used_bytes()
    );
    assert_eq!(
        db.spill_manager().active_file_count(),
        0,
        "SpillManager leaked {} active spill files",
        db.spill_manager().active_file_count()
    );
    let spill_dir = db.spill_manager().dir();
    if spill_dir.exists() {
        let leftover: Vec<PathBuf> = std::fs::read_dir(spill_dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("q_") && n.ends_with(".run"))
            })
            .collect();
        assert!(
            leftover.is_empty(),
            "leaked spill files on disk in {}: {:?}",
            spill_dir.display(),
            leftover
        );
    }
}

#[track_caller]
fn query_rows(session: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
    match session.execute(sql).unwrap_or_else(|error| {
        panic!(
            "query `{sql}` failed: {error}\n{}",
            admission_trace_tail(session.db())
        )
    }) {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected Query result for `{sql}`, got {other:?}"),
    }
}

fn query_plan(session: &SqlSession, sql: &str) -> Box<PipelinePlan> {
    let prepared = session
        .prepare(sql)
        .unwrap_or_else(|error| panic!("planning `{sql}` failed: {error}"));
    match prepared.plan().as_ref().clone() {
        PhysicalPlan::Query { plan, .. } => plan,
        other => panic!("expected query pipeline for `{sql}`, got {other:?}"),
    }
}

fn live_runs(db: &Database) -> Vec<Arc<RunFileReader>> {
    std::fs::read_dir(db.spill_manager().dir())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "run"))
        .map(|path| RunFileReader::open_path(path).unwrap())
        .collect()
}

fn query_rows_exact_bits(rows: &[Vec<Value>]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Float32(f) => format!("f32:0x{:08x}", f.to_bits()),
                    Value::Float64(f) => format!("f64:0x{:016x}", f.to_bits()),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn assert_rows_exact_ordered(actual: &[Vec<Value>], expected: &[Vec<Value>], label: &str) {
    assert_eq!(actual.len(), expected.len(), "row count for {label}");
    for (row, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(actual.len(), expected.len(), "row {row} width for {label}");
        for (col, (actual, expected)) in actual.iter().zip(expected).enumerate() {
            let matches = match (actual, expected) {
                (Value::Float32(a), Value::Float32(b)) => a.to_bits() == b.to_bits(),
                (Value::Float64(a), Value::Float64(b)) => a.to_bits() == b.to_bits(),
                _ => actual == expected,
            };
            assert!(
                matches,
                "{label} row {row} column {col}: {actual:?} != {expected:?}"
            );
        }
    }
}

fn assert_rows_exact_unordered(actual: &[Vec<Value>], expected: &[Vec<Value>], label: &str) {
    let mut a = query_rows_exact_bits(actual);
    let mut e = query_rows_exact_bits(expected);
    a.sort();
    e.sort();
    assert_eq!(a, e, "unordered row mismatch for {label}");
}

fn bulk_insert(db: &Database, table_name: &str, rows: impl IntoIterator<Item = Vec<Value>>) {
    let mut txn = db.begin_txn();
    let tid = db.table_id(table_name).unwrap();
    for row in rows {
        txn.insert(tid, row).unwrap();
    }
    if let Err(error) = txn.commit() {
        panic!(
            "commit into `{table_name}` failed: {error}\n{}",
            admission_trace_tail(db)
        );
    }
}

/// The most recent admission events, printed when a capped query or commit fails so the
/// refused allocation, its phase and its cause are on record (A1.2 trace).
fn admission_trace_tail(db: &Database) -> String {
    let events = db.memory_manager().admission_trace();
    let skip = events.len().saturating_sub(40);
    let mut out = format!(
        "admission trace (last {} of {} retained events):",
        events.len() - skip,
        events.len()
    );
    for e in &events[skip..] {
        out.push_str(&format!(
            "\n  #{} {:?}/{:?} op={} phase={} label={} kind={:?} worker={} part=({},{}) req={} used={} bound={} limit={} protected={} acknowledgements={}",
            e.seq,
            e.outcome,
            e.cause,
            e.operator,
            e.phase,
            e.label,
            e.kind,
            e.worker,
            e.partition_seed,
            e.partition_depth,
            e.requested,
            e.observed_used,
            e.ceiling,
            e.hard_limit,
            e.protected,
            e.relief_acknowledged,
        ));
    }
    out
}

/// 1. External Merge Sort & Large TopK fallback: 256 KiB limit vs 512 MiB RAM on wide payloads
///    including `-0.0`, `+0.0`, `NaN`, NULLs, `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`.
#[test]
fn external_sort_and_large_topk_match_in_memory_byte_for_byte() {
    let dir_ram = TestDir::new("sort_ram");
    let dir_spill = TestDir::new("sort_spill");

    let db_ram = open_db(dir_ram.path(), RAM_LIMIT, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);

    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("grp", DataType::Int32, true),
        ColumnDef::new("score", DataType::Float64, true),
        ColumnDef::new("payload", DataType::VarChar, true),
    ];
    db_ram.create_table("items", cols.clone()).unwrap();
    db_spill.create_table("items", cols).unwrap();

    // ~6 MiB of rows forces multi-run external sort and fan-in reduction under 256 KiB.
    let n = 6_000usize;
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let key = ((i * 7919) % n) as i64;
        let grp = if i % 11 == 0 {
            Value::Null
        } else {
            Value::Int32((i % 17) as i32)
        };
        let score = match i % 9 {
            0 => Value::Null,
            1 => Value::Float64(-0.0),
            2 => Value::Float64(0.0),
            3 => Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001)),
            4 => Value::Float64(f64::from_bits(0x7ff8_0000_0000_0002)),
            _ => Value::Float64(((key % 97) as f64) - 48.5),
        };
        let payload = format!("p{:06}_{}", key, "x".repeat(900));
        rows.push(vec![Value::Int64(key), grp, score, Value::VarChar(payload)]);
    }
    bulk_insert(&db_ram, "items", rows.clone());
    bulk_insert(&db_spill, "items", rows);

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));

    let queries = [
        "SELECT id, grp, score, payload FROM items ORDER BY grp DESC NULLS FIRST, score ASC NULLS LAST, id ASC",
        "SELECT id, grp, score, payload FROM items ORDER BY score DESC NULLS LAST, id DESC LIMIT 2500 OFFSET 300",
    ];
    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_ordered(&actual, &expected, q);
        let st = s_spill.last_exec_stats();
        assert!(
            st.bytes_spilled > 0 && st.spill_files_created > 0,
            "expected spill for `{q}`, got stats={st:?}"
        );
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
    }
}

/// 2. Grace Hash Join (all 7 JoinKinds + NULL keys + residual + chained 3-way + streaming)
///    and Spillable NestedLoopJoin under low memory.
#[test]
fn grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory() {
    grace_join_fixture_matches_in_memory(128 * 1024);
}

#[test]
fn grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory_at_256_kib() {
    grace_join_fixture_matches_in_memory(256 * 1024);
}

fn grace_join_fixture_matches_in_memory(limit_bytes: usize) {
    join_fixture(limit_bytes, 2, 0.75, false);
}

#[test]
fn correlated_in_isolated_across_worker_counts_and_trigger_ratios() {
    for threads in [1, 2, 4] {
        for ratio in [0.75, 1.0] {
            join_fixture(128 * 1024, threads, ratio, true);
        }
    }
}

fn join_fixture(limit_bytes: usize, threads: usize, ratio: f64, isolated: bool) {
    let dir_ram = TestDir::new("join_ram");
    let dir_spill = TestDir::new("join_spill");

    let db_ram = open_db(dir_ram.path(), RAM_LIMIT, 2);
    let db_spill = open_db_with_ratio(dir_spill.path(), limit_bytes, threads, 512, ratio);

    let cols_a = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("k", DataType::Int64, true),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    let cols_b = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("k", DataType::Int64, true),
        ColumnDef::new("tag", DataType::Int32, false),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    let cols_c = vec![
        ColumnDef::new("k", DataType::Int64, false),
        ColumnDef::new("label", DataType::VarChar, false),
    ];
    for db in [&db_ram, &db_spill] {
        db.create_table("a", cols_a.clone()).unwrap();
        db.create_table("b", cols_b.clone()).unwrap();
        db.create_table("c", cols_c.clone()).unwrap();
    }

    let mut rows_a = Vec::new();
    for i in 0..1_800i64 {
        let k = if i % 15 == 0 {
            Value::Null
        } else {
            Value::Int64(i % 700)
        };
        rows_a.push(vec![
            Value::Int64(i),
            k,
            Value::VarChar(format!("a{i:04}_{}", "A".repeat(400))),
        ]);
    }
    let mut rows_b = Vec::new();
    for i in 0..2_000i64 {
        let k = if i % 20 == 0 {
            Value::Null
        } else {
            Value::Int64((i * 3) % 600)
        };
        rows_b.push(vec![
            Value::Int64(i),
            k,
            Value::Int32((i % 5) as i32),
            Value::VarChar(format!("b{i:04}_{}", "B".repeat(500))),
        ]);
    }
    // Unique keys in `c` for scalar subquery (`Single`) and 3-way chained join.
    let mut rows_c = Vec::new();
    for i in 0..1_200i64 {
        rows_c.push(vec![
            Value::Int64(i * 2),
            Value::VarChar(format!("c{i:04}_{}", "C".repeat(600))),
        ]);
    }

    for db in [&db_ram, &db_spill] {
        bulk_insert(db, "a", rows_a.clone());
        bulk_insert(db, "b", rows_b.clone());
        bulk_insert(db, "c", rows_c.clone());
    }

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));

    let correlated_in = "SELECT a.id FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.tag <= 3 AND (b.pad > '' OR a.id < 0))";
    let narrow_in =
        "SELECT a.id FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.tag <= 3 AND b.pad > '')";
    if isolated {
        let expected = query_rows(&mut s_ram, correlated_in);
        let actual = query_rows(&mut s_spill, correlated_in);
        assert_rows_exact_unordered(&actual, &expected, correlated_in);
        let stats = s_spill.last_exec_stats();
        assert_eq!(
            stats.grace_hash_builds, 2,
            "{threads} workers, ratio {ratio}, {stats:?}"
        );
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
        return;
    }
    let queries = [
        // INNER + cross-table residual so build side is never pruned before HashJoinBuildSink
        "SELECT a.id, b.id, b.tag, b.pad FROM a INNER JOIN b ON a.k = b.k AND b.tag < 3 AND (a.id + b.id) >= 0",
        // LEFT + NULL keys + empty build partitions.
        "SELECT a.id, b.id, b.pad FROM a LEFT JOIN b ON a.k = b.k AND b.tag <= 3 AND (a.id + b.id) >= 0",
        // SEMI (EXISTS) with cross-table residual touching `b.pad`
        "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.tag <= 3 AND (a.id + b.id) >= 0 AND b.pad > '')",
        // ANTI (NOT EXISTS) with cross-table residual touching `b.pad`
        "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.tag <= 3 AND (a.id + b.id) >= 0 AND b.pad > '')",
        // WHERE IN is lowered to a semi join. Its build keeps only the key, so the integer key
        // fits in a typed RAM table and the wide one needs Grace.
        narrow_in,
        correlated_in,
        "SELECT b.id FROM b WHERE b.pad IN (SELECT x.pad FROM b x WHERE x.tag <= 3)",
        // SINGLE (scalar subquery against unique `c`)
        "SELECT a.id, (SELECT c.label FROM c WHERE c.k = a.k) AS lbl FROM a WHERE a.id < 400",
        // Spilled non-equi NestedLoopJoin (LEFT JOIN keeps ~800 KiB `c` on the right build side)
        "SELECT a.id, c.k, c.label FROM a LEFT JOIN c ON a.k > c.k AND a.k < c.k + 2 WHERE a.id < 80",
    ];

    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        let st = s_spill.last_exec_stats();
        if q == narrow_in {
            assert_eq!(st.ram_hash_builds, 1, "{st:?}");
        }
        if q == correlated_in {
            assert_eq!(st.grace_hash_builds, 2, "{st:?}");
        }
        if limit_bytes == 128 * 1024 && q != narrow_in {
            assert!(
                st.bytes_spilled > 0 && st.spill_files_created > 0,
                "expected spill for `{q}`, got stats={st:?}"
            );
        }
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
    }

    let cross_sql = "SELECT a.pad, c.label FROM (SELECT pad FROM a WHERE id < 145) a \
                     CROSS JOIN (SELECT label FROM c WHERE k < 290) c";
    let plan = query_plan(&s_spill, cross_sql);
    assert!(
        matches!(plan.stages.as_slice(), [stage] if matches!(stage.sink, SinkDesc::NestedLoopJoinBuild { .. }))
    );
    assert!(plan.final_stage.ops.iter().any(|op| matches!(
        op,
        OpDesc::NestedLoopJoinProbe {
            kind: JoinKind::Cross,
            on: None,
            ..
        }
    )));
    let expected = query_rows(&mut s_ram, cross_sql);
    let actual = query_rows(&mut s_spill, cross_sql);
    assert_eq!(actual.len(), 145 * 145);
    assert_rows_exact_unordered(&actual, &expected, cross_sql);
    if limit_bytes == 128 * 1024 {
        assert!(s_spill.last_exec_stats().bytes_spilled > 0);
    }
    assert_clean_resources(&db_spill);
    assert_clean_resources(&db_ram);

    // Keep both probe and build schemas distinct so the live runs identify their join stage.
    // With a wide column of each table, no build fits in memory, whatever the join order.
    let chained_sql = "SELECT a.id, a.pad, b.id, c.k, b.pad, c.label FROM a INNER JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k WHERE b.tag <= 3";
    let plan = query_plan(&s_spill, chained_sql);
    let builds: Vec<_> = plan
        .stages
        .iter()
        .filter_map(|stage| match &stage.sink {
            SinkDesc::HashJoinBuild {
                join_id,
                right_schema,
                ..
            } => Some((*join_id, right_schema)),
            _ => None,
        })
        .collect();
    assert_eq!(builds.len(), 2);
    // Each build is probed once, by the final pipeline or by the other build's pipeline,
    // depending on the join order the column statistics choose.
    let mut probes: Vec<_> = plan
        .stages
        .iter()
        .flat_map(|stage| stage.stage.ops.iter())
        .chain(plan.final_stage.ops.iter())
        .filter_map(|op| match op {
            OpDesc::HashJoinProbe {
                join_id,
                kind: JoinKind::Inner,
                ..
            } => Some(*join_id),
            _ => None,
        })
        .collect();
    probes.sort();
    let mut build_ids: Vec<_> = builds.iter().map(|(id, _)| *id).collect();
    build_ids.sort();
    assert_eq!(probes, build_ids);
    assert_ne!(builds[0].1, builds[1].1);
    // A build probed by an upstream pipeline is released when that pipeline finishes; the
    // builds the final pipeline probes stay live while the stream is open.
    let final_probes: Vec<usize> = plan
        .final_stage
        .ops
        .iter()
        .filter_map(|op| match op {
            OpDesc::HashJoinProbe { join_id, .. } => Some(*join_id),
            _ => None,
        })
        .collect();
    assert!(!final_probes.is_empty());
    let builds: Vec<_> = builds
        .into_iter()
        .filter(|(id, _)| final_probes.contains(id))
        .collect();

    let expected_stream = query_rows(&mut s_ram, chained_sql);
    let pushed = query_rows(&mut s_spill, chained_sql);
    assert!(s_spill.last_exec_stats().bytes_spilled > 0);
    assert_rows_exact_unordered(&pushed, &expected_stream, "chained push");
    assert_clean_resources(&db_spill);
    assert_clean_resources(&db_ram);

    let mut stream = s_spill.execute_stream(chained_sql).unwrap();
    let runs = live_runs(&db_spill);
    for (join_id, schema) in builds {
        assert!(
            runs.iter()
                .any(|run| run.schema() == schema && run.row_count() > 0),
            "no build run for chained join #{join_id}"
        );
    }
    drop(runs);
    let build_files = stream.stats().spill_files_created;
    let mut streamed_rows = Vec::new();
    while let Some(res) = stream.next_batch() {
        let eb = res.unwrap();
        eb.append_rows(&mut streamed_rows).unwrap();
    }
    assert!(stream.stats().spill_files_created > build_files);
    assert_rows_exact_unordered(&streamed_rows, &expected_stream, "chained_stream");
    assert_clean_resources(&db_spill);
    assert!(stream.next_batch().is_none());

    // Verify `Single` (scalar subquery) still raises multi-row error when spilled!
    let multi_err = s_spill
        .execute("SELECT a.id, (SELECT b.id FROM b WHERE b.k = a.k) FROM a WHERE a.id < 50")
        .unwrap_err();
    assert!(
        matches!(multi_err, Error::SqlExec(ref m) if m.contains("more than one row")),
        "expected scalar subquery multi-row error, got {multi_err:?}"
    );
    assert_clean_resources(&db_spill);
}

#[test]
fn projection_mark_and_mixed_numeric_joins_match_in_memory() {
    let dir_ram = TestDir::new("mark_ram");
    let dir_spill = TestDir::new("mark_spill");
    let db_ram = open_db(dir_ram.path(), RAM_LIMIT, 1);
    let db_spill = open_db(dir_spill.path(), SPILL_LIMIT, 1);
    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("id32", DataType::Int32, true),
        ColumnDef::new("id64_float", DataType::Float64, true),
        ColumnDef::new("tag", DataType::Int32, false),
        ColumnDef::new("payload", DataType::VarChar, false),
    ];
    let padding = "B".repeat(2_048);
    let rows = 26_000i64;
    let build_bytes = (rows as usize - 1) * padding.len();
    assert!(build_bytes > 50 * MIB);
    for db in [&db_ram, &db_spill] {
        db.create_table("wide", cols.clone()).unwrap();
        bulk_insert(
            db,
            "wide",
            (0..rows).map(|id| {
                vec![
                    Value::Int64(id),
                    if id == 1 {
                        Value::Null
                    } else {
                        Value::Int32(id as i32)
                    },
                    if id == 1 {
                        Value::Null
                    } else {
                        Value::Float64(id as f64)
                    },
                    Value::Int32((id % 3) as i32),
                    Value::VarChar(format!("{id:04}_{padding}")),
                ]
            }),
        );
    }
    let mut ram = SqlSession::new(Arc::clone(&db_ram));
    let mut spill = SqlSession::new(Arc::clone(&db_spill));

    for (sql, marks) in [
        (
            "SELECT a.id, (CASE WHEN a.id = 1 THEN NULL WHEN a.id = 0 THEN a.payload ELSE 'absent' END) \
                    IN (SELECT CASE WHEN b.id = 1 THEN NULL ELSE b.payload END FROM wide b) \
             FROM wide a WHERE a.id < 3",
            [Value::Bool(true), Value::Null, Value::Null],
        ),
        (
            "SELECT a.id, (CASE WHEN a.id = 1 THEN NULL WHEN a.id = 0 THEN a.payload ELSE 'absent' END) \
                    NOT IN (SELECT b.payload FROM wide b WHERE b.id <> 1) \
             FROM wide a WHERE a.id < 3",
            [Value::Bool(false), Value::Null, Value::Bool(true)],
        ),
    ] {
        let plan = query_plan(&spill, sql);
        assert!(
            matches!(plan.stages.as_slice(), [stage] if matches!(stage.sink, SinkDesc::NestedLoopJoinBuild { .. }))
        );
        assert!(plan.final_stage.ops.iter().any(|op| matches!(
            op,
            OpDesc::NestedLoopJoinProbe {
                kind: JoinKind::Mark { is_in: true },
                on: Some(_),
                ..
            }
        )));
        let expected = query_rows(&mut ram, sql);
        let actual = query_rows(&mut spill, sql);
        assert_eq!(actual.len(), 3);
        for (id, mark) in marks.into_iter().enumerate() {
            assert!(actual.contains(&vec![Value::Int64(id as i64), mark]));
        }
        assert_rows_exact_unordered(&actual, &expected, sql);
        let stats = spill.last_exec_stats();
        assert!(
            stats.bytes_spilled >= build_bytes as u64,
            "{sql}: {stats:?}"
        );
        assert!(
            stats.peak_memory_bytes <= SPILL_LIMIT as u64,
            "{sql}: {stats:?}"
        );
        assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{sql}");
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
    }

    for (sql, left_type, right_type, has_residual) in [
        (
            "SELECT a.id, b.payload FROM wide a LEFT JOIN wide b ON a.id32 = b.id WHERE a.id < 8",
            DataType::Int32,
            DataType::Int64,
            false,
        ),
        (
            "SELECT a.id, b.payload FROM wide a LEFT JOIN wide b ON a.id = b.id64_float WHERE a.id < 8",
            DataType::Int64,
            DataType::Float64,
            false,
        ),
        (
            "SELECT a.id, b.payload FROM wide a LEFT JOIN wide b ON a.id32 = b.id \
               AND CASE WHEN b.tag = 0 THEN NULL ELSE a.id + b.id END >= 0 WHERE a.id < 8",
            DataType::Int32,
            DataType::Int64,
            true,
        ),
    ] {
        let plan = query_plan(&spill, sql);
        assert!(
            matches!(plan.stages.as_slice(), [stage] if matches!(
                &stage.sink, SinkDesc::HashJoinBuild { right_keys, .. }
                    if matches!(right_keys.as_slice(), [VecExpr::Column { data_type, .. }] if *data_type == right_type)
            )),
            "{sql}"
        );
        assert!(plan.final_stage.ops.iter().any(|op| matches!(op,
            OpDesc::HashJoinProbe { kind: JoinKind::Left, left_keys, residual_on, combined_schema, .. }
                if matches!(left_keys.as_slice(), [VecExpr::Column { data_type, .. }] if *data_type == left_type)
                    && residual_on.is_some() == has_residual
                    && (!has_residual || combined_schema.field_with_name("tag").is_ok())
        )), "{sql}");
        let expected = query_rows(&mut ram, sql);
        let actual = query_rows(&mut spill, sql);
        assert_eq!(actual.len(), 8);
        assert!(actual.contains(&vec![Value::Int64(1), Value::Null]));
        if has_residual {
            assert!(actual.contains(&vec![Value::Int64(0), Value::Null]));
        }
        assert_rows_exact_unordered(&actual, &expected, sql);
        let stats = spill.last_exec_stats();
        assert!(
            stats.bytes_spilled >= build_bytes as u64,
            "{sql}: {stats:?}"
        );
        assert!(
            stats.peak_memory_bytes <= SPILL_LIMIT as u64,
            "{sql}: {stats:?}"
        );
        assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{sql}");
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
    }
}

/// 3. Extreme 100% single-key skew in Grace Hash Join: exercises non-progress detection and
///    chunked skewed build probing across `INNER`, `LEFT`, `SEMI`, `ANTI`, `MARK`, and `SINGLE`.
#[test]
fn grace_hash_join_extreme_single_key_skew_succeeds_across_join_kinds() {
    let dir_ram = TestDir::new("skew_ram");
    let dir_spill = TestDir::new("skew_spill");

    let db_ram = open_db(dir_ram.path(), RAM_LIMIT, 1);
    let db_spill = open_db(dir_spill.path(), 128 * 1024, 1);

    let cols_l = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("k", DataType::Int64, true),
        ColumnDef::new("lpad", DataType::VarChar, false),
    ];
    let cols_r = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("k", DataType::Int64, true),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    for db in [&db_ram, &db_spill] {
        db.create_table("l", cols_l.clone()).unwrap();
        db.create_table("r", cols_r.clone()).unwrap();
    }

    // Every build row has k = 42. The payload alone exceeds the 128 KiB budget.
    let mut rows_r = Vec::new();
    for i in 0..1_200i64 {
        rows_r.push(vec![
            Value::Int64(i),
            Value::Int64(42),
            Value::VarChar(format!("r{i:04}_{}", "S".repeat(1000))),
        ]);
    }
    // Give `l` 600 rows with 1 KiB payload too so even if DPccp picks `l` or `r` as build side
    // for INNER JOIN, both sides exceed the 128 KiB limit and force chunked skew probing.
    let mut rows_l = Vec::new();
    for i in 0..600i64 {
        let k = match i % 4 {
            0 => Value::Int64(42),
            1 => Value::Int64(99), // unmatched key
            2 => Value::Null,      // NULL key
            _ => Value::Int64(42),
        };
        rows_l.push(vec![
            Value::Int64(i),
            k,
            Value::VarChar(format!("l{i:04}_{}", "L".repeat(1000))),
        ]);
    }
    for db in [&db_ram, &db_spill] {
        bulk_insert(db, "l", rows_l.clone());
        bulk_insert(db, "r", rows_r.clone());
    }

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));

    let mark_exists = "SELECT l.id, EXISTS (SELECT 1 FROM r WHERE r.k = l.k \
                         AND ((r.id + l.id * 0) = 1195 OR r.pad = 'never')) FROM l";
    let plan = query_plan(&s_spill, mark_exists);
    assert!(matches!(plan.stages.as_slice(), [stage] if matches!(
        &stage.sink, SinkDesc::HashJoinBuild { right_schema, .. }
            if right_schema.field_with_name("pad").is_ok()
    )));
    assert!(plan.final_stage.ops.iter().any(|op| matches!(
        op,
        OpDesc::HashJoinProbe {
            kind: JoinKind::Mark { is_in: false },
            residual_on: Some(_),
            ..
        }
    )));

    // Pruned to one integer key, this build fits in a typed RAM table.
    let narrow_in = "SELECT l.id FROM l WHERE l.k IN (SELECT r.k FROM r WHERE r.pad > '')";
    let queries = [
        // Use cross-table residual `(r.id + l.id * 0)` and reference `r.pad` + `l.lpad` so
        // optimizer pushdown & ColId pruning keep skewed payloads in HashJoinBuildSink!
        "SELECT l.id, r.id, l.lpad, r.pad FROM l INNER JOIN r ON l.k = r.k AND ((r.id + l.id * 0) < 3 OR (r.id + l.id * 0) >= 1197)",
        "SELECT l.id, r.id, r.pad FROM l LEFT JOIN r ON l.k = r.k AND (r.id + l.id * 0) = 1195",
        "SELECT l.id FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND ((r.id + l.id * 0) = 1195 OR r.pad = 'never'))",
        "SELECT l.id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND ((r.id + l.id * 0) = 1195 OR r.pad = 'never'))",
        narrow_in,
        "SELECT l.id, (SELECT r.pad FROM r WHERE r.k = l.k AND (r.id + l.id * 0) = 1195) FROM l WHERE l.id < 60",
        mark_exists,
    ];
    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        if q != narrow_in {
            assert!(s_spill.last_exec_stats().bytes_spilled > 0, "{q}");
        }
        assert_eq!(s_ram.last_exec_stats().bytes_spilled, 0, "{q}");
        assert_clean_resources(&db_spill);
        assert_clean_resources(&db_ram);
    }

    // Single with >1 matching row across different skew chunks must still error.
    let err = s_spill
        .execute(
            "SELECT l.id, (SELECT r.pad FROM r WHERE r.k = l.k AND ((r.id + l.id * 0) = 1 OR (r.id + l.id * 0) = 1199)) FROM l",
        )
        .unwrap_err();
    assert!(matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")));
    assert_clean_resources(&db_spill);
}

/// 4. Partitioned `HashAggregate` (standard + exact `i128` `SUM` + grouped/ungrouped `DISTINCT` aggs)
///    and Z-set `DISTINCT` / `EXCEPT` under tight memory budget.
#[test]
fn partitioned_hash_aggregate_distinct_and_except_match_in_memory() {
    let dir_ram = TestDir::new("agg_ram");
    let dir_spill = TestDir::new("agg_spill");

    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);

    let cols = vec![
        ColumnDef::new("grp", DataType::VarChar, true),
        ColumnDef::new("v_i64", DataType::Int64, true),
        ColumnDef::new("v_u64", DataType::UInt64, true),
        ColumnDef::new("v_f64", DataType::Float64, true),
        ColumnDef::new("tag", DataType::Int32, true),
    ];
    let cols_sub = vec![ColumnDef::new("grp", DataType::VarChar, true)];
    for db in [&db_ram, &db_spill] {
        db.create_table("events", cols.clone()).unwrap();
        db.create_table("sub_events", cols_sub.clone()).unwrap();
    }

    // 3,000 high-cardinality wide groups (~3 MiB) with near-i64::MAX canceling sums to test
    // lossless i128 partial-aggregate serialization across spill partitions!
    let mut rows = Vec::new();
    let big = i64::MAX - 1_000;
    for g in 0..3_000i64 {
        let grp_str = format!("group_{g:05}_{}", "G".repeat(120));
        let grp = if g == 0 {
            Value::Null
        } else {
            Value::VarChar(grp_str)
        };
        for &(vi, vu, vf, tag) in &[
            (big, g as u64, 1.5, (g % 5) as i32),
            (big, 10u64, -0.5, ((g + 1) % 5) as i32),
            (-big, 5u64, 2.0, (g % 5) as i32),
            (-big + g, 0u64, 0.0, ((g + 2) % 5) as i32),
        ] {
            rows.push(vec![
                grp.clone(),
                Value::Int64(vi),
                Value::UInt64(vu),
                Value::Float64(vf),
                Value::Int32(tag),
            ]);
        }
    }
    let mut sub_rows = Vec::new();
    for g in (0..3_000i64).step_by(3) {
        let grp = if g == 0 {
            Value::Null
        } else {
            Value::VarChar(format!("group_{g:05}_{}", "G".repeat(120)))
        };
        sub_rows.push(vec![grp]);
    }
    for db in [&db_ram, &db_spill] {
        bulk_insert(db, "events", rows.clone());
        bulk_insert(db, "sub_events", sub_rows.clone());
    }

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));

    let queries = [
        // Standard algebraic aggregates + exact i128 SUM(INT64) + AVG + MIN/MAX
        "SELECT grp, COUNT(*), COUNT(v_i64), SUM(v_i64), SUM(v_u64), SUM(v_f64), AVG(v_i64), MIN(tag), MAX(tag) FROM events GROUP BY grp",
        // Grouped DISTINCT aggregates
        "SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag) FROM events GROUP BY grp",
        // Ungrouped wide and numeric DISTINCT state.
        "SELECT COUNT(DISTINCT grp) FROM events",
        "SELECT COUNT(DISTINCT v_u64), SUM(DISTINCT v_u64), AVG(DISTINCT v_u64) FROM events",
        "SELECT DISTINCT grp FROM events",
    ];
    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        let st = s_spill.last_exec_stats();
        assert!(
            st.bytes_spilled > 0 && st.spill_files_created > 0,
            "expected spill for `{q}`, got stats={st:?}"
        );
        assert_clean_resources(&db_spill);
    }

    // EXCEPT combines distinct left rows with negated distinct right rows before consolidation.
    let except = "SELECT grp FROM events EXCEPT SELECT grp FROM sub_events";
    let plan = query_plan(&s_spill, except);
    let SourceDesc::Spool { spool_id, .. } = plan.final_stage.source else {
        panic!("expected EXCEPT to read its final distinct spool");
    };
    assert!(plan.stages.iter().any(|stage| matches!(
        &stage.sink, SinkDesc::Distinct { spool_id: id, .. } if *id == spool_id
    ) && matches!(
        &stage.stage.source, SourceDesc::Concat { branches }
            if branches.iter().any(|branch| branch.ops.iter().any(|op| matches!(op, OpDesc::Negate)))
    )));
    let expected = query_rows(&mut s_ram, except);
    assert_eq!(expected.len(), 2_000);
    let mut stream = s_spill.execute_stream(except).unwrap();
    let runs = live_runs(&db_spill);
    assert_eq!(
        runs.iter().map(|run| run.row_count()).sum::<u64>(),
        2_000,
        "the final weighted DISTINCT must spill its survivors"
    );
    drop(runs);
    let mut actual = Vec::new();
    while let Some(batch) = stream.next_batch() {
        batch.unwrap().append_rows(&mut actual).unwrap();
    }
    assert_rows_exact_unordered(&actual, &expected, except);
    assert_clean_resources(&db_spill);
    assert_clean_resources(&db_ram);
}

#[test]
fn hundred_thousand_wide_groups_spill_all_aggregate_families_exactly() {
    let dir_ram = TestDir::new("wide_groups_ram");
    let dir_spill = TestDir::new("wide_groups_spill");
    // Keep the 100K-row reference in one output batch to avoid charging shared Arrow
    // allocations once per slice. The low-memory run retains its 512-row target.
    let db_ram = open_db_with_batch_size(dir_ram.path(), RAM_LIMIT, 1, 131_072);
    let db_spill = open_db(dir_spill.path(), SPILL_LIMIT, 1);
    let columns = vec![
        ColumnDef::new("grp", DataType::VarChar, false),
        ColumnDef::new("si", DataType::Int64, true),
        ColumnDef::new("ui", DataType::UInt64, true),
        ColumnDef::new("fp", DataType::Float64, true),
        ColumnDef::new("small", DataType::Int32, true),
        ColumnDef::new("single_precision", DataType::Float32, true),
        ColumnDef::new("flag", DataType::Bool, true),
        ColumnDef::new("event_time", DataType::Timestamp, true),
        ColumnDef::new("label", DataType::VarChar, true),
        ColumnDef::new("raw", DataType::VarBytes, true),
    ];
    let groups = 100_000i64;
    let padding = "G".repeat(530);
    let group_bytes = groups as usize * padding.len();
    assert!(group_bytes > 50 * MIB);
    let group_zero = Value::VarChar(format!("000000_{padding}"));
    let big = i64::MAX - 16;
    let remaining_measures = |value: i32| {
        [
            Value::Int32(value),
            Value::Float32(value as f32 / 8.0),
            Value::Bool(value % 2 != 0),
            Value::Timestamp(i64::from(value)),
            Value::VarChar(value.to_string()),
            Value::VarBytes(value.to_be_bytes().into()),
        ]
    };
    for db in [&db_ram, &db_spill] {
        let tid = db.create_table("wide_groups", columns.clone()).unwrap();
        let mut txn = db.begin_txn();
        for group in 0..groups {
            let measures = match group {
                0 => [
                    Value::Int64(big),
                    Value::UInt64(u64::MAX - 10),
                    Value::Float64(1.5),
                ],
                _ if group % 17 == 0 => [Value::Null, Value::Null, Value::Null],
                _ => [
                    Value::Int64(-group),
                    Value::UInt64(group as u64),
                    Value::Float64(group as f64 / 4.0),
                ],
            };
            let [si, ui, fp] = measures;
            let mut row = vec![Value::VarChar(format!("{group:06}_{padding}")), si, ui, fp];
            if group != 0 && group % 17 == 0 {
                row.extend([const { Value::Null }; 6]);
            } else {
                row.extend(remaining_measures(group as i32));
            }
            txn.insert(tid, row).unwrap();
        }
        // The second positive contribution crosses i64::MAX before the negatives cancel it.
        for (si, value) in [(big, 3), (-big, -2), (-big + 7, 1)] {
            let mut row = vec![
                group_zero.clone(),
                Value::Int64(si),
                Value::UInt64(1),
                Value::Float64(-0.25),
            ];
            row.extend(remaining_measures(value));
            txn.insert(tid, row).unwrap();
        }
        txn.commit().unwrap();
    }

    // Each projection retains the same wide groups while leaving room for its reference output.
    let numeric = "SELECT grp, COUNT(*), COUNT(si), SUM(si), SUM(ui), SUM(fp), \
                          AVG(si), AVG(ui), AVG(fp), MIN(si), MAX(si), MIN(ui), MAX(ui), MIN(fp), MAX(fp) \
                   FROM wide_groups GROUP BY grp";
    let remaining = "SELECT grp, AVG(small), AVG(single_precision), MIN(small), MAX(small), \
                             MIN(single_precision), MAX(single_precision), MIN(flag), MAX(flag), \
                             MIN(event_time), MAX(event_time), MIN(label), MAX(label), MIN(raw), MAX(raw) \
                      FROM wide_groups GROUP BY grp";
    let mut ram = SqlSession::new(Arc::clone(&db_ram));
    let mut spill = SqlSession::new(Arc::clone(&db_spill));
    for sql in [numeric, remaining] {
        let plan = query_plan(&spill, sql);
        assert!(
            matches!(plan.stages.as_slice(), [stage] if matches!(
                &stage.sink, SinkDesc::HashAggregate { group_types, aggs, .. }
                    if group_types == &[DataType::VarChar] && aggs.len() == 14
            )),
            "{sql}"
        );
        let mut expected = query_rows(&mut ram, sql);
        assert_eq!(expected.len(), groups as usize);
        assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{sql}");
        assert_clean_resources(&db_ram);
        let mut actual = query_rows(&mut spill, sql);
        let stats = spill.last_exec_stats();
        assert!(
            stats.bytes_spilled >= group_bytes as u64,
            "{sql}: {stats:?}"
        );
        assert!(
            stats.peak_memory_bytes <= SPILL_LIMIT as u64,
            "{sql}: {stats:?}"
        );
        for rows in [&mut actual, &mut expected] {
            rows.sort_unstable_by(|a, b| {
                let (Value::VarChar(a), Value::VarChar(b)) = (&a[0], &b[0]) else {
                    panic!("expected string group");
                };
                a.cmp(b)
            });
        }
        if sql == numeric {
            assert_eq!(
                &actual[0][..6],
                &[
                    group_zero.clone(),
                    Value::Int64(4),
                    Value::Int64(4),
                    Value::Int64(7),
                    Value::UInt64(u64::MAX - 7),
                    Value::Float64(0.75),
                ]
            );
        }
        assert_rows_exact_ordered(&actual, &expected, sql);
        assert_clean_resources(&db_spill);
    }
}

/// 5. External `Window` (multi-partition + oversized single-partition streaming/2-pass) and
///    spilled multi-consumer `WITH` CTE (`CteSpoolSink`).
#[test]
fn external_window_and_spilled_multi_consumer_cte_match_in_memory() {
    let dir_ram = TestDir::new("win_ram");
    let dir_spill = TestDir::new("win_spill");
    let dir_frames = TestDir::new("win_frames");

    let db_ram = open_db(dir_ram.path(), RAM_LIMIT, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);
    let db_frames = open_db(dir_frames.path(), SPILL_LIMIT, 2);

    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("part", DataType::Int32, false),
        ColumnDef::new("ord", DataType::Int32, false),
        ColumnDef::new("val", DataType::Int64, false),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    for db in [&db_ram, &db_spill, &db_frames] {
        db.create_table("metrics", cols.clone()).unwrap();
    }

    // A wide input across 40 partitions and ties within each ordered partition.
    let mut rows = Vec::new();
    for i in 0..4_000i64 {
        rows.push(vec![
            Value::Int64(i),
            Value::Int32((i % 40) as i32),
            Value::Int32(((i * 13) % 25) as i32),
            Value::Int64((i % 100) - 50),
            Value::VarChar(format!("m{i:04}_{}", "W".repeat(800))),
        ]);
    }
    for db in [&db_ram, &db_spill, &db_frames] {
        bulk_insert(db, "metrics", rows.clone());
    }

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));
    let mut s_frames = SqlSession::new(Arc::clone(&db_frames));

    let tight_queries = [
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY part ORDER BY ord, id), \
                RANK() OVER (PARTITION BY part ORDER BY ord), \
                DENSE_RANK() OVER (PARTITION BY part ORDER BY ord), \
                LAG(val, 2, -999) OVER (PARTITION BY part ORDER BY ord, id), \
                LEAD(val, 1, 999) OVER (PARTITION BY part ORDER BY ord, id), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM metrics",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY ord, id), \
                RANK() OVER (ORDER BY ord), \
                DENSE_RANK() OVER (ORDER BY ord), \
                LAG(val, 1, 0) OVER (ORDER BY ord, id), \
                SUM(val) OVER (ORDER BY ord, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
         FROM metrics",
    ];
    let wide_frames = "SELECT id, pad, ROW_NUMBER() OVER (PARTITION BY part ORDER BY ord, id), \
                RANK() OVER (PARTITION BY part ORDER BY ord), \
                DENSE_RANK() OVER (PARTITION BY part ORDER BY ord), \
                LAG(val, 2, -999) OVER (PARTITION BY part ORDER BY ord, id), \
                LEAD(val, 1, 999) OVER (PARTITION BY part ORDER BY ord, id), \
                FIRST_VALUE(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), \
                LAST_VALUE(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                AVG(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), \
                MIN(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), \
                MAX(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                AVG(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                MIN(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                MAX(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM metrics";
    for q in [tight_queries[0], tight_queries[1], wide_frames] {
        let session = if q == wide_frames {
            &mut s_frames
        } else {
            &mut s_spill
        };
        let plan = query_plan(session, q);
        assert!(
            plan.stages.iter().any(|stage| matches!(
                &stage.sink, SinkDesc::Window { input_schema, partition_by, .. }
                    if partition_by.len() == usize::from(q != tight_queries[1])
                        && (q != wide_frames || input_schema.field_with_name("pad").is_ok())
            )),
            "{q}"
        );
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(session, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        assert!(
            session.last_exec_stats().bytes_spilled > 0,
            "expected spill for `{q}`"
        );
        assert_eq!(s_ram.last_exec_stats().bytes_spilled, 0, "{q}");
        assert_clean_resources(session.db());
        assert_clean_resources(&db_ram);
    }

    let cte = "WITH big AS MATERIALIZED (SELECT id, part, pad FROM metrics WHERE part < 20) \
               SELECT a.id, b.match_id, a.pad FROM big a \
               LEFT JOIN (SELECT id AS match_id, part FROM big) b ON a.id = b.match_id AND a.part = b.part";
    let plan = query_plan(&s_spill, cte);
    let spool_id = plan
        .stages
        .iter()
        .find_map(|stage| match stage.sink {
            SinkDesc::CteSpool { spool_id } => Some(spool_id),
            _ => None,
        })
        .expect("a shared CTE must have its own producer");
    let reads_cte = |source: &SourceDesc| matches!(source, SourceDesc::Spool { spool_id: id, .. } if *id == spool_id);
    assert!(reads_cte(&plan.final_stage.source));
    assert!(
        plan.stages
            .iter()
            .any(|stage| reads_cte(&stage.stage.source)
                && matches!(
                    &stage.sink, SinkDesc::HashJoinBuild { right_schema, .. }
                        if right_schema.field_with_name("pad").is_err()
                ))
    );

    let expected = query_rows(&mut s_ram, cte);
    assert_eq!(expected.len(), 2_000);
    assert_eq!(s_ram.last_exec_stats().bytes_spilled, 0);
    assert_clean_resources(&db_ram);
    let mut stream = s_spill.execute_stream(cte).unwrap();
    let runs = live_runs(&db_spill);
    let cte_rows: u64 = runs
        .iter()
        .filter(|run| !run.is_sorted() && run.schema().field_with_name("pad").is_ok())
        .map(|run| run.row_count())
        .sum();
    assert_eq!(
        cte_rows, 2_000,
        "the CTE producer must spill its projected payload"
    );
    drop(runs);
    let mut actual = Vec::new();
    while let Some(batch) = stream.next_batch() {
        batch.unwrap().append_rows(&mut actual).unwrap();
    }
    assert_rows_exact_unordered(&actual, &expected, cte);
    assert_clean_resources(&db_spill);
}

#[test]
fn limited_left_subquery_drains_the_spilled_join_probe_in_push_and_pull() {
    let dir = TestDir::new("limited_spill_probe");
    let db = open_db(dir.path(), 512 * 1024, 1);
    db.create_table(
        "items",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("payload", DataType::VarChar, false),
        ],
    )
    .unwrap();
    let payload = "x".repeat(400);
    bulk_insert(
        &db,
        "items",
        (0..2_048).map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())]),
    );

    let sql = "SELECT a.id, b.payload \
               FROM (SELECT id FROM items LIMIT 12 OFFSET 4) a \
               LEFT JOIN items b ON a.id = b.id";
    let expected: Vec<_> = (4..16)
        .map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())])
        .collect();
    let mut session = SqlSession::new(Arc::clone(&db));
    let pushed = query_rows(&mut session, sql);
    assert!(session.last_exec_stats().spill_files_created > 0);
    assert_clean_resources(&db);

    let mut stream = session.execute_stream(sql).unwrap();
    let build_files = stream.stats().spill_files_created;
    assert!(build_files > 0, "expected the hash build to spill");
    let mut pulled = Vec::new();
    while let Some(batch) = stream.next_batch() {
        batch.unwrap().append_rows(&mut pulled).unwrap();
    }
    assert!(
        stream.stats().spill_files_created > build_files,
        "expected the hash probe to spill"
    );
    drop(stream);
    assert_clean_resources(&db);

    assert_rows_exact_unordered(&pushed, &expected, "pushed limited join");
    assert_rows_exact_unordered(&pulled, &expected, "pulled limited join");
}

#[test]
fn spill_query_id_is_stable_across_stream_build_and_probe() {
    let dir = TestDir::new("stream_query_id");
    let db = open_db(dir.path(), 512 * 1024, 1);
    db.create_table(
        "items",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("payload", DataType::VarChar, false),
        ],
    )
    .unwrap();
    let payload = "x".repeat(400);
    let row_count = 2_048;
    bulk_insert(
        &db,
        "items",
        (0..row_count).map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())]),
    );

    let active_runs = || -> BTreeSet<String> {
        std::fs::read_dir(db.spill_manager().dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("q_") && name.ends_with(".run"))
            .collect()
    };
    let session = SqlSession::new(Arc::clone(&db));
    let prepared = session
        .prepare("SELECT a.payload, b.payload FROM items a INNER JOIN items b ON a.id = b.id")
        .unwrap();
    let mut query_ids = BTreeSet::new();

    for _ in 0..2 {
        let mut stream = session.execute_prepared_stream(&prepared, &[]).unwrap();
        let build_runs = active_runs();
        let query_id = build_runs
            .first()
            .expect("the eager hash build must spill")
            .rsplit_once('_')
            .unwrap()
            .0;
        assert!(query_ids.insert(query_id.to_owned()), "query ID was reused");

        let mut joined_rows = 0;
        let mut saw_probe_spill = false;
        while let Some(batch) = stream.next_batch() {
            joined_rows += batch.unwrap().num_rows();
            let runs = active_runs();
            saw_probe_spill |= runs.difference(&build_runs).next().is_some();
            for name in runs {
                assert_eq!(
                    name.rsplit_once('_').unwrap().0,
                    query_id,
                    "spill file {name} has a different query ID than the build files"
                );
            }
        }
        assert!(saw_probe_spill, "the lazy hash probe must spill");
        assert_eq!(joined_rows, row_count as usize);
        assert_clean_resources(&db);
    }
}

/// Reuses one wide table for the sort, TopK, single-partition window, and join differentials.
#[test]
fn fifty_mib_dataset_under_two_mib_memory_limit_sort_window_and_join() {
    let dir_ram = TestDir::new("wide_ram");
    let dir_spill = TestDir::new("wide_spill");
    // One reference output batch avoids charging the full shared StringView
    // allocation for each output chunk. The spill run still reads in 512-row batches.
    let db_ram = open_db_with_batch_size(dir_ram.path(), RAM_LIMIT, 2, 65_536);
    let db_spill = open_db(dir_spill.path(), SPILL_LIMIT, 2);
    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("grp", DataType::Int64, false),
        ColumnDef::new("f32_key", DataType::Float32, true),
        ColumnDef::new("f64_key", DataType::Float64, true),
        ColumnDef::new("payload", DataType::VarChar, false),
    ];

    let n = 52_000i64;
    let padding = "Z".repeat(1_040);
    let payload_bytes = n as usize * padding.len();
    assert!(payload_bytes > 50 * MIB);
    for db in [&db_ram, &db_spill] {
        let tid = db.create_table("big", cols.clone()).unwrap();
        let mut txn = db.begin_txn();
        for i in 0..n {
            let id = (i * 4999) % n;
            let (f32_key, f64_key) = match id % 7 {
                0 => (Value::Null, Value::Null),
                1 => (Value::Float32(-0.0), Value::Float64(-0.0)),
                2 => (Value::Float32(0.0), Value::Float64(0.0)),
                3 | 4 => (
                    Value::Float32(f32::from_bits(0x7fc0_0000 + (id % 7) as u32)),
                    Value::Float64(f64::from_bits(0x7ff8_0000_0000_0000 + (id % 7) as u64)),
                ),
                _ => (Value::Float32(id as f32), Value::Float64(-(id as f64))),
            };
            txn.insert(
                tid,
                vec![
                    Value::Int64(id),
                    Value::Int64(id % 500),
                    f32_key,
                    f64_key,
                    Value::VarChar(format!("{id:06}_{padding}")),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    let mut ram = SqlSession::new(Arc::clone(&db_ram));
    let mut spill = SqlSession::new(Arc::clone(&db_spill));

    let sort_sql = "SELECT id, grp, f32_key, f64_key, payload FROM big \
                    ORDER BY grp DESC, f32_key ASC NULLS FIRST, f64_key DESC NULLS LAST, id";
    let topk_sql = "SELECT id, grp, f32_key, f64_key, payload FROM big \
                    ORDER BY f64_key DESC NULLS FIRST, f32_key ASC NULLS LAST, id \
                    LIMIT 50000 OFFSET 1000";
    for (sql, row_count) in [(sort_sql, n as usize), (topk_sql, 50_000)] {
        let plan = query_plan(&spill, sql);
        assert!(
            matches!(plan.stages.as_slice(), [stage] if match &stage.sink {
                SinkDesc::Sort { order_by, .. } => sql == sort_sql && order_by.len() == 4,
                SinkDesc::TopK { order_by, limit, offset: Some(offset), .. } => {
                    sql == topk_sql && order_by.len() == 3
                        && limit.to_string() == "50000" && offset.to_string() == "1000"
                }
                _ => false,
            })
        );

        let expected = query_rows(&mut ram, sql);
        assert_eq!(expected.len(), row_count, "{sql}");
        assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{sql}");
        assert_clean_resources(&db_ram);

        let mut stream = spill.execute_stream(sql).unwrap();
        let stats = stream.stats();
        assert!(
            stats.bytes_spilled >= payload_bytes as u64,
            "{sql}: {stats:?}"
        );
        assert!(
            stats.peak_memory_bytes <= SPILL_LIMIT as u64,
            "{sql}: {stats:?}"
        );
        let reduced = live_runs(&db_spill);
        assert!(!reduced.is_empty() && reduced.iter().all(|run| run.is_sorted()));
        // Any initial sorted run retired before the first pull was consumed by fan-in reduction.
        assert!(
            stats.spill_files_created > reduced.len() as u64,
            "{sql}: {stats:?}"
        );
        drop(reduced);
        let mut offset = 0;
        while let Some(batch) = stream.next_batch() {
            let mut rows = Vec::new();
            batch.unwrap().append_rows(&mut rows).unwrap();
            let end = offset + rows.len();
            assert_rows_exact_ordered(&rows, &expected[offset..end], sql);
            offset = end;
        }
        assert_eq!(offset, expected.len());
        assert_clean_resources(&db_spill);
    }

    let window_sql = "SELECT id, payload, ROW_NUMBER() OVER (ORDER BY id), \
                             LAG(grp, 2, -1) OVER (ORDER BY id), \
                             LEAD(grp, 1, -1) OVER (ORDER BY id), \
                             SUM(grp) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
                      FROM big";
    let plan = query_plan(&spill, window_sql);
    assert!(matches!(plan.stages.as_slice(), [stage] if matches!(
        &stage.sink, SinkDesc::Window { input_schema, partition_by, order_by, funcs, .. }
            if input_schema.field_with_name("payload").is_ok()
                && partition_by.is_empty() && order_by.len() == 1 && funcs.len() == 4
    )));
    let mut expected = query_rows(&mut ram, window_sql);
    assert_eq!(expected.len(), n as usize);
    assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{window_sql}");
    assert_clean_resources(&db_ram);
    let mut actual = query_rows(&mut spill, window_sql);
    let stats = spill.last_exec_stats();
    assert!(
        stats.bytes_spilled >= payload_bytes as u64,
        "{window_sql}: {stats:?}"
    );
    assert!(
        stats.peak_memory_bytes <= SPILL_LIMIT as u64,
        "{window_sql}: {stats:?}"
    );
    for rows in [&mut actual, &mut expected] {
        rows.sort_unstable_by_key(|row| match row[0] {
            Value::Int64(id) => id,
            ref value => panic!("expected numeric id, got {value:?}"),
        });
    }
    assert_rows_exact_ordered(&actual, &expected, window_sql);
    drop((actual, expected));
    assert_clean_resources(&db_spill);

    let join_sql = "SELECT a.id, b.id, a.payload = b.payload \
                    FROM big a LEFT JOIN big b ON a.id = b.id";
    let plan = query_plan(&spill, join_sql);
    assert!(matches!(plan.stages.as_slice(), [stage] if matches!(
        &stage.sink, SinkDesc::HashJoinBuild { right_schema, .. }
            if right_schema.field_with_name("payload").is_ok()
    )));
    let expected = query_rows(&mut ram, join_sql);
    assert_eq!(expected.len(), n as usize);
    assert_eq!(ram.last_exec_stats().bytes_spilled, 0, "{join_sql}");
    assert_clean_resources(&db_ram);
    let actual = query_rows(&mut spill, join_sql);
    assert_rows_exact_unordered(&actual, &expected, join_sql);
    let stats = spill.last_exec_stats();
    assert!(
        stats.bytes_spilled >= payload_bytes as u64,
        "{join_sql}: {stats:?}"
    );
    assert!(
        stats.peak_memory_bytes <= SPILL_LIMIT as u64,
        "{join_sql}: {stats:?}"
    );
    assert_clean_resources(&db_spill);
}

/// 7. Resource hygiene: early drop of `SqlBatchStream`, cancellation mid-spill, crash-orphan
///    sweep on `Database::open()`, and `Error::MemoryLimitExceeded` on tiny indivisible budget.
#[test]
fn spill_hygiene_early_drop_cancellation_orphan_sweep_and_memory_limit_error() {
    let dir = TestDir::new("hygiene");
    let db = open_db(dir.path(), 256 * 1024, 1);

    db.create_table(
        "t",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("pad", DataType::VarChar, false),
        ],
    )
    .unwrap();
    let rows: Vec<Vec<Value>> = (0..1_200i64)
        .map(|i| vec![Value::Int64(1_200 - i), Value::VarChar("X".repeat(800))])
        .collect();
    bulk_insert(&db, "t", rows);

    let mut session = SqlSession::new(Arc::clone(&db));
    let sql = "SELECT id, pad FROM t ORDER BY id ASC";

    // A. Open spilled sort stream, pull 1 batch, drop early -> zero leaked files or bytes!
    {
        let mut stream = session.execute_stream(sql).unwrap();
        let first = stream.next_batch().unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert!(stream.stats().spill_files_created > 0);
        // Drop `stream` mid-flight.
    }
    assert_clean_resources(&db);

    let cancel = CancelToken::new();
    cancel.cancel();
    let err = session
        .execute_stream_params_with_token(sql, &[], cancel)
        .err()
        .expect("expected pre-cancelled query to return an error");
    assert!(matches!(err, Error::Cancelled));
    assert_clean_resources(&db);

    // Cancel with an active spill reader and more results to pull.
    let mut stream = session.execute_stream(sql).unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    assert!((1..1_200).contains(&first.num_rows()));
    assert!(stream.stats().bytes_spilled > 0);
    assert!(db.spill_manager().active_file_count() > 0);
    drop(first);
    stream.cancel_token().cancel();
    assert!(stream.next_batch().is_none());
    assert_clean_resources(&db);
    drop(stream);

    let early_limit = "SELECT a.id, b.pad FROM t a LEFT JOIN t b ON a.id = b.id LIMIT 10";
    let rows = query_rows(&mut session, early_limit);
    assert_eq!(rows.len(), 10);
    assert!(session.last_exec_stats().bytes_spilled > 0);
    assert_clean_resources(&db);

    let mut stream = session.execute_stream(early_limit).unwrap();
    assert!(stream.stats().bytes_spilled > 0);
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch() {
        batch.unwrap().append_rows(&mut rows).unwrap();
    }
    assert_eq!(rows.len(), 10);
    assert_clean_resources(&db);
    drop(stream);

    let runtime_error = "SELECT b.pad, 1 / (a.id - b.id) FROM t a LEFT JOIN t b ON a.id = b.id";
    let files_before = db.spill_manager().total_files_created();
    let err = session.execute(runtime_error).unwrap_err();
    assert!(matches!(err, Error::SqlExec(ref msg) if msg.contains("division by zero")));
    assert!(db.spill_manager().total_files_created() > files_before);
    assert_clean_resources(&db);

    let mut stream = session.execute_stream(runtime_error).unwrap();
    assert!(stream.stats().bytes_spilled > 0);
    let err = stream.next_batch().unwrap().unwrap_err();
    assert!(matches!(err, Error::SqlExec(ref msg) if msg.contains("division by zero")));
    assert!(stream.next_batch().is_none());
    assert_clean_resources(&db);
    drop(stream);

    // Plant an orphaned run next to an unrelated file before reopening the database.
    let spill_dir = db.spill_manager().dir().to_path_buf();
    std::fs::create_dir_all(&spill_dir).unwrap();
    let orphan = spill_dir.join("q_999_0.run");
    let keep = spill_dir.join("keep.txt");
    std::fs::write(&orphan, b"crash leftover").unwrap();
    std::fs::write(&keep, b"do not touch").unwrap();
    drop(session);
    drop(db);

    let reopened = open_db(dir.path(), 256 * 1024, 1);
    assert!(
        !orphan.exists(),
        "orphan q_*.run should be swept on Database::open"
    );
    assert!(
        keep.exists(),
        "unrelated file must not be touched by orphan sweep"
    );
    assert_clean_resources(&reopened);

    drop(reopened);
    let tiny = open_db(dir.path(), 64, 1);
    let mut session = SqlSession::new(Arc::clone(&tiny));
    let err = session.execute(sql).unwrap_err();
    assert!(
        matches!(err, Error::MemoryLimitExceeded { limit: 64, .. }),
        "{err:?}"
    );
    assert_clean_resources(&tiny);
}

#[test]
fn configured_spill_namespaces_isolate_live_files_and_sweep_on_reopen() {
    let dir = TestDir::new("shared_spill_root");
    std::fs::create_dir(dir.path()).unwrap();
    let spill_root = dir.path().canonicalize().unwrap().join("spill-root");
    let first_db_dir = dir.path().join("first");
    let config = DbConfig {
        exec: ExecutionConfig {
            spill_dir: Some(spill_root.clone()),
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    let first = Database::open(&first_db_dir, config.clone()).unwrap();
    let first_manager = Arc::clone(first.spill_manager());
    let first_namespace = first_manager.dir().to_path_buf();
    assert_eq!(first_namespace.parent(), Some(spill_root.as_path()));
    assert!(!spill_root.exists());

    let stats = AtomicExecutionStats::default();
    let (first_run, file) = first_manager
        .create_spill_file(first_manager.alloc_query_id(), &stats)
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        assert_eq!(
            std::fs::metadata(&first_namespace)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    drop(file);
    let first_run_path = first_run.path().to_path_buf();
    let root_file = spill_root.join("q_999_0.run");
    std::fs::write(&root_file, b"legacy flat root file").unwrap();

    let second = Database::open(dir.path().join("second"), config.clone()).unwrap();
    let second_manager = second.spill_manager();
    assert_ne!(second_manager.dir(), first_namespace.as_path());
    assert!(!second_manager.dir().exists());
    let (second_run, file) = second_manager
        .create_spill_file(second_manager.alloc_query_id(), &stats)
        .unwrap();
    drop(file);
    assert_eq!(first_run.path().file_name(), second_run.path().file_name());
    assert!(first_run_path.is_file());
    assert!(second_run.path().is_file());
    assert!(root_file.is_file());

    let orphan = first_namespace.join("q_999_0.run");
    std::fs::write(&orphan, b"crash leftover").unwrap();
    drop(first);
    drop(first_run);
    assert!(!first_run_path.exists());
    assert!(matches!(
        Database::open(&first_db_dir, config.clone()),
        Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock
    ));

    let (held_run, file) = first_manager
        .create_spill_file(first_manager.alloc_query_id(), &stats)
        .unwrap();
    drop(file);
    let held_run_path = held_run.path().to_path_buf();
    drop(first_manager);
    assert!(matches!(
        fdb::exec::spill::sweep_orphan_spill_files(&first_namespace),
        Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock
    ));
    assert!(matches!(
        Database::open(&first_db_dir, config.clone()),
        Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock
    ));
    assert!(held_run_path.is_file());
    assert!(orphan.is_file());
    drop(held_run);
    assert!(!held_run_path.exists());

    #[cfg(unix)]
    let config = {
        let link = dir.path().join("spill-root-link");
        std::os::unix::fs::symlink(&spill_root, &link).unwrap();
        let mut config = config;
        config.exec.spill_dir = Some(link);
        config
    };
    let reopened = Database::open(&first_db_dir, config).unwrap();
    assert_eq!(reopened.spill_manager().dir(), first_namespace.as_path());
    assert!(!orphan.exists());
    assert!(second_run.path().is_file());
    assert!(root_file.is_file());
}

#[cfg(unix)]
#[test]
fn default_spill_namespace_restricts_legacy_permissions_and_preserves_unrelated_entries() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TestDir::new("legacy_spill_namespace");
    let namespace = dir.path().join("tmp_spill");
    std::fs::create_dir_all(&namespace).unwrap();
    std::fs::set_permissions(&namespace, std::fs::Permissions::from_mode(0o755)).unwrap();
    let orphan = namespace.join("q_3_9.run");
    let unrelated_file = namespace.join("q_notes.run");
    let unrelated_dir = namespace.join("q_3_10.run");
    std::fs::write(&orphan, b"old spill").unwrap();
    std::fs::write(&unrelated_file, b"notes").unwrap();
    std::fs::create_dir(&unrelated_dir).unwrap();

    let db = Database::open(dir.path(), DbConfig::default()).unwrap();
    assert_eq!(db.spill_manager().dir(), namespace.canonicalize().unwrap());
    assert_eq!(
        std::fs::metadata(&namespace).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert!(!orphan.exists());
    assert_eq!(std::fs::read(unrelated_file).unwrap(), b"notes");
    assert!(unrelated_dir.is_dir());
}

/// Probe 4(a): 4,096 rows of 16 KiB strings (64 MiB logical) run through a PAX scan, hash join,
/// hash aggregate and window under a 2 MiB cap and match a 256 MiB reference exactly, with every
/// reservation and spill file released after each query.
#[test]
fn sixteen_kib_rows_under_two_mib_cap_match_reference_across_operators() {
    let dir_ref = TestDir::new("wide16k_ref");
    let dir_cap = TestDir::new("wide16k_cap");
    let db_ref = open_db(dir_ref.path(), 256 * MIB, 2);
    let db_cap = open_db(dir_cap.path(), SPILL_LIMIT, 2);
    let n = 4_096i64;
    let pad = "W".repeat(16 * 1024 - 8);
    for db in [&db_ref, &db_cap] {
        SqlSession::new(Arc::clone(db))
            .execute("CREATE TABLE wide (id BIGINT, grp BIGINT, payload VARCHAR)")
            .unwrap();
        bulk_insert(
            db,
            "wide",
            (0..n).map(|i| {
                vec![
                    Value::Int64(i),
                    Value::Int64(i % 64),
                    Value::VarChar(format!("{i:07}_{pad}")),
                ]
            }),
        );
    }
    let mut r = SqlSession::new(Arc::clone(&db_ref));
    let mut c = SqlSession::new(Arc::clone(&db_cap));
    let queries = [
        ("scan", "SELECT id, grp, payload FROM wide WHERE id % 3 = 0"),
        (
            "hash_join",
            "SELECT a.id, b.id, b.payload FROM wide a JOIN wide b ON a.id = b.id + 1",
        ),
        (
            "hash_agg",
            "SELECT grp, COUNT(*), MAX(payload), MIN(payload) FROM wide GROUP BY grp",
        ),
        (
            "window",
            "SELECT id, payload, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id DESC) FROM wide",
        ),
    ];
    for (label, sql) in queries {
        let expected = query_rows(&mut r, sql);
        let actual = query_rows(&mut c, sql);
        assert!(!expected.is_empty(), "{label}: empty reference");
        assert_rows_exact_unordered(&actual, &expected, label);
        assert_clean_resources(&db_cap);
    }
    assert!(db_cap.memory_manager().peak_bytes() <= SPILL_LIMIT);
}

/// Probe 4(a), DBSP leg (A1.2 wide-row gate): 64 commits of 64 rows maintain a filtered
/// materialized view under a 2 MiB cap with the default spine budget, then a round of updates and
/// retractions follows. Every commit's view contents match a 256 MiB reference exactly, the
/// capped database spills and compacts its spine, and peak tracked memory stays under the cap.
fn materialized_view_wide_rows_match_reference(width: usize) {
    let dir_ref = TestDir::new("mv_cap_ref");
    let dir_cap = TestDir::new("mv_cap_cap");
    let db_ref = open_db(dir_ref.path(), 256 * MIB, 2);
    let db_cap = open_db(dir_cap.path(), SPILL_LIMIT, 2);
    let pad = "M".repeat(width - 8);
    let spilled_before = db_cap.spill_manager().total_bytes_spilled();
    for db in [&db_ref, &db_cap] {
        SqlSession::new(Arc::clone(db))
            .execute_batch(
                "CREATE TABLE src (id BIGINT, grp BIGINT, payload VARCHAR);
                 CREATE MATERIALIZED VIEW mv_src AS
                     SELECT id, grp, payload FROM src WHERE grp < 32;",
            )
            .unwrap();
        for commit in 0..64i64 {
            bulk_insert(
                db,
                "src",
                (commit * 64..commit * 64 + 64).map(|i| {
                    vec![
                        Value::Int64(i),
                        Value::Int64(i % 64),
                        Value::VarChar(format!("{i:07}_{pad}")),
                    ]
                }),
            );
        }
    }
    let sql = "SELECT id, grp, payload FROM mv_src";
    let expected = query_rows(&mut SqlSession::new(Arc::clone(&db_ref)), sql);
    let actual = query_rows(&mut SqlSession::new(Arc::clone(&db_cap)), sql);
    assert_eq!(expected.len(), 2_048);
    assert_rows_exact_unordered(&actual, &expected, "mv_src inserts");
    // Updates move rows out of and into the filter, and deletes retract wide rows.
    for stmt in [
        "UPDATE src SET grp = grp + 32 WHERE id % 8 = 0",
        "UPDATE src SET grp = grp - 32 WHERE id % 64 >= 32 AND id % 5 = 0",
        "DELETE FROM src WHERE id % 7 = 3",
    ] {
        for db in [&db_ref, &db_cap] {
            if let Err(error) = SqlSession::new(Arc::clone(db)).execute(stmt) {
                panic!("{stmt} failed: {error}\n{}", admission_trace_tail(db));
            }
        }
        let expected = query_rows(&mut SqlSession::new(Arc::clone(&db_ref)), sql);
        let actual = query_rows(&mut SqlSession::new(Arc::clone(&db_cap)), sql);
        assert_rows_exact_unordered(&actual, &expected, stmt);
    }
    let view = db_cap.get_view("mv_src").unwrap();
    let watermark = view.applied_commit_ts();
    let commit_ts = db_cap.latest_commit_ts();
    let before = query_rows(&mut SqlSession::new(Arc::clone(&db_cap)), sql);
    let insert = vec![
        Value::Int64(50_000),
        Value::Int64(1),
        Value::VarChar(pad.clone()),
    ];
    let mut competitor = db_cap
        .memory_manager()
        .reserve("wide_view_competitor", None);
    competitor
        .try_grow(db_cap.memory_manager().available_bytes())
        .unwrap();
    assert!(competitor.try_grow(1).is_err());
    let mut rejected = db_cap.begin_txn();
    rejected
        .insert(db_cap.table_id("src").unwrap(), insert.clone())
        .unwrap();
    assert!(matches!(
        rejected.commit(),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(db_cap.latest_commit_ts(), commit_ts);
    assert_eq!(view.applied_commit_ts(), watermark);
    drop(competitor);
    let after = query_rows(&mut SqlSession::new(Arc::clone(&db_cap)), sql);
    assert_rows_exact_unordered(&after, &before, "refused wide view commit");
    for db in [&db_ref, &db_cap] {
        bulk_insert(db, "src", [insert.clone()]);
    }
    assert!(view.applied_commit_ts() > watermark);
    let expected = query_rows(&mut SqlSession::new(Arc::clone(&db_ref)), sql);
    let actual = query_rows(&mut SqlSession::new(Arc::clone(&db_cap)), sql);
    assert_rows_exact_unordered(&actual, &expected, "wide view retry");
    assert!(
        db_cap.spill_manager().total_bytes_spilled() > spilled_before,
        "{width}-byte rows never spilled under the 2 MiB cap"
    );
    assert!(
        db_cap.stats().spine_compactions > 0,
        "{width}-byte rows never compacted a spine under the 2 MiB cap"
    );
    assert!(db_cap.memory_manager().peak_bytes() <= SPILL_LIMIT);
}

#[test]
fn materialized_view_under_two_mib_cap_with_default_spine_budget_matches_reference() {
    materialized_view_wide_rows_match_reference(1024);
}

#[test]
fn materialized_view_four_kib_rows_under_two_mib_cap_match_reference() {
    materialized_view_wide_rows_match_reference(4 * 1024);
}

#[test]
fn materialized_view_sixteen_kib_rows_under_two_mib_cap_match_reference() {
    materialized_view_wide_rows_match_reference(16 * 1024);
}

/// Small deterministic generator for recorded stress seeds.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// A1.2.4: seeded stress for the reported aggregate DISTINCT failure (A1.1: 90 bytes over a
/// 256 KiB cap, two workers). Each seed varies the group count, a hot group's share, tag
/// cardinality, group-key width and insertion order, and runs the reported query plus a mixed
/// ordinary/DISTINCT variant against a 512 MiB reference. A failure prints the seed and the
/// admission trace. `FDB_DISTINCT_SEEDS` (default 24) and `FDB_DISTINCT_SEED0` (default
/// 0xA1_2D15) select the seeds.
#[test]
#[ignore = "seeded DISTINCT and EXCEPT stress; run explicitly"]
fn distinct_and_except_seeded_stress_under_256_kib_with_two_workers() {
    let seeds: u64 = std::env::var("FDB_DISTINCT_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(24);
    let seed0: u64 = std::env::var("FDB_DISTINCT_SEED0")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0xA1_2D15);
    let dir_ram = TestDir::new("distinct_stress_ram");
    let dir_spill = TestDir::new("distinct_stress_spill");
    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);
    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));
    for n in 0..seeds {
        let seed = seed0.wrapping_add(n.wrapping_mul(0x9E37_79B9));
        let mut rng = XorShift(seed | 1);
        let groups = 200 + rng.below(3_000) as i64;
        let hot_share = rng.below(60); // percent of rows in group 1
        let tags = 2 + rng.below(40) as i32;
        let width = 8 + rng.below(160) as usize;
        let rows_n = 4_000 + rng.below(12_000) as usize;
        let table = format!("events_{n}");
        let cols = vec![
            ColumnDef::new("grp", DataType::VarChar, true),
            ColumnDef::new("tag", DataType::Int32, true),
            ColumnDef::new("v", DataType::Int64, true),
        ];
        let mut rows = Vec::with_capacity(rows_n);
        for i in 0..rows_n {
            let g = if rng.below(100) < hot_share {
                1
            } else {
                rng.below(groups as u64) as i64
            };
            let grp = if g == 0 {
                Value::Null
            } else {
                Value::VarChar(format!("g{g:05}_{}", "k".repeat(width)))
            };
            let tag = if rng.below(50) == 0 {
                Value::Null
            } else {
                Value::Int32(rng.below(tags as u64) as i32 - tags / 3)
            };
            rows.push(vec![grp, tag, Value::Int64(i as i64 - 7)]);
        }
        for db in [&db_ram, &db_spill] {
            db.create_table(&table, cols.clone()).unwrap();
            bulk_insert(db, &table, rows.clone());
        }
        let queries = [
            format!(
                "SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag) FROM {table} GROUP BY grp"
            ),
            format!(
                "SELECT grp, COUNT(*), SUM(v), COUNT(DISTINCT tag), MAX(tag) FROM {table} GROUP BY grp"
            ),
            format!("SELECT DISTINCT grp, tag FROM {table}"),
            format!(
                "SELECT grp, tag FROM {table} WHERE v % 2 = 0 EXCEPT SELECT grp, tag FROM {table} WHERE v % 3 = 0"
            ),
        ];
        for q in &queries {
            let expected = query_rows(&mut s_ram, q);
            db_spill.memory_manager().clear_admission_trace();
            let actual = match s_spill.execute(q) {
                Ok(SqlResult::Query { rows, .. }) => rows,
                Ok(other) => panic!("seed {seed:#x}: unexpected result {other:?}"),
                Err(error) => panic!(
                    "seed {seed:#x} (groups={groups} hot={hot_share}% tags={tags} width={width} rows={rows_n}) `{q}` failed: {error}\n{}",
                    admission_trace_tail(&db_spill)
                ),
            };
            assert_rows_exact_unordered(&actual, &expected, &format!("seed {seed:#x}: {q}"));
            assert_clean_resources(&db_spill);
        }
    }
}

#[test]
fn live_spill_limit_admits_run_bytes_and_temp_pages_before_writing() {
    use fdb::exec::spill::{RunFileWriter, RunWriteOptions};
    let dir = TestDir::new("live_limit");
    let limit = 8192;
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                page_size: 8192,
                exec: ExecutionConfig {
                    max_spill_bytes: Some(limit),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mgr = db.spill_manager();
    let mut s = SqlSession::new(db.clone());
    let stats = AtomicExecutionStats::default();
    let batch = arrow_array::RecordBatch::try_from_iter([(
        "v",
        Arc::new(arrow_array::Int64Array::from_iter_values(0..2000)) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let run = || {
        RunFileWriter::create_spill(
            mgr,
            mgr.alloc_query_id(),
            batch.schema(),
            RunWriteOptions::unsorted(false),
            &stats,
        )
    };
    {
        let mut writer = run().unwrap();
        let header = mgr.active_spill_bytes();
        assert!(header > 0);
        assert!(
            matches!(writer.append_block(&fdb::ExecBatch::new(batch.clone()),None,Some(&stats)),Err(Error::SpillLimitExceeded{active,..}) if active==header)
        );
        assert_eq!(mgr.active_spill_bytes(), header);
        assert!(
            matches!(s.execute("CREATE TEMP TABLE blocked (v BIGINT)"),Err(Error::SpillLimitExceeded{active,requested:8192,..}) if active==header)
        );
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
    assert_eq!(mgr.active_spill_bytes(), 0);
    let mut writer = run().unwrap();
    writer
        .append_block(&fdb::ExecBatch::new(batch.slice(0, 20)), None, Some(&stats))
        .unwrap();
    let reader = writer.finish(Some(&stats)).unwrap();
    let bytes = std::fs::read_dir(mgr.dir())
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum::<u64>();
    assert_eq!(mgr.active_spill_bytes(), bytes);
    drop(reader);
    s.execute("CREATE TEMP TABLE fits (v BIGINT)").unwrap();
    assert_eq!(mgr.active_spill_bytes(), limit);
    assert!(matches!(
        run(),
        Err(Error::SpillLimitExceeded {
            active: 8192,
            limit: 8192,
            ..
        })
    ));
    assert!(matches!(
        s.execute("CREATE TEMP TABLE too_many (v BIGINT)"),
        Err(Error::SpillLimitExceeded {
            active: 8192,
            limit: 8192,
            ..
        })
    ));
    s.execute("INSERT INTO fits VALUES (1)").unwrap();
    drop(s);
    assert_eq!(mgr.active_spill_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn temporary_ctas_reads_back_evicted_pages_and_releases_the_pool() {
    let dir = TestDir::new("temporary_ctas");
    let db = open_db(dir.path(), 1024 * 1024, 2);
    let mut session = SqlSession::new(db.clone());
    session.execute("CREATE TEMP TABLE copies AS SELECT g, ARRAY[g, g+1] AS pair FROM generate_series(1,5000) AS g").unwrap();
    assert!(db.spill_manager().active_spill_bytes() > db.memory_manager().used_bytes() as u64);
    assert_eq!(
        query_rows(&mut session, "SELECT count(*), max(pair[2]) FROM copies"),
        vec![vec![Value::Int64(5000), Value::Int64(5001)]]
    );
    session.execute("DROP TABLE copies").unwrap();
    assert_clean_resources(&db);
}

#[test]
fn parallel_scans_of_a_temp_table_larger_than_its_pool_do_not_run_out_of_frames() {
    let dir = TestDir::new("temporary_parallel_scan");
    // A 1 MiB limit gives the session pool its minimum of 4 frames, far fewer than the
    // frames 32 workers would pin at once.
    let db = open_db(dir.path(), 1024 * 1024, 32);
    let mut s = SqlSession::new(db.clone());
    s.execute(&format!(
        "CREATE TEMP TABLE big AS SELECT g, '{}' AS pad FROM generate_series(1, 20000) AS g",
        "p".repeat(100)
    ))
    .unwrap();
    for _ in 0..10 {
        assert_eq!(
            query_rows(&mut s, "SELECT count(*), sum(g) FROM big WHERE pad <> ''"),
            vec![vec![Value::Int64(20000), Value::Int64(200_010_000)]]
        );
        s.execute("UPDATE big SET g = g WHERE g % 1000 = 0")
            .unwrap();
    }
    s.execute("DROP TABLE big").unwrap();
    assert_clean_resources(&db);
}

#[test]
fn refused_temp_growth_reuses_unpublished_split_and_overflow_pages() {
    let dir = TestDir::new("temporary_partial_alloc");
    let db = Arc::new(
        Database::open(
            dir.path(),
            DbConfig {
                page_size: 8192,
                exec: ExecutionConfig {
                    max_spill_bytes: Some(2 * 8192),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TEMP TABLE t (a TEXT, b TEXT)").unwrap();
    // Only one page remains. A split needs both a sibling and a new root.
    assert!(matches!(
        s.execute("INSERT INTO t SELECT 'x','y' FROM generate_series(1,500) AS g"),
        Err(Error::SpillLimitExceeded { .. })
    ));
    assert!(query_rows(&mut s, "SELECT a FROM t").is_empty());
    let payload = Value::VarChar("a".repeat(2000));
    // Exercise both a partial chain and failure after a complete first chain.
    for value in [Value::VarChar("z".repeat(12000)), payload.clone()] {
        assert!(matches!(
            s.execute_params("INSERT INTO t VALUES ($1,$2)", &[value, payload.clone()]),
            Err(Error::SpillLimitExceeded { .. })
        ));
    }
    s.execute_params(
        "INSERT INTO t VALUES ($1,NULL)",
        std::slice::from_ref(&payload),
    )
    .unwrap();
    assert_eq!(query_rows(&mut s, "SELECT a FROM t"), vec![vec![payload]]);
    drop(s);
    assert_eq!(db.spill_manager().active_spill_bytes(), 0);
    assert_clean_resources(&db);
}
