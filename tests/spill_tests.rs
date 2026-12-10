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

use fdb::{
    AtomicExecutionStats, CancelToken, ColumnDef, DataType, Database, DbConfig, Error,
    ExecutionConfig, SqlResult, SqlSession, Value,
};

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
    let cfg = DbConfig {
        sync_on_commit: false,
        exec: ExecutionConfig {
            memory_limit_bytes,
            spill_trigger_ratio: 0.75,
            worker_threads,
            target_batch_size: 512,
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    Arc::new(Database::open(dir, cfg).unwrap())
}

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

fn query_rows(session: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
    match session
        .execute(sql)
        .unwrap_or_else(|error| panic!("query `{sql}` failed: {error}"))
    {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected Query result for `{sql}`, got {other:?}"),
    }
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
    assert_eq!(
        query_rows_exact_bits(actual),
        query_rows_exact_bits(expected),
        "ordered row mismatch for {label}"
    );
}

fn assert_rows_exact_unordered(actual: &[Vec<Value>], expected: &[Vec<Value>], label: &str) {
    let mut a = query_rows_exact_bits(actual);
    let mut e = query_rows_exact_bits(expected);
    a.sort();
    e.sort();
    assert_eq!(a, e, "unordered row mismatch for {label}");
}

fn bulk_insert(db: &Database, table_name: &str, rows: Vec<Vec<Value>>) {
    let mut txn = db.begin_txn();
    let tid = db.table_id(table_name).unwrap();
    for row in rows {
        txn.insert(tid, row).unwrap();
    }
    txn.commit().unwrap();
}

/// 1. External Merge Sort & Large TopK fallback: 512 KiB limit vs 512 MiB RAM on wide payloads
///    including `-0.0`, `+0.0`, `NaN`, NULLs, `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`.
#[test]
fn external_sort_and_large_topk_match_in_memory_byte_for_byte() {
    let dir_ram = TestDir::new("sort_ram");
    let dir_spill = TestDir::new("sort_spill");

    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);

    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("grp", DataType::Int32, true),
        ColumnDef::new("score", DataType::Float64, true),
        ColumnDef::new("payload", DataType::VarChar, true),
    ];
    db_ram.create_table("items", cols.clone()).unwrap();
    db_spill.create_table("items", cols).unwrap();

    // ~6 MiB of rows (>10x the 512 KiB budget -> forces multi-run external sort + multi-pass merge).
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
    let dir_ram = TestDir::new("join_ram");
    let dir_spill = TestDir::new("join_spill");

    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 2);
    let db_spill = open_db(dir_spill.path(), 128 * 1024, 2);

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

    let queries = [
        // INNER + cross-table residual so build side is never pruned before HashJoinBuildSink
        "SELECT a.id, b.id, b.tag, b.pad FROM a INNER JOIN b ON a.k = b.k AND b.tag < 3 AND (a.id + b.id) >= 0",
        // LEFT + NULL keys + empty build partitions
        "SELECT a.id, b.id, b.pad FROM a LEFT JOIN b ON a.k = b.k AND b.tag <= 3 AND (a.id + b.id) >= 0",
        // SEMI (EXISTS) with cross-table residual touching `b.pad`
        "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.tag <= 3 AND (a.id + b.id) >= 0 AND b.pad > '')",
        // ANTI (NOT EXISTS) with cross-table residual touching `b.pad`
        "SELECT a.id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.tag <= 3 AND (a.id + b.id) >= 0 AND b.pad > '')",
        // MARK (IN) keeping full build side via cross-table predicate
        "SELECT a.id FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.tag <= 3 AND b.pad > '')",
        // SINGLE (scalar subquery against unique `c`)
        "SELECT a.id, (SELECT c.label FROM c WHERE c.k = a.k) AS lbl FROM a WHERE a.id < 400",
        // Chained 3-way spilled join: (a JOIN b) JOIN c
        "SELECT a.id, b.id, c.k, b.pad, c.label FROM a INNER JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k WHERE b.tag <= 3",
        // Spilled non-equi NestedLoopJoin (LEFT JOIN keeps ~800 KiB `c` on the right build side)
        "SELECT a.id, c.k, c.label FROM a LEFT JOIN c ON a.k > c.k AND a.k < c.k + 2 WHERE a.id < 80",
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

    // Verify lazy `execute_stream` over a chained 3-way spilled Grace Hash Join.
    let chained_sql = "SELECT a.id, b.id, c.k, b.pad, c.label FROM a INNER JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k WHERE b.tag <= 3";
    let expected_stream = query_rows(&mut s_ram, chained_sql);
    let mut stream = s_spill.execute_stream(chained_sql).unwrap();
    let mut streamed_rows = Vec::new();
    while let Some(res) = stream.next_batch() {
        let eb = res.unwrap();
        eb.append_rows(&mut streamed_rows).unwrap();
    }
    assert!(stream.stats().bytes_spilled > 0);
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

/// 3. Extreme 100% single-key skew in Grace Hash Join: exercises non-progress detection and
///    chunked skewed build probing across `INNER`, `LEFT`, `SEMI`, `ANTI`, `MARK`, and `SINGLE`.
#[test]
fn grace_hash_join_extreme_single_key_skew_succeeds_across_join_kinds() {
    let dir_ram = TestDir::new("skew_ram");
    let dir_spill = TestDir::new("skew_spill");

    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 1);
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

    // 100% of build rows have k = 42, totaling ~1.4 MiB (> 5x the 256 KiB limit!).
    let mut rows_r = Vec::new();
    for i in 0..1_200i64 {
        rows_r.push(vec![
            Value::Int64(i),
            Value::Int64(42),
            Value::VarChar(format!("r{i:04}_{}", "S".repeat(1000))),
        ]);
    }
    // Give `l` 600 rows with 1 KiB payload too so even if DPccp picks `l` or `r` as build side
    // for INNER JOIN, both sides exceed the 256 KiB limit and force chunked skew probing!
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

    let queries = [
        // Use cross-table residual `(r.id + l.id * 0)` and reference `r.pad` + `l.lpad` so
        // optimizer pushdown & ColId pruning keep skewed payloads in HashJoinBuildSink!
        "SELECT l.id, r.id, l.lpad, r.pad FROM l INNER JOIN r ON l.k = r.k AND ((r.id + l.id * 0) < 3 OR (r.id + l.id * 0) >= 1197)",
        "SELECT l.id, r.id, r.pad FROM l LEFT JOIN r ON l.k = r.k AND (r.id + l.id * 0) = 1195",
        "SELECT l.id FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND ((r.id + l.id * 0) = 1195 OR r.pad = 'never'))",
        "SELECT l.id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND ((r.id + l.id * 0) = 1195 OR r.pad = 'never'))",
        "SELECT l.id FROM l WHERE l.k IN (SELECT r.k FROM r WHERE r.pad > '')",
        "SELECT l.id, (SELECT r.pad FROM r WHERE r.k = l.k AND (r.id + l.id * 0) = 1195) FROM l WHERE l.id < 60",
    ];
    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        assert!(s_spill.last_exec_stats().bytes_spilled > 0);
        assert_clean_resources(&db_spill);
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
        // Ungrouped COUNT(DISTINCT grp) spilling single huge HashSet
        "SELECT COUNT(DISTINCT grp) FROM events",
        // SELECT DISTINCT
        "SELECT DISTINCT grp FROM events",
        // Z-set EXCEPT (with weights +1 and -1 cancelling across radix partitions)
        "SELECT grp FROM events EXCEPT SELECT grp FROM sub_events",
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
}

/// 5. External `Window` (multi-partition + oversized single-partition streaming/2-pass) and
///    spilled multi-consumer `WITH` CTE (`CteSpoolSink`).
#[test]
fn external_window_and_spilled_multi_consumer_cte_match_in_memory() {
    let dir_ram = TestDir::new("win_ram");
    let dir_spill = TestDir::new("win_spill");

    let db_ram = open_db(dir_ram.path(), 512 * 1024 * 1024, 2);
    let db_spill = open_db(dir_spill.path(), 256 * 1024, 2);

    let cols = vec![
        ColumnDef::new("id", DataType::Int64, false),
        ColumnDef::new("part", DataType::Int32, false),
        ColumnDef::new("ord", DataType::Int32, false),
        ColumnDef::new("val", DataType::Int64, false),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    for db in [&db_ram, &db_spill] {
        db.create_table("metrics", cols.clone()).unwrap();
    }

    // ~3.5 MiB of rows across 40 partitions (and 1 giant unpartitioned window exceeding 512 KiB!).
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
    for db in [&db_ram, &db_spill] {
        bulk_insert(db, "metrics", rows.clone());
    }

    let mut s_ram = SqlSession::new(Arc::clone(&db_ram));
    let mut s_spill = SqlSession::new(Arc::clone(&db_spill));

    let queries = [
        // Multi-partition window (deterministic ROWS with tie-breaker `id` + RANGE/RANK/DENSE_RANK with ties)
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY part ORDER BY ord, id), \
                RANK() OVER (PARTITION BY part ORDER BY ord), \
                DENSE_RANK() OVER (PARTITION BY part ORDER BY ord), \
                LAG(val, 2, -999) OVER (PARTITION BY part ORDER BY ord, id), \
                LEAD(val, 1, 999) OVER (PARTITION BY part ORDER BY ord, id), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (PARTITION BY part ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM metrics",
        // Unpartitioned oversized single partition (exercises 2-pass + streaming fallback!)
        "SELECT id, ROW_NUMBER() OVER (ORDER BY ord, id), \
                RANK() OVER (ORDER BY ord), \
                DENSE_RANK() OVER (ORDER BY ord), \
                LAG(val, 1, 0) OVER (ORDER BY ord, id), \
                SUM(val) OVER (ORDER BY ord, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (ORDER BY ord RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                SUM(val) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
         FROM metrics",
        // Multi-consumer spilled CTE (`ref_count > 1`)
        "WITH big AS (SELECT id, part, pad FROM metrics WHERE part < 20) \
         SELECT a.id, b.id, a.pad FROM big a INNER JOIN big b ON a.id = b.id AND a.part = b.part",
    ];
    for q in queries {
        let expected = query_rows(&mut s_ram, q);
        let actual = query_rows(&mut s_spill, q);
        assert_rows_exact_unordered(&actual, &expected, q);
        assert!(
            s_spill.last_exec_stats().bytes_spilled > 0,
            "expected spill for `{q}`"
        );
        assert_clean_resources(&db_spill);
    }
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
        (0..2_048)
            .map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())])
            .collect(),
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
        (0..row_count)
            .map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())])
            .collect(),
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

/// 6. 50+ MiB under `memory_limit_bytes = 2 MiB` stress test verifying bounded RAM and clean spill.
#[test]
fn fifty_mib_dataset_under_two_mib_memory_limit_sort_agg_and_join() {
    let dir = TestDir::new("stress_50mb");
    let db = open_db(dir.path(), 2 * 1024 * 1024, 2);

    db.create_table(
        "big",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("grp", DataType::Int64, false),
            ColumnDef::new("payload", DataType::VarChar, false),
        ],
    )
    .unwrap();

    // 18,000 rows * ~3 KiB = ~54 MiB total payload (> 25x the 2 MiB memory limit!).
    let n = 18_000i64;
    let chunk_pad = "Z".repeat(3_000);
    let mut txn = db.begin_txn();
    let tid = db.table_id("big").unwrap();
    for i in 0..n {
        let k = (i * 4999) % n;
        txn.insert(
            tid,
            vec![
                Value::Int64(k),
                Value::Int64(k % 500),
                Value::VarChar(format!("{k:06}_{chunk_pad}")),
            ],
        )
        .unwrap();
    }
    txn.commit().unwrap();

    let mut session = SqlSession::new(Arc::clone(&db));

    // A. External sort of ~54 MiB streamed lazily via `execute_stream` under 2 MiB budget.
    let mut stream = session
        .execute_stream("SELECT id, grp, payload FROM big ORDER BY id ASC")
        .unwrap();
    let mut count = 0i64;
    let mut prev_id = -1i64;
    while let Some(res) = stream.next_batch() {
        let eb = res.unwrap();
        let ids = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        for &id in ids.values() {
            assert_eq!(id, prev_id + 1, "external sort order mismatch");
            prev_id = id;
            count += 1;
        }
    }
    let st = stream.stats();
    drop(stream);
    assert_eq!(count, n);
    assert!(
        st.bytes_spilled >= 40 * 1024 * 1024,
        "expected >= 40 MiB spilled for ~54 MiB sort, got {}",
        st.bytes_spilled
    );
    assert!(
        st.peak_memory_bytes <= 2 * 1024 * 1024,
        "peak tracked memory {} exceeded 2 MiB limit",
        st.peak_memory_bytes
    );
    assert_clean_resources(&db);

    // B. Partitioned HashAggregate over ~54 MiB under 2 MiB budget.
    let agg_rows = query_rows(
        &mut session,
        "SELECT grp, COUNT(*), MIN(id), MAX(id) FROM big GROUP BY grp",
    );
    assert_eq!(agg_rows.len(), 500);
    assert_clean_resources(&db);

    // C. Grace Hash Join on ~54 MiB self-join (1-to-1 on id) streamed under 2 MiB budget.
    let mut join_stream = session
        .execute_stream("SELECT a.id, b.grp FROM big a INNER JOIN big b ON a.id = b.id")
        .unwrap();
    let mut joined_count = 0i64;
    while let Some(res) = join_stream.next_batch() {
        joined_count += res.unwrap().num_rows() as i64;
    }
    let jst = join_stream.stats();
    drop(join_stream);
    assert_eq!(joined_count, n);
    assert!(jst.bytes_spilled > 0);
    assert!(jst.peak_memory_bytes <= 2 * 1024 * 1024);
    assert_clean_resources(&db);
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

    let session = SqlSession::new(Arc::clone(&db));

    // A. Open spilled sort stream, pull 1 batch, drop early -> zero leaked files or bytes!
    {
        let mut stream = session
            .execute_stream("SELECT id, pad FROM t ORDER BY id ASC")
            .unwrap();
        let first = stream.next_batch().unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert!(stream.stats().spill_files_created > 0);
        // Drop `stream` mid-flight.
    }
    assert_clean_resources(&db);

    // B. Pre-cancelled token aborts cleanly with Error::Cancelled and zero leaks.
    let cancel = CancelToken::new();
    cancel.cancel();
    let err = session
        .execute_stream_params_with_token("SELECT id, pad FROM t ORDER BY id", &[], cancel)
        .err()
        .expect("expected Cancelled error");
    assert!(matches!(err, Error::Cancelled));
    assert_clean_resources(&db);

    // C. Plant fake orphaned `q_999_0.run` + unrelated `keep.txt` in `tmp_spill/`, reopen DB.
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

    // D. Tiny indivisible memory limit (64 bytes) cleanly returns `MemoryLimitExceeded` on
    //    non-spillable allocation without leaking bytes or panicking.
    let mem = reopened.memory_manager();
    let tiny_mgr = Arc::new(fdb::MemoryManager::new(64, 0.75));
    let mut r = tiny_mgr.reserve("oversized", None);
    let err = r.try_grow(128).unwrap_err();
    assert!(matches!(
        err,
        Error::MemoryLimitExceeded {
            requested: 128,
            limit: 64
        }
    ));
    drop(r);
    assert_eq!(tiny_mgr.used_bytes(), 0);
    assert_eq!(mem.used_bytes(), 0);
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
