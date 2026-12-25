//! How much work recursive queries do in each round.

use std::sync::Arc;

use crate::exec::profile::measure;
use crate::{Database, DbConfig, SqlResult, SqlSession, Value};

fn open(tag: &str, tight: bool) -> (std::path::PathBuf, Arc<Database>) {
    let dir = std::env::temp_dir().join(format!("fdb-recursive-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    // Profile counters are per thread.
    cfg.exec.worker_threads = 1;
    if tight {
        cfg.exec.memory_limit_bytes = 1 << 20;
        cfg.exec.spill_trigger_ratio = 0.25;
        cfg.exec.target_batch_size = 16;
    }
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    (dir, db)
}

fn rows(result: SqlResult) -> Vec<Vec<Value>> {
    let SqlResult::Query { rows, .. } = result else {
        panic!("expected a query result")
    };
    rows
}

#[test]
fn growing_r_old_is_not_copied_every_round() {
    // Review 5bd8f2b F-04: each round copied all of R_old into a new spool, twice. Without
    // an index, both self-references read R_old or R_new through spools, and this
    // recursion adds one row per round.
    for tight in [false, true] {
        let n = 300usize;
        let (dir, db) = open(&format!("r-old-{tight}"), tight);
        let mut s = SqlSession::new(db.clone());
        let sql = format!(
            "WITH RECURSIVE r(n, pad) AS (
                SELECT CAST(1 AS BIGINT), CAST('{}' AS VARCHAR)
                UNION
                SELECT a.n + 1, a.pad FROM r a, r b WHERE b.n = 1 AND a.n < {n}
            ) SELECT COUNT(*), MIN(n), MAX(n) FROM r",
            "x".repeat(2000)
        );
        let (result, p) = measure(false, || s.execute(&sql).unwrap());
        assert_eq!(
            rows(result),
            vec![vec![
                Value::Int64(n as i64),
                Value::Int64(1),
                Value::Int64(n as i64)
            ]],
            "tight={tight}"
        );
        // Copying R_old wrote about n * n rows. Each row is now written a bounded number
        // of times: the output, and at most once more when memory is tight.
        let written = p.calls.get("spool_rows_written").copied().unwrap_or(0);
        eprintln!("tight={tight} n={n}: {written} spool rows written, {p:?}");
        assert!(
            written <= 4 * n,
            "tight={tight}: wrote {written} spool rows"
        );
        if tight {
            assert!(
                p.calls
                    .get("recursive_r_old_spills")
                    .is_some_and(|&c| c > 0),
                "the tight run must move R_old to disk: {p:?}"
            );
        }
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(s);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn many_matches_of_one_key_join_in_chunks() {
    // Review 5bd8f2b F-05: the R_old / Δ index lookup emitted one batch per matched row.
    // In the non-linear closure of a path, a node reaches every later node.
    let m = 64i64;
    let (dir, db) = open("keyed-lookup", false);
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
        .unwrap();
    let values: Vec<String> = (0..m - 1).map(|i| format!("({i},{})", i + 1)).collect();
    s.execute(&format!("INSERT INTO edges VALUES {}", values.join(",")))
        .unwrap();
    let sql = "WITH RECURSIVE p(a, b) AS (
            SELECT src, dst FROM edges
            UNION
            SELECT p1.a, p2.b FROM p p1 JOIN p p2 ON p1.b = p2.a
        ) SELECT COUNT(*), SUM(b - a) FROM p";
    let plan = format!("{:?}", s.execute(&format!("EXPLAIN {sql}")).unwrap());
    assert!(plan.contains("KeyedStateLookupJoin"), "{plan}");
    let (result, p) = measure(false, || s.execute(sql).unwrap());
    let pairs = m * (m - 1) / 2;
    let distance: i64 = (1..m).map(|d| d * (m - d)).sum();
    assert_eq!(
        rows(result),
        vec![vec![Value::Int64(pairs), Value::Int64(distance)]]
    );
    // The matches of one probe batch fit in one chunk, so each probe batch yields at most
    // one output batch. One batch per match was more than the number of pairs.
    let probes = p.calls["keyed_lookup_probe_batches"];
    let batches = p.calls["keyed_lookup_output_batches"];
    eprintln!("{pairs} pairs: {probes} probe batches, {batches} output batches");
    assert!(
        batches <= probes && (probes as i64) < pairs,
        "{batches} lookup output batches for {probes} probe batches and {pairs} pairs"
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
    drop(s);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sip_uses_the_current_hash_build_each_round() {
    let (dir, db) = open("sip-delta", false);
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
        .unwrap();
    s.execute("INSERT INTO edges VALUES (1,2),(2,3),(3,4),(40,41)")
        .unwrap();
    // Keep the written orientation so each round builds the frontier and scans edges.
    let stmt = s
        .prepare_unoptimized(
            "WITH RECURSIVE r(v) AS (
        SELECT CAST(1 AS BIGINT) UNION
        SELECT e.dst FROM edges e JOIN r ON e.src=r.v
    ) SELECT v FROM r ORDER BY v",
        )
        .unwrap();
    let (result, profile) = measure(false, || s.execute_prepared(&stmt, &[]).unwrap());
    assert_eq!(rows(result), [1, 2, 3, 4].map(|v| vec![Value::Int64(v)]));
    // Three rounds with one matching edge each, then no matches.
    assert_eq!(
        profile.calls.get("sip_rows_skipped"),
        Some(&13),
        "{profile:?}"
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
    drop(s);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sip_prunes_invariant_edges_without_losing_earlier_frontiers() {
    let (dir, db) = open("sip", false);
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE edges(src BIGINT, dst BIGINT)")
        .unwrap();
    // -5 is required long after it leaves the frontier. Key 2 only becomes
    // visible later. Zero falls inside the range but misses the Bloom filter.
    s.execute("INSERT INTO edges VALUES (-5,1),(-5,2),(-5,3),(2,4),(0,5),(100,5),(NULL,5)")
        .unwrap();
    for (mode, prefix) in [("USING KEY(v)", "recurring."), ("", "")] {
        let sql = format!(
            "WITH RECURSIVE r(v) {mode} AS (
            VALUES (CAST(-5 AS BIGINT)), (CAST(1 AS BIGINT))
            UNION
            SELECT r.v+1 FROM edges e JOIN {prefix}r s ON e.src=s.v
            JOIN r ON r.v=e.dst WHERE r.v<6
        ) SELECT v FROM r ORDER BY v"
        );
        let plan = s
            .execute(&format!("EXPLAIN {sql}"))
            .unwrap()
            .format_pretty();
        assert!(plan.contains("KeyedStateLookupJoin"), "{plan}");
        let (reference, baseline) = measure(true, || rows(s.execute(&sql).unwrap()));
        let (actual, profile) = measure(false, || rows(s.execute(&sql).unwrap()));
        assert_eq!(actual, reference, "{plan}");
        assert_eq!(actual, [-5, 1, 2, 3, 4, 5].map(|v| vec![Value::Int64(v)]));
        assert!(!baseline.calls.contains_key("sip_rows_skipped"));
        assert!(
            profile
                .calls
                .get("sip_rows_skipped")
                .is_some_and(|&n| n > 0),
            "{plan}\n{profile:?}"
        );
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
    }
    drop(s);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
