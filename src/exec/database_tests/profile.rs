//! What queries copy, decode and skip, seen through the probes in [`crate::exec::profile`].

use crate::exec::profile::{measure, reference};

#[test]
fn vector_profile_sql() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    let dir = std::env::temp_dir().join(format!(
        "fdb-vector-profile-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let db = std::sync::Arc::new(
        Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut session = SqlSession::new(db.clone());
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL, payload VARCHAR NOT NULL)")
        .unwrap();
    let tid = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    for i in 0..12 {
        txn.insert(tid, vec![Value::Int64(i), Value::VarChar("x".repeat(9000))])
            .unwrap();
    }
    txn.commit().unwrap();
    for baseline in [true, false] {
        let (rows, p) = measure(baseline, || {
            session
                .execute("SELECT payload FROM t WHERE k < 2")
                .unwrap()
        });
        assert!(matches!(rows,SqlResult::Query{ref rows,..} if rows.len()==2));
        eprintln!("scan reference={baseline} {p:?}");
        if baseline {
            assert!(!reference());
            assert_eq!(p.overflow_reads, 12);
            assert!(p.bytes["scan_filter"] > 0);
        } else {
            assert_eq!(p.overflow_reads, 2);
            assert!(p.calls["leaf_predicate"] > 0);
            let (_, rejected) = measure(false, || {
                session
                    .execute("SELECT payload FROM t WHERE k < 0")
                    .unwrap()
            });
            assert_eq!(rejected.overflow_reads, 0);
            assert!(!rejected.calls.contains_key("pax"));
        }
        let (rows, p) = measure(baseline, || {
            session
                .execute("SELECT a.k FROM t a JOIN t b ON a.k = b.k")
                .unwrap()
        });
        assert!(matches!(rows,SqlResult::Query{ref rows,..} if rows.len()==12));
        eprintln!("join reference={baseline} {p:?}");
        if baseline {
            assert_eq!(p.encoded_rows, 24);
            assert_eq!(p.typed_rows, 0);
        } else {
            assert_eq!(p.encoded_rows, 0);
            assert_eq!(p.typed_rows, 24);
            assert_eq!(p.calls["typed_build"], 1);
            assert!(p.calls["typed_probe"] > 0);
        }
    }
    drop(session);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn vector_profile_i64_join_matches_nested_loop_in_ram_and_grace() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    let keys: Vec<_> = (0..5000i64)
        .map(|i| match i {
            0 | 3 => Some(i64::MIN),
            1 | 4 => Some(i64::MAX),
            2 | 5 => None,
            6..=18 => Some(-1),
            _ => Some(i),
        })
        .collect();
    let mut expected = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        for (j, other) in keys.iter().enumerate() {
            if key.is_some() && key == other && i <= j {
                expected.push((i as i64, j as i64));
            }
        }
    }
    for (reference, spill) in [(true, false), (false, false), (false, true)] {
        let dir = std::env::temp_dir().join(format!(
            "fdb-vector-join-{}-{reference}-{spill}",
            std::process::id()
        ));
        let db = std::sync::Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    exec: ExecutionConfig {
                        worker_threads: 1,
                        target_batch_size: 256,
                        memory_limit_bytes: if spill { 256 << 10 } else { 32 << 20 },
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let mut session = SqlSession::new(db.clone());
        session
            .execute("CREATE TABLE t (id BIGINT NOT NULL, k BIGINT)")
            .unwrap();
        let tid = db.table_id("t").unwrap();
        let mut txn = db.begin_txn();
        for (i, k) in keys.iter().enumerate() {
            txn.insert(
                tid,
                vec![Value::Int64(i as i64), k.map_or(Value::Null, Value::Int64)],
            )
            .unwrap();
        }
        txn.commit().unwrap();
        let (result, p) = measure(reference, || {
            session
                .execute("SELECT a.id,b.id FROM t a JOIN t b ON a.k=b.k AND a.id<=b.id")
                .unwrap()
        });
        let SqlResult::Query { rows, .. } = result else {
            panic!()
        };
        let mut actual: Vec<_> = rows
            .iter()
            .map(|row| {
                let [Value::Int64(i), Value::Int64(j)] = row.as_slice() else {
                    panic!()
                };
                (*i, *j)
            })
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        let bytes = session.last_exec_stats().bytes_spilled;
        eprintln!("join oracle reference={reference} spill={bytes} {p:?}");
        assert_eq!(bytes > 0, spill);
        if reference || spill {
            assert!(p.encoded_rows > 0);
            assert_eq!(p.typed_rows, 0);
        } else {
            assert_eq!(p.encoded_rows, 0);
            assert_eq!(p.typed_rows, keys.len() * 2);
        }
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
        drop((session, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// A filtered COUNT reads predicate columns and counts the selection. No payload column is
/// decoded, gathered or copied, whether the predicate runs in the leaf or as an operator.
#[test]
fn vector_profile_filtered_count_gathers_no_payload() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    let dir = std::env::temp_dir().join(format!("fdb-vector-count-{}", std::process::id()));
    let db = std::sync::Arc::new(
        Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut session = SqlSession::new(db.clone());
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL, n BIGINT, payload VARCHAR NOT NULL)")
        .unwrap();
    let tid = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    for i in 0..400i64 {
        let n = if i % 3 == 0 {
            Value::Null
        } else {
            Value::Int64(i)
        };
        // Every tenth payload lives in overflow pages.
        let width = if i % 10 == 0 { 9_000 } else { 100 };
        txn.insert(
            tid,
            vec![Value::Int64(i), n, Value::VarChar("x".repeat(width))],
        )
        .unwrap();
    }
    txn.commit().unwrap();
    // The last field is the widest gather allowed: the counted column's fixed width, if any.
    for (sql, expected, gathered) in [
        ("SELECT COUNT(*) FROM t WHERE k < 101", 101, 0),
        ("SELECT COUNT(*) FROM t WHERE k % 4 = 1", 100, 0),
        ("SELECT COUNT(payload) FROM t WHERE k % 4 = 1", 100, 0),
        (
            "SELECT COUNT(payload) FROM t WHERE k < 101 AND k % 4 = 1",
            25,
            0,
        ),
        ("SELECT COUNT(n) FROM t WHERE k % 4 = 1", 67, 100 * 9),
        (
            "SELECT MAX(n) FROM t WHERE k % 4 = 1 AND n % 5 = 0",
            385,
            400 * 9,
        ),
        ("SELECT COUNT(payload) FROM t", 400, 0),
    ] {
        let (result, p) = measure(false, || session.execute(sql).unwrap());
        let SqlResult::Query { rows, .. } = result else {
            panic!()
        };
        assert_eq!(rows, [vec![Value::Int64(expected)]], "{sql}");
        assert_eq!(p.overflow_reads, 0, "{sql}");
        let output = p.bytes.get("selected_output").copied().unwrap_or(0);
        assert!(output <= gathered, "{sql}: {p:?}");
        assert!(!p.bytes.contains_key("scan_filter"), "{sql}: {p:?}");
        assert!(!p.bytes.contains_key("view_detach"), "{sql}: {p:?}");
    }
    drop((session, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Every join kind and every fixed integer key type returns the rows of the encoded reference
/// in the same order, in RAM and after Grace partitioning. Mixed signed widths stay typed. A
/// signed/unsigned pair does not: equal 64-bit patterns are different numbers there.
#[test]
fn vector_profile_fixed_joins_match_the_reference_for_every_kind_and_type() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    for spill in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb-vector-join-kinds-{}-{spill}",
            std::process::id()
        ));
        let db = std::sync::Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    exec: ExecutionConfig {
                        worker_threads: 1,
                        target_batch_size: 128,
                        memory_limit_bytes: if spill { 256 << 10 } else { 32 << 20 },
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let mut session = SqlSession::new(db.clone());
        for table in ["l", "r"] {
            session
                .execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL, i INT, b BIGINT, u BIGINT UNSIGNED)"
                ))
                .unwrap();
            let tid = db.table_id(table).unwrap();
            let mut txn = db.begin_txn();
            let (rows, step) = if table == "l" { (600i64, 3) } else { (3000, 2) };
            for id in 0..rows {
                let row = match id {
                    0 => [Value::Null, Value::Null, Value::Null],
                    1 | 2 => [
                        Value::Int32(i32::MIN),
                        Value::Int64(i64::MIN),
                        Value::UInt64(u64::MAX),
                    ],
                    3..=5 => [
                        Value::Int32(-1),
                        Value::Int64(-1),
                        Value::UInt64(i64::MAX as u64 + 1),
                    ],
                    _ => [
                        Value::Int32((id * step) as i32),
                        Value::Int64(id * step),
                        Value::UInt64((id * step) as u64),
                    ],
                };
                txn.insert(tid, [vec![Value::Int64(id)], row.to_vec()].concat())
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        for (left, right, typed) in [
            ("i", "i", true),
            ("b", "b", true),
            ("u", "u", true),
            ("i", "b", true),
            ("b", "i", true),
            ("b", "u", false),
        ] {
            for (kind, sql) in [
                (
                    "inner",
                    format!("SELECT l.id, r.id FROM l JOIN r ON l.{left} = r.{right}"),
                ),
                (
                    "left",
                    format!(
                        "SELECT l.id, r.id FROM l LEFT JOIN r ON l.{left} = r.{right} AND r.id <> 4"
                    ),
                ),
                (
                    "semi",
                    format!(
                        "SELECT id FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.{right} = l.{left})"
                    ),
                ),
                (
                    "anti",
                    format!(
                        "SELECT id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.{right} = l.{left})"
                    ),
                ),
                (
                    "mark",
                    format!("SELECT id, {left} IN (SELECT {right} FROM r) FROM l"),
                ),
            ] {
                let mut run = |reference| {
                    let (result, p) = measure(reference, || session.execute(&sql).unwrap());
                    let SqlResult::Query { rows, .. } = result else {
                        panic!()
                    };
                    (rows, p.typed_rows, session.last_exec_stats().bytes_spilled)
                };
                let (expected, untyped, _) = run(true);
                let (mut actual, typed_rows, spilled) = run(false);
                let mut expected = expected;
                assert_eq!(untyped, 0);
                if spill {
                    // The partition seed is random, so only the multiset is fixed.
                    expected.sort_by_key(|row| format!("{row:?}"));
                    actual.sort_by_key(|row| format!("{row:?}"));
                }
                assert_eq!(actual, expected, "{kind} {left}={right} spill={spill}");
                assert!(!actual.is_empty());
                if !spill {
                    assert_eq!(spilled, 0);
                    assert!(typed || typed_rows == 0, "{kind} {left}={right}");
                    if kind != "mark" {
                        assert_eq!(typed_rows > 0, typed, "{kind} {left}={right}");
                    }
                }
            }
        }
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop((session, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn vector_profile_leaf_rebinds_defaults_and_range_before_split_binary_payloads() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    let dir = std::env::temp_dir().join(format!("fdb-vector-leaf-{}", std::process::id()));
    let db = std::sync::Arc::new(
        Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 1,
                    target_batch_size: 3,
                    target_batch_bytes: 16384,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE t (k BIGINT, v VARBYTES)").unwrap();
    let tid = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    let mut ids = Vec::new();
    for i in 0..15 {
        ids.push(
            txn.insert(
                tid,
                vec![
                    if i == 5 { Value::Null } else { Value::Int64(i) },
                    Value::VarBytes(vec![i as u8; 9000]),
                ],
            )
            .unwrap(),
        );
    }
    txn.commit().unwrap();
    let mut txn = db.begin_txn();
    txn.delete(tid, ids[7]).unwrap();
    txn.commit().unwrap();
    s.execute("ALTER TABLE t ADD COLUMN d BIGINT NOT NULL DEFAULT 11")
        .unwrap();
    s.execute("BEGIN").unwrap();
    let statement = s
        .prepare(
            "SELECT v, _row_id, v FROM t WHERE _row_id >= $1 AND d = 11 AND (k < $2 OR k IS NULL)",
        )
        .unwrap();
    for bound in [4, 10, 15] {
        let mut reference_rows = None;
        for reference in [true, false] {
            let (query, p) = measure(reference, || {
                s.execute_prepared(&statement, &[Value::UInt64(ids[3].0), Value::Int64(bound)])
                    .unwrap()
            });
            let SqlResult::Query { rows, .. } = query else {
                panic!()
            };
            assert_eq!(s.last_exec_stats().rows_scanned, 11);
            if reference {
                reference_rows = Some(rows);
            } else {
                assert!(p.calls.contains_key("leaf_predicate"));
                assert_eq!(p.overflow_reads, rows.len());
                assert_eq!(rows, reference_rows.take().unwrap());
            }
        }
    }
    s.execute("COMMIT").unwrap();
    drop((s, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Companion to differential_matrix_tests. Reference switches and buffer probes
/// stay test-only, including when a pool helper participates in execution.
#[test]
fn differential_matrix_selection_keys_and_errors_across_chunk_boundaries() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};
    for chunk in [17, 128] {
        let dir =
            std::env::temp_dir().join(format!("fdb_matrix_modes_{}_{chunk}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = std::sync::Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    exec: ExecutionConfig {
                        worker_threads: 1,
                        target_batch_size: chunk,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let mut s = SqlSession::new(db.clone());
        s.execute("CREATE TABLE t(n BIGINT NOT NULL)").unwrap();
        let tid = db.table_id("t").unwrap();
        let mut tx = db.begin_txn();
        for n in 0..513 {
            tx.insert(tid, vec![Value::Int64(n)]).unwrap();
        }
        tx.commit().unwrap();
        for dense in [true, false] {
            let (result, p) = measure(dense, || {
                s.execute("SELECT a.n FROM t a JOIN t b ON a.n=b.n WHERE a.n<257")
                    .unwrap()
            });
            let SqlResult::Query { rows, .. } = result else {
                panic!()
            };
            let mut ids = rows
                .into_iter()
                .map(|r| match r[0] {
                    Value::Int64(n) => n,
                    _ => panic!(),
                })
                .collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, (0..257).collect::<Vec<_>>());
            assert!(p.calls["arrow_cmp"] > 0);
            if dense {
                assert!(p.encoded_rows > 0 && p.typed_rows == 0);
                assert!(p.bytes["scan_filter"] > 0);
            } else {
                assert!(p.typed_rows > 0 && p.encoded_rows == 0);
                assert!(p.calls["leaf_predicate"] > 0);
                assert!(!p.bytes.contains_key("scan_filter"));
            }
            let (error, _) = measure(dense, || {
                s.execute("SELECT 1/(n-256) FROM t WHERE n<257")
                    .unwrap_err()
            });
            assert!(
                matches!(error,crate::Error::SqlExec(ref msg) if msg.contains("division by zero")),
                "{error:?}"
            );
        }
        drop((s, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn temporal_edits_touch_constant_spans_as_the_timeline_doubles() {
    use crate::{Database, DbConfig, ExecutionConfig, SqlSession, Value};
    for n in [128, 256] {
        let dir =
            std::env::temp_dir().join(format!("fdb-temporal-profile-{}-{n}", std::process::id()));
        let db = std::sync::Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    exec: ExecutionConfig {
                        worker_threads: 1,
                        target_batch_size: 16,
                        spine_mem_budget_bytes: 8192,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE trades (id BIGINT,ts TIMESTAMP NOT NULL);
            CREATE TABLE quotes (id BIGINT,ts TIMESTAMP NOT NULL,pad VARCHAR);",
        )
        .unwrap();
        let mut tx = db.begin_txn();
        let t = db.table_id("trades").unwrap();
        let q = db.table_id("quotes").unwrap();
        for i in 0..n {
            tx.insert(t, vec![Value::Int64(i), Value::Timestamp(i)])
                .unwrap();
            if i % 4 == 0 {
                tx.insert(
                    q,
                    vec![
                        Value::Int64(i),
                        Value::Timestamp(i),
                        Value::VarChar("x".repeat(512)),
                    ],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
        for (name, sql, expected) in [
            (
                "cte",
                "WITH c AS (SELECT id,ts FROM trades) SELECT id,ts FROM c",
                n,
            ),
            (
                "equijoin",
                "SELECT t.id,q.id FROM trades t JOIN quotes q ON t.id=q.id",
                n / 4,
            ),
            (
                "peers",
                "SELECT id,SUM(id) OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM trades",
                n,
            ),
        ] {
            let (result, baseline) = measure(false, || s.execute(sql).unwrap());
            let crate::SqlResult::Query { rows, .. } = result else {
                panic!()
            };
            assert_eq!(rows.len(), expected as usize);
            assert!(!baseline.calls.contains_key("predecessor_seek"));
            assert!(!baseline.calls.contains_key("window_cursor_advances"));
            eprintln!("N={n} {name} baseline {baseline:?}");
        }
        let recursive = format!(
            "WITH RECURSIVE seq(i) AS (SELECT CAST(1 AS BIGINT) UNION SELECT i+1 FROM seq WHERE i<{n}) SELECT i FROM seq"
        );
        let (result, rec) = measure(false, || s.execute(&recursive).unwrap());
        let crate::SqlResult::Query { rows, .. } = result else {
            panic!()
        };
        assert_eq!(rows.len(), n as usize);
        // The fused sink admits every row once, including the anchor.
        assert_eq!(rec.calls["recursive_anti_rows"], n as usize);
        assert_eq!(rec.calls["recursive_frontier_rows"], n as usize);
        eprintln!("N={n} recursive {rec:?}");
        let asof =
            "SELECT t.id,q.id AS rid FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts>=q.ts)";
        let roll = "SELECT id,SUM(id) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '2 microseconds' PRECEDING AND INTERVAL '1 microsecond' FOLLOWING) AS qty FROM trades";
        s.execute(&format!("CREATE MATERIALIZED VIEW va AS {asof}"))
            .unwrap();
        s.execute(&format!("CREATE MATERIALIZED VIEW vw AS {roll}"))
            .unwrap();
        for v in ["va", "vw"] {
            db.get_view(v)
                .unwrap()
                .flush_all_spines_to_disk(false)
                .unwrap();
        }
        let (_, read) = measure(false, || s.execute(asof).unwrap());
        assert_eq!(read.calls["predecessor_seek"], n as usize);
        assert!(read.reused > 0);
        let (_, edit) = measure(false, || {
            s.execute("INSERT INTO quotes VALUES (97,CAST(97 AS TIMESTAMP),'new')")
                .unwrap()
        });
        assert_eq!(edit.calls["asof_spans"], 1);
        assert_eq!(edit.calls["asof_affected_rows"], 3);
        let (_, window) = measure(false, || {
            s.execute("INSERT INTO trades VALUES (999,CAST(97 AS TIMESTAMP))")
                .unwrap()
        });
        assert_eq!(window.calls["window_replayed_rows"], 15);
        assert!(window.calls["window_cursor_advances"] <= 30);
        eprintln!("N={n}, ASOF read {read:?}, quote edit {edit:?}, trade edit {window:?}");
        let before = db.view_event_time("vw").unwrap();
        assert!(before.is_none());
        let pre = db.get_view("vw").unwrap().spine_stats();
        let (_, gc) = measure(false, || db.advance_view_event_time("vw", n - 1).unwrap());
        let after = db.view_event_time("vw").unwrap().unwrap();
        assert_eq!(after.trace_rows, [4]);
        let post = db.get_view("vw").unwrap().spine_stats();
        let reclaimed = pre.total_disk_bytes.saturating_sub(post.total_disk_bytes);
        assert!(reclaimed > 0);
        eprintln!("N={n} reclaimed {reclaimed} file bytes, post {after:?}, reclamation {gc:?}");
        drop(s);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn recursive_path_builds_edges_once_and_probes_each_frontier_once() {
    use crate::{Database, DbConfig, SqlResult, SqlSession, Value};
    let dir = std::env::temp_dir().join(format!("fdb-recursion-profile-{}", std::process::id()));
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let n = if cfg!(debug_assertions) {
        256i64
    } else {
        100_000
    };
    cfg.exec.max_recursion_rounds = n as usize;
    cfg.exec.worker_threads = 1;
    let db = std::sync::Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(db.clone());
    s.execute("CREATE TABLE edges(src BIGINT,dst BIGINT)")
        .unwrap();
    let tid = db.table_id("edges").unwrap();
    for start in (0..n - 1).step_by(1000) {
        let mut tx = db.begin_txn();
        for v in start..(start + 1000).min(n - 1) {
            tx.insert(tid, vec![Value::Int64(v), Value::Int64(v + 1)])
                .unwrap();
        }
        tx.commit().unwrap();
    }
    for sql in [
        "WITH RECURSIVE r(v) AS (SELECT 0 UNION
            SELECT e.dst FROM r JOIN edges e ON e.src=r.v) SELECT COUNT(*) FROM r",
        "WITH RECURSIVE bfs(v,lvl) USING KEY(v) AS (SELECT 0,0 UNION
            SELECT e.dst,MIN(b.lvl)+1 FROM bfs b JOIN edges e ON e.src=b.v
            WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v=e.dst)
            GROUP BY e.dst) SELECT MAX(lvl)+1 FROM bfs",
    ] {
        let (result, p) = measure(false, || s.execute(sql).unwrap());
        let SqlResult::Query { rows, .. } = result else {
            panic!()
        };
        assert_eq!(rows, vec![vec![Value::Int64(n)]]);
        assert_eq!(p.calls["recursive_invariant_builds"], 1);
        assert_eq!(p.calls["recursive_build_rows"], n as usize - 1);
        assert_eq!(p.calls["recursive_probe_rows"], n as usize);
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
    drop(s);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
