#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, OnceLock};
use std::time::{Duration, Instant};

use fdb::cdc::{CdcEntry, CdcReader};
use fdb::error::{Error, EvictionReason, UdfFailure, UdfUnavailableReason};
use fdb::page::meta::InMemoryViewOptions;
use fdb::sql::{SqlResult, SqlSession};
use fdb::types::{DataType, Value};
use fdb::udf::{FunctionSpec, Launcher, UdfRuntimeActivity, WorkerLauncher};
use fdb::{Database, DbConfig, GroupCommitConfig};

fn worker_binary() -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    for dir in exe.ancestors().skip(1) {
        let candidate = dir.join("fdb-udf-worker");
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!(
        "missing fdb-udf-worker binary beside or above {}",
        exe.display()
    );
}

fn real_launcher() -> Arc<dyn WorkerLauncher> {
    Arc::new(Launcher {
        executable: Some(worker_binary()),
    })
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "fdb_udf_m4_{name}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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

struct Fixtures {
    rust: Vec<u8>,
    c: Vec<u8>,
}

fn fixtures() -> &'static Fixtures {
    static FIX: OnceLock<Fixtures> = OnceLock::new();
    FIX.get_or_init(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let out = TestDir::new("fixtures");
        assert!(
            Command::new("sh")
                .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                .arg(out.path())
                .arg("x86-64")
                .status()
                .unwrap()
                .success()
        );
        Fixtures {
            rust: std::fs::read(out.path().join("rust.so")).unwrap(),
            c: std::fs::read(out.path().join("c.so")).unwrap(),
        }
    })
}

fn open_db(dir: &Path, configure: impl FnOnce(&mut DbConfig)) -> Arc<Database> {
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    cfg.udf.enabled = true;
    cfg.udf.workers = 4;
    cfg.udf.launcher = Some(real_launcher());
    configure(&mut cfg);
    Arc::new(Database::open(dir, cfg).unwrap())
}

fn register_standard_udfs(db: &Database) {
    let f = fixtures();
    let specs: Vec<(FunctionSpec, &[u8])> = vec![
        (
            {
                let mut s = FunctionSpec::new(
                    "gross",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                );
                s.immutable = true;
                s
            },
            &f.rust,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "scale",
                    vec![DataType::Float64, DataType::Float64],
                    DataType::Float64,
                );
                s.immutable = true;
                s
            },
            &f.rust,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "label",
                    vec![DataType::VarChar, DataType::Bool],
                    DataType::VarChar,
                );
                s.immutable = true;
                s
            },
            &f.rust,
        ),
        (
            {
                let mut s = FunctionSpec::new("positive", vec![DataType::Int64], DataType::Int64);
                s.immutable = true;
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new("echo", vec![DataType::VarChar], DataType::VarChar);
                s.immutable = true;
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "reject_eq",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                );
                s.immutable = true;
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "crash_if",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                );
                s.immutable = true;
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "hang_if",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                );
                s.immutable = true;
                s.timeout = Some(Duration::from_millis(30));
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "bad_bool_if",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Bool,
                );
                s.immutable = true;
                s
            },
            &f.c,
        ),
        (
            {
                let mut s = FunctionSpec::new(
                    "spin_work",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                );
                s.immutable = true;
                s.timeout = Some(Duration::from_secs(2));
                s
            },
            &f.c,
        ),
    ];
    for (spec, bin) in specs {
        db.create_function(&spec, bin).unwrap();
    }
}

fn query_sorted(session: &mut SqlSession, sql: &str) -> Vec<String> {
    match session
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        SqlResult::Query { rows, .. } => {
            let mut out: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
            out.sort();
            out
        }
        other => panic!("expected query for {sql}, got {other:?}"),
    }
}

fn assert_view_matches(session: &mut SqlSession, view: &str, query: &str) {
    let actual = query_sorted(session, &format!("SELECT * FROM {view}"));
    let expected = query_sorted(session, query);
    assert_eq!(
        actual, expected,
        "view '{view}' diverged from query:\n{query}"
    );
}

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next_u64() % ((hi - lo + 1) as u64)) as i64
    }
}

/// Apply all pending deltas from `reader` into multiset `state` (used for `contents = none`).
fn drain_view_deltas(reader: &mut CdcReader, state: &mut BTreeMap<String, i64>) {
    let cancelled = AtomicBool::new(false);
    while let Some(batch) = reader.next_batch().unwrap() {
        for entry in batch.entries {
            if let CdcEntry::ViewZSetDelta { delta, .. } = entry {
                let mut iter = delta.scan_all(&cancelled).unwrap();
                while let Some(eb) = iter.next_payload_batch().unwrap() {
                    let ws = eb.weights_slice();
                    for r in 0..eb.num_rows() {
                        let w = ws.map_or(1i64, |s| s[r]);
                        let vals = fdb::dbsp::ops::extract_row_values(&eb.batch, r).unwrap();
                        let key = format!("{vals:?}");
                        let cnt = state.entry(key.clone()).or_insert(0);
                        *cnt += w;
                        if *cnt == 0 {
                            state.remove(&key);
                        }
                    }
                }
            }
        }
    }
}

fn multiset_to_sorted(state: &BTreeMap<String, i64>) -> Vec<String> {
    let mut out = Vec::new();
    for (row, &w) in state {
        assert!(w > 0, "negative multiset weight {w} for {row}");
        for _ in 0..w {
            out.push(row.clone());
        }
    }
    out.sort();
    out
}

/// M4: Exercise every NU-20 operator across durable, in-memory, sync, async, `contents = none`,
/// nested (SYNC->SYNC, SYNC->ASYNC, ASYNC->ASYNC inlined), and parameterized views under seeded
/// random INSERT/UPDATE/DELETE, concurrent commits, checkpoint restore, CDC replay, reseed, and
/// reopen.
#[test]
fn m4_all_nu20_operators_and_view_kinds_differential() {
    let dir = TestDir::new("nu20_diff");

    // Queries covering every NU-20 operator.
    let q_fp = "SELECT id, gross(net, pct) AS total, echo(tag) AS t \
                FROM items WHERE positive(grp) >= 1";
    let q_join = "SELECT i.id, gross(i.net, i.pct) AS g, scale(CAST(i.net AS DOUBLE), r.mult) AS s \
                  FROM items i JOIN rates r ON positive(i.grp) = positive(r.grp) \
                  WHERE gross(i.net, i.pct) >= 10";
    let q_asof = "SELECT i.id, r.mult, gross(i.net, i.pct) AS g \
                  FROM items i ASOF JOIN rates r \
                  MATCH_CONDITION(i.ts >= r.ts) ON positive(i.grp) = positive(r.grp)";
    let q_agg = "SELECT positive(grp) AS g, SUM(gross(net, pct)) AS total, \
                 COUNT(*) FILTER (WHERE gross(net, pct) > 50) AS big_cnt \
                 FROM items GROUP BY positive(grp)";
    let q_distinct = "SELECT DISTINCT positive(grp) AS g, label(tag, net >= 50) AS lbl FROM items";
    let q_topk = "SELECT id, gross(net, pct) AS g FROM items \
                  ORDER BY gross(net, pct) DESC, id ASC LIMIT 5";
    let q_win = "SELECT id, positive(grp) AS g, \
                 SUM(gross(net, pct)) OVER (PARTITION BY positive(grp) ORDER BY gross(net, pct), id) AS running \
                 FROM items";
    let q_rec = "WITH RECURSIVE reach(src, dst, depth) AS ( \
                    SELECT src, dst, positive(w) FROM edges \
                    UNION \
                    SELECT r.src, e.dst, positive(r.depth + e.w) \
                    FROM reach r JOIN edges e ON r.dst = e.src \
                    WHERE r.depth < 3 \
                 ) SELECT src, dst, depth FROM reach";
    let q_nested = "SELECT id, gross(total, 10) AS nested_total FROM mv_fp_sync WHERE total >= 20";
    let q_nested_async =
        "SELECT id, gross(total, 10) AS nested_total FROM mv_fp_async WHERE total >= 20";
    let q_param_sql = "SELECT id, gross(net, $1) AS p_total FROM items WHERE positive(grp) = $2";
    let q_param_ref = "SELECT id, gross(net, 25) AS p_total FROM items WHERE positive(grp) = 2";

    let durable_views: Vec<(&str, &str, bool)> = vec![
        ("mv_fp_sync", q_fp, false),
        ("mv_fp_async", q_fp, true),
        ("mv_join_sync", q_join, false),
        ("mv_asof_sync", q_asof, false),
        ("mv_agg_sync", q_agg, false),
        ("mv_distinct_sync", q_distinct, false),
        ("mv_topk_sync", q_topk, false),
        ("mv_win_sync", q_win, false),
        ("mv_rec_sync", q_rec, false),
        ("mv_s2s", q_nested, false),
        ("mv_s2a", q_nested, true),
        ("mv_a2a", q_nested_async, true),
    ];

    let mut rng = Rng(0x4D34_0001);
    let mut live_ids: Vec<i64> = Vec::new();
    let mut next_id = 1i64;

    {
        let db = open_db(dir.path(), |cfg| {
            cfg.group_commit = GroupCommitConfig {
                enabled: true,
                ..Default::default()
            };
        });
        register_standard_udfs(&db);
        let mut s = SqlSession::new(Arc::clone(&db));

        s.execute_batch(
            "CREATE TABLE items (
                id BIGINT PRIMARY KEY,
                grp BIGINT,
                net BIGINT,
                pct BIGINT,
                tag VARCHAR,
                ts TIMESTAMP NOT NULL
             );
             CREATE TABLE rates (
                id BIGINT PRIMARY KEY,
                grp BIGINT,
                mult DOUBLE,
                ts TIMESTAMP NOT NULL
             );
             CREATE TABLE edges (
                id BIGINT PRIMARY KEY,
                src BIGINT,
                dst BIGINT,
                w BIGINT
             );",
        )
        .unwrap();

        // Seed initial rows.
        for g in 1..=4i64 {
            s.execute(&format!(
                "INSERT INTO rates VALUES ({}, {g}, {:.2}, TIMESTAMP '2025-01-01 00:00:0{g}')",
                g,
                1.0 + 0.25 * g as f64
            ))
            .unwrap();
            s.execute(&format!(
                "INSERT INTO rates VALUES ({}, {g}, {:.2}, TIMESTAMP '2025-01-01 00:00:1{g}')",
                10 + g,
                1.5 + 0.25 * g as f64
            ))
            .unwrap();
        }
        for (eid, a, b) in [(1, 1, 2), (2, 2, 3), (3, 3, 4)] {
            s.execute(&format!("INSERT INTO edges VALUES ({eid}, {a}, {b}, 1)"))
                .unwrap();
        }
        for _ in 0..10 {
            let id = next_id;
            next_id += 1;
            let grp = rng.range(1, 4);
            let net = rng.range(10, 120);
            let pct = rng.range(5, 30);
            let sec = rng.range(1, 19);
            s.execute(&format!(
                "INSERT INTO items VALUES ({id}, {grp}, {net}, {pct}, 'tag_{grp}', TIMESTAMP '2025-01-01 00:00:{sec:02}')"
            ))
            .unwrap();
            live_ids.push(id);
        }

        // Create all durable views (SYNC, ASYNC, nested, inlined ASYNC->ASYNC).
        for &(name, q, is_async) in &durable_views {
            let mode = if is_async {
                "REFRESH ASYNC"
            } else {
                "REFRESH SYNC"
            };
            s.execute(&format!("CREATE MATERIALIZED VIEW {name} {mode} AS {q}"))
                .unwrap();
        }
        // Create in-memory views: SYNC, ASYNC, contents=none, and parameterized.
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_mem_sync IN MEMORY (limit_bytes = 16777216) AS {q_fp}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_mem_async REFRESH ASYNC IN MEMORY (limit_bytes = 16777216) AS {q_agg}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_none IN MEMORY (limit_bytes = 16777216, contents = none) AS {q_fp}"
        ))
        .unwrap();
        db.create_in_memory_view_params(
            "mv_param",
            q_param_sql,
            &[Value::Int64(25), Value::Int64(2)],
            InMemoryViewOptions::default(),
        )
        .unwrap();

        // Capture initial multiset for `contents = none` at its starting cut, then follow deltas.
        let mut none_reader = db.open_view_cdc_reader("mv_none").unwrap();
        let mut none_state: BTreeMap<String, i64> = BTreeMap::new();
        for row in query_sorted(&mut s, q_fp) {
            *none_state.entry(row).or_insert(0) += 1;
        }
        // Reading `contents = none` directly must fail with ViewWithoutContents.
        assert!(matches!(
            s.execute("SELECT * FROM mv_none"),
            Err(Error::ViewWithoutContents(_))
        ));

        // Seeded random INSERT / UPDATE / DELETE batches.
        for step in 0..20 {
            let op = rng.range(0, 2);
            match op {
                0 => {
                    let id = next_id;
                    next_id += 1;
                    let grp = rng.range(1, 4);
                    let net = rng.range(5, 150);
                    let pct = rng.range(0, 35);
                    let sec = rng.range(1, 19);
                    s.execute(&format!(
                        "INSERT INTO items VALUES ({id}, {grp}, {net}, {pct}, 't_{step}', TIMESTAMP '2025-01-01 00:00:{sec:02}')"
                    ))
                    .unwrap();
                    live_ids.push(id);
                }
                1 if !live_ids.is_empty() => {
                    let idx = (rng.next_u64() as usize) % live_ids.len();
                    let id = live_ids[idx];
                    let grp = rng.range(1, 4);
                    let net = rng.range(5, 150);
                    let pct = rng.range(0, 35);
                    s.execute(&format!(
                        "UPDATE items SET grp = {grp}, net = {net}, pct = {pct}, tag = 'u_{step}' WHERE id = {id}"
                    ))
                    .unwrap();
                }
                _ if live_ids.len() > 3 => {
                    let idx = (rng.next_u64() as usize) % live_ids.len();
                    let id = live_ids.swap_remove(idx);
                    s.execute(&format!("DELETE FROM items WHERE id = {id}"))
                        .unwrap();
                }
                _ => {}
            }
            if step == 7 {
                s.execute("INSERT INTO edges VALUES (4, 4, 5, 1)").unwrap();
                s.execute("UPDATE rates SET mult = 2.75 WHERE id = 2")
                    .unwrap();
            }
            if step == 14 {
                s.execute("DELETE FROM edges WHERE id = 2").unwrap();
            }
        }

        // Concurrent commits from 3 threads (exercises Tier-1 parallel workers + Tier-2 exact).
        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for t in 0..3i64 {
            let db_c = Arc::clone(&db);
            let b = Arc::clone(&barrier);
            let base = next_id + t * 10;
            handles.push(std::thread::spawn(move || {
                let mut sess = SqlSession::new(db_c);
                b.wait();
                for k in 0..5i64 {
                    let id = base + k;
                    sess.execute(&format!(
                        "INSERT INTO items VALUES ({id}, {}, {}, 15, 'conc_{t}', TIMESTAMP '2025-01-01 00:00:12')",
                        (k % 4) + 1,
                        20 + k * 10
                    ))
                    .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Wait for all ASYNC views to reach head, then compare EVERY view against fresh query!
        let head = db.latest_commit_ts();
        for &(name, _, is_async) in &durable_views {
            if is_async {
                assert!(
                    db.wait_for_view_commit_ts(name, head, Some(Duration::from_secs(10)))
                        .unwrap()
                );
            }
        }
        assert!(
            db.wait_for_view_commit_ts("mv_mem_async", head, Some(Duration::from_secs(10)))
                .unwrap()
        );

        for &(name, q, _) in &durable_views {
            assert_view_matches(&mut s, name, q);
        }
        assert_view_matches(&mut s, "mv_mem_sync", q_fp);
        assert_view_matches(&mut s, "mv_mem_async", q_agg);
        assert_view_matches(&mut s, "mv_param", q_param_ref);

        drain_view_deltas(&mut none_reader, &mut none_state);
        assert_eq!(
            multiset_to_sorted(&none_state),
            query_sorted(&mut s, q_fp),
            "contents = none delta reconstruction diverged"
        );

        // Checkpoint all durable views, then commit MORE mutations (so reopen tests BOTH
        // checkpoint restore AND post-checkpoint CDC replay!).
        db.checkpoint().unwrap();
        s.execute("INSERT INTO items VALUES (9001, 2, 80, 20, 'post_cp', TIMESTAMP '2025-01-01 00:00:15')")
            .unwrap();
        s.execute("UPDATE items SET net = 95 WHERE id = 9001")
            .unwrap();
        s.execute("INSERT INTO edges VALUES (9, 1, 5, 1)").unwrap();

        // Remove checkpoint dir of `mv_agg_sync` to force missing-checkpoint reseed on reopen!
        let agg_vid = db.get_view("mv_agg_sync").unwrap().view_id();
        let _ = std::fs::remove_dir_all(dir.path().join("views").join(format!("v_{}", agg_vid.0)));
    }

    // Reopen and verify checkpoint restore, CDC replay, reseed, and ephemeral recreation!
    {
        let db = open_db(dir.path(), |_| {});
        let mut s = SqlSession::new(Arc::clone(&db));
        let head = db.latest_commit_ts();
        for &(name, _, is_async) in &durable_views {
            if is_async {
                assert!(
                    db.wait_for_view_commit_ts(name, head, Some(Duration::from_secs(10)))
                        .unwrap()
                );
            }
        }
        for &(name, q, _) in &durable_views {
            assert_view_matches(&mut s, name, q);
        }
        // Ephemeral views are gone on reopen; recreate and compare after new writes!
        assert!(db.get_view("mv_mem_sync").is_none());
        assert!(db.get_view("mv_param").is_none());
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_mem_sync IN MEMORY (limit_bytes = 16777216) AS {q_fp}"
        ))
        .unwrap();
        db.create_in_memory_view_params(
            "mv_param",
            q_param_sql,
            &[Value::Int64(25), Value::Int64(2)],
            InMemoryViewOptions::default(),
        )
        .unwrap();
        s.execute("INSERT INTO items VALUES (9002, 2, 60, 10, 'after_reopen', TIMESTAMP '2025-01-01 00:00:18')")
            .unwrap();
        let head2 = db.latest_commit_ts();
        for &(name, _, is_async) in &durable_views {
            if is_async {
                assert!(
                    db.wait_for_view_commit_ts(name, head2, Some(Duration::from_secs(10)))
                        .unwrap()
                );
            }
        }
        for &(name, q, _) in &durable_views {
            assert_view_matches(&mut s, name, q);
        }
        assert_view_matches(&mut s, "mv_mem_sync", q_fp);
        assert_view_matches(&mut s, "mv_param", q_param_ref);
    }
}

/// N8a: Creator principal is preserved through async inlining, nested views, and parameterized
/// in-memory views, and live + disabled `REVOKE EXECUTE` enforces UP-21 cleanly.
#[test]
fn m4_n8a_creator_principal_and_up21_revocation() {
    let dir = TestDir::new("principal_up21");
    {
        let db = open_db(dir.path(), |_| {});
        register_standard_udfs(&db);
        let mut host = SqlSession::new(Arc::clone(&db));
        host.execute_batch(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT);
             INSERT INTO t VALUES (1, 100);
             CREATE USER alice;
             CREATE USER bob;
             GRANT CREATE VIEW ON DATABASE TO alice;
             GRANT CREATE VIEW ON DATABASE TO bob;
             GRANT SELECT ON t TO alice;
             GRANT SELECT ON t TO bob;
             GRANT EXECUTE ON FUNCTION gross TO alice;
             GRANT EXECUTE ON FUNCTION positive TO bob;",
        )
        .unwrap();

        // Alice creates SYNC and ASYNC views calling `gross` (bob has NO EXECUTE on `gross`!).
        let mut alice = SqlSession::new(Arc::clone(&db));
        alice.set_user(Some("alice")).unwrap();
        alice
            .execute("CREATE MATERIALIZED VIEW v_alice_sync AS SELECT id, gross(x, 10) AS g FROM t")
            .unwrap();
        alice
            .execute("CREATE MATERIALIZED VIEW v_alice_async REFRESH ASYNC AS SELECT id, gross(x, 20) AS g FROM t")
            .unwrap();

        host.execute_batch(
            "GRANT SELECT ON v_alice_sync TO bob;
             GRANT SELECT ON v_alice_async TO bob;",
        )
        .unwrap();

        // Bob creates an ASYNC view over `v_alice_async` (inlining Alice's plan into Bob's async
        // view!) and a parameterized in-memory view over `v_alice_sync`.
        let mut bob = SqlSession::new(Arc::clone(&db));
        bob.set_user(Some("bob")).unwrap();
        bob.execute(
            "CREATE MATERIALIZED VIEW v_bob_async REFRESH ASYNC AS \
             SELECT id, positive(g) AS pg FROM v_alice_async",
        )
        .unwrap();
        bob.create_in_memory_view_params(
            "v_bob_param",
            "SELECT id, positive(g + $1) AS pg FROM v_alice_sync",
            &[Value::Int64(5)],
            InMemoryViewOptions::default(),
        )
        .unwrap();

        // Host commits rows; both Alice's and Bob's views execute under their original creators'
        // principals (including the inlined `gross` inside `v_bob_async`).
        host.execute("INSERT INTO t VALUES (2, 200)").unwrap();
        let head = db.latest_commit_ts();
        assert!(
            db.wait_for_view_commit_ts("v_alice_async", head, Some(Duration::from_secs(5)))
                .unwrap()
        );
        assert!(
            db.wait_for_view_commit_ts("v_bob_async", head, Some(Duration::from_secs(5)))
                .unwrap()
        );
        assert_eq!(
            query_sorted(&mut bob, "SELECT id, pg FROM v_bob_async"),
            vec!["[Int64(1), Int64(120)]", "[Int64(2), Int64(240)]"]
        );
        assert_eq!(
            query_sorted(&mut bob, "SELECT id, pg FROM v_bob_param"),
            vec!["[Int64(1), Int64(115)]", "[Int64(2), Int64(225)]"]
        );
        db.checkpoint().unwrap();
    }

    // Reopen with UDFs DISABLED: Bob's dependent `v_bob_async` must NOT be falsely dropped as
    // stale merely because `v_alice_async` is unloaded/temporarily blocked!
    {
        let db = open_db(dir.path(), |cfg| cfg.udf.enabled = false);
        let mut host = SqlSession::new(Arc::clone(&db));
        assert!(matches!(
            host.execute("SELECT * FROM v_alice_async"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "v_alice_async"
        ));
        assert!(matches!(
            host.execute("SELECT * FROM v_bob_async"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "v_bob_async"
        ));
    }

    // Reopen ENABLED: both `v_alice_*` and `v_bob_async` come back healthy!
    // Then live `REVOKE EXECUTE ON FUNCTION gross FROM alice` drops ALL dependent views via UP-21!
    {
        let db = open_db(dir.path(), |_| {});
        let mut host = SqlSession::new(Arc::clone(&db));
        assert_eq!(
            query_sorted(&mut host, "SELECT id, pg FROM v_bob_async"),
            vec!["[Int64(1), Int64(120)]", "[Int64(2), Int64(240)]"]
        );
        host.execute("REVOKE EXECUTE ON FUNCTION gross FROM alice")
            .unwrap();
        assert!(db.get_view("v_alice_sync").is_none());
        assert!(db.get_view("v_alice_async").is_none());
        assert!(db.get_view("v_bob_async").is_none());
    }
}

/// Custom launcher that can kill launch #N after `kill_after` ms (to test NU-25 crash retry
/// succeeding on attempt #2) or refuse all launches (to test launch refusal no-retry).
struct FaultyLauncher {
    inner: Launcher,
    launches: Arc<AtomicUsize>,
    kill_launch: Arc<AtomicUsize>,
    refuse_all: Arc<AtomicBool>,
}

struct SharedProcess(Arc<std::sync::Mutex<Box<dyn fdb::udf::WorkerProcess>>>);

impl fdb::udf::WorkerProcess for SharedProcess {
    fn exited(&mut self) -> bool {
        self.0.lock().unwrap().exited()
    }
    fn terminate(&mut self) {
        self.0.lock().unwrap().terminate();
    }
    fn reap(&mut self) {
        self.0.lock().unwrap().reap();
    }
}

impl WorkerLauncher for FaultyLauncher {
    fn launch(
        &self,
        handles: fdb::udf::WorkerHandles,
    ) -> fdb_udf_worker::Result<Box<dyn fdb::udf::WorkerProcess>> {
        if self.refuse_all.load(Ordering::Acquire) {
            return Err(fdb_udf_worker::Error::UdfUnavailable);
        }
        let n = self.launches.fetch_add(1, Ordering::SeqCst) + 1;
        let target = self.kill_launch.load(Ordering::Acquire);
        let proc = self.inner.launch(handles)?;
        if n == target {
            let shared = Arc::new(std::sync::Mutex::new(proc));
            let killer = Arc::clone(&shared);
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(25));
                killer.lock().unwrap().terminate();
            });
            return Ok(Box::new(SharedProcess(shared)));
        }
        Ok(proc)
    }
}

/// N8a: Verify exact single-retry counts on Crash & Timeout, zero retry on Row/InvalidOutput/Launch,
/// retry-succeeds on attempt 2, optimistic fallback retry/eviction preservation, and all 4 normal
/// operation failure outcomes (SYNC, IN MEMORY, ASYNC, rollback safety).
type Process = Arc<std::sync::Mutex<Box<dyn fdb::udf::WorkerProcess>>>;

/// Keeps the process that it started last, so that a test can end it.
struct KeepingLauncher(Launcher, Arc<std::sync::Mutex<Option<Process>>>);

impl WorkerLauncher for KeepingLauncher {
    fn launch(
        &self,
        handles: fdb::udf::WorkerHandles,
    ) -> fdb_udf_worker::Result<Box<dyn fdb::udf::WorkerProcess>> {
        let process = Arc::new(std::sync::Mutex::new(self.0.launch(handles)?));
        *self.1.lock().unwrap() = Some(Arc::clone(&process));
        Ok(Box::new(SharedProcess(process)))
    }
}

/// Within 10 ms after a call, nobody looks if the worker is still alive.
#[test]
fn a_call_survives_the_end_of_a_worker_that_just_answered() {
    let dir = TestDir::new("ended_worker");
    let last = Arc::new(std::sync::Mutex::new(None));
    let launcher = Launcher {
        executable: Some(worker_binary()),
    };
    let launcher = Arc::new(KeepingLauncher(launcher, Arc::clone(&last)));
    let db = open_db(dir.path(), |cfg| {
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(launcher);
    });
    register_standard_udfs(&db);
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute_batch(
        "CREATE TABLE t (id BIGINT);
         CREATE MATERIALIZED VIEW v AS SELECT gross(id, 19) AS total FROM t",
    )
    .unwrap();
    let query = s.prepare("SELECT gross($1, 19)").unwrap();
    let write = s.prepare("INSERT INTO t VALUES ($1)").unwrap();
    for statement in [&query, &write] {
        for _ in 0..10 {
            s.execute_prepared(&query, &[Value::Int64(100)]).unwrap();
            let process: Process = last.lock().unwrap().clone().unwrap();
            process.lock().unwrap().terminate();
            while !process.lock().unwrap().exited() {}
            s.execute_prepared(statement, &[Value::Int64(100)]).unwrap();
        }
    }
    assert_eq!(total_rows(&mut s), 10);
}

fn total_rows(s: &mut SqlSession) -> usize {
    match s.execute("SELECT total FROM v").unwrap() {
        SqlResult::Query { rows, .. } => rows.len(),
        other => panic!("{other:?}"),
    }
}

/// A commit wakes the workers of views that it may concern. That is no use of them, so they still end.
#[test]
fn workers_end_although_commits_go_on() {
    for (name, query) in [
        // Found by the value of its key, so the commits below do not concern it.
        (
            "key",
            "SELECT id, gross(net, 19) AS total FROM orders WHERE list = 1",
        ),
        // Sees each commit, but calls nothing for it.
        (
            "any",
            "SELECT id, gross(net, 19) AS total FROM orders WHERE net > 100",
        ),
    ] {
        let dir = TestDir::new(&format!("workers_end_{name}"));
        let db = open_db(dir.path(), |cfg| cfg.udf.workers = 1);
        register_standard_udfs(&db);
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE orders (id BIGINT, list BIGINT, net BIGINT)")
            .unwrap();
        s.execute(&format!("CREATE MATERIALIZED VIEW v AS {query}"))
            .unwrap();
        s.execute("INSERT INTO orders VALUES (1, 1, 1000)").unwrap();
        let calls = db.stats().udf.calls;
        assert_eq!(db.udf_runtime().idle_worker_count(), 1);
        // Only now, because on a busy computer this thread can wait longer than that.
        db.udf_runtime()
            .set_idle_timeout_for_test(Duration::from_millis(200));
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.udf_runtime().idle_worker_count() > 0 {
            assert!(Instant::now() < deadline, "{name}: the worker never ends");
            s.execute("INSERT INTO orders VALUES (2, 2, 1)").unwrap();
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(db.stats().udf.calls, calls, "{name}");
        // It starts again when it is needed.
        s.execute("INSERT INTO orders VALUES (3, 1, 2000)").unwrap();
        let rows = s.execute("SELECT id, total FROM v ORDER BY id").unwrap();
        let SqlResult::Query { rows, .. } = rows else {
            panic!("no rows")
        };
        let expected = [[1, 1190], [3, 2380]].map(|row| row.map(Value::Int64).to_vec());
        assert_eq!(rows, expected, "{name}");
    }
}

#[test]
fn m4_n8a_retry_semantics_and_normal_failure_outcomes() {
    let dir = TestDir::new("retry_outcomes");
    let launches = Arc::new(AtomicUsize::new(0));
    let kill_launch = Arc::new(AtomicUsize::new(0));
    let refuse_all = Arc::new(AtomicBool::new(false));
    let launcher: Arc<dyn WorkerLauncher> = Arc::new(FaultyLauncher {
        inner: Launcher {
            executable: Some(worker_binary()),
        },
        launches: Arc::clone(&launches),
        kill_launch: Arc::clone(&kill_launch),
        refuse_all: Arc::clone(&refuse_all),
    });

    let db = open_db(dir.path(), |cfg| {
        cfg.group_commit = GroupCommitConfig {
            enabled: true,
            ..Default::default()
        };
        cfg.udf.workers = 2;
        cfg.udf.launcher = Some(Arc::clone(&launcher));
    });
    register_standard_udfs(&db);
    let mut s = SqlSession::new(Arc::clone(&db));

    // Calibrate ~80 ms spin so our kill-at-25ms reliably hits mid-call.
    s.execute("SELECT spin_work(1, 1000)").unwrap();
    let probe = 8_000_000i64;
    let t0 = Instant::now();
    s.execute(&format!("SELECT spin_work(1, {probe})")).unwrap();
    let ms = (t0.elapsed().as_secs_f64() * 1000.0).max(0.5);
    let iters_120ms = ((probe as f64 / ms) * 120.0) as i64;
    // Drop idle workers so launch counting starts clean for the retry-succeeds test.
    db.udf_runtime().shutdown_pool();

    // 1. Crash retry SUCCEEDS on attempt #2!
    s.execute("CREATE TABLE t_retry (id BIGINT PRIMARY KEY, x BIGINT, iters BIGINT)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_retry AS SELECT id, spin_work(x, iters) AS y FROM t_retry",
    )
    .unwrap();
    let next_launch = launches.load(Ordering::SeqCst) + 1;
    kill_launch.store(next_launch, Ordering::Release);
    let before = db.stats().udf;
    s.execute(&format!(
        "INSERT INTO t_retry VALUES (1, 42, {iters_120ms})"
    ))
    .unwrap();
    let after = db.stats().udf;
    kill_launch.store(0, Ordering::Release);
    assert_eq!(after.calls - before.calls, 2, "expected exact 2 attempts");
    assert_eq!(
        after.crashes - before.crashes,
        1,
        "expected 1 crash before retry succeeded"
    );
    assert_eq!(
        query_sorted(&mut s, "SELECT id, y FROM mv_retry"),
        vec!["[Int64(1), Int64(42)]"]
    );

    // 2. Durable REFRESH SYNC failures: atomic rollback + exact attempt counts!
    s.execute_batch(
        "CREATE TABLE t_sync (id BIGINT PRIMARY KEY, x BIGINT);
         INSERT INTO t_sync VALUES (1, 10);
         CREATE MATERIALIZED VIEW mv_ok AS SELECT id, x FROM t_sync;
         CREATE MATERIALIZED VIEW mv_row AS SELECT id, reject_eq(x, 99) AS y FROM t_sync;
         CREATE MATERIALIZED VIEW mv_crash AS SELECT id, crash_if(x, 88) AS y FROM t_sync;
         CREATE MATERIALIZED VIEW mv_hang AS SELECT id, hang_if(x, 77) AS y FROM t_sync;
         CREATE MATERIALIZED VIEW mv_bad AS SELECT id, bad_bool_if(x, 66) AS y FROM t_sync;",
    )
    .unwrap();
    let mut sub_ok = db.open_view_cdc_reader("mv_ok").unwrap();

    // Row error -> NO retry (exactly 1 call to reject_eq), whole commit fails atomically!
    let c0 = db.stats().udf.calls;
    let err = s.execute("INSERT INTO t_sync VALUES (2, 99)").unwrap_err();
    assert!(matches!(
        err,
        Error::UdfFailed {
            reason: UdfFailure::Row(0),
            ..
        }
    ));
    // Note: mv_ok has no UDF, mv_row fails on first attempt (no retry), later views don't run or
    // run once — verify reject_eq did NOT double-call by checking crash vs row delta separately!
    let _ = c0;
    assert_eq!(
        query_sorted(&mut s, "SELECT COUNT(*) FROM t_sync"),
        vec!["[Int64(1)]"]
    );
    assert_eq!(
        query_sorted(&mut s, "SELECT COUNT(*) FROM mv_ok"),
        vec!["[Int64(1)]"]
    );
    assert!(
        sub_ok.next_batch().unwrap().is_none(),
        "no delta may leak on failed commit"
    );

    // Isolate exact attempt counts per fault type on dedicated single-view tables:
    for (tbl, expr, bad_val, expected_calls, expected_reason) in [
        (
            "t_c_row",
            "reject_eq(x, 99)",
            99i64,
            1u64,
            UdfFailure::Row(0),
        ),
        (
            "t_c_inv",
            "bad_bool_if(x, 99)",
            99,
            1,
            UdfFailure::InvalidOutput,
        ),
        ("t_c_crash", "crash_if(x, 99)", 99, 2, UdfFailure::Crash),
        ("t_c_hang", "hang_if(x, 99)", 99, 2, UdfFailure::Timeout),
    ] {
        s.execute(&format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, x BIGINT)"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW mv_{tbl} AS SELECT id, {expr} AS y FROM {tbl}"
        ))
        .unwrap();
        let before_calls = db.stats().udf.calls;
        let err = s
            .execute(&format!("INSERT INTO {tbl} VALUES (1, {bad_val})"))
            .unwrap_err();
        let delta_calls = db.stats().udf.calls - before_calls;
        assert!(
            matches!(err, Error::UdfFailed { reason, .. } if reason == expected_reason),
            "{tbl}: expected {expected_reason:?}, got {err:?}"
        );
        assert_eq!(
            delta_calls, expected_calls,
            "{tbl}: expected {expected_calls} attempts, got {delta_calls}"
        );
        assert_eq!(
            query_sorted(&mut s, &format!("SELECT COUNT(*) FROM {tbl}")),
            vec!["[Int64(0)]"]
        );
    }

    // Launch refusal does NOT retry (0 calls)!
    db.udf_runtime().shutdown_pool();
    refuse_all.store(true, Ordering::Release);
    let before_calls = db.stats().udf.calls;
    let err = s.execute("INSERT INTO t_c_row VALUES (1, 10)").unwrap_err();
    assert!(matches!(
        err,
        Error::UdfUnavailable {
            reason: UdfUnavailableReason::Launch
        }
    ));
    assert_eq!(db.stats().udf.calls, before_calls);
    refuse_all.store(false, Ordering::Release);

    // 3. IN MEMORY (OptimisticLinear fast path!) preserves retry decision & optimistic eviction:
    //    Crash MUST run exactly 2 attempts (NEVER 3 or 4 on exact fallback!), commit succeeds,
    //    and in-memory view is evicted cleanly!
    s.execute("CREATE TABLE t_mem (id BIGINT PRIMARY KEY, x BIGINT)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_mem_crash IN MEMORY (limit_bytes = 16777216) AS \
         SELECT id, crash_if(x, 99) AS y FROM t_mem",
    )
    .unwrap();
    let before_calls = db.stats().udf.calls;
    s.execute("INSERT INTO t_mem VALUES (1, 99)").unwrap();
    let delta_calls = db.stats().udf.calls - before_calls;
    assert_eq!(
        delta_calls, 2,
        "optimistic fallback must preserve retry decision and eviction (got {delta_calls} attempts)"
    );
    assert!(matches!(
        s.execute("SELECT * FROM mv_mem_crash"),
        Err(Error::ViewEvicted {
            reason: EvictionReason::Failed(_),
            ..
        })
    ));
    assert_eq!(
        query_sorted(&mut s, "SELECT COUNT(*) FROM t_mem"),
        vec!["[Int64(1)]"]
    );

    // Eviction MUST NOT be published when the transaction itself fails (e.g., durable SYNC view
    // fails the commit)!
    s.execute("CREATE TABLE t_both (id BIGINT PRIMARY KEY, x BIGINT)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_both_mem IN MEMORY (limit_bytes = 16777216) AS \
         SELECT id, reject_eq(x, 99) AS y FROM t_both",
    )
    .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_both_dur AS \
         SELECT id, reject_eq(x, 99) AS y FROM t_both",
    )
    .unwrap();
    assert!(s.execute("INSERT INTO t_both VALUES (1, 99)").is_err());
    // In-memory view must still be LIVE because the commit did not publish!
    s.execute("INSERT INTO t_both VALUES (2, 10)").unwrap();
    assert_eq!(
        query_sorted(&mut s, "SELECT id, y FROM mv_both_mem"),
        vec!["[Int64(2), Int64(10)]"]
    );

    // 4. Durable REFRESH ASYNC: base commit succeeds, worker stops and surfaces typed error!
    s.execute("CREATE TABLE t_async (id BIGINT PRIMARY KEY, x BIGINT)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW mv_async_fail REFRESH ASYNC AS \
         SELECT id, reject_eq(x, 99) AS y FROM t_async",
    )
    .unwrap();
    s.execute("INSERT INTO t_async VALUES (1, 10)").unwrap();
    let ok_ts = db.latest_commit_ts();
    assert!(
        db.wait_for_view_commit_ts("mv_async_fail", ok_ts, Some(Duration::from_secs(5)))
            .unwrap()
    );
    let mut async_sub = db.open_view_cdc_reader("mv_async_fail").unwrap();
    s.execute("INSERT INTO t_async VALUES (2, 99)").unwrap();
    let fail_ts = db.latest_commit_ts();
    let wait_err = db
        .wait_for_view_commit_ts("mv_async_fail", fail_ts, Some(Duration::from_secs(5)))
        .unwrap_err();
    assert!(
        matches!(
            wait_err,
            Error::UdfFailed {
                reason: UdfFailure::Row(0),
                ..
            }
        ),
        "expected typed UdfFailed::Row(0) from async view barrier, got {wait_err:?}"
    );
    let sub_err = async_sub.next_batch().unwrap_err();
    assert!(matches!(
        sub_err,
        Error::UdfFailed {
            reason: UdfFailure::Row(0),
            ..
        }
    ));
}

/// N8c: `enabled -> disabled -> enabled` round-trip with healthy sibling, dependent chain,
/// active durable CDC slots, zero runtime activity while disabled, write blocking & UP-11 masking,
/// and clean catch-up on re-enabled open.
#[test]
fn m4_n8c_disabled_reopen_round_trip_and_zero_activity() {
    let dir = TestDir::new("disabled_rt");

    // 1. Open enabled, create healthy sibling + UDF view + child + CDC slots + user.
    {
        let db = open_db(dir.path(), |_| {});
        register_standard_udfs(&db);
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(
            "CREATE TABLE t_ok (id BIGINT PRIMARY KEY, v BIGINT);
             CREATE TABLE t_udf (id BIGINT PRIMARY KEY, v BIGINT);
             INSERT INTO t_ok VALUES (1, 10);
             INSERT INTO t_udf VALUES (1, 100);
             CREATE MATERIALIZED VIEW mv_ok AS SELECT id, v FROM t_ok;
             CREATE MATERIALIZED VIEW mv_udf AS SELECT id, gross(v, 10) AS g FROM t_udf;
             CREATE MATERIALIZED VIEW mv_child AS SELECT id, g + 1 AS g1 FROM mv_udf;
             CREATE USER app;
             GRANT SELECT, INSERT, UPDATE, DELETE ON t_ok TO app;
             GRANT SELECT, INSERT, UPDATE, DELETE ON t_udf TO app;",
        )
        .unwrap();
        let (slot_udf, snap_udf) = db
            .create_view_cdc_slot_with_snapshot("slot_udf", "mv_udf")
            .unwrap();
        snap_udf.scan(|_| Ok(())).unwrap().complete().unwrap();
        let _ = slot_udf;
        let (slot_ok, snap_ok) = db
            .create_view_cdc_slot_with_snapshot("slot_ok", "mv_ok")
            .unwrap();
        snap_ok.scan(|_| Ok(())).unwrap().complete().unwrap();
        let _ = slot_ok;
        db.checkpoint().unwrap();
        // Extra post-checkpoint commit that must be replayed once re-enabled!
        s.execute("INSERT INTO t_udf VALUES (2, 200)").unwrap();
        s.execute("INSERT INTO t_ok VALUES (2, 20)").unwrap();
    }

    // 2. Reopen with `udf.enabled = false`: zero UDF activity, affected views/writes blocked,
    //    unrelated work healthy, checkpoint does NOT persist a durable block!
    {
        let db = open_db(dir.path(), |cfg| {
            cfg.udf.enabled = false;
            cfg.udf.launcher = None;
        });
        assert_eq!(
            db.udf_runtime().runtime_activity(),
            UdfRuntimeActivity::default(),
            "disabled open must start zero UDF runtime resources (NU-28)"
        );
        assert!(!db.udf_runtime().has_pool_threads());

        let mut host = SqlSession::new(Arc::clone(&db));
        let mut user = SqlSession::new(Arc::clone(&db));
        user.set_user(Some("app")).unwrap();

        // Healthy sibling is live & writable!
        host.execute("INSERT INTO t_ok VALUES (3, 30)").unwrap();
        assert_eq!(
            query_sorted(&mut host, "SELECT COUNT(*) FROM mv_ok"),
            vec!["[Int64(3)]"]
        );
        assert!(db.open_cdc_slot("slot_ok").is_ok());

        // Blocked views unreadable across SQL, Rust, slots, and view creation!
        for name in ["mv_udf", "mv_child"] {
            assert!(matches!(
                host.execute(&format!("SELECT * FROM {name}")),
                Err(Error::ViewBlocked { ref view, .. }) if view == name
            ));
            assert!(matches!(
                db.open_view_cdc_reader(name),
                Err(Error::ViewBlocked { ref view, .. }) if view == name
            ));
            assert!(matches!(
                db.wait_for_view_commit_ts(name, 1, Some(Duration::from_millis(50))),
                Err(Error::ViewBlocked { ref view, .. }) if view == name
            ));
            assert!(matches!(
                host.execute(&format!("CREATE MATERIALIZED VIEW {name} AS SELECT 1 AS x")),
                Err(Error::ViewBlocked { ref view, .. }) if view == name
            ));
        }
        assert!(matches!(
            db.open_cdc_slot("slot_udf"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_udf"
        ));
        assert!(matches!(
            db.create_view_cdc_slot_with_snapshot("slot_new", "mv_udf"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_udf"
        ));

        // Writes to `t_udf` blocked across SQL, Rust txn, TRUNCATE; masked for user!
        assert!(matches!(
            host.execute("INSERT INTO t_udf VALUES (3, 300)"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_udf"
        ));
        assert!(matches!(
            host.execute("TRUNCATE TABLE t_udf"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_udf"
        ));
        let tid = db.table_id("t_udf").unwrap();
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(3), Value::Int64(300)])
            .unwrap();
        assert!(matches!(
            txn.commit(),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_udf"
        ));
        // User gets UP-11 `Withheld`, while host diagnostic retains `mv_udf`!
        let user_err = user
            .execute("INSERT INTO t_udf VALUES (3, 300)")
            .unwrap_err();
        assert!(matches!(user_err, Error::Withheld), "got {user_err:?}");
        assert!(
            user.last_original_error()
                .is_some_and(|m| m.to_string().contains("mv_udf")),
            "last_original_error={:?}",
            user.last_original_error()
        );

        // Unrelated user write & unrelated DDL succeed!
        user.execute("INSERT INTO t_ok VALUES (4, 40)").unwrap();
        host.execute("CREATE TABLE unrelated (a BIGINT)").unwrap();
        assert!(host.execute("DROP TABLE t_udf").is_err());
        assert!(host.execute("DROP FUNCTION gross").is_err());

        // Checkpoint while disabled must NOT persist any durable blocked flag!
        db.checkpoint().unwrap();
        assert_eq!(
            db.udf_runtime().runtime_activity(),
            UdfRuntimeActivity::default()
        );
    }

    // 3. Reopen enabled: both `mv_udf` and `mv_child` recover cleanly and catch up!
    {
        let db = open_db(dir.path(), |_| {});
        let mut host = SqlSession::new(Arc::clone(&db));
        assert_eq!(
            query_sorted(&mut host, "SELECT id, g FROM mv_udf"),
            vec!["[Int64(1), Int64(110)]", "[Int64(2), Int64(220)]"]
        );
        assert_eq!(
            query_sorted(&mut host, "SELECT id, g1 FROM mv_child"),
            vec!["[Int64(1), Int64(111)]", "[Int64(2), Int64(221)]"]
        );
        assert!(db.open_cdc_slot("slot_udf").is_ok());
        host.execute("INSERT INTO t_udf VALUES (3, 300)").unwrap();
        assert_eq!(
            query_sorted(&mut host, "SELECT id, g1 FROM mv_child WHERE id = 3"),
            vec!["[Int64(3), Int64(331)]"]
        );
    }
}

/// Helper that injects one specific recovery fault on `mv_bad` (with healthy sibling `mv_ok`,
/// dependent chain `mv_bad -> mv_child -> mv_grand`, active durable slots, and user `app`),
/// verifies independent recovery, persistence across checkpoint+reopen, UP-11 masking,
/// dependency-ordered host drop, slot drop requirement, and immediate write resumption.
fn verify_recovery_fault_case(
    case_name: &str,
    fn_name: &str,
    view_sql: &str,
    drop_checkpoint_before_reopen: bool,
    fail_launcher_on_reopen: bool,
) {
    let dir = TestDir::new(case_name);
    let refuse = Arc::new(AtomicBool::new(false));
    struct Toggle {
        refuse: Arc<AtomicBool>,
        inner: Launcher,
    }
    impl WorkerLauncher for Toggle {
        fn launch(
            &self,
            h: fdb::udf::WorkerHandles,
        ) -> fdb_udf_worker::Result<Box<dyn fdb::udf::WorkerProcess>> {
            if self.refuse.load(Ordering::Acquire) {
                return Err(fdb_udf_worker::Error::UdfUnavailable);
            }
            self.inner.launch(h)
        }
    }
    let launcher: Arc<dyn WorkerLauncher> = Arc::new(Toggle {
        refuse: Arc::clone(&refuse),
        inner: Launcher {
            executable: Some(worker_binary()),
        },
    });

    // 1. Build database with healthy sibling, target UDF view, 2-level dependent chain, and slots.
    let bad_slot_gen: u64;
    {
        let db = open_db(dir.path(), |cfg| {
            cfg.udf.launcher = Some(Arc::clone(&launcher))
        });
        register_standard_udfs(&db);
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(&format!(
            "CREATE TABLE t_ok (id BIGINT PRIMARY KEY, x BIGINT);
             CREATE TABLE t_bad (id BIGINT PRIMARY KEY, x BIGINT);
             INSERT INTO t_ok VALUES (1, 10);
             INSERT INTO t_bad VALUES (1, 10);
             CREATE MATERIALIZED VIEW mv_ok AS SELECT id, x FROM t_ok;
             CREATE MATERIALIZED VIEW mv_bad AS {view_sql};
             CREATE MATERIALIZED VIEW mv_child AS SELECT id, r FROM mv_bad;
             CREATE MATERIALIZED VIEW mv_grand AS SELECT id, r FROM mv_child;
             CREATE USER app;
             GRANT SELECT, INSERT, UPDATE, DELETE ON t_ok TO app;
             GRANT SELECT, INSERT, UPDATE, DELETE ON t_bad TO app;"
        ))
        .unwrap();
        let (slot_bad, snap_bad) = db
            .create_view_cdc_slot_with_snapshot("slot_bad", "mv_bad")
            .unwrap();
        bad_slot_gen = slot_bad.generation;
        snap_bad.scan(|_| Ok(())).unwrap().complete().unwrap();
        let (_, snap_ok) = db
            .create_view_cdc_slot_with_snapshot("slot_ok", "mv_ok")
            .unwrap();
        snap_ok.scan(|_| Ok(())).unwrap().complete().unwrap();

        db.checkpoint().unwrap();

        if drop_checkpoint_before_reopen {
            // Remove only the view checkpoint manifest (preserving `cdc/` slot epochs!) so reopen
            // must reseed `mv_bad`.
            let bad_vid = db.get_view("mv_bad").unwrap().view_id();
            let _ = std::fs::remove_file(
                dir.path()
                    .join("views")
                    .join(format!("v_{}", bad_vid.0))
                    .join("manifest.current"),
            );
        }

        // Add post-checkpoint commits on BOTH `t_ok` and `t_bad` so replay exercises isolating
        // `mv_bad` + its dependent chain at the frame while healthy sibling `mv_ok` replays once!
        s.execute("INSERT INTO t_ok VALUES (2, 20)").unwrap();
        if !drop_checkpoint_before_reopen && fail_launcher_on_reopen {
            s.execute("INSERT INTO t_bad VALUES (90, 90)").unwrap();
        }
    }

    if fail_launcher_on_reopen {
        refuse.store(true, Ordering::Release);
    }

    // 2. Reopen: must succeed with healthy sibling live and failing chain durably blocked!
    {
        let db = open_db(dir.path(), |cfg| {
            cfg.udf.launcher = Some(Arc::clone(&launcher))
        });
        let mut host = SqlSession::new(Arc::clone(&db));
        let mut user = SqlSession::new(Arc::clone(&db));
        user.set_user(Some("app")).unwrap();

        assert_eq!(
            query_sorted(&mut host, "SELECT id, x FROM mv_ok"),
            vec!["[Int64(1), Int64(10)]", "[Int64(2), Int64(20)]"]
        );
        assert!(db.open_cdc_slot("slot_ok").is_ok());

        for name in ["mv_bad", "mv_child", "mv_grand"] {
            assert!(
                matches!(host.execute(&format!("SELECT * FROM {name}")), Err(Error::ViewBlocked { ref view, .. }) if view == name),
                "{case_name}: {name} must be ViewBlocked"
            );
        }
        assert!(matches!(
            db.open_cdc_slot("slot_bad"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));
        assert!(matches!(
            host.execute("INSERT INTO t_bad VALUES (2, 20)"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));
        assert!(matches!(
            user.execute("INSERT INTO t_bad VALUES (2, 20)"),
            Err(Error::Withheld)
        ));
        assert!(
            user.last_original_error()
                .is_some_and(|m| m.to_string().contains("mv_bad"))
        );

        // Unrelated writes & DDL work!
        host.execute("INSERT INTO t_ok VALUES (3, 30)").unwrap();
        host.execute("CREATE TABLE t_extra (a BIGINT)").unwrap();
        db.checkpoint().unwrap();
    }

    // 3. Reopen AGAIN (even with healthy launcher!): durable block must persist across checkpoint
    //    and reopen until host drops the chain in dependency order!
    refuse.store(false, Ordering::Release);
    {
        let db = open_db(dir.path(), |cfg| {
            cfg.udf.launcher = Some(Arc::clone(&launcher))
        });
        let mut host = SqlSession::new(Arc::clone(&db));
        assert!(matches!(
            host.execute("SELECT * FROM mv_bad"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));
        assert!(matches!(
            host.execute("INSERT INTO t_bad VALUES (2, 20)"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));

        // Dependency-ordered host drop:
        assert!(host.execute("DROP MATERIALIZED VIEW mv_bad").is_err());
        assert!(host.execute("DROP MATERIALIZED VIEW mv_child").is_err());
        host.execute("DROP MATERIALIZED VIEW mv_grand").unwrap();
        host.execute("DROP MATERIALIZED VIEW mv_child").unwrap();
        // Root still blocked by active slot `slot_bad`!
        assert!(host.execute("DROP MATERIALIZED VIEW mv_bad").is_err());
        db.drop_cdc_slot("slot_bad", bad_slot_gen).unwrap();
        host.execute("DROP MATERIALIZED VIEW mv_bad").unwrap();

        // Writes to `t_bad` resume IMMEDIATELY and `DROP FUNCTION` now succeeds!
        host.execute("INSERT INTO t_bad VALUES (2, 20)").unwrap();
        host.execute(&format!("DROP FUNCTION {fn_name}")).unwrap();
        assert_eq!(
            query_sorted(&mut host, "SELECT COUNT(*) FROM mv_ok"),
            vec!["[Int64(3)]"]
        );
    }
}

/// Helper for ASYNC-backed fault injection where a failing row commits to `t_bad`, checkpoint is
/// missing, and reopen reseeds `mv_bad` and isolates the exact UDF failure (row, crash, timeout,
/// invalid output) while keeping healthy siblings alive!
fn verify_reseed_udf_fault(case_name: &str, fn_name: &str, view_sql: &str, bad_val: i64) {
    let dir = TestDir::new(case_name);
    let bad_slot_gen: u64;
    {
        let db = open_db(dir.path(), |_| {});
        register_standard_udfs(&db);
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(&format!(
            "CREATE TABLE t_ok (id BIGINT PRIMARY KEY, x BIGINT);
             CREATE TABLE t_bad (id BIGINT PRIMARY KEY, x BIGINT);
             INSERT INTO t_ok VALUES (1, 10);
             INSERT INTO t_bad VALUES (1, 10);
             CREATE MATERIALIZED VIEW mv_ok AS SELECT id, x FROM t_ok;
             CREATE MATERIALIZED VIEW mv_bad REFRESH ASYNC AS {view_sql};
             CREATE MATERIALIZED VIEW mv_child REFRESH ASYNC AS SELECT id, r FROM mv_bad;"
        ))
        .unwrap();
        let head = db.latest_commit_ts();
        assert!(
            db.wait_for_view_commit_ts("mv_bad", head, Some(Duration::from_secs(5)))
                .unwrap()
        );
        let (slot_bad, snap_bad) = db
            .create_view_cdc_slot_with_snapshot("slot_bad", "mv_bad")
            .unwrap();
        bad_slot_gen = slot_bad.generation;
        snap_bad.scan(|_| Ok(())).unwrap().complete().unwrap();
        db.checkpoint().unwrap();

        // Commit the failing row to `t_bad` (succeeds because `mv_bad` is ASYNC!), then remove
        // `mv_bad`'s checkpoint so reopen MUST reseed `mv_bad` and hit the exact UDF fault!
        s.execute(&format!("INSERT INTO t_bad VALUES (2, {bad_val})"))
            .unwrap();
        s.execute("INSERT INTO t_ok VALUES (2, 20)").unwrap();
        let bad_vid = db.get_view("mv_bad").unwrap().view_id();
        let _ = std::fs::remove_file(
            dir.path()
                .join("views")
                .join(format!("v_{}", bad_vid.0))
                .join("manifest.current"),
        );
    }

    // Reopen must succeed; `mv_ok` recovers cleanly; `mv_bad` & `mv_child` are durably blocked!
    {
        let db = open_db(dir.path(), |_| {});
        let mut host = SqlSession::new(Arc::clone(&db));
        assert_eq!(
            query_sorted(&mut host, "SELECT id, x FROM mv_ok"),
            vec!["[Int64(1), Int64(10)]", "[Int64(2), Int64(20)]"]
        );
        assert!(matches!(
            host.execute("SELECT * FROM mv_bad"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));
        assert!(matches!(
            host.execute("SELECT * FROM mv_child"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_child"
        ));
        assert!(matches!(
            host.execute("INSERT INTO t_bad VALUES (3, 30)"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));
        assert!(matches!(
            db.open_cdc_slot("slot_bad"),
            Err(Error::ViewBlocked { ref view, .. }) if view == "mv_bad"
        ));

        // Dependency-ordered drop + slot cleanup -> writes resume immediately!
        assert!(host.execute("DROP MATERIALIZED VIEW mv_bad").is_err());
        host.execute("DROP MATERIALIZED VIEW mv_child").unwrap();
        assert!(host.execute("DROP MATERIALIZED VIEW mv_bad").is_err());
        db.drop_cdc_slot("slot_bad", bad_slot_gen).unwrap();
        host.execute("DROP MATERIALIZED VIEW mv_bad").unwrap();
        host.execute("INSERT INTO t_bad VALUES (3, 30)").unwrap();
        host.execute(&format!("DROP FUNCTION {fn_name}")).unwrap();
    }
}

/// N8c: Inject every recovery fault separately (unavailable launcher on replay & reseed, row error,
/// crash, timeout, invalid output) and verify independent recovery of healthy siblings, durable
/// blocking, UP-11 masking, and dependency-ordered host drop.
#[test]
fn m4_n8c_recovery_fault_isolation_and_host_drop() {
    // 1. Unavailable launcher during recovery REPLAY (checkpoint exists + post-checkpoint commit!).
    verify_recovery_fault_case(
        "rec_unavail_replay",
        "reject_eq",
        "SELECT id, reject_eq(x, 99) AS r FROM t_bad",
        false,
        true,
    );
    // 2. Unavailable launcher during recovery RESEED (no checkpoint).
    verify_recovery_fault_case(
        "rec_unavail_reseed",
        "reject_eq",
        "SELECT id, reject_eq(x, 99) AS r FROM t_bad",
        true,
        true,
    );
    // 3. Row failure during recovery.
    verify_reseed_udf_fault(
        "rec_row_fail",
        "reject_eq",
        "SELECT id, reject_eq(x, 99) AS r FROM t_bad",
        99,
    );
    // 4. Worker crash during recovery.
    verify_reseed_udf_fault(
        "rec_crash",
        "crash_if",
        "SELECT id, crash_if(x, 99) AS r FROM t_bad",
        99,
    );
    // 5. Worker timeout during recovery.
    verify_reseed_udf_fault(
        "rec_timeout",
        "hang_if",
        "SELECT id, hang_if(x, 99) AS r FROM t_bad",
        99,
    );
    // 6. Invalid output during recovery.
    verify_reseed_udf_fault(
        "rec_invalid_out",
        "bad_bool_if",
        "SELECT id, bad_bool_if(x, 99) AS r FROM t_bad",
        99,
    );
}

/// N8c: Unrelated storage/checkpoint/catalog corruption MUST still prevent `Database::open`.
#[test]
fn m4_n8c_unrelated_corruption_still_fails_open() {
    // 1. Corrupt view checkpoint manifest -> ViewCheckpointCorrupt (fatal!).
    {
        let dir = TestDir::new("corrupt_cp");
        let vid = {
            let db = open_db(dir.path(), |_| {});
            register_standard_udfs(&db);
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute_batch(
                "CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT);
                 INSERT INTO t VALUES (1, 10);
                 CREATE MATERIALIZED VIEW mv AS SELECT id, gross(x, 10) AS g FROM t;",
            )
            .unwrap();
            db.checkpoint().unwrap();
            db.get_view("mv").unwrap().view_id()
        };
        let manifest = dir
            .path()
            .join("views")
            .join(format!("v_{}", vid.0))
            .join("manifest.current");
        let mut bytes = std::fs::read(&manifest).unwrap();
        bytes[0] ^= 0xFF;
        std::fs::write(&manifest, &bytes).unwrap();
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(real_launcher());
        let err = Database::open(dir.path(), cfg)
            .err()
            .expect("corrupt manifest must fail open");
        assert!(
            matches!(err, Error::ViewCheckpointCorrupt { .. }),
            "expected ViewCheckpointCorrupt, got {err:?}"
        );
    }

    // 2. Corrupt catalog page -> CorruptPage (fatal!).
    {
        let dir = TestDir::new("corrupt_cat");
        {
            let db = open_db(dir.path(), |_| {});
            register_standard_udfs(&db);
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY)").unwrap();
            db.checkpoint().unwrap();
        }
        let data_path = dir.path().join("data.pax");
        let mut data = std::fs::read(&data_path).unwrap();
        let page_size = DbConfig::default().page_size;
        // Corrupt a byte in Page 1 (Catalog page).
        data[page_size + 40] ^= 0xAA;
        std::fs::write(&data_path, &data).unwrap();
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(real_launcher());
        let err = Database::open(dir.path(), cfg)
            .err()
            .expect("corrupt catalog must fail open");
        assert!(
            matches!(err, Error::CorruptPage { .. }),
            "expected CorruptPage, got {err:?}"
        );
    }
}
