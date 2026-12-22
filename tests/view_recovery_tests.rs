//! Durable materialized views: definitions, checkpoints and recovery across reopen.
//!
//! Every comparison after a reopen is followed by further changes, including the removal of rows
//! from before the checkpoint. A view whose output was restored but whose operator state was not
//! would still pass the first comparison.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fdb::{
    ColumnDef, DataType, Database, DbConfig, Error, RowTuple, SqlResult, SqlSession, Value,
    ViewRecoveryStats, values_to_tuple,
};

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fdb_viewrec_{name}_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl std::ops::Deref for TestDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// CDC stays disabled, so everything the log holds is there because of the views.
fn config() -> DbConfig {
    let mut config = DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    config.exec.view_checkpoint_delta_bytes = 0;
    config
}

fn open(dir: &Path) -> SqlSession {
    open_with(dir, config())
}

fn open_with(dir: &Path, config: DbConfig) -> SqlSession {
    SqlSession::new(Arc::new(Database::open(dir, config).unwrap()))
}

fn close(s: SqlSession) {
    let db = Arc::clone(s.db());
    drop(s);
    assert!(
        Arc::into_inner(db).is_some(),
        "the database is still shared"
    );
}

/// What a crash right now would leave: the files as they are, with no destructor run.
fn crash_copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            crash_copy(&entry.path(), &target);
        } else if entry.file_name() != "fdb.lock" {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn bag(s: &mut SqlSession, sql: &str) -> BTreeMap<RowTuple, usize> {
    let SqlResult::Query { rows, .. } = s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    else {
        panic!("not a query: {sql}")
    };
    let mut bag = BTreeMap::new();
    for row in rows {
        *bag.entry(values_to_tuple(&row)).or_insert(0) += 1;
    }
    bag
}

/// Compare a view with its defining query at the latest commit.
fn check(s: &mut SqlSession, view: &str, sql: &str, when: &str) {
    let head = s.db().latest_commit_ts();
    assert!(
        s.db()
            .wait_for_view_commit_ts(view, head, Some(Duration::from_secs(30)))
            .unwrap_or_else(|e| panic!("{view} {when}: {e}")),
        "{view} {when}: timed out"
    );
    let saved = bag(s, &format!("SELECT * FROM {view}"));
    assert_eq!(saved, bag(s, sql), "{view} {when}: {sql}");
}

fn recovery(s: &SqlSession) -> ViewRecoveryStats {
    s.db().stats().view_recovery
}

fn durable(s: &SqlSession, view: &str) -> u64 {
    s.db().view_checkpoint_commit_ts(view).unwrap().unwrap()
}

fn assert_no_reseed(stats: ViewRecoveryStats, restored: u64) {
    assert_eq!(
        stats,
        ViewRecoveryStats {
            restored,
            replayed_frames: stats.replayed_frames,
            replayed_bytes: stats.replayed_bytes,
            replay_steps: stats.replay_steps,
            ..Default::default()
        }
    );
}

const TABLES: &str = "
    CREATE TABLE a (id INT, k INT, v BIGINT, f FLOAT64, t VARCHAR);
    CREATE TABLE b (k INT, w BIGINT);
    INSERT INTO a VALUES
        (1, 1, 10, 1.5, 'x'), (2, 1, 20, -0.0, 'y'), (3, 2, 30, 0.0, NULL),
        (4, 2, 30, 2.5, 'a string long enough to live outside the view header'),
        (5, NULL, 5, NULL, 'z'), (6, 3, 7, 1.0, ''), (6, 3, 7, 1.0, '');
    INSERT INTO b VALUES (1, 100), (1, 101), (2, 200), (NULL, 0), (4, 400);";

/// One query per stateful operator and per stateless shape.
const QUERIES: &[(&str, &str)] = &[
    ("linear", "SELECT id, v * 2 AS d, t FROM a WHERE v > 5"),
    (
        "constants",
        "SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT k FROM b",
    ),
    (
        "values_only",
        "SELECT * FROM (VALUES (1, 'p'), (2, 'q')) AS q(x, y)",
    ),
    ("empty", "SELECT id, v FROM a LIMIT 0"),
    ("distinct_rows", "SELECT DISTINCT k, v FROM a"),
    (
        "inner_join",
        "SELECT a.id, a.v, b.w FROM a JOIN b ON a.k = b.k",
    ),
    ("cross_join", "SELECT a.id, b.w FROM a CROSS JOIN b"),
    (
        "left_join",
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k",
    ),
    (
        "left_residual",
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k AND a.v * 10 > b.w",
    ),
    (
        "semi",
        "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)",
    ),
    (
        "anti",
        "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k)",
    ),
    (
        "grouped",
        "SELECT k, COUNT(*) AS n, SUM(v) AS s, AVG(f) AS m, MIN(v) AS lo, MAX(t) AS hi, \
         COUNT(DISTINCT v) AS d FROM a GROUP BY k",
    ),
    (
        "global",
        "SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS hi FROM a WHERE v > 1000",
    ),
    (
        "windowed",
        "SELECT id, k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, id, t) AS rn, \
         SUM(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s \
         FROM a",
    ),
    (
        "top",
        "SELECT id, v FROM a ORDER BY v DESC, id LIMIT 3 OFFSET 1",
    ),
    (
        "shared",
        "WITH g AS (SELECT k, SUM(v) AS s FROM a GROUP BY k) \
         SELECT x.k, y.s FROM g x JOIN g y ON x.s < y.s",
    ),
];

/// Changes after the checkpoint: new and repeated rows, updates, the last copy of a duplicate,
/// a transaction over both tables, and one rolled back.
const TAIL: &str = "
    INSERT INTO a VALUES (7, 1, 99, 3.5, 'x'), (8, 4, 1, 0.5, 'new');
    UPDATE a SET v = 31 WHERE id = 3;
    DELETE FROM a WHERE id = 6;
    BEGIN; INSERT INTO b VALUES (3, 300); DELETE FROM a WHERE id = 2; COMMIT;
    BEGIN; INSERT INTO a VALUES (1000, 1, 5000, 0.0, 'rolled back'); ROLLBACK;
    DELETE FROM b WHERE w = 101;";

/// Remove rows from before the checkpoint, extrema and join partners among them.
const RETRACT: &str = "
    DELETE FROM a WHERE id = 1;
    DELETE FROM b WHERE k = 1;
    DELETE FROM a WHERE id = 7;
    INSERT INTO b VALUES (2, 200);
    UPDATE a SET k = 2 WHERE id = 5;";

/// `tight` gives the spines so little memory that their runs go to disk while the test runs.
/// The number of groups stays small: `shared` compares every group with every other one.
fn every_operator_survives(mode: &str, replayed: bool, tight: bool) {
    let dir = TestDir::new(&format!("operators_{}_{tight}", mode.to_lowercase()));
    let views = QUERIES.len() as u64;
    let mut cfg = config();
    if tight {
        cfg.exec.spine_mem_budget_bytes = 1024;
        cfg.exec.target_batch_size = 16;
    }
    let open = |dir: &Path| open_with(dir, cfg.clone());
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    if tight {
        let a = s.db().table_id("a").unwrap();
        let mut txn = s.db().begin_txn();
        for i in 0..600 {
            txn.insert(
                a,
                vec![
                    Value::Int32(100 + i),
                    Value::Int32(100 + i % 40),
                    Value::Int64(i64::from(i * 7919 % 1009)),
                    Value::Float64(f64::from(i)),
                    Value::VarChar(format!("a value that is too long to inline {}", i % 90)),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    for (name, sql) in QUERIES {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
        ))
        .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    s.execute("INSERT INTO a VALUES (9, 2, 8, 9.0, 'before')")
        .unwrap();
    for (name, sql) in QUERIES {
        check(&mut s, name, sql, "before the checkpoint");
    }
    if tight {
        for name in ["linear", "inner_join", "grouped", "windowed", "shared"] {
            let stats = s.db().get_view(name).unwrap().spine_stats();
            assert!(stats.disk_runs > 0, "{name} did not spill: {stats:?}");
        }
    }
    s.db().checkpoint().unwrap();
    let cut = s.db().latest_commit_ts();
    for (name, _) in QUERIES {
        assert_eq!(durable(&s, name), cut, "{name}");
    }
    s.execute_batch(TAIL).unwrap();
    let head = s.db().latest_commit_ts();
    for table in ["a", "b"] {
        let id = s.db().table_id(table).unwrap();
        assert!(s.db().vacuum(id).unwrap().slots_reclaimed > 0, "{table}");
    }
    let ids: Vec<_> = QUERIES
        .iter()
        .map(|(name, _)| s.db().get_view(name).unwrap().view_id())
        .collect();
    close(s);

    for round in ["first reopen", "second reopen"] {
        let mut s = open(&dir);
        let stats = recovery(&s);
        assert_no_reseed(stats, views);
        assert_eq!(stats.replayed_frames > 0, replayed, "{round}: {stats:?}");
        assert!(s.db().latest_commit_ts() >= head, "{round}");
        for ((name, sql), id) in QUERIES.iter().zip(&ids) {
            let view = s.db().get_view(name).unwrap();
            assert_eq!(view.view_id(), *id);
            assert_eq!(view.sql_definition(), *sql);
            drop(view);
            assert_eq!(durable(&s, name), cut, "{name}: replay is not a checkpoint");
            check(&mut s, name, sql, round);
        }
        if round == "first reopen" {
            s.execute_batch(RETRACT).unwrap();
            for (name, sql) in QUERIES {
                check(&mut s, name, sql, "after retracting old rows");
            }
        }
        close(s);
    }
}

#[test]
fn every_operator_survives_a_checkpoint_and_replay_in_sync_views() {
    every_operator_survives("SYNC", true, false);
}

#[test]
fn every_operator_survives_with_spilled_spines_in_sync_views() {
    every_operator_survives("SYNC", true, true);
}

#[test]
fn every_operator_survives_with_spilled_spines_in_async_views() {
    every_operator_survives("ASYNC", false, true);
}

/// Async workers read the tail themselves, after the open.
#[test]
fn every_operator_survives_a_checkpoint_and_replay_in_async_views() {
    every_operator_survives("ASYNC", false, false);
}

/// The acceptance scenario of Phase 6B.
#[test]
fn view_checkpoint_replays_vacuumed_tail_without_base_scans() {
    let dir = TestDir::new("acceptance");
    let copy = TestDir::new("acceptance_crash");
    let join = "SELECT a.id, b.w FROM a JOIN b ON a.k = b.k";
    let sums = "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM a GROUP BY k";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW j AS {join}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sums}"))
        .unwrap();
    let cut = s.db().checkpoint_view("j").unwrap();
    assert_eq!(s.db().checkpoint_view("g").unwrap(), cut);
    let before = s.db().cdc_stats().total_batches_appended;
    s.execute_batch(TAIL).unwrap();
    let tail = s.db().cdc_stats().total_batches_appended - before;
    for table in ["a", "b"] {
        let id = s.db().table_id(table).unwrap();
        assert!(s.db().vacuum(id).unwrap().slots_reclaimed > 0);
    }
    crash_copy(&dir, &copy);
    close(s);

    let mut s = open(&copy);
    let stats = recovery(&s);
    assert_no_reseed(stats, 2);
    assert_eq!(stats.replayed_frames, tail, "only commits after {cut}");
    assert_eq!((durable(&s, "j"), durable(&s, "g")), (cut, cut));
    check(&mut s, "j", join, "after the crash");
    check(&mut s, "g", sums, "after the crash");
    s.execute_batch(RETRACT).unwrap();
    check(&mut s, "j", join, "after retractions");
    check(&mut s, "g", sums, "after retractions");
    close(s);
    let mut s = open(&copy);
    assert_no_reseed(recovery(&s), 2);
    check(&mut s, "j", join, "after the second open");
    check(&mut s, "g", sums, "after the second open");
    close(s);
}

/// CREATE and DROP are durable by themselves, without a database checkpoint, and IDs are not
/// handed out twice.
#[test]
fn view_ddl_is_durable_without_a_database_checkpoint() {
    let dir = TestDir::new("ddl");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute("CREATE MATERIALIZED VIEW \"Odd Name\"(\"The Key\", total) AS SELECT k, SUM(v) FROM a GROUP BY k")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW child AS SELECT \"The Key\" AS q FROM \"Odd Name\" WHERE total > 20")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW gone AS SELECT id FROM a")
        .unwrap();
    let gone = s.db().get_view("gone").unwrap().view_id();
    s.execute("DROP MATERIALIZED VIEW gone").unwrap();
    assert!(!dir.join(format!("views/v_{}", gone.0)).exists());
    close(s);

    let mut s = open(&dir);
    assert_eq!(s.db().list_views(), ["Odd Name", "child"]);
    let columns: Vec<_> = s
        .db()
        .get_view("Odd Name")
        .unwrap()
        .output_columns()
        .to_vec();
    assert_eq!((&*columns[0].name, &*columns[1].name), ("The Key", "total"));
    check(
        &mut s,
        "child",
        "SELECT k FROM a GROUP BY k HAVING SUM(v) > 20",
        "after reopen",
    );
    // Still a dependency, and still one namespace with tables.
    assert!(s.execute("DROP MATERIALIZED VIEW \"Odd Name\"").is_err());
    assert!(s.execute("DROP TABLE a").is_err());
    let columns = vec![ColumnDef::new("x", DataType::Int64, false)];
    assert!(s.db().create_table("child", columns.clone()).is_err());
    assert!(
        s.db()
            .create_table_with_indexes("child", columns, vec![])
            .is_err()
    );
    s.execute("CREATE MATERIALIZED VIEW gone AS SELECT v FROM a")
        .unwrap();
    assert!(s.db().get_view("gone").unwrap().view_id() > gone);
    s.execute("DROP MATERIALIZED VIEW gone").unwrap();
    s.execute("DROP MATERIALIZED VIEW child").unwrap();
    s.execute("DROP MATERIALIZED VIEW \"Odd Name\"").unwrap();
    assert_eq!(s.db().cdc_stats().min_pinned_commit_ts, None);
    close(s);

    let s = open(&dir);
    assert!(s.db().list_views().is_empty());
    assert_eq!(std::fs::read_dir(dir.join("views")).unwrap().count(), 0);
    assert_eq!(recovery(&s), ViewRecoveryStats::default());
}

/// Views over views, at unequal cuts, with one transaction reaching a child over three paths.
#[test]
fn chains_and_diamonds_recover_from_unequal_cuts() {
    let dir = TestDir::new("diamond");
    let views = [
        ("p1", "SYNC", "SELECT k, SUM(v) AS s FROM a GROUP BY k"),
        ("p2", "SYNC", "SELECT k, COUNT(*) AS n FROM b GROUP BY k"),
        (
            "c",
            "SYNC",
            "SELECT p1.k, p1.s, p2.n, b.w FROM p1 JOIN p2 ON p1.k = p2.k JOIN b ON b.k = p1.k",
        ),
        (
            "d",
            "SYNC",
            "SELECT COUNT(*) AS rows, SUM(s) AS total FROM c",
        ),
        ("over", "ASYNC", "SELECT k, s + n AS x FROM c"),
    ];
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    for (name, mode, sql) in views {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
        ))
        .unwrap();
    }
    s.execute("INSERT INTO a VALUES (20, 2, 1, 0.0, 'm')")
        .unwrap();
    // Takes `c` and `d` along. `p1` stays behind, then goes ahead together with them.
    let first = s.db().checkpoint_view("p2").unwrap();
    assert_eq!(durable(&s, "c"), first);
    assert_eq!(durable(&s, "d"), first);
    assert!(durable(&s, "p1") < first);
    s.execute("INSERT INTO b VALUES (2, 7)").unwrap();
    let second = s.db().checkpoint_view("d").unwrap();
    assert_eq!(durable(&s, "c"), first);
    assert!(second > first);
    for sql in [
        "INSERT INTO a VALUES (21, 1, 3, 0.0, 'n')",
        "BEGIN; INSERT INTO a VALUES (22, 4, 4, 0.0, 'n'); DELETE FROM b WHERE w = 100; \
         INSERT INTO b VALUES (4, 1); COMMIT",
        "DELETE FROM a WHERE k = 2",
    ] {
        s.execute_batch(sql).unwrap();
    }
    close(s);
    for round in 0..2 {
        let mut s = open(&dir);
        assert_no_reseed(recovery(&s), 5);
        for (name, _, sql) in views {
            check(&mut s, name, sql, "after reopen");
        }
        s.execute_batch(
            "BEGIN; DELETE FROM a WHERE id = 1; INSERT INTO b VALUES (1, 9); COMMIT;
             INSERT INTO a VALUES (23, 2, 2, 0.0, 'o');",
        )
        .unwrap();
        for (name, _, sql) in views {
            check(&mut s, name, sql, "after more changes");
        }
        if round == 0 {
            s.db().checkpoint().unwrap();
        }
        close(s);
    }
}

/// A view keeps the columns its definition was bound to, whatever its tables grow since.
#[test]
fn added_columns_do_not_change_a_reloaded_definition() {
    let dir = TestDir::new("add_column");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE a (k INT, v BIGINT); CREATE TABLE b (k INT, w BIGINT);
         INSERT INTO a VALUES (1, 10), (2, 20); INSERT INTO b VALUES (1, 5), (2, 6);",
    )
    .unwrap();
    s.execute("CREATE MATERIALIZED VIEW star AS SELECT * FROM a")
        .unwrap();
    // `w` becomes ambiguous once `a` has one, and the hidden row ID moves.
    s.execute("CREATE MATERIALIZED VIEW j AS SELECT v, w FROM a JOIN b ON a.k = b.k")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW agg REFRESH ASYNC AS SELECT k, SUM(v) AS s FROM a GROUP BY k",
    )
    .unwrap();
    s.execute("INSERT INTO a VALUES (2, 21)").unwrap();
    s.db().checkpoint().unwrap();
    s.execute("INSERT INTO a VALUES (1, 11)").unwrap();
    s.execute("ALTER TABLE a ADD COLUMN w BIGINT DEFAULT 77")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW wide AS SELECT * FROM a")
        .unwrap();
    s.execute("INSERT INTO a VALUES (2, 22, 1)").unwrap();
    s.execute("DELETE FROM a WHERE v = 10").unwrap();
    let expected = [
        ("star", "SELECT k, v FROM a"),
        ("j", "SELECT a.v, b.w FROM a JOIN b ON a.k = b.k"),
        ("agg", "SELECT k, SUM(v) AS s FROM a GROUP BY k"),
        ("wide", "SELECT k, v, w FROM a"),
    ];
    for (name, sql) in expected {
        check(&mut s, name, sql, "live");
    }
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 4);
    for (name, sql) in expected {
        check(&mut s, name, sql, "after reopen");
    }
    s.execute("UPDATE a SET w = 2, v = 23 WHERE v = 11")
        .unwrap();
    for (name, sql) in expected {
        check(&mut s, name, sql, "after an update");
    }
}

/// Planning must not depend on how many rows or which indexes the tables have by now.
#[test]
fn a_reloaded_plan_ignores_changed_cardinalities_and_indexes() {
    let dir = TestDir::new("stable_plan");
    let sql = "SELECT a.id, b.w, c.z FROM a JOIN b ON a.k = b.k JOIN c ON c.k = b.k AND c.z > a.id";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute_batch("CREATE TABLE c (k INT, z INT); INSERT INTO c VALUES (1, 5), (2, 9);")
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW j AS {sql}"))
        .unwrap();
    for i in 0..400 {
        s.execute(&format!("INSERT INTO c VALUES ({}, {i})", 10 + i))
            .unwrap();
    }
    s.execute("CREATE UNIQUE INDEX c_z ON c (z, k)").unwrap();
    s.execute("CREATE INDEX a_k ON a (k)").unwrap();
    s.execute("DELETE FROM b WHERE w = 100").unwrap();
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 1);
    check(&mut s, "j", sql, "after reopen");
}

/// A staged manifest is never used, whether it is whole or torn.
#[test]
fn torn_view_manifest_tmp_keeps_current() {
    let dir = TestDir::new("torn_tmp");
    let sql = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sql}"))
        .unwrap();
    let cut = s.db().checkpoint_view("g").unwrap();
    let id = s.db().get_view("g").unwrap().view_id().0;
    let views = dir.join(format!("views/v_{id}"));
    let current = std::fs::read(views.join("manifest.current")).unwrap();
    s.execute_batch(TAIL).unwrap();
    close(s);
    std::fs::write(
        views.join("manifest.900.tmp"),
        &current[..current.len() / 2],
    )
    .unwrap();
    std::fs::write(views.join("manifest.901.tmp"), &current).unwrap();
    std::fs::write(views.join("run_77.spine.tmp"), b"partial").unwrap();
    std::fs::write(views.join("run_78.spine"), b"never named by a manifest").unwrap();
    std::fs::write(views.join("notes.txt"), b"not ours").unwrap();

    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 1);
    assert_eq!(durable(&s, "g"), cut);
    check(&mut s, "g", sql, "after reopen");
    let mut left: Vec<_> = std::fs::read_dir(&views)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| !n.starts_with("run_"))
        .collect();
    left.sort();
    assert_eq!(left, ["manifest.current", "notes.txt"]);
    assert!(!views.join("run_77.spine.tmp").exists());
    assert!(!views.join("run_78.spine").exists());
    // Names of removed runs are not used again.
    s.db().checkpoint_view("g").unwrap();
    assert!(views.join("run_79.spine").exists());
}

#[test]
fn missing_first_manifest_reseeds_once() {
    let dir = TestDir::new("no_manifest");
    let sql = "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW j AS {sql}"))
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW c AS SELECT w, COUNT(*) AS n FROM j GROUP BY w")
        .unwrap();
    s.execute_batch(TAIL).unwrap();
    let id = s.db().get_view("j").unwrap().view_id().0;
    close(s);
    let manifest = dir.join(format!("views/v_{id}/manifest.current"));
    // A whole manifest under its staged name does not count either.
    std::fs::rename(&manifest, manifest.with_file_name("manifest.5.tmp")).unwrap();

    let mut s = open(&dir);
    let stats = recovery(&s);
    assert_eq!(stats.reseeded_no_checkpoint, 1);
    // The child's checkpoint is older than its parent's new state.
    assert_eq!(stats.reseeded_upstream, 1);
    assert_eq!(stats.restored, 0);
    assert_eq!(stats.base_scans, 2);
    assert!(stats.base_rows > 0);
    let child = "SELECT w, COUNT(*) AS n FROM (SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k) q GROUP BY w";
    check(&mut s, "j", sql, "after reseeding");
    check(&mut s, "c", child, "after reseeding");
    let head = s.db().latest_commit_ts();
    assert_eq!((durable(&s, "j"), durable(&s, "c")), (head, head));
    s.execute_batch(RETRACT).unwrap();
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 2);
    check(&mut s, "j", sql, "after the second open");
    check(&mut s, "c", child, "after the second open");
}

/// Small segments and a hard retention cap below what the old checkpoint needs.
#[test]
fn forced_eviction_reseeds_only_affected_views() {
    let dir = TestDir::new("eviction");
    let cfg = config();
    let old = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let new = "SELECT k, COUNT(*) AS n FROM a GROUP BY k";
    let mut s = open_with(&dir, cfg.clone());
    s.db()
        .update_cdc_config(|cdc| {
            cdc.segment_size_bytes = 4096;
            cdc.max_retention_bytes = 16 * 1024;
        })
        .unwrap();
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW old AS {old}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW new AS {new}"))
        .unwrap();
    let text = "p".repeat(500);
    for i in 0..60 {
        s.execute(&format!(
            "INSERT INTO a VALUES ({i}, {}, {i}, 0.0, '{text}')",
            i % 5
        ))
        .unwrap();
    }
    let cut = s.db().checkpoint_view("new").unwrap();
    s.execute("INSERT INTO a VALUES (99, 1, 1, 0.0, '')")
        .unwrap();
    let floor = s.db().cdc_stats().min_available_commit_ts;
    assert!(durable(&s, "old") + 1 < floor && floor <= cut + 1);
    close(s);
    let mut s = open_with(&dir, cfg.clone());
    let stats = recovery(&s);
    assert_eq!((stats.restored, stats.reseeded_missing_history), (1, 1));
    assert_eq!(stats.base_scans, 1);
    check(&mut s, "old", old, "after reseeding");
    check(&mut s, "new", new, "after replay");
    close(s);
    let mut s = open_with(&dir, cfg);
    assert_no_reseed(recovery(&s), 2);
    check(&mut s, "old", old, "after the second open");
}

/// Garbage collection may remove the segment that ends exactly at the checkpoint.
#[test]
fn a_floor_right_after_the_checkpoint_is_enough() {
    let dir = TestDir::new("floor_boundary");
    let cfg = config();
    let sql = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let mut s = open_with(&dir, cfg.clone());
    s.db()
        .update_cdc_config(|cdc| cdc.segment_size_bytes = 4096)
        .unwrap();
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sql}"))
        .unwrap();
    // Every commit fills a segment, so the next one seals it.
    let big = "p".repeat(4000);
    let insert = |s: &mut SqlSession, i: i32| {
        s.execute(&format!("INSERT INTO a VALUES ({i}, 1, {i}, 0.0, '{big}')"))
            .unwrap();
    };
    for i in 0..5 {
        insert(&mut s, i);
    }
    assert!(
        s.db().cdc_stats().segments >= 5,
        "the first checkpoint pins them"
    );
    let cut = s.db().checkpoint_view("g").unwrap();
    insert(&mut s, 5);
    insert(&mut s, 6);
    s.db().checkpoint().unwrap();
    let cut = cut + 2;
    assert_eq!(durable(&s, "g"), cut);
    insert(&mut s, 7);
    insert(&mut s, 8);
    assert_eq!(s.db().cdc_stats().min_available_commit_ts, cut + 1);
    close(s);
    let mut s = open_with(&dir, cfg);
    let stats = recovery(&s);
    assert_no_reseed(stats, 1);
    assert_eq!(stats.replayed_frames, 2);
    check(&mut s, "g", sql, "after reopen");
}

/// Damage to the current checkpoint is reported with its place, and nothing is deleted.
#[test]
fn a_damaged_checkpoint_fails_the_open_and_keeps_its_files() {
    let dir = TestDir::new("damage");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute("CREATE MATERIALIZED VIEW g AS SELECT k, SUM(v) AS s FROM a GROUP BY k")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW h AS SELECT k, MAX(v) AS s FROM a GROUP BY k")
        .unwrap();
    s.db().checkpoint().unwrap();
    let [g, h] = ["g", "h"].map(|v| {
        dir.join(format!(
            "views/v_{}",
            s.db().get_view(v).unwrap().view_id().0
        ))
    });
    close(s);
    let run = std::fs::read_dir(&g)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "spine"))
        .unwrap();
    let manifest = g.join("manifest.current");
    let listing = || {
        let mut names: Vec<_> = std::fs::read_dir(&g)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let files = listing();
    let expect = |path: &Path, bytes: Option<Vec<u8>>, reason: &str| {
        let original = std::fs::read(path).unwrap();
        match bytes {
            Some(bytes) => std::fs::write(path, bytes).unwrap(),
            None => std::fs::remove_file(path).unwrap(),
        }
        let before = listing();
        let err = Database::open(&*dir, config()).err().expect(reason);
        let Error::ViewCheckpointCorrupt { view, path: at, .. } = &err else {
            panic!("{reason}: {err:?}")
        };
        assert_eq!(view, "g");
        assert_eq!(at, path);
        assert!(err.to_string().contains(reason), "{reason}: {err}");
        assert_eq!(listing(), before);
        std::fs::write(path, original).unwrap();
    };
    let current = std::fs::read(&manifest).unwrap();
    let mut flipped = current.clone();
    flipped[40] ^= 1;
    expect(&manifest, Some(flipped), "CRC32C mismatch");
    expect(&manifest, Some(current[..20].to_vec()), "only 20 bytes");
    let mut long = current.clone();
    long.push(0);
    expect(&manifest, Some(long), "records");
    let other = std::fs::read(h.join("manifest.current")).unwrap();
    expect(&manifest, Some(other), "belongs to view ID");
    expect(&run, None, "missing");
    let bytes = std::fs::read(&run).unwrap();
    expect(
        &run,
        Some(bytes[..bytes.len() - 1].to_vec()),
        "manifest records",
    );
    let mut bad_footer = bytes.clone();
    let at = bytes.len() - 10;
    bad_footer[at] ^= 0xff;
    expect(&run, Some(bad_footer), "footer CRC32C mismatch");

    assert_eq!(listing(), files);
    let s = open(&dir);
    assert_no_reseed(recovery(&s), 2);
}

/// The saved state of one view never stands in for another definition under the same ID.
#[test]
fn a_manifest_for_another_definition_is_refused() {
    let dir = TestDir::new("swapped");
    let other = TestDir::new("swapped_other");
    for (dir, f) in [(&dir, "SUM"), (&other, "MAX")] {
        let mut s = open(dir);
        s.execute_batch(TABLES).unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW g AS SELECT k, {f}(v) AS s FROM a GROUP BY k"
        ))
        .unwrap();
        close(s);
    }
    std::fs::remove_dir_all(dir.join("views")).unwrap();
    crash_copy(&other.join("views"), &dir.join("views"));
    let err = Database::open(&*dir, config()).err().unwrap();
    assert!(err.to_string().contains("another definition"), "{err}");
}

/// A reopen after a WAL reset, where the log of changes lives in the CDC segments alone.
#[test]
fn replay_works_across_wal_truncation_and_frames_still_in_the_wal() {
    let dir = TestDir::new("wal_reset");
    let copy = TestDir::new("wal_reset_crash");
    let sql = "SELECT a.k, SUM(b.w) AS s FROM a JOIN b ON a.k = b.k GROUP BY a.k";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sql}"))
        .unwrap();
    s.execute("INSERT INTO b VALUES (2, 1)").unwrap();
    s.db().checkpoint().unwrap();
    s.execute_batch(TAIL).unwrap();
    s.execute("CREATE TABLE unrelated (x INT)").unwrap();
    s.execute("INSERT INTO unrelated VALUES (1)").unwrap();
    crash_copy(&dir, &copy);
    close(s);
    // Commits are durable in the WAL before their frames are. Lose the whole CDC tail.
    let mut segments: Vec<_> = std::fs::read_dir(copy.join("cdc"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "clog"))
        .collect();
    segments.sort();
    let last = segments.last().unwrap();
    let full = std::fs::metadata(last).unwrap().len();
    for keep in [full, full - 3, full / 2] {
        let dir = TestDir::new("wal_reset_cut");
        crash_copy(&copy, &dir);
        let name = last.file_name().unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join("cdc").join(name))
            .unwrap()
            .set_len(keep)
            .unwrap();
        let mut s = open(&dir);
        assert_no_reseed(recovery(&s), 1);
        check(&mut s, "g", sql, &format!("with {keep} of {full} bytes"));
        s.execute_batch(RETRACT).unwrap();
        check(&mut s, "g", sql, "after retractions");
    }
}

/// The background trigger, and the async view that only catches up once traffic has stopped.
#[test]
fn enough_new_changes_start_a_background_checkpoint() {
    let dir = TestDir::new("threshold");
    let mut cfg = config();
    cfg.exec.view_checkpoint_delta_bytes = 4096;
    let mut s = open_with(&dir, cfg);
    s.execute_batch(TABLES).unwrap();
    s.execute("CREATE MATERIALIZED VIEW g AS SELECT k, SUM(v) AS s FROM a GROUP BY k")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW h REFRESH ASYNC AS SELECT k, MAX(v) AS m FROM a GROUP BY k",
    )
    .unwrap();
    let start = durable(&s, "g");
    let text = "p".repeat(1000);
    for i in 0..10 {
        s.execute(&format!(
            "INSERT INTO a VALUES ({i}, 1, {i}, 0.0, '{text}')"
        ))
        .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    // A checkpoint is visible an instant before it is counted.
    while durable(&s, "g") == start
        || durable(&s, "h") == start
        || s.db().stats().view_checkpoints.published < 4
    {
        assert!(Instant::now() < deadline, "{:?}", s.db().stats());
        std::thread::sleep(Duration::from_millis(20));
    }
    let stats = s.db().stats().view_checkpoints;
    assert!(stats.published >= 4 && stats.failures == 0, "{stats:?}");
    assert_eq!(stats.last_background_error, None);
}

/// A checkpoint whose spines did not change names the same files again.
#[test]
fn unchanged_state_is_not_written_twice() {
    let dir = TestDir::new("reuse");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute("CREATE MATERIALIZED VIEW j AS SELECT a.id, b.w FROM a JOIN b ON a.k = b.k")
        .unwrap();
    let written = |s: &SqlSession| {
        let c = s.db().stats().view_checkpoints;
        (c.runs_written, c.runs_reused)
    };
    assert_eq!(written(&s), (3, 0));
    // Only the left side: no partner, so neither the right side nor the output changes.
    s.execute("INSERT INTO a VALUES (50, 50, 1, 0.0, '')")
        .unwrap();
    s.db().checkpoint_view("j").unwrap();
    assert_eq!(written(&s), (4, 2));
    s.db().checkpoint_view("j").unwrap();
    assert_eq!(written(&s), (4, 2), "nothing happened since");
    s.execute("CREATE TABLE unrelated (x INT)").unwrap();
    s.execute("INSERT INTO unrelated VALUES (1)").unwrap();
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 1);
    let cut = s.db().checkpoint_view("j").unwrap();
    assert_eq!(cut, s.db().latest_commit_ts());
    assert_eq!(written(&s), (0, 3), "restored runs are the current ones");
    s.execute("INSERT INTO b VALUES (50, 1)").unwrap();
    s.db().checkpoint_view("j").unwrap();
    assert_eq!(written(&s), (2, 4));
    close(s);
    let mut s = open(&dir);
    check(
        &mut s,
        "j",
        "SELECT a.id, b.w FROM a JOIN b ON a.k = b.k",
        "after reopen",
    );
}

/// A snapshot outlives the checkpoint files it reads from: a replacement, a DROP and the
/// database handle.
#[test]
fn a_snapshot_of_restored_runs_outlives_replacement_and_drop() {
    let dir = TestDir::new("snapshot");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    s.execute("CREATE MATERIALIZED VIEW l AS SELECT id, t FROM a")
        .unwrap();
    s.db().checkpoint().unwrap();
    close(s);
    for drop_view in [false, true] {
        let mut s = open(&dir);
        let view = s.db().get_view("l").unwrap();
        let snapshot = view.snapshot_output().unwrap();
        let views = dir.join(format!("views/v_{}", view.view_id().0));
        let rows = view.materialize_rows().unwrap().len();
        drop(view);
        s.execute("INSERT INTO a VALUES (70, 1, 1, 0.0, 'later')")
            .unwrap();
        if drop_view {
            s.execute("DROP MATERIALIZED VIEW l").unwrap();
            assert!(views.exists(), "the snapshot still reads from it");
        } else {
            s.db().checkpoint_view("l").unwrap();
        }
        close(s);
        // The files are still in use, so nobody may open the directory and sweep them.
        assert!(Database::open(&*dir, config()).is_err());
        let mut left = 0;
        let cancel = std::sync::atomic::AtomicBool::new(false);
        let mut scan = snapshot.scan_all(&cancel).unwrap();
        while let Some((batch, _)) = scan.next_batch().unwrap() {
            left += batch
                .weights
                .unwrap()
                .values()
                .iter()
                .map(|w| *w as usize)
                .sum::<usize>();
        }
        assert_eq!(left, rows);
        drop(scan);
        drop(snapshot);
        assert_eq!(views.exists(), !drop_view);
    }
    assert!(open(&dir).db().list_views().is_empty());
}

/// Commits that carry no frame for the view, and commits without any frame, still count as seen.
#[test]
fn frameless_commits_after_the_checkpoint_need_no_history() {
    let dir = TestDir::new("frameless");
    let sql = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    for (name, mode) in [("g", "SYNC"), ("h", "ASYNC")] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
        ))
        .unwrap();
    }
    // A row that comes and goes in one transaction leaves an empty delta.
    s.execute_batch(
        "BEGIN; INSERT INTO a VALUES (80, 1, 1, 0.0, ''); DELETE FROM a WHERE id = 80; COMMIT;",
    )
    .unwrap();
    s.execute("CREATE TABLE last (x INT)").unwrap();
    let head = s.db().latest_commit_ts();
    close(s);
    let mut s = open(&dir);
    assert_eq!(s.db().latest_commit_ts(), head);
    let stats = recovery(&s);
    assert_no_reseed(stats, 2);
    assert_eq!(stats.replay_steps, 0);
    check(&mut s, "g", sql, "after reopen");
    check(&mut s, "h", sql, "after reopen");
}

/// An external slot and a view share the log but not their fate.
#[test]
fn an_expired_slot_does_not_reseed_a_covered_view() {
    let dir = TestDir::new("slot_and_view");
    let cfg = config();
    let sql = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let mut s = open_with(&dir, cfg.clone());
    s.db()
        .update_cdc_config(|cdc| {
            cdc.segment_size_bytes = 4096;
            cdc.max_retention_bytes = 12 * 1024;
        })
        .unwrap();
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sql}"))
        .unwrap();
    let next = s.db().latest_commit_ts() + 1;
    s.db()
        .create_cdc_slot("outside", next, fdb::CdcSubscription::AllTables)
        .unwrap();
    let text = "p".repeat(900);
    for i in 0..40 {
        s.execute(&format!(
            "INSERT INTO a VALUES ({i}, 1, {i}, 0.0, '{text}')"
        ))
        .unwrap();
        if i == 35 {
            s.db().checkpoint_view("g").unwrap();
        }
    }
    close(s);
    let mut s = open_with(&dir, cfg);
    assert_no_reseed(recovery(&s), 1);
    check(&mut s, "g", sql, "after reopen");
    let expired = s
        .db()
        .open_cdc_slot("outside")
        .and_then(|mut slot| slot.next_event().map(|_| ()));
    assert!(
        matches!(expired, Err(Error::CdcSlotExpired { .. })),
        "{expired:?}"
    );
}

/// A catalog without room for the view refuses it and keeps nothing.
#[test]
fn a_full_catalog_page_rejects_the_view_without_a_trace() {
    let dir = TestDir::new("page_full");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    let padding = "p".repeat(9000);
    let err = s
        .execute(&format!(
            "CREATE MATERIALIZED VIEW big AS SELECT v AS x FROM a WHERE t <> '{padding}'"
        ))
        .unwrap_err();
    assert!(matches!(err, Error::PageFull { .. }), "{err:?}");
    assert!(s.db().list_views().is_empty());
    assert_eq!(s.db().cdc_stats().min_pinned_commit_ts, None);
    s.execute("CREATE MATERIALIZED VIEW small AS SELECT v AS x FROM a")
        .unwrap();
    close(s);
    let mut s = open(&dir);
    assert_eq!(s.db().list_views(), ["small"]);
    check(&mut s, "small", "SELECT v FROM a", "after reopen");
}

#[test]
fn checkpoint_view_reports_a_view_it_cannot_save() {
    let dir = TestDir::new("errors");
    let mut s = open(&dir);
    s.execute_batch("CREATE TABLE o (k INT, x BIGINT);")
        .unwrap();
    let missing = s.db().checkpoint_view("nope").unwrap_err();
    assert!(missing.to_string().contains("not found"), "{missing}");
    s.execute("INSERT INTO o VALUES (1, 9223372036854775807)")
        .unwrap();
    s.execute(
        "CREATE MATERIALIZED VIEW sums REFRESH ASYNC AS SELECT k, SUM(x) AS s FROM o GROUP BY k",
    )
    .unwrap();
    s.execute("INSERT INTO o VALUES (1, 1)").unwrap();
    let head = s.db().latest_commit_ts();
    s.db()
        .wait_for_view_commit_ts("sums", head, Some(Duration::from_secs(10)))
        .unwrap_err();
    let err = s.db().checkpoint_view("sums").unwrap_err();
    assert!(err.to_string().contains("overflow"), "{err}");
    // It keeps its checkpoint and history, and does not stop the database checkpoint.
    let cut = durable(&s, "sums");
    s.db().checkpoint().unwrap();
    assert_eq!(s.db().cdc_stats().min_pinned_commit_ts, Some(cut));
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 1);
    assert!(
        s.db()
            .wait_for_view_commit_ts("sums", head, Some(Duration::from_secs(10)))
            .is_err(),
        "the same change fails again"
    );
    s.execute("DROP MATERIALIZED VIEW sums").unwrap();
}

/// Commits, checkpoints and view DDL until the parent kills the process.
#[test]
#[ignore = "child process of a_killed_process_leaves_recoverable_views"]
fn crash_child() {
    let Some(dir) = std::env::var_os("FDB_VIEW_CRASH_DIR") else {
        return;
    };
    let mut cfg = config();
    cfg.exec.view_checkpoint_delta_bytes = 4096;
    let mut s = open_with(Path::new(&dir), cfg);
    s.db()
        .update_cdc_config(|cdc| cdc.segment_size_bytes = 8192)
        .unwrap();
    println!("ready");
    for i in 0.. {
        s.execute(&format!(
            "INSERT INTO a VALUES ({i}, {}, {i}, 0.5, 'row {i}')",
            i % 7
        ))
        .unwrap();
        match i % 8 {
            1 => s.execute(&format!("DELETE FROM a WHERE v = {}", i / 2)),
            3 => s.execute(&format!("INSERT INTO b VALUES ({}, {i})", i % 7)),
            5 => s.execute("CREATE MATERIALIZED VIEW temp AS SELECT k FROM g"),
            7 => s.execute("DROP MATERIALIZED VIEW temp"),
            _ => continue,
        }
        .unwrap();
        match i % 12 {
            2 => drop(s.db().checkpoint().unwrap()),
            4 => drop(s.db().checkpoint_view("g").unwrap()),
            9 => drop(s.db().checkpoint_view("h").unwrap()),
            _ => {}
        }
        if s.db().get_view("temp").is_some() && i % 8 == 7 {
            unreachable!();
        }
    }
}

/// Kill a busy process at arbitrary points, over and over on the same directory.
#[test]
fn a_killed_process_leaves_recoverable_views() {
    use std::io::{BufRead, BufReader};
    let dir = TestDir::new("killed");
    let views = [
        (
            "g",
            "SYNC",
            "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM a GROUP BY k",
        ),
        (
            "over",
            "SYNC",
            "SELECT g.k, g.s, b.w FROM g JOIN b ON g.k = b.k",
        ),
        (
            "h",
            "ASYNC",
            "SELECT k, MAX(v) AS m, COUNT(DISTINCT v) AS d FROM a GROUP BY k",
        ),
    ];
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    for (name, mode, sql) in views {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
        ))
        .unwrap();
    }
    close(s);
    let mut replayed = 0;
    for round in 0..12u64 {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash_child", "--ignored", "--nocapture"])
            .env("FDB_VIEW_CRASH_DIR", &*dir)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(
            lines.any(|line| line.unwrap().contains("ready")),
            "the child did not start in round {round}"
        );
        std::thread::sleep(Duration::from_millis(40 + round * 37 % 250));
        assert!(
            child.try_wait().unwrap().is_none(),
            "the child stopped by itself"
        );
        child.kill().unwrap();
        child.wait().unwrap();

        let mut s = open(&dir);
        let stats = recovery(&s);
        assert_eq!(stats.base_scans, 0, "round {round}: {stats:?}");
        replayed += stats.replayed_frames;
        for (name, _, sql) in views {
            check(&mut s, name, sql, &format!("after kill {round}"));
        }
        if s.db().get_view("temp").is_some() {
            check(&mut s, "temp", "SELECT DISTINCT k FROM a", "after a kill");
            s.execute("DROP MATERIALIZED VIEW temp").unwrap();
        }
        s.execute("DELETE FROM a WHERE v < 3").unwrap();
        for (name, _, sql) in views {
            check(&mut s, name, sql, "after further changes");
        }
        close(s);
    }
    assert!(replayed > 0, "no kill left a tail to replay");
}

/// Opening a database whose views are up to date reads file metadata only, and none of the
/// saved state stays in memory.
#[test]
fn a_clean_restore_decodes_no_saved_rows() {
    let dir = TestDir::new("lazy");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    for (name, sql) in QUERIES {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
            .unwrap();
    }
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), QUERIES.len() as u64);
    assert_eq!(recovery(&s).replayed_frames, 0);
    assert_eq!(s.db().run_fd_pool().stats().blocks_decoded, 0);
    for (name, _) in QUERIES {
        let stats = s.db().get_view(name).unwrap().spine_stats();
        assert_eq!(stats.mem_runs, 0, "{name}");
    }
    check(&mut s, "grouped", QUERIES[11].1, "after reopen");
    assert!(s.db().run_fd_pool().stats().blocks_decoded > 0);
}

/// A subscription opened after a reopen starts there. Replayed changes are not sent again.
#[test]
fn subscriptions_after_a_reopen_see_only_new_changes() {
    let dir = TestDir::new("subscribe");
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    for mode in ["SYNC", "ASYNC"] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {mode}_v REFRESH {mode} AS SELECT k, SUM(v) AS s FROM a GROUP BY k"
        ))
        .unwrap();
    }
    s.execute_batch(TAIL).unwrap();
    close(s);
    let mut s = open(&dir);
    for view in s.db().list_views() {
        let head = s.db().latest_commit_ts();
        s.db().wait_for_view_commit_ts(&view, head, None).unwrap();
        let mut reader = s.db().open_view_cdc_reader(&view).unwrap();
        assert!(reader.next_batch().unwrap().is_none(), "{view}");
        s.execute("INSERT INTO a VALUES (90, 1, 1, 0.0, '')")
            .unwrap();
        let head = s.db().latest_commit_ts();
        s.db().wait_for_view_commit_ts(&view, head, None).unwrap();
        assert_eq!(reader.next_batch().unwrap().unwrap().commit_ts, head);
        assert!(reader.next_batch().unwrap().is_none(), "{view}");
    }
}

/// Two overlapping scoped slots and two views over the same tables. Each resumes from its own
/// position, and the history of whichever is furthest behind stays.
#[test]
fn scoped_slots_and_views_resume_independently() {
    use fdb::{CdcEntry, CdcReadEvent, CdcSubscription, CdcTableSubscription};
    let dir = TestDir::new("scoped_slots");
    let sums = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let views = [
        ("all_rows", "SYNC", "SELECT id, k, v FROM a"),
        ("sums", "ASYNC", sums),
    ];
    let mut s = open(&dir);
    s.execute_batch(TABLES).unwrap();
    let a = s.db().table_id("a").unwrap();
    let next = s.db().latest_commit_ts() + 1;
    let predicates = [("low", "k <= 2"), ("high", "k >= 2")];
    for (slot, predicate) in predicates {
        let scope = CdcSubscription::Tables(vec![CdcTableSubscription {
            table_id: a,
            predicate: Some(predicate.into()),
        }]);
        s.db().create_cdc_slot(slot, next, scope).unwrap();
    }
    for (name, mode, sql) in views {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
        ))
        .unwrap();
    }
    let read = |s: &SqlSession, slot: &str| {
        let mut reader = s.db().open_cdc_slot(slot).unwrap();
        let mut rows = Vec::new();
        while let Some(event) = reader.next_event().unwrap() {
            let CdcReadEvent::Batch(batch) = event else {
                continue;
            };
            for entry in batch.entries {
                if let CdcEntry::ZSetDelta { delta, .. } = entry {
                    rows.push((
                        batch.commit_ts,
                        delta.weights.unwrap().values().iter().sum::<i64>(),
                    ));
                }
            }
        }
        (rows, reader)
    };
    // Leaves the scope of one slot and enters the other's, then a row in neither scope.
    s.execute("UPDATE a SET k = 3 WHERE id = 1").unwrap();
    let crossing = s.db().latest_commit_ts();
    let (low, reader) = read(&s, "low");
    assert_eq!(low, [(crossing, -1)]);
    reader.ack(crossing).unwrap();
    drop(reader);
    for (name, ..) in views {
        s.db()
            .wait_for_view_commit_ts(name, crossing, None)
            .unwrap();
    }
    s.db().checkpoint().unwrap();
    s.execute("UPDATE a SET v = 6 WHERE id = 5").unwrap();
    assert_eq!(
        s.db().cdc_stats().min_pinned_commit_ts,
        Some(next - 1),
        "the slot that never acknowledged anything is furthest behind"
    );
    close(s);

    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 2);
    for (name, _, sql) in views {
        check(&mut s, name, sql, "after reopen");
    }
    assert_eq!(read(&s, "low").0, []);
    let (high, reader) = read(&s, "high");
    assert_eq!(high, [(crossing, 1)]);
    reader.ack(s.db().latest_commit_ts()).unwrap();
    drop(reader);
    // A view's progress never acknowledges a slot, and the other way around.
    assert_eq!(s.db().cdc_stats().min_pinned_commit_ts, Some(crossing));
}

/// What a restart costs: `cargo test --locked --release --test view_recovery_tests
/// restart_costs -- --ignored --nocapture`.
#[test]
#[ignore = "timing sample"]
fn restart_costs() {
    const VIEWS: [(&str, &str); 2] = [
        ("j", "SELECT a.id, b.w FROM a JOIN b ON a.k = b.k"),
        (
            "g",
            "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM a GROUP BY k",
        ),
    ];
    const GROUPS: i32 = 2000;
    let load = |s: &SqlSession, from: i32, rows: i32, per_txn: i32| {
        let a = s.db().table_id("a").unwrap();
        let mut at = from;
        while at < from + rows {
            let mut txn = s.db().begin_txn();
            for i in at..(at + per_txn).min(from + rows) {
                txn.insert(
                    a,
                    vec![
                        Value::Int32(i),
                        Value::Int32(i % GROUPS),
                        Value::Int64(i64::from(i)),
                    ],
                )
                .unwrap();
            }
            txn.commit().unwrap();
            at += per_txn;
        }
    };
    println!(
        "| base rows | tail commits | open | open w/o views | restored | reseeded | frames | CDC bytes | steps | scanned rows | blocks decoded | peak memory | checkpoint bytes |"
    );
    for (base, tail) in [
        (20_000, 0),
        (200_000, 0),
        (200_000, 100),
        (200_000, 1000),
        (20_000, 1000),
    ] {
        let dir = TestDir::new("costs");
        let s = {
            let mut s = open(&dir);
            s.execute_batch(
                "CREATE TABLE a (id INT, k INT, v BIGINT); CREATE TABLE b (k INT, w BIGINT);",
            )
            .unwrap();
            let b = s.db().table_id("b").unwrap();
            let mut txn = s.db().begin_txn();
            for k in 0..GROUPS {
                txn.insert(b, vec![Value::Int32(k), Value::Int64(i64::from(k) * 10)])
                    .unwrap();
            }
            txn.commit().unwrap();
            load(&s, 0, base, 10_000);
            s
        };
        s.db().checkpoint().unwrap();
        close(s);
        let time = |expect_restored: u64| {
            let mut times = Vec::new();
            for _ in 0..5 {
                let start = Instant::now();
                let s = open(&dir);
                times.push(start.elapsed());
                assert_eq!(recovery(&s).restored, expect_restored);
                close(s);
            }
            times.sort();
            times[2]
        };
        let plain = time(0);
        let mut s = open(&dir);
        for (name, sql) in VIEWS {
            s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
                .unwrap();
        }
        let bytes = s.db().stats().view_checkpoints.bytes_written;
        s.db().checkpoint().unwrap();
        load(&s, base, tail * 10, 10);
        close(s);
        let restored = time(2);
        let row = |s: &SqlSession, open: Duration, bytes: u64| {
            let r = recovery(s);
            let reseeded = r.reseeded_no_checkpoint;
            println!(
                "| {base} | {tail} | {:.1} ms | {:.1} ms | {} | {reseeded} | {} | {} | {} | {} | {} | {} | {bytes} |",
                open.as_secs_f64() * 1e3,
                plain.as_secs_f64() * 1e3,
                r.restored,
                r.replayed_frames,
                r.replayed_bytes,
                r.replay_steps,
                r.base_rows,
                s.db().run_fd_pool().stats().blocks_decoded,
                s.db().memory_manager().peak_bytes(),
            );
        };
        let s = open(&dir);
        row(&s, restored, bytes);
        let views: Vec<_> = VIEWS
            .iter()
            .map(|(v, _)| s.db().get_view(v).unwrap().view_id().0)
            .collect();
        close(s);
        // The same database with its checkpoints gone.
        for id in views {
            std::fs::remove_file(dir.join(format!("views/v_{id}/manifest.current"))).unwrap();
        }
        let start = Instant::now();
        let s = open(&dir);
        let reseeded = start.elapsed();
        assert_eq!(recovery(&s).restored, 0);
        row(&s, reseeded, s.db().stats().view_checkpoints.bytes_written);
        close(s);
        if tail == 0 {
            // Every reopen leaves the spines on disk, where a lookup decodes whole blocks.
            let s = open(&dir);
            let mut times = Vec::new();
            for i in 0..200 {
                let mut txn = s.db().begin_txn();
                let a = s.db().table_id("a").unwrap();
                for k in 0..10 {
                    let id = base + i * 10 + k;
                    txn.insert(
                        a,
                        vec![Value::Int32(id), Value::Int32(id % GROUPS), Value::Int64(1)],
                    )
                    .unwrap();
                }
                let start = Instant::now();
                txn.commit().unwrap();
                times.push(start.elapsed());
            }
            times.sort();
            println!(
                "commits of 10 rows after a restart, {base} base rows: p50 {:.2} ms, {} blocks decoded",
                times[100].as_secs_f64() * 1e3,
                s.db().run_fd_pool().stats().blocks_decoded,
            );
            close(s);
        }
    }
}

/// What checkpoints cost the commits next to them.
#[test]
#[ignore = "timing sample"]
fn commit_latency_during_checkpoints() {
    println!("| checkpoints | commits | p50 | p99 | max | published |");
    for threshold in [0, 64 * 1024, 64 * 1024 * 1024] {
        let dir = TestDir::new("latency");
        let mut cfg = config();
        cfg.exec.view_checkpoint_delta_bytes = threshold;
        let mut s = open_with(&dir, cfg);
        s.execute_batch(TABLES).unwrap();
        let a = s.db().table_id("a").unwrap();
        let row = |i: i32| {
            vec![
                Value::Int32(i),
                Value::Int32(i % 5000),
                Value::Int64(i64::from(i)),
                Value::Float64(0.5),
                Value::VarChar(format!("row number {i} of the sample")),
            ]
        };
        let mut txn = s.db().begin_txn();
        for i in 0..100_000 {
            txn.insert(a, row(i)).unwrap();
        }
        txn.commit().unwrap();
        s.execute(
            "CREATE MATERIALIZED VIEW g AS SELECT k, SUM(v) AS s, MAX(t) AS m FROM a GROUP BY k",
        )
        .unwrap();
        s.execute("CREATE MATERIALIZED VIEW j AS SELECT a.id, b.w FROM a JOIN b ON a.k = b.k")
            .unwrap();
        let before = s.db().stats().view_checkpoints.published;
        let mut times = Vec::new();
        let end = Instant::now() + Duration::from_secs(6);
        for i in 0.. {
            if Instant::now() > end {
                break;
            }
            let mut txn = s.db().begin_txn();
            for k in 0..10 {
                txn.insert(a, row(100_000 + i * 10 + k)).unwrap();
            }
            let start = Instant::now();
            txn.commit().unwrap();
            times.push(start.elapsed());
        }
        times.sort();
        let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
        println!(
            "| {threshold} | {} | {:.3} ms | {:.3} ms | {:.3} ms | {} |",
            times.len(),
            at(0.5),
            at(0.99),
            at(1.0),
            s.db().stats().view_checkpoints.published - before,
        );
        assert_eq!(s.db().stats().view_checkpoints.failures, 0);
    }
}

/// An open that lacks memory for the replay says so. It neither scans the tables instead nor
/// gives up the checkpoint, and the next open with enough memory uses it. Spill files live
/// elsewhere meanwhile, so nothing may depend on renaming across the two directories.
#[test]
fn an_open_without_memory_for_the_replay_changes_nothing() {
    let dir = TestDir::new("no_memory");
    let spill = TestDir::new("no_memory_spill");
    std::fs::create_dir_all(&*spill).unwrap();
    let sql = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
    let mut cfg = config();
    cfg.exec.spill_dir = Some(spill.to_path_buf());
    let mut s = open_with(&dir, cfg.clone());
    s.execute_batch(TABLES).unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW g AS {sql}"))
        .unwrap();
    let cut = s.db().checkpoint_view("g").unwrap();
    let a = s.db().table_id("a").unwrap();
    let mut txn = s.db().begin_txn();
    for i in 0..20_000 {
        let row = [Value::Int32(i), Value::Int32(i % 50), Value::Int64(1)];
        let rest = [Value::Null, Value::VarChar("p".repeat(40))];
        txn.insert(a, row.into_iter().chain(rest).collect())
            .unwrap();
    }
    txn.commit().unwrap();
    close(s);

    let mut small = cfg.clone();
    small.exec.memory_limit_bytes = 512 * 1024;
    for _ in 0..2 {
        let err = Database::open(&*dir, small.clone()).err().unwrap();
        assert!(matches!(err, Error::MemoryLimitExceeded { .. }), "{err:?}");
    }
    let mut s = open_with(&dir, cfg);
    assert_no_reseed(recovery(&s), 1);
    assert_eq!(durable(&s, "g"), cut);
    check(&mut s, "g", sql, "after the failed opens");
}

/// P6D.6 Gate: Per-table view recovery isolation and constant-view recovery without base CDC.
///
/// Missing/expired CDC history on `b` reseeds ONLY views depending on `b`, leaving views depending
/// solely on `a` restored without a base scan (`base_scans == 1`). Meanwhile, a constant view
/// (`SELECT 1`) never triggers base-table CDC recording and recovers cleanly across restart.
#[test]
fn phase6d_per_table_view_recovery_isolation_and_constant_view() {
    let dir = TestDir::new("p6d_per_table_recovery");
    let cfg = config();

    let (a_id, b_id) = {
        let mut s = open_with(&dir, cfg.clone());
        s.execute_batch(
            "CREATE TABLE a (id BIGINT NOT NULL, pad VARCHAR NOT NULL);
             CREATE TABLE b (id BIGINT NOT NULL, pad VARCHAR NOT NULL);
             INSERT INTO a VALUES (1, 'a1');
             INSERT INTO b VALUES (1, 'b1');
             CREATE MATERIALIZED VIEW v_const AS SELECT 1 AS k;
             CREATE MATERIALIZED VIEW v_a AS SELECT id FROM a;
             CREATE MATERIALIZED VIEW v_b AS SELECT id FROM b;",
        )
        .unwrap();
        let a_id = s.db().table_id("a").unwrap();
        let b_id = s.db().table_id("b").unwrap();

        // Configure small segments and a tight per-table byte cap ONLY on `b` so `b`'s history
        // expires while `a`'s history stays intact!
        s.db()
            .update_cdc_config(|c| {
                c.segment_size_bytes = 512;
                c.max_retention_bytes = 4 * 1024 * 1024;
            })
            .unwrap();
        s.db()
            .set_table_cdc_retention(
                b_id,
                Some(fdb::CdcRetentionOverride {
                    min_retention_secs: None,
                    max_retention_secs: None,
                    max_retention_bytes: Some(512),
                }),
            )
            .unwrap();

        // Checkpoint all three views at the same cut.
        s.db().checkpoint_view("v_const").unwrap();
        s.db().checkpoint_view("v_a").unwrap();
        s.db().checkpoint_view("v_b").unwrap();

        // Write one commit on `a` (stays well within `a`'s 4 MiB default) and many wide commits
        // on `b` (exceeding `b`'s 512-byte cap so segment rotation evicts `b`'s post-checkpoint
        // history while `v_a` and `v_b` remain at their earlier checkpoints).
        s.execute("INSERT INTO a VALUES (2, 'a2')").unwrap();
        for i in 2..14i64 {
            let mut tx = s.db().begin_txn();
            tx.insert(b_id, vec![Value::Int64(i), Value::VarChar("b".repeat(300))])
                .unwrap();
            tx.commit().unwrap();
        }
        // Do not call `db.checkpoint()` here — that would advance `v_b`'s checkpoint to head.
        // Instead verify `b`'s history floor has already moved past `v_b`'s checkpoint while
        // `a`'s history remains intact.
        close(s);
        (a_id, b_id)
    };

    let mut s = open_with(&dir, cfg.clone());
    let rec = recovery(&s);
    assert_eq!(
        rec.base_scans, 1,
        "only v_b (whose table b expired) may reseed; v_a and v_const must not rescan: {rec:?}"
    );
    assert_eq!(
        rec.reseeded_missing_history, 1,
        "exactly v_b reseeded due to missing history: {rec:?}"
    );
    assert_eq!(
        rec.restored, 2,
        "v_const and v_a restored from checkpoint: {rec:?}"
    );
    check(&mut s, "v_const", "SELECT 1 AS k", "reopened");
    check(&mut s, "v_a", "SELECT id FROM a", "reopened");
    check(&mut s, "v_b", "SELECT id FROM b", "reopened");

    // Dropping v_a and v_b leaves ONLY v_const -> base-table CDC must be completely disabled!
    s.execute("DROP MATERIALIZED VIEW v_a").unwrap();
    s.execute("DROP MATERIALIZED VIEW v_b").unwrap();
    assert_eq!(s.db().cdc_recording_scope(), fdb::CdcRecordingScope::None);
    let before = s.db().cdc_stats().total_batches_appended;
    s.execute("INSERT INTO a VALUES (99, 'after')").unwrap();
    assert_eq!(s.db().cdc_stats().total_batches_appended, before);
    close(s);

    // Reopening with only the constant view succeeds with zero base CDC and zero reseeds.
    let mut s = open_with(&dir, cfg);
    assert_eq!(s.db().cdc_recording_scope(), fdb::CdcRecordingScope::None);
    check(&mut s, "v_const", "SELECT 1 AS k", "constant-only reopen");
    assert!(a_id.0 > 0 && b_id.0 > 0);
    close(s);
}

#[test]
fn p7_5_recursive_view_checkpoint_reopen_cyclic_retraction_and_cdc_slot() {
    let dir = TestDir::new("p7_5_recursive_recovery");
    let reach_sql = "WITH RECURSIVE reach(node) AS (
            SELECT id FROM roots
            UNION
            SELECT e.dst FROM reach r JOIN edges e ON e.src = r.node
        ) SELECT node FROM reach";
    let diamond_sql = "WITH RECURSIVE paths(node) AS (
            SELECT id FROM d_roots
            UNION ALL
            SELECT e.dst FROM paths p JOIN d_edges e ON e.src = p.node
        ) SELECT node FROM paths";

    {
        let mut s = open(&dir);
        s.execute_batch(
            "CREATE TABLE roots (id BIGINT);
             CREATE TABLE edges (src BIGINT, dst BIGINT);
             CREATE TABLE d_roots (id BIGINT);
             CREATE TABLE d_edges (src BIGINT, dst BIGINT);
             INSERT INTO roots VALUES (1);
             INSERT INTO edges VALUES (1, 2), (2, 3), (3, 2);
             INSERT INTO d_roots VALUES (1);
             INSERT INTO d_edges VALUES (1, 2), (1, 3), (2, 4), (3, 4);",
        )
        .unwrap();

        s.execute(&format!(
            "CREATE MATERIALIZED VIEW v_reach_sync REFRESH SYNC AS {reach_sql}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW v_reach_async REFRESH ASYNC AS {reach_sql}"
        ))
        .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW v_diamond_sync REFRESH SYNC AS {diamond_sql}"
        ))
        .unwrap();

        // Register a durable view CDC slot on v_reach_sync before any mutations.
        let (_, snap) = s
            .db()
            .create_view_cdc_slot_with_snapshot("slot_rec", "v_reach_sync")
            .unwrap();
        snap.scan(|_| Ok(())).unwrap().complete().unwrap();

        // Move cycle entry from 1->2 to 1->3 (so 2 is admitted from suppressed round 2,
        // and 3 has a suppressed candidate at round 3).
        s.execute("INSERT INTO edges VALUES (1, 3)").unwrap();
        s.execute("DELETE FROM edges WHERE src = 1 AND dst = 2")
            .unwrap();
        check(&mut s, "v_reach_sync", reach_sql, "before checkpoint");
        check(&mut s, "v_reach_async", reach_sql, "before checkpoint");
        check(&mut s, "v_diamond_sync", diamond_sql, "before checkpoint");

        // Checkpoint all three views at this cyclic suppressed-count state!
        s.db().checkpoint_view("v_reach_sync").unwrap();
        s.db().checkpoint_view("v_reach_async").unwrap();
        s.db().checkpoint_view("v_diamond_sync").unwrap();

        // Post-checkpoint covered suffix: extend cycle with 3->4, 4->3 and add shortcut 1->4.
        s.execute("INSERT INTO edges VALUES (3, 4), (4, 3)")
            .unwrap();
        s.execute("INSERT INTO edges VALUES (1, 4)").unwrap();
        s.execute("DELETE FROM d_edges WHERE src = 2 AND dst = 4")
            .unwrap();

        check(&mut s, "v_reach_sync", reach_sql, "before close");
        check(&mut s, "v_reach_async", reach_sql, "before close");
        check(&mut s, "v_diamond_sync", diamond_sql, "before close");
        close(s);
    }

    // Reopen and verify zero seed scans on the covered suffix!
    let mut s = open(&dir);
    let rec = recovery(&s);
    assert_no_reseed(rec, 3);
    assert_eq!(rec.base_scans, 0, "covered suffix must not reseed: {rec:?}");

    check(
        &mut s,
        "v_reach_sync",
        reach_sql,
        "immediately after reopen",
    );
    check(
        &mut s,
        "v_reach_async",
        reach_sql,
        "immediately after reopen",
    );
    check(
        &mut s,
        "v_diamond_sync",
        diamond_sql,
        "immediately after reopen",
    );

    // CRITICAL GATE CHECK: Delete the ONLY live supports (1->4 and 1->3) for the previously
    // cyclic component {2, 3, 4} AFTER reopen. Nothing in {2, 3, 4} may survive via stale counts!
    s.execute("DELETE FROM edges WHERE src = 1 AND dst = 4")
        .unwrap();
    check(&mut s, "v_reach_sync", reach_sql, "after deleting 1->4");
    check(&mut s, "v_reach_async", reach_sql, "after deleting 1->4");

    s.execute("DELETE FROM edges WHERE src = 1 AND dst = 3")
        .unwrap();
    check(&mut s, "v_reach_sync", reach_sql, "after deleting 1->3");
    check(&mut s, "v_reach_async", reach_sql, "after deleting 1->3");
    assert_eq!(
        bag(&mut s, "SELECT node FROM v_reach_sync"),
        BTreeMap::from([(values_to_tuple(&[Value::Int64(1)]), 1)]),
        "cyclic component {{2, 3, 4}} must vanish completely after removing sole support post-reopen"
    );

    // Also mutate the UNION ALL diamond view after reopen.
    s.execute("DELETE FROM d_edges WHERE src = 3 AND dst = 4")
        .unwrap();
    check(
        &mut s,
        "v_diamond_sync",
        diamond_sql,
        "after reopen delete 3->4",
    );

    // Verify durable view CDC slot replay across the checkpoint + reopen + post-reopen commits.
    let mut reader = s.db().open_cdc_slot("slot_rec").unwrap();
    let head_ts = s.db().latest_commit_ts();
    let mut batches = Vec::new();
    let mut saw_progress = false;
    let mut last_ts = 0u64;
    while last_ts < head_ts {
        let ev = reader
            .next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
            .expect("expected durable view CDC event before head");
        match ev {
            fdb::CdcReadEvent::Progress { through_commit_ts } => {
                saw_progress = true;
                last_ts = through_commit_ts;
            }
            fdb::CdcReadEvent::Batch(b) => {
                last_ts = b.commit_ts;
                let [fdb::CdcEntry::ViewZSetDelta { delta, .. }] = b.entries.as_slice() else {
                    panic!("expected ViewZSetDelta");
                };
                let cancel = std::sync::atomic::AtomicBool::new(false);
                let mut iter = delta.scan_all(&cancel).unwrap();
                let mut rows = BTreeMap::new();
                while let Some(eb) = iter.next_payload_batch().unwrap() {
                    let col = eb
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap();
                    let ws = eb.weights_slice().unwrap();
                    for (i, &weight) in ws.iter().enumerate() {
                        *rows.entry(col.value(i)).or_insert(0i64) += weight;
                    }
                }
                batches.push(rows);
            }
        }
    }
    assert!(
        saw_progress,
        "expected Progress events for zero-delta commits"
    );
    // Exactly two non-empty deltas on v_reach_sync:
    //  1. +{4: +1} when 3->4, 4->3 were added post-checkpoint
    //  2. -{2: -1, 3: -1, 4: -1} when sole remaining bridge 1->3 was deleted post-reopen
    assert_eq!(
        batches,
        vec![
            BTreeMap::from([(4, 1)]),
            BTreeMap::from([(2, -1), (3, -1), (4, -1)]),
        ]
    );
    close(s);
}

#[test]
fn event_time_cuts_preserve_outputs_and_enforce_both_signs_after_reopen() {
    const F: i64 = 720000000;
    let queries = [
        (
            "av",
            "SELECT l.id,r.id AS rid FROM trades l ASOF JOIN quotes r MATCH_CONDITION (l.ts>=r.ts) ON l.k=r.k",
        ),
        (
            "bv",
            "SELECT l.id,r.id AS rid,l.ts-r.ts AS age_us FROM trades l JOIN quotes r ON l.k=r.k AND r.ts>=l.ts-INTERVAL '2 minutes' AND r.ts<=l.ts",
        ),
        (
            "wv",
            "SELECT id,SUM(id) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN INTERVAL '2 minutes' PRECEDING AND INTERVAL '1 minute' FOLLOWING) AS qty FROM trades",
        ),
        (
            "eager",
            "SELECT l.id,r.id AS rid FROM trades l JOIN quotes r ON l.k=r.k AND r.ts BETWEEN l.ts-INTERVAL '2 minutes' AND l.ts+INTERVAL '1 minute'",
        ),
    ];
    for mode in ["SYNC", "ASYNC"] {
        for checkpoint_first in [true, false] {
            let dir = TestDir::new("event_cut");
            let mut generations = BTreeMap::new();
            let mut s = open(&dir);
            s.execute_batch("CREATE TABLE trades (id BIGINT,k VARCHAR,ts TIMESTAMP NOT NULL);
                CREATE TABLE quotes (id BIGINT,k VARCHAR,ts TIMESTAMP NOT NULL);
                INSERT INTO trades VALUES (8,'A',CAST(480000000 AS TIMESTAMP)),(9,'A',CAST(540000000 AS TIMESTAMP)),(11,'A',CAST(660000000 AS TIMESTAMP)),(12,'A',CAST(720000000 AS TIMESTAMP)),(12,'A',CAST(720000000 AS TIMESTAMP));
                INSERT INTO quotes VALUES (108,'A',CAST(480000000 AS TIMESTAMP)),(110,'A',CAST(600000000 AS TIMESTAMP)),(111,'A',CAST(600000000 AS TIMESTAMP)),(111,'A',CAST(600000000 AS TIMESTAMP)),(113,'A',CAST(780000000 AS TIMESTAMP));").unwrap();
            for (v, q) in queries {
                s.execute(&format!(
                    "CREATE MATERIALIZED VIEW {v} REFRESH {mode} AS {q}"
                ))
                .unwrap();
                check(&mut s, v, q, "seed");
                if checkpoint_first {
                    s.db().checkpoint_view(v).unwrap();
                }
                let (slot, snap) = s
                    .db()
                    .create_view_cdc_slot_with_snapshot(&format!("slot_{v}"), v)
                    .unwrap();
                generations.insert(v, slot.generation);
                snap.scan(|_| Ok(())).unwrap().complete().unwrap();
            }
            if checkpoint_first {
                s.execute("INSERT INTO trades VALUES (7,'A',CAST(420000000 AS TIMESTAMP))")
                    .unwrap();
            }
            assert!(s.db().advance_view_event_time("eager", F).is_err());
            let mut writer = SqlSession::new(s.db().clone());
            writer.execute("BEGIN").unwrap();
            writer
                .execute("INSERT INTO trades VALUES (2,'Z',CAST(1 AS TIMESTAMP))")
                .unwrap();
            let cut = s.db().latest_commit_ts();
            for (v, q) in &queries[..3] {
                check(&mut s, v, q, "before advance");
                s.db()
                    .advance_view_event_time(v, F)
                    .unwrap_or_else(|e| panic!("{v}: {e}"));
                let stats = s.db().view_event_time(v).unwrap().unwrap();
                assert_eq!(stats.effective_commit_ts, cut);
                assert_eq!(stats.reclaimed_floor_micros, Some(F));
                assert_eq!(
                    stats.trace_rows,
                    match *v {
                        "av" => vec![1, 2],
                        "bv" => vec![1, 3],
                        _ => vec![3],
                    },
                    "{stats:?}"
                );
                check(&mut s, v, q, "pruned");
                assert!(s.db().advance_view_event_time(v, F - 1).is_err());
            }
            assert!(matches!(
                writer.execute("COMMIT"),
                Err(Error::LateEvent { .. })
            ));
            drop(writer);
            if !checkpoint_first {
                for (v, _) in queries {
                    s.db().checkpoint_view(v).unwrap();
                }
            }
            for sql in [
                "INSERT INTO trades VALUES (1,'A',CAST(719999999 AS TIMESTAMP))",
                "DELETE FROM quotes WHERE id=108",
                "UPDATE trades SET ts=CAST(720000000 AS TIMESTAMP) WHERE id=11",
                "UPDATE trades SET ts=CAST(1 AS TIMESTAMP) WHERE id=12",
            ] {
                assert!(
                    matches!(s.execute(sql), Err(Error::LateEvent { .. })),
                    "{sql}"
                );
            }
            let mut expected = BTreeMap::new();
            for statement in [
                "INSERT INTO quotes VALUES (112,'A',CAST(720000000 AS TIMESTAMP))",
                "INSERT INTO trades VALUES (14,'A',CAST(720000000 AS TIMESTAMP))",
            ] {
                let before = queries.map(|(_, q)| bag(&mut s, q));
                s.execute(statement).unwrap();
                let ts = s.db().latest_commit_ts();
                for ((v, q), old) in queries.into_iter().zip(before) {
                    let new = bag(&mut s, q);
                    let delta = fdb::ZSet::from_pairs(
                        old.into_iter()
                            .map(|(row, n)| (row, -(n as i64)))
                            .chain(new.into_iter().map(|(row, n)| (row, n as i64))),
                    );
                    if !delta.is_empty() {
                        expected.insert((v, ts), delta);
                    }
                }
            }
            let head = s.db().latest_commit_ts();
            for (v, q) in queries {
                check(&mut s, v, q, "suffix");
            }
            for t in ["trades", "quotes"] {
                s.db().vacuum(s.db().table_id(t).unwrap()).unwrap();
            }
            close(s);
            let mut s = open(&dir);
            assert_no_reseed(recovery(&s), 4);
            for (v, q) in queries {
                check(&mut s, v, q, "reopen");
                let mut reader = s.db().open_cdc_slot(&format!("slot_{v}")).unwrap();
                let mut ts = 0;
                let mut seen = false;
                while ts < head {
                    let event = reader
                        .next_event_blocking(Some(Duration::from_secs(10)))
                        .unwrap()
                        .unwrap();
                    let next = match event {
                        fdb::CdcReadEvent::Batch(b) => {
                            if b.commit_ts > cut {
                                use fdb::dbsp::AbelianGroup;
                                let [fdb::CdcEntry::ViewZSetDelta { delta, .. }] =
                                    b.entries.as_slice()
                                else {
                                    panic!("expected view delta")
                                };
                                let cancel = std::sync::atomic::AtomicBool::new(false);
                                let mut scan = delta.scan_all(&cancel).unwrap();
                                let mut actual = fdb::ZSet::new();
                                while let Some((batch, _)) = scan.next_batch().unwrap() {
                                    let rows = fdb::ArrowZSetBatch::new(
                                        batch.batch,
                                        batch.weights.unwrap(),
                                    )
                                    .unwrap();
                                    actual.add_assign(&rows.to_zset().unwrap());
                                }
                                assert_eq!(
                                    Some(actual),
                                    expected.remove(&(v, b.commit_ts)),
                                    "{v} at {}",
                                    b.commit_ts
                                );
                            }
                            seen = true;
                            b.commit_ts
                        }
                        fdb::CdcReadEvent::Progress { through_commit_ts } => through_commit_ts,
                    };
                    assert!(next > ts);
                    ts = next;
                }
                assert!(seen);
                drop(reader);
                s.db()
                    .drop_cdc_slot(&format!("slot_{v}"), generations[v])
                    .unwrap();
            }
            assert!(expected.is_empty(), "missing signed output {expected:?}");
            assert!(matches!(
                s.execute("DELETE FROM trades WHERE id=9"),
                Err(Error::LateEvent { .. })
            ));
            s.execute("DELETE FROM quotes WHERE id=112").unwrap();
            s.execute("DELETE FROM trades WHERE id=14").unwrap();
            for (v, q) in queries {
                check(&mut s, v, q, "post-recovery retraction");
                s.execute(&format!("DROP MATERIALIZED VIEW {v}")).unwrap();
            }
            s.execute(&format!("CREATE MATERIALIZED VIEW av AS {}", queries[0].1))
                .unwrap();
            assert!(s.db().view_event_time("av").unwrap().is_none());
            s.execute("DELETE FROM trades WHERE id=9").unwrap();
            close(s);
        }
    }
}

#[test]
fn repeated_event_time_advances_bound_the_trace_and_leave_the_result_intact() {
    let dir = TestDir::new("plateau");
    let mut cfg = config();
    cfg.exec.spine_mem_budget_bytes = 8192;
    cfg.exec.target_batch_size = 16;
    let mut s = open_with(&dir, cfg);
    s.execute("CREATE TABLE t (k BIGINT,ts TIMESTAMP NOT NULL,pad VARCHAR)")
        .unwrap();
    let sql = "SELECT COUNT(*) AS n FROM (SELECT COUNT(*) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN INTERVAL '8 microseconds' PRECEDING AND CURRENT ROW) AS n FROM t) x WHERE n>0";
    s.execute(&format!("CREATE MATERIALIZED VIEW bounded AS {sql}"))
        .unwrap();
    let mut series = Vec::new();
    for round in 0..6 {
        let start = round * 16;
        let values = (start..start + 16)
            .flat_map(|i| {
                [0, 1].map(|k| format!("({k},CAST({i} AS TIMESTAMP),'{}')", "x".repeat(768)))
            })
            .collect::<Vec<_>>()
            .join(",");
        s.execute(&format!("INSERT INTO t VALUES {values}"))
            .unwrap();
        s.db()
            .advance_view_event_time("bounded", start + 16)
            .unwrap();
        let v = s.db().get_view("bounded").unwrap();
        v.flush_all_spines_to_disk(false).unwrap();
        s.db().checkpoint_view("bounded").unwrap();
        check(&mut s, "bounded", sql, "repeat");
        let stats = s.db().view_event_time("bounded").unwrap().unwrap();
        assert_eq!(stats.trace_rows, vec![16]);
        series.push((
            stats.trace_mem_bytes,
            stats.trace_disk_bytes,
            v.spine_stats().total_disk_bytes,
        ));
    }
    eprintln!("trace memory, trace disk, all spines disk: {series:?}");
    assert!(
        series
            .iter()
            .all(|(_, disk, _)| *disk > 0 && *disk <= series[0].1 * 2)
    );
}

#[test]
fn multi_anchor_recursive_views_stay_incremental_across_a_checkpoint_and_reopen() {
    // Review 5bd8f2b F-01: once the binder kept each anchor branch apart, a recursive CTE with
    // several anchors was refused as a materialized view. Several recursive terms were never
    // incremental and are still refused, now with the same reason in the planner and the circuit.
    let dir = TestDir::new("multi_anchor_recursive");
    let reach_sql = "WITH RECURSIVE reach(node) AS (
            SELECT id FROM roots
            UNION
            SELECT id + 100 FROM extra_roots
            UNION
            SELECT e.dst FROM reach r JOIN edges e ON e.src = r.node
        ) SELECT node FROM reach";
    let seq_sql = "WITH RECURSIVE r(n) AS (
            SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 1 FROM r WHERE n < 5
        ) SELECT n FROM r";
    let views = [
        ("reach_sync", "SYNC", reach_sql),
        ("reach_async", "ASYNC", reach_sql),
        ("seq_sync", "SYNC", seq_sql),
        (
            "two_steps",
            "SYNC",
            "WITH RECURSIVE r(n) AS (
            SELECT id FROM roots
            UNION ALL SELECT n + 1 FROM r WHERE n < 5
            UNION ALL SELECT n + 10 FROM r WHERE n < 3
        ) SELECT n FROM r",
        ),
    ];
    {
        let mut s = open(&dir);
        s.execute_batch(
            "CREATE TABLE roots (id BIGINT);
             CREATE TABLE extra_roots (id BIGINT);
             CREATE TABLE edges (src BIGINT, dst BIGINT);
             INSERT INTO roots VALUES (1);
             INSERT INTO extra_roots VALUES (0);
             INSERT INTO edges VALUES (1, 2), (2, 3), (100, 101), (101, 2);",
        )
        .unwrap();
        for (name, mode, sql) in views {
            s.execute(&format!(
                "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
            ))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
            check(&mut s, name, sql, "after create");
        }
        // Both anchors feed the bag: 1, 2, 2, 3, 3, 4, 4, 5, 5.
        assert_eq!(
            bag(&mut s, "SELECT * FROM seq_sync")
                .values()
                .sum::<usize>(),
            9
        );

        s.execute_batch(
            "INSERT INTO edges VALUES (3, 4);
             DELETE FROM roots WHERE id = 1;
             INSERT INTO extra_roots VALUES (5);",
        )
        .unwrap();
        for (name, _, sql) in views {
            check(&mut s, name, sql, "after changes");
        }
        for (name, _, _) in views {
            s.db().checkpoint_view(name).unwrap();
        }
        s.execute_batch(
            "INSERT INTO roots VALUES (4);
             DELETE FROM edges WHERE src = 101;",
        )
        .unwrap();
        for (name, _, sql) in views {
            check(&mut s, name, sql, "after the checkpoint");
        }
        close(s);
    }

    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), views.len() as u64);
    for (name, _, sql) in views {
        check(&mut s, name, sql, "after reopen");
    }
    s.execute("INSERT INTO edges VALUES (4, 1), (105, 1)")
        .unwrap();
    for (name, _, sql) in views {
        check(&mut s, name, sql, "after reopen and changes");
    }

    close(s);
}

#[test]
fn g7_ordered_aggregates_full_and_lateral_restore_and_retract() {
    let dir = TestDir::new("g7_retract");
    let views = [
        (
            "folds",
            "SELECT g, COUNT(*) FILTER (WHERE flag) AS c, SUM(DISTINCT v) FILTER (WHERE flag) AS s, BOOL_AND(flag) AS a, BOOL_OR(flag) AS b, BIT_AND(v) AS mask, BIT_OR(v) AS bits, BIT_XOR(v) AS parity, BIT_XOR(DISTINCT v) FILTER (WHERE flag) AS dx FROM t GROUP BY g",
        ),
        (
            "ordered",
            "SELECT g, ARG_MIN(v,k) AS lo, ARG_MAX(v,k) FILTER (WHERE flag) AS hi, ARRAY_AGG(v ORDER BY k DESC NULLS FIRST) AS vs, ARRAY_AGG(DISTINCT v ORDER BY k) FILTER (WHERE flag) AS ds FROM t GROUP BY g",
        ),
        (
            "flat",
            "SELECT t.g, u.x, u.i FROM t CROSS JOIN LATERAL unnest(ARRAY[t.v,t.k]) WITH ORDINALITY AS u(x,i)",
        ),
        (
            "series",
            "SELECT g, x FROM t CROSS JOIN LATERAL generate_series(1,t.k) AS f(x)",
        ),
        ("both", "SELECT t.v, u.y FROM t FULL JOIN u ON t.k=u.k"),
        (
            "residuals",
            "SELECT t.v, u.y FROM t FULL JOIN u ON t.k=u.k AND t.v<u.y",
        ),
        ("preserve", "SELECT t.v, u.y FROM t RIGHT JOIN u ON t.k=u.k"),
    ];
    let mut s = open(&dir);
    s.execute_batch("CREATE TABLE t(g INT,k INT,v INT,flag BOOLEAN);
        CREATE TABLE u(k INT,y INT);
        INSERT INTO t VALUES (1,1,7,true),(1,1,3,true),(1,1,3,true),(1,1,NULL,false),(1,2,-4,false),(2,NULL,NULL,NULL);
        INSERT INTO u VALUES (1,4),(1,4),(3,6),(NULL,8);").unwrap();
    for (name, sql) in views {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        check(&mut s, name, sql, "bootstrap");
        s.db().checkpoint_view(name).unwrap();
    }
    s.execute("UPDATE t SET v=5 WHERE v=3").unwrap();
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), views.len() as u64);
    for change in [
        "DELETE FROM t WHERE v=5",
        "INSERT INTO t VALUES (1,3,1,true),(2,2,NULL,true)",
        "DELETE FROM u WHERE k=1",
        "UPDATE u SET k=2 WHERE k=3",
        "DELETE FROM t",
        "DELETE FROM u",
    ] {
        s.execute(change).unwrap();
        for (name, sql) in views {
            check(&mut s, name, sql, change);
        }
    }
    close(s);
}

/// Infinities and NaN must leave no trace once their rows are gone, also after a reopen.
#[test]
fn variance_views_forget_special_values_and_survive_overflow() {
    let dir = TestDir::new("variance_special");
    let sql = "SELECT g, VAR_POP(x) AS p, VAR_SAMP(x) AS s, STDDEV(x) AS d FROM t GROUP BY g";
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE t (id BIGINT, g INT, x DOUBLE);
        INSERT INTO t VALUES (1, 1, 1000000000.1), (2, 1, 1000000000.2), (3, 1, 1e-200), (4, 2, 5);",
    )
    .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW v AS {sql}"))
        .unwrap();
    check(&mut s, "v", sql, "bootstrap");
    let before = bag(&mut s, "SELECT * FROM v");
    s.db().checkpoint_view("v").unwrap();
    s.execute("INSERT INTO t VALUES (10, 1, 'Infinity'), (11, 1, 'NaN'), (12, 1, '-Infinity')")
        .unwrap();
    check(&mut s, "v", sql, "special values");
    close(s);

    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), 1);
    for id in [11, 10, 12] {
        s.execute(&format!("DELETE FROM t WHERE id = {id}"))
            .unwrap();
        check(&mut s, "v", sql, &format!("without {id}"));
    }
    assert_eq!(bag(&mut s, "SELECT * FROM v"), before);

    // The square is out of range, so the query fails and so does the commit that would make
    // the view wrong.
    let err = s
        .execute("INSERT INTO t VALUES (20, 1, 1e200)")
        .unwrap_err()
        .to_string();
    assert!(err.contains("variance is out of range"), "{err}");
    check(&mut s, "v", sql, "after the refused commit");
    assert_eq!(bag(&mut s, "SELECT * FROM v"), before);
    s.execute("DELETE FROM t WHERE g = 1").unwrap();
    check(&mut s, "v", sql, "group gone");
    close(s);
}

#[test]
fn g7_feedback_variants_restore_before_depth_changes() {
    let dir = TestDir::new("g7_rounds");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE e(a BIGINT,b BIGINT);
        INSERT INTO e VALUES (1,2),(2,3),(2,3),(3,4),(1,4),(5,6);",
    )
    .unwrap();
    let views = [
        (
            "tc",
            "WITH RECURSIVE r(a,b) AS (SELECT a,b FROM e UNION SELECT x.a,y.b FROM r x JOIN r y ON x.b=y.a) SELECT a,b FROM r",
        ),
        (
            "triple",
            "WITH RECURSIVE r(a,b) AS (SELECT a,b FROM e UNION SELECT x.a,z.b FROM r x JOIN r y ON x.b=y.a JOIN r z ON y.b=z.a) SELECT a,b FROM r",
        ),
        (
            "parity",
            "WITH RECURSIVE ev(v) AS (SELECT 1 UNION SELECT b FROM od JOIN e ON v=a), od(v) AS (SELECT b FROM ev JOIN e ON v=a) SELECT v,0 AS p FROM ev UNION ALL SELECT v,1 AS p FROM od",
        ),
        (
            "walk",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM r JOIN e ON n=a UNION SELECT a FROM r JOIN e ON n=b) SELECT n FROM r",
        ),
        (
            "lift",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT DISTINCT COALESCE(b,n+1) FROM r LEFT JOIN e ON n=a WHERE n<7) SELECT n FROM r",
        ),
        (
            "semi",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n+1 FROM r WHERE EXISTS (SELECT 1 FROM e WHERE a=r.n)) SELECT n FROM r",
        ),
        (
            "anti",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n+1 FROM r WHERE n<8 AND NOT EXISTS (SELECT 1 FROM e WHERE b=r.n)) SELECT n FROM r",
        ),
        (
            "lateral_walk",
            "WITH RECURSIVE r(n) AS (SELECT b FROM e UNION SELECT u FROM r CROSS JOIN LATERAL unnest(ARRAY[n+1,n+2]) AS u WHERE n<7) SELECT n FROM r",
        ),
    ];
    for (name, sql) in views {
        s.execute(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        check(&mut s, name, sql, "bootstrap");
        s.db().checkpoint_view(name).unwrap();
    }
    s.execute("DELETE FROM e WHERE a=1 AND b=4").unwrap();
    close(s);
    let mut s = open(&dir);
    assert_no_reseed(recovery(&s), views.len() as u64);
    for change in [
        "INSERT INTO e VALUES(4,5),(6,7),(7,8),(8,9),(9,10),(10,11)",
        "INSERT INTO e VALUES(6,1)",
        "DELETE FROM e WHERE a=2",
        "UPDATE e SET b=3 WHERE a=1",
        "DELETE FROM e",
        "INSERT INTO e VALUES(1,2),(2,3),(3,1)",
    ] {
        s.execute(change)
            .unwrap_or_else(|err| panic!("{change}: {err}"));
        for (name, sql) in views {
            check(&mut s, name, sql, change);
        }
    }
    close(s);
}

/// Random changes against every kind of G7 view. The view must equal its query after each one,
/// and after a reopen from a checkpoint with changes to replay.
#[test]
fn g7_views_match_their_queries_under_random_changes() {
    let views = [
        (
            "folds",
            "SELECT g, COUNT(*) FILTER (WHERE f) AS c, BOOL_AND(f) AS ba, BOOL_OR(f) AS bo, BIT_AND(v) AS x, BIT_OR(v) AS y, BIT_XOR(v) AS z, SUM(DISTINCT v) FILTER (WHERE f) AS d FROM t GROUP BY g",
        ),
        (
            "extrema",
            "SELECT g, ARG_MIN(v, k) AS lo, ARG_MAX(v, ROW(k, v)) AS hi, ARG_MAX(k, v) FILTER (WHERE f) AS fi, ARRAY_AGG(v ORDER BY k DESC, v) AS vs FROM t GROUP BY g",
        ),
        (
            "total",
            "SELECT ARG_MIN(k, v) AS a, ARRAY_AGG(DISTINCT k ORDER BY k) AS b, BIT_XOR(k) AS c FROM t",
        ),
        (
            "spread",
            "SELECT g, VAR_POP(v) AS a, VARIANCE(v) AS b, STDDEV(CAST(v AS DOUBLE) * 0.1) AS c, STDDEV_POP(DISTINCT v) AS d, VAR_SAMP(k) FILTER (WHERE f) AS e FROM t GROUP BY g",
        ),
        (
            "spread_total",
            "SELECT STDDEV_SAMP(v) AS a, VAR_POP(CAST(k AS REAL) / 3) AS b FROM t",
        ),
        (
            "joined",
            "SELECT g, STRING_AGG(CAST(v AS VARCHAR), '-' ORDER BY k DESC NULLS LAST) AS a, STRING_AGG(CAST(v AS VARCHAR), CAST(k AS VARCHAR) ORDER BY f) AS b, STRING_AGG(DISTINCT CAST(v AS VARCHAR), CAST(k AS VARCHAR) ORDER BY f) FILTER (WHERE k > 1) AS c FROM t GROUP BY g",
        ),
        (
            "joined_total",
            "SELECT STRING_AGG(CAST(k AS VARCHAR), ',' ORDER BY v) AS a FROM t",
        ),
        (
            "full_on",
            "SELECT t.k, t.v, u.y FROM t FULL JOIN u ON t.k = u.k",
        ),
        (
            "full_residual",
            "SELECT t.k, t.v, u.y FROM t FULL JOIN u ON t.k = u.k AND t.v < u.y",
        ),
        ("full_using", "SELECT k, v, y FROM t FULL JOIN u USING (k)"),
        ("bag_except", "SELECT k FROM t EXCEPT ALL SELECT k FROM u"),
        (
            "bag_intersect",
            "SELECT k FROM t INTERSECT ALL SELECT k FROM u",
        ),
        (
            "latest",
            "SELECT DISTINCT ON (g) g, k, v, f FROM t ORDER BY g, k DESC NULLS LAST, v, f",
        ),
        (
            "rows_in",
            "SELECT g, v FROM t WHERE (k, v) IN (SELECT k, y FROM u)",
        ),
        ("rows_lt", "SELECT g, v FROM t WHERE (g, k) < (1, 3)"),
        (
            "any_of",
            "SELECT g, k, v FROM t WHERE v > ANY (SELECT y FROM u WHERE u.k = t.k)",
        ),
        (
            "all_of",
            "SELECT g, k, v FROM t WHERE v > ALL (SELECT y FROM u WHERE u.k = t.k)",
        ),
        (
            "ranks",
            "SELECT g, v, NTILE(2) OVER (PARTITION BY g ORDER BY v, k, f) AS n, CUME_DIST() OVER (PARTITION BY g ORDER BY v) AS c, NTH_VALUE(v, 2) OVER (PARTITION BY g ORDER BY v) AS nv FROM t",
        ),
        (
            "elems",
            "SELECT t.g, x.e FROM t, LATERAL unnest(ARRAY[t.k, t.v]) AS x(e)",
        ),
        (
            "series",
            "SELECT t.g, s.x FROM t, LATERAL generate_series(1, t.k) AS s(x)",
        ),
        (
            "closure",
            "WITH RECURSIVE r(a, b) AS (SELECT k, y FROM u UNION SELECT p.a, q.b FROM r p JOIN r q ON p.b = q.a) SELECT a, b FROM r",
        ),
        (
            "both_ways",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT y FROM r JOIN u ON n = k UNION SELECT k FROM r JOIN u ON n = y) SELECT n FROM r",
        ),
        (
            "guarded",
            "WITH RECURSIVE r(n) AS (SELECT k FROM t UNION SELECT n + 1 FROM r WHERE n < 9 AND NOT EXISTS (SELECT 1 FROM u WHERE u.k = r.n)) SELECT n FROM r",
        ),
        (
            "padded",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT COALESCE(y, n + 1) FROM r LEFT JOIN u ON n = k WHERE n < 8) SELECT n FROM r",
        ),
        (
            "parity",
            "WITH RECURSIVE ev(v) AS (SELECT 1 UNION SELECT y FROM od JOIN u ON v = k), od(v) AS (SELECT y FROM ev JOIN u ON v = k) SELECT v, 0 AS p FROM ev UNION ALL SELECT v, 1 FROM od",
        ),
        (
            "walks",
            "WITH RECURSIVE r(n, d) AS (SELECT 1, 0 UNION ALL SELECT y, d + 1 FROM r JOIN u ON n = k WHERE d < 3) SEARCH BREADTH FIRST BY n SET o CYCLE n SET c USING p SELECT n, d, o, c, p FROM r",
        ),
        (
            "per_row",
            "SELECT t.k, q.n FROM t, LATERAL (WITH RECURSIVE r(n) AS (SELECT t.k UNION SELECT y FROM r JOIN u ON n = u.k) SELECT n FROM r) q",
        ),
        (
            "per_row_count",
            "SELECT t.k, q.c FROM t, LATERAL (WITH RECURSIVE r(n) AS (SELECT t.k UNION SELECT y FROM r JOIN u ON n = u.k) SELECT COUNT(*) AS c FROM r) q",
        ),
    ];
    for (mode, seed) in [("SYNC", 1u64), ("ASYNC", 2), ("SYNC", 3)] {
        let dir = TestDir::new(&format!("g7_random_{seed}"));
        let mut s = open(&dir);
        s.execute_batch(
            "CREATE TABLE t (g BIGINT, k BIGINT, v BIGINT, f BOOLEAN); CREATE TABLE u (k BIGINT, y BIGINT);
            INSERT INTO t VALUES (0, 1, 2, true), (0, 1, 2, true), (1, NULL, 3, false), (NULL, 2, NULL, NULL);
            INSERT INTO u VALUES (1, 2), (2, 3), (2, 3), (NULL, 1), (3, NULL);",
        )
        .unwrap();
        for (name, sql) in views {
            s.execute(&format!(
                "CREATE MATERIALIZED VIEW {name} REFRESH {mode} AS {sql}"
            ))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
            check(&mut s, name, sql, "bootstrap");
        }
        let mut state = seed;
        for step in 0..36 {
            let mut pick = |n: u64| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (state >> 33) % n
            };
            let mut int = |n: u64| match pick(n + 1) {
                0 => "NULL".to_string(),
                x => x.to_string(),
            };
            let (a, b, c, d) = (int(3), int(7), int(9), int(7));
            let flag = ["true", "false", "NULL"][pick(3) as usize];
            let change = match pick(8) {
                0 | 1 => {
                    format!("INSERT INTO t VALUES ({a}, {b}, {c}, {flag}), ({a}, {d}, {c}, true)")
                }
                2 | 3 => format!("INSERT INTO u VALUES ({b}, {d}), ({d}, {c})"),
                4 => format!("DELETE FROM t WHERE k = {b} OR v = {c}"),
                5 => format!("DELETE FROM u WHERE k = {b}"),
                6 => format!("UPDATE t SET k = {b}, v = {c} WHERE g = {a}"),
                _ => format!("UPDATE u SET y = {c} WHERE k = {b}"),
            };
            s.execute(&change)
                .unwrap_or_else(|e| panic!("{change}: {e}"));
            for (name, sql) in views {
                check(
                    &mut s,
                    name,
                    sql,
                    &format!("{mode} {seed}/{step}: {change}"),
                );
            }
            if step == 12 {
                for (name, _) in views {
                    s.db().checkpoint_view(name).unwrap();
                }
            }
            if step == 20 {
                close(s);
                s = open(&dir);
                assert_no_reseed(recovery(&s), views.len() as u64);
            }
        }
        close(s);
    }
}

#[test]
fn ordinary_view_definitions_survive_wal_replay_and_checkpoint() {
    let dir = TestDir::new("ordinary");
    let crash = TestDir::new("ordinary_wal");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE t (a INT, b VARCHAR);
         INSERT INTO t VALUES (1, 'λ;é');
         CREATE VIEW \"Selected\" (k, txt) AS SELECT * FROM t WHERE b = 'λ;é';
         CREATE VIEW nested AS SELECT * FROM \"Selected\";
         CREATE VIEW gone AS SELECT 1 AS k;
         DROP VIEW gone;",
    )
    .unwrap();
    assert!(s.execute(r#"CREATE VIEW "" AS SELECT 1 AS one"#).is_err());
    let stmt = s.prepare("SELECT * FROM nested").unwrap();
    s.execute("ALTER TABLE t ADD COLUMN extra INT DEFAULT 3")
        .unwrap();
    assert!(s.execute_prepared(&stmt, &[]).is_err());
    assert_eq!(
        bag(&mut s, "SELECT * FROM nested"),
        bag(&mut s, "SELECT a,b FROM t")
    );
    let padding = "p".repeat(9000);
    assert!(matches!(
        s.execute(&format!("CREATE VIEW big AS SELECT '{padding}' AS txt")),
        Err(Error::PageFull { .. })
    ));
    crash_copy(&dir, &crash);
    s.db().checkpoint().unwrap();
    close(s);
    for path in [&dir, &crash] {
        let mut s = open(path);
        assert!(s.execute("SELECT * FROM gone").is_err());
        assert!(s.execute("SELECT * FROM big").is_err());
        assert!(s.execute("SELECT extra FROM nested").is_err());
        s.execute("INSERT INTO t (a, b) VALUES (2, 'λ;é')").unwrap();
        assert_eq!(
            bag(&mut s, "SELECT * FROM nested"),
            bag(&mut s, "SELECT a,b FROM t")
        );
        assert!(s.execute("DROP VIEW \"Selected\"").is_err());
        s.execute_batch("DROP VIEW nested; DROP VIEW \"Selected\"; DROP TABLE t")
            .unwrap();
        close(s);
        let mut s = open(path);
        assert!(s.execute("SELECT * FROM nested").is_err());
    }
}

fn stored_catalog(dir: &Path) -> fdb::page::meta::CatalogData {
    use fdb::storage::disk::DiskManager;
    let disk = DiskManager::open_readonly(dir.join("data.pax"), config().page_size).unwrap();
    let page = disk.read_page(fdb::PageId::CATALOG).unwrap();
    fdb::page::meta::CatalogData::read_from(&page).unwrap()
}

#[test]
fn ordinary_views_survive_unrelated_catalog_changes_and_never_reuse_an_id() {
    let dir = TestDir::new("ordinary_mixed");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE t (a INT, b INT);
         INSERT INTO t VALUES (1, 2);
         CREATE VIEW v AS SELECT * FROM t;
         CREATE MATERIALIZED VIEW m WITH (ttl_secs = 1000) AS SELECT a FROM t;
         CREATE VIEW w AS SELECT a AS k FROM v;",
    )
    .unwrap();
    let before = {
        s.db().checkpoint().unwrap();
        stored_catalog(&dir).ordinary_views
    };
    for sql in [
        "CREATE TABLE other (x INT)",
        "CREATE INDEX t_a ON t (a)",
        "ALTER TABLE t ADD COLUMN c INT",
        "ALTER MATERIALIZED VIEW m SET (ttl_secs = 2000)",
        "ALTER DATABASE SET CDC CAPTURE TABLES (t)",
        "ALTER TABLE other RENAME TO renamed",
        "DROP INDEX t_a",
        "DROP TABLE renamed",
        "DROP MATERIALIZED VIEW m",
        "TRUNCATE t",
        "INSERT INTO t VALUES (1, 2, 3)",
        "CHECKPOINT",
    ] {
        s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let crash = TestDir::new("ordinary_mixed_crash");
        crash_copy(&dir, &crash);
        let mut copy = open(&crash);
        let views = bag(&mut copy, "SHOW TABLES");
        assert!(bag(&mut copy, "DESCRIBE v").len() == 2, "{sql}: {views:?}");
        assert_eq!(
            bag(&mut copy, "SELECT k FROM w"),
            bag(&mut copy, "SELECT a FROM t"),
            "{sql}"
        );
        copy.db().checkpoint().unwrap();
        close(copy);
        assert_eq!(stored_catalog(&crash).ordinary_views, before, "{sql}");
    }

    // Drop the highest ID, recover from the log alone, and create again.
    s.execute("CREATE VIEW last AS SELECT 1 AS one").unwrap();
    s.db().checkpoint().unwrap();
    let retired = stored_catalog(&dir).ordinary_views.last().unwrap().view_id;
    s.execute("DROP VIEW last").unwrap();
    let crash = TestDir::new("ordinary_ids_crash");
    crash_copy(&dir, &crash);
    close(s);
    for path in [&dir, &crash] {
        let mut s = open(path);
        s.execute_batch("CREATE VIEW last AS SELECT 1 AS one; CHECKPOINT")
            .unwrap();
        close(s);
        let id = stored_catalog(path).ordinary_views.last().unwrap().view_id;
        assert!(id > retired, "{id:?} reuses {retired:?}");
    }
}

#[test]
fn a_damaged_ordinary_view_fails_open_without_running_its_text() {
    use fdb::page::meta::{CatalogData, OrdinaryViewEntry, TriggerEvent, ViewCheckOption};
    use fdb::storage::disk::DiskManager;
    let dir = TestDir::new("ordinary_damage");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE t (a INT, b INT);
         INSERT INTO t VALUES (1, 2);
         CREATE TABLE u (a INT, b INT);
         CREATE VIEW v AS SELECT a, b FROM t;
         CREATE VIEW w AS SELECT a FROM v;
         CREATE TRIGGER g INSTEAD OF DELETE ON v FOR EACH ROW WHEN (OLD.a = 1) BEGIN
             INSERT INTO u VALUES (OLD.a, OLD.b);
             DELETE FROM t WHERE a = OLD.a;
         END;
         CHECKPOINT;",
    )
    .unwrap();
    close(s);
    type Damage = fn(&mut Vec<OrdinaryViewEntry>);
    let cases: [(&str, Damage); 26] = [
        ("not a query", |v| {
            v[1].sql_definition = "DELETE FROM t".into()
        }),
        ("ddl", |v| v[1].sql_definition = "DROP TABLE t".into()),
        ("two statements", |v| {
            v[1].sql_definition.push_str("; DELETE FROM t")
        }),
        ("into", |v| {
            v[1].sql_definition = "SELECT a INTO x FROM v".into()
        }),
        ("syntax", |v| {
            v[1].sql_definition = "SELECT FROM WHERE".into()
        }),
        ("empty", |v| v[1].sql_definition.clear()),
        ("another table", |v| {
            v[0].sql_definition = "SELECT a, b FROM u".into()
        }),
        ("missing source", |v| {
            v[1].sql_definition = "SELECT a FROM gone".into()
        }),
        ("volatile", |v| {
            v[1].sql_definition = "SELECT a FROM v WHERE random() < 2".into()
        }),
        ("unlisted view", |v| v[1].source_view_ids.clear()),
        ("prefix", |v| v[0].table_bindings[0].visible_columns = 1),
        ("wide prefix", |v| {
            v[0].table_bindings[0].visible_columns = 9
        }),
        ("version", |v| v[0].table_bindings[0].schema_version = 0),
        ("output", |v| v[1].columns[0].data_type = DataType::VarChar),
        ("check on a view with a trigger", |v| {
            v[0].triggers[0].event = TriggerEvent::Insert;
            v[0].check_option = ViewCheckOption::Cascaded
        }),
        ("check on a query without a mapping", |v| {
            v[1].sql_definition = "SELECT DISTINCT a FROM v".into();
            v[1].check_option = ViewCheckOption::Local
        }),
        ("another event", |v| {
            v[0].triggers[0].event = TriggerEvent::Insert
        }),
        ("condition", |v| {
            v[0].triggers[0].condition = Some("OLD.c = 1".into())
        }),
        ("condition with a tail", |v| {
            v[0].triggers[0].condition = Some("TRUE; DROP TABLE t".into())
        }),
        ("no action", |v| v[0].triggers[0].actions.clear()),
        ("another action", |v| {
            v[0].triggers[0].actions[0].sql = "DROP TABLE t".into()
        }),
        ("two actions in one", |v| {
            v[0].triggers[0].actions[1].sql.push_str("; DELETE FROM u")
        }),
        ("action table", |v| {
            v[0].triggers[0].actions[1].table_id = v[0].triggers[0].actions[0].table_id
        }),
        ("action version", |v| {
            v[0].triggers[0].actions[0].schema_version = 7
        }),
        ("action width", |v| {
            v[0].triggers[0].actions[0].visible_columns = 1
        }),
        ("action ordinals", |v| {
            v[0].triggers[0].actions[0].target_ordinals = vec![0, 9]
        }),
    ];
    for (what, damage) in cases {
        let copy = TestDir::new("ordinary_damage_copy");
        crash_copy(&dir, &copy);
        let edit = |damage: Damage| {
            let (disk, _) =
                DiskManager::open_or_create(copy.join("data.pax"), config().page_size).unwrap();
            let mut page = disk.read_page(fdb::PageId::CATALOG).unwrap();
            let saved = page.clone();
            let mut catalog = CatalogData::read_from(&page).unwrap();
            damage(&mut catalog.ordinary_views);
            page.with_mut(|b| catalog.write_to(b)).unwrap();
            disk.write_page(fdb::PageId::CATALOG, &mut page).unwrap();
            saved
        };
        let mut saved = edit(damage);
        assert!(Database::open(&*copy, config()).is_err(), "{what}");
        // Put the page back. The failed open changed nothing else.
        {
            let (disk, _) =
                DiskManager::open_or_create(copy.join("data.pax"), config().page_size).unwrap();
            disk.write_page(fdb::PageId::CATALOG, &mut saved).unwrap();
        }
        let mut s = open(&copy);
        assert_eq!(
            bag(&mut s, "SELECT * FROM t"),
            bag(&mut s, "VALUES (1::INT, 2::INT)"),
            "{what}"
        );
        assert_eq!(bag(&mut s, "SELECT * FROM w").len(), 1, "{what}");
        close(s);
    }
}

/// The state after a crash is the state after a clean close, with the WAL replayed or not.
#[test]
fn view_triggers_and_checks_survive_wal_replay_and_checkpoint() {
    let dir = TestDir::new("triggers");
    let mut s = open(&dir);
    s.execute_batch(
        "CREATE TABLE t (id INT PRIMARY KEY, x INT, hidden INT DEFAULT 1);
         CREATE TABLE audit (id INT, was INT);
         CREATE TABLE spare (id INT);
         CREATE VIEW checked AS SELECT id, x FROM t WHERE hidden > 0 AND x < 100 WITH CHECK OPTION;
         CREATE VIEW \"Fired\" AS SELECT id, x FROM t;
         CREATE TRIGGER \"Up; date\" INSTEAD OF UPDATE ON \"Fired\" FOR EACH ROW
             WHEN (NEW.x <> OLD.x) BEGIN
             INSERT INTO audit VALUES (OLD.id, OLD.x);
             UPDATE t SET x = NEW.x WHERE id = OLD.id;
         END;
         CREATE TRIGGER gone INSTEAD OF DELETE ON \"Fired\" FOR EACH ROW BEGIN
             DELETE FROM spare; END;
         DROP TRIGGER gone ON \"Fired\";
         CREATE VIEW dropped AS SELECT id FROM t;
         CREATE TRIGGER g INSTEAD OF INSERT ON dropped FOR EACH ROW BEGIN
             DELETE FROM spare; END;
         DROP VIEW dropped;
         INSERT INTO t (id, x) VALUES (1, 10), (2, 20);
         UPDATE \"Fired\" SET x = x + 1;",
    )
    .unwrap();
    // The positional insert keeps its meaning when its table grows.
    let stale = s.prepare("UPDATE \"Fired\" SET x = 0").unwrap();
    s.execute("ALTER TABLE audit ADD COLUMN note VARCHAR DEFAULT 'later'")
        .unwrap();
    assert!(s.execute_prepared(&stale, &[]).is_err());
    s.execute("UPDATE \"Fired\" SET x = 5 WHERE id = 2")
        .unwrap();

    // Neither change fits the rules or the page, and neither leaves a trace.
    assert!(
        s.execute(
            "CREATE TRIGGER no INSTEAD OF INSERT ON checked FOR EACH ROW BEGIN DELETE FROM spare; END"
        )
        .is_err()
    );
    assert!(
        s.execute("CREATE VIEW no AS SELECT * FROM \"Fired\" WHERE x > 0 WITH LOCAL CHECK OPTION")
            .is_err()
    );
    let padding = "p".repeat(9000);
    let big = format!(
        "CREATE TRIGGER big INSTEAD OF INSERT ON \"Fired\" FOR EACH ROW BEGIN
         DELETE FROM t WHERE '{padding}' = 'x'; END"
    );
    assert!(matches!(s.execute(&big), Err(Error::PageFull { .. })));
    // Uncommitted work of a trigger is not recovered either.
    s.execute_batch("BEGIN; UPDATE \"Fired\" SET x = 77")
        .unwrap();
    let crash = TestDir::new("triggers_wal");
    crash_copy(&dir, &crash);
    s.execute("ROLLBACK").unwrap();
    s.db().checkpoint().unwrap();
    close(s);

    for path in [&dir, &crash] {
        for _ in 0..2 {
            let mut s = open(path);
            assert_eq!(
                bag(&mut s, "SELECT * FROM t"),
                bag(
                    &mut s,
                    "VALUES (1::INT, 11::INT, 1::INT), (2::INT, 5::INT, 1::INT)"
                )
            );
            assert_eq!(
                bag(&mut s, "SELECT * FROM audit"),
                bag(
                    &mut s,
                    "VALUES (1::INT, 10::INT, 'later'), (2::INT, 20::INT, 'later'),
                     (2::INT, 21::INT, 'later')"
                )
            );
            assert_eq!(
                bag(&mut s, "SHOW TRIGGERS"),
                bag(
                    &mut s,
                    "VALUES ('Fired', 'Up; date', 'UPDATE', 'INSTEAD OF')"
                )
            );
            close(s);
        }
        let mut s = open(path);
        s.execute_batch("ALTER TABLE audit ADD COLUMN more INT DEFAULT 9")
            .unwrap();
        s.execute("UPDATE \"Fired\" SET x = id").unwrap();
        assert_eq!(
            bag(
                &mut s,
                "SELECT was FROM audit WHERE note = 'later' AND more = 9"
            )
            .len(),
            5
        );
        for sql in [
            "INSERT INTO checked VALUES (3, 100)",
            "INSERT INTO checked VALUES (3, NULL)",
            "UPDATE checked SET x = 100",
            "UPDATE checked SET x = NULL",
        ] {
            let err = s.execute(sql).expect_err(sql);
            assert!(
                matches!(&err, Error::SqlExec(m) if m.contains("view 'checked'")),
                "{sql}: {err:?}"
            );
        }
        s.execute("INSERT INTO checked VALUES (3, 30)").unwrap();
        // Rows that another column hides are out of reach.
        s.execute("UPDATE t SET hidden = NULL WHERE id = 3")
            .unwrap();
        s.execute("DELETE FROM checked").unwrap();
        assert_eq!(bag(&mut s, "SELECT id FROM t").len(), 1);
        s.execute("DROP TABLE spare").unwrap();
        assert!(s.execute("DROP TABLE audit").is_err());
        s.execute_batch("DROP VIEW \"Fired\"; DROP TABLE audit; DROP VIEW checked; DROP TABLE t")
            .unwrap();
        close(s);
    }
}
