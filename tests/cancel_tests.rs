//! Cancelling the statements of a session with [`SqlSession::set_cancel_token`].
//!
//! How soon a statement ends is measured by a test that needs an idle computer and disk:
//! `cargo test --release --test cancel_tests -- --ignored --nocapture`
//! `FDB_CANCEL_ONLY` selects the statements that contain a text, or `all pairs`, and `FDB_CANCEL_SEED` the moments.
//! Large sorts are measured by a test of their own, with several memory limits.

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use fdb::sql::planner::PhysicalPlan;
use fdb::{CancelToken, Database, DbConfig, Error, GroupCommitConfig, SqlResult, SqlSession};

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
struct AlwaysReadyLauncher;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
struct AlwaysReadyProc;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl fdb::WorkerProcess for AlwaysReadyProc {
    fn exited(&mut self) -> bool {
        false
    }
    fn terminate(&mut self) {}
    fn reap(&mut self) {}
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl fdb::WorkerLauncher for AlwaysReadyLauncher {
    fn launch(
        &self,
        handles: fdb::WorkerHandles,
    ) -> fdb_udf_worker::Result<Box<dyn fdb::WorkerProcess>> {
        use fdb_udf_worker::wire::{READY, Ring, wake};
        use std::os::fd::AsRawFd;
        // SAFETY: valid sealed ring fd from the host; unmapped immediately after setting READY.
        unsafe {
            let p = libc::mmap(
                std::ptr::null_mut(),
                size_of::<Ring>(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                handles.results.as_raw_fd(),
                0,
            );
            assert_ne!(p, libc::MAP_FAILED);
            let ring = &*p.cast::<Ring>();
            ring.state.store(READY, Ordering::Release);
            wake(&ring.state);
            libc::munmap(p, size_of::<Ring>());
        }
        Ok(Box::new(AlwaysReadyProc))
    }
}

// ============================================================================
// Every kind of statement
// ============================================================================

/// Lists every variant without a wildcard, so a new kind of statement does not compile until it is
/// here, and [`cases`] must then contain it.
macro_rules! kinds {
    ($($kind:ident)*) => {
        const KINDS: &[&str] = &[$(stringify!($kind)),*];

        fn kind(plan: &PhysicalPlan) -> &'static str {
            match plan {
                $(PhysicalPlan::$kind { .. } => stringify!($kind),)*
            }
        }
    };
}

kinds! {
    PointGet Query ValuesInsert InsertSelect PointUpdate ScanUpdate JoinUpdate PointDelete ScanDelete
    JoinDelete ViewWrite CreateTrigger DropTrigger ShowTriggers Merge CreateTable CreateTableAs
    Truncate RenameTable AlterTableAddColumn AlterDatabaseSetCdc AlterTableSetCdc
    AlterTableSetCdcRetention AlterViewSetTtl AlterViewSetCdcRetention ShowCdcConfig ShowCdcObjects
    ShowIngestStreams ShowSubscriptions ChangeRights ShowUsers ShowGrants CreateFunction
    DropFunction ShowFunctions DropTable CreateIndex DropIndex ShowIndexes CreateView DropView
    CreateMaterializedView DropMaterializedView BeginTxn CommitTxn RollbackTxn ShowTables
    DescribeTable Vacuum Checkpoint SetSetting ResetSetting ShowSetting Explain ExplainAnalyze
    ExplainText
}

struct Case {
    sql: String,
    /// Run before each attempt, in the same transaction if there is one.
    before: &'static str,
    /// Also runs inside of a transaction.
    in_txn: bool,
}

const OWN: &str = "CREATE TEMP TABLE own AS SELECT * FROM t";

fn cases(rows: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    let mut add = |in_txn: bool, before: &'static str, sql: &str| {
        cases.push(Case {
            sql: sql.into(),
            before,
            in_txn,
        });
    };
    // The parser cannot be interrupted, so the time depends on the length of the text.
    let values: Vec<_> = (0..rows.min(5_000))
        .map(|i| format!("({}, {}, {i}, 'new row {i}')", 1_000_000 + i, i % 50))
        .collect();
    let values = format!("INSERT INTO t VALUES {}", values.join(", "));
    for sql in [
        // The keys below exist, or do not.
        "SELECT * FROM t WHERE _row_id = 5",
        "SELECT a.g, COUNT(*), SUM(b.n) FROM t a JOIN t b ON a.g = b.g GROUP BY a.g ORDER BY 2",
        "SELECT * FROM t ORDER BY s DESC, n",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3000)
         SELECT SUM(n) FROM r",
        values.as_str(),
        "INSERT INTO t SELECT id + 1000000, g, n, s FROM t",
        "INSERT INTO t SELECT id, g, n, s FROM t ON CONFLICT (id) DO UPDATE SET n = excluded.n + 1",
        "UPDATE t SET n = n + 1 WHERE _row_id = 5",
        "UPDATE t SET n = n + 1, s = s || 'x'",
        "UPDATE t SET n = u.n + 1 FROM u WHERE t.id = u.id",
        "DELETE FROM t WHERE _row_id = 5",
        "DELETE FROM t WHERE n > 10 RETURNING id",
        "DELETE FROM t USING u WHERE t.id = u.id",
        "INSERT INTO simple SELECT id + 1000000, n FROM t",
        "UPDATE simple SET n = n + 1",
        "INSERT INTO fired SELECT id + 1000000, n FROM t",
        "MERGE INTO t USING u ON t.id = u.id AND u.g < 25
         WHEN MATCHED THEN UPDATE SET n = u.n + 7
         WHEN NOT MATCHED THEN INSERT (id, g, n, s) VALUES (u.id + 1000000, u.g, u.n, u.s)",
        "CREATE TEMP TABLE own (id BIGINT PRIMARY KEY)",
        OWN,
        "SHOW TRIGGERS",
        "SHOW CDC CONFIG",
        "SHOW CDC OBJECTS",
        "SHOW INGEST STREAMS",
        "SHOW SUBSCRIPTIONS",
        "SHOW USERS",
        "SHOW GRANTS",
        "SHOW FUNCTIONS",
        "SHOW INDEXES",
        "SHOW TABLES",
        "DESCRIBE t",
        "SET max_recursion_rounds = 77",
        "RESET ALL",
        "SHOW ALL",
        "EXPLAIN SELECT * FROM t a JOIN t b ON a.g = b.g",
        "EXPLAIN LOGICAL SELECT * FROM t a JOIN t b ON a.g = b.g",
        "EXPLAIN DBSP SELECT a.id, b.id FROM t a JOIN t b ON a.g = b.g",
        "EXPLAIN ANALYZE SELECT a.g, COUNT(*) FROM t a JOIN t b ON a.g = b.g GROUP BY a.g",
    ] {
        add(true, "", sql);
    }
    add(true, OWN, "TRUNCATE own");
    add(true, OWN, "CREATE INDEX own_n ON own (n, s)");
    add(true, OWN, "DROP TABLE own");
    for sql in [
        "CREATE TRIGGER other INSTEAD OF DELETE ON fired FOR EACH ROW
         BEGIN DELETE FROM u WHERE id = OLD.id; END",
        "DROP TRIGGER fire ON fired",
        "CREATE TABLE fresh (id BIGINT PRIMARY KEY, a VARCHAR UNIQUE)",
        "CREATE TABLE fresh AS SELECT id, n, s FROM t",
        // One is watched by views, the other is not.
        "TRUNCATE t",
        "TRUNCATE plain",
        "ALTER TABLE plain RENAME TO renamed",
        "ALTER TABLE plain ADD COLUMN extra BIGINT DEFAULT 3",
        "ALTER DATABASE SET CDC (min_retention_secs = 5)",
        "ALTER TABLE plain ENABLE CDC",
        "ALTER TABLE plain SET CDC RETENTION (min_retention_secs = 5)",
        "ALTER MATERIALIZED VIEW totals SET (ttl_secs = 100000)",
        "ALTER MATERIALIZED VIEW totals SET CDC RETENTION (min_retention_secs = 5)",
        "GRANT SELECT ON t TO ada",
        "CREATE FUNCTION cancel_new(a BIGINT) RETURNS BIGINT LANGUAGE native IMMUTABLE AS '7f454c46'",
        "DROP FUNCTION cancel_old",
        "DROP TABLE plain",
        "CREATE INDEX plain_s ON plain (s, n)",
        "DROP INDEX plain_n",
        "CREATE VIEW other AS SELECT id FROM t",
        "DROP VIEW simple",
        "CREATE MATERIALIZED VIEW made AS
         SELECT a.id AS x, b.id AS y FROM t a JOIN t b ON a.g = b.g",
        "CREATE MATERIALIZED VIEW made IN MEMORY AS
         SELECT a.id AS x, b.id AS y FROM t a JOIN t b ON a.g = b.g",
        "CREATE MATERIALIZED VIEW made REFRESH ASYNC AS SELECT id, s FROM t WHERE n > 3",
        "DROP MATERIALIZED VIEW totals",
        "VACUUM plain",
        "VACUUM",
        "CHECKPOINT",
        "BEGIN",
    ] {
        add(false, "", sql);
    }
    add(
        false,
        "BEGIN; UPDATE t SET n = n + 1; DELETE FROM u WHERE n > 3",
        "COMMIT",
    );
    add(false, "BEGIN; UPDATE t SET n = n + 1", "ROLLBACK");
    // More work for these than the template has.
    add(
        false,
        "UPDATE plain SET n = n + 1; UPDATE t SET n = n",
        "VACUUM",
    );
    add(
        false,
        "UPDATE plain SET n = n + 1; UPDATE t SET n = n + 1",
        "CHECKPOINT",
    );
    cases
}

// ============================================================================
// A database to run them in
// ============================================================================

static SEQ: AtomicU64 = AtomicU64::new(0);

fn new_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("fdb_cancel_{name}_{}_{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

struct TestDb {
    dir: PathBuf,
    db: Arc<Database>,
    s: SqlSession,
}

impl TestDb {
    fn open(dir: PathBuf, group: bool) -> Self {
        let mut config = DbConfig {
            sync_on_commit: false,
            group_commit: GroupCommitConfig {
                enabled: group,
                ..Default::default()
            },
            ..Default::default()
        };
        config.exec.in_memory_view_budget_bytes = 4 << 30;
        config.exec.in_memory_view_default_limit_bytes = 1 << 30;
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            config.udf.enabled = true;
            config.udf.launcher = Some(Arc::new(AlwaysReadyLauncher));
        }
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let s = SqlSession::new(Arc::clone(&db));
        Self { dir, db, s }
    }

    /// The files that every case starts with.
    fn template(rows: usize) -> PathBuf {
        let mut db = Self::open(new_dir("template"), true);
        for table in ["t", "u", "plain"] {
            db.sql(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, g BIGINT, n BIGINT, s VARCHAR);
                 INSERT INTO {table} SELECT i, i % 50, i * 7 % 1000,
                    'some text that is not stored inline ' || CAST(i AS VARCHAR)
                 FROM generate_series(1, {rows}) AS x(i)"
            ));
        }
        db.sql(
            "CREATE INDEX plain_n ON plain (n);
             CREATE INDEX t_g ON t (g);
             CREATE VIEW simple AS SELECT id, n FROM t;
             CREATE VIEW fired AS SELECT id, MAX(n) AS n FROM t GROUP BY id;
             CREATE TRIGGER fire INSTEAD OF INSERT ON fired FOR EACH ROW
             BEGIN INSERT INTO u VALUES (NEW.id, 0, NEW.n, 'fired'); END;
             CREATE MATERIALIZED VIEW totals AS
                SELECT g, COUNT(*) AS c, SUM(n) AS n FROM t GROUP BY g;
             CREATE MATERIALIZED VIEW linear AS SELECT id, n + 1 AS n FROM t WHERE n > 5;
             CREATE MATERIALIZED VIEW later REFRESH ASYNC AS
                SELECT t.id, u.n FROM t JOIN u ON t.id = u.id;
             CREATE USER ada;
             CREATE FUNCTION cancel_old(a BIGINT) RETURNS BIGINT LANGUAGE native IMMUTABLE AS '7f454c46';
             CHECKPOINT",
        );
        let Self { dir, .. } = db;
        dir
    }

    fn copy_of(template: &Path, group: bool) -> Self {
        let dir = new_dir("case");
        copy(template, &dir);
        let mut db = Self::open(dir, group);
        db.sql(
            "CREATE MATERIALIZED VIEW mem_totals IN MEMORY AS
                SELECT g, COUNT(*) AS c, SUM(n) AS n FROM t GROUP BY g;
             CREATE MATERIALIZED VIEW mem_linear IN MEMORY AS
                SELECT id, n + 1 AS n FROM t WHERE n > 5",
        );
        db
    }

    fn sql(&mut self, sql: &str) {
        let result = self.s.execute_batch(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn rows(&mut self, sql: &str) -> Vec<String> {
        match self.s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            SqlResult::Query { rows, .. } => {
                let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
                rows.sort();
                rows
            }
            other => panic!("{sql}: {other:?}"),
        }
    }

    /// The contents of all relations.
    fn data(&mut self) -> Vec<(String, Vec<String>)> {
        let names = self
            .db
            .list_tables()
            .into_iter()
            .chain(self.db.list_views());
        let mut names: Vec<String> = names.collect();
        names.sort();
        let ts = self.db.latest_commit_ts();
        let timeout = Some(Duration::from_secs(60));
        for view in self.db.list_views() {
            self.db.wait_for_view_commit_ts(&view, ts, timeout).unwrap();
        }
        let mut data = Vec::new();
        for name in names {
            let rows = self.rows(&format!("SELECT * FROM {name}"));
            data.push((name, rows));
        }
        data
    }

    /// Everything that a statement can change. In-memory views are left out without `mem`.
    fn contents(&mut self, mem: bool) -> Vec<(String, Vec<String>)> {
        let mut all = self.data();
        for name in self.db.list_tables() {
            let describe = format!("DESCRIBE {name}");
            let rows = self.rows(&describe);
            all.push((describe, rows));
        }
        for show in [
            "TABLES",
            "INDEXES",
            "TRIGGERS",
            "CDC CONFIG",
            "USERS",
            "GRANTS",
            "FUNCTIONS",
            "INGEST STREAMS",
            "ALL",
        ] {
            let mut rows = self.rows(&format!("SHOW {show}"));
            rows.retain(|row| mem || !row.contains("mem_"));
            all.push((show.into(), rows));
        }
        all.retain(|(name, _)| mem || !name.starts_with("mem_"));
        all
    }

    /// Every view still follows its tables.
    fn check_views(&mut self) {
        self.sql(
            "INSERT INTO t VALUES (9000001, 1, 500, 'last'), (9000002, 77, 1, 'last');
             UPDATE t SET n = n + 2 WHERE id < 20",
        );
        for prefix in ["", "mem_"] {
            for (view, query) in [
                (
                    "totals",
                    "SELECT g, COUNT(*) AS c, SUM(n) AS n FROM t GROUP BY g",
                ),
                ("linear", "SELECT id, n + 1 AS n FROM t WHERE n > 5"),
            ] {
                let rows = self.rows(&format!("SELECT * FROM {prefix}{view}"));
                assert!(rows == self.rows(query), "{prefix}{view}");
            }
        }
    }

    /// Close the database, and check the files with a second program.
    fn close(self) -> PathBuf {
        let Self { dir, db, s } = self;
        drop(s);
        drop(Arc::into_inner(db).expect("database still shared"));
        dir
    }
}

fn verify(dir: &Path, what: &str) {
    // The verifier can only tell lost pages once the catalog is in the data file.
    let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(dir)
        .arg("verify")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && text.contains("no orphans"),
        "{what}: {text}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn assert_same(before: &[(String, Vec<String>)], after: &[(String, Vec<String>)], what: &str) {
    let names = |all: &[(String, Vec<String>)]| -> Vec<String> {
        all.iter().map(|(name, _)| name.clone()).collect()
    };
    assert_eq!(names(before), names(after), "{what}");
    for ((name, before), (_, after)) in before.iter().zip(after) {
        if before != after {
            let lost: Vec<_> = before
                .iter()
                .filter(|r| !after.contains(r))
                .take(3)
                .collect();
            let new: Vec<_> = after
                .iter()
                .filter(|r| !before.contains(r))
                .take(3)
                .collect();
            panic!("{what}: {name} changed, lost {lost:?}, new {new:?}");
        }
    }
}

struct Random(u64);

impl Random {
    /// From `FDB_CANCEL_SEED` or the clock.
    fn new(test: &str) -> Self {
        let seed = match std::env::var("FDB_CANCEL_SEED") {
            Ok(seed) => seed.parse().unwrap(),
            Err(_) => std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64 | 1,
        };
        println!("{test}: FDB_CANCEL_SEED={seed}");
        Self(seed)
    }

    /// In `0.0..1.0`.
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Run `work` with a token that is cancelled after `delay`, or right after `work` if that ends
/// sooner. Returns how long it took after that.
fn cancelled_after<T>(
    s: &mut SqlSession,
    delay: Duration,
    work: impl FnOnce(&mut SqlSession) -> T,
) -> (T, Duration) {
    let token = CancelToken::new();
    s.set_cancel_token(Some(token.clone()));
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let start = Instant::now();
    let (result, end, cancelled) = std::thread::scope(|scope| {
        let cancel = scope.spawn(move || {
            // Waiting is not exact enough for the last part.
            let most = delay.saturating_sub(Duration::from_millis(1));
            if wait.recv_timeout(most) == Err(RecvTimeoutError::Timeout) {
                while start.elapsed() < delay {
                    std::hint::spin_loop();
                }
            }
            let at = Instant::now();
            token.cancel();
            at
        });
        let result = work(s);
        let end = Instant::now();
        drop(done);
        (result, end, cancel.join().unwrap())
    });
    s.set_cancel_token(None);
    (result, end.saturating_duration_since(cancelled))
}

/// What happened to a statement.
#[derive(Default)]
struct Outcome {
    cancelled: usize,
    finished: usize,
    slowest: Duration,
}

/// Cancel `case` at `rounds` moments, and compare the database each time.
fn run_case(
    template: &Path,
    case: &Case,
    in_txn: bool,
    group: bool,
    rounds: usize,
    random: &mut Random,
) -> Outcome {
    let what = format!("{} (in_txn {in_txn}, group {group})", case.sql);
    let what = &what[..what.len().min(200)];
    let begin = |db: &mut TestDb| {
        if in_txn {
            db.sql("BEGIN; UPDATE t SET s = 'mine' WHERE id = 3");
        }
        if !case.before.is_empty() {
            db.sql(case.before);
        }
    };

    // Once to its end, to know how long it takes.
    let mut db = TestDb::copy_of(template, group);
    begin(&mut db);
    let start = Instant::now();
    db.s.execute(&case.sql)
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    let time = start.elapsed();
    std::fs::remove_dir_all(db.close()).unwrap();

    let mut outcome = Outcome::default();
    let mut open = None;
    for _ in 0..rounds {
        let mut db = open
            .take()
            .unwrap_or_else(|| TestDb::copy_of(template, group));
        db.sql("DROP TABLE IF EXISTS own");
        let mut before = db.contents(true);
        begin(&mut db);
        if !db.s.in_transaction() {
            // It is there whatever happens to the statement.
            before = db.contents(true);
        }
        let inside = in_txn.then(|| db.contents(true));
        let delay = time.mul_f64(random.next() * 1.1);
        let (result, took) =
            cancelled_after(&mut db.s, delay, |s| s.execute(&case.sql).map(|_| ()));
        match result {
            Ok(()) => {
                outcome.finished += 1;
                if case.sql == "ROLLBACK" {
                    assert!(!db.s.in_transaction());
                    assert_same(&before, &db.contents(true), what);
                    open = Some(db);
                } else {
                    std::fs::remove_dir_all(db.close()).unwrap();
                }
                continue;
            }
            Err(Error::Cancelled) => {}
            Err(err) => panic!("{what}: {err:?}"),
        }
        outcome.cancelled += 1;
        outcome.slowest = outcome.slowest.max(took);
        if case.sql == "COMMIT" {
            assert!(!db.s.in_transaction(), "{what}");
        } else if let Some(inside) = inside {
            assert!(db.s.in_transaction(), "{what}");
            if db.s.execute("SELECT 1").is_ok() {
                // Nothing was changed, and the transaction goes on.
                assert_same(&inside, &db.contents(true), what);
                db.sql("UPDATE t SET s = 'mine too' WHERE id = 4; COMMIT");
                let mine = db.rows("SELECT id FROM t WHERE s LIKE 'mine%'");
                assert_eq!(mine.len(), 2, "{what}");
                std::fs::remove_dir_all(db.close()).unwrap();
                continue;
            }
            db.sql("ROLLBACK");
        } else {
            assert!(!db.s.in_transaction(), "{what}");
        }
        assert_same(&before, &db.contents(true), what);
        open = Some(db);
    }

    // Everything is there after closing it, nothing else, and it still works.
    if let Some(mut db) = open {
        db.sql("DROP TABLE IF EXISTS own");
        let before = db.contents(false);
        let dir = db.close();
        let mut db = TestDb::open(dir, group);
        assert_same(&before, &db.contents(false), &format!("{what}, reopened"));
        db.sql(
            "CREATE MATERIALIZED VIEW mem_totals IN MEMORY AS
                SELECT g, COUNT(*) AS c, SUM(n) AS n FROM t GROUP BY g;
             CREATE MATERIALIZED VIEW mem_linear IN MEMORY AS
                SELECT id, n + 1 AS n FROM t WHERE n > 5",
        );
        db.check_views();
        db.sql("CHECKPOINT");
        let dir = db.close();
        verify(&dir, what);
        std::fs::remove_dir_all(dir).unwrap();
    }
    outcome
}

fn run_all(name: &str, rows: usize, rounds: usize, threads: usize) -> Vec<(String, Outcome)> {
    let template = TestDb::template(rows);
    let cases = cases(rows);
    let mut random = Random::new(name);
    // Each case in both modes, and with both ways to commit in turn.
    let mut jobs: Vec<(&Case, bool, bool, u64)> = Vec::new();
    for (i, case) in cases.iter().enumerate() {
        for in_txn in [false, true] {
            if !in_txn || case.in_txn {
                let seed = (random.next() * 1e15) as u64 | 1;
                jobs.push((case, in_txn, (i + usize::from(in_txn)) % 2 == 0, seed));
            }
        }
    }
    let (next, failed) = (AtomicU64::new(0), AtomicU64::new(0));
    let outcomes = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let mut outcomes = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                        let Some(&(case, in_txn, group, seed)) = jobs.get(i) else {
                            return outcomes;
                        };
                        let mut random = Random(seed);
                        let run = || run_case(&template, case, in_txn, group, rounds, &mut random);
                        // The others run as well, so that one failure does not hide another.
                        let Ok(outcome) = catch_unwind(AssertUnwindSafe(run)) else {
                            failed.fetch_add(1, Ordering::Relaxed);
                            continue;
                        };
                        let line = short(&case.sql);
                        let within = if in_txn { ", in a transaction" } else { "" };
                        outcomes.push((format!("{line}{within}"), outcome));
                    }
                })
            })
            .collect();
        let join = |w: std::thread::ScopedJoinHandle<'_, _>| match w.join() {
            Ok(outcomes) => outcomes,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        workers.into_iter().flat_map(join).collect()
    });
    assert_eq!(failed.into_inner(), 0, "failed statements");
    std::fs::remove_dir_all(template).unwrap();
    outcomes
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn the_list_has_every_kind_of_statement() {
    let template = TestDb::template(10);
    let mut found = BTreeSet::new();
    let mut db = TestDb::copy_of(&template, true);
    for case in cases(10) {
        if !case.before.is_empty() {
            db.sql(case.before);
        }
        found.insert(kind(&db.s.prepare(&case.sql).unwrap().plan()));
        if db.s.in_transaction() {
            db.sql("ROLLBACK");
        }
        if case.before.contains("own") {
            db.sql("DROP TABLE own");
        }
    }
    let all: BTreeSet<_> = KINDS.iter().copied().collect();
    let missing: Vec<_> = all.difference(&found).collect();
    assert!(missing.is_empty(), "{missing:?}");
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

#[test]
fn a_cancelled_statement_has_changed_nothing() {
    let outcomes = run_all("a_cancelled_statement_has_changed_nothing", 600, 4, 4);
    let cancelled: usize = outcomes.iter().map(|(_, o)| o.cancelled).sum();
    let finished: usize = outcomes.iter().map(|(_, o)| o.finished).sum();
    println!("{cancelled} cancelled, {finished} finished");
    assert!(cancelled > outcomes.len());
}

/// Statements that take long enough to be cancelled in the middle, on an idle computer.
#[test]
#[ignore = "measures time, run it alone and in release mode"]
fn a_cancelled_statement_ends_within_50_ms() {
    const LIMIT: Duration = Duration::from_millis(50);
    let mut outcomes = match std::env::var("FDB_CANCEL_ONLY").as_deref() {
        Ok("all pairs") => Vec::new(),
        _ => time_all(20_000, 6),
    };
    outcomes.extend(all_pairs(3_000, 8));
    outcomes.sort_by_key(|(_, outcome)| std::cmp::Reverse(outcome.slowest));
    println!("| Statement | Slowest ms | Cancelled | Finished before |");
    println!("| --- | --- | --- | --- |");
    for (name, outcome) in &outcomes {
        println!(
            "| {name} | {:.1} | {} | {} |",
            outcome.slowest.as_secs_f64() * 1e3,
            outcome.cancelled,
            outcome.finished
        );
    }
    let late: Vec<_> = outcomes.iter().filter(|(_, o)| o.slowest > LIMIT).collect();
    assert!(late.is_empty(), "{} statements are too slow", late.len());
}

/// Only cancels all statements, one at a time. [`run_all`] looks at what is left of them.
fn time_all(rows: usize, rounds: usize) -> Vec<(String, Outcome)> {
    const LONGEST: Duration = Duration::from_millis(700);
    let only = std::env::var("FDB_CANCEL_ONLY").unwrap_or_default();
    let template = TestDb::template(rows);
    let mut random = Random::new("time_all");
    let mut outcomes = Vec::new();
    for case in cases(rows).iter().filter(|case| case.sql.contains(&only)) {
        let started = Instant::now();
        let mut db = TestDb::copy_of(&template, true);
        db.sql(case.before);
        // A view of all pairs takes far longer.
        let start = Instant::now();
        let (result, _) = cancelled_after(&mut db.s, LONGEST, |s| s.execute(&case.sql));
        let time = start.elapsed();
        assert!(
            matches!(result, Ok(_) | Err(Error::Cancelled)),
            "{result:?}"
        );
        std::fs::remove_dir_all(db.close()).unwrap();
        // Cancelled or not, it is not late.
        if time < Duration::from_millis(5) {
            continue;
        }
        let mut outcome = Outcome::default();
        let mut open = None;
        for _ in 0..rounds {
            let mut db = open.take().unwrap_or_else(|| {
                let mut db = TestDb::copy_of(&template, true);
                db.sql(case.before);
                db
            });
            let delay = time.mul_f64(random.next());
            let (result, took) = cancelled_after(&mut db.s, delay, |s| s.execute(&case.sql));
            outcome.slowest = outcome.slowest.max(took);
            let cancelled = match result {
                Ok(_) => false,
                Err(Error::Cancelled) => true,
                Err(err) => panic!("{}: {err:?}", case.sql),
            };
            outcome.cancelled += usize::from(cancelled);
            outcome.finished += usize::from(!cancelled);
            if cancelled && case.before.is_empty() {
                open = Some(db);
            } else {
                std::fs::remove_dir_all(db.close()).unwrap();
            }
        }
        let name = format!("{} ({:.0} ms)", short(&case.sql), time.as_secs_f64() * 1e3);
        println!(
            "{name}: {:.1?}, {:.1?} for all",
            outcome.slowest,
            started.elapsed()
        );
        outcomes.push((name, outcome));
    }
    std::fs::remove_dir_all(template).unwrap();
    outcomes
}

fn short(sql: &str) -> String {
    let words: Vec<_> = sql.split_whitespace().collect();
    words.join(" ").chars().take(70).collect()
}

/// Views over all pairs of `rows` rows: creating them, and a commit that changes many pairs.
fn all_pairs(rows: usize, rounds: usize) -> Vec<(String, Outcome)> {
    let mut random = Random::new("all_pairs");
    // The copies of the other cases may not have reached the disk yet. Creating a view writes and
    // deletes temporary files, which would wait for that.
    let _ = Command::new("sync").status();
    let mut db = TestDb::open(new_dir("pairs"), true);
    db.sql(&format!(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT);
         INSERT INTO t SELECT i, i FROM generate_series(1, {rows}) AS x(i)"
    ));
    let mut outcomes = Vec::new();
    let mut cancel = |db: &mut TestDb, name: &str, sql: &str, longest: Duration| {
        let mut outcome = Outcome::default();
        for _ in 0..rounds {
            let delay = longest.mul_f64(random.next());
            let (result, took) = cancelled_after(&mut db.s, delay, |s| s.execute(sql).map(|_| ()));
            match result {
                Err(Error::Cancelled) => outcome.cancelled += 1,
                result => panic!("{name} after {delay:?}: {result:?}"),
            }
            outcome.slowest = outcome.slowest.max(took);
        }
        outcomes.push((name.to_string(), outcome));
    };
    let query = "SELECT a.id AS x, b.id AS y FROM t a, t b";
    for storage in ["", "IN MEMORY"] {
        let sql = format!("CREATE MATERIALIZED VIEW pairs {storage} AS {query}");
        let name = format!("creating all pairs {storage}");
        cancel(&mut db, &name, &sql, Duration::from_secs(5));
        assert!(db.db.list_views().is_empty());
    }
    db.sql("DELETE FROM t WHERE id > 300");
    for storage in ["", "IN MEMORY"] {
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW pairs {storage} AS {query}"
        ));
        let sql = format!("INSERT INTO t SELECT i, i FROM generate_series(1001, {rows}) AS x(i)");
        let name = format!("a commit to all pairs {storage}");
        cancel(&mut db, &name, &sql, Duration::from_millis(300));
        // It still works.
        db.sql("INSERT INTO t VALUES (5000, 1); DELETE FROM t WHERE id = 5000");
        assert_eq!(db.rows("SELECT COUNT(*) FROM pairs"), ["[Int64(90000)]"]);
        db.sql("DROP MATERIALIZED VIEW pairs");
    }
    std::fs::remove_dir_all(db.close()).unwrap();
    outcomes
}

#[test]
fn a_token_stays_cancelled_until_the_session_gets_a_new_one() {
    let template = TestDb::template(10);
    let mut db = TestDb::copy_of(&template, true);
    let prepared = db.s.prepare("SELECT 1").unwrap();
    db.sql("BEGIN; UPDATE t SET n = 0 WHERE id = 1");
    let token = CancelToken::new();
    db.s.set_cancel_token(Some(token.clone()));
    db.sql("SELECT 1");
    token.cancel();
    fn cancelled<T>(result: Result<T, Error>) {
        assert!(matches!(result, Err(Error::Cancelled)));
    }
    for _ in 0..2 {
        cancelled(db.s.execute("SELECT 1"));
        cancelled(db.s.execute("not even SQL"));
        cancelled(db.s.execute_batch("SELECT 1; SELECT 2"));
        cancelled(db.s.prepare("SELECT 1"));
        cancelled(db.s.execute_prepared(&prepared, &[]));
        cancelled(db.s.execute_stream("SELECT 1").map(|_| ()));
        cancelled(db.s.ingest_target("t").map(|_| ()));
        cancelled(db.s.apply_zset(&[]).map(|_| ()));
        cancelled(db.s.check_zset(&[]).map(|_| ()));
    }
    // The transaction is as it was.
    db.s.set_cancel_token(Some(CancelToken::new()));
    assert_eq!(db.rows("SELECT n FROM t WHERE id = 1"), ["[Int64(0)]"]);
    // Going back is always possible.
    db.s.set_cancel_token(Some(token.clone()));
    db.sql("ROLLBACK");
    assert!(!db.s.in_transaction());
    // A commit is not, and it ends the transaction.
    db.s.set_cancel_token(None);
    db.sql("BEGIN; UPDATE t SET n = 0 WHERE id = 1");
    db.s.set_cancel_token(Some(token));
    cancelled(db.s.execute("COMMIT"));
    assert!(!db.s.in_transaction());
    db.s.set_cancel_token(None);
    assert_eq!(db.rows("SELECT n FROM t WHERE id = 1"), ["[Int64(7)]"]);
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

#[test]
fn a_stream_ends_with_its_own_token_and_fails_with_that_of_the_session() {
    let template = TestDb::template(5_000);
    let mut db = TestDb::copy_of(&template, true);
    let query = "SELECT a.id FROM t a JOIN t b ON a.g = b.g";
    let session = CancelToken::new();
    db.s.set_cancel_token(Some(session.clone()));
    let own = CancelToken::new();
    {
        let mut other = db.s.execute_stream(query).unwrap();
        let mut stream = (db.s)
            .execute_stream_params_with_token(query, &[], own.clone())
            .unwrap();
        assert!(stream.next_batch().unwrap().is_ok());
        own.cancel();
        assert!(stream.next_batch().is_none());
        // It only ended that one.
        assert!(!session.is_cancelled());
        assert!(other.next_batch().unwrap().is_ok());
        other.cancel();
        assert!(other.next_batch().is_none() && !session.is_cancelled());
    }
    let mut stream = db.s.execute_stream(query).unwrap();
    assert!(stream.next_batch().unwrap().is_ok());
    session.cancel();
    assert!(!stream.cancel_token().is_cancelled());
    assert!(matches!(stream.next_batch(), Some(Err(Error::Cancelled))));
    assert!(stream.next_batch().is_none());
    drop(stream);
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

/// Never returns a row, so only a cancel ends it.
const ENDLESS: &str = "SELECT n FROM generate_series(1, 1000000000000) AS g (n) WHERE n < 0";

/// Cancel `token` from another thread `delay` after `work` begins.
fn cancel_during<T>(token: &CancelToken, delay: Duration, work: impl FnOnce() -> T) -> T {
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(delay);
            token.cancel();
        });
        work()
    })
}

/// Other than above, the token is cancelled while the stream looks for its next batch.
#[test]
fn a_stream_cancelled_during_a_batch_ends_like_one_cancelled_before_it() {
    let template = TestDb::template(5_000);
    let mut db = TestDb::copy_of(&template, true);
    let mut random = Random::new("during_a_batch");
    // The first one is cancelled in its source, the other one mostly in its join.
    let join = "SELECT a.id FROM t a JOIN t b ON a.g = b.g WHERE a.n + b.n < 0";
    for workers in [1, 4] {
        db.sql(&format!("SET worker_threads = {workers}"));
        for (query, endless) in [(ENDLESS, true), (join, false)] {
            for attempt in 0..20 {
                let what = format!("{query}, {workers} workers, attempt {attempt}");
                let delay = Duration::from_millis(5).mul_f64(random.next());

                let session = CancelToken::new();
                db.s.set_cancel_token(Some(session.clone()));
                let mut stream = db.s.execute_stream(query).unwrap();
                let end = cancel_during(&session, delay, || stream.next_batch());
                match end {
                    Some(Err(Error::Cancelled)) => {}
                    None if !endless => {}
                    end => panic!("{what}: {:?}", end.map(|b| b.map(|b| b.num_rows()))),
                }
                assert!(stream.next_batch().is_none(), "{what}");
                drop(stream);

                db.s.set_cancel_token(Some(CancelToken::new()));
                let mut stream = db.s.execute_stream(query).unwrap();
                let own = stream.cancel_token();
                let end = cancel_during(&own, delay, || stream.next_batch());
                assert!(end.is_none(), "{what}, own token: {:?}", end.unwrap().err());
                assert!(stream.next_batch().is_none(), "{what}, own token");
            }
        }
    }
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

#[test]
fn a_cancelled_stream_never_ends_as_if_it_were_complete() {
    const ROWS: usize = 60_000;
    let template = TestDb::template(10);
    let mut db = TestDb::copy_of(&template, true);
    db.sql(&format!(
        "CREATE TABLE many (id BIGINT PRIMARY KEY, s VARCHAR);
         INSERT INTO many SELECT i, 'some text ' || CAST(i AS VARCHAR) FROM generate_series(1, {ROWS}) AS x(i)"
    ));
    let mut random = Random::new("as_if_complete");
    for workers in [1, 4] {
        db.sql(&format!("SET worker_threads = {workers}"));
        let read = |s: &SqlSession| -> Result<usize, Error> {
            let mut rows = 0;
            for batch in s.execute_stream("SELECT id, s || 'x' FROM many")? {
                rows += batch?.num_rows();
            }
            Ok(rows)
        };
        // The first time, its pages are not in memory yet.
        assert_eq!(read(&db.s).unwrap(), ROWS);
        let start = Instant::now();
        assert_eq!(read(&db.s).unwrap(), ROWS);
        let time = start.elapsed();
        let (mut cancelled, mut complete) = (0, 0);
        for _ in 0..30 {
            let delay = time.mul_f64(random.next());
            match cancelled_after(&mut db.s, delay, |s| read(s)).0 {
                Ok(rows) => {
                    assert_eq!(rows, ROWS, "{workers} workers");
                    complete += 1;
                }
                Err(Error::Cancelled) => cancelled += 1,
                Err(err) => panic!("{err:?}"),
            }
        }
        println!("{workers} workers: {cancelled} cancelled, {complete} complete");
        assert!(cancelled > 0);
    }
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

/// It reads its query batch by batch, like a stream.
#[test]
fn a_cancelled_temporary_table_is_not_created_with_a_part_of_its_rows() {
    let template = TestDb::template(10);
    let mut db = TestDb::copy_of(&template, true);
    let mut random = Random::new("temporary_table");
    let sql = format!("CREATE TEMP TABLE own AS {ENDLESS}");
    for workers in [1, 4] {
        db.sql(&format!("SET worker_threads = {workers}"));
        for in_txn in [false, true] {
            for _ in 0..10 {
                if in_txn {
                    db.sql("BEGIN");
                }
                let delay = Duration::from_millis(5).mul_f64(random.next());
                let (result, _) = cancelled_after(&mut db.s, delay, |s| s.execute(&sql));
                let what = format!("{workers} workers, in_txn {in_txn}");
                assert!(
                    matches!(result, Err(Error::Cancelled)),
                    "{what}: {result:?}"
                );
                if in_txn {
                    db.sql("ROLLBACK");
                }
                assert!(db.s.execute("SELECT * FROM own").is_err(), "{what}");
            }
        }
    }
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

/// A table that exists cannot be dropped while another transaction is active.
#[test]
fn create_table_as_leaves_no_empty_table_behind() {
    let template = TestDb::template(3_000);
    let mut random = Random::new("create_table_as");
    let sql = "CREATE TABLE fresh AS SELECT id, n, s FROM t";
    for other in [false, true] {
        let mut db = TestDb::copy_of(&template, true);
        let start = Instant::now();
        db.sql(sql);
        let time = start.elapsed();
        let (mut cancelled, mut finished) = (0, 0);
        for _ in 0..20 {
            db.sql("DROP TABLE IF EXISTS fresh");
            let active = other.then(|| db.db.begin_owned_txn());
            let delay = time.mul_f64(random.next());
            let (result, _) = cancelled_after(&mut db.s, delay, |s| s.execute(sql).map(|_| ()));
            drop(active);
            match result {
                Ok(()) => {
                    finished += 1;
                    assert_eq!(db.rows("SELECT COUNT(*) FROM fresh"), ["[Int64(3000)]"]);
                }
                Err(Error::Cancelled) => {
                    cancelled += 1;
                    assert!(!db.db.table_exists("fresh"), "other transaction: {other}");
                }
                Err(err) => panic!("{err:?}"),
            }
        }
        println!("other transaction {other}: {cancelled} cancelled, {finished} finished");
        std::fs::remove_dir_all(db.close()).unwrap();
    }
    std::fs::remove_dir_all(template).unwrap();
}

/// The token is still set when the statement has ended.
#[test]
fn a_late_cancel_does_not_reach_what_was_finished() {
    let template = TestDb::template(100);
    let mut db = TestDb::copy_of(&template, true);
    for (name, storage) in [("a", ""), ("b", "IN MEMORY"), ("c", "REFRESH ASYNC")] {
        let query = "SELECT g, MAX(n) AS n FROM t GROUP BY g";
        let token = CancelToken::new();
        db.s.set_cancel_token(Some(token.clone()));
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW {name} {storage} AS {query}"
        ));
        token.cancel();
        // A commit computes the views, and is cancelled after that as well.
        let token = CancelToken::new();
        db.s.set_cancel_token(Some(token.clone()));
        db.sql("UPDATE t SET n = n + 1000");
        token.cancel();
        db.s.set_cancel_token(None);
        db.sql("UPDATE t SET n = n + 1000 WHERE id < 50");
        let data = db.data();
        let (_, view) = data.iter().find(|(view, _)| view == name).unwrap();
        let view = view.clone();
        assert!(view == db.rows(query), "{name}");
    }
    db.check_views();
    std::fs::remove_dir_all(db.close()).unwrap();
    std::fs::remove_dir_all(template).unwrap();
}

// ============================================================================
// Large sorts
// ============================================================================

/// Queries that keep many rows in memory to order them. `{rows}` has the numbers from 1 as `n`.
const SORTS: &[(&str, &str)] = &[
    ("numbers", "SELECT n FROM {rows} ORDER BY n * 7919 % 1009"),
    (
        "texts",
        "SELECT 'some text that is not inline ' || CAST(n * 7919 % 1009 AS VARCHAR) AS t, n
         FROM {rows} ORDER BY t DESC",
    ),
    (
        "mixed types",
        "SELECT n FROM {rows} ORDER BY CASE WHEN n % 2 = 0 THEN n * 7919 % 1009
         ELSE CAST(n * 7919 % 1009 AS DOUBLE) END",
    ),
    ("sorted", "SELECT n / 8 AS k, n FROM {rows} ORDER BY k DESC"),
    (
        "large limit",
        "SELECT n FROM {rows} ORDER BY n * 7919 % 1009 LIMIT 1000000",
    ),
    (
        "row number",
        "SELECT n, ROW_NUMBER() OVER (ORDER BY n * 7919 % 1009) FROM {rows}",
    ),
    (
        "partitions",
        "SELECT n, SUM(n) OVER (PARTITION BY n % 10 ORDER BY n * 7919 % 1000003),
            LAG(n) OVER (PARTITION BY n % 10 ORDER BY n * 7919 % 1000003) FROM {rows}",
    ),
    (
        "many partitions",
        "SELECT n, RANK() OVER (PARTITION BY n % 9973 ORDER BY n * 7919 % 1000003) FROM {rows}",
    ),
    (
        "frame",
        "SELECT n, MAX(n * 31 % 1009) OVER (ORDER BY n * 7919 % 1000003
            ROWS BETWEEN 50 PRECEDING AND 50 FOLLOWING) FROM {rows}",
    ),
    (
        "first text",
        "SELECT n, FIRST_VALUE('some text that is not inline ' || CAST(n AS VARCHAR))
            OVER (PARTITION BY n % 100 ORDER BY n * 7919 % 1000003) FROM {rows}",
    ),
    (
        "array",
        "SELECT n % 10, ARRAY_AGG(n ORDER BY n * 7919 % 1009) FROM {rows} GROUP BY n % 10 ORDER BY 1",
    ),
    (
        "distinct text",
        "SELECT n % 7, STRING_AGG(DISTINCT CAST(n % 10007 AS VARCHAR), ','
            ORDER BY CAST(n % 10007 AS VARCHAR)) FROM {rows} GROUP BY n % 7 ORDER BY 1",
    ),
];

/// A session with this memory limit and one worker, as an app has.
fn sorting(limit: usize) -> TestDb {
    let dir = new_dir("sort");
    let mut config = DbConfig::default();
    config.exec.memory_limit_bytes = limit;
    config.exec.worker_threads = 1;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let s = SqlSession::new(Arc::clone(&db));
    TestDb { dir, db, s }
}

fn over(sql: &str, rows: u64) -> String {
    let rows = format!("generate_series(1, {rows}) AS s (n)");
    sql.replace("{rows}", &rows)
}

/// The rows in their order, or the error.
fn stream(s: &SqlSession, sql: &str, token: CancelToken) -> fdb::Result<Vec<Vec<fdb::Value>>> {
    let mut stream = s.execute_stream_params_with_token(sql, &[], token)?;
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch() {
        batch?.append_rows(&mut rows)?;
    }
    Ok(rows)
}

/// How long after a cancellation each query of [`SORTS`] runs at most.
fn time_sorts(limit: usize, rounds: usize) -> Vec<(&'static str, Duration)> {
    let db = sorting(limit);
    // Until then, most of them have reached their memory limit a few times.
    let longest = Duration::from_millis((limit as u64 >> 20) * 20).min(Duration::from_secs(1));
    let mut random = Random::new("sorts");
    let sorts = SORTS.iter().map(|&(name, sql)| {
        let sql = over(sql, 1_000_000_000);
        let mut late = Duration::ZERO;
        for _ in 0..rounds {
            let token = CancelToken::new();
            let delay = longest.mul_f64(0.05 + 0.95 * random.next());
            let other = token.clone();
            let cancel = std::thread::spawn(move || {
                std::thread::sleep(delay);
                other.cancel();
                Instant::now()
            });
            let result = stream(&db.s, &sql, token);
            let end = Instant::now();
            let cancelled = cancel.join().unwrap();
            match result {
                Err(Error::Cancelled) => late = late.max(end - cancelled),
                // Aggregates keep all their values in memory.
                Err(Error::MemoryLimitExceeded { .. }) => {}
                other => panic!("{name}: {other:?}"),
            }
        }
        println!("{:4} MiB {name:16} {late:?}", limit >> 20);
        (name, late)
    });
    let times = sorts.collect();
    std::fs::remove_dir_all(db.close()).unwrap();
    times
}

#[test]
fn a_cancelled_sort_ends_before_it_is_complete() {
    // In a debug build, sorting this many rows takes seconds.
    for (name, late) in time_sorts(32 << 20, 1) {
        assert!(late < Duration::from_secs(1), "{name}: {late:?}");
    }
}

#[test]
#[ignore = "measures time, run it alone and in release mode"]
fn a_cancelled_sort_ends_within_50_ms() {
    let mut late = Vec::new();
    for limit in [8, 16, 64, 256] {
        let times = time_sorts(limit << 20, 5).into_iter();
        late.extend(
            times
                .filter(|(_, time)| *time > Duration::from_millis(50))
                .map(|(name, time)| (limit, name, time)),
        );
    }
    assert!(late.is_empty(), "{late:?}");
}

/// If somebody can cancel the thread, it uses another sort than the one of the standard library.
#[test]
fn equal_rows_have_the_same_order_whether_or_not_a_query_can_be_cancelled() {
    // In memory, and with several runs on disk.
    std::thread::scope(|scope| {
        for limit in [256 << 20, 8 << 20] {
            scope.spawn(move || {
                let mut db = sorting(limit);
                for (name, sql) in SORTS {
                    let sql = over(sql, 150_000);
                    let expected = match db.s.execute(&sql).unwrap() {
                        SqlResult::Query { rows, .. } => rows,
                        other => panic!("{name}: {other:?}"),
                    };
                    let rows = stream(&db.s, &sql, CancelToken::new()).unwrap();
                    assert!(rows == expected, "{name} with {} MiB", limit >> 20);
                    if *name == "numbers" {
                        let keys: Vec<_> = (0..rows.len())
                            .map(|i| match rows[i][0] {
                                fdb::Value::Int64(n) => (n * 7919 % 1009, n),
                                ref other => panic!("{other:?}"),
                            })
                            .collect();
                        // One worker reads the rows in their order.
                        assert!(keys.is_sorted());
                    }
                }
                std::fs::remove_dir_all(db.close()).unwrap();
            });
        }
    });
}

/// FI-30: cancelling a session's `CancelToken` concurrently while pulling from a `SqlBatchStream`
/// never returns `Ok(None)` or partial post-cancellation rows without `Error::Cancelled`.
#[test]
fn cancelled_session_stream_never_ends_with_partial_none() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = std::env::temp_dir().join(format!("fdb_fi30_post_cancel_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    cfg.exec.target_batch_size = 64;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut setup = SqlSession::new(Arc::clone(&db));
    setup
        .execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, pad VARCHAR NOT NULL)",
        )
        .unwrap();
    for base in (0..4000).step_by(500) {
        let vals: Vec<_> = (base..base + 500)
            .map(|i| format!("({i}, {}, 'payload_{i:020}')", i % 37))
            .collect();
        setup
            .execute(&format!("INSERT INTO items VALUES {}", vals.join(", ")))
            .unwrap();
    }
    drop(setup);

    let queries = [
        ("scan", "SELECT id, pad FROM items", 4000usize),
        (
            "filter_scan",
            "SELECT id, pad FROM items WHERE g >= 0",
            4000usize,
        ),
        ("agg", "SELECT g, COUNT(*) FROM items GROUP BY g", 37usize),
    ];

    let mut cancelled_count = 0usize;
    let mut completed_count = 0usize;
    let mut s = SqlSession::new(Arc::clone(&db));

    for round in 0..1200 {
        let (name, sql, expected_rows) = queries[round % queries.len()];
        let token = CancelToken::new();
        s.set_cancel_token(Some(token.clone()));

        let trigger = token.clone();
        let done = Arc::new(AtomicBool::new(false));
        let done_bg = Arc::clone(&done);
        let delay_us = (round % 40) as u64 * 15;
        let canceller = std::thread::spawn(move || {
            if delay_us > 0 {
                std::thread::sleep(Duration::from_micros(delay_us));
            }
            if !done_bg.load(Ordering::Acquire) {
                trigger.cancel();
            }
        });

        let mut rows_seen = 0usize;
        let mut saw_cancelled = false;
        match s.execute_stream(sql) {
            Ok(mut stream) => {
                while let Some(res) = stream.next_batch() {
                    match res {
                        Ok(batch) => rows_seen += batch.num_rows(),
                        Err(Error::Cancelled) => {
                            saw_cancelled = true;
                            break;
                        }
                        Err(err) => panic!("{name} round {round}: unexpected error {err:?}"),
                    }
                }
            }
            Err(Error::Cancelled) => saw_cancelled = true,
            Err(err) => panic!("{name} round {round}: unexpected open error {err:?}"),
        }
        done.store(true, Ordering::Release);
        canceller.join().unwrap();

        if saw_cancelled {
            cancelled_count += 1;
        } else {
            // If the stream ended with `Ok(None)`, it MUST have delivered every single row —
            // never a truncated result after session cancellation!
            assert_eq!(
                rows_seen, expected_rows,
                "{name} round {round}: stream returned Ok(None) with {rows_seen}/{expected_rows} rows"
            );
            completed_count += 1;
        }
    }
    assert!(
        cancelled_count > 50,
        "expected substantial cancellations (got {cancelled_count} cancelled, {completed_count} completed)"
    );
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// FI-34a: `Database::create_index_with_cancel` stops promptly on pre-cancelled and concurrently
/// cancelled tokens, leaving the table intact and reclaiming pages cleanly on checkpoint.
#[test]
fn create_index_with_cancel_stops_and_reclaims_cleanly() {
    use fdb::{ColumnDef, DataType, Value};
    use std::sync::atomic::AtomicBool;

    let dir = new_dir("fi34a_create_index_cancel");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "big",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("v", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Pre-cancelled token fails immediately without creating the index.
    let pre = CancelToken::new();
    pre.cancel();
    let err = db
        .create_index_with_cancel("idx_pre", tid, vec![1], false, &pre)
        .unwrap_err();
    assert!(
        matches!(err, Error::Cancelled),
        "expected Cancelled, got {err:?}"
    );
    assert!(!db.index_exists("idx_pre"));

    // Populate enough rows so an index build takes measurable time.
    let total_rows = 40_000i64;
    for chunk in 0..40 {
        let mut txn = db.begin_txn();
        for i in 0..1_000i64 {
            let id = chunk * 1_000 + i;
            txn.insert(
                tid,
                vec![
                    Value::Int64(id),
                    Value::Int64((id * 2654435761) & 0xFFFF),
                    Value::VarChar(format!("payload-{id:08}")),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }

    // Repeatedly start an index build and cancel it from another thread until we observe a
    // mid-build cancellation.
    let mut saw_cancel = false;
    for attempt in 0..30 {
        let token = CancelToken::new();
        let trigger = token.clone();
        let done = Arc::new(AtomicBool::new(false));
        let done_bg = Arc::clone(&done);
        let delay = Duration::from_micros((attempt as u64) * 500);
        let canceller = std::thread::spawn(move || {
            if !delay.is_zero() {
                std::thread::sleep(delay);
            }
            if !done_bg.load(Ordering::Acquire) {
                trigger.cancel();
            }
        });
        let name = format!("idx_cancel_{attempt}");
        let res = db.create_index_with_cancel(&name, tid, vec![1, 2], false, &token);
        done.store(true, Ordering::Release);
        canceller.join().unwrap();
        match res {
            Err(Error::Cancelled) => {
                assert!(!db.index_exists(&name));
                saw_cancel = true;
                break;
            }
            Ok(_) => {
                db.drop_index(&name).unwrap();
            }
            Err(err) => panic!("unexpected error: {err:?}"),
        }
    }
    assert!(saw_cancel, "expected at least one mid-build cancellation");

    // Checkpoint reclaims any abandoned pages; building with an uncancelled token succeeds.
    db.checkpoint().unwrap();
    let ok_token = CancelToken::new();
    let idx_id = db
        .create_index_with_cancel("idx_ok", tid, vec![1], false, &ok_token)
        .unwrap();
    assert!(db.index_exists("idx_ok"));
    assert_eq!(db.index_by_name("idx_ok").unwrap().index_id, idx_id);

    // Table still has all rows and passes pax-inspect verify after checkpoint & close.
    let mut session = SqlSession::new(Arc::clone(&db));
    assert_eq!(
        session.execute("SELECT COUNT(*) FROM big").unwrap(),
        SqlResult::Query {
            columns: vec![fdb::ColumnMeta::new("count", DataType::Int64, false)],
            rows: vec![vec![Value::Int64(total_rows)]],
        }
    );
    drop(session);
    db.checkpoint().unwrap();
    drop(db);

    let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .args([dir.to_str().unwrap(), "verify"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "pax-inspect verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
