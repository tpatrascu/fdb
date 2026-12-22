//! The TTL of materialized views: syntax, API, reopen, and expiry by the real thread.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession};

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fdb_viewttl_{name}_{}_{n}", std::process::id()));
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

fn open(dir: &Path) -> SqlSession {
    SqlSession::new(Arc::new(
        Database::open(dir, DbConfig::default()).unwrap_or_else(|e| panic!("open: {e}")),
    ))
}

fn close(s: SqlSession) {
    let db = Arc::clone(s.db());
    drop(s);
    assert!(Arc::into_inner(db).is_some(), "still shared");
}

fn setup(dir: &Path) -> SqlSession {
    let mut s = open(dir);
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL); \
         INSERT INTO t VALUES (1, 10), (2, 20)",
    )
    .unwrap();
    s
}

fn ttl(s: &SqlSession, view: &str) -> Option<u64> {
    s.db().view_ttl(view).unwrap().map(|t| t.ttl.as_secs())
}

fn count(s: &mut SqlSession, sql: &str) -> usize {
    match s.execute(sql).unwrap() {
        SqlResult::Query { rows, .. } => rows.len(),
        other => panic!("{other:?}"),
    }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn create_accepts_the_clauses_in_any_order() {
    let dir = TestDir::new("syntax");
    let mut s = setup(&dir);
    s.execute("CREATE MATERIALIZED VIEW a WITH (ttl_secs = 100) AS SELECT id FROM t")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW b REFRESH ASYNC WITH (ttl_secs = 200) AS SELECT id FROM t")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW c WITH (TTL_SECS = 300) REFRESH SYNC AS SELECT id FROM t")
        .unwrap();
    // This WITH belongs to the query.
    s.execute(
        "CREATE MATERIALIZED VIEW d AS WITH ttl_secs AS (SELECT id FROM t) SELECT id FROM ttl_secs",
    )
    .unwrap();
    assert_eq!(ttl(&s, "a"), Some(100));
    assert_eq!(ttl(&s, "b"), Some(200));
    assert_eq!(ttl(&s, "c"), Some(300));
    assert_eq!(ttl(&s, "d"), None);
    let b = s.db().get_view("b").unwrap();
    assert_eq!(b.refresh_mode(), fdb::ViewRefreshMode::Async);
    drop(b);
    for v in ["a", "b", "c", "d"] {
        assert_eq!(count(&mut s, &format!("SELECT * FROM {v}")), 2, "{v}");
    }
}

#[test]
fn bad_options_are_refused() {
    let dir = TestDir::new("bad_syntax");
    let mut s = setup(&dir);
    for (clause, expected) in [
        ("WITH (ttl_secs = 0)", "RESET"),
        ("WITH (ttl_secs = -1)", "ttl_secs"),
        ("WITH (ttl_secs = 4294967296)", "at most"),
        ("WITH (ttl_secs)", "ttl_secs"),
        ("WITH ()", "ttl_secs"),
        ("WITH (other = 1)", "ttl_secs"),
        ("WITH (ttl_secs = 1, ttl_secs = 2)", "ttl_secs"),
        ("WITH (ttl_secs = 1) WITH (ttl_secs = 2)", "twice"),
        ("REFRESH SYNC REFRESH SYNC", "twice"),
        ("REFRESH NEVER", "SYNC or ASYNC"),
    ] {
        let err = s
            .execute(&format!(
                "CREATE MATERIALIZED VIEW v {clause} AS SELECT id FROM t"
            ))
            .expect_err(clause);
        assert!(err.to_string().contains(expected), "{clause}: {err}");
        assert!(s.db().get_view("v").is_none());
    }
    s.execute("CREATE MATERIALIZED VIEW v AS SELECT id FROM t")
        .unwrap();
    for sql in [
        "ALTER MATERIALIZED VIEW v SET (ttl_secs = 0)",
        "ALTER MATERIALIZED VIEW v SET (ttl_secs = 5) x",
        "ALTER MATERIALIZED VIEW v SET (nope = 5)",
        "ALTER MATERIALIZED VIEW v RESET (nope)",
        "ALTER MATERIALIZED VIEW v RESET (ttl_secs = 5)",
        "ALTER MATERIALIZED VIEW nope SET (ttl_secs = 5)",
    ] {
        s.execute(sql).expect_err(sql);
    }
    assert_eq!(ttl(&s, "v"), None);
    s.execute("BEGIN").unwrap();
    s.execute("ALTER MATERIALIZED VIEW v SET (ttl_secs = 5)")
        .expect_err("inside a transaction");
    s.execute("ROLLBACK").unwrap();
}

#[test]
fn the_api_sets_and_reports_a_ttl() {
    let dir = TestDir::new("api");
    let mut s = setup(&dir);
    s.execute("CREATE MATERIALIZED VIEW v AS SELECT id FROM t")
        .unwrap();
    let db = Arc::clone(s.db());
    db.set_view_ttl("v", Some(Duration::from_millis(5_500)))
        .unwrap();
    assert_eq!(ttl(&s, "v"), Some(6), "rounded up");
    db.set_view_ttl("v", None).unwrap();
    assert_eq!(db.view_ttl("v").unwrap(), None);
    for bad in [Duration::ZERO, Duration::from_secs(1 << 32)] {
        assert!(matches!(
            db.set_view_ttl("v", Some(bad)),
            Err(Error::InvalidConfig(_))
        ));
    }
    assert!(db.set_view_ttl("nope", None).is_err());
    assert!(db.view_ttl("nope").is_err());
}

/// The TTL must not be part of what checkpoints and slots compare on open.
#[test]
fn a_changed_ttl_survives_reopen_next_to_a_checkpoint_and_a_slot() {
    let dir = TestDir::new("reopen");
    let mut s = setup(&dir);
    s.execute("CREATE MATERIALIZED VIEW v WITH (ttl_secs = 100) AS SELECT id, n FROM t")
        .unwrap();
    s.db().checkpoint_view("v").unwrap();
    let (_, snapshot) = s
        .db()
        .create_view_cdc_slot_with_snapshot("slot", "v")
        .unwrap();
    drop(snapshot);
    s.execute("ALTER MATERIALIZED VIEW v SET (ttl_secs = 500)")
        .unwrap();
    close(s);

    let mut s = open(&dir);
    let restored = s.db().view_ttl("v").unwrap().unwrap();
    assert_eq!(restored.ttl.as_secs(), 500);
    assert!(restored.idle < Duration::from_secs(60), "{restored:?}");
    s.execute("INSERT INTO t VALUES (3, 30)").unwrap();
    assert_eq!(count(&mut s, "SELECT * FROM v"), 3);
    s.execute("ALTER MATERIALIZED VIEW v RESET (ttl_secs)")
        .unwrap();
    s.db().checkpoint().unwrap();
    close(s);

    let mut s = open(&dir);
    assert_eq!(ttl(&s, "v"), None);
    assert_eq!(count(&mut s, "SELECT * FROM v"), 3);
}

#[test]
fn the_thread_drops_an_unused_view_for_good() {
    let dir = TestDir::new("thread");
    let mut s = setup(&dir);
    s.execute("CREATE MATERIALIZED VIEW keep AS SELECT id FROM t")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW v WITH (ttl_secs = 1) AS SELECT id FROM t")
        .unwrap();
    let id = s.db().get_view("v").unwrap().view_id();
    let db = Arc::clone(s.db());
    wait_until("expiry", || db.stats().view_ttl.expired == 1);
    assert!(db.get_view("v").is_none());
    let err = s.execute("SELECT * FROM v").unwrap_err().to_string();
    assert!(err.contains('v'), "{err}");
    drop(db);
    close(s);

    let s = open(&dir);
    assert!(s.db().get_view("v").is_none());
    assert!(s.db().get_view("keep").is_some());
    let left: Vec<_> = std::fs::read_dir(dir.join("views"))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.contains(&id.0.to_string()))
        .collect();
    assert!(left.is_empty(), "files of the expired view: {left:?}");
}

#[test]
fn a_shorter_ttl_takes_effect_at_once() {
    let dir = TestDir::new("shorter");
    let mut s = setup(&dir);
    // The thread would sleep for a minute with this TTL alone.
    s.execute("CREATE MATERIALIZED VIEW v WITH (ttl_secs = 100000) AS SELECT id FROM t")
        .unwrap();
    s.execute("ALTER MATERIALIZED VIEW v SET (ttl_secs = 1)")
        .unwrap();
    let db = Arc::clone(s.db());
    wait_until("expiry", || db.get_view("v").is_none());
}

#[test]
fn the_ttl_applies_again_after_reopen() {
    let dir = TestDir::new("after_reopen");
    let mut s = setup(&dir);
    s.execute("CREATE MATERIALIZED VIEW v WITH (ttl_secs = 2) AS SELECT id FROM t")
        .unwrap();
    close(s);
    let s = open(&dir);
    assert!(s.db().get_view("v").is_some());
    let db = Arc::clone(s.db());
    wait_until("expiry", || db.get_view("v").is_none());
}

/// Readers, DDL and checkpoints against expiry. A statement that found the view either finishes
/// with the right rows or fails because the view is gone.
#[test]
fn expiry_races_with_readers_ddl_and_checkpoints() {
    let dir = TestDir::new("races");
    let s = setup(&dir);
    let db = Arc::clone(s.db());
    drop(s);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for reader in 0..2 {
            let (db, stop) = (&db, &stop);
            scope.spawn(move || {
                let mut s = SqlSession::new(Arc::clone(db));
                while !stop.load(Ordering::Relaxed) {
                    match s.execute("SELECT id FROM v") {
                        Ok(SqlResult::Query { rows, .. }) => assert_eq!(rows.len(), 2),
                        Ok(other) => panic!("{other:?}"),
                        Err(err) => {
                            let text = err.to_string();
                            assert!(text.contains('v'), "{text}");
                        }
                    }
                    std::thread::sleep(Duration::from_millis(400 + 700 * reader));
                }
            });
        }
        let (db, stop) = (&db, &stop);
        scope.spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                db.checkpoint().unwrap();
                std::thread::sleep(Duration::from_millis(30));
            }
        });
        let mut s = SqlSession::new(Arc::clone(db));
        let end = Instant::now() + Duration::from_secs(8);
        let mut round = 0;
        while Instant::now() < end {
            round += 1;
            s.execute(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS v WITH (ttl_secs = 1) AS \
                 SELECT id FROM t",
            )
            .map(drop)
            .unwrap_or_else(|e| assert!(e.to_string().contains("being dropped"), "{e}"));
            let _ = s.execute("CREATE MATERIALIZED VIEW w WITH (ttl_secs = 1) AS SELECT id FROM v");
            std::thread::sleep(Duration::from_millis(if round % 3 == 0 {
                2100
            } else {
                50
            }));
            let _ = db.drop_view("w");
            if round % 5 == 0 {
                let _ = db.drop_view("v");
            }
        }
        stop.store(true, Ordering::Relaxed);
    });
    assert_eq!(db.stats().view_ttl.failures, 0);
    drop(db);
    close(open(&dir));
}
