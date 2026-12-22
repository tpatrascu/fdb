//! Expiry of unused views, with a clock the tests move and sweeps they run themselves.

use super::*;
use crate::SqlSession;

const TTL: u64 = 1000;

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
    table: TableId,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_view_ttl_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut fx = Self {
            dir,
            db,
            table: TableId(0),
        };
        fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)");
        fx.sql("INSERT INTO t VALUES (1, 10), (2, 20)");
        fx.table = fx.db.table_id("t").unwrap();
        fx
    }

    /// A fixture with view `v`, which has the TTL.
    fn with_view(name: &str) -> Self {
        let fx = Self::new(name);
        fx.sql(&format!(
            "CREATE MATERIALIZED VIEW v WITH (ttl_secs = {TTL}) AS SELECT id, n FROM t"
        ));
        fx
    }

    fn session(&self) -> SqlSession {
        SqlSession::new(Arc::clone(&self.db))
    }

    fn sql(&self, sql: &str) {
        self.session()
            .execute(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn pass(&self, secs: u64) {
        self.db.views.usage_clock().skip(Duration::from_secs(secs));
    }

    fn sweep(&self) {
        self.db.view_ttl.sweep();
    }

    fn exists(&self, name: &str) -> bool {
        self.db.get_view(name).is_some()
    }

    /// Whether `op` restarts the idle time of `v`.
    fn is_use(&self, op: impl FnOnce(&Self)) -> bool {
        self.db.get_view("v").unwrap().usage().touch();
        self.pass(TTL / 2);
        op(self);
        let idle = self.db.view_ttl("v").unwrap().unwrap().idle;
        idle < Duration::from_secs(TTL / 2)
    }

    fn close(self) {
        assert!(Arc::into_inner(self.db).is_some(), "database still shared");
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn a_view_expires_after_its_ttl_and_not_before() {
    let fx = Fixture::with_view("expires");
    fx.pass(TTL - 60);
    fx.sweep();
    assert!(fx.exists("v"));
    fx.pass(60);
    fx.sweep();
    assert!(!fx.exists("v"));
    let stats = fx.db.stats().view_ttl;
    assert_eq!((stats.expired, stats.failures), (1, 0));
    assert_eq!(stats.last_expired.as_deref(), Some("v"));
    // The name is free again.
    fx.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM t");
    fx.pass(100 * TTL);
    fx.sweep();
    assert!(fx.exists("v"), "a view without a TTL never expires");
    fx.close();
}

#[test]
fn every_user_operation_is_use() {
    let fx = Fixture::with_view("uses");
    let db = &fx.db;
    assert!(fx.is_use(|fx| fx.sql("SELECT * FROM v")));
    assert!(fx.is_use(|fx| fx.sql("SELECT COUNT(*) FROM v WHERE id = 1")));
    assert!(fx.is_use(|fx| fx.sql("SELECT * FROM v WHERE FALSE")));
    assert!(fx.is_use(|fx| fx.sql("EXPLAIN ANALYZE SELECT * FROM v")));
    assert!(fx.is_use(|fx| fx.sql("INSERT INTO t SELECT id + 100, n FROM v WHERE id = 1")));
    assert!(fx.is_use(|_| _ = db.get_view("v").unwrap().snapshot_output().unwrap()));
    assert!(fx.is_use(|_| _ = db.get_view("v").unwrap().materialize_rows().unwrap()));
    assert!(fx.is_use(|_| _ = db.wait_for_view_commit_ts("v", 1, None).unwrap()));
    assert!(fx.is_use(|_| _ = db.open_view_cdc_reader("v").unwrap()));
    assert!(fx.is_use(|_| _ = db.checkpoint_view("v").unwrap()));
    assert!(fx.is_use(|fx| {
        fx.sql("ALTER MATERIALIZED VIEW v SET CDC RETENTION (min_retention_secs = 1)")
    }));
    assert!(fx.is_use(|fx| fx.sql("ALTER MATERIALIZED VIEW v RESET CDC RETENTION")));
    assert!(
        fx.is_use(|fx| { fx.sql(&format!("ALTER MATERIALIZED VIEW v SET (ttl_secs = {TTL})")) })
    );
    assert!(
        fx.is_use(|fx| { fx.sql("CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT id FROM t") })
    );
    // A delta for the view, but not looking it up.
    let empty = |view: &str| crate::IngestDelta {
        target: db.ingest_target(view).unwrap(),
        rows: crate::ExecBatch::new(arrow_array::RecordBatch::new_empty(Arc::clone(
            db.ingest_target(view).unwrap().schema(),
        ))),
    };
    let push = |delta| _ = db.begin_owned_txn().apply_zset(&[delta]).unwrap();
    assert!(fx.is_use(|_| push(empty("v"))));
    assert!(!fx.is_use(|_| _ = db.ingest_target("v").unwrap()));
    let (slot, _snap) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    assert!(fx.is_use(|_| db.drop_cdc_slot("s", slot.generation).unwrap()));
    fx.close();
}

#[test]
fn engine_work_and_inspection_are_not_use() {
    let fx = Fixture::with_view("not_uses");
    let db = &fx.db;
    assert!(!fx.is_use(|fx| fx.sql("INSERT INTO t VALUES (3, 30)")));
    assert!(!fx.is_use(|fx| fx.sql("UPDATE t SET n = 5 WHERE id = 3")));
    assert!(!fx.is_use(|_| _ = db.checkpoint().unwrap()));
    assert!(!fx.is_use(|fx| { fx.sql("CREATE MATERIALIZED VIEW dependent AS SELECT id FROM v") }));
    assert!(!fx.is_use(|fx| fx.sql("EXPLAIN SELECT * FROM v")));
    assert!(!fx.is_use(|fx| fx.sql("EXPLAIN DBSP SELECT * FROM v")));
    assert!(!fx.is_use(|fx| fx.sql("SHOW TABLES")));
    assert!(!fx.is_use(|fx| fx.sql("DESCRIBE v")));
    assert!(!fx.is_use(|fx| _ = fx.session().prepare("SELECT * FROM v").unwrap()));
    assert!(!fx.is_use(|_| _ = db.view_ttl("v").unwrap()));
    assert!(!fx.is_use(|_| _ = db.stats()));
    fx.close();
}

#[test]
fn a_failed_operation_is_not_use() {
    let fx = Fixture::with_view("failed");
    assert!(!fx.is_use(|fx| {
        fx.session()
            .execute("SELECT 1 / (n - 10) FROM v")
            .expect_err("division by zero");
    }));
    assert!(!fx.is_use(|fx| {
        fx.db
            .advance_view_event_time("v", 1)
            .expect_err("the view has no event time");
    }));
    fx.close();
}

#[test]
fn source_writes_do_not_keep_a_view() {
    let fx = Fixture::with_view("source_writes");
    for i in 0..20 {
        fx.pass(TTL / 10);
        fx.sql(&format!("INSERT INTO t VALUES ({}, 1)", 100 + i));
        fx.sweep();
    }
    assert!(!fx.exists("v"));
    fx.close();
}

#[test]
fn an_open_stream_keeps_its_view() {
    let fx = Fixture::with_view("stream");
    let session = fx.session();
    let mut stream = session.execute_stream("SELECT id FROM v").unwrap();
    fx.pass(2 * TTL);
    fx.sweep();
    assert!(fx.exists("v"));
    assert_eq!(stream.next_batch().unwrap().unwrap().batch.num_rows(), 2);
    drop(stream);
    fx.sweep();
    assert!(fx.exists("v"), "the idle time starts when the stream ends");
    fx.pass(TTL);
    fx.sweep();
    assert!(!fx.exists("v"));
    drop(session);
    fx.close();
}

#[test]
fn an_open_subscription_and_a_slot_keep_their_view() {
    let fx = Fixture::with_view("subscribers");
    let reader = fx.db.open_view_cdc_reader("v").unwrap();
    fx.pass(2 * TTL);
    fx.sweep();
    assert!(fx.exists("v"));
    drop(reader);

    let (slot, snapshot) = fx.db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    drop(snapshot);
    for _ in 0..3 {
        fx.pass(2 * TTL);
        fx.sweep();
        assert!(fx.exists("v"));
    }
    fx.db.drop_cdc_slot("s", slot.generation).unwrap();
    fx.sweep();
    assert!(fx.exists("v"), "the slot was a use until now");
    fx.pass(TTL);
    fx.sweep();
    assert!(!fx.exists("v"));
    fx.close();
}

#[test]
fn dependents_expire_before_the_views_they_read() {
    let fx = Fixture::with_view("dependents");
    fx.sql("CREATE MATERIALIZED VIEW w AS SELECT id FROM v");
    fx.pass(2 * TTL);
    fx.sweep();
    assert!(fx.exists("v"), "a dependent without a TTL keeps its source");

    fx.sql(&format!("ALTER MATERIALIZED VIEW w SET (ttl_secs = {TTL})"));
    fx.sweep();
    assert!(fx.exists("v") && fx.exists("w"));
    fx.pass(TTL);
    fx.sweep();
    assert!(!fx.exists("w") && !fx.exists("v"), "both in one sweep");
    assert_eq!(fx.db.stats().view_ttl.expired, 2);
    fx.close();
}

#[test]
fn a_use_that_starts_during_the_decision_waits_for_it() {
    let fx = Fixture::with_view("race");
    let view = fx.db.get_view("v").unwrap();
    fx.pass(TTL);
    assert!(view.usage().is_expired());

    // The use wins: it ended after the sweeper looked and before it closed the view.
    drop(view.usage().begin().unwrap());
    assert!(fx.db.view_dropper.begin_expiry(&view).unwrap().is_none());
    fx.sql("SELECT * FROM v");

    // Expiry wins: the reader waits for the registry lock, then finds the view gone.
    fx.pass(TTL);
    let prepared = fx.session().prepare("SELECT * FROM v").unwrap();
    let pending = fx.db.view_dropper.begin_expiry(&view).unwrap().unwrap();
    assert!(fx.db.use_view("v").is_err());
    let err = fx.session().execute_prepared(&prepared, &[]).unwrap_err();
    assert!(err.to_string().contains("dropped or replaced"), "{err}");
    let err = fx
        .session()
        .execute("CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT id FROM t")
        .unwrap_err();
    assert!(err.to_string().contains("being dropped"), "{err}");
    assert!(fx.db.view_dropper.finish(pending).unwrap());
    // A handle still reads the last contents, as after DROP.
    assert_eq!(view.materialize_rows().unwrap().len(), 2);
    drop((view, prepared));
    fx.close();
}

#[test]
fn a_drop_that_fails_before_it_is_logged_is_tried_again() {
    let fx = Fixture::with_view("retry");
    let view = fx.db.get_view("v").unwrap();
    fx.pass(TTL);
    let refused: Result<Option<_>> = fx.db.views.begin_expiry(
        &view,
        || true,
        |_| Err::<(), _>(Error::SqlExec("injected".into())),
    );
    assert!(refused.is_err());
    assert_eq!(view.materialize_rows().unwrap().len(), 2);
    assert!(!view.is_dropped());
    fx.sql("INSERT INTO t VALUES (3, 30)");
    fx.sql("SELECT * FROM v");
    fx.pass(TTL);
    fx.sweep();
    assert!(!fx.exists("v"));
    drop(view);
    fx.close();
}

#[test]
fn a_drop_that_fails_after_it_is_logged_is_counted_and_kept_consistent() {
    let fx = Fixture::with_view("late_failure");
    let vid = fx.db.get_view("v").unwrap().view_id();
    fx.pass(TTL);
    *fx.db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
        Err(std::io::Error::other("injected wal sync fault"))
    }));
    fx.sweep();
    let stats = fx.db.stats().view_ttl;
    assert_eq!((stats.expired, stats.failures), (0, 1));
    assert!(stats.last_error.unwrap().contains("injected"));
    assert!(!fx.exists("v"));
    // A reopen may bring the view back, so its history must still be there.
    assert!(fx.db.cdc.test_view_pins(vid).1.is_some());
    fx.sweep();
    assert_eq!(fx.db.stats().view_ttl.failures, 1);
    fx.close();
}

#[test]
fn the_ttl_writes_nothing_between_create_and_expiry() {
    let fx = Fixture::with_view("no_writes");
    let session = fx.session();
    let mut session_reads = session;
    let lsn = fx.db.stats().current_lsn;
    for _ in 0..50 {
        fx.pass(TTL / 10);
        session_reads.execute("SELECT * FROM v").unwrap();
        fx.sweep();
    }
    assert_eq!(fx.db.stats().current_lsn, lsn);
    fx.pass(TTL - 1);
    fx.sweep();
    assert_eq!(fx.db.stats().current_lsn, lsn);
    drop(session_reads);
    fx.close();
}

#[test]
fn a_forgotten_reader_of_a_dropped_view_holds_no_state() {
    let fx = Fixture::with_view("forgotten");
    let reader = fx.db.open_view_cdc_reader("v").unwrap();
    let weak = Arc::downgrade(&fx.db.get_view("v").unwrap());
    assert!(fx.db.drop_view("v").unwrap());
    assert!(weak.upgrade().is_none());
    drop(reader);
    fx.close();
}

#[test]
fn an_async_view_expires_and_its_worker_stops() {
    let fx = Fixture::new("async");
    fx.sql(&format!(
        "CREATE MATERIALIZED VIEW a REFRESH ASYNC WITH (ttl_secs = {TTL}) AS \
         SELECT n, COUNT(*) AS c FROM t GROUP BY n"
    ));
    fx.sql("INSERT INTO t VALUES (3, 10)");
    fx.pass(TTL);
    fx.sweep();
    assert!(!fx.exists("a"));
    fx.sql("INSERT INTO t VALUES (4, 10)");
    let _ = fx.table;
    fx.close();
}
