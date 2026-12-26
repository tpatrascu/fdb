//! Panics in the work of views. A bug that the query of one view triggers must not stop the writes
//! to a table that others use, and must not tell its user what only the host may see.

use std::collections::BTreeMap;

use super::*;
use crate::dbsp::ops::extract_row_values;
use crate::panics::{SECRET, panic_at_nth};
use crate::{EvictionReason, SqlResult, SqlSession};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_panic_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let fx = Self {
            db: Self::open(&dir),
            dir,
        };
        fx.host("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, s VARCHAR)");
        fx.host("CREATE TABLE u (g BIGINT PRIMARY KEY, name VARCHAR)");
        fx.host("INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, NULL)");
        fx.host("INSERT INTO u VALUES (1, 'one'), (3, 'three')");
        fx.host("CREATE USER app");
        fx.host("GRANT CREATE VIEW ON DATABASE TO app");
        fx.host("GRANT SELECT, INSERT ON t TO app");
        fx.host("GRANT SELECT ON u TO app");
        fx
    }

    fn open(dir: &std::path::Path) -> Arc<Database> {
        let mut config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        config.exec.in_memory_view_user_budget_bytes = 2 << 20;
        Arc::new(Database::open(dir, config).unwrap())
    }

    fn session(&self, user: Option<&str>) -> SqlSession {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session.set_user(user).unwrap();
        session
    }

    fn host(&self, sql: &str) {
        let result = self.session(None).execute(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn app(&self, sql: &str) {
        let result = self.session(Some("app")).execute(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn rows(&self, sql: &str) -> Result<Vec<String>> {
        let SqlResult::Query { rows, .. } = self.session(None).execute(sql)? else {
            panic!("expected rows")
        };
        let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
        rows.sort();
        Ok(rows)
    }

    fn check(&self, name: &str, query: &str) {
        assert_eq!(
            self.rows(&format!("SELECT * FROM {name}")).unwrap(),
            self.rows(query).unwrap(),
            "{name}: {query}"
        );
    }

    /// The bytes that the views of `app` use together.
    fn pool_used(&self) -> usize {
        let pools = self.db.view_memory.user_pools();
        pools.iter().map(|pool| pool.used_bytes).sum()
    }

    fn close(self) {
        assert!(Arc::into_inner(self.db).is_some(), "database still shared");
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const FILTER: &str = "SELECT id, s FROM t WHERE g > 0";
const SUM: &str = "SELECT g, COUNT(*) AS c, SUM(id) AS n FROM t GROUP BY g";

const QUERIES: [&str; 10] = [
    FILTER,
    "SELECT g, COUNT(*) AS c, SUM(id) AS n, MIN(s) AS m FROM t GROUP BY g",
    "SELECT t.id, u.name FROM t JOIN u ON t.g = u.g",
    "SELECT t.id, u.name FROM t FULL JOIN u ON t.g = u.g",
    "SELECT id FROM t WHERE g IN (SELECT g FROM u)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.g = t.g)",
    "SELECT DISTINCT g FROM t",
    "SELECT id, g FROM t ORDER BY g DESC, id LIMIT 3",
    "SELECT id, SUM(id) OVER (PARTITION BY g ORDER BY id) AS r FROM t",
    "WITH RECURSIVE r(n) AS (SELECT id FROM t UNION SELECT n + 1 FROM r WHERE n < 5) \
     SELECT n FROM r",
];

/// The next point to panic at. Leaves some out where there are many.
fn after(nth: usize) -> usize {
    nth + 1 + nth / 20
}

/// The rows that a reader has when it adds up the changes that it gets.
struct Follower {
    reader: crate::cdc::CdcReader,
    rows: BTreeMap<String, i64>,
}

impl Follower {
    fn new(fx: &Fixture, view: &str) -> Self {
        let mut rows = BTreeMap::new();
        for row in fx.rows(&format!("SELECT * FROM {view}")).unwrap() {
            *rows.entry(row).or_default() += 1;
        }
        Self {
            reader: fx.db.open_view_cdc_reader(view).unwrap(),
            rows,
        }
    }

    /// The rows after all commits so far.
    fn rows(&mut self) -> Vec<String> {
        while let Some(batch) = self.reader.next_batch().unwrap() {
            for entry in &batch.entries {
                let CdcEntry::ViewZSetDelta { delta, .. } = entry else {
                    panic!("{entry:?}")
                };
                let cancel = AtomicBool::new(false);
                let mut scan = delta.clone().scan_all(&cancel).unwrap();
                while let Some((batch, _)) = scan.next_batch().unwrap() {
                    let weights = batch.weights_slice().expect("changes have weights");
                    for (row, weight) in weights.iter().enumerate() {
                        let row = extract_row_values(&batch.batch, row).unwrap();
                        *self.rows.entry(format!("{row:?}")).or_default() += weight;
                    }
                }
            }
        }
        self.rows.retain(|_, weight| *weight != 0);
        let repeat = |(row, n): (&String, &i64)| {
            std::iter::repeat_n(row.clone(), usize::try_from(*n).unwrap())
        };
        self.rows.iter().flat_map(repeat).collect()
    }
}

/// The view of the app is computed between two others. The fast path is used if all three are
/// filters, and otherwise the exact one.
#[test]
fn a_view_in_memory_that_panics_is_evicted_and_nothing_else_happens() {
    let fx = Fixture::new("in_memory");
    let table = fx.db.table_id("t").unwrap();
    let (mut evicted, mut elsewhere, mut id) = (0, 0, 100);
    for query in QUERIES {
        let others = if query == FILTER { FILTER } else { SUM };
        fx.host(&format!(
            "CREATE MATERIALIZED VIEW before_v IN MEMORY AS {others}"
        ));
        fx.app(&format!("CREATE MATERIALIZED VIEW v IN MEMORY AS {query}"));
        fx.host(&format!(
            "CREATE MATERIALIZED VIEW after_v IN MEMORY AS {others}"
        ));
        let mut nth = 0;
        loop {
            let mut readers = ["before_v", "after_v"].map(|name| Follower::new(&fx, name));
            let mut app = fx.session(Some("app"));
            let mut of_app = app.open_view_cdc_reader_with_snapshot("v").unwrap().0;
            let mut txn = fx.db.begin_txn();
            id += 1;
            txn.insert(
                table,
                vec![Value::Int64(id), Value::Int64(id % 4), Value::Null],
            )
            .unwrap();
            let (committed, fired) = panic_at_nth(nth, || txn.commit());
            committed.unwrap_or_else(|e| panic!("{query}, point {nth}: {e}"));
            id += 1;
            fx.host(&format!("INSERT INTO t VALUES ({id}, {}, 'next')", id % 4));

            for name in ["before_v", "v", "after_v"] {
                let own = if name == "v" { query } else { others };
                match fx.rows(&format!("SELECT * FROM {name}")) {
                    Ok(_) => fx.check(name, own),
                    Err(Error::ViewEvicted {
                        cause,
                        reason: EvictionReason::Panicked(text),
                        ..
                    }) => {
                        assert!(fired);
                        assert_eq!(cause, name);
                        assert!(text.contains(SECRET), "{text}");
                        evicted += usize::from(name == "v");
                        elsewhere += usize::from(name != "v");
                    }
                    Err(e) => panic!("{query}, {name}, point {nth}: {e}"),
                }
            }
            for (name, follower) in ["before_v", "after_v"].iter().zip(&mut readers) {
                if fx.db.get_view(name).unwrap().check_live().is_ok() {
                    assert_eq!(follower.rows(), fx.rows(others).unwrap(), "{query}, {nth}");
                }
            }
            if fx.db.get_view("v").unwrap().check_live().is_err() {
                let error = of_app.next_batch().err().unwrap();
                assert!(
                    matches!(&error, Error::ViewEvicted { reason: EvictionReason::Panicked(text), .. }
                        if text.is_empty()),
                    "{error:?}"
                );
                assert!(error.to_string().contains("failed (internal error)"));
                let read = app.execute("SELECT * FROM v").unwrap_err();
                for error in [&error, &read] {
                    assert!(!format!("{error} {error:?}").contains(SECRET), "{error:?}");
                }
                drop((of_app, app));
                assert_eq!(fx.pool_used(), 0, "{query}, point {nth}");
            }
            for (name, owner) in [("before_v", None), ("v", Some("app")), ("after_v", None)] {
                if fx.db.get_view(name).unwrap().check_live().is_err() {
                    let query = if name == "v" { query } else { others };
                    fx.host(&format!("DROP MATERIALIZED VIEW {name}"));
                    fx.session(owner)
                        .execute(&format!(
                            "CREATE MATERIALIZED VIEW {name} IN MEMORY AS {query}"
                        ))
                        .unwrap();
                }
            }
            if !fired {
                break;
            }
            nth = after(nth);
            // Otherwise there would be more and more points.
            fx.host("DELETE FROM t WHERE id >= 100");
        }
        assert!(nth > 5, "{query}: {nth} points");
        for name in ["before_v", "v", "after_v"] {
            fx.host(&format!("DROP MATERIALIZED VIEW {name}"));
        }
    }
    assert!(evicted > 50 && elsewhere > 50, "{evicted} and {elsewhere}");
    let stats = fx.db.stats().in_memory_views;
    assert_eq!(stats.evicted_failed, (evicted + elsewhere) as u64);
    assert_eq!(stats.claimed_bytes, 0);
    fx.close();
}

#[test]
fn a_durable_view_that_panics_fails_only_this_commit() {
    let fx = Fixture::new("durable");
    let mut id = 100;
    let mut failed = 0;
    for query in QUERIES {
        fx.host(&format!("CREATE MATERIALIZED VIEW v AS {query}"));
        let mut follower = Follower::new(&fx, "v");
        for nth in std::iter::successors(Some(0), |nth| Some(after(*nth))) {
            fx.host("DELETE FROM t WHERE id >= 100");
            id += 1;
            let before = fx.rows("SELECT * FROM t").unwrap();
            let mut app = fx.session(Some("app"));
            app.execute("BEGIN").unwrap();
            app.execute(&format!("INSERT INTO t VALUES ({id}, {}, 'x')", id % 4))
                .unwrap();
            let (committed, fired) = panic_at_nth(nth, || app.execute("COMMIT"));
            match committed {
                Ok(_) => {}
                Err(error) => {
                    assert!(fired);
                    assert!(
                        matches!(&error, Error::Panicked(text) if text.is_empty()),
                        "{error:?}"
                    );
                    assert_eq!(error.to_string(), "internal error");
                    let original = app.last_original_error().unwrap().to_string();
                    assert!(
                        original.contains(SECRET) && original.contains("'v'"),
                        "{original}"
                    );
                    assert_eq!(fx.rows("SELECT * FROM t").unwrap(), before);
                    failed += 1;
                }
            }
            drop(app);
            fx.check("v", query);
            id += 1;
            fx.host(&format!("INSERT INTO t VALUES ({id}, {}, 'next')", id % 4));
            fx.check("v", query);
            assert_eq!(
                follower.rows(),
                fx.rows(query).unwrap(),
                "{query}, point {nth}"
            );
            if !fired {
                break;
            }
        }
        fx.host("DROP MATERIALIZED VIEW v");
    }
    assert!(failed > 100, "{failed}");
    fx.close();
}

/// A commit needs the lock that the last steps of creating a view hold.
#[test]
fn a_panic_while_a_view_is_created_does_not_stop_commits() {
    let fx = Fixture::new("creation");
    let mut id = 100;
    for storage in ["", "IN MEMORY"] {
        for query in [FILTER, SUM] {
            for nth in std::iter::successors(Some(0), |nth| Some(after(*nth))) {
                fx.host("DELETE FROM t WHERE id >= 100");
                // A commit that the view has to catch up with while it holds the lock.
                let weak = Arc::downgrade(&fx.db);
                id += 1;
                *fx.db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
                    if call == 0 {
                        let insert = format!("INSERT INTO t VALUES ({id}, 1, 'late')");
                        let db = weak.upgrade().unwrap();
                        SqlSession::new(db).execute(&insert).unwrap();
                    }
                }));
                let mut session = fx.session(None);
                let create = format!("CREATE MATERIALIZED VIEW v {storage} AS {query}");
                let (created, fired) = panic_at_nth(nth, || session.execute(&create));
                *fx.db.test_seed_register_hook.lock().unwrap() = None;
                match created {
                    Ok(_) => {
                        id += 1;
                        fx.host(&format!("INSERT INTO t VALUES ({id}, 1, 'next')"));
                        fx.check("v", query);
                        fx.host("DROP MATERIALIZED VIEW v");
                    }
                    Err(error) => {
                        assert!(fired && matches!(error, Error::Panicked(_)), "{error:?}");
                        assert!(fx.db.get_view("v").is_none());
                    }
                }
                id += 1;
                fx.host(&format!("INSERT INTO t VALUES ({id}, 1, 'next')"));
                if !fired {
                    assert!(nth > 5, "{nth} points");
                    break;
                }
            }
        }
    }
    assert_eq!(fx.db.stats().in_memory_views.claimed_bytes, 0);
    fx.close();
}

#[test]
fn a_panic_while_a_view_merges_its_runs_changes_nothing() {
    let fx = Fixture::new("merging");
    let mut id = 100;
    for storage in ["", "IN MEMORY"] {
        for query in QUERIES {
            fx.host(&format!("CREATE MATERIALIZED VIEW v {storage} AS {query}"));
            for nth in std::iter::successors(Some(0), |nth| Some(after(*nth))) {
                fx.host("DELETE FROM t WHERE id >= 100");
                for _ in 0..3 {
                    id += 1;
                    fx.host(&format!("INSERT INTO t VALUES ({id}, {}, 'x')", id % 4));
                }
                let view = fx.db.get_view("v").unwrap();
                let (flushed, fired) = panic_at_nth(nth, || view.flush_all_spines_to_disk(false));
                assert_eq!(flushed.is_err(), fired);
                fx.check("v", query);
                if !fired {
                    break;
                }
            }
            fx.host("DROP MATERIALIZED VIEW v");
        }
    }
    fx.close();
}

#[test]
fn an_async_view_that_panics_tells_those_who_wait_for_it() {
    let mut fx = Fixture::new("async");
    let hooks = Arc::new(crate::dbsp::ops::TestOpHooks::default());
    *fx.db.test_op_hooks.lock().unwrap() = Some(Arc::clone(&hooks));
    for storage in ["IN MEMORY", ""] {
        fx.host(&format!(
            "CREATE MATERIALIZED VIEW v {storage} REFRESH ASYNC AS {SUM}"
        ));
        hooks.arm("group_by", Box::new(|_| panic!("in the worker")));
        let id = 100 + storage.len();
        fx.host(&format!("INSERT INTO t VALUES ({id}, 1, 'x')"));
        let ts = fx.db.latest_commit_ts();
        let wait = Some(Duration::from_secs(20));
        let error = fx.db.wait_for_view_commit_ts("v", ts, wait).unwrap_err();
        assert!(error.to_string().contains("in the worker"), "{error}");
        match storage {
            "" => assert!(matches!(error, Error::Panicked(_)), "{error:?}"),
            _ => assert!(
                matches!(
                    error,
                    Error::ViewEvicted {
                        reason: EvictionReason::Panicked(_),
                        ..
                    }
                ),
                "{error:?}"
            ),
        }
        fx.host(&format!("INSERT INTO t VALUES ({}, 1, 'x')", id + 1));
        if !storage.is_empty() {
            fx.host("DROP MATERIALIZED VIEW v");
        }
    }
    // Opening the database again computes the change once more, now without the bug.
    assert!(Arc::into_inner(fx.db).is_some(), "database still shared");
    fx.db = Fixture::open(&fx.dir);
    let ts = fx.db.latest_commit_ts();
    let wait = Some(Duration::from_secs(20));
    assert!(fx.db.wait_for_view_commit_ts("v", ts, wait).unwrap());
    fx.check("v", SUM);
    fx.close();
}
