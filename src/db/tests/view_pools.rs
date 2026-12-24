//! In-memory views of users that share a pool, which other holders of its memory fill.

use super::*;
use crate::exec::MemoryReservation;
use crate::{EvictionReason, SqlResult, SqlSession};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

const POOL: usize = 2 << 20;

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_pool_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = DbConfig::default();
        config.exec.in_memory_view_user_budget_bytes = POOL;
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let fx = Self { dir, db };
        fx.host("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, s VARCHAR)");
        fx.host("CREATE TABLE u (g BIGINT PRIMARY KEY, name VARCHAR)");
        fx.host("INSERT INTO u VALUES (1, 'one'), (3, 'three')");
        for sql in [
            "CREATE USER app",
            "GRANT CREATE VIEW ON DATABASE TO app",
            "GRANT SELECT ON t TO app",
            "GRANT SELECT ON u TO app",
        ] {
            fx.host(sql);
        }
        for first in (0..400).step_by(100) {
            let row = |id: i64| format!("({id}, {}, 'text {id}')", id % 7);
            let rows: Vec<_> = (first..first + 100).map(row).collect();
            fx.host(&format!("INSERT INTO t VALUES {}", rows.join(", ")));
        }
        fx
    }

    fn host(&self, sql: &str) {
        let result = SqlSession::new(Arc::clone(&self.db)).execute(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn view(&self, name: &str, options: &str, query: &str) -> Result<Arc<MaterializedView>> {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session.set_user(Some("app")).unwrap();
        session.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} IN MEMORY {options} AS {query}"
        ))?;
        Ok(self.db.get_view(name).unwrap())
    }

    fn rows(&self, sql: &str) -> Result<Vec<String>> {
        let result = SqlSession::new(Arc::clone(&self.db)).execute(sql)?;
        let SqlResult::Query { rows, .. } = result else {
            panic!("expected rows")
        };
        let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
        rows.sort();
        Ok(rows)
    }

    fn close(self) {
        assert!(Arc::into_inner(self.db).is_some(), "database still shared");
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Take all but `leave` bytes of the pool, but nothing of what `view` counts as its own.
fn hog(view: &MaterializedView, leave: usize) -> MemoryReservation {
    let pool = view.memory_for_test().shared_pool().unwrap();
    let mut res = pool.reserve("test_hog", None);
    res.try_grow(pool.available_bytes() - leave).unwrap();
    res
}

const QUERIES: [&str; 9] = [
    "SELECT id, s FROM t WHERE g > 0",
    "SELECT g, COUNT(*) AS c, SUM(id) AS n, MIN(s) AS m FROM t GROUP BY g",
    "SELECT t.id, u.name FROM t JOIN u ON t.g = u.g",
    "SELECT t.id, u.name FROM t FULL JOIN u ON t.g = u.g",
    "SELECT id FROM t WHERE g IN (SELECT g FROM u)",
    "SELECT DISTINCT g FROM t",
    "SELECT id, g FROM t ORDER BY g DESC, id LIMIT 3",
    "SELECT id, SUM(id) OVER (PARTITION BY g ORDER BY id) AS r FROM t",
    "SELECT g, STRING_AGG(s, ',' ORDER BY id) AS a FROM t GROUP BY g",
];

/// Whatever is left of the pool, a view follows its query or is evicted. It never fails the commit
/// or writes to disk.
#[test]
fn a_view_in_a_nearly_full_pool_is_right_or_evicted() {
    let fx = Fixture::new("nearly_full");
    let (mut live, mut evicted) = (0, 0);
    let mut id = 1000;
    for query in QUERIES {
        for leave in (0..18)
            .map(|shift| 64usize << shift)
            .filter(|b| *b <= 1 << 20)
        {
            let view = fx.view("v", "(limit_bytes = 1048576)", query).unwrap();
            let hogged = hog(&view, leave);
            for _ in 0..3 {
                id += 1;
                let g = id % 7;
                fx.host(&format!("INSERT INTO t VALUES ({id}, {g}, 'x')"));
                fx.host(&format!("UPDATE t SET s = 'y{id}' WHERE id = {}", id % 400));
            }
            match fx.rows("SELECT * FROM v") {
                Ok(rows) => {
                    assert_eq!(rows, fx.rows(query).unwrap(), "{query}, {leave} left");
                    assert_eq!(view.spine_stats().disk_runs, 0);
                    live += 1;
                }
                Err(Error::ViewEvicted {
                    reason: EvictionReason::OutOfMemory { limit: POOL, .. },
                    ..
                }) => {
                    evicted += 1;
                }
                Err(err) => panic!("{query}, {leave} left: {err}"),
            }
            drop((hogged, view));
            fx.host("DROP MATERIALIZED VIEW v");
            assert_eq!(fx.db.stats().in_memory_views.claimed_bytes, 0);
        }
    }
    assert!(live > 20 && evicted > 20, "{live} live, {evicted} evicted");
    fx.close();
}

/// Others fill the pool, so waiting would never end, and trying again would only use a core.
#[test]
fn an_async_view_is_evicted_if_others_fill_the_pool() {
    let fx = Fixture::new("async");
    let mut evicted = 0;
    // Too little to read a change, enough for that but not for the step, and enough for both.
    for leave in (4..20).map(|shift| 1usize << shift) {
        let view = fx.view("v", "REFRESH ASYNC", QUERIES[1]).unwrap();
        let hogged = hog(&view, leave);
        fx.host(&format!(
            "UPDATE t SET s = 'new {leave}', g = 3 WHERE id < 300"
        ));
        let ts = fx.db.latest_commit_ts();
        let limit = Some(Duration::from_secs(20));
        let result = fx.db.wait_for_view_commit_ts("v", ts, limit);
        match result {
            Ok(true) => assert_eq!(
                fx.rows("SELECT * FROM v").unwrap(),
                fx.rows(QUERIES[1]).unwrap()
            ),
            Err(Error::ViewEvicted {
                reason: EvictionReason::OutOfMemory { limit: POOL, .. },
                ..
            }) => evicted += 1,
            _ => panic!("{leave} left: {result:?}"),
        }
        drop((hogged, view));
        fx.host("DROP MATERIALIZED VIEW v");
    }
    assert!((4..16).contains(&evicted), "{evicted}");
    fx.close();
}

/// The new view is the one that needs more.
#[test]
fn a_view_that_finds_no_room_is_not_created() {
    let fx = Fixture::new("create");
    let kept = fx.view("kept", "", QUERIES[1]).unwrap();
    let hogged = hog(&kept, 4 << 10);
    for query in QUERIES {
        match fx.view("v", "", query) {
            Ok(_) => fx.host("DROP MATERIALIZED VIEW v"),
            Err(Error::ViewMemoryExceeded { limit, .. }) => assert_eq!(limit, POOL, "{query}"),
            Err(err) => panic!("{query}: {err:?}"),
        }
    }
    assert!(fx.view("v", "", "SELECT id, s FROM t").is_err());
    drop(hogged);
    fx.host("INSERT INTO t VALUES (5000, 1, 'z')");
    assert_eq!(
        fx.rows("SELECT * FROM kept").unwrap(),
        fx.rows(QUERIES[1]).unwrap()
    );
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    drop(kept);
    fx.close();
}

/// Rows that cancel out are merged away sooner the fuller the pool is.
#[test]
fn a_spine_may_waste_a_part_of_what_is_left() {
    let fx = Fixture::new("waste");
    let view = fx.view("v", "", QUERIES[0]).unwrap();
    let memory = view.memory_for_test();
    let empty = memory.room_for_waste();
    assert!(empty < POOL && empty > POOL / 2, "{empty}");
    let hogged = hog(&view, 1000);
    assert_eq!(memory.room_for_waste(), 1000);
    drop(hogged);
    assert_eq!(memory.room_for_waste(), empty);
    let host = MemoryManager::new(POOL, 1.0);
    assert_eq!(host.room_for_waste(), POOL);
    drop(view);
    fx.close();
}
