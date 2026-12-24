//! `exec.in_memory_view_user_budget_bytes`: the in-memory views of a user share one pool.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use fdb::sql::types::format_value;
use fdb::{
    Database, DbConfig, Error, EvictionReason, Result, SqlResult, SqlSession, ViewReader, ViewRows,
};
use support::{TestDb, config};

const MIB: usize = 1 << 20;

/// Pools of `user` bytes within a budget of `total` bytes.
fn pools(total: usize, user: usize) -> DbConfig {
    let mut config = config();
    config.exec.in_memory_view_budget_bytes = total;
    config.exec.in_memory_view_user_budget_bytes = user;
    config
}

/// A database with an empty table `tasks` that each of `users` may read and create views of.
fn store(name: &str, config: DbConfig, users: &[&str]) -> TestDb {
    let db = TestDb::with_config(name, config);
    db.sql(
        "CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT NOT NULL, n BIGINT NOT NULL,
            title VARCHAR NOT NULL)",
    );
    for user in users {
        db.sql(&format!(
            "CREATE USER {user}; GRANT CREATE VIEW ON DATABASE TO {user};
             GRANT SELECT ON tasks TO {user}"
        ));
    }
    db
}

fn session(db: &Arc<Database>, user: &str) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some(user)).unwrap();
    session
}

/// Create an in-memory view. `options` come after `IN MEMORY`.
fn create(db: &Arc<Database>, user: &str, name: &str, options: &str, query: &str) -> Result<()> {
    let sql = format!("CREATE MATERIALIZED VIEW {name} IN MEMORY {options} AS {query}");
    session(db, user).execute(&sql).map(drop)
}

fn rows(db: &Arc<Database>, sql: &str) -> Vec<String> {
    let result = SqlSession::new(Arc::clone(db)).execute(sql);
    let Ok(SqlResult::Query { rows, .. }) = result else {
        panic!("{sql}: {:?}", result.err())
    };
    let line = |row: &Vec<_>| row.iter().map(format_value).collect::<Vec<_>>().join("|");
    let mut rows: Vec<_> = rows.iter().map(line).collect();
    rows.sort();
    rows
}

#[track_caller]
fn assert_equal(db: &Arc<Database>, view: &str, query: &str) {
    let view_rows = rows(db, &format!("SELECT * FROM {view}"));
    assert_eq!(view_rows, rows(db, query), "{view}");
}

/// Add the rows with their weights to `sum`, by their text.
fn add(sum: &mut BTreeMap<String, i64>, mut rows: ViewRows) {
    while let Some(batch) = rows.next_batch().unwrap() {
        let mut values = Vec::new();
        batch.append_rows(&mut values).unwrap();
        for (i, row) in values.iter().enumerate() {
            let row: Vec<_> = row.iter().map(format_value).collect();
            *sum.entry(row.join("|")).or_default() +=
                batch.weights.as_ref().map_or(1, |weights| weights.value(i));
        }
    }
    sum.retain(|_, weight| *weight != 0);
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

/// The goal of FI-6. `FDB_POOL_CHANGES` and `FDB_POOL_SEED` select the number of changes and the
/// seed.
#[test]
fn a_hundred_small_views_of_a_user_fit_into_one_pool() {
    const LISTS: u64 = 100;
    let number = |name: &str, default: u64| -> u64 {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let changes = number("FDB_POOL_CHANGES", 600);
    let seed = number("FDB_POOL_SEED", 0xF7);
    println!("seed {seed}, {changes} changes");
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);

    let db = store("pool_hundred", pools(64 * MIB, 64 * MIB), &["app"]);
    for list in 0..LISTS {
        let row = |i: u64| {
            let id = list * 200 + i;
            format!("({id}, {list}, {}, 'title {id}')", id * 7 % 50)
        };
        let values: Vec<_> = (0..200).map(row).collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));
    }
    let mut views = Vec::new();
    for list in 0..LISTS {
        let query = match list % 10 {
            0 => format!(
                "SELECT n, COUNT(*) AS c, MIN(title) AS t FROM tasks WHERE list = {list} GROUP BY n"
            ),
            1 => format!(
                "SELECT id, n, title FROM tasks WHERE list = {list} ORDER BY n, id LIMIT 20"
            ),
            _ => format!("SELECT id, n, title FROM tasks WHERE list = {list}"),
        };
        let name = format!("v{list}");
        create(&db, "app", &name, "", &query).unwrap();
        let (reader, first) = session(&db, "app")
            .open_view_cdc_reader_with_snapshot(&name)
            .unwrap();
        let mut sum = BTreeMap::new();
        add(&mut sum, first);
        views.push((name, query, reader, sum));
    }
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.views, stats.user_pools), (100, 1));
    assert_eq!(stats.claimed_bytes, 64 * MIB);

    let mut host = SqlSession::new(Arc::clone(&db));
    let mut next_id = LISTS * 200;
    for step in 0..changes {
        // Most changes are for few lists, whose views waste the most.
        let list = if rng.below(4) > 0 {
            rng.below(5)
        } else {
            rng.below(LISTS)
        };
        let id = list * 200 + rng.below(200);
        let n = rng.below(50);
        let sql = match rng.below(8) {
            0 => format!("DELETE FROM tasks WHERE id = {id}"),
            1 => {
                next_id += 1;
                format!("INSERT INTO tasks VALUES ({next_id}, {list}, {n}, 'new {step}')")
            }
            2 => format!(
                "UPDATE tasks SET list = {} WHERE id = {id}",
                rng.below(LISTS)
            ),
            _ => format!("UPDATE tasks SET n = {n}, title = 'step {step}' WHERE id = {id}"),
        };
        host.execute(&sql).unwrap();
        // One reader in ten stays behind until the end.
        if step % 50 == 49 {
            for (_, _, reader, sum) in views.iter_mut().skip(1).filter(|v| !v.0.ends_with('7')) {
                while let Some(change) = reader.next_batch().unwrap() {
                    add(sum, change.rows);
                }
            }
        }
    }
    for (name, query, reader, sum) in &mut views {
        assert_equal(&db, name, query);
        while let Some(change) = reader.next_batch().unwrap() {
            add(sum, change.rows);
        }
        assert!(
            sum.values().all(|weight| *weight == 1),
            "{name}, seed {seed}"
        );
        let sum: Vec<_> = sum.keys().cloned().collect();
        assert_eq!(sum, rows(&db, query), "changes of {name}, seed {seed}");
    }
    let stats = db.stats().in_memory_views;
    let pool = db.view_memory_stats("v0").unwrap().user_pool.unwrap();
    println!("{stats:?}\n{pool:?}");
    assert_eq!(stats.evictions, 0);
    assert!(pool.peak_bytes < 32 * MIB, "{pool:?}");
    assert_eq!(pool.used_bytes, stats.fullest_user_pool_bytes);

    drop(host);
    for (name, ..) in &views {
        session(&db, "app")
            .execute(&format!("DROP MATERIALIZED VIEW {name}"))
            .unwrap();
    }
    assert_eq!(
        db.stats().in_memory_views.claimed_bytes,
        64 * MIB,
        "readers"
    );
    drop(views);
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.claimed_bytes, stats.user_pools), (0, 0));
}

#[test]
fn a_user_who_fills_the_pool_loses_only_own_views() {
    const ALL: &str = "SELECT id, title FROM tasks";
    const COUNTS: &str = "SELECT list, COUNT(*) AS c FROM tasks GROUP BY list";
    for mode in ["", "REFRESH ASYNC"] {
        let name = format!("pool_full_{}", mode.len());
        let db = store(&name, pools(8 * MIB, 2 * MIB), &["greedy", "modest"]);
        let view = |user: &str, name: &str, query: &str| {
            create(&db, user, name, mode, query).unwrap();
        };
        view("greedy", "large", ALL);
        view("greedy", "second", &format!("{ALL} WHERE id >= 0"));
        view("modest", "counts", COUNTS);
        db.sql(
            "CREATE MATERIALIZED VIEW of_host IN MEMORY (limit_bytes = 3145728) AS
                SELECT list, SUM(n) AS n FROM tasks GROUP BY list",
        );
        assert_eq!(
            db.stats().in_memory_views.claimed_bytes,
            2 * 2 * MIB + 3 * MIB
        );

        // Both views of the first user hold every row. Neither reaches its own limit.
        let evicted = |view: &str| db.view_memory_stats(view).unwrap().evicted_at.is_some();
        let mut id = 0;
        while !(evicted("large") && evicted("second")) {
            assert!(id < 100_000, "{:?}", db.view_memory_stats("large"));
            let row = |id| format!("({id}, {}, 1, '{id:0100}')", id % 5);
            let values: Vec<_> = (id..id + 200).map(row).collect();
            db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));
            for view in ["large", "second", "counts"] {
                if let Err(err) = db.wait_for_view_commit_ts(view, db.latest_commit_ts(), None) {
                    assert!(matches!(err, Error::ViewEvicted { .. }), "{view}: {err}");
                }
            }
            id += 200;
        }
        let error = session(&db, "greedy")
            .open_view_cdc_reader_with_snapshot("large")
            .err();
        assert!(
            matches!(
                &error,
                Some(Error::ViewEvicted {
                    reason: EvictionReason::OutOfMemory { requested, limit },
                    ..
                }) if *limit == 2 * MIB && requested > limit
            ),
            "{error:?}"
        );
        let stats = db.stats().in_memory_views;
        assert_eq!((stats.evictions, stats.evicted_out_of_memory), (2, 2));
        assert_eq!(stats.user_pools, 2);
        assert_equal(&db, "counts", COUNTS);
        assert_equal(
            &db,
            "of_host",
            "SELECT list, SUM(n) FROM tasks GROUP BY list",
        );
        session(&db, "modest")
            .open_view_cdc_reader_with_snapshot("counts")
            .unwrap();

        // The pool is empty again, so small views have room.
        view("greedy", "small", COUNTS);
        db.sql("INSERT INTO tasks VALUES (-1, 1, 1, 'last')");
        db.wait_for_view_commit_ts("small", db.latest_commit_ts(), None)
            .unwrap();
        assert_equal(&db, "small", COUNTS);
    }
}

/// `limit_bytes` claims nothing, but it still bounds the view.
#[test]
fn a_view_in_a_pool_keeps_its_own_limit() {
    let db = store("pool_limit", pools(8 * MIB, 8 * MIB), &["app"]);
    let all = "SELECT id, title FROM tasks";
    create(&db, "app", "limited", "(limit_bytes = 1048576)", all).unwrap();
    create(&db, "app", "large", "(limit_bytes = 1073741824)", all).unwrap();
    let limit = |view: &str| db.view_memory_stats(view).unwrap().limit_bytes;
    assert_eq!((limit("limited"), limit("large")), (MIB, 8 * MIB));
    for first in (0..6000).step_by(200) {
        let row = |id| format!("({id}, 1, 1, '{id:0100}')");
        let values: Vec<_> = (first..first + 200).map(row).collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));
    }
    let error = SqlSession::new(Arc::clone(&db)).execute("SELECT * FROM limited");
    assert!(
        matches!(
            error,
            Err(Error::ViewEvicted {
                reason: EvictionReason::OutOfMemory { limit: MIB, .. },
                ..
            })
        ),
        "{error:?}"
    );
    assert_equal(&db, "large", all);
}

#[test]
fn a_pool_is_claimed_with_the_first_view_and_given_back_with_the_last() {
    let db = store("pool_claim", pools(5 * MIB, 2 * MIB), &["a", "b", "c"]);
    let values: Vec<_> = (0..20_000)
        .map(|id| format!("({id}, 1, 1, '{id:0200}')"))
        .collect();
    db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));
    let claimed = || db.stats().in_memory_views.claimed_bytes;
    let few = "SELECT id, title FROM tasks WHERE id < 10";

    // Creating the view fails before, while and after its contents are computed.
    for (query, too_large) in [
        ("SELECT random() AS r FROM tasks", false),
        ("SELECT 1 / (id - 15000) AS x FROM tasks", false),
        ("SELECT id, title FROM tasks", true),
    ] {
        let error = create(&db, "a", "bad", "", query).unwrap_err();
        let of_memory =
            matches!(error, Error::ViewMemoryExceeded { limit, .. } if limit == 2 * MIB);
        assert_eq!(of_memory, too_large, "{query}: {error:?}");
        assert_eq!(claimed(), 0, "{query}");
    }

    create(&db, "a", "a1", "", few).unwrap();
    create(&db, "a", "a2", "", few).unwrap();
    assert_eq!(claimed(), 2 * MIB);
    // A view that does not fit costs neither the pool nor the other views.
    create(&db, "a", "bad", "", "SELECT id, title FROM tasks").unwrap_err();
    assert_eq!(claimed(), 2 * MIB);
    assert_equal(&db, "a1", few);
    create(&db, "b", "b1", "", few).unwrap();
    // The third user does not learn how much the others have.
    let error = create(&db, "c", "c1", "", few).unwrap_err();
    assert!(matches!(error, Error::Withheld), "{error:?}");
    // What is left is enough for the host.
    db.sql(&format!(
        "CREATE MATERIALIZED VIEW h IN MEMORY (limit_bytes = 1048576) AS {few}"
    ));
    assert_eq!(claimed(), 5 * MIB);
    db.sql("DROP MATERIALIZED VIEW h");

    let drop_view = |user: &str, name: &str| {
        let sql = format!("DROP MATERIALIZED VIEW {name}");
        session(&db, user).execute(&sql).unwrap();
    };
    let (reader, rows): (ViewReader, ViewRows) = session(&db, "a")
        .open_view_cdc_reader_with_snapshot("a1")
        .unwrap();
    drop_view("a", "a1");
    drop_view("a", "a2");
    assert_eq!(claimed(), 4 * MIB, "a reader is open");
    drop(reader);
    assert_eq!(claimed(), 4 * MIB, "its first rows are");
    drop(rows);
    assert_eq!(claimed(), 2 * MIB);
    create(&db, "c", "c1", "", few).unwrap();
    // The views of a user go with it.
    db.sql("DROP USER b");
    assert_eq!(claimed(), 2 * MIB);
    drop_view("c", "c1");
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.claimed_bytes, stats.user_pools), (0, 0));
}

/// Changes that nobody reads are charged to the pool.
#[test]
fn stalled_readers_of_many_views_do_not_fill_the_pool() {
    let db = store("pool_stalled", pools(4 * MIB, 4 * MIB), &["app"]);
    db.sql("INSERT INTO tasks VALUES (1, 1, 1, 'x')");
    let query = "SELECT id, title FROM tasks";
    let mut readers = Vec::new();
    for i in 0..10 {
        let name = format!("v{i}");
        create(&db, "app", &name, "", query).unwrap();
        let session = session(&db, "app");
        readers.push(session.open_view_cdc_reader_with_snapshot(&name).unwrap().0);
    }
    for step in 0..60 {
        let text = "x".repeat(8_000);
        db.sql(&format!(
            "UPDATE tasks SET title = '{step}{text}' WHERE id = 1"
        ));
    }
    let stats = db.stats().in_memory_views;
    assert_eq!(stats.evictions, 0, "{stats:?}");
    for i in 0..10 {
        assert_equal(&db, &format!("v{i}"), query);
    }
    let cut_off = |reader: &mut ViewReader| {
        loop {
            match reader.next_batch() {
                Ok(Some(_)) => {}
                Ok(None) => return false,
                Err(Error::CdcSlotExpired { .. }) => return true,
                Err(error) => panic!("{error:?}"),
            }
        }
    };
    assert!(readers.iter_mut().any(cut_off));
}

#[test]
fn the_setting_is_checked_and_off_by_default() {
    let open = |total, user| {
        let dir = std::env::temp_dir().join(format!("fdb_pool_config_{}", std::process::id()));
        let result = Database::open(&dir, pools(total, user)).map(drop);
        let _ = std::fs::remove_dir_all(&dir);
        result
    };
    open(2 * MIB, 2 * MIB).unwrap();
    // No in-memory views at all.
    open(0, 2 * MIB).unwrap();
    for (total, user) in [(2 * MIB, 2 * MIB + 1), (2 * MIB, MIB - 1), (0, 1)] {
        let result = open(total, user);
        assert!(
            matches!(&result, Err(Error::InvalidConfig(m)) if m.contains("user_budget")),
            "{result:?}"
        );
    }

    let mut config = config();
    config.exec.in_memory_view_budget_bytes = 4 * MIB;
    config.exec.in_memory_view_default_limit_bytes = 2 * MIB;
    let db = store("pool_off", config, &["app"]);
    let few = "SELECT id FROM tasks";
    create(&db, "app", "v1", "", few).unwrap();
    create(&db, "app", "v2", "", few).unwrap();
    create(&db, "app", "v3", "", few).unwrap_err();
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.claimed_bytes, stats.user_pools), (4 * MIB, 0));
    assert_eq!(db.view_memory_stats("v1").unwrap().user_pool, None);
}
