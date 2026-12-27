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
    assert_eq!(stats.claimed_bytes, stats.user_pools_used_bytes);
    assert!(stats.claimed_bytes > 0 && stats.claimed_bytes < 32 * MIB);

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
    assert!(
        db.stats().in_memory_views.claimed_bytes > 0 && db.stats().in_memory_views.user_pools == 1,
        "readers still hold view rings/snapshots"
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
        assert_eq!(db.stats().in_memory_views.user_pools, 2);
        assert!(db.stats().in_memory_views.claimed_bytes < 2 * MIB);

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
    let a_used = claimed();
    assert!(a_used > 0 && a_used < MIB);
    // A view that does not fit costs neither the pool nor the other views.
    create(&db, "a", "bad", "", "SELECT id, title FROM tasks").unwrap_err();
    assert_eq!(claimed(), a_used);
    assert_equal(&db, "a1", few);
    create(&db, "b", "b1", "", few).unwrap();
    // Under lazy accounting, small views of user c share the 5 MiB global budget cleanly.
    create(&db, "c", "c1", "", few).unwrap();
    // Host view also shares the global budget.
    db.sql(&format!(
        "CREATE MATERIALIZED VIEW h IN MEMORY (limit_bytes = 1048576) AS {few}"
    ));
    assert!(claimed() > a_used && claimed() < 2 * MIB);
    assert_eq!(db.stats().in_memory_views.user_pools, 3);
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
    assert_eq!(db.stats().in_memory_views.user_pools, 3, "a reader is open");
    drop(reader);
    assert_eq!(
        db.stats().in_memory_views.user_pools,
        3,
        "its first rows are"
    );
    drop(rows);
    assert_eq!(db.stats().in_memory_views.user_pools, 2);
    // The views of a user go with it.
    db.sql("DROP USER b");
    assert_eq!(db.stats().in_memory_views.user_pools, 1);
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
    create(&db, "app", "v3", "", few).unwrap();
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.views, stats.user_pools), (3, 0));
    assert_eq!(db.view_memory_stats("v1").unwrap().user_pool, None);
}

/// FI-35: 32 distinct users with 1 small view + 1 contents=none view each fit comfortably inside a
/// 64 MiB global budget with 64 MiB per-user pools.
#[test]
fn thirty_two_users_fit_lazily_in_64_mib_global_budget() {
    let users: Vec<String> = (0..32).map(|i| format!("app_{i}")).collect();
    let user_refs: Vec<&str> = users.iter().map(String::as_str).collect();
    let db = store("pool_32_users", pools(64 * MIB, 64 * MIB), &user_refs);
    let values: Vec<_> = (0..640)
        .map(|id| format!("({id}, {}, 1, 'task {id}')", id % 32))
        .collect();
    db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));

    for (i, user) in user_refs.iter().enumerate() {
        create(
            &db,
            user,
            &format!("small_{i}"),
            "",
            &format!("SELECT id, title FROM tasks WHERE list = {i}"),
        )
        .unwrap();
        create(
            &db,
            user,
            &format!("watch_{i}"),
            "(contents = none)",
            &format!("SELECT id, title FROM tasks WHERE list = {i}"),
        )
        .unwrap();
    }
    let stats = db.stats().in_memory_views;
    assert_eq!(stats.views, 64);
    assert_eq!(stats.user_pools, 32);
    assert!(
        stats.claimed_bytes > 0 && stats.claimed_bytes < 16 * MIB,
        "{stats:?}"
    );
    assert_eq!(stats.evictions, 0);

    db.sql("INSERT INTO tasks VALUES (10000, 7, 1, 'new task')");
    assert_equal(&db, "small_7", "SELECT id, title FROM tasks WHERE list = 7");
    assert_eq!(db.stats().in_memory_views.evictions, 0);
}

/// FI-35 + FI-31: when one hostile user fills its UserViewPool inside a larger global budget,
/// 10 other users' views are untouched; when multiple users fill GlobalViewPool, creating a new
/// view fails with `MemoryLimitExceeded { scope: GlobalViewPool }` (sanitized to 0/0 for users)
/// without evicting existing views, and during commits fair-share eviction evicts the largest
/// consumer's view so an innocent user's small view survives.
#[test]
fn global_view_pool_scopes_and_fair_eviction() {
    use fdb::MemoryLimitScope;

    // Part 1: 1 hostile user filling its 2 MiB UserViewPool inside an 8 MiB global budget leaves
    // 10 other users completely untouched.
    let others: Vec<String> = (0..10).map(|i| format!("innocent_{i}")).collect();
    let mut all_users: Vec<&str> = vec!["hostile"];
    all_users.extend(others.iter().map(String::as_str));
    let db = store("pool_hostile_iso", pools(8 * MIB, 2 * MIB), &all_users);
    let values: Vec<_> = (0..1000)
        .map(|id| format!("({id}, {}, 1, '{id:0100}')", id % 10))
        .collect();
    db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));
    for (i, u) in others.iter().enumerate() {
        create(
            &db,
            u,
            &format!("ok_{i}"),
            "",
            &format!("SELECT list, COUNT(*) AS c FROM tasks WHERE list = {i} GROUP BY list"),
        )
        .unwrap();
    }
    create(&db, "hostile", "h_big", "", "SELECT id, title FROM tasks").unwrap();
    let mut id = 1000;
    while db.view_memory_stats("h_big").unwrap().evicted_at.is_none() {
        assert!(id < 40_000);
        let vals: Vec<_> = (id..id + 200)
            .map(|i| format!("({i}, {}, 1, '{i:0100}')", i % 10))
            .collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", vals.join(", ")));
        id += 200;
    }
    assert_eq!(db.stats().in_memory_views.evictions, 1);
    for (i, _) in others.iter().enumerate() {
        assert_equal(
            &db,
            &format!("ok_{i}"),
            &format!("SELECT list, COUNT(*) AS c FROM tasks WHERE list = {i} GROUP BY list"),
        );
    }

    // Part 2: GlobalViewPool exhaustion on CREATE (fails new view with GlobalViewPool, sanitized
    // to 0/0 for user, non-zero in last_original_error, zero evictions of existing views) and
    // fair-share eviction during commit (hostile consumers evicted, innocent small view survives).
    let db = store(
        "pool_global_fair",
        pools(4 * MIB, 3 * MIB),
        &["hog_a", "hog_b", "innocent", "latecomer"],
    );
    // Seed 1,600 rows (~880 KiB retained per view) so `ha`, `hb`, and `tiny` all create cleanly
    // inside the 4 MiB global pool and 3 MiB per-user pools, then grow via commits until > 3 MiB
    // of the 4 MiB global pool is occupied (~1.55 MiB per hog, well under each user's 3 MiB pool).
    for chunk in (0..1600).step_by(400) {
        let vals: Vec<_> = (chunk..chunk + 400)
            .map(|i| format!("({i}, {}, 1, '{i:0250}')", i % 5))
            .collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", vals.join(", ")));
    }
    create(&db, "hog_a", "ha", "", "SELECT id, title FROM tasks").unwrap();
    create(&db, "hog_b", "hb", "", "SELECT id, title FROM tasks").unwrap();
    create(
        &db,
        "innocent",
        "tiny",
        "",
        "SELECT list, COUNT(*) AS c FROM tasks GROUP BY list",
    )
    .unwrap();
    let mut next_id = 1600;
    while db.stats().in_memory_views.claimed_bytes <= 3 * MIB {
        assert!(next_id < 20_000, "{:?}", db.stats().in_memory_views);
        let vals: Vec<_> = (next_id..next_id + 200)
            .map(|i| format!("({i}, {}, 1, '{i:0250}')", i % 5))
            .collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", vals.join(", ")));
        next_id += 200;
    }
    let stats_before = db.stats().in_memory_views;
    assert_eq!(stats_before.evictions, 0);
    assert!(
        stats_before.claimed_bytes > 3 * MIB && stats_before.claimed_bytes < 4 * MIB,
        "{stats_before:?}"
    );

    // A new view from `latecomer` that fits its own 3 MiB UserViewPool (~1.6 MiB) but overflows
    // the < 1 MiB remaining in the 4 MiB GlobalViewPool must fail with
    // `MemoryLimitExceeded { scope: GlobalViewPool }` sanitized to 0/0 for the user, with real
    // numbers in `last_original_error()`, and ZERO existing views evicted.
    let mut late = session(&db, "latecomer");
    let err = late
        .execute("CREATE MATERIALIZED VIEW lc IN MEMORY AS SELECT id, title FROM tasks")
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::MemoryLimitExceeded {
                requested: 0,
                limit: 0,
                scope: MemoryLimitScope::GlobalViewPool,
            }
        ),
        "expected sanitized GlobalViewPool error, got {err:?}"
    );
    let orig = late.last_original_error().unwrap();
    assert!(
        matches!(
            *orig,
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: MemoryLimitScope::GlobalViewPool,
            } if requested > limit && limit == 4 * MIB
        ),
        "expected host GlobalViewPool error with real limit, got {orig:?}"
    );
    assert_eq!(db.stats().in_memory_views.evictions, 0);
    assert!(db.get_view("lc").is_none());

    // Now grow `tasks` so `GlobalViewPool` overflows during commits. Fair-share eviction must evict
    // the large consumers (`hog_a` / `hog_b`) while `innocent`'s `tiny` view survives every commit!
    while db.view_memory_stats("ha").unwrap().evicted_at.is_none()
        && db.view_memory_stats("hb").unwrap().evicted_at.is_none()
    {
        assert!(next_id < 30_000, "{:?}", db.stats().in_memory_views);
        let vals: Vec<_> = (next_id..next_id + 250)
            .map(|i| format!("({i}, {}, 1, '{i:0250}')", i % 5))
            .collect();
        db.sql(&format!("INSERT INTO tasks VALUES {}", vals.join(", ")));
        next_id += 250;
    }
    assert!(
        db.view_memory_stats("ha").unwrap().evicted_at.is_some()
            || db.view_memory_stats("hb").unwrap().evicted_at.is_some()
    );
    assert_eq!(db.view_memory_stats("tiny").unwrap().evicted_at, None);
    assert_equal(
        &db,
        "tiny",
        "SELECT list, COUNT(*) AS c FROM tasks GROUP BY list",
    );
}

/// FI-31: verify all 5 `MemoryLimitScope` values (`Global`, `Statement`, `View`, `UserViewPool`,
/// `GlobalViewPool`) report exact scopes and proper user sanitization.
#[test]
fn memory_limit_scopes_reported_and_sanitized_for_all_five_scopes() {
    use fdb::MemoryLimitScope;

    let mut cfg = pools(4 * MIB, 2 * MIB);
    cfg.exec.memory_limit_bytes = 2 * MIB;
    let db = store("all_five_scopes", cfg, &["u1", "u2"]);
    let values: Vec<_> = (0..6000)
        .map(|i| format!("({i}, {}, 1, '{i:0250}')", i % 500))
        .collect();
    db.sql(&format!("INSERT INTO tasks VALUES {}", values.join(", ")));

    // 1. Statement scope: session tightens statement_memory_limit_bytes below global limit.
    // A single-group `ARRAY_AGG` cannot spill, so it hits the statement memory cap cleanly.
    let mut s_stmt = session(&db, "u1");
    s_stmt
        .set_setting("statement_memory_limit_bytes", fdb::Value::Int64(128 << 10))
        .unwrap();
    let err = s_stmt
        .execute("SELECT ARRAY_AGG(title) FROM tasks")
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: MemoryLimitScope::Statement,
            } if requested > 0 && limit == (128 << 10)
        ),
        "expected Statement scope preserved for user, got {err:?}"
    );

    // 2. Global scope: statement uses full 2 MiB database limit and exceeds it (or concurrent hog
    // takes global memory). For a user, numbers are zeroed while scope stays Global.
    let mut hog = db.memory_manager().reserve("global_hog", None);
    hog.try_grow(2 * MIB - (64 << 10)).unwrap();
    let mut s_glob = session(&db, "u1");
    let err = s_glob
        .execute("SELECT ARRAY_AGG(title) FROM tasks")
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::MemoryLimitExceeded {
                requested: 0,
                limit: 0,
                scope: MemoryLimitScope::Global,
            }
        ),
        "expected sanitized Global scope for user, got {err:?}"
    );
    let orig = s_glob.last_original_error().unwrap();
    assert!(
        matches!(
            *orig,
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: MemoryLimitScope::Global,
            } if requested > limit && limit == 2 * MIB
        ),
        "expected real Global numbers in last_original_error, got {orig:?}"
    );
    // Host session sees real numbers directly.
    let mut host = SqlSession::new(Arc::clone(&db));
    let host_err = host
        .execute("SELECT ARRAY_AGG(title) FROM tasks")
        .unwrap_err();
    assert!(
        matches!(
            host_err,
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: MemoryLimitScope::Global,
            } if requested > limit && limit == 2 * MIB
        ),
        "expected real Global numbers for host, got {host_err:?}"
    );
    drop(hog);

    // 3. View scope: per-view limit_bytes = 1 MiB inside 2 MiB user pool -> ViewMemoryExceeded
    // (limit = 1 MiB).
    let err = create(
        &db,
        "u1",
        "v_own",
        "(limit_bytes = 1048576)",
        "SELECT id, title FROM tasks",
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            Error::ViewMemoryExceeded {
                ref view,
                requested,
                limit,
            } if view == "v_own" && requested > limit && limit == MIB
        ),
        "expected ViewMemoryExceeded for View scope, got {err:?}"
    );

    // 4. UserViewPool scope: u1 fills ~1.65 MiB across two ~825 KiB views in its 2 MiB user pool,
    // then creates a third ~825 KiB view (fits its own 2 MiB View limit, exceeds 2 MiB UserViewPool)
    // -> ViewMemoryExceeded (limit = 2 MiB).
    create(
        &db,
        "u1",
        "v_u1_a1",
        "(limit_bytes = 2097152)",
        "SELECT id, title FROM tasks WHERE id < 1500",
    )
    .unwrap();
    create(
        &db,
        "u1",
        "v_u1_a2",
        "(limit_bytes = 2097152)",
        "SELECT id, title FROM tasks WHERE id < 1500",
    )
    .unwrap();
    let err = create(
        &db,
        "u1",
        "v_u1_b",
        "(limit_bytes = 2097152)",
        "SELECT id, title FROM tasks WHERE id < 1500",
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            Error::ViewMemoryExceeded {
                ref view,
                requested,
                limit,
            } if view == "v_u1_b" && requested > limit && limit == 2 * MIB
        ),
        "expected ViewMemoryExceeded for UserViewPool scope, got {err:?}"
    );

    // 5. GlobalViewPool scope: fill the 4 MiB global budget with host views until strictly less
    // than one `v_u1_a1` remains, then have `u2` create the same view (which fits u2's 2 MiB View
    // & UserViewPool) -> guaranteed to hit GlobalViewPool!
    let one_view = db.view_memory_stats("v_u1_a1").unwrap().used_bytes;
    assert!(one_view > 0);
    for i in 0..10 {
        if 4 * MIB - db.stats().in_memory_views.claimed_bytes < one_view {
            break;
        }
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW h_fill{i} IN MEMORY (limit_bytes = 3145728) AS
             SELECT id, title FROM tasks WHERE id < 1500"
        ));
    }
    assert!(4 * MIB - db.stats().in_memory_views.claimed_bytes < one_view);
    let mut s_u2 = session(&db, "u2");
    let err = s_u2
        .execute(
            "CREATE MATERIALIZED VIEW v_u2 IN MEMORY (limit_bytes = 2097152) AS
             SELECT id, title FROM tasks WHERE id < 1500",
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::MemoryLimitExceeded {
                requested: 0,
                limit: 0,
                scope: MemoryLimitScope::GlobalViewPool,
            }
        ),
        "expected sanitized GlobalViewPool scope for user, got {err:?}"
    );
    let orig = s_u2.last_original_error().unwrap();
    assert!(
        matches!(
            *orig,
            Error::MemoryLimitExceeded {
                requested,
                limit,
                scope: MemoryLimitScope::GlobalViewPool,
            } if requested > limit && limit == 4 * MIB
        ),
        "expected real GlobalViewPool numbers in last_original_error, got {orig:?}"
    );
}
