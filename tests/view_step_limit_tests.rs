//! Time limits for the work of in-memory views in a commit (`limit_step_ms`).
//!
//! How exactly the limit is kept is measured by a test that needs an idle computer:
//! `cargo test --release --test view_step_limit_tests -- --ignored --nocapture`

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fdb::{
    Database, DbConfig, Error, EvictionReason, GroupCommitConfig, SqlResult, SqlSession, Value,
    ViewStorage,
};

struct TestDb {
    dir: PathBuf,
    s: SqlSession,
}

impl TestDb {
    fn new(name: &str, change: impl FnOnce(&mut DbConfig)) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fdb_step_{name}_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        config.exec.in_memory_view_budget_bytes = 4 << 30;
        change(&mut config);
        let db = Database::open(&dir, config).unwrap();
        Self {
            dir,
            s: SqlSession::new(Arc::new(db)),
        }
    }

    fn sql(&mut self, sql: &str) {
        self.s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// `t` for the views, and `long` with long values to fill it.
    fn with_tables(name: &str, change: impl FnOnce(&mut DbConfig)) -> Self {
        let mut db = Self::new(name, change);
        db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT, n BIGINT, s VARCHAR, a BIGINT[])");
        db.sql("CREATE TABLE long (l VARCHAR, a BIGINT[])");
        db.sql(
            "INSERT INTO long SELECT STRING_AGG('a', ''), ARRAY_AGG(i)
             FROM generate_series(1, 3000) AS x(i)",
        );
        db
    }

    fn error(&mut self, sql: &str) -> Error {
        match self.s.execute(sql) {
            Ok(_) => panic!("{sql} succeeded"),
            Err(err) => err,
        }
    }

    /// `limit` in milliseconds, 0 for none.
    fn view(&mut self, name: &str, limit: u64, query: &str) {
        self.sql(&format!(
            "CREATE MATERIALIZED VIEW {name}
             IN MEMORY (limit_bytes = 1073741824, limit_step_ms = {limit}) AS {query}"
        ));
    }

    /// The view is there and has the rows of its query.
    fn check(&mut self, view: &str, query: &str) {
        let rows = self.rows(&format!("SELECT * FROM {view}"));
        assert!(rows == self.rows(query), "{view} differs from its query");
    }

    /// The view was given up because `cause` was too slow. Returns the limit.
    fn too_slow(&mut self, view: &str, cause: &str) -> Duration {
        match self.error(&format!("SELECT * FROM {view}")) {
            Error::ViewEvicted {
                reason: EvictionReason::TooSlow { limit },
                cause: by,
                ..
            } if by == cause => limit,
            err => panic!("{view}: {err:?}"),
        }
    }

    fn slowest(&self, view: &str) -> Option<Duration> {
        self.s.db().view_memory_stats(view).unwrap().slowest_step
    }

    fn count(&mut self) -> String {
        self.rows("SELECT COUNT(*) FROM t").remove(0)
    }

    /// Both paths of a commit: without `group` every view takes the exact one.
    fn grouping(config: &mut DbConfig, group: bool) {
        config.group_commit = GroupCommitConfig {
            enabled: group,
            ..Default::default()
        };
    }

    fn rows(&mut self, sql: &str) -> Vec<String> {
        match self.s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            SqlResult::Query { rows, .. } => {
                let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
                rows.sort();
                rows
            }
            other => panic!("{other:?}"),
        }
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A view that takes long for `change`.
struct Slow {
    name: &'static str,
    /// Creates the view on tables that need little time.
    query: &'static str,
    before: &'static str,
    change: &'static str,
}

const fn slow(
    name: &'static str,
    query: &'static str,
    before: &'static str,
    change: &'static str,
) -> Slow {
    Slow {
        name,
        query,
        before,
        change,
    }
}

const MANY: &str =
    "INSERT INTO t (id, g, n) SELECT i, i % 100, i FROM generate_series(1, 60000) AS x(i)";
const ONE_GROUP: &str = "INSERT INTO t (id, g, n) SELECT i, 1, (i * 7919) % 60013 FROM generate_series(1, 60000) AS x(i)";

const SLOW: &[Slow] = &[
    slow(
        "the view of FI-2",
        "SELECT t.id FROM t, generate_series(1, 500000) AS g(i) WHERE g.i + t.n = -1",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 200) AS x(i)",
    ),
    slow(
        "all pairs",
        "SELECT a.id, b.id AS other FROM t a JOIN t b ON a.n + b.n = -1",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 6000) AS x(i)",
    ),
    slow(
        "all pairs, counted",
        "SELECT COUNT(*) AS c FROM t a JOIN t b ON a.n < b.n",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 3000) AS x(i)",
    ),
    slow(
        "equal keys",
        "SELECT a.g, SUM(a.n * b.n) AS c FROM t a JOIN t b ON a.g = b.g GROUP BY a.g",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 3000) AS x(i)",
    ),
    slow(
        "outer join",
        "SELECT a.id, b.id AS other FROM t a FULL JOIN t b ON a.g = b.g AND a.n < b.n - 2990",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 3000) AS x(i)",
    ),
    slow(
        "not exists",
        "SELECT a.id FROM t a WHERE NOT EXISTS (SELECT 1 FROM t b WHERE a.g = b.g AND b.n + a.n = -1)",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 4000) AS x(i)",
    ),
    slow(
        "recursion, many rounds",
        "WITH RECURSIVE r(id, i) AS (SELECT id, 0 FROM t UNION ALL SELECT id, i + 1 FROM r WHERE i < 400)
         SELECT COUNT(*) AS c, SUM(i) AS s FROM r",
        "",
        "INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 500) AS x(i)",
    ),
    slow(
        "recursion, closure",
        "WITH RECURSIVE r(a, b) AS (SELECT g, n FROM t UNION SELECT r.a, t.n FROM r JOIN t ON r.b = t.g)
         SELECT COUNT(*) AS c FROM r",
        "",
        "INSERT INTO t (id, g, n) SELECT i, i, (i % 500) + 1 FROM generate_series(1, 500) AS x(i)",
    ),
    slow(
        "running sum",
        "SELECT id, SUM(n) OVER (PARTITION BY g ORDER BY n) AS s FROM t",
        "",
        ONE_GROUP,
    ),
    slow(
        "rank",
        "SELECT id, RANK() OVER (PARTITION BY g ORDER BY n) AS s, NTILE(7) OVER (PARTITION BY g ORDER BY n) AS q FROM t",
        "",
        ONE_GROUP,
    ),
    slow(
        "sliding maximum",
        "SELECT id, MAX(n) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 2000 PRECEDING AND 2000 FOLLOWING) AS s FROM t",
        "",
        ONE_GROUP,
    ),
    slow(
        "one row of a large window",
        "SELECT id, SUM(n) OVER (PARTITION BY g ORDER BY n DESC) AS s FROM t",
        ONE_GROUP,
        "INSERT INTO t (id, g, n) VALUES (0, 1, 1000000)",
    ),
    slow(
        "STRING_AGG",
        "SELECT g, STRING_AGG(s, ',' ORDER BY n) AS l FROM t GROUP BY g",
        "",
        "INSERT INTO t (id, g, n, s) SELECT i, 1, (i * 7919) % 60013, 'some text ' || CAST(i AS VARCHAR)
         FROM generate_series(1, 60000) AS x(i)",
    ),
    slow(
        "one row of STRING_AGG",
        "SELECT g, STRING_AGG(s, ',' ORDER BY n) AS l FROM t GROUP BY g",
        "INSERT INTO t (id, g, n, s) SELECT i, 1, (i * 7919) % 90001, 'some text ' || CAST(i AS VARCHAR)
         FROM generate_series(1, 90000) AS x(i)",
        "INSERT INTO t (id, g, n, s) VALUES (0, 1, 50, 'x')",
    ),
    slow(
        "ARRAY_AGG",
        "SELECT g, ARRAY_AGG(n ORDER BY n) AS l FROM t GROUP BY g",
        "",
        ONE_GROUP,
    ),
    slow(
        "MIN with many deletions",
        "SELECT g, MIN(n) AS lo, MAX(n) AS hi FROM t GROUP BY g",
        ONE_GROUP,
        "DELETE FROM t WHERE n < 59000",
    ),
    slow(
        "distinct values",
        "SELECT g, COUNT(DISTINCT n) AS c, SUM(DISTINCT n) AS s FROM t GROUP BY g",
        "",
        ONE_GROUP,
    ),
    slow("many groups", "SELECT n, COUNT(*) AS c, AVG(id) AS a, MIN(id) AS m FROM t GROUP BY n", "", MANY),
    slow("DISTINCT", "SELECT DISTINCT n, g FROM t", "", MANY),
    slow("LIMIT", "SELECT id, n FROM t ORDER BY n DESC, id LIMIT 20000", "", MANY),
    slow("a copy", "SELECT id, g, n, s FROM t", "", MANY),
    slow(
        "a copy of long texts",
        "SELECT id, s FROM t",
        "",
        "INSERT INTO t (id, g, n, s) SELECT i, 1, i, l.l || CAST(i AS VARCHAR)
         FROM generate_series(1, 4000) AS x(i), long l",
    ),
    slow(
        "a table function",
        "SELECT t.id, x.i FROM t, generate_series(1, t.n) AS x(i) WHERE x.i % 1000 = 0",
        "",
        "INSERT INTO t (id, g, n) VALUES (1, 1, 30000000)",
    ),
    slow(
        "many rows from one",
        "SELECT t.id, x.i FROM t, generate_series(1, t.n) AS x(i)",
        "",
        "INSERT INTO t (id, g, n) VALUES (1, 1, 3000000)",
    ),
    slow(
        "many texts from one",
        "SELECT t.id, x.i, t.s FROM t, generate_series(1, t.n) AS x(i)",
        "",
        "INSERT INTO t (id, g, n, s) SELECT 1, 1, 100000, l.l FROM long l",
    ),
    slow(
        "a copy of many rows",
        "SELECT id, g, n, s FROM t",
        "",
        "INSERT INTO t (id, g, n) SELECT i, i % 100, (i * 7919) % 600011 FROM generate_series(1, 600000) AS x(i)",
    ),
    slow(
        "unnest",
        "SELECT t.id, e.e FROM t, unnest(t.a) AS e(e) WHERE e.e < 0",
        "",
        "INSERT INTO t (id, g, n, a) SELECT i, 1, i, l.a FROM generate_series(1, 200) AS x(i), long l",
    ),
    slow(
        "a long expression",
        "SELECT id, POWER(SQRT(EXP(LN(n + 1.5))), CBRT(ABS(SQRT(n) + LN(n + 2.0)))) AS p FROM t
         WHERE LN(n + 1.0) * EXP(LN(n + 1.0)) + SQRT(n) > -1.0 AND POWER(n + 1.0, 0.37) > 0.0",
        "",
        MANY,
    ),
    slow(
        "a slow pattern",
        "SELECT id FROM t WHERE s LIKE '%a%a%a%a%a%a%ab%a%'",
        "",
        "INSERT INTO t (id, g, n, s) SELECT i, 1, i, l.l FROM generate_series(1, 3000) AS x(i), long l",
    ),
    slow(
        "slow list functions",
        "SELECT t.id FROM t WHERE t.a && ARRAY[t.n, -1, -2] AND CARDINALITY(ARRAY_DISTINCT(t.a)) = 3",
        "",
        "INSERT INTO t (id, g, n, a) SELECT i, 1, i, l.a FROM generate_series(1, 200) AS x(i), long l",
    ),
    slow(
        "UNION and EXCEPT",
        "SELECT n, g FROM t UNION SELECT g, n FROM t EXCEPT SELECT id, n FROM t WHERE n % 2 = 0",
        "",
        MANY,
    ),
];

/// Commits `case` with a view that may use `limit` milliseconds. Returns the time that the view
/// has used and the time of the commit, and whether the view was given up.
fn run(case: &Slow, limit: u64, group: bool) -> (Duration, Duration, bool) {
    let mut db = TestDb::with_tables("slow", |config| TestDb::grouping(config, group));
    // Linear, or no view could take the fast path.
    let other = "SELECT id, n FROM t WHERE g > 0";
    if !case.before.is_empty() {
        db.sql(case.before);
    }
    db.view("v", limit, case.query);
    db.view("other", 0, other);
    db.sql("BEGIN");
    db.sql(case.change);
    let start = Instant::now();
    db.sql("COMMIT");
    let wall = start.elapsed();
    let used = db.slowest("v").unwrap();
    let evicted = db.s.db().stats().in_memory_views.evicted_too_slow == 1;
    if evicted {
        assert_eq!(db.too_slow("v", "v"), Duration::from_millis(limit));
        assert!(used >= Duration::from_millis(limit), "{}", case.name);
    } else {
        db.sql("SELECT * FROM v LIMIT 1");
    }
    db.check("other", other);
    (used, wall, evicted)
}

/// `LIMITS=5,20` selects the limits and `ONLY` a part of the names.
#[test]
#[ignore = "timing, run in release mode on an idle host"]
fn the_limit_is_kept_to_a_few_milliseconds() {
    let only = std::env::var("ONLY").unwrap_or_default();
    let limits = std::env::var("LIMITS").unwrap_or("50".into());
    let ms = |time: Duration| time.as_secs_f64() * 1e3;
    let mut late = Vec::new();
    for case in SLOW.iter().filter(|case| case.name.contains(&only)) {
        let mut line = format!("{:28}", case.name);
        for limit in limits.split(',').map(|limit| limit.parse().unwrap()) {
            for group in [true, false] {
                let (used, wall, evicted) = run(case, limit, group);
                let result = if evicted { "slow" } else { "ok" };
                line += &format!(" | {limit}: {:6.1} {:6.1} {result:4}", ms(used), ms(wall));
                if evicted && used > Duration::from_millis(limit + 10) {
                    late.push(format!("{} at {limit} ms: {used:?}", case.name));
                }
            }
        }
        println!("{line}");
    }
    assert!(late.is_empty(), "{late:#?}");
}

fn slow_views_are_given_up(group: bool) {
    for name in [
        "the view of FI-2",
        "all pairs",
        "not exists",
        "recursion, many rounds",
        "running sum",
        "STRING_AGG",
        "MIN with many deletions",
        "a table function",
        "many texts from one",
        "unnest",
    ] {
        let case = SLOW.iter().find(|case| case.name == name).unwrap();
        let (used, _, evicted) = run(case, 20, group);
        assert!(evicted, "{name} took only {used:?}");
        // Generous, because other tests run and the build may not be optimized.
        assert!(used < Duration::from_millis(1_500), "{name}: {used:?}");
    }
}

#[test]
fn slow_views_of_every_kind_are_given_up_on_the_fast_path() {
    slow_views_are_given_up(true);
}

#[test]
fn slow_views_of_every_kind_are_given_up_on_the_exact_path() {
    slow_views_are_given_up(false);
}

/// A linear view that needs much time and little memory, so that nothing but its time takes it off
/// the fast path. Its time grows with `terms`.
fn slow_patterns(terms: usize) -> String {
    let terms: Vec<_> = (0..terms)
        .map(|i| format!("s LIKE '%a%a%a%a%a%a%b{i}%a%'"))
        .collect();
    format!("SELECT id FROM t WHERE {}", terms.join(" OR "))
}

const LONG_TEXTS: &str = "INSERT INTO t (id, g, n, s) SELECT i, 1, i, l.l
    FROM generate_series(1, 3000) AS x(i), long l";

/// Computing time of this thread.
#[cfg(target_os = "linux")]
fn cpu_time() -> Duration {
    let stat = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap();
    Duration::from_nanos(stat.split(' ').next().unwrap().parse().unwrap())
}

#[cfg(target_os = "linux")]
#[test]
fn both_paths_share_the_limit() {
    let limit = Duration::from_millis(400);
    let mut db = TestDb::with_tables("shared", |_| {});
    db.view("v", 400, &slow_patterns(300));
    db.sql("BEGIN");
    db.sql(LONG_TEXTS);
    let start = cpu_time();
    db.sql("COMMIT");
    let used = cpu_time() - start;
    assert_eq!(db.too_slow("v", "v"), limit);
    db.sql("DELETE FROM t");
    db.sql("BEGIN");
    db.sql(LONG_TEXTS);
    let start = cpu_time();
    db.sql("COMMIT");
    let rest = cpu_time() - start;
    println!("{used:?}, without the view {rest:?}");
    // The fast path has used the limit, so the exact path must not begin.
    assert!(
        used - rest < limit + limit / 2,
        "{used:?}, without the view {rest:?}"
    );
}

const TOTALS: &str = "SELECT g, COUNT(*) AS c, SUM(n) AS s FROM t GROUP BY g";

#[test]
fn the_options_are_checked_and_shown() {
    let mut db = TestDb::with_tables("options", |_| {});
    for (i, (options, bytes, step)) in [
        ("(limit_step_ms = 50)", 64 << 20, 50),
        ("(LIMIT_STEP_MS = 7, limit_bytes = 2097152)", 2 << 20, 7),
        ("(limit_bytes = 2097152, limit_step_ms = 0)", 2 << 20, 0),
        ("", 64 << 20, 0),
    ]
    .into_iter()
    .enumerate()
    {
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW v{i} IN MEMORY {options} AS {TOTALS}"
        ));
        let expected = ViewStorage::InMemory {
            limit_bytes: bytes,
            limit_step: (step > 0).then(|| Duration::from_millis(step)),
            contents: true,
        };
        assert_eq!(
            db.s.db().get_view(&format!("v{i}")).unwrap().storage(),
            expected
        );
        let plan = db.rows(&format!(
            "EXPLAIN DBSP CREATE MATERIALIZED VIEW x IN MEMORY {options} AS {TOTALS}"
        ));
        let shown = format!("limit_step_ms={step})");
        assert_eq!(plan.join("\n").contains(&shown), step > 0, "{plan:?}");
    }
    for bad in [
        "IN MEMORY (limit_step_ms = -1)",
        "IN MEMORY (limit_step_ms = 4294967296)",
        "IN MEMORY (limit_step_ms = 5, limit_step_ms = 5)",
        "IN MEMORY (limit_step_ms = 5,)",
        "IN MEMORY (limit_step_ms)",
        "IN MEMORY (limit_step_ms = 5) REFRESH ASYNC",
        "WITH (limit_step_ms = 5)",
    ] {
        let err = db.error(&format!("CREATE MATERIALIZED VIEW w {bad} AS {TOTALS}"));
        assert!(
            matches!(err, Error::SqlParse(_) | Error::SqlPlan(_)),
            "{bad}: {err:?}"
        );
    }
    db.sql(&format!(
        "CREATE MATERIALIZED VIEW w IN MEMORY (limit_step_ms = 0) REFRESH ASYNC AS {TOTALS}"
    ));

    let mut db = TestDb::with_tables("default", |config| {
        config.exec.in_memory_view_default_limit_step_ms = 60_000;
    });
    for (name, clauses, limit) in [
        ("a", "IN MEMORY", Some(60)),
        ("b", "IN MEMORY REFRESH ASYNC", None),
        ("c", "IN MEMORY (limit_step_ms = 0)", None),
    ] {
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW {name} {clauses} AS {TOTALS}"
        ));
        let ViewStorage::InMemory { limit_step, .. } = db.s.db().get_view(name).unwrap().storage()
        else {
            panic!("{name} is durable");
        };
        assert_eq!(limit_step, limit.map(Duration::from_secs), "{name}");
    }
}

#[test]
fn only_views_with_a_limit_are_measured() {
    let mut db = TestDb::with_tables("measured", |_| {});
    db.view("limited", 60_000, TOTALS);
    db.view("free", 0, TOTALS);
    let times = |db: &TestDb, view: &str| {
        let stats = db.s.db().view_memory_stats(view).unwrap();
        (stats.last_step, stats.slowest_step)
    };
    assert_eq!(times(&db, "limited"), (None, None));
    db.sql("INSERT INTO t (id, g, n) SELECT i, i % 7, i FROM generate_series(1, 5000) AS x(i)");
    let (last, slowest) = times(&db, "limited");
    assert!(last.unwrap() > Duration::ZERO && last == slowest);
    db.sql("INSERT INTO t (id, g, n) VALUES (0, 1, 1)");
    let (small, still) = times(&db, "limited");
    assert!(
        small.unwrap() < still.unwrap() && still == slowest,
        "{small:?} {still:?}"
    );
    assert_eq!(times(&db, "free"), (None, None));
    for view in ["limited", "free"] {
        db.check(view, TOTALS);
    }
}

/// Views with a limit copy, sort and compute in pieces that can be interrupted.
#[test]
fn a_limit_does_not_change_the_contents() {
    let queries = [
        "SELECT id, g, n, s, a FROM t",
        "SELECT s, a, COUNT(*) AS c FROM t GROUP BY s, a",
        "SELECT DISTINCT s FROM t",
        "SELECT id, s || '!' AS s, UPPER(s) AS u, LENGTH(s) AS l FROM t",
        "SELECT id, CASE WHEN id % 2 = 0 THEN 1 WHEN id > 300 THEN 2.5 END AS c, LENGTH(s) + 1 AS l FROM t",
        "SELECT id, COALESCE(s, 'none') AS s, CARDINALITY(a) AS c FROM t WHERE s LIKE '%a_' OR s IS NULL",
        "SELECT l.l, CARDINALITY(l.a) AS c, e.e FROM long l, unnest(l.a) AS e(e)",
        "SELECT t.id, t.s, x.i FROM t, generate_series(1, t.n) AS x(i)",
        "SELECT x.id, y.s FROM t x JOIN t y ON x.id = y.id + 1 AND x.s > y.s",
    ];
    for group in [true, false] {
        let mut db = TestDb::with_tables("contents", |config| TestDb::grouping(config, group));
        for (i, query) in queries.iter().enumerate() {
            db.sql(&format!(
                "CREATE MATERIALIZED VIEW v{i}
                 IN MEMORY (limit_bytes = 469762048, limit_step_ms = 600000) AS {query}"
            ));
        }
        // Long, short and missing values, and one row that makes many.
        for change in [
            "INSERT INTO t (id, g, n, s, a)
             SELECT i, i % 7, CASE WHEN i = 21 THEN 100000 ELSE i % 3 END,
                    CASE WHEN i % 5 = 0 THEN NULL WHEN i % 5 = 1 THEN 'a' || CAST(i AS VARCHAR)
                         ELSE l.l || CAST(i % 50 AS VARCHAR) END,
                    CASE WHEN i % 4 = 0 THEN NULL WHEN i % 4 = 1 THEN ARRAY[i, NULL] ELSE l.a END
             FROM generate_series(1, 400) AS x(i), long l",
            "UPDATE t SET s = 'b' || s WHERE id % 3 = 0",
            "DELETE FROM t WHERE id % 4 = 1",
            "INSERT INTO long SELECT l || 'b', ARRAY_APPEND(a, NULL) FROM long",
            "DELETE FROM long WHERE LENGTH(l) = 3000",
        ] {
            db.sql(change);
            for (i, query) in queries.iter().enumerate() {
                db.check(&format!("v{i}"), query);
            }
        }
        assert_eq!(db.s.db().stats().in_memory_views.evictions, 0);
    }
}

#[test]
fn a_view_that_is_given_up_takes_its_dependents_along_and_can_be_created_again() {
    let mut db = TestDb::with_tables("again", |_| {});
    let pairs = "SELECT a.g, COUNT(*) AS c FROM t a JOIN t b ON a.n < b.n GROUP BY a.g";
    db.view("v", 20, pairs);
    db.view("top", 60_000, "SELECT SUM(c) AS s FROM v");
    db.view("other", 60_000, TOTALS);
    db.sql("INSERT INTO t (id, g, n) VALUES (-1, 1, 1), (-2, 2, 2)");
    db.check("v", pairs);
    db.sql("INSERT INTO t (id, g, n) SELECT i, 1, i FROM generate_series(1, 4000) AS x(i)");
    assert_eq!(db.too_slow("v", "v"), Duration::from_millis(20));
    assert_eq!(db.too_slow("top", "v"), Duration::from_millis(20));
    db.check("other", TOTALS);
    let stats = db.s.db().stats().in_memory_views;
    assert_eq!(
        (stats.evicted_too_slow, stats.evictions),
        (2, 2),
        "{stats:?}"
    );
    let shown = db.error("SELECT * FROM v").to_string();
    assert!(shown.contains("too slow (limit_step_ms 20)"), "{shown}");

    // It costs commits nothing any more.
    let used = db.slowest("v");
    db.sql("DELETE FROM t WHERE id > 100");
    assert_eq!(db.slowest("v"), used);
    db.sql("DROP MATERIALIZED VIEW top");
    db.sql("DROP MATERIALIZED VIEW v");
    db.view("v", 60_000, pairs);
    db.sql("INSERT INTO t (id, g, n) VALUES (5000, 5, 5)");
    db.check("v", pairs);
}

#[test]
fn one_transaction_can_replace_the_limits() {
    let mut db = TestDb::with_tables("transaction", |_| {});
    let query = format!("{} OR id > 0", slow_patterns(100));
    db.view("strict", 20, &query);
    db.view("lenient", 60_000, &query);
    db.view("free", 0, &query);
    let table = db.s.db().table_id("t").unwrap();
    // Takes a view more than 20 ms, and far less than a minute.
    let commit = |db: &TestDb, first: i64, limit: Option<Option<Duration>>| {
        let mut txn = db.s.db().begin_txn();
        if let Some(limit) = limit {
            txn.set_view_step_limits(limit, None);
        }
        for id in first..first + 200 {
            let text = Value::VarChar("a".repeat(3000));
            let row = vec![
                Value::Int64(id),
                Value::Null,
                Value::Null,
                text,
                Value::Null,
            ];
            txn.insert(table, row).unwrap();
        }
        txn.commit().unwrap();
    };
    commit(&db, 1000, Some(None));
    assert!(db.slowest("strict").unwrap() > Duration::from_millis(20));
    commit(&db, 2000, Some(Some(Duration::from_secs(100))));
    for view in ["strict", "lenient", "free"] {
        db.check(view, "SELECT id FROM t");
    }
    assert_eq!(db.slowest("free"), None);
    // Only for that one.
    commit(&db, 3000, None);
    db.too_slow("strict", "strict");
    db.check("lenient", "SELECT id FROM t");
    commit(&db, 4000, Some(Some(Duration::from_millis(10))));
    assert_eq!(db.too_slow("lenient", "lenient"), Duration::from_millis(10));
    db.check("free", "SELECT id FROM t");
}

#[test]
fn a_view_that_was_too_slow_for_a_failing_commit_lives_on() {
    for group in [true, false] {
        for (kind, query) in [
            (
                "linear",
                "SELECT t.id FROM t, generate_series(1, t.n) AS x(i) WHERE x.i = 5",
            ),
            (
                "counted",
                "SELECT t.g, COUNT(*) AS c FROM t, generate_series(1, t.n) AS x(i) GROUP BY t.g",
            ),
        ] {
            let mut db = TestDb::with_tables("failing", |config| TestDb::grouping(config, group));
            db.view("v", 100, query);
            // A view of a view comes after `v`, so it fails when the time of `v` is used up already.
            db.sql("CREATE MATERIALIZED VIEW base AS SELECT id, g FROM t");
            let quotient = "SELECT id, 10 / g AS q FROM t";
            db.sql("CREATE MATERIALIZED VIEW durable AS SELECT id, 10 / g AS q FROM base");
            for id in 1..4 {
                let err = db.error(&format!(
                    "INSERT INTO t (id, g, n) VALUES ({id}, 0, 30000000)"
                ));
                assert!(err.to_string().contains("division by zero"), "{err:?}");
                assert!(db.slowest("v").unwrap() >= Duration::from_millis(100));
                db.sql(&format!("INSERT INTO t (id, g, n) VALUES ({id}, 1, 6)"));
                db.check("v", query);
                db.check("durable", quotient);
            }
            assert_eq!(db.s.db().stats().in_memory_views.evictions, 0, "{kind}");
            db.sql("INSERT INTO t (id, g, n) VALUES (9, 1, 30000000)");
            db.too_slow("v", "v");
            db.check("durable", quotient);
        }
    }
}

#[test]
fn dropping_a_view_stops_its_step_on_both_paths() {
    // Hours of work.
    let row = "INSERT INTO t (id, g, n) VALUES (1, 1, 1000000000000)";
    let series = "FROM t, generate_series(1, t.n) AS x(i) WHERE x.i < 0";
    let linear = format!("SELECT t.id {series}");
    let counted = format!("SELECT COUNT(*) AS c {series}");
    for (query, limit, change) in [
        // Soon runs out of memory on the fast path, so it is stopped on the exact one.
        (&linear, 0, row),
        (&counted, 0, row),
        (&counted, 3_600_000, row),
        // Stays on the fast path for several seconds.
        (&slow_patterns(1000), 3_600_000, LONG_TEXTS),
    ] {
        let mut db = TestDb::with_tables("drop", |_| {});
        db.view("v", limit, query);
        let mut session = SqlSession::new(Arc::clone(db.s.db()));
        session.execute("BEGIN").unwrap();
        session.execute(change).unwrap();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| session.execute("COMMIT").map(|_| ()));
            std::thread::sleep(Duration::from_millis(300));
            assert!(!writer.is_finished());
            let start = Instant::now();
            db.sql("DROP MATERIALIZED VIEW v");
            writer.join().unwrap().unwrap();
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "{query:.60}: {:?}",
                start.elapsed()
            );
        });
        assert_ne!(db.count(), "[Int64(0)]");
    }
}

#[test]
fn a_busy_computer_does_not_make_a_view_slow() {
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    let mut db = TestDb::with_tables("busy", |_| {});
    let query = "SELECT t.id FROM t, generate_series(1, t.n) AS x(i) WHERE x.i = 5";
    db.view("v", 60_000, query);
    let rows = if cfg!(debug_assertions) {
        100_000
    } else {
        2_000_000
    };
    let mut id = 0;
    let mut commit = |db: &mut TestDb| {
        id += 1;
        let start = Instant::now();
        db.sql(&format!(
            "INSERT INTO t (id, g, n) VALUES ({id}, 1, {rows})"
        ));
        (
            start.elapsed(),
            db.s.db().view_memory_stats("v").unwrap().last_step.unwrap(),
        )
    };
    let alone = commit(&mut db).1;
    // Threads on one core slow each other down, and cores differ, but not that much.
    let limit = alone * 8;
    db.sql("DROP MATERIALIZED VIEW v");
    db.view("v", limit.as_millis().max(1) as u64, query);
    let done = AtomicBool::new(false);
    let longest = std::thread::scope(|scope| {
        for _ in 0..cores * 10 {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
            });
        }
        let longest = (0..2).map(|_| commit(&mut db).0).max().unwrap();
        done.store(true, Ordering::Relaxed);
        longest
    });
    println!("{alone:?} alone, {longest:?} at most on a busy computer, limit {limit:?}");
    db.check("v", query);
    assert_eq!(db.s.db().stats().in_memory_views.evictions, 0);
}

/// A database with the user `app`, and a session of it.
fn with_user(name: &str, change: impl FnOnce(&mut DbConfig)) -> (TestDb, SqlSession) {
    let mut db = TestDb::with_tables(name, change);
    for sql in [
        "CREATE USER app",
        "GRANT CREATE VIEW ON DATABASE TO app",
        "GRANT SELECT ON t TO app",
    ] {
        db.sql(sql);
    }
    let mut app = SqlSession::new(Arc::clone(db.s.db()));
    app.set_user(Some("app")).unwrap();
    (db, app)
}

/// Otherwise an app could write `limit_step_ms = 0` and hold up everybody.
#[test]
fn a_user_gets_no_more_time_than_the_default() {
    for default in [0, 50] {
        let (mut db, mut app) = with_user("user_limit", |config| {
            config.exec.in_memory_view_default_limit_step_ms = default;
        });
        for (i, (options, of_host, of_user)) in [
            ("", 50, 50),
            ("(limit_step_ms = 20)", 20, 20),
            ("(limit_step_ms = 0)", 0, 50),
            ("(limit_step_ms = 4000000000)", 4_000_000_000, 50),
        ]
        .into_iter()
        .enumerate()
        {
            let limit = |session: &mut SqlSession, name: String| {
                let sql = format!("CREATE MATERIALIZED VIEW {name} IN MEMORY {options}");
                session.execute(&format!("{sql} AS {TOTALS}")).unwrap();
                let storage = session.db().get_view(&name).unwrap().storage();
                let ViewStorage::InMemory { limit_step, .. } = storage else {
                    panic!("{name} is durable");
                };
                session
                    .execute(&format!("DROP MATERIALIZED VIEW {name}"))
                    .unwrap();
                limit_step.map_or(0, |limit| limit.as_millis())
            };
            let found = (
                limit(&mut db.s, format!("h{i}")),
                limit(&mut app, format!("u{i}")),
            );
            let expected = match (default, options) {
                // Without a default, everybody gets what they ask for.
                (0, "") => (0, 0),
                (0, _) => (of_host, of_host),
                _ => (of_host, of_user),
            };
            assert_eq!(found, expected, "{options:?}, default {default}");
        }
    }
}

/// Many views that each stay below their limit could otherwise hold up a commit for long.
fn the_views_of_a_user_share_their_time(group: bool) {
    const VIEWS: usize = 12;
    let query = format!("{} OR id > 0", slow_patterns(20));
    let fill = "INSERT INTO t (id, g, n, s) SELECT i, 1, i, l.l
                FROM generate_series(1, 200) AS x(i), long l";
    let create = |session: &mut SqlSession, name: &str, options: &str| {
        let sql = format!("CREATE MATERIALIZED VIEW {name} IN MEMORY {options} AS {query}");
        session
            .execute(&sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    let one = {
        let (mut db, mut app) = with_user("user_one", |config| TestDb::grouping(config, group));
        create(
            &mut app,
            "v",
            "(limit_bytes = 16777216, limit_step_ms = 60000)",
        );
        db.sql(fill);
        db.slowest("v").unwrap()
    };
    // Views before the limit is reached stay. The others would need three times as much.
    let limit = (one * 4).as_millis().max(4) as u32;
    let (mut db, mut app) = with_user("user_shared", |config| {
        TestDb::grouping(config, group);
        config.exec.in_memory_view_default_limit_bytes = 16 << 20;
        config.exec.in_memory_view_user_limit_step_ms = limit;
    });
    for sql in [
        "CREATE USER second",
        "GRANT CREATE VIEW ON DATABASE TO second",
        "GRANT SELECT ON t TO second",
    ] {
        db.sql(sql);
    }
    let mut second = SqlSession::new(Arc::clone(db.s.db()));
    second.set_user(Some("second")).unwrap();
    for i in 0..VIEWS {
        create(&mut app, &format!("v{i}"), "");
        create(&mut db.s, &format!("h{i}"), "");
    }
    create(&mut second, "other", "");
    db.sql(fill);

    let mut evicted = 0;
    for i in 0..VIEWS {
        match db.s.execute(&format!("SELECT COUNT(*) FROM v{i}")) {
            Ok(_) => {
                assert_eq!(evicted, 0, "v{i} came after the time was used up");
                db.check(&format!("v{i}"), "SELECT id FROM t");
            }
            Err(Error::ViewEvicted {
                reason: EvictionReason::UserTooSlow { limit: found },
                ..
            }) => {
                assert_eq!(found, Duration::from_millis(limit.into()));
                evicted += 1;
            }
            Err(err) => panic!("v{i}: {err:?}"),
        }
        db.check(&format!("h{i}"), "SELECT id FROM t");
    }
    println!("one view {one:?}, limit {limit} ms, {evicted} of {VIEWS} evicted");
    assert!((1..VIEWS).contains(&evicted), "{evicted}");
    db.check("other", "SELECT id FROM t");
    let stats = db.s.db().stats().in_memory_views;
    assert_eq!(stats.evicted_too_slow, evicted as u64);
    // The next commit has all of the time again, and can turn it off.
    db.sql("INSERT INTO t (id, g, n, s) VALUES (9001, 1, 1, 'a')");
    db.check("v0", "SELECT id FROM t");
}

#[test]
fn the_views_of_a_user_share_their_time_with_group_commit() {
    the_views_of_a_user_share_their_time(true);
}

#[test]
fn the_views_of_a_user_share_their_time_without_group_commit() {
    the_views_of_a_user_share_their_time(false);
}

/// No limit applies to a durable view, and a failing one makes commits fail.
#[test]
fn a_host_can_keep_users_from_creating_durable_views() {
    let failing = "SELECT id, 10 / n AS q FROM t";
    for only in [false, true] {
        let (mut db, mut app) = with_user("durable", |config| {
            config.exec.user_views_in_memory_only = only;
        });
        for (i, refresh) in ["", "REFRESH SYNC", "REFRESH ASYNC"]
            .into_iter()
            .enumerate()
        {
            let sql = format!("CREATE MATERIALIZED VIEW d{i} {refresh} AS {TOTALS}");
            match app.execute(&sql) {
                Ok(_) => assert!(!only, "{sql}"),
                Err(Error::AccessDenied { .. }) => assert!(only, "{sql}"),
                Err(err) => panic!("{sql}: {err:?}"),
            }
        }
        app.execute(&format!("CREATE VIEW ordinary AS {TOTALS}"))
            .unwrap();
        app.execute(&format!(
            "CREATE MATERIALIZED VIEW m IN MEMORY AS {failing}"
        ))
        .unwrap();
        db.sql(&format!("CREATE MATERIALIZED VIEW h AS {TOTALS}"));
        db.sql("INSERT INTO t (id, g, n) VALUES (1, 1, 0)");
        db.check("h", TOTALS);
    }
}

/// FI-33: `set_view_step_limits(per_view, per_user)` lets a bulk commit raise the per-view cap
/// while still enforcing an aggregate per-user step cap that isolates other users' views.
#[test]
fn set_view_step_limits_enforces_overridden_per_user_isolation() {
    const VIEWS: usize = 8;
    let slow_query = format!("{} OR id > 0", slow_patterns(80));
    let fast_query = "SELECT id FROM t";

    // Calibrate how long one slow view takes on this machine for 100 rows.
    let one = {
        let mut db = TestDb::with_tables("fi33_cal", |_| {});
        db.view("v", 60_000, &slow_query);
        let tid = db.s.db().table_id("t").unwrap();
        let mut txn = db.s.db().begin_txn();
        for id in 1..=100i64 {
            let row = vec![
                Value::Int64(id),
                Value::Int64(1),
                Value::Int64(1),
                Value::VarChar("a".repeat(2000)),
                Value::Null,
            ];
            txn.insert(tid, row).unwrap();
        }
        txn.commit().unwrap();
        db.slowest("v").unwrap()
    };

    // Configure strict defaults: per-view default = 5 ms, per-user default = 5 ms.
    let (mut db, mut user_a) = with_user("fi33_iso", |config| {
        config.exec.in_memory_view_default_limit_bytes = 16 << 20;
        config.exec.in_memory_view_default_limit_step_ms = 5;
        config.exec.in_memory_view_user_limit_step_ms = 5;
    });
    for sql in [
        "CREATE USER user_b",
        "GRANT CREATE VIEW ON DATABASE TO user_b",
        "GRANT SELECT ON t TO user_b",
    ] {
        db.sql(sql);
    }
    let mut user_b = SqlSession::new(Arc::clone(db.s.db()));
    user_b.set_user(Some("user_b")).unwrap();

    for i in 0..VIEWS {
        user_a
            .execute(&format!(
                "CREATE MATERIALIZED VIEW a{i} IN MEMORY AS {slow_query}"
            ))
            .unwrap();
    }
    for i in 0..2 {
        user_b
            .execute(&format!(
                "CREATE MATERIALIZED VIEW b{i} IN MEMORY AS {fast_query}"
            ))
            .unwrap();
    }

    // Override per-view cap to a generous limit (10x one view), and per-user cap to ~3x one view:
    // User A's 8 slow views exceed User A's overridden per-user cap (causing UserTooSlow eviction
    // reporting the overridden per_user limit), while User B's 2 fast views survive and stay exact.
    let override_per_view = (one * 10).max(Duration::from_millis(500));
    let override_per_user = (one * 3).max(Duration::from_millis(20));

    let tid = db.s.db().table_id("t").unwrap();
    let mut txn = db.s.db().begin_txn();
    txn.set_view_step_limits(Some(override_per_view), Some(override_per_user));
    for id in 1..=100i64 {
        let row = vec![
            Value::Int64(id),
            Value::Int64(1),
            Value::Int64(1),
            Value::VarChar("a".repeat(2000)),
            Value::Null,
        ];
        txn.insert(tid, row).unwrap();
    }
    txn.commit().unwrap();

    let mut evicted_user_too_slow = 0usize;
    for i in 0..VIEWS {
        match db.s.execute(&format!("SELECT COUNT(*) FROM a{i}")) {
            Ok(_) => db.check(&format!("a{i}"), "SELECT id FROM t"),
            Err(Error::ViewEvicted {
                reason: EvictionReason::UserTooSlow { limit },
                ..
            }) => {
                assert_eq!(limit, override_per_user);
                evicted_user_too_slow += 1;
            }
            Err(err) => panic!("a{i}: expected live or UserTooSlow, got {err:?}"),
        }
    }
    assert!(
        (1..VIEWS).contains(&evicted_user_too_slow),
        "expected partial per-user eviction of User A (got {evicted_user_too_slow}/{VIEWS}, one={one:?}, per_user={override_per_user:?})"
    );
    // User B's views must stay live and completely accurate.
    for i in 0..2 {
        db.check(&format!("b{i}"), fast_query);
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod udf_step_limits {
    use super::*;
    use fdb::types::DataType;
    use fdb::udf::{FunctionSpec, Launcher};
    use std::path::Path;
    use std::process::Command;
    use std::sync::{Barrier, OnceLock};

    fn worker_binary() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join("fdb-udf-worker");
            if candidate.is_file() {
                return candidate;
            }
        }
        panic!("missing fdb-udf-worker binary above {}", exe.display());
    }

    fn c_fixture() -> &'static Vec<u8> {
        static BIN: OnceLock<Vec<u8>> = OnceLock::new();
        BIN.get_or_init(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR"));
            let out = std::env::temp_dir().join(format!("fdb_step_udf_fix_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).unwrap();
            assert!(
                Command::new("sh")
                    .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                    .arg(&out)
                    .arg("x86-64")
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = std::fs::read(out.join("c.so")).unwrap();
            let _ = std::fs::remove_dir_all(&out);
            bytes
        })
    }

    fn register_spin_and_hang(db: &Database, part_timeout: Duration) {
        let mut spin = FunctionSpec::new(
            "spin_work",
            vec![DataType::Int64, DataType::Int64],
            DataType::Int64,
        );
        spin.immutable = true;
        spin.timeout = Some(part_timeout);
        db.create_function(&spin, c_fixture()).unwrap();

        let mut hang = FunctionSpec::new(
            "hang_if",
            vec![DataType::Int64, DataType::Int64],
            DataType::Int64,
        );
        hang.immutable = true;
        hang.timeout = Some(part_timeout);
        db.create_function(&hang, c_fixture()).unwrap();
    }

    fn measure_spin_iters(db: &Arc<Database>, target_ms: u64) -> i64 {
        let mut s = SqlSession::new(Arc::clone(db));
        // Warm worker first so startup time is excluded.
        s.execute("SELECT spin_work(1, 1000)").unwrap();
        let probe = 8_000_000i64;
        let start = Instant::now();
        s.execute(&format!("SELECT spin_work(1, {probe})")).unwrap();
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let per_ms = (probe as f64) / elapsed_ms.max(0.5);
        ((per_ms * target_ms as f64) as i64).max(1_000_000)
    }

    /// N8b: A short `limit_step_ms` with a long worker part timeout evicts the in-memory view as
    /// `TooSlow` while the committing thread is blocked waiting on the worker (both group-commit
    /// fast path and exact path).
    #[test]
    fn udf_short_step_limit_with_long_part_timeout_evicts_while_blocked() {
        // On a busy computer, the fast commit below can take longer than 25 ms.
        const LIMIT: u64 = 100;
        for group in [true, false] {
            let mut db = TestDb::new(if group { "udf_grp" } else { "udf_exact" }, |cfg| {
                TestDb::grouping(cfg, group);
                cfg.udf.enabled = true;
                cfg.udf.workers = 2;
                cfg.udf.timeout = Duration::from_secs(2);
                cfg.udf.launcher = Some(Arc::new(Launcher {
                    executable: Some(worker_binary()),
                }));
            });
            register_spin_and_hang(db.s.db(), Duration::from_secs(2));
            let slow_iters = measure_spin_iters(db.s.db(), 500);

            db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, iters BIGINT)");
            db.view(
                "v_udf",
                LIMIT,
                "SELECT id, spin_work(id, iters) AS y FROM t",
            );
            db.view("v_ok", 0, "SELECT id FROM t");

            // Fast commit succeeds and keeps view live.
            db.sql("INSERT INTO t VALUES (1, 0)");
            db.check("v_udf", "SELECT id, spin_work(id, iters) AS y FROM t");

            // Slow commit blocks in worker for ~500 ms while part timeout is 2,000 ms;
            // `limit_step_ms` must cut it off well before 2 s and evict with `TooSlow`.
            let start = Instant::now();
            db.sql(&format!("INSERT INTO t VALUES (2, {slow_iters})"));
            let wall = start.elapsed();
            assert!(
                wall < Duration::from_millis(1200),
                "group={group}: commit took {wall:?}, should have stopped near {LIMIT} ms, not 2 s part timeout"
            );
            assert_eq!(db.too_slow("v_udf", "v_udf"), Duration::from_millis(LIMIT));
            db.check("v_ok", "SELECT id FROM t");
        }
    }

    /// N8b: Waiting in a saturated worker pool (`workers = 1`) counts against `limit_step_ms`
    /// while blocked in slot acquisition and evicts with `TooSlow`.
    #[test]
    fn udf_saturated_pool_wait_exhausts_step_limit_while_blocked() {
        let mut db = TestDb::new("udf_sat_pool", |cfg| {
            cfg.udf.enabled = true;
            cfg.udf.workers = 1;
            cfg.udf.timeout = Duration::from_secs(2);
            cfg.udf.launcher = Some(Arc::new(Launcher {
                executable: Some(worker_binary()),
            }));
        });
        register_spin_and_hang(db.s.db(), Duration::from_secs(2));
        let hold_iters = measure_spin_iters(db.s.db(), 250);

        db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT)");
        db.view("v_sat", 25, "SELECT id, spin_work(x, 0) AS y FROM t");

        // Hold the sole worker busy in another query thread.
        let holder_db = Arc::clone(db.s.db());
        let started = Arc::new(Barrier::new(2));
        let started_t = Arc::clone(&started);
        let holder = std::thread::spawn(move || {
            let mut s = SqlSession::new(holder_db);
            started_t.wait();
            s.execute(&format!("SELECT spin_work(1, {hold_iters})"))
                .unwrap();
        });
        started.wait();
        std::thread::sleep(Duration::from_millis(15));

        let start = Instant::now();
        db.sql("INSERT INTO t VALUES (1, 10)");
        let wall = start.elapsed();
        holder.join().unwrap();

        assert!(
            wall < Duration::from_millis(200),
            "saturated pool wait should time out near 25 ms, took {wall:?}"
        );
        assert_eq!(db.too_slow("v_sat", "v_sat"), Duration::from_millis(25));
    }

    /// N8b: A batch-boundary retry shares the remaining step budget across attempts rather than
    /// getting a fresh budget, and evicts as `TooSlow` once the combined time hits `limit_step_ms`.
    #[test]
    fn udf_retry_shares_remaining_step_budget() {
        let mut db = TestDb::new("udf_retry_budget", |cfg| {
            cfg.udf.enabled = true;
            cfg.udf.workers = 2;
            cfg.udf.timeout = Duration::from_millis(25);
            cfg.udf.launcher = Some(Arc::new(Launcher {
                executable: Some(worker_binary()),
            }));
        });
        register_spin_and_hang(db.s.db(), Duration::from_millis(25));
        db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT)");
        db.view("v_hang", 40, "SELECT id, hang_if(x, 99) AS y FROM t");

        // Attempt 1 hits 25 ms part timeout, attempt 2 only gets ~15 ms remaining of the 40 ms
        // step budget -> hits step deadline -> evicted as TooSlow (not Failed!).
        let before_calls = db.s.db().stats().udf.calls;
        let start = Instant::now();
        db.sql("INSERT INTO t VALUES (1, 99)");
        let wall = start.elapsed();
        let after_calls = db.s.db().stats().udf.calls;
        assert!(
            wall < Duration::from_millis(500),
            "retry should share 40 ms budget, took {wall:?}"
        );
        assert!(
            (1..=2).contains(&(after_calls - before_calls)),
            "expected 1 or 2 attempts, got {}",
            after_calls - before_calls
        );
        assert_eq!(db.too_slow("v_hang", "v_hang"), Duration::from_millis(40));
    }

    /// N8b: Two concurrent commits on the fast path where only one times out on a slow UDF:
    /// the fast commit finishes cleanly and the slow one evicts its view as `TooSlow`.
    #[test]
    fn udf_two_concurrent_commits_only_slow_one_times_out() {
        let mut db = TestDb::new("udf_two_commits", |cfg| {
            TestDb::grouping(cfg, true);
            cfg.udf.enabled = true;
            cfg.udf.workers = 4;
            cfg.udf.timeout = Duration::from_secs(2);
            cfg.udf.launcher = Some(Arc::new(Launcher {
                executable: Some(worker_binary()),
            }));
        });
        register_spin_and_hang(db.s.db(), Duration::from_secs(2));
        let slow_iters = measure_spin_iters(db.s.db(), 200);

        db.sql("CREATE TABLE t_fast (id BIGINT PRIMARY KEY, iters BIGINT)");
        db.sql("CREATE TABLE t_slow (id BIGINT PRIMARY KEY, iters BIGINT)");
        db.view(
            "v_fast",
            500,
            "SELECT id, spin_work(id, iters) AS y FROM t_fast",
        );
        db.view(
            "v_slow",
            25,
            "SELECT id, spin_work(id, iters) AS y FROM t_slow",
        );

        let db_arc = Arc::clone(db.s.db());
        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let d1 = Arc::clone(&db_arc);
        let t_fast = std::thread::spawn(move || {
            let mut s = SqlSession::new(d1);
            b1.wait();
            let start = Instant::now();
            s.execute("INSERT INTO t_fast VALUES (1, 0)").unwrap();
            start.elapsed()
        });
        let b2 = Arc::clone(&barrier);
        let d2 = Arc::clone(&db_arc);
        let t_slow = std::thread::spawn(move || {
            let mut s = SqlSession::new(d2);
            b2.wait();
            s.execute(&format!("INSERT INTO t_slow VALUES (1, {slow_iters})"))
                .unwrap();
        });

        let fast_elapsed = t_fast.join().unwrap();
        t_slow.join().unwrap();
        assert!(
            fast_elapsed < Duration::from_millis(500),
            "fast commit stalled: {fast_elapsed:?}"
        );
        db.check("v_fast", "SELECT id, spin_work(id, iters) AS y FROM t_fast");
        assert_eq!(db.too_slow("v_slow", "v_slow"), Duration::from_millis(25));
    }

    /// N8b: Per-user aggregate step cap and per-commit override apply to UDF wait time, and
    /// statement cancellation during a UDF wait returns `Cancelled` without evicting the view.
    #[test]
    fn udf_per_user_cap_override_and_cancellation() {
        let (mut db, mut app) = with_user("udf_user_cap", |cfg| {
            cfg.exec.in_memory_view_default_limit_step_ms = 500;
            cfg.exec.in_memory_view_user_limit_step_ms = 40;
            cfg.udf.enabled = true;
            cfg.udf.workers = 2;
            cfg.udf.timeout = Duration::from_secs(2);
            cfg.udf.launcher = Some(Arc::new(Launcher {
                executable: Some(worker_binary()),
            }));
        });
        register_spin_and_hang(db.s.db(), Duration::from_secs(2));
        let iters_120ms = measure_spin_iters(db.s.db(), 120);
        db.sql("GRANT EXECUTE ON FUNCTION spin_work TO app");

        app.execute(
            "CREATE MATERIALIZED VIEW u1 IN MEMORY AS SELECT id, spin_work(id, 0) AS y FROM t",
        )
        .unwrap();
        app.execute(
            "CREATE MATERIALIZED VIEW u2 IN MEMORY AS SELECT id, spin_work(id, n) AS y FROM t",
        )
        .unwrap();

        // `u1` is fast (< 1 ms) and `u2` spins ~120 ms (< 500 ms own limit, > 40 ms per-user cap),
        // so `u1` stays live and `u2` is evicted with `UserTooSlow { limit: 40ms }`.
        db.sql(&format!(
            "INSERT INTO t (id, g, n) VALUES (1, 1, {iters_120ms})"
        ));
        db.check("u1", "SELECT id, spin_work(id, 0) AS y FROM t");
        match db.s.execute("SELECT * FROM u2") {
            Err(Error::ViewEvicted {
                reason: EvictionReason::UserTooSlow { limit },
                ..
            }) => assert_eq!(limit, Duration::from_millis(40)),
            other => panic!("u2: expected UserTooSlow(40ms), got {other:?}"),
        }

        // Statement cancellation during a long UDF wait returns `Cancelled` and does NOT evict.
        let iters_300ms = measure_spin_iters(db.s.db(), 300);
        db.view("v_cancel", 5000, "SELECT id, spin_work(id, n) AS y FROM t");
        let cancel_db = Arc::clone(db.s.db());
        let mut cancel_session = SqlSession::new(cancel_db);
        let token = fdb::CancelToken::new();
        cancel_session.set_cancel_token(Some(token.clone()));
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            token.cancel();
        });
        let res = cancel_session.execute(&format!(
            "INSERT INTO t (id, g, n) VALUES (2, 1, {iters_300ms})"
        ));
        canceller.join().unwrap();
        assert!(
            matches!(res, Err(Error::Cancelled)),
            "expected Cancelled, got {res:?}"
        );
        // View must remain live (not evicted by statement cancellation)!
        db.check("v_cancel", "SELECT id, spin_work(id, n) AS y FROM t");

        // Per-commit override (`set_view_step_limits`) overrides the step budget around UDF waits.
        let tid = db.s.db().table_id("t").unwrap();
        let mut txn = db.s.db().begin_txn();
        txn.set_view_step_limits(Some(Duration::from_millis(20)), None);
        txn.insert(
            tid,
            vec![
                Value::Int64(3),
                Value::Int64(1),
                Value::Int64(iters_300ms),
                Value::Null,
                Value::Null,
            ],
        )
        .unwrap();
        txn.commit().unwrap();
        assert_eq!(
            db.too_slow("v_cancel", "v_cancel"),
            Duration::from_millis(20)
        );
    }
}
