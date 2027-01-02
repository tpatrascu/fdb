//! Editions and samples of tables, with a clock that the tests set (ST-1 to ST-5, ST-7, ST-8, ST-14).

use super::*;
use crate::SqlSession;
use crate::db::statistics::{
    Checked, EDITION_DELAY, KeptSample, MAX_SAMPLED_BYTES, TablePages, TableStatistics,
};
use std::sync::atomic::AtomicBool;

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
    table: TableId,
    now: Instant,
}

impl Fixture {
    /// Table `t` with `rows` rows, and no thread that checks it.
    fn new(name: &str, rows: i64) -> Self {
        let fx = Self::with_thread(name, 0);
        fx.db.stop_statistics_thread();
        if rows > 0 {
            fx.insert(rows);
        }
        fx
    }

    fn with_thread(name: &str, rows: i64) -> Self {
        let dir =
            std::env::temp_dir().join(format!("fdb_statistics_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let mut fx = Self {
            dir,
            db,
            table: TableId(0),
            now: Instant::now(),
        };
        fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)");
        fx.table = fx.db.table_id("t").unwrap();
        if rows > 0 {
            fx.insert(rows);
        }
        fx
    }

    /// Close the database and open it again, without the thread.
    fn reopen(self) -> Self {
        let Self {
            dir,
            db,
            table,
            now,
        } = self;
        db.checkpoint().unwrap();
        let config = db.config().clone();
        drop(db);
        let db = Arc::new(Database::open(&dir, config).unwrap());
        db.stop_statistics_thread();
        Self {
            dir,
            db,
            table,
            now,
        }
    }

    fn sql(&self, sql: &str) {
        (SqlSession::new(Arc::clone(&self.db)).execute_batch(sql)).unwrap();
    }

    /// Add rows with the next numbers.
    fn insert(&self, rows: i64) {
        let from = self.next_id();
        self.sql(&format!(
            "INSERT INTO t SELECT i, i % 10 FROM generate_series({from}, {}) AS g(i)",
            from + rows - 1
        ));
    }

    fn next_id(&self) -> i64 {
        let table = self.db.get_table_handle(self.table).unwrap();
        table.next_row_id.load(AtomicOrdering::Relaxed) as i64
    }

    fn statistics(&self) -> Arc<TableStatistics> {
        Arc::clone(&self.db.get_table_handle(self.table).unwrap().statistics)
    }

    fn pages(&self) -> TablePages<'_> {
        self.db.table_pages(self.table)
    }

    /// Do what the thread would do now, and ask for the edition.
    fn edition(&self) -> u64 {
        if self.statistics().is_due() {
            self.check();
        }
        self.statistics().edition(&self.pages(), self.now)
    }

    /// Wait until the thread has nothing to do.
    fn settle(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.db.statistics.is_idle() {
            assert!(
                Instant::now() < deadline,
                "the thread does not come to rest"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn check(&self) -> Checked {
        (self.statistics().check(&self.pages(), self.now, false)).unwrap()
    }

    /// Let the `n`th read from now on give what `result` gives, once.
    fn at_read(&self, mut n: usize, mut result: impl FnMut() -> Result<()> + Send + 'static) {
        let hook = move || {
            n = n.wrapping_sub(1);
            if n == 0 { result() } else { Ok(()) }
        };
        self.db.statistics.before_read(Some(Box::new(hook)));
    }

    /// Wait until the thread has no timer any more.
    fn wait_for_timer(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.db.statistics.activity().1 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        self.settle();
    }

    fn sampled_rows(&self) -> u64 {
        self.statistics().sample(&self.pages()).unwrap().rows()
    }

    fn close(self) {
        drop(self.db);
        std::fs::remove_dir_all(self.dir).unwrap();
    }
}

#[test]
fn a_doubling_gives_a_new_edition_and_nothing_less_does() {
    let fx = Fixture::new("doubling", 0);
    let mut txn = fx.db.begin_txn();
    let (mut edition, mut rows_then) = (fx.edition(), 64);
    assert_eq!(edition, 1);
    for rows in 1..=10_000 {
        (txn.insert(fx.table, vec![Value::Int64(rows), Value::Int64(0)])).unwrap();
        // The clock stands still, so nothing but growth can count.
        let now = fx.edition();
        if now != edition {
            assert_eq!(now, edition + 1);
            // The table does not count its rows, but estimates them.
            let doubled = rows as f64 / rows_then as f64;
            assert!((1.7..3.0).contains(&doubled), "{rows_then} -> {rows}");
            (edition, rows_then) = (now, rows);
        }
    }
    txn.commit().unwrap();
    assert!((6..=9).contains(&edition), "{edition}");
    assert!(rows_then > 4000, "{rows_then}");
    fx.close();
}

#[test]
fn a_table_that_shrinks_and_grows_gets_one_edition_in_ten_seconds() {
    let mut fx = Fixture::new("swings", 4000);
    assert_eq!(fx.edition(), 1);
    let start = fx.now;
    let mut editions = Vec::new();
    for second in 0..60 {
        fx.now = start + Duration::from_secs(second);
        // All rows go and come back, so the table is never larger than at the start.
        fx.sql("DELETE FROM t");
        fx.edition();
        fx.sql("VACUUM t");
        fx.edition();
        fx.insert(2000);
        editions.push(fx.edition());
    }
    let last = *editions.last().unwrap();
    assert!((5..=8).contains(&last), "{editions:?}");
    fx.close();
}

#[test]
fn an_early_change_is_not_forgotten() {
    let mut fx = Fixture::new("early", 1000);
    assert_eq!(fx.edition(), 1);
    // The size is an estimate, so this is clearly more than twice as many.
    fx.insert(2000);
    assert_eq!(fx.edition(), 2);
    // All rows get another value right after an edition, and then nobody writes any more.
    fx.sql("UPDATE t SET n = 5; UPDATE t SET n = 6");
    let due = fx.now + EDITION_DELAY;
    assert_eq!(fx.check(), Checked::CheckAgain(due));
    assert_eq!(fx.edition(), 2);
    fx.now += EDITION_DELAY - Duration::from_millis(1);
    assert_eq!(fx.edition(), 2);
    assert_eq!(fx.check(), Checked::CheckAgain(due));
    fx.now = due;
    assert_eq!(fx.edition(), 3);
    // It counts once.
    fx.now += EDITION_DELAY * 2;
    assert_eq!(fx.edition(), 3);
    assert_eq!(fx.check(), Checked::Same);
    fx.close();
}

#[test]
fn a_check_that_fails_is_repeated() {
    // The first read is for the rows, and the others are for the sample.
    for failing_read in [1, 2, 3] {
        let mut fx = Fixture::new(&format!("fails_{failing_read}"), 1000);
        assert_eq!(fx.edition(), 1);
        fx.sampled_rows();
        let statistics = fx.statistics();
        let sample = statistics.kept_sample().unwrap();
        fx.sql("UPDATE t SET n = 5; UPDATE t SET n = 6");
        let mut due = fx.now + EDITION_DELAY;
        assert_eq!(fx.check(), Checked::CheckAgain(due));
        for wait in [EDITION_DELAY, EDITION_DELAY * 2] {
            fx.now = due;
            fx.at_read(failing_read, || Err(Error::BufferPoolFull));
            let checked = statistics.check(&fx.pages(), fx.now, false);
            assert!(matches!(checked, Err(Error::BufferPoolFull)), "{checked:?}");
            assert_eq!(statistics.current_edition(), 1);
            assert!(Arc::ptr_eq(&sample, &statistics.kept_sample().unwrap()));
            due += wait;
            assert_eq!(fx.check(), Checked::CheckAgain(due));
        }
        fx.now = due;
        assert_eq!(fx.check(), Checked::NewEdition);
        assert!(!Arc::ptr_eq(&sample, &statistics.kept_sample().unwrap()));
        assert!(!statistics.is_due());
        fx.close();
    }
}

#[test]
fn the_thread_repeats_a_check_that_fails_or_panics() {
    for panics in [false, true] {
        let fx = Fixture::with_thread(&format!("repeats_{panics}"), 1000);
        fx.settle();
        let statistics = fx.statistics();
        let first = statistics.edition(&fx.pages(), Instant::now());
        fx.sampled_rows();
        let fail = move || match panics {
            true => panic!("the test wants it"),
            false => Err(Error::BufferPoolFull),
        };
        fx.db.statistics.before_read(Some(Box::new(fail)));
        // Nothing is written after that.
        fx.sql("UPDATE t SET n = id");
        fx.settle();
        fx.db.statistics.before_read(None);
        let stats = fx.db.stats().statistics;
        let failures = stats.failures;
        assert!(failures > 0);
        let error = stats.last_error.unwrap();
        assert!(error.contains("panicked") == panics, "{error}");
        assert_eq!(statistics.current_edition(), first);
        fx.db.statistics.advance_clock(EDITION_DELAY * 2);
        fx.wait_for_timer();
        assert!(statistics.current_edition() > first);

        // The thread looks again after a failed refresh too.
        fx.at_read(1, || Err(Error::BufferPoolFull));
        assert!(fx.db.refresh_statistics(fx.table).is_err());
        assert!(fx.db.statistics.activity().1);
        fx.db.statistics.advance_clock(EDITION_DELAY * 8);
        fx.wait_for_timer();
        assert_eq!(fx.db.stats().statistics.failures, failures);
        fx.close();
    }
}

/// `VACUUM` asks for a check at once, but the next edition still has to wait.
#[test]
fn a_delayed_edition_does_not_wake_the_thread_for_each_write() {
    let fx = Fixture::with_thread("vacuum_delayed", 8000);
    fx.settle();
    fx.edition();
    fx.sql("DELETE FROM t WHERE id > 4000");
    fx.settle();
    assert!(fx.db.statistics.activity().1);
    fx.sql("VACUUM t");
    fx.settle();
    let (before, _) = fx.db.statistics.activity();
    for _ in 0..100 {
        fx.insert(5);
        fx.settle();
    }
    let (after, has_timer) = fx.db.statistics.activity();
    assert!(after - before <= 2, "{} wakeups", after - before);
    assert!(has_timer);
    fx.close();
}

#[test]
fn a_sample_that_nobody_used_is_removed() {
    let fx = Fixture::new("unused", 1000);
    let statistics = fx.statistics();
    fx.edition();
    let first = statistics.sample(&fx.pages()).unwrap();
    // It stays while the table grows, but not twice as large.
    fx.insert(500);
    assert_eq!(fx.edition(), 1);
    let again = statistics.sample(&fx.pages()).unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    // In use, so the edition brings a new one.
    fx.insert(1000);
    assert_eq!(fx.edition(), 2);
    let second = statistics.kept_sample().unwrap();
    assert!(second.rows() > first.rows());
    // Not used since then, so the next edition removes it.
    fx.insert(3000);
    assert_eq!(fx.edition(), 3);
    assert!(statistics.kept_sample().is_none());
    fx.insert(6000);
    assert_eq!(fx.edition(), 4);
    assert!(statistics.kept_sample().is_none());
    assert!(fx.sampled_rows() > second.rows());
    fx.close();
}

#[test]
fn an_empty_sample_is_not_kept() {
    let fx = Fixture::new("empty", 0);
    let statistics = fx.statistics();
    assert_eq!(fx.sampled_rows(), 0);
    assert!(statistics.kept_sample().is_none());
    fx.insert(10);
    assert_eq!(fx.sampled_rows(), 10);
    assert!(statistics.kept_sample().is_some());
    fx.close();
}

/// Like a queue whose rows were all processed. Reading its leaves again for each plan would be slow.
#[test]
fn an_empty_sample_of_many_leaves_is_kept_for_a_while() {
    let fx = Fixture::new("only_deleted", 5000);
    fx.sql("DELETE FROM t WHERE id > 0");
    let samples = || {
        fx.statistics().sample(&fx.pages()).unwrap();
        fx.db.stats().statistics.samples_by_statements
    };
    let first = samples();
    assert_eq!(fx.sampled_rows(), 0);
    for _ in 0..10 {
        fx.insert(6);
        assert_eq!(samples(), first);
    }
    fx.insert(4);
    assert_eq!(samples(), first + 1);
    assert!(fx.sampled_rows() > 0);
    fx.close();
}

/// Counting the keys of an index took more time than all the rest of planning (PL-21).
#[test]
fn the_keys_of_an_index_are_counted_once_for_each_edition() {
    let mut fx = Fixture::new("index_keys", 10);
    fx.sql("CREATE INDEX t_n ON t (n)");
    let index = |fx: &Fixture| {
        let indexes = fx.db.list_indexes(fx.table).unwrap();
        indexes.iter().find(|i| i.name == "t_n").unwrap().index_id
    };
    // Whether they are counted now, and what the planner is told.
    let keys = |fx: &Fixture, columns: usize| {
        fx.edition();
        let mut has_counted = false;
        let count = || {
            has_counted = true;
            fx.db.estimate_index_ndv(index(fx), &[DataType::Int64])
        };
        let found = fx.statistics().index_keys(index(fx), columns, count);
        (has_counted, found.unwrap())
    };
    // With so few rows, there is no new edition although the table grows a lot.
    assert_eq!(keys(&fx, 1), (true, (10.0, 10.0)));
    assert!(keys(&fx, 1).0);
    fx.insert(2_000);
    let (has_counted, (entries, distinct)) = keys(&fx, 1);
    assert!(
        has_counted && (1_500.0..2_500.0).contains(&entries),
        "{entries}"
    );
    assert!((5.0..20.0).contains(&distinct), "{distinct}");
    assert_eq!(keys(&fx, 1), (false, (entries, distinct)));
    // Other columns are counted on their own.
    assert!(keys(&fx, 2).0);
    assert!(!keys(&fx, 1).0 && !keys(&fx, 2).0);
    // Still the same edition.
    fx.insert(500);
    assert_eq!(keys(&fx, 1), (false, (entries, distinct)));
    fx.insert(3_000);
    let (has_counted, now) = keys(&fx, 1);
    assert!(has_counted && now.0 > entries * 2.0, "{now:?}");
    assert!(!keys(&fx, 1).0);
    // Another index has nothing to do with the old one.
    fx.sql("DROP INDEX t_n; CREATE INDEX t_n ON t (n)");
    assert!(keys(&fx, 1).0);
    assert!(!keys(&fx, 1).0);
    fx.sql("TRUNCATE t");
    fx.now += EDITION_DELAY;
    assert_eq!(keys(&fx, 1), (true, (0.0, 1.0)));
    fx.close();
}

#[test]
fn numbers_never_go_down() {
    let mut fx = Fixture::new("monotonic", 1000);
    fx.edition();
    let statistics = fx.statistics();
    fx.sampled_rows();
    let numbers = |s: &TableStatistics| (s.index_epoch(), s.changes(), s.current_edition());
    let mut before = numbers(&statistics);
    assert_eq!(before.1, 1000);
    for step in [
        "TRUNCATE t",
        "INSERT INTO t VALUES (1, 1), (2, 2)",
        "BEGIN; INSERT INTO t VALUES (3, 3); ROLLBACK",
        "BEGIN; DELETE FROM t; ROLLBACK",
        "CREATE INDEX t_n ON t (n)",
        "DROP INDEX t_n",
        "ALTER TABLE t ADD COLUMN more BIGINT",
        "VACUUM t",
        "TRUNCATE t",
    ] {
        fx.sql(step);
        fx.now += EDITION_DELAY;
        fx.edition();
        assert!(Arc::ptr_eq(&statistics, &fx.statistics()), "{step}");
        let now = numbers(&statistics);
        assert!(
            now.0 >= before.0 && now.1 >= before.1 && now.2 >= before.2,
            "{step}: {before:?} -> {now:?}"
        );
        if step.starts_with("TRUNCATE") || step.starts_with("ALTER") {
            assert!(statistics.kept_sample().is_none(), "{step}");
        }
        before = now;
    }
    // The first `TRUNCATE` counted all rows and gave a new edition.
    assert!(before.1 >= 2000 && before.2 >= 2, "{before:?}");
    fx.close();
}

#[test]
fn a_new_column_has_statistics_after_a_sample_was_taken() {
    let fx = Fixture::new("column", 100);
    fx.sampled_rows();
    fx.sql("ALTER TABLE t ADD COLUMN more BIGINT DEFAULT 5");
    let sample = fx.statistics().sample(&fx.pages()).unwrap();
    assert_eq!(sample.columns(), 3);
    assert_eq!(sample.column_stats(100.0)[2].ndv, Some(1.0));
    fx.close();
}

#[test]
fn a_damaged_page_leads_to_a_plan_without_a_sample() {
    use std::os::unix::fs::FileExt;
    let fx = Fixture::new("damaged", 5000);
    fx.sql("CREATE TABLE other (id BIGINT PRIMARY KEY, n BIGINT); INSERT INTO other VALUES (1, 1)");
    fx.db.checkpoint().unwrap();
    let table = fx.db.get_table_handle(fx.table).unwrap();
    let plan = (fx.db)
        .split_table_morsels(fx.table, RowId(0)..RowId(u64::MAX), 8)
        .unwrap();
    assert!(plan.morsels.len() > 2);
    let page = {
        let _smo = table.smo_lock.read().unwrap();
        crate::btree::descend_to_leaf(&fx.db.bp, &table, plan.morsels[1].start)
            .unwrap()
            .0
    };
    let size = fx.db.config().page_size as u64;
    let Fixture { dir, db, .. } = fx;
    drop((table, db));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("data.pax"))
        .unwrap();
    file.write_all_at(&[0xAB; 64], page.0 as u64 * size + size / 2)
        .unwrap();
    drop(file);

    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    db.stop_statistics_thread();
    let fx = Fixture {
        table: db.table_id("t").unwrap(),
        dir,
        db,
        now: Instant::now(),
    };
    let statistics = fx.statistics();
    fx.edition();
    assert!(statistics.sample(&fx.pages()).is_none());
    let session = SqlSession::new(Arc::clone(&fx.db));
    let join = "SELECT o.id FROM other o JOIN t ON t.n = o.n WHERE o.id = 1";
    session.prepare(join).unwrap();
    // A check that needs the sample fails, but the next one is not due at once.
    for _ in 0..5000 {
        statistics.row_changes();
    }
    statistics.sample_is_used();
    let later = fx.now + EDITION_DELAY;
    assert!(statistics.is_due());
    assert!(statistics.check(&fx.pages(), later, false).is_err());
    let waits = Checked::CheckAgain(later + EDITION_DELAY);
    assert_eq!(statistics.check(&fx.pages(), later, false).unwrap(), waits);
    assert_eq!(statistics.current_edition(), 1);
    session.prepare(join).unwrap();
    drop(session);
    fx.close();
}

#[test]
fn a_growing_joined_table_is_sampled_a_few_times() {
    let fx = Fixture::with_thread("growing", 0);
    fx.sql("CREATE TABLE other (id BIGINT PRIMARY KEY, n BIGINT); INSERT INTO other VALUES (1, 1)");
    let session = SqlSession::new(Arc::clone(&fx.db));
    let join = "SELECT COUNT(*) FROM other o JOIN t ON t.n = o.id WHERE t.id < 10";
    for block in 0..60 {
        let mut txn = fx.db.begin_txn();
        for row in 0..1000 {
            let id = block * 1000 + row;
            (txn.insert(fx.table, vec![Value::Int64(id), Value::Int64(id % 10)])).unwrap();
            if row % 10 == 0 {
                session.prepare(join).unwrap();
            }
        }
        txn.commit().unwrap();
    }
    fx.settle();
    let stats = fx.db.stats().statistics;
    // Each statement that finds an empty table looks at it again, which costs nothing. `other` has
    // one sample.
    assert!(stats.samples_by_statements <= 5, "{stats:?}");
    assert!((5..=12).contains(&stats.samples_by_thread), "{stats:?}");
    assert_eq!(stats.samples_by_thread, stats.editions, "{stats:?}");
    assert_eq!((stats.failures, &stats.last_error), (0, &None));
    assert!((1..256 << 10).contains(&stats.sampled_bytes), "{stats:?}");
    // The kept sample keeps up with the table.
    let sample = fx.statistics().kept_sample().unwrap();
    assert_eq!(sample.column_stats(60_000.0)[1].ndv, Some(10.0));
    drop(session);
    fx.close();
}

#[test]
fn a_new_edition_comes_without_a_statement_and_then_the_thread_sleeps() {
    for rows in [100, 1001, 2000, 20_000] {
        let fx = Fixture::with_thread(&format!("alone_{rows}"), rows);
        fx.settle();
        let statistics = fx.statistics();
        let first = statistics.edition(&fx.pages(), Instant::now());
        // All rows change once right after an edition, and then nothing is written any more.
        fx.sql("UPDATE t SET n = id");
        fx.settle();
        let edition = statistics.current_edition();
        let (_, has_timer) = fx.db.statistics.activity();
        assert!(has_timer || edition > first, "{rows}: {first} -> {edition}");
        fx.db.statistics.advance_clock(EDITION_DELAY);
        fx.wait_for_timer();
        assert!(statistics.current_edition() > first, "{rows}");
        fx.close();
    }
}

#[test]
fn a_change_of_all_rows_counts_however_late_the_checks_are() {
    // Rows that are gone make the estimate of the others worse.
    let sizes = [64, 100, 809, 1001, 20_000].map(|rows| [(rows, 0), (rows, rows)]);
    for (rows, gone) in sizes.into_iter().flatten() {
        let mut fx = Fixture::new(&format!("late_{rows}_{gone}"), gone);
        fx.sql("DELETE FROM t; VACUUM t");
        fx.insert(rows);
        let statistics = fx.statistics();
        let mut edition = fx.edition();
        // The thread runs only after so many more rows were written.
        for late in [0, 1, rows / 100, rows / 25, rows / 5, rows / 3] {
            let mut waited = 0;
            for _ in 0..rows {
                statistics.row_changes();
                if statistics.is_due() {
                    waited += 1;
                    if waited > late {
                        fx.check();
                        waited = 0;
                    }
                }
            }
            fx.edition();
            fx.now += EDITION_DELAY;
            edition += 1;
            assert_eq!(
                fx.edition(),
                edition,
                "{rows} rows, {gone} gone, {late} late"
            );
        }
        fx.close();
    }
}

/// Nobody has run `VACUUM`, so the pages are as many as before.
#[test]
fn a_change_of_all_rows_counts_after_most_were_deleted() {
    for (left, deleted) in [
        (16_000, "id > 16000"),
        (10_000, "id > 10000"),
        (6_000, "id > 6000"),
        (2_000, "id > 2000"),
        (2_000, "id % 10 <> 0"),
        (100, "id % 200 <> 0"),
    ] {
        let mut fx = Fixture::new(&format!("deleted_{left}"), 20_000);
        fx.edition();
        fx.sql(&format!("DELETE FROM t WHERE {deleted}"));
        fx.now += EDITION_DELAY;
        let edition = fx.edition();
        let (average, live) = (fx.pages().rows().unwrap(), fx.pages().live_rows().unwrap());
        assert!(average > 15_000, "{average}");
        assert!(
            (left * 2 / 3..left * 3 / 2).contains(&live),
            "{live} {left}"
        );
        fx.sql("UPDATE t SET n = n + 1");
        fx.now += EDITION_DELAY;
        assert_eq!(fx.edition(), edition + 1, "{left} left, {deleted}");
        fx.close();
    }
}

#[test]
fn a_second_index_on_a_column_does_not_change_its_distinct_values() {
    let fx = Fixture::new("two_indexes", 0);
    // All values are different. But they fall, so for the sample some may come back on other leaves.
    fx.sql("INSERT INTO t SELECT i, 49999 - i FROM generate_series(0, 49999) AS g(i)");
    let distinct = || {
        fx.statistics().remove_sample();
        let sample = fx.statistics().sample(&fx.pages()).unwrap();
        assert!(sample.rows() < 50_000);
        sample.column_stats(50_000.0)[1].ndv.unwrap()
    };
    let sampled = distinct();
    assert!(sampled < 25_000.0, "{sampled}");
    for index in ["t_n ON t (n)", "t_n_id ON t (n, id)"] {
        fx.sql(&format!("CREATE INDEX {index}"));
        let known = distinct();
        assert!((45_000.0..=50_000.0).contains(&known), "{index}: {known}");
    }
    fx.close();
}

/// After `VACUUM`, updated rows go to the free slots of their leaf, wherever these are. The rows that lie
/// together are still those with neighbouring `RowId`s.
#[test]
fn updated_rows_do_not_change_what_lies_together() {
    let mut fx = Fixture::new("other_slots", 0);
    fx.sql(
        "CREATE TABLE days (id BIGINT PRIMARY KEY, day VARCHAR NOT NULL, seen BIGINT NOT NULL);
         INSERT INTO days SELECT i, 'day ' || (i / 300), 0 FROM generate_series(0, 49999) AS g(i);
         DELETE FROM days WHERE id % 10 = 0; VACUUM days",
    );
    fx.table = fx.db.table_id("days").unwrap();
    let days = || {
        fx.statistics().remove_sample();
        let sample = fx.statistics().sample(&fx.pages()).unwrap();
        assert!(sample.rows() < 20_000);
        sample.column_stats(45_000.0)[1].ndv.unwrap()
    };
    let before = days();
    assert!((120.0..220.0).contains(&before), "{before} of 167");
    for rest in [7, 3, 9] {
        fx.sql(&format!(
            "UPDATE days SET seen = seen + 1 WHERE id % 97 = {rest}"
        ));
    }
    assert_eq!(days(), before);
    fx.close();
}

/// Long entries leave few neighbours to compare, so an index without them counts, whichever is newer.
#[test]
fn an_index_with_long_entries_does_not_replace_a_better_estimate() {
    let mut found = Vec::new();
    for (name, indexes) in [
        ("narrow_first", ["w (n, id)", "w (n, path)"]),
        ("wide_first", ["w (n, path)", "w (n, id)"]),
    ] {
        let mut fx = Fixture::new(name, 0);
        fx.sql(&format!(
            "CREATE TABLE w (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, path VARCHAR NOT NULL);
             INSERT INTO w SELECT i, i / 20, '{}' || i FROM generate_series(0, 9999) AS g(i)",
            "p".repeat(1000)
        ));
        fx.table = fx.db.table_id("w").unwrap();
        for (number, index) in indexes.iter().enumerate() {
            fx.sql(&format!("CREATE INDEX w{number} ON {index}"));
        }
        let sample = fx.statistics().sample(&fx.pages()).unwrap();
        found.push(sample.column_stats(10_000.0)[1].ndv.unwrap());
        fx.close();
    }
    assert_eq!(found[0], found[1]);
    assert!((400.0..=600.0).contains(&found[0]), "{found:?}");
}

/// A new sample of a table only needs the room that the old one has.
#[test]
fn a_new_edition_keeps_its_rows_if_there_is_no_room_for_two() {
    let fx = Fixture::new("replaced", 5000);
    let counter = fx.db.sampled_rows();
    let bytes = || (fx.statistics().sample(&fx.pages()).unwrap()).values_bytes();
    let before = bytes();
    assert!(before > 0);
    // Other tables have all the rest.
    let others = MAX_SAMPLED_BYTES - before;
    counter.fetch_add(others, AtomicOrdering::Relaxed);
    (fx.statistics().check(&fx.pages(), fx.now, true)).unwrap();
    assert!(bytes() > before / 2, "{}", bytes());
    assert!(counter.load(AtomicOrdering::Relaxed) <= MAX_SAMPLED_BYTES + before);
    counter.fetch_sub(others, AtomicOrdering::Relaxed);
    fx.close();
}

#[test]
fn the_thread_sleeps_while_nothing_is_written() {
    let fx = Fixture::with_thread("asleep", 3000);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session
        .execute("SELECT COUNT(*) FROM t a JOIN t b ON a.n = b.id")
        .unwrap();
    fx.settle();
    fx.db.statistics.advance_clock(EDITION_DELAY * 2);
    fx.settle();
    let (before, has_timer) = fx.db.statistics.activity();
    assert!(!has_timer);
    for id in 0..1000 {
        session
            .execute(&format!("SELECT n FROM t WHERE id = {id}"))
            .unwrap();
    }
    session
        .execute("SELECT COUNT(*) FROM t a JOIN t b ON a.n = b.id")
        .unwrap();
    assert_eq!(fx.db.statistics.activity(), (before, false));
    drop(session);
    fx.close();
}

#[test]
fn a_refresh_counts_at_once() {
    let fx = Fixture::with_thread("refresh", 3000);
    fx.settle();
    let statistics = fx.statistics();
    let edition = statistics.edition(&fx.pages(), Instant::now());
    let sample = statistics.sample(&fx.pages()).unwrap();
    fx.sql("UPDATE t SET n = id");
    fx.db.refresh_statistics(fx.table).unwrap();
    assert!(statistics.current_edition() > edition);
    let fresh = statistics.kept_sample().unwrap();
    let distinct = |s: &crate::sql::opt::stats::SampleSummary| s.column_stats(3000.0)[1].ndv;
    assert_eq!(distinct(&sample), Some(10.0));
    assert!(distinct(&fresh).unwrap() > 1000.0);
    // Also if nobody has used the sample since.
    for count in 2..4 {
        let old = statistics.kept_sample().unwrap();
        fx.db.refresh_statistics(fx.table).unwrap();
        assert!(!Arc::ptr_eq(&old, &statistics.kept_sample().unwrap()));
        let stats = fx.db.stats().statistics;
        assert_eq!(
            (stats.samples_by_refresh, stats.samples_by_statements),
            (count, 1)
        );
    }
    assert!(matches!(
        fx.db.refresh_statistics(TableId(999_999)),
        Err(Error::TableIdNotFound(_))
    ));
    fx.close();
}

#[test]
fn dropping_the_database_ends_the_thread() {
    // Idle.
    Fixture::with_thread("end_idle", 0).close();
    // With a delayed edition.
    let fx = Fixture::with_thread("end_delayed", 2000);
    fx.settle();
    fx.edition();
    fx.sql("UPDATE t SET n = 5; UPDATE t SET n = 6");
    fx.settle();
    assert!(fx.db.statistics.activity().1);
    fx.close();
    // At work.
    for round in 0..10 {
        let fx = Fixture::with_thread(&format!("end_busy_{round}"), 1000);
        fx.edition();
        fx.sampled_rows();
        fx.insert(3000);
        let thread = Arc::downgrade(&fx.db.statistics);
        let start = Instant::now();
        fx.close();
        assert!(start.elapsed() < Duration::from_secs(20));
        assert!(thread.upgrade().is_none(), "the thread still runs");
    }
}

/// The first reads find the leaves, and each further one reads a leaf.
#[test]
fn a_table_that_changes_between_two_leaves_gives_no_wrong_sample() {
    let sample_while = |name: &str, sql: &'static str| {
        let fx = Fixture::new(name, 5000);
        let db = Arc::clone(&fx.db);
        fx.at_read(4, move || {
            (SqlSession::new(Arc::clone(&db)).execute_batch(sql)).unwrap();
            Ok(())
        });
        let statistics = fx.statistics();
        let sample = statistics.sample(&fx.pages());
        fx.db.statistics.before_read(None);
        (fx, statistics, sample)
    };
    for (name, sql) in [
        ("between_drop", "DROP TABLE t"),
        ("between_truncate", "TRUNCATE t"),
    ] {
        let (fx, statistics, sample) = sample_while(name, sql);
        assert!(sample.is_none(), "{sql}");
        assert!(statistics.kept_sample().is_none(), "{sql}");
        fx.close();
    }
    // The next one that asks gets a sample with the new column.
    let (fx, _, sample) = sample_while("between_add", "ALTER TABLE t ADD COLUMN extra BIGINT");
    assert_eq!(sample.unwrap().columns(), 2);
    let sample = fx.statistics().sample(&fx.pages()).unwrap();
    assert_eq!(sample.columns(), 3);
    fx.close();
}

#[test]
fn statements_wait_for_the_first_sample_and_an_edition_for_its_own() {
    let mut fx = Fixture::new("first_sample", 1000);
    assert_eq!(fx.edition(), 1);
    let (db, table) = (Arc::clone(&fx.db), fx.table);
    let (waiting, other) = std::sync::mpsc::channel();
    fx.at_read(2, move || {
        let db = Arc::clone(&db);
        let thread = std::thread::spawn(move || {
            let statistics = Arc::clone(&db.get_table_handle(table).unwrap().statistics);
            statistics.sample(&db.table_pages(table)).unwrap()
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(!thread.is_finished());
        waiting.send(thread).unwrap();
        Ok(())
    });
    let sample = fx.statistics().sample(&fx.pages()).unwrap();
    assert!(Arc::ptr_eq(&sample, &other.recv().unwrap().join().unwrap()));
    assert_eq!(fx.db.stats().statistics.samples_by_statements, 1);

    // Who sees the new number finds the new sample.
    fx.insert(3000);
    fx.now += EDITION_DELAY;
    let statistics = fx.statistics();
    let seen = Arc::clone(&statistics);
    let during = move || {
        assert_eq!(seen.current_edition(), 1);
        Ok(())
    };
    fx.db.statistics.before_read(Some(Box::new(during)));
    assert_eq!(fx.check(), Checked::NewEdition);
    fx.db.statistics.before_read(None);
    assert_eq!(statistics.current_edition(), 2);
    assert!(!Arc::ptr_eq(&sample, &statistics.kept_sample().unwrap()));
    fx.close();
}

/// Neither of them writes a row.
#[test]
fn vacuum_and_truncate_wake_the_thread() {
    for sql in ["VACUUM t", "TRUNCATE t"] {
        let fx = Fixture::with_thread(&format!("wakes_{}", &sql[..3]), 3000);
        fx.edition();
        fx.sql("DELETE FROM t WHERE id % 10 > 0");
        fx.settle();
        fx.db.statistics.advance_clock(EDITION_DELAY * 2);
        fx.wait_for_timer();
        let (before, _) = fx.db.statistics.activity();
        let checks = fx.db.stats().statistics.checks;
        fx.sql(sql);
        fx.settle();
        assert!(fx.db.statistics.activity().0 > before, "{sql}");
        assert!(fx.db.stats().statistics.checks > checks, "{sql}");
        fx.close();
    }
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, AtomicOrdering::Relaxed);
    }
}

#[test]
fn tables_can_go_away_while_they_are_sampled() {
    let fx = Fixture::with_thread("gone", 2000);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        // Checks and samples as often as possible.
        scope.spawn(|| {
            while !stop.load(AtomicOrdering::Relaxed) {
                for name in ["t", "gone"] {
                    let Ok(id) = fx.db.table_id(name) else {
                        continue;
                    };
                    let Ok(table) = fx.db.get_table_handle(id) else {
                        continue;
                    };
                    table.statistics.sample(&fx.db.table_pages(id));
                    match fx.db.refresh_statistics(id) {
                        Ok(()) | Err(Error::TableIdNotFound(_)) => {}
                        Err(error) => panic!("{error}"),
                    }
                }
            }
        });
        let _stop = StopOnDrop(&stop);
        for _ in 0..40 {
            fx.sql(
                "CREATE TABLE gone (id BIGINT PRIMARY KEY, n BIGINT);
                 INSERT INTO gone SELECT i, i FROM generate_series(1, 2000) AS g(i);
                 TRUNCATE t; VACUUM t;
                 INSERT INTO t SELECT i, i FROM generate_series(1, 2000) AS g(i);
                 DELETE FROM t WHERE id > 1000; VACUUM t;
                 DROP TABLE gone",
            );
        }
    });
    fx.settle();
    let stats = fx.db.stats().statistics;
    assert_eq!((stats.failures, stats.last_error), (0, None));
    // The sample is one of the table as it is now.
    fx.db.refresh_statistics(fx.table).unwrap();
    assert_eq!(fx.sampled_rows(), 1000);
    fx.close();
}

/// The rows of all samples together have a limit. Above that, a sample only has its numbers.
#[test]
fn a_sample_without_room_has_no_rows() {
    let fx = Fixture::new("room", 5000);
    let counter = fx.db.sampled_rows();
    let used = || counter.load(AtomicOrdering::Relaxed);
    assert_eq!(used(), 0);
    let sample = fx.statistics().sample(&fx.pages()).unwrap();
    let bytes = sample.values_bytes();
    assert!((4096..256 << 10).contains(&bytes), "{bytes}");
    assert_eq!(used(), bytes);
    let summary = || crate::sql::opt::stats::SampleSummary::clone(&sample);
    let fits = KeptSample::new(summary(), 0, &counter, bytes * 2);
    assert_eq!((fits.values_bytes(), used()), (bytes, bytes * 2));
    let too_much = KeptSample::new(summary(), 0, &counter, bytes * 2);
    assert_eq!((too_much.values_bytes(), used()), (0, bytes * 2));
    assert_eq!(too_much.rows(), sample.rows());
    drop((fits, too_much));
    assert_eq!(used(), bytes);
    drop(sample);
    fx.sql("TRUNCATE t");
    assert_eq!(used(), 0);
    fx.close();
}

/// The same state of a table gives the same estimates, so that plans do not change by chance.
#[test]
fn a_sample_is_the_same_for_the_same_state() {
    let fx = Fixture::new("same", 5000);
    fx.edition();
    let first = fx.statistics().sample(&fx.pages()).unwrap();
    fx.statistics().remove_sample();
    let second = fx.statistics().sample(&fx.pages()).unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    let summary = |s: &KeptSample| crate::sql::opt::stats::SampleSummary::clone(s);
    assert_eq!(summary(&first), summary(&second));
    fx.close();
}

/// Other sessions use the same sample.
#[test]
fn a_cancelled_statement_keeps_no_sample_without_rows() {
    // The first reads find the leaves, and the last ones are for the index.
    for read in 1..=8 {
        let fx = Fixture::new(&format!("cancelled_{read}"), 5000);
        fx.sql("CREATE INDEX t_n ON t (n)");
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancelled);
        fx.at_read(read, move || {
            flag.store(true, AtomicOrdering::SeqCst);
            Ok(())
        });
        let statistics = fx.statistics();
        crate::exec::stop::polling(&cancelled, || statistics.sample(&fx.pages()));
        fx.db.statistics.before_read(None);
        if let Some(kept) = statistics.kept_sample() {
            assert!(kept.rows() > 0 && kept.values_bytes() > 0, "read {read}");
        }
        let sample = statistics.sample(&fx.pages()).unwrap();
        assert!(sample.values_bytes() > 0, "read {read}");
        fx.close();
    }
}

/// The rows that the planner expects from both sides of the join in `sql`.
fn expected_by_join(fx: &Fixture, sql: &str) -> Vec<f64> {
    let session = SqlSession::new(Arc::clone(&fx.db));
    let plan = session.prepare(sql).unwrap().plan().explain();
    let (_, sizes) = plan.split_once("rows~").expect(&plan);
    let (sizes, _) = sizes.split_once([',', ']']).unwrap();
    let sizes = sizes.split(" x ").map(|rows| rows.parse().unwrap());
    sizes.collect()
}

/// ST-19: the rows per leaf are not stored, and the first sample finds them out.
#[test]
fn a_table_has_its_size_after_opening() {
    let fx = Fixture::new("size_after_opening", 20_000);
    let long = "x".repeat(300);
    fx.sql(&format!(
        "CREATE TABLE texts (id BIGINT PRIMARY KEY, a VARCHAR NOT NULL, b VARCHAR NOT NULL,
                             c VARCHAR NOT NULL, d VARCHAR NOT NULL);
         INSERT INTO texts SELECT i, 'name ' || i, 'de', 'de', 'basic' FROM generate_series(1, 20000) AS g(i);
         CREATE TABLE wide (id BIGINT PRIMARY KEY, text VARCHAR NOT NULL);
         INSERT INTO wide SELECT i, '{long}' || i FROM generate_series(1, 6000) AS g(i);
         DELETE FROM wide WHERE id % 4 > 0;"
    ));
    let mut fx = fx.reopen();
    let mut guesses = Vec::new();
    for (name, rows) in [("t", 20_000.0), ("texts", 20_000.0), ("wide", 1_500.0)] {
        fx.table = fx.db.table_id(name).unwrap();
        assert!(!fx.pages().knows_size());
        guesses.push(fx.pages().rows().unwrap() as f64 / rows);
        // Already the statement that takes the sample knows the size.
        let sql = format!("SELECT COUNT(*) FROM {name} a JOIN {name} b ON b.id = a.id");
        // The ninth leaf that is read does not count. Otherwise, a tenth would be missing.
        for expected in expected_by_join(&fx, &sql) {
            assert!(
                (0.9..1.1).contains(&(expected / rows)),
                "{name}: {expected}"
            );
        }
        // The table did not grow or shrink.
        assert_eq!(fx.statistics().current_edition(), 1);
        fx.now += EDITION_DELAY * 2;
        assert_eq!(fx.check(), Checked::Same, "{name}");
        assert_eq!(fx.statistics().current_edition(), 1);
    }
    // Otherwise this test shows nothing.
    assert!(guesses[1] < 0.5 && guesses[2] > 2.0, "{guesses:?}");
    assert_eq!(fx.db.stats().statistics.samples_by_statements, 3);

    // A new edition knows the size as well, although no statement took a sample.
    let mut fx = fx.reopen();
    fx.table = fx.db.table_id("texts").unwrap();
    assert_eq!(fx.edition(), 1);
    fx.db.refresh_statistics(fx.table).unwrap();
    assert_eq!(fx.edition(), 2);
    fx.now = Instant::now() + EDITION_DELAY * 2;
    assert_eq!(fx.check(), Checked::Same);
    fx.close();
}

/// The sample only reads a few leaves, and the others measure all of them.
#[test]
fn a_known_size_is_not_replaced_by_a_sample() {
    let fx = Fixture::new("known_size", 20_000);
    let same_after_sample = |fx: &Fixture| {
        assert!(fx.pages().knows_size());
        let rows = fx.pages().rows().unwrap();
        fx.statistics().remove_sample();
        assert!(fx.sampled_rows() > 0);
        assert_eq!(fx.pages().rows().unwrap(), rows);
        rows
    };
    // Leaves were split.
    same_after_sample(&fx);
    // More rows are left where no leaf is sampled, so that the sample would say something else.
    let fx = fx.reopen();
    fx.sql("DELETE FROM t WHERE id % 10 > 0 AND id < 19000; VACUUM t");
    let rows = same_after_sample(&fx);
    assert!((2_500..3_300).contains(&rows), "{rows}");
    fx.close();
}

#[test]
fn a_sample_without_rows_does_not_make_a_table_empty() {
    let fx = Fixture::new("no_rows_in_sample", 20_000).reopen();
    // The last leaf is not sampled.
    fx.sql("DELETE FROM t WHERE id < 19900");
    assert_eq!(fx.sampled_rows(), 0);
    assert!(!fx.pages().knows_size());
    assert!(fx.pages().rows().unwrap() >= 100);
    fx.close();
}
