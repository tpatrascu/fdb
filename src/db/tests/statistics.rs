//! Editions and samples of tables, with a clock that the tests set (ST-1 to ST-5, ST-8).

use super::*;
use crate::SqlSession;
use crate::db::statistics::{Checked, EDITION_DELAY, TablePages, TableStatistics};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
    table: TableId,
    now: Instant,
}

impl Fixture {
    /// Table `t` with `rows` rows.
    fn new(name: &str, rows: i64) -> Self {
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
        fx.insert(rows);
        fx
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

    fn edition(&self) -> u64 {
        self.statistics().edition(&self.pages(), self.now)
    }

    fn check(&self) -> Checked {
        (self.statistics().check(&self.pages(), self.now, false)).unwrap()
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
    assert!(!statistics.is_due());
    assert_eq!(statistics.current_edition(), 1);
    session.prepare(join).unwrap();
    drop(session);
    fx.close();
}
